use std::sync::Arc;

use crate::aggregate::{Aggregate, AggregateId, StateWithEvents};
use crate::errors::{BoxError, Error};
use crate::events::Event;
use crate::store::{
    BoxFuture, EventStore, EventStoreTransaction, ProjectInput, Projection, ReplayInput,
};
use crate::types::TimedEvent;

/// What an [`AggregateProjection`]'s `apply` receives, after a `decide` append or per stream on
/// `rebuild`.
pub struct ProjectionContext<'a, S, E, W> {
    /// The stream the events belong to.
    pub stream_id: &'a str,
    /// The stream's version after the append.
    pub version: u64,
    /// The stream's state after the events.
    pub state: &'a S,
    /// Events just appended, no-ops elided; on `rebuild`, the whole stream.
    pub appended: &'a [TimedEvent<E>],
    /// The store's writer; writes join the transaction that appended or rebuilds.
    pub writer: &'a mut W,
}

type ApplyFn<S, E, W> = Box<
    dyn for<'a> Fn(ProjectionContext<'a, S, E, W>) -> BoxFuture<'a, Result<(), BoxError>>
        + Send
        + Sync,
>;
type WipeFn<W> =
    Box<dyn for<'a> Fn(&'a mut W) -> BoxFuture<'a, Result<(), BoxError>> + Send + Sync>;

/// An inline projection over one aggregate object, run by `decide` and replayed by `rebuild`.
pub struct AggregateProjection<S, E, W> {
    name: String,
    aggregate: Arc<Aggregate<S, E>>,
    apply: ApplyFn<S, E, W>,
    wipe: Option<WipeFn<W>>,
}

impl<S, E, W> AggregateProjection<S, E, W> {
    /// `apply` runs for every `decide` on `aggregate`'s type. Not rebuildable until
    /// [`AggregateProjection::with_wipe`].
    pub fn new(
        name: impl Into<String>,
        aggregate: Arc<Aggregate<S, E>>,
        apply: impl for<'a> Fn(ProjectionContext<'a, S, E, W>) -> BoxFuture<'a, Result<(), BoxError>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            name: name.into(),
            aggregate,
            apply: Box::new(apply),
            wipe: None,
        }
    }

    /// Makes the projection rebuildable: `wipe` clears everything `apply` writes.
    #[must_use]
    pub fn with_wipe(
        mut self,
        wipe: impl for<'a> Fn(&'a mut W) -> BoxFuture<'a, Result<(), BoxError>> + Send + Sync + 'static,
    ) -> Self {
        self.wipe = Some(Box::new(wipe));
        self
    }
}

impl<S, E, W> Projection<W> for AggregateProjection<S, E, W>
where
    S: Clone + Send + Sync + 'static,
    E: Event + Send + Sync + 'static,
    W: Send + Sync + 'static,
{
    fn name(&self) -> &str {
        &self.name
    }

    fn aggregate_type(&self) -> &'static str {
        self.aggregate.aggregate_type()
    }

    fn aggregate_id(&self) -> AggregateId {
        self.aggregate.id()
    }

    fn is_rebuildable(&self) -> bool {
        self.wipe.is_some()
    }

    fn wipe<'a>(&'a self, writer: &'a mut W) -> BoxFuture<'a, Result<(), BoxError>> {
        match &self.wipe {
            Some(wipe) => wipe(writer),
            None => Box::pin(async { Ok(()) }),
        }
    }

    fn project<'a>(&'a self, input: ProjectInput<'a, W>) -> BoxFuture<'a, Result<(), BoxError>> {
        // `decide` rejects a projection built over another aggregate object before appending, so
        // this miss is unreachable from it.
        let Some(fold) = input.fold.downcast_ref::<StateWithEvents<S, E>>() else {
            let error = Error::ProjectionAggregateMismatch {
                projection: self.name.clone(),
                aggregate_type: self.aggregate.aggregate_type().to_owned(),
            };
            return Box::pin(async move { Err(error.into()) });
        };
        (self.apply)(ProjectionContext {
            stream_id: input.stream_id,
            version: input.version,
            state: &fold.state,
            appended: &fold.appended,
            writer: input.writer,
        })
    }

    fn replay<'a>(&'a self, input: ReplayInput<'a, W>) -> BoxFuture<'a, Result<bool, BoxError>> {
        Box::pin(async move {
            let Some(last) = input.rows.last() else {
                return Ok(false);
            };
            let events = input
                .rows
                .iter()
                .map(|row| self.aggregate.events().decode(row))
                .collect::<Result<Vec<_>, _>>()?;
            let state = self.aggregate.fold(&events);
            (self.apply)(ProjectionContext {
                stream_id: input.stream_id,
                version: last.stream_version,
                state: &state,
                appended: &events,
                writer: input.writer,
            })
            .await?;
            Ok(true)
        })
    }
}

/// What [`rebuild`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebuildResult {
    /// Names of the projections wiped and replayed, in registration order.
    pub projections: Vec<String>,
    /// Streams replayed, summed over projections.
    pub streams: usize,
}

/// Wipes and replays every registered projection, or only the one named `projection`, in one
/// transaction holding each selected projection's exclusive lock.
///
/// # Errors
///
/// [`Error::ProjectionNotRebuildable`] when a selected projection has no wipe, before any lock or
/// wipe; [`Error::ProjectionFailed`] when a wipe or replay fails; any store error.
pub async fn rebuild<St: EventStore>(
    store: &St,
    projection: Option<&str>,
) -> Result<RebuildResult, Error> {
    let mut tx = store.begin().await?;
    let selected: Vec<_> = tx
        .projections()
        .iter()
        .filter(|p| projection.is_none_or(|name| p.name() == name))
        .cloned()
        .collect();

    if let Some(p) = selected.iter().find(|p| !p.is_rebuildable()) {
        return Err(Error::ProjectionNotRebuildable {
            projection: p.name().to_owned(),
        });
    }
    for p in &selected {
        tx.lock_projection_exclusive(p.name()).await?;
    }
    let failed = |p: &dyn Projection<St::Writer>| {
        let projection = p.name().to_owned();
        move |source| Error::ProjectionFailed { projection, source }
    };
    for p in &selected {
        p.wipe(tx.writer()).await.map_err(failed(p.as_ref()))?;
    }

    let mut streams = 0;
    for p in &selected {
        for stream_id in tx.read_stream_ids(p.aggregate_type()).await? {
            let rows = tx.read_stream(&stream_id).await?;
            let replayed = p
                .replay(ReplayInput {
                    stream_id: &stream_id,
                    rows: &rows,
                    writer: tx.writer(),
                })
                .await
                .map_err(failed(p.as_ref()))?;
            if replayed {
                streams += 1;
            }
        }
    }
    tx.commit().await?;

    Ok(RebuildResult {
        projections: selected.iter().map(|p| p.name().to_owned()).collect(),
        streams,
    })
}

// Behaviour shared by every store lives in `crate::conformance`.
#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use crate::memory::InMemoryStore;
    use crate::store::{EventStore, EventStoreTransaction};

    // In-memory only: a SQLite store runs one transaction at a time, so `b` could not begin.
    #[tokio::test]
    async fn shared_holders_overlap_and_an_exclusive_request_waits_for_all() {
        let store = InMemoryStore::new();
        let log = Mutex::new(Vec::new());

        let mut a = store.begin().await.unwrap();
        a.lock_projection_shared("widgets").await.unwrap();
        log.lock().unwrap().push("a-held");
        let mut b = store.begin().await.unwrap();
        b.lock_projection_shared("widgets").await.unwrap();
        log.lock().unwrap().push("b-held");

        tokio::join!(
            async {
                let mut exclusive = store.begin().await.unwrap();
                exclusive
                    .lock_projection_exclusive("widgets")
                    .await
                    .unwrap();
                log.lock().unwrap().push("exclusive-held");
            },
            async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                assert_eq!(*log.lock().unwrap(), ["a-held", "b-held"]);
                drop(a);
                drop(b);
            },
        );
        assert_eq!(*log.lock().unwrap(), ["a-held", "b-held", "exclusive-held"]);
    }
}
