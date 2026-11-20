use std::sync::Arc;

use crate::aggregate::{Aggregate, AggregateId, StateWithEvents};
use crate::errors::{BoxError, Error};
use crate::events::Event;
use crate::store::{
    BoxFuture, EventStore, EventStoreTransaction, ProjectInput, Projection, ReplayInput,
};
use crate::types::TimedEvent;

pub struct ProjectionContext<'a, S, E, W> {
    pub stream_id: &'a str,
    /// The stream's version after the append.
    pub version: u64,
    pub state: &'a S,
    pub appended: &'a [TimedEvent<E>],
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebuildResult {
    pub projections: Vec<String>,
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

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::time::Duration;

    use serde::{Deserialize, Serialize};
    use tokio::sync::Notify;

    use super::*;
    use crate::decide::{DecideOptions, DecideOutcome, Proposal, decide};
    use crate::events::{EventFamily, EventRegistry};
    use crate::memory::InMemoryStore;
    use crate::memory_tables::{Table, Tables};

    #[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
    struct Widget {
        name: String,
    }

    #[derive(Serialize, Debug, PartialEq)]
    #[serde(untagged)]
    enum WidgetEvent {
        Created(Widget),
    }

    impl Event for WidgetEvent {
        fn event_type(&self) -> &'static str {
            "widget.created"
        }
    }

    type State = Option<Widget>;
    type Ctx<'a> = ProjectionContext<'a, State, WidgetEvent, Tables>;

    struct Widgets;
    impl Table for Widgets {
        type Row = State;
    }
    struct First;
    impl Table for First {
        type Row = State;
    }
    struct Second;
    impl Table for Second {
        type Row = State;
    }

    fn make_widget() -> Arc<Aggregate<State, WidgetEvent>> {
        let events = EventRegistry::builder()
            .family(EventFamily::new("widget.created", 1, WidgetEvent::Created))
            .build()
            .unwrap();
        Arc::new(Aggregate::new("widget", events, None, |_, event| {
            let WidgetEvent::Created(w) = &event.event;
            Some(w.clone())
        }))
    }

    /// Projects each stream's state into table `T`, rebuildable.
    fn into_table<T: Table<Row = State>>(
        name: &str,
        widget: &Arc<Aggregate<State, WidgetEvent>>,
    ) -> AggregateProjection<State, WidgetEvent, Tables> {
        AggregateProjection::new(name, Arc::clone(widget), |ctx: Ctx<'_>| {
            ctx.writer
                .table::<T>()
                .insert(ctx.stream_id.to_owned(), ctx.state.clone());
            Box::pin(async { Ok(()) })
        })
        .with_wipe(|writer: &mut Tables| {
            writer.table::<T>().clear();
            Box::pin(async { Ok(()) })
        })
    }

    async fn create(
        store: &InMemoryStore,
        widget: &Aggregate<State, WidgetEvent>,
        stream_id: &str,
        name: &str,
    ) -> Result<DecideOutcome<()>, Error> {
        let name = name.to_owned();
        decide(
            store,
            widget,
            stream_id,
            move |_, _| {
                Some(Proposal {
                    emit: vec![WidgetEvent::Created(Widget { name: name.clone() })],
                    result: (),
                })
            },
            &DecideOptions::default(),
        )
        .await
    }

    fn named(name: &str) -> Widget {
        Widget { name: name.into() }
    }

    fn row<T: Table<Row = State>>(store: &InMemoryStore, key: &str) -> State {
        store.with_tables(|tables| tables.table::<T>().get(key).cloned().flatten())
    }

    fn corrupt<T: Table<Row = State>>(store: &InMemoryStore) {
        store.with_tables(|tables| {
            let t = tables.table::<T>();
            t.clear();
            t.insert("stale".into(), Some(named("garbage")));
        });
    }

    #[tokio::test]
    async fn apply_writes_the_state_folded_after_the_append() {
        let widget = make_widget();
        let store = InMemoryStore::builder()
            .projection(into_table::<Widgets>("widgets", &widget))
            .build();
        create(&store, &widget, "w1", "a").await.unwrap();

        assert_eq!(row::<Widgets>(&store, "w1"), Some(named("a")));
    }

    #[tokio::test]
    async fn a_projection_bound_to_a_twin_aggregate_rejects_decide() {
        let widget = make_widget();
        let twin = make_widget();
        let store = InMemoryStore::builder()
            .projection(into_table::<Widgets>("widgets", &twin))
            .build();

        let error = create(&store, &widget, "w1", "a").await.unwrap_err();
        assert!(matches!(
            &error,
            Error::ProjectionAggregateMismatch { projection, aggregate_type }
                if projection == "widgets" && aggregate_type == "widget"
        ));
        assert_eq!(store.read_stream("w1").await.unwrap(), []);
    }

    #[tokio::test]
    async fn a_failing_projection_rolls_back_its_writes_and_reports_without_blocking_the_append() {
        let widget = make_widget();
        let errors = Arc::new(AtomicU32::new(0));
        let seen = Arc::clone(&errors);
        let projection =
            AggregateProjection::new("widgets", Arc::clone(&widget), |ctx: Ctx<'_>| {
                ctx.writer
                    .table::<Widgets>()
                    .insert("partial".into(), Some(named("x")));
                Box::pin(async { Err("boom".into()) })
            });
        let store = InMemoryStore::builder()
            .projection(projection)
            .on_projection_error(move |_, _| {
                seen.fetch_add(1, Ordering::SeqCst);
            })
            .build();

        let outcome = create(&store, &widget, "w1", "a").await.unwrap();
        assert!(matches!(outcome, DecideOutcome::Appended { .. }));
        assert_eq!(errors.load(Ordering::SeqCst), 1);
        assert_eq!(row::<Widgets>(&store, "partial"), None);
        assert_eq!(store.read_stream("w1").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_second_projection_runs_when_the_first_fails() {
        let widget = make_widget();
        let first = AggregateProjection::new("first", Arc::clone(&widget), |_: Ctx<'_>| {
            Box::pin(async { Err("boom".into()) })
        });
        let store = InMemoryStore::builder()
            .projection(first)
            .projection(into_table::<Second>("second", &widget))
            .on_projection_error(|_, _| {})
            .build();
        create(&store, &widget, "w1", "a").await.unwrap();

        assert_eq!(row::<Second>(&store, "w1"), Some(named("a")));
    }

    #[tokio::test]
    async fn rebuild_restores_every_row_and_is_idempotent() {
        let widget = make_widget();
        let store = InMemoryStore::builder()
            .projection(into_table::<Widgets>("widgets", &widget))
            .build();
        create(&store, &widget, "w1", "a").await.unwrap();
        create(&store, &widget, "w2", "b").await.unwrap();
        corrupt::<Widgets>(&store);

        let result = rebuild(&store, None).await.unwrap();
        assert_eq!(
            result,
            RebuildResult {
                projections: vec!["widgets".into()],
                streams: 2
            }
        );
        assert_eq!(row::<Widgets>(&store, "w1"), Some(named("a")));
        assert_eq!(row::<Widgets>(&store, "w2"), Some(named("b")));
        assert_eq!(row::<Widgets>(&store, "stale"), None);

        let again = rebuild(&store, None).await.unwrap();
        assert_eq!(again.streams, 2);
        assert_eq!(row::<Widgets>(&store, "w1"), Some(named("a")));
    }

    #[tokio::test]
    async fn rebuild_rejects_a_wipe_less_projection() {
        let widget = make_widget();
        let wipeless =
            AggregateProjection::new("wipeless", widget, |_: Ctx<'_>| Box::pin(async { Ok(()) }));
        let store = InMemoryStore::builder().projection(wipeless).build();

        let error = rebuild(&store, None).await.unwrap_err();
        assert!(
            matches!(&error, Error::ProjectionNotRebuildable { projection } if projection == "wipeless")
        );
    }

    #[tokio::test]
    async fn rebuild_of_a_named_projection_rebuilds_only_that_one() {
        let widget = make_widget();
        let store = InMemoryStore::builder()
            .projection(into_table::<First>("first", &widget))
            .projection(into_table::<Second>("second", &widget))
            .build();
        create(&store, &widget, "w1", "a").await.unwrap();
        corrupt::<First>(&store);
        corrupt::<Second>(&store);

        let result = rebuild(&store, Some("first")).await.unwrap();
        assert_eq!(
            result,
            RebuildResult {
                projections: vec!["first".into()],
                streams: 1
            }
        );
        assert_eq!(row::<First>(&store, "w1"), Some(named("a")));
        assert_eq!(row::<Second>(&store, "stale"), Some(named("garbage")));
    }

    #[tokio::test]
    async fn a_rebuild_waits_for_a_decide_holding_the_shared_lock() {
        let widget = make_widget();
        let log = Arc::new(Mutex::new(Vec::<&str>::new()));
        let gate = Arc::new(AtomicBool::new(false));
        let in_apply = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let projection = {
            let (log, gate, in_apply, release) = (
                Arc::clone(&log),
                Arc::clone(&gate),
                Arc::clone(&in_apply),
                Arc::clone(&release),
            );
            let wipe_log = Arc::clone(&log);
            AggregateProjection::new("widgets", Arc::clone(&widget), move |ctx: Ctx<'_>| {
                let gated = gate.swap(false, Ordering::SeqCst);
                let (log, in_apply, release) = (
                    Arc::clone(&log),
                    Arc::clone(&in_apply),
                    Arc::clone(&release),
                );
                Box::pin(async move {
                    if gated {
                        in_apply.notify_one();
                        release.notified().await;
                        log.lock().unwrap().push("decide-applied");
                    }
                    ctx.writer
                        .table::<Widgets>()
                        .insert(ctx.stream_id.to_owned(), ctx.state.clone());
                    Ok(())
                })
            })
            .with_wipe(move |writer: &mut Tables| {
                wipe_log.lock().unwrap().push("rebuild-wiped");
                writer.table::<Widgets>().clear();
                Box::pin(async { Ok(()) })
            })
        };
        let store = InMemoryStore::builder().projection(projection).build();
        create(&store, &widget, "w1", "a").await.unwrap();

        gate.store(true, Ordering::SeqCst);
        let (decided, rebuilt) = tokio::join!(create(&store, &widget, "w2", "b"), async {
            in_apply.notified().await;
            let (rebuilt, ()) = tokio::join!(rebuild(&store, None), async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                assert!(log.lock().unwrap().is_empty());
                release.notify_one();
            });
            rebuilt
        });
        decided.unwrap();
        rebuilt.unwrap();

        assert_eq!(*log.lock().unwrap(), ["decide-applied", "rebuild-wiped"]);
        assert_eq!(row::<Widgets>(&store, "w1"), Some(named("a")));
        assert_eq!(row::<Widgets>(&store, "w2"), Some(named("b")));
    }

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
