use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::aggregate::Aggregate;
use crate::errors::{BoxError, Error};
use crate::events::Event;
use crate::store::{BoxFuture, EventStore, EventStoreTransaction, GlobalReadOptions};
use crate::types::{BaseEvent, StoredEvent};

pub struct ProjectorContext<'a, E, W> {
    pub stored: &'a StoredEvent,
    /// `stored`'s event; decoded into the latest shape for a projector bound to an aggregate.
    pub event: &'a E,
    pub writer: &'a mut W,
}

/// A catch-up projector as the runners hold it: event type erased.
pub trait Projector<W>: Send + Sync {
    fn name(&self) -> &str;
    /// `None`: every aggregate type.
    fn aggregate_type(&self) -> Option<&str>;
    fn is_rebuildable(&self) -> bool;
    /// Only called when `is_rebuildable`.
    fn wipe<'a>(&'a self, writer: &'a mut W) -> BoxFuture<'a, Result<(), BoxError>>;
    fn apply<'a>(
        &'a self,
        stored: &'a StoredEvent,
        writer: &'a mut W,
    ) -> BoxFuture<'a, Result<(), BoxError>>;
}

type ApplyFn<E, W> = Box<
    dyn for<'a> Fn(ProjectorContext<'a, E, W>) -> BoxFuture<'a, Result<(), BoxError>> + Send + Sync,
>;
type WipeFn<W> =
    Box<dyn for<'a> Fn(&'a mut W) -> BoxFuture<'a, Result<(), BoxError>> + Send + Sync>;
type DecodeFn<E> = Box<dyn Fn(&StoredEvent) -> Result<E, Error> + Send + Sync>;

enum Source<E> {
    Log(fn(&StoredEvent) -> &E),
    Aggregate {
        aggregate_type: &'static str,
        decode: DecodeFn<E>,
    },
}

fn base_event(stored: &StoredEvent) -> &BaseEvent {
    &stored.event.event
}

/// Reads the log in global order from its checkpoint, applying each event in a transaction of its
/// own that also advances the checkpoint.
pub struct CatchUpProjector<E, W> {
    name: String,
    source: Source<E>,
    apply: ApplyFn<E, W>,
    wipe: Option<WipeFn<W>>,
}

impl<W> CatchUpProjector<BaseEvent, W> {
    /// Over every aggregate type, with events as stored.
    pub fn new(
        name: impl Into<String>,
        apply: impl for<'a> Fn(
            ProjectorContext<'a, BaseEvent, W>,
        ) -> BoxFuture<'a, Result<(), BoxError>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            name: name.into(),
            source: Source::Log(base_event),
            apply: Box::new(apply),
            wipe: None,
        }
    }
}

impl<E, W> CatchUpProjector<E, W> {
    /// Over `aggregate`'s type only, with events decoded and upcast by its registry.
    pub fn for_aggregate<S>(
        name: impl Into<String>,
        aggregate: Arc<Aggregate<S, E>>,
        apply: impl for<'a> Fn(ProjectorContext<'a, E, W>) -> BoxFuture<'a, Result<(), BoxError>>
        + Send
        + Sync
        + 'static,
    ) -> Self
    where
        S: Send + Sync + 'static,
        E: Event + Send + Sync + 'static,
    {
        Self {
            name: name.into(),
            source: Source::Aggregate {
                aggregate_type: aggregate.aggregate_type(),
                decode: Box::new(move |stored| {
                    aggregate.events().decode(stored).map(|timed| timed.event)
                }),
            },
            apply: Box::new(apply),
            wipe: None,
        }
    }

    /// Makes the projector rebuildable: `wipe` clears everything `apply` writes.
    #[must_use]
    pub fn with_wipe(
        mut self,
        wipe: impl for<'a> Fn(&'a mut W) -> BoxFuture<'a, Result<(), BoxError>> + Send + Sync + 'static,
    ) -> Self {
        self.wipe = Some(Box::new(wipe));
        self
    }
}

impl<E, W> Projector<W> for CatchUpProjector<E, W>
where
    E: Send + Sync + 'static,
    W: Send + Sync + 'static,
{
    fn name(&self) -> &str {
        &self.name
    }

    fn aggregate_type(&self) -> Option<&str> {
        match &self.source {
            Source::Log(_) => None,
            Source::Aggregate { aggregate_type, .. } => Some(aggregate_type),
        }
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

    fn apply<'a>(
        &'a self,
        stored: &'a StoredEvent,
        writer: &'a mut W,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        match &self.source {
            Source::Log(event_of) => (self.apply)(ProjectorContext {
                stored,
                event: event_of(stored),
                writer,
            }),
            Source::Aggregate { decode, .. } => Box::pin(async move {
                let event = decode(stored)?;
                (self.apply)(ProjectorContext {
                    stored,
                    event: &event,
                    writer,
                })
                .await
            }),
        }
    }
}

pub const DEFAULT_BATCH_SIZE: NonZeroUsize = match NonZeroUsize::new(100) {
    Some(size) => size,
    None => unreachable!(),
};

fn global_from<W>(
    projector: &dyn Projector<W>,
    from_position: u64,
    batch_size: NonZeroUsize,
) -> GlobalReadOptions {
    GlobalReadOptions {
        from_position,
        limit: batch_size.get(),
        aggregate_type: projector.aggregate_type().map(str::to_owned),
    }
}

fn failed(projector: &str) -> impl FnOnce(BoxError) -> Error + '_ {
    move |source| Error::ProjectionFailed {
        projection: projector.to_owned(),
        source,
    }
}

/// One pass to the end of the log; returns how many events it applied. Each event is applied
/// while holding the projector's checkpoint lock, in the transaction that advances the
/// checkpoint, so concurrent runners apply each event exactly once.
///
/// # Errors
///
/// [`Error::ProjectionFailed`] when `apply` fails, leaving the checkpoint at the last applied
/// event; any store error.
pub async fn run_projector<St: EventStore>(
    store: &St,
    projector: &dyn Projector<St::Writer>,
    batch_size: NonZeroUsize,
) -> Result<usize, Error> {
    let name = projector.name();
    let mut options = global_from(projector, 0, batch_size);
    let mut consumed = 0;

    loop {
        let mut checkpoint = store.read_checkpoint(name).await?;
        options.from_position = checkpoint;
        let batch = store.read_global(&options).await?;
        let mut raced = false;
        for stored in &batch {
            let mut tx = store.begin().await?;
            // Another runner of this projector moved the checkpoint since this batch was read.
            if tx.lock_checkpoint(name).await? != checkpoint {
                raced = true;
                break;
            }
            projector
                .apply(stored, tx.writer())
                .await
                .map_err(failed(name))?;
            tx.write_checkpoint(name, stored.global_position).await?;
            tx.commit().await?;
            checkpoint = stored.global_position;
            consumed += 1;
        }
        if !raced && batch.len() < batch_size.get() {
            return Ok(consumed);
        }
    }
}

/// Wipes the projector and replays the log from position 0, in one transaction holding the
/// projector's exclusive lock and its checkpoint lock; returns how many events it replayed.
/// A runner applying an event finishes first; one that read its batch before the rebuild drops
/// it, since the checkpoint moved.
///
/// # Errors
///
/// [`Error::ProjectionNotRebuildable`] when the projector has no wipe, before any lock;
/// [`Error::ProjectionFailed`] when the wipe or an `apply` fails, rolling everything back; any
/// store error.
pub async fn rebuild_projector<St: EventStore>(
    store: &St,
    projector: &dyn Projector<St::Writer>,
    batch_size: NonZeroUsize,
) -> Result<usize, Error> {
    let name = projector.name();
    if !projector.is_rebuildable() {
        return Err(Error::ProjectionNotRebuildable {
            projection: name.to_owned(),
        });
    }

    let mut tx = store.begin().await?;
    tx.lock_projection_exclusive(name).await?;
    tx.lock_checkpoint(name).await?;
    projector.wipe(tx.writer()).await.map_err(failed(name))?;

    let mut options = global_from(projector, 0, batch_size);
    let mut replayed = 0;
    loop {
        let batch = tx.read_global(&options).await?;
        for stored in &batch {
            projector
                .apply(stored, tx.writer())
                .await
                .map_err(failed(name))?;
            options.from_position = stored.global_position;
            replayed += 1;
        }
        if batch.len() < batch_size.get() {
            break;
        }
    }
    tx.write_checkpoint(name, options.from_position).await?;
    tx.commit().await?;
    Ok(replayed)
}

pub type ProjectorErrorHandler = Arc<dyn Fn(&Error, &str) + Send + Sync>;

pub struct ProjectorOptions {
    /// Pause between passes when not woken.
    pub interval: Duration,
    pub batch_size: NonZeroUsize,
    /// Called with the error and the projector's name; the pass moves on to the next projector.
    pub on_error: ProjectorErrorHandler,
}

impl Default for ProjectorOptions {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(1),
            batch_size: DEFAULT_BATCH_SIZE,
            on_error: Arc::new(|error, name| {
                log::error!("graven: projector {name} failed: {error}");
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectorStatus {
    pub name: String,
    /// The projector's checkpoint.
    pub position: u64,
    /// Events committed past the checkpoint, across every aggregate type.
    pub lag: u64,
}

#[derive(Default)]
struct Signals {
    wake: Notify,
    stop: Notify,
}

/// Dropping it stops the scheduler after its pass in progress, without waiting for it.
pub struct ProjectorsHandle<St: EventStore> {
    store: St,
    projectors: Arc<[Arc<dyn Projector<St::Writer>>]>,
    signals: Arc<Signals>,
    task: Option<JoinHandle<()>>,
}

/// Runs a pass over `projectors` now, then one per `interval` or `wake`, on a spawned task.
///
/// # Errors
///
/// [`Error::DuplicateProjector`] when two projectors share a name.
///
/// # Panics
///
/// Outside a tokio runtime.
pub fn start_projectors<St>(
    store: St,
    projectors: Vec<Arc<dyn Projector<St::Writer>>>,
    options: ProjectorOptions,
) -> Result<ProjectorsHandle<St>, Error>
where
    St: EventStore + Clone + 'static,
    St::Writer: 'static,
{
    let mut seen = HashSet::with_capacity(projectors.len());
    if let Some(duplicate) = projectors.iter().find(|p| !seen.insert(p.name())) {
        return Err(Error::DuplicateProjector {
            name: duplicate.name().to_owned(),
        });
    }

    let projectors: Arc<[_]> = projectors.into();
    let signals = Arc::new(Signals::default());
    let task = tokio::spawn(schedule(
        store.clone(),
        Arc::clone(&projectors),
        Arc::clone(&signals),
        options,
    ));
    Ok(ProjectorsHandle {
        store,
        projectors,
        signals,
        task: Some(task),
    })
}

async fn schedule<St: EventStore>(
    store: St,
    projectors: Arc<[Arc<dyn Projector<St::Writer>>]>,
    signals: Arc<Signals>,
    options: ProjectorOptions,
) {
    loop {
        for projector in projectors.iter() {
            if let Err(error) = run_projector(&store, projector.as_ref(), options.batch_size).await
            {
                (options.on_error)(&error, projector.name());
            }
        }
        // A `Notify` keeps one permit when nobody waits, so wakes and a stop arriving during the
        // pass are seen here, and any number of wakes coalesce into one more pass.
        tokio::select! {
            biased;
            () = signals.stop.notified() => return,
            () = signals.wake.notified() => {}
            () = tokio::time::sleep(options.interval) => {}
        }
    }
}

impl<St: EventStore> ProjectorsHandle<St> {
    /// Runs a pass now, or one more right after the pass in progress.
    pub fn wake(&self) {
        self.signals.wake.notify_one();
    }

    /// Stops the scheduler and waits for its pass in progress. A panic in that pass resumes here.
    pub async fn stop(&mut self) {
        self.signals.stop.notify_one();
        if let Some(task) = self.task.take()
            && let Err(error) = task.await
            && error.is_panic()
        {
            std::panic::resume_unwind(error.into_panic());
        }
    }

    /// Each projector's checkpoint and lag, in registration order.
    ///
    /// # Errors
    ///
    /// Any store error.
    pub async fn status(&self) -> Result<Vec<ProjectorStatus>, Error> {
        let mut checkpoints = Vec::with_capacity(self.projectors.len());
        for projector in self.projectors.iter() {
            checkpoints.push(self.store.read_checkpoint(projector.name()).await?);
        }
        // Read last: it only grows, so it is at least every checkpoint read above.
        let position = self.store.current_position().await?;
        Ok(self
            .projectors
            .iter()
            .zip(checkpoints)
            .map(|(projector, checkpoint)| ProjectorStatus {
                name: projector.name().to_owned(),
                position: checkpoint,
                lag: position.saturating_sub(checkpoint),
            })
            .collect())
    }
}

impl<St: EventStore> Drop for ProjectorsHandle<St> {
    fn drop(&mut self) {
        self.signals.stop.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::*;
    use crate::events::{EventFamily, EventRegistry};
    use crate::memory::InMemoryStore;
    use crate::memory_tables::{Table, Tables};
    use crate::types::{AppendRequest, EventMetadata, EventToAppend, ExpectedVersion};

    type Ctx<'a> = ProjectorContext<'a, BaseEvent, Tables>;
    type Log = Arc<Mutex<Vec<String>>>;

    fn event(event_id: &str) -> EventToAppend {
        EventToAppend {
            event_id: event_id.into(),
            event_type: "widget.created".into(),
            event_revision: 1,
            payload: json!({}),
            occurred_at: jiff::Timestamp::now(),
        }
    }

    fn request(stream_id: &str, aggregate_type: &str, events: Vec<EventToAppend>) -> AppendRequest {
        AppendRequest {
            stream_id: stream_id.into(),
            aggregate_type: aggregate_type.into(),
            expected: ExpectedVersion::NoStream,
            events,
            metadata: EventMetadata {
                correlation_id: "c1".into(),
                causation_id: None,
                actor: None,
            },
        }
    }

    async fn store_with(event_ids: &[&str]) -> InMemoryStore {
        let store = InMemoryStore::new();
        store
            .append(request(
                "s1",
                "widget",
                event_ids.iter().map(|id| event(id)).collect(),
            ))
            .await
            .unwrap();
        store
    }

    async fn append_one(store: &InMemoryStore, event_id: &str) {
        store
            .append(request(event_id, "widget", vec![event(event_id)]))
            .await
            .unwrap();
    }

    fn rows(log: &Log) -> Vec<String> {
        log.lock().unwrap().clone()
    }

    /// Records each event id in `log`.
    fn collector(name: &str, log: &Log) -> CatchUpProjector<BaseEvent, Tables> {
        let log = Arc::clone(log);
        CatchUpProjector::new(name, move |ctx: Ctx<'_>| {
            log.lock().unwrap().push(ctx.stored.event_id.clone());
            Box::pin(async { Ok(()) })
        })
    }

    fn noop(name: &str) -> Arc<dyn Projector<Tables>> {
        Arc::new(CatchUpProjector::new(name, |_: Ctx<'_>| {
            Box::pin(async { Ok(()) })
        }))
    }

    #[tokio::test]
    async fn consumes_every_appended_event_and_advances_the_checkpoint() {
        let store = store_with(&["e1", "e2", "e3"]).await;
        let log = Log::default();
        let projector = collector("collector", &log);

        let consumed = run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
            .await
            .unwrap();
        assert_eq!(consumed, 3);
        assert_eq!(rows(&log), ["e1", "e2", "e3"]);
        assert_eq!(store.read_checkpoint("collector").await.unwrap(), 3);

        let second = run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
            .await
            .unwrap();
        assert_eq!(second, 0);
    }

    #[tokio::test]
    async fn batches_smaller_than_the_log_still_reach_its_end() {
        let store = store_with(&["e1", "e2", "e3"]).await;
        let log = Log::default();
        let projector = collector("collector", &log);

        let batch = NonZeroUsize::new(2).unwrap();
        assert_eq!(run_projector(&store, &projector, batch).await.unwrap(), 3);
        assert_eq!(rows(&log), ["e1", "e2", "e3"]);
    }

    #[tokio::test]
    async fn two_concurrent_runners_of_one_projector_apply_each_event_exactly_once() {
        let store = store_with(&["e1", "e2", "e3"]).await;
        let log = Log::default();
        let projector = {
            let log = Arc::clone(&log);
            CatchUpProjector::new("collector", move |ctx: Ctx<'_>| {
                log.lock().unwrap().push(ctx.stored.event_id.clone());
                Box::pin(async {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    Ok(())
                })
            })
        };

        let (a, b) = tokio::join!(
            run_projector(&store, &projector, DEFAULT_BATCH_SIZE),
            run_projector(&store, &projector, DEFAULT_BATCH_SIZE),
        );
        assert_eq!(rows(&log), ["e1", "e2", "e3"]);
        assert_eq!(a.unwrap() + b.unwrap(), 3);
        assert_eq!(store.read_checkpoint("collector").await.unwrap(), 3);
    }

    #[tokio::test]
    async fn leaves_the_checkpoint_at_the_last_successful_event_when_apply_fails() {
        let store = store_with(&["e1", "e2", "e3"]).await;
        let log = Log::default();
        let projector = {
            let log = Arc::clone(&log);
            CatchUpProjector::new("collector", move |ctx: Ctx<'_>| {
                let failed = ctx.stored.event_id == "e2";
                if !failed {
                    log.lock().unwrap().push(ctx.stored.event_id.clone());
                }
                Box::pin(async move { if failed { Err("boom".into()) } else { Ok(()) } })
            })
        };

        let error = run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
            .await
            .unwrap_err();
        assert!(matches!(
            &error,
            Error::ProjectionFailed { projection, source }
                if projection == "collector" && source.to_string() == "boom"
        ));
        assert_eq!(rows(&log), ["e1"]);
        assert_eq!(store.read_checkpoint("collector").await.unwrap(), 1);
    }

    #[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
    struct Provisioned {
        minutes: u64,
        source: String,
    }

    #[derive(Deserialize)]
    struct ProvisionedV1 {
        minutes: u64,
    }

    #[derive(Serialize, Debug, PartialEq)]
    #[serde(untagged)]
    enum WalletEvent {
        Provisioned(Provisioned),
    }

    impl Event for WalletEvent {
        fn event_type(&self) -> &'static str {
            "wallet.provisioned"
        }
    }

    #[tokio::test]
    async fn a_projector_bound_to_an_aggregate_receives_the_upcast_payload_of_its_type_only() {
        let events = EventRegistry::builder()
            .family(
                EventFamily::new("wallet.provisioned", 2, WalletEvent::Provisioned).upcaster(
                    1,
                    |v1: ProvisionedV1| Provisioned {
                        minutes: v1.minutes,
                        source: "legacy".into(),
                    },
                ),
            )
            .build()
            .unwrap();
        let wallet = Arc::new(Aggregate::new("wallet", events, (), |(), _| ()));
        let store = store_with(&["widget-1"]).await;
        store
            .append(request(
                "wallet-legacy",
                "wallet",
                vec![EventToAppend {
                    event_id: "evt-1".into(),
                    event_type: "wallet.provisioned".into(),
                    event_revision: 1,
                    payload: json!({ "minutes": 50 }),
                    occurred_at: "2025-01-01T00:00:00Z".parse().unwrap(),
                }],
            ))
            .await
            .unwrap();

        let payloads = Arc::new(Mutex::new(Vec::new()));
        let projector = {
            let payloads = Arc::clone(&payloads);
            CatchUpProjector::for_aggregate(
                "wallet-provisioned",
                wallet,
                move |ctx: ProjectorContext<'_, WalletEvent, Tables>| {
                    let WalletEvent::Provisioned(p) = ctx.event;
                    payloads.lock().unwrap().push(p.clone());
                    Box::pin(async { Ok(()) })
                },
            )
        };

        assert_eq!(
            run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            *payloads.lock().unwrap(),
            [Provisioned {
                minutes: 50,
                source: "legacy".into()
            }]
        );
    }

    struct Seen;
    impl Table for Seen {
        type Row = u64;
    }

    /// Writes each event's position into `Seen`, keyed by event id; rebuildable.
    fn into_seen(name: &str) -> CatchUpProjector<BaseEvent, Tables> {
        CatchUpProjector::new(name, |ctx: Ctx<'_>| {
            ctx.writer
                .table::<Seen>()
                .insert(ctx.stored.event_id.clone(), ctx.stored.global_position);
            Box::pin(async { Ok(()) })
        })
        .with_wipe(|writer: &mut Tables| {
            writer.table::<Seen>().clear();
            Box::pin(async { Ok(()) })
        })
    }

    fn seen(store: &InMemoryStore) -> Vec<(String, u64)> {
        let mut rows: Vec<_> = store.with_tables(|t| {
            t.table::<Seen>()
                .iter()
                .map(|(k, v)| (k.clone(), *v))
                .collect()
        });
        rows.sort();
        rows
    }

    #[tokio::test]
    async fn rebuild_wipes_and_replays_from_position_zero() {
        let store = store_with(&["e1", "e2"]).await;
        let projector = into_seen("seen");
        run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
            .await
            .unwrap();
        store.with_tables(|t| {
            let rows = t.table::<Seen>();
            rows.remove("e1");
            rows.insert("stale".into(), 99);
        });

        let batch = NonZeroUsize::new(1).unwrap();
        assert_eq!(
            rebuild_projector(&store, &projector, batch).await.unwrap(),
            2
        );
        assert_eq!(seen(&store), [("e1".into(), 1), ("e2".into(), 2)]);
        assert_eq!(store.read_checkpoint("seen").await.unwrap(), 2);

        append_one(&store, "e3").await;
        assert_eq!(
            run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn rebuild_rejects_a_wipe_less_projector() {
        let store = store_with(&["e1"]).await;
        let projector = collector("collector", &Log::default());

        let error = rebuild_projector(&store, &projector, DEFAULT_BATCH_SIZE)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::ProjectionNotRebuildable { projection } if projection == "collector")
        );
    }

    #[tokio::test]
    async fn a_failing_rebuild_leaves_the_read_model_and_checkpoint_as_they_were() {
        let store = store_with(&["e1", "e2"]).await;
        run_projector(&store, &into_seen("seen"), DEFAULT_BATCH_SIZE)
            .await
            .unwrap();
        let failing = CatchUpProjector::new("seen", |ctx: Ctx<'_>| {
            let fail = ctx.stored.event_id == "e2";
            Box::pin(async move { if fail { Err("boom".into()) } else { Ok(()) } })
        })
        .with_wipe(|writer: &mut Tables| {
            writer.table::<Seen>().clear();
            Box::pin(async { Ok(()) })
        });

        let error = rebuild_projector(&store, &failing, DEFAULT_BATCH_SIZE)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::ProjectionFailed { .. }));
        assert_eq!(seen(&store), [("e1".into(), 1), ("e2".into(), 2)]);
        assert_eq!(store.read_checkpoint("seen").await.unwrap(), 2);
    }

    #[tokio::test]
    async fn a_runner_holding_a_batch_read_before_a_rebuild_drops_it() {
        let store = store_with(&["e1", "e2"]).await;
        let in_apply = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let applied = Arc::new(AtomicUsize::new(0));
        let projector = {
            let (in_apply, release, applied) = (
                Arc::clone(&in_apply),
                Arc::clone(&release),
                Arc::clone(&applied),
            );
            CatchUpProjector::new("seen", move |ctx: Ctx<'_>| {
                let first = applied.fetch_add(1, Ordering::SeqCst) == 0;
                let (in_apply, release) = (Arc::clone(&in_apply), Arc::clone(&release));
                Box::pin(async move {
                    if first {
                        in_apply.notify_one();
                        release.notified().await;
                    }
                    ctx.writer
                        .table::<Seen>()
                        .insert(ctx.stored.event_id.clone(), ctx.stored.global_position);
                    Ok(())
                })
            })
            .with_wipe(|writer: &mut Tables| {
                writer.table::<Seen>().clear();
                Box::pin(async { Ok(()) })
            })
        };

        let (ran, rebuilt) = tokio::join!(
            run_projector(&store, &projector, DEFAULT_BATCH_SIZE),
            async {
                in_apply.notified().await;
                let (rebuilt, ()) = tokio::join!(
                    rebuild_projector(&store, &projector, DEFAULT_BATCH_SIZE),
                    async {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        release.notify_one();
                    }
                );
                rebuilt
            }
        );
        // The runner applied e1, then found the checkpoint moved by the rebuild and stopped.
        assert_eq!(ran.unwrap(), 1);
        assert_eq!(rebuilt.unwrap(), 2);
        assert_eq!(applied.load(Ordering::SeqCst), 3);
        assert_eq!(seen(&store), [("e1".into(), 1), ("e2".into(), 2)]);
        assert_eq!(store.read_checkpoint("seen").await.unwrap(), 2);
    }

    #[tokio::test]
    async fn start_rejects_two_projectors_sharing_a_name() {
        let result = start_projectors(
            InMemoryStore::new(),
            vec![noop("dup"), noop("dup")],
            ProjectorOptions::default(),
        );
        assert!(matches!(result, Err(Error::DuplicateProjector { name }) if name == "dup"));
    }

    #[tokio::test]
    async fn wake_runs_a_pass_and_status_reports_lag() {
        let store = InMemoryStore::new();
        let log = Log::default();
        // An interval far beyond the test: only the initial pass and wake() run a pass.
        let options = ProjectorOptions {
            interval: Duration::from_secs(1_000_000),
            ..ProjectorOptions::default()
        };
        let mut handle = start_projectors(
            store.clone(),
            vec![Arc::new(collector("collector", &log))],
            options,
        )
        .unwrap();
        tokio::task::yield_now().await;

        append_one(&store, "e1").await;
        assert_eq!(
            handle.status().await.unwrap(),
            [ProjectorStatus {
                name: "collector".into(),
                position: 0,
                lag: 1
            }]
        );
        handle.wake();
        while rows(&log).is_empty() {
            tokio::task::yield_now().await;
        }
        // stop() awaits the pass in progress, so its checkpoint write has committed.
        handle.stop().await;

        assert_eq!(rows(&log), ["e1"]);
        assert_eq!(
            handle.status().await.unwrap(),
            [ProjectorStatus {
                name: "collector".into(),
                position: 1,
                lag: 0
            }]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_interval_tick_runs_a_pass_and_reports_a_failing_projector_to_on_error() {
        let store = store_with(&["e1"]).await;
        let failing: Arc<dyn Projector<Tables>> =
            Arc::new(CatchUpProjector::new("failing", |_: Ctx<'_>| {
                Box::pin(async { Err("boom".into()) })
            }));
        let (sender, mut errors) = tokio::sync::mpsc::unbounded_channel();
        let options = ProjectorOptions {
            interval: Duration::from_millis(100),
            batch_size: DEFAULT_BATCH_SIZE,
            on_error: Arc::new(move |error, name| {
                let failed = matches!(error, Error::ProjectionFailed { .. });
                sender
                    .send((tokio::time::Instant::now(), failed, name.to_owned()))
                    .unwrap();
            }),
        };
        let mut handle = start_projectors(store, vec![failing], options).unwrap();

        let (first, failed, name) = errors.recv().await.unwrap();
        assert!(failed);
        assert_eq!(name, "failing");
        let (second, failed, name) = errors.recv().await.unwrap();
        assert!(failed);
        assert_eq!(name, "failing");
        assert_eq!(second - first, Duration::from_millis(100));

        handle.stop().await;
    }

    #[tokio::test]
    async fn wake_during_a_pass_runs_one_more_pass_after_it_never_alongside() {
        let store = InMemoryStore::new();
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let log = Log::default();
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let slow = {
            let (started, release, log, in_flight, max_in_flight) = (
                Arc::clone(&started),
                Arc::clone(&release),
                Arc::clone(&log),
                Arc::clone(&in_flight),
                Arc::clone(&max_in_flight),
            );
            CatchUpProjector::new("slow", move |ctx: Ctx<'_>| {
                let (started, release, log, in_flight, max_in_flight) = (
                    Arc::clone(&started),
                    Arc::clone(&release),
                    Arc::clone(&log),
                    Arc::clone(&in_flight),
                    Arc::clone(&max_in_flight),
                );
                Box::pin(async move {
                    let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    max_in_flight.fetch_max(now, Ordering::SeqCst);
                    if ctx.stored.event_id == "e1" {
                        started.notify_one();
                        release.notified().await;
                    }
                    log.lock().unwrap().push(ctx.stored.event_id.clone());
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    Ok(())
                })
            })
        };

        append_one(&store, "e1").await;
        let options = ProjectorOptions {
            interval: Duration::from_secs(1_000_000),
            ..ProjectorOptions::default()
        };
        let mut handle = start_projectors(store.clone(), vec![Arc::new(slow)], options).unwrap();
        started.notified().await;

        // e2 lands after the first pass read its batch, so only a woken pass can apply it.
        append_one(&store, "e2").await;
        handle.wake();
        handle.wake();
        release.notify_one();

        tokio::time::timeout(Duration::from_secs(5), async {
            while rows(&log).len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        handle.stop().await;
        assert_eq!(rows(&log), ["e1", "e2"]);
        assert_eq!(max_in_flight.load(Ordering::SeqCst), 1);
    }
}
