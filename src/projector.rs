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

/// What a [`CatchUpProjector`]'s `apply` receives for one event.
pub struct ProjectorContext<'a, E, W> {
    /// The event's row as stored.
    pub stored: &'a StoredEvent,
    /// `stored`'s event; decoded into the latest shape for a projector bound to an aggregate.
    pub event: &'a E,
    /// The store's writer, inside the transaction that advances the checkpoint.
    pub writer: &'a mut W,
}

/// A catch-up projector as the runners hold it: event type erased.
pub trait Projector<W>: Send + Sync {
    /// Checkpoint key; unique among the projectors started together.
    fn name(&self) -> &str;
    /// `None`: every aggregate type.
    fn aggregate_type(&self) -> Option<&str>;
    /// Whether it has a wipe, so [`rebuild_projector`] accepts it.
    fn is_rebuildable(&self) -> bool;
    /// Only called when `is_rebuildable`.
    fn wipe<'a>(&'a self, writer: &'a mut W) -> BoxFuture<'a, Result<(), BoxError>>;
    /// Applies one stored event through `writer`.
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

/// [`ProjectorOptions`]' default batch size: 100.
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

/// Called with a failed pass's error and the projector's name.
pub type ProjectorErrorHandler = Arc<dyn Fn(&Error, &str) + Send + Sync>;

/// Scheduling of [`start_projectors`]; [`Default`]: 1 s interval, [`DEFAULT_BATCH_SIZE`], errors
/// logged at `error` level.
pub struct ProjectorOptions {
    /// Pause between passes when not woken.
    pub interval: Duration,
    /// Events read per batch.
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

/// One projector's progress, from [`ProjectorsHandle::status`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectorStatus {
    /// [`Projector::name`].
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
