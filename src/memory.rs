use std::collections::{HashMap, HashSet};
use std::future::ready;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::{OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

use crate::adapter::{
    assert_expected_version, build_stored_events, default_projection_error_handler,
};
use crate::errors::Error;
use crate::memory_tables::{Tables, commit_tables};
use crate::store::{
    EventStore, EventStoreTransaction, GlobalReadOptions, Projection, ProjectionErrorContext,
    ProjectionErrorHandler,
};
use crate::types::{AppendRequest, AppendResult, StoredEvent};

type Clock = Arc<dyn Fn() -> jiff::Timestamp + Send + Sync>;

/// An event store held in process memory; clones share one store.
#[derive(Clone)]
pub struct InMemoryStore {
    shared: Arc<Shared>,
}

struct Shared {
    root: Mutex<RootState>,
    /// Serialises position allocation across transactions, mirroring the SQL positions row lock.
    position_lock: Arc<tokio::sync::Mutex<()>>,
    clock: Clock,
    projections: Vec<Arc<dyn Projection<Tables>>>,
    on_projection_error: ProjectionErrorHandler,
}

#[derive(Default)]
struct RootState {
    streams: HashMap<String, u64>,
    events: Vec<StoredEvent>,
    event_ids: HashSet<String>,
    checkpoints: HashMap<String, u64>,
    position: u64,
    tables: Tables,
    stream_locks: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
    projection_locks: HashMap<String, Arc<RwLock<()>>>,
    checkpoint_locks: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
}

impl Shared {
    // Never held across an `.await`.
    fn root(&self) -> MutexGuard<'_, RootState> {
        self.root.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub struct InMemoryStoreBuilder {
    projections: Vec<Arc<dyn Projection<Tables>>>,
    on_projection_error: ProjectionErrorHandler,
    clock: Clock,
}

impl InMemoryStoreBuilder {
    /// Registers an inline projection; projections run in registration order.
    #[must_use]
    pub fn projection(mut self, projection: impl Projection<Tables> + 'static) -> Self {
        self.projections.push(Arc::new(projection));
        self
    }

    #[must_use]
    pub fn on_projection_error(
        mut self,
        handler: impl Fn(&(dyn std::error::Error + Send + Sync + 'static), ProjectionErrorContext<'_>)
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.on_projection_error = Arc::new(handler);
        self
    }

    #[must_use]
    pub fn clock(mut self, clock: impl Fn() -> jiff::Timestamp + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    #[must_use]
    pub fn build(self) -> InMemoryStore {
        InMemoryStore {
            shared: Arc::new(Shared {
                root: Mutex::default(),
                position_lock: Arc::default(),
                clock: self.clock,
                projections: self.projections,
                on_projection_error: self.on_projection_error,
            }),
        }
    }
}

impl Default for InMemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryStore {
    #[must_use]
    pub fn new() -> Self {
        Self::builder().build()
    }

    #[must_use]
    pub fn builder() -> InMemoryStoreBuilder {
        InMemoryStoreBuilder {
            projections: Vec::new(),
            on_projection_error: Arc::new(default_projection_error_handler),
            clock: Arc::new(jiff::Timestamp::now),
        }
    }

    /// Runs `f` on the committed tables, writing them directly.
    pub fn with_tables<R>(&self, f: impl FnOnce(&mut Tables) -> R) -> R {
        f(&mut self.shared.root().tables)
    }
}

// Both readers rely on event order: root events are pushed in commit order under the position
// lock, and a transaction's pending events all follow `root.position`, so committed ++ pending
// is already in global-position and per-stream version order.

fn stream_of<'a>(
    events: impl Iterator<Item = &'a StoredEvent>,
    stream_id: &str,
) -> Vec<StoredEvent> {
    events
        .filter(|e| e.stream_id == stream_id)
        .cloned()
        .collect()
}

fn global_of<'a>(
    events: impl Iterator<Item = &'a StoredEvent>,
    options: &GlobalReadOptions,
) -> Vec<StoredEvent> {
    events
        .filter(|e| {
            e.global_position > options.from_position
                && options
                    .aggregate_type
                    .as_deref()
                    .is_none_or(|t| e.aggregate_type == t)
        })
        .take(options.limit)
        .cloned()
        .collect()
}

fn stream_ids_of<'a>(
    events: impl Iterator<Item = &'a StoredEvent>,
    aggregate_type: &str,
) -> Vec<String> {
    let mut seen = HashSet::new();
    events
        .filter(|e| e.aggregate_type == aggregate_type && seen.insert(e.stream_id.as_str()))
        .map(|e| e.stream_id.clone())
        .collect()
}

impl EventStore for InMemoryStore {
    type Writer = Tables;
    type Transaction = InMemoryTransaction;

    fn begin(&self) -> impl Future<Output = Result<InMemoryTransaction, Error>> + Send {
        ready(Ok(InMemoryTransaction {
            shared: Arc::clone(&self.shared),
            pending_events: Vec::new(),
            pending_count: 0,
            pending_event_ids: HashSet::new(),
            pending_stream_versions: HashMap::new(),
            pending_checkpoints: HashMap::new(),
            locked_streams: HashSet::new(),
            locked_checkpoints: HashSet::new(),
            guards: Vec::new(),
            shared_projections: HashMap::new(),
            exclusive_projections: HashMap::new(),
            position_locked: false,
            staged: None,
        }))
    }

    async fn append(&self, request: AppendRequest) -> Result<AppendResult, Error> {
        let mut tx = self.begin().await?;
        let result = tx.append(request).await?;
        tx.commit().await?;
        Ok(result)
    }

    async fn write_checkpoint(&self, projector_name: &str, position: u64) -> Result<(), Error> {
        let mut tx = self.begin().await?;
        tx.write_checkpoint(projector_name, position).await?;
        tx.commit().await
    }

    fn read_stream(
        &self,
        stream_id: &str,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
        ready(Ok(stream_of(self.shared.root().events.iter(), stream_id)))
    }

    fn read_global(
        &self,
        options: &GlobalReadOptions,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
        ready(Ok(global_of(self.shared.root().events.iter(), options)))
    }

    fn read_stream_ids(
        &self,
        aggregate_type: &str,
    ) -> impl Future<Output = Result<Vec<String>, Error>> + Send {
        ready(Ok(stream_ids_of(
            self.shared.root().events.iter(),
            aggregate_type,
        )))
    }

    fn current_position(&self) -> impl Future<Output = Result<u64, Error>> + Send {
        ready(Ok(self.shared.root().position))
    }

    fn read_checkpoint(
        &self,
        projector_name: &str,
    ) -> impl Future<Output = Result<u64, Error>> + Send {
        let position = self.shared.root().checkpoints.get(projector_name).copied();
        ready(Ok(position.unwrap_or(0)))
    }
}

struct Staged {
    baseline: Tables,
    working: Tables,
}

/// Dropping it without `commit` discards its writes and releases its locks.
pub struct InMemoryTransaction {
    shared: Arc<Shared>,
    pending_events: Vec<StoredEvent>,
    pending_count: u64,
    pending_event_ids: HashSet<String>,
    pending_stream_versions: HashMap<String, u64>,
    pending_checkpoints: HashMap<String, u64>,
    locked_streams: HashSet<String>,
    locked_checkpoints: HashSet<String>,
    /// Stream, checkpoint and position guards.
    guards: Vec<OwnedMutexGuard<()>>,
    shared_projections: HashMap<String, OwnedRwLockReadGuard<()>>,
    exclusive_projections: HashMap<String, OwnedRwLockWriteGuard<()>>,
    position_locked: bool,
    staged: Option<Staged>,
}

#[must_use]
pub struct InMemorySavepoint {
    tables: Option<Tables>,
    events_len: usize,
    pending_count: u64,
    pending_event_ids: HashSet<String>,
    pending_stream_versions: HashMap<String, u64>,
    pending_checkpoints: HashMap<String, u64>,
}

impl InMemoryTransaction {
    fn checkpoint(&self, projector_name: &str) -> u64 {
        if let Some(&position) = self.pending_checkpoints.get(projector_name) {
            return position;
        }
        self.shared
            .root()
            .checkpoints
            .get(projector_name)
            .copied()
            .unwrap_or(0)
    }

    async fn lock_projection(
        &mut self,
        projection_name: &str,
        exclusive: bool,
    ) -> Result<(), Error> {
        if self.exclusive_projections.contains_key(projection_name)
            || (!exclusive && self.shared_projections.contains_key(projection_name))
        {
            return Ok(());
        }
        // Upgrade by release-then-acquire: holding the read lock while queueing for the write
        // lock would wait on ourselves. Another writer may run in between, where SQL would
        // instead deadlock one of two upgrading holders.
        self.shared_projections.remove(projection_name);
        let lock = Arc::clone(
            self.shared
                .root()
                .projection_locks
                .entry(projection_name.to_owned())
                .or_default(),
        );
        if exclusive {
            let guard = lock.write_owned().await;
            self.exclusive_projections
                .insert(projection_name.to_owned(), guard);
        } else {
            let guard = lock.read_owned().await;
            self.shared_projections
                .insert(projection_name.to_owned(), guard);
        }
        Ok(())
    }
}

impl EventStoreTransaction for InMemoryTransaction {
    type Writer = Tables;
    type Savepoint = InMemorySavepoint;

    fn read_stream(
        &mut self,
        stream_id: &str,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
        let root = self.shared.root();
        ready(Ok(stream_of(
            root.events.iter().chain(&self.pending_events),
            stream_id,
        )))
    }

    fn read_global(
        &mut self,
        options: &GlobalReadOptions,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
        let root = self.shared.root();
        ready(Ok(global_of(
            root.events.iter().chain(&self.pending_events),
            options,
        )))
    }

    fn read_stream_ids(
        &mut self,
        aggregate_type: &str,
    ) -> impl Future<Output = Result<Vec<String>, Error>> + Send {
        let root = self.shared.root();
        ready(Ok(stream_ids_of(
            root.events.iter().chain(&self.pending_events),
            aggregate_type,
        )))
    }

    fn current_position(&mut self) -> impl Future<Output = Result<u64, Error>> + Send {
        ready(Ok(self.shared.root().position + self.pending_count))
    }

    fn read_checkpoint(
        &mut self,
        projector_name: &str,
    ) -> impl Future<Output = Result<u64, Error>> + Send {
        ready(Ok(self.checkpoint(projector_name)))
    }

    fn writer(&mut self) -> &mut Tables {
        let shared = &self.shared;
        &mut self
            .staged
            .get_or_insert_with(|| {
                let tables = shared.root().tables.clone();
                Staged {
                    baseline: tables.clone(),
                    working: tables,
                }
            })
            .working
    }

    fn projections(&self) -> &[Arc<dyn Projection<Tables>>] {
        &self.shared.projections
    }

    fn on_projection_error(
        &self,
        error: &(dyn std::error::Error + Send + Sync + 'static),
        context: ProjectionErrorContext<'_>,
    ) {
        (self.shared.on_projection_error)(error, context);
    }

    async fn append(&mut self, request: AppendRequest) -> Result<AppendResult, Error> {
        self.lock_stream(&request.stream_id).await?;

        let current = {
            let root = self.shared.root();
            let current = self
                .pending_stream_versions
                .get(&request.stream_id)
                .or_else(|| root.streams.get(&request.stream_id))
                .copied()
                .unwrap_or(0);
            assert_expected_version(&request, current)?;
            if let Some(event) = request.events.iter().find(|e| {
                root.event_ids.contains(&e.event_id) || self.pending_event_ids.contains(&e.event_id)
            }) {
                return Err(Error::DuplicateEventId {
                    stream_id: request.stream_id.clone(),
                    event_id: event.event_id.clone(),
                });
            }
            current
        };

        if !self.position_locked {
            let guard = Arc::clone(&self.shared.position_lock).lock_owned().await;
            self.guards.push(guard);
            self.position_locked = true;
        }
        let base = self.shared.root().position + self.pending_count;
        let stream_id = request.stream_id.clone();
        let stored = build_stored_events(request, base, current, (self.shared.clock)());
        let new_version = stored.last().map_or(current, |e| e.stream_version);
        for row in &stored {
            self.pending_events.push(row.clone());
            self.pending_event_ids.insert(row.event_id.clone());
            self.pending_count += 1;
        }
        self.pending_stream_versions.insert(stream_id, new_version);
        Ok(AppendResult {
            new_version,
            stored,
        })
    }

    fn write_checkpoint(
        &mut self,
        projector_name: &str,
        position: u64,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        self.pending_checkpoints
            .insert(projector_name.to_owned(), position);
        ready(Ok(()))
    }

    async fn lock_stream(&mut self, stream_id: &str) -> Result<(), Error> {
        if self.locked_streams.contains(stream_id) {
            return Ok(());
        }
        let lock = Arc::clone(
            self.shared
                .root()
                .stream_locks
                .entry(stream_id.to_owned())
                .or_default(),
        );
        self.guards.push(lock.lock_owned().await);
        self.locked_streams.insert(stream_id.to_owned());
        Ok(())
    }

    async fn lock_projection_shared(&mut self, projection_name: &str) -> Result<(), Error> {
        self.lock_projection(projection_name, false).await
    }

    async fn lock_projection_exclusive(&mut self, projection_name: &str) -> Result<(), Error> {
        self.lock_projection(projection_name, true).await
    }

    async fn lock_checkpoint(&mut self, projector_name: &str) -> Result<u64, Error> {
        if !self.locked_checkpoints.contains(projector_name) {
            let lock = Arc::clone(
                self.shared
                    .root()
                    .checkpoint_locks
                    .entry(projector_name.to_owned())
                    .or_default(),
            );
            self.guards.push(lock.lock_owned().await);
            self.locked_checkpoints.insert(projector_name.to_owned());
        }
        Ok(self.checkpoint(projector_name))
    }

    fn savepoint(&mut self) -> impl Future<Output = Result<InMemorySavepoint, Error>> + Send {
        ready(Ok(InMemorySavepoint {
            tables: self.staged.as_ref().map(|s| s.working.clone()),
            events_len: self.pending_events.len(),
            pending_count: self.pending_count,
            pending_event_ids: self.pending_event_ids.clone(),
            pending_stream_versions: self.pending_stream_versions.clone(),
            pending_checkpoints: self.pending_checkpoints.clone(),
        }))
    }

    fn release_savepoint(
        &mut self,
        savepoint: InMemorySavepoint,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        drop(savepoint);
        ready(Ok(()))
    }

    fn rollback_to_savepoint(
        &mut self,
        savepoint: InMemorySavepoint,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        if let Some(staged) = &mut self.staged {
            // Unstaged at the savepoint means nothing was written before it, so the working copy
            // returns to its baseline.
            staged.working = savepoint.tables.unwrap_or_else(|| staged.baseline.clone());
        }
        self.pending_events.truncate(savepoint.events_len);
        self.pending_count = savepoint.pending_count;
        self.pending_event_ids = savepoint.pending_event_ids;
        self.pending_stream_versions = savepoint.pending_stream_versions;
        self.pending_checkpoints = savepoint.pending_checkpoints;
        ready(Ok(()))
    }

    fn commit(self) -> impl Future<Output = Result<(), Error>> + Send {
        {
            let mut guard = self.shared.root();
            let root = &mut *guard;
            for event in self.pending_events {
                root.event_ids.insert(event.event_id.clone());
                root.events.push(event);
            }
            root.position += self.pending_count;
            root.streams.extend(self.pending_stream_versions);
            root.checkpoints.extend(self.pending_checkpoints);
            if let Some(staged) = &self.staged {
                commit_tables(&mut root.tables, &staged.baseline, &staged.working);
            }
        }
        // Lock guards drop here, after the root update.
        ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::aggregate::Aggregate;
    use crate::decide::{DecideOptions, DecideOutcome, Proposal, decide};
    use crate::events::{Event, EventFamily, EventRegistry};
    use crate::memory_tables::Table;
    use crate::projection::AggregateProjection;
    use crate::types::{EventMetadata, EventToAppend, ExpectedVersion};

    struct T;
    impl Table for T {
        type Row = i64;
    }

    fn event(event_id: &str, event_type: &str) -> EventToAppend {
        EventToAppend {
            event_id: event_id.into(),
            event_type: event_type.into(),
            event_revision: 1,
            payload: serde_json::json!({}),
            occurred_at: jiff::Timestamp::now(),
        }
    }

    fn request(
        stream_id: &str,
        aggregate_type: &str,
        expected: ExpectedVersion,
        events: Vec<EventToAppend>,
    ) -> AppendRequest {
        AppendRequest {
            stream_id: stream_id.into(),
            aggregate_type: aggregate_type.into(),
            expected,
            events,
            metadata: EventMetadata {
                correlation_id: "c".into(),
                causation_id: None,
                actor: None,
            },
        }
    }

    fn widget_created(stream_id: &str, expected: ExpectedVersion, event_id: &str) -> AppendRequest {
        request(
            stream_id,
            "widget",
            expected,
            vec![event(event_id, "widget.created")],
        )
    }

    fn all(from_position: u64, aggregate_type: Option<&str>) -> GlobalReadOptions {
        GlobalReadOptions {
            from_position,
            limit: 10,
            aggregate_type: aggregate_type.map(str::to_owned),
        }
    }

    fn ids(events: &[StoredEvent]) -> Vec<&str> {
        events.iter().map(|e| e.event_id.as_str()).collect()
    }

    #[tokio::test]
    async fn appends_and_reads_a_stream_in_version_order() {
        let store = InMemoryStore::new();
        let mut tx = store.begin().await.unwrap();
        tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
            .await
            .unwrap();
        let result = tx
            .append(widget_created("s1", ExpectedVersion::Exact(1), "e2"))
            .await
            .unwrap();
        tx.commit().await.unwrap();

        assert_eq!(result.new_version, 2);
        let events = store.read_stream("s1").await.unwrap();
        let versions: Vec<_> = events.iter().map(|e| e.stream_version).collect();
        assert_eq!(versions, [1, 2]);
        assert_eq!(store.current_position().await.unwrap(), 2);
    }

    #[tokio::test]
    async fn stale_version_is_rejected() {
        let store = InMemoryStore::new();
        store
            .append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
            .await
            .unwrap();

        let error = store
            .append(widget_created("s1", ExpectedVersion::Exact(0), "e2"))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::StaleStreamVersion {
                expected: 0,
                actual: 1,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn no_stream_against_an_existing_stream_is_stale_with_expected_0() {
        let store = InMemoryStore::new();
        store
            .append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
            .await
            .unwrap();

        let error = store
            .append(widget_created("s1", ExpectedVersion::NoStream, "e2"))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::StaleStreamVersion { expected: 0, .. }
        ));
    }

    #[tokio::test]
    async fn repeated_event_id_across_streams_is_rejected() {
        let store = InMemoryStore::new();
        store
            .append(widget_created("s1", ExpectedVersion::NoStream, "dup"))
            .await
            .unwrap();

        let error = store
            .append(widget_created("s2", ExpectedVersion::NoStream, "dup"))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::DuplicateEventId { stream_id, event_id } if stream_id == "s2" && event_id == "dup")
        );
    }

    #[tokio::test]
    async fn dropping_a_transaction_rolls_back_its_append() {
        let store = InMemoryStore::new();
        let mut tx = store.begin().await.unwrap();
        tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
            .await
            .unwrap();
        drop(tx);

        assert_eq!(store.read_stream("s1").await.unwrap(), []);
        assert_eq!(store.current_position().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn serialises_two_concurrent_appends_on_one_stream() {
        let store = InMemoryStore::new();
        let append = |event_id: &'static str| {
            let store = store.clone();
            async move {
                let mut tx = store.begin().await.unwrap();
                tx.lock_stream("s1").await.unwrap();
                let existing = tx.read_stream("s1").await.unwrap();
                let expected = existing.last().map_or(ExpectedVersion::NoStream, |e| {
                    ExpectedVersion::Exact(e.stream_version)
                });
                // Yield while holding the stream lock, so the other append queues on it.
                tokio::task::yield_now().await;
                tx.append(widget_created("s1", expected, event_id))
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
            }
        };

        tokio::join!(append("a"), append("b"));

        let events = store.read_stream("s1").await.unwrap();
        let versions: Vec<_> = events.iter().map(|e| e.stream_version).collect();
        assert_eq!(versions, [1, 2]);
        assert_eq!(store.current_position().await.unwrap(), 2);
    }

    #[tokio::test]
    async fn read_global_filters_by_aggregate_type_and_respects_from_position_and_limit() {
        let store = InMemoryStore::new();
        let mut tx = store.begin().await.unwrap();
        tx.append(request(
            "s1",
            "widget",
            ExpectedVersion::NoStream,
            vec![event("e1", "widget.created"), event("e2", "widget.created")],
        ))
        .await
        .unwrap();
        tx.append(request(
            "s2",
            "gadget",
            ExpectedVersion::NoStream,
            vec![event("e3", "gadget.created")],
        ))
        .await
        .unwrap();
        tx.commit().await.unwrap();

        let widgets = store.read_global(&all(0, Some("widget"))).await.unwrap();
        assert_eq!(ids(&widgets), ["e1", "e2"]);
        let after_one = store.read_global(&all(1, None)).await.unwrap();
        assert_eq!(ids(&after_one), ["e2", "e3"]);
        let limited = store
            .read_global(&GlobalReadOptions {
                from_position: 0,
                limit: 1,
                aggregate_type: None,
            })
            .await
            .unwrap();
        assert_eq!(ids(&limited), ["e1"]);
    }

    #[tokio::test]
    async fn read_global_with_no_filter_returns_every_aggregate_type() {
        let store = InMemoryStore::new();
        let mut tx = store.begin().await.unwrap();
        tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
            .await
            .unwrap();
        tx.append(request(
            "s2",
            "gadget",
            ExpectedVersion::NoStream,
            vec![event("e2", "gadget.created")],
        ))
        .await
        .unwrap();
        tx.commit().await.unwrap();

        let events = store.read_global(&all(0, None)).await.unwrap();
        assert_eq!(ids(&events), ["e1", "e2"]);
    }

    #[tokio::test]
    async fn read_global_in_a_transaction_sees_committed_and_pending_events() {
        let store = InMemoryStore::new();
        store
            .append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
            .await
            .unwrap();

        let mut tx = store.begin().await.unwrap();
        tx.append(widget_created("s2", ExpectedVersion::NoStream, "e2"))
            .await
            .unwrap();
        let seen = tx.read_global(&all(0, None)).await.unwrap();
        assert_eq!(ids(&seen), ["e1", "e2"]);
    }

    #[tokio::test]
    async fn read_stream_in_a_transaction_sees_pending_events() {
        let store = InMemoryStore::new();
        let mut tx = store.begin().await.unwrap();
        tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
            .await
            .unwrap();
        let seen = tx.read_stream("s1").await.unwrap();
        assert_eq!(ids(&seen), ["e1"]);
    }

    #[tokio::test]
    async fn checkpoints_default_to_0_and_persist() {
        let store = InMemoryStore::new();
        assert_eq!(store.read_checkpoint("proj").await.unwrap(), 0);

        let mut tx = store.begin().await.unwrap();
        tx.write_checkpoint("proj", 5).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(store.read_checkpoint("proj").await.unwrap(), 5);
    }

    #[tokio::test]
    async fn store_write_checkpoint_runs_in_its_own_transaction() {
        let store = InMemoryStore::new();
        store.write_checkpoint("proj", 7).await.unwrap();
        assert_eq!(store.read_checkpoint("proj").await.unwrap(), 7);
    }

    #[tokio::test]
    async fn store_append_runs_in_its_own_transaction() {
        let store = InMemoryStore::new();
        let result = store
            .append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
            .await
            .unwrap();
        assert_eq!(result.new_version, 1);
        assert_eq!(store.read_stream("s1").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn savepoint_rollback_drops_its_writes_only() {
        let store = InMemoryStore::new();
        let mut tx = store.begin().await.unwrap();
        tx.writer().table::<T>().insert("a".into(), 1);
        let savepoint = tx.savepoint().await.unwrap();
        tx.writer().table::<T>().insert("b".into(), 2);
        tx.rollback_to_savepoint(savepoint).await.unwrap();
        tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
            .await
            .unwrap();
        tx.commit().await.unwrap();

        store.with_tables(|tables| {
            let t = tables.table::<T>();
            assert!(!t.contains_key("b"));
            assert_eq!(t.get("a"), Some(&1));
        });
        assert_eq!(store.read_stream("s1").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_rolled_back_transaction_keeps_rows_another_committed_meanwhile() {
        let store = InMemoryStore::new();
        let mut b = store.begin().await.unwrap();
        b.writer().table::<T>().insert("b".into(), 2);

        let mut a = store.begin().await.unwrap();
        a.writer().table::<T>().insert("a".into(), 1);
        a.commit().await.unwrap();
        drop(b);

        store.with_tables(|tables| {
            let t = tables.table::<T>();
            assert_eq!(t.get("a"), Some(&1));
            assert!(!t.contains_key("b"));
        });
    }

    #[tokio::test]
    async fn two_transactions_writing_different_rows_both_keep_them() {
        let store = InMemoryStore::new();
        let mut a = store.begin().await.unwrap();
        let mut b = store.begin().await.unwrap();
        a.writer().table::<T>().insert("a".into(), 1);
        b.writer().table::<T>().insert("b".into(), 2);
        a.commit().await.unwrap();
        b.commit().await.unwrap();

        store.with_tables(|tables| {
            let t = tables.table::<T>();
            assert_eq!(t.get("a"), Some(&1));
            assert_eq!(t.get("b"), Some(&2));
        });
    }

    #[tokio::test]
    async fn an_uncommitted_write_is_invisible_outside_its_transaction() {
        let store = InMemoryStore::new();
        let mut tx = store.begin().await.unwrap();
        tx.writer().table::<T>().insert("a".into(), 1);
        assert!(store.with_tables(|tables| !tables.table::<T>().contains_key("a")));

        tx.commit().await.unwrap();
        assert_eq!(
            store.with_tables(|tables| tables.table::<T>().get("a").copied()),
            Some(1)
        );
    }

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Empty {}

    #[derive(Serialize, Debug, PartialEq)]
    #[serde(untagged)]
    enum WidgetEvent {
        Created(Empty),
    }

    impl Event for WidgetEvent {
        fn event_type(&self) -> &'static str {
            "widget.created"
        }
    }

    #[tokio::test]
    async fn a_throwing_projection_with_the_default_handler_does_not_fail_decide() {
        let events = EventRegistry::builder()
            .family(EventFamily::new("widget.created", 1, WidgetEvent::Created))
            .build()
            .unwrap();
        let widget = Arc::new(Aggregate::new("widget", events, false, |_, _| true));
        let projection = AggregateProjection::new(
            "widgets",
            Arc::clone(&widget),
            |_: crate::projection::ProjectionContext<'_, bool, WidgetEvent, Tables>| {
                Box::pin(async { Err("boom".into()) })
            },
        );
        let store = InMemoryStore::builder().projection(projection).build();

        let outcome = decide(
            &store,
            &widget,
            "s1",
            |_, _| {
                Some(Proposal {
                    emit: vec![WidgetEvent::Created(Empty {})],
                    result: (),
                })
            },
            &DecideOptions::default(),
        )
        .await
        .unwrap();
        assert!(matches!(outcome, DecideOutcome::Appended { .. }));
    }

    #[tokio::test]
    async fn an_upgraded_projection_lock_blocks_another_shared_lock_until_commit() {
        let store = InMemoryStore::new();
        let order = Mutex::new(Vec::new());
        let mut holder = store.begin().await.unwrap();
        holder.lock_projection_shared("p").await.unwrap();
        holder.lock_projection_exclusive("p").await.unwrap();

        tokio::join!(
            async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                order.lock().unwrap().push("holder-commits");
                holder.commit().await.unwrap();
            },
            async {
                let mut reader = store.begin().await.unwrap();
                reader.lock_projection_shared("p").await.unwrap();
                order.lock().unwrap().push("reader-locked");
            },
        );
        assert_eq!(*order.lock().unwrap(), ["holder-commits", "reader-locked"]);
    }
}
