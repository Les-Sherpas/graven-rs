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

/// Configures an [`InMemoryStore`]; see [`InMemoryStore::builder`].
pub struct InMemoryStoreBuilder {
    pub(crate) projections: Vec<Arc<dyn Projection<Tables>>>,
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

    /// Replaces the handler called when an inline projection fails; default logs at `error`
    /// level.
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

    /// Replaces the source of `recorded_at`; default `jiff::Timestamp::now`.
    #[must_use]
    pub fn clock(mut self, clock: impl Fn() -> jiff::Timestamp + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Builds an empty store.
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
    /// An empty store with no projections, the default handler and clock.
    #[must_use]
    pub fn new() -> Self {
        Self::builder().build()
    }

    /// Starts a builder for projections, error handler and clock.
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

/// A mark in an [`InMemoryTransaction`]; rolling back to it discards the events, checkpoints and
/// table writes made since.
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

// Behaviour shared by every store lives in `crate::conformance`. These need two transactions
// open at once, which a SQLite store never has.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_tables::Table;

    struct T;
    impl Table for T {
        type Row = i64;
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
}
