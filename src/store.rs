use std::any::Any;
use std::pin::Pin;
use std::sync::Arc;

use crate::aggregate::AggregateId;
use crate::errors::{BoxError, Error};
use crate::types::{AppendRequest, AppendResult, StoredEvent};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GlobalReadOptions {
    /// Exclusive: rows with `global_position > from_position`.
    pub from_position: u64,
    pub limit: usize,
    pub aggregate_type: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub struct ProjectionErrorContext<'a> {
    pub projection: &'a str,
    pub stream_id: &'a str,
}

pub type ProjectionErrorHandler = Arc<
    dyn Fn(&(dyn std::error::Error + Send + Sync + 'static), ProjectionErrorContext<'_>)
        + Send
        + Sync,
>;

pub trait EventStore: Send + Sync {
    type Writer: Send + Sync;
    type Transaction: EventStoreTransaction<Writer = Self::Writer>;

    fn begin(&self) -> impl Future<Output = Result<Self::Transaction, Error>> + Send;
    /// Runs in a transaction of its own.
    fn append(
        &self,
        request: AppendRequest,
    ) -> impl Future<Output = Result<AppendResult, Error>> + Send;
    /// Runs in a transaction of its own.
    fn write_checkpoint(
        &self,
        projector_name: &str,
        position: u64,
    ) -> impl Future<Output = Result<(), Error>> + Send;
    fn read_stream(
        &self,
        stream_id: &str,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send;
    /// Contract: returns a gap-free prefix in commit order. Every position
    /// `<= current_position()` at the time of the call is either returned (within `limit`) or
    /// already below `from_position`. This is what lets a catch-up projector advance its
    /// checkpoint to the last position it read with no gap detection.
    fn read_global(
        &self,
        options: &GlobalReadOptions,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send;
    fn read_stream_ids(
        &self,
        aggregate_type: &str,
    ) -> impl Future<Output = Result<Vec<String>, Error>> + Send;
    fn current_position(&self) -> impl Future<Output = Result<u64, Error>> + Send;
    /// 0 when the checkpoint is absent.
    fn read_checkpoint(
        &self,
        projector_name: &str,
    ) -> impl Future<Output = Result<u64, Error>> + Send;
}

/// Dropping without `commit` rolls back.
pub trait EventStoreTransaction: Send {
    type Writer: Send + Sync;
    type Savepoint: Send;

    // Reads see this transaction's pending writes.
    fn read_stream(
        &mut self,
        stream_id: &str,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send;
    /// Same gap-free contract as [`EventStore::read_global`].
    fn read_global(
        &mut self,
        options: &GlobalReadOptions,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send;
    fn read_stream_ids(
        &mut self,
        aggregate_type: &str,
    ) -> impl Future<Output = Result<Vec<String>, Error>> + Send;
    fn current_position(&mut self) -> impl Future<Output = Result<u64, Error>> + Send;
    /// 0 when the checkpoint is absent.
    fn read_checkpoint(
        &mut self,
        projector_name: &str,
    ) -> impl Future<Output = Result<u64, Error>> + Send;

    fn writer(&mut self) -> &mut Self::Writer;
    /// Registered inline projections, in registration order.
    fn projections(&self) -> &[Arc<dyn Projection<Self::Writer>>];
    fn on_projection_error(
        &self,
        error: &(dyn std::error::Error + Send + Sync + 'static),
        context: ProjectionErrorContext<'_>,
    );

    fn append(
        &mut self,
        request: AppendRequest,
    ) -> impl Future<Output = Result<AppendResult, Error>> + Send;
    fn write_checkpoint(
        &mut self,
        projector_name: &str,
        position: u64,
    ) -> impl Future<Output = Result<(), Error>> + Send;
    /// Serialises every other `lock_stream`/`append` on this stream until this transaction ends.
    fn lock_stream(&mut self, stream_id: &str) -> impl Future<Output = Result<(), Error>> + Send;
    /// Shared maintenance lock for a projection, so a rebuild (exclusive) cannot overlap it.
    fn lock_projection_shared(
        &mut self,
        projection_name: &str,
    ) -> impl Future<Output = Result<(), Error>> + Send;
    /// Upgrades a shared lock this transaction holds.
    fn lock_projection_exclusive(
        &mut self,
        projection_name: &str,
    ) -> impl Future<Output = Result<(), Error>> + Send;
    /// Locks a projector's checkpoint until this transaction ends; returns its position (0 when
    /// absent).
    fn lock_checkpoint(
        &mut self,
        projector_name: &str,
    ) -> impl Future<Output = Result<u64, Error>> + Send;
    fn savepoint(&mut self) -> impl Future<Output = Result<Self::Savepoint, Error>> + Send;
    fn release_savepoint(
        &mut self,
        savepoint: Self::Savepoint,
    ) -> impl Future<Output = Result<(), Error>> + Send;
    fn rollback_to_savepoint(
        &mut self,
        savepoint: Self::Savepoint,
    ) -> impl Future<Output = Result<(), Error>> + Send;
    fn commit(self) -> impl Future<Output = Result<(), Error>> + Send;
}

/// A projection as a store holds it: aggregate types erased.
pub trait Projection<W>: Send + Sync {
    fn name(&self) -> &str;
    fn aggregate_type(&self) -> &'static str;
    fn aggregate_id(&self) -> AggregateId;
    fn is_rebuildable(&self) -> bool;
    /// Only called when `is_rebuildable`.
    fn wipe<'a>(&'a self, writer: &'a mut W) -> BoxFuture<'a, Result<(), BoxError>>;
    fn project<'a>(&'a self, input: ProjectInput<'a, W>) -> BoxFuture<'a, Result<(), BoxError>>;
    /// Folds `rows` with the projection's own aggregate and applies; false when `rows` is empty.
    fn replay<'a>(&'a self, input: ReplayInput<'a, W>) -> BoxFuture<'a, Result<bool, BoxError>>;
}

pub struct ProjectInput<'a, W> {
    pub stream_id: &'a str,
    pub version: u64,
    /// `&StateWithEvents<S, E>` of the deciding aggregate.
    pub fold: &'a (dyn Any + Send + Sync),
    pub writer: &'a mut W,
}

pub struct ReplayInput<'a, W> {
    pub stream_id: &'a str,
    pub rows: &'a [StoredEvent],
    pub writer: &'a mut W,
}
