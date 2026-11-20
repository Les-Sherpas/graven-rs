use std::any::Any;
use std::pin::Pin;
use std::sync::Arc;

use crate::aggregate::AggregateId;
use crate::errors::{BoxError, Error};
use crate::types::{AppendRequest, AppendResult, StoredEvent};

/// Boxed `Send` future returned by the object-safe [`Projection`] methods.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Which slice of the global log [`EventStore::read_global`] returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GlobalReadOptions {
    /// Exclusive: rows with `global_position > from_position`.
    pub from_position: u64,
    /// Maximum number of rows returned.
    pub limit: usize,
    /// Only rows of this aggregate type; `None` reads every type.
    pub aggregate_type: Option<String>,
}

/// What an inline projection failure concerned, passed to the [`ProjectionErrorHandler`].
#[derive(Debug, Clone, Copy)]
pub struct ProjectionErrorContext<'a> {
    /// Name of the projection that failed.
    pub projection: &'a str,
    /// Stream whose decision it was projecting.
    pub stream_id: &'a str,
}

/// Called when an inline projection fails during `decide`, after its savepoint was rolled back;
/// the events stay appended and the next projection still runs.
pub type ProjectionErrorHandler = Arc<
    dyn Fn(&(dyn std::error::Error + Send + Sync + 'static), ProjectionErrorContext<'_>)
        + Send
        + Sync,
>;

/// Where events, checkpoints and read models live; implement it (with
/// [`EventStoreTransaction`]) to write another adapter.
pub trait EventStore: Send + Sync {
    /// Handle projections and projectors write their read models through.
    type Writer: Send + Sync;
    /// The transaction [`EventStore::begin`] opens.
    type Transaction: EventStoreTransaction<Writer = Self::Writer>;

    /// Opens a transaction; locks, savepoints and inline projections exist only there.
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
    /// Rows of the stream in version order; empty when the stream does not exist.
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
    /// Ids of every stream of this aggregate type, in order of their first event.
    fn read_stream_ids(
        &self,
        aggregate_type: &str,
    ) -> impl Future<Output = Result<Vec<String>, Error>> + Send;
    /// Highest global position committed; 0 when the log is empty.
    fn current_position(&self) -> impl Future<Output = Result<u64, Error>> + Send;
    /// 0 when the checkpoint is absent.
    fn read_checkpoint(
        &self,
        projector_name: &str,
    ) -> impl Future<Output = Result<u64, Error>> + Send;
}

/// Dropping without `commit` rolls back.
pub trait EventStoreTransaction: Send {
    /// Same as [`EventStore::Writer`].
    type Writer: Send + Sync;
    /// Token returned by [`EventStoreTransaction::savepoint`].
    type Savepoint: Send;

    // Reads see this transaction's pending writes.
    /// Rows of the stream in version order, this transaction's pending appends included.
    fn read_stream(
        &mut self,
        stream_id: &str,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send;
    /// Same gap-free contract as [`EventStore::read_global`].
    fn read_global(
        &mut self,
        options: &GlobalReadOptions,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send;
    /// Ids of every stream of this aggregate type, in order of their first event.
    fn read_stream_ids(
        &mut self,
        aggregate_type: &str,
    ) -> impl Future<Output = Result<Vec<String>, Error>> + Send;
    /// Highest global position, this transaction's pending appends included; 0 when empty.
    fn current_position(&mut self) -> impl Future<Output = Result<u64, Error>> + Send;
    /// 0 when the checkpoint is absent.
    fn read_checkpoint(
        &mut self,
        projector_name: &str,
    ) -> impl Future<Output = Result<u64, Error>> + Send;

    /// The writer bound to this transaction: its writes commit or roll back with it.
    fn writer(&mut self) -> &mut Self::Writer;
    /// Registered inline projections, in registration order.
    fn projections(&self) -> &[Arc<dyn Projection<Self::Writer>>];
    /// Reports a failed inline projection to the store's [`ProjectionErrorHandler`].
    fn on_projection_error(
        &self,
        error: &(dyn std::error::Error + Send + Sync + 'static),
        context: ProjectionErrorContext<'_>,
    );

    /// Appends after checking `request.expected`; fails with
    /// [`Error::StreamVersionConflict`] or [`Error::StaleStreamVersion`] on mismatch.
    fn append(
        &mut self,
        request: AppendRequest,
    ) -> impl Future<Output = Result<AppendResult, Error>> + Send;
    /// Sets the projector's checkpoint to `position`.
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
    /// Marks a point this transaction can roll back to without ending.
    fn savepoint(&mut self) -> impl Future<Output = Result<Self::Savepoint, Error>> + Send;
    /// Keeps the writes made since the savepoint.
    fn release_savepoint(
        &mut self,
        savepoint: Self::Savepoint,
    ) -> impl Future<Output = Result<(), Error>> + Send;
    /// Undoes every write made since the savepoint, events and writer alike.
    fn rollback_to_savepoint(
        &mut self,
        savepoint: Self::Savepoint,
    ) -> impl Future<Output = Result<(), Error>> + Send;
    /// Makes every write of this transaction durable and visible at once.
    fn commit(self) -> impl Future<Output = Result<(), Error>> + Send;
}

/// A projection as a store holds it: aggregate types erased.
pub trait Projection<W>: Send + Sync {
    /// Key of its maintenance lock; also names it in errors and [`ProjectionErrorContext`].
    fn name(&self) -> &str;
    /// Aggregate type whose streams it projects; `decide` runs it only for that type.
    fn aggregate_type(&self) -> &'static str;
    /// Identity of the aggregate it folds with; `decide` refuses a projection whose aggregate is
    /// not the very one deciding ([`Error::ProjectionAggregateMismatch`]).
    fn aggregate_id(&self) -> AggregateId;
    /// True when it has a wipe, so `rebuild` can regenerate it.
    fn is_rebuildable(&self) -> bool;
    /// Only called when `is_rebuildable`.
    fn wipe<'a>(&'a self, writer: &'a mut W) -> BoxFuture<'a, Result<(), BoxError>>;
    /// Applies the fold `decide` just produced for one stream.
    fn project<'a>(&'a self, input: ProjectInput<'a, W>) -> BoxFuture<'a, Result<(), BoxError>>;
    /// Folds `rows` with the projection's own aggregate and applies; false when `rows` is empty.
    fn replay<'a>(&'a self, input: ReplayInput<'a, W>) -> BoxFuture<'a, Result<bool, BoxError>>;
}

/// What `decide` hands [`Projection::project`] after appending.
pub struct ProjectInput<'a, W> {
    /// Stream the events were appended to.
    pub stream_id: &'a str,
    /// Stream version after the append.
    pub version: u64,
    /// `&StateWithEvents<S, E>` of the deciding aggregate.
    pub fold: &'a (dyn Any + Send + Sync),
    /// The transaction's writer.
    pub writer: &'a mut W,
}

/// What `rebuild` hands [`Projection::replay`] for one stream.
pub struct ReplayInput<'a, W> {
    /// Stream being replayed.
    pub stream_id: &'a str,
    /// Every row of the stream, in version order.
    pub rows: &'a [StoredEvent],
    /// The rebuild transaction's writer.
    pub writer: &'a mut W,
}
