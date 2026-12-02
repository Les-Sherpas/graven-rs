//! Event sourcing: typed events, pure decisions, transactional inline projections, catch-up
//! projectors, an in-memory store and, behind the `sqlite` feature, a SQLite store.
//!
//! Rust port of [graven](https://github.com/spare-cycles/graven). The README holds a complete
//! example, the guarantees and the SQL schema.

mod adapter;
mod aggregate;
#[cfg(test)]
mod conformance;
mod decide;
mod errors;
mod events;
mod memory;
mod memory_tables;
mod projection;
mod projector;
#[cfg(feature = "sqlite")]
mod sqlite;
mod store;
mod types;

pub use adapter::{assert_expected_version, build_stored_events, default_projection_error_handler};
pub use aggregate::{Aggregate, AggregateId, StateWithEvents};
pub use decide::{DecideOptions, DecideOutcome, MetadataOverrides, Proposal, decide};
pub use errors::{BoxError, Error, EventFamilyDefect};
pub use events::{EncodedEvent, Event, EventFamily, EventRegistry, EventRegistryBuilder};
pub use memory::{InMemorySavepoint, InMemoryStore, InMemoryStoreBuilder, InMemoryTransaction};
pub use memory_tables::{Table, Tables};
pub use projection::{AggregateProjection, ProjectionContext, RebuildResult, rebuild};
pub use projector::{
    CatchUpProjector, DEFAULT_BATCH_SIZE, Projector, ProjectorContext, ProjectorErrorHandler,
    ProjectorOptions, ProjectorStatus, ProjectorsHandle, rebuild_projector, run_projector,
    start_projectors,
};
#[cfg(feature = "sqlite")]
pub use sqlite::{
    SqliteSavepoint, SqliteStore, SqliteStoreBuilder, SqliteTransaction, SqliteWriter, TableNames,
};
pub use store::{
    BoxFuture, EventStore, EventStoreTransaction, GlobalReadOptions, ProjectInput, Projection,
    ProjectionErrorContext, ProjectionErrorHandler, ReplayInput,
};
pub use types::{
    AppendRequest, AppendResult, BaseEvent, EventMetadata, EventToAppend, ExpectedVersion,
    StoredEvent, TimedEvent,
};
