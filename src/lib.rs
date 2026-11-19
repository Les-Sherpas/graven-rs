mod aggregate;
mod errors;
mod events;
mod types;

pub use aggregate::Aggregate;
pub use errors::{Error, EventFamilyDefect};
pub use events::{EncodedEvent, Event, EventFamily, EventRegistry, EventRegistryBuilder};
pub use types::{
    AppendRequest, AppendResult, BaseEvent, EventMetadata, EventToAppend, ExpectedVersion,
    StoredEvent, TimedEvent,
};
