use serde::{Deserialize, Serialize};

/// Context every appended event carries; serialised with camelCase keys.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventMetadata {
    /// Ties together every event caused by one original request; `decide` generates a fresh one
    /// unless the caller passes it.
    pub correlation_id: String,
    /// The `event_id` of the event that caused this one; never inferred, only the caller knows.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub causation_id: Option<String>,
    /// Who or what acted.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub actor: Option<String>,
}

/// An event with its payload still as raw JSON, before the registry decodes and upcasts it.
#[derive(Debug, Clone, PartialEq)]
pub struct BaseEvent {
    /// Event type, e.g. `account.opened`.
    pub event_type: String,
    /// Payload as stored, at the row's `event_revision`.
    pub payload: serde_json::Value,
}

/// An event and when it happened in the domain.
#[derive(Debug, Clone, PartialEq)]
pub struct TimedEvent<E> {
    /// The event itself.
    pub event: E,
    /// When it happened, UTC; the caller's choice or the clock, unlike `recorded_at`.
    pub occurred_at: jiff::Timestamp,
}

/// One row of the log as the store returns it.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredEvent {
    /// Position in the whole log: 1-based, gap-free, in commit order.
    pub global_position: u64,
    /// Stream the event belongs to.
    pub stream_id: String,
    /// Position in its stream: consecutive from 1.
    pub stream_version: u64,
    /// Aggregate type of the stream.
    pub aggregate_type: String,
    /// Unique across the whole log.
    pub event_id: String,
    /// Revision the payload was written at; set by the store from the event family, never by
    /// the decision.
    pub event_revision: u32,
    /// Type, raw payload and occurrence time.
    pub event: TimedEvent<BaseEvent>,
    /// Metadata of the append that wrote it.
    pub metadata: EventMetadata,
    /// When the store appended it, UTC, from the store's clock.
    pub recorded_at: jiff::Timestamp,
}

/// Version a stream must be at for an append to succeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedVersion {
    /// The stream must not exist yet.
    NoStream,
    /// The stream must be at exactly this version.
    Exact(u64),
}

/// One row as the store writes it: already validated and revision-stamped by `decide`.
#[derive(Debug, Clone, PartialEq)]
pub struct EventToAppend {
    /// Unique across the whole log.
    pub event_id: String,
    /// Event type, e.g. `account.opened`.
    pub event_type: String,
    /// The family's latest revision, which the payload is encoded at.
    pub event_revision: u32,
    /// Encoded payload.
    pub payload: serde_json::Value,
    /// When it happened in the domain, UTC.
    pub occurred_at: jiff::Timestamp,
}

/// Events to append to one stream, all or none.
#[derive(Debug, Clone, PartialEq)]
pub struct AppendRequest {
    /// Stream to append to; created by an append with [`ExpectedVersion::NoStream`].
    pub stream_id: String,
    /// Aggregate type recorded on every row.
    pub aggregate_type: String,
    /// Version check done before writing.
    pub expected: ExpectedVersion,
    /// Rows to append, in order; their stream versions follow the current one.
    pub events: Vec<EventToAppend>,
    /// Metadata recorded on every row.
    pub metadata: EventMetadata,
}

/// Outcome of a successful append.
#[derive(Debug, Clone, PartialEq)]
pub struct AppendResult {
    /// Stream version after the append.
    pub new_version: u64,
    /// The appended rows as stored, in order.
    pub stored: Vec<StoredEvent>,
}
