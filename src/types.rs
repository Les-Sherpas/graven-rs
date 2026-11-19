use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventMetadata {
    pub correlation_id: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub causation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub actor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BaseEvent {
    pub event_type: String,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TimedEvent<E> {
    pub event: E,
    pub occurred_at: jiff::Timestamp,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StoredEvent {
    pub global_position: u64,
    pub stream_id: String,
    pub stream_version: u64,
    pub aggregate_type: String,
    pub event_id: String,
    pub event_revision: u32,
    pub event: TimedEvent<BaseEvent>,
    pub metadata: EventMetadata,
    pub recorded_at: jiff::Timestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedVersion {
    NoStream,
    Exact(u64),
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventToAppend {
    pub event_id: String,
    pub event_type: String,
    pub event_revision: u32,
    pub payload: serde_json::Value,
    pub occurred_at: jiff::Timestamp,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AppendRequest {
    pub stream_id: String,
    pub aggregate_type: String,
    pub expected: ExpectedVersion,
    pub events: Vec<EventToAppend>,
    pub metadata: EventMetadata,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AppendResult {
    pub new_version: u64,
    pub stored: Vec<StoredEvent>,
}
