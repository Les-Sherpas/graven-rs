use std::fmt;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("unknown event type: {event_type}")]
    UnknownEventType { event_type: String },
    #[error("unknown revision {event_revision} for event type: {event_type}")]
    UnknownEventRevision {
        event_type: String,
        event_revision: u32,
    },
    #[error("invalid payload for event type: {event_type} (revision {event_revision})")]
    InvalidEventPayload {
        event_type: String,
        event_revision: u32,
        source: serde_json::Error,
    },
    #[error("invalid event family {event_type}: {defect} (revision {revision})")]
    InvalidEventFamily {
        event_type: String,
        revision: u32,
        defect: EventFamilyDefect,
    },
    #[error("duplicate projector: {name}")]
    DuplicateProjector { name: String },
    #[error("stale stream version for {stream_id}: expected {expected}, actual {actual}")]
    StaleStreamVersion {
        stream_id: String,
        expected: u64,
        actual: u64,
    },
    #[error("stream version conflict for {stream_id}: expected {expected}")]
    StreamVersionConflict { stream_id: String, expected: u64 },
    #[error("duplicate event id for stream {stream_id}: {event_id}")]
    DuplicateEventId { stream_id: String, event_id: String },
    #[error("concurrent modification of stream {stream_id} after {attempts} attempts")]
    ConcurrentModification { stream_id: String, attempts: u32 },
    #[error("projection is not rebuildable (no wipe): {projection}")]
    ProjectionNotRebuildable { projection: String },
    #[error("invalid row in {table}")]
    InvalidStoredRow {
        table: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("projection {projection} is bound to another {aggregate_type} aggregate object")]
    ProjectionAggregateMismatch {
        projection: String,
        aggregate_type: String,
    },
    #[error("projection {projection} failed")]
    ProjectionFailed {
        projection: String,
        source: BoxError,
    },
    /// No TS equivalent: there the driver's own error propagates.
    #[error("store failure")]
    Store { source: BoxError },
    /// No TS equivalent: there `resolveTableNames` throws a plain `RangeError`.
    #[error("invalid table name for {table}: {name}")]
    InvalidTableName { table: String, name: String },
}

impl Error {
    /// Stable machine-readable code, identical to the TS library's.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::UnknownEventType { .. } => "GRAVEN_UNKNOWN_EVENT_TYPE",
            Self::UnknownEventRevision { .. } => "GRAVEN_UNKNOWN_EVENT_REVISION",
            Self::InvalidEventPayload { .. } => "GRAVEN_INVALID_EVENT_PAYLOAD",
            Self::InvalidEventFamily { .. } => "GRAVEN_INVALID_EVENT_FAMILY",
            Self::DuplicateProjector { .. } => "GRAVEN_DUPLICATE_PROJECTOR",
            Self::StaleStreamVersion { .. } => "GRAVEN_STALE_STREAM_VERSION",
            Self::StreamVersionConflict { .. } => "GRAVEN_STREAM_VERSION_CONFLICT",
            Self::DuplicateEventId { .. } => "GRAVEN_DUPLICATE_EVENT_ID",
            Self::ConcurrentModification { .. } => "GRAVEN_CONCURRENT_MODIFICATION",
            Self::ProjectionNotRebuildable { .. } => "GRAVEN_PROJECTION_NOT_REBUILDABLE",
            Self::InvalidStoredRow { .. } => "GRAVEN_INVALID_STORED_ROW",
            Self::ProjectionAggregateMismatch { .. } => "GRAVEN_PROJECTION_AGGREGATE_MISMATCH",
            Self::ProjectionFailed { .. } => "GRAVEN_PROJECTION_FAILED",
            Self::Store { .. } => "GRAVEN_STORE",
            Self::InvalidTableName { .. } => "GRAVEN_INVALID_TABLE_NAME",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventFamilyDefect {
    DuplicateType,
    DuplicateRevision,
    RevisionOutOfRange,
    MissingUpcaster,
}

impl fmt::Display for EventFamilyDefect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::DuplicateType => "duplicate-type",
            Self::DuplicateRevision => "duplicate-revision",
            Self::RevisionOutOfRange => "revision-out-of-range",
            Self::MissingUpcaster => "missing-upcaster",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use serde_json::json;

    #[test]
    fn unknown_event_type() {
        let e = Error::UnknownEventType {
            event_type: "widget.created".into(),
        };
        assert_eq!(e.code(), "GRAVEN_UNKNOWN_EVENT_TYPE");
        assert!(
            matches!(&e, Error::UnknownEventType { event_type } if event_type == "widget.created")
        );
        assert_eq!(e.to_string(), "unknown event type: widget.created");
    }

    #[test]
    fn unknown_event_revision() {
        let e = Error::UnknownEventRevision {
            event_type: "widget.created".into(),
            event_revision: 3,
        };
        assert_eq!(e.code(), "GRAVEN_UNKNOWN_EVENT_REVISION");
        assert!(matches!(
            &e,
            Error::UnknownEventRevision { event_type, event_revision: 3 } if event_type == "widget.created"
        ));
        assert_eq!(
            e.to_string(),
            "unknown revision 3 for event type: widget.created"
        );
    }

    #[test]
    fn invalid_event_payload() {
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct Named {
            name: String,
        }
        let source = serde_json::from_value::<Named>(json!({})).unwrap_err();
        let e = Error::InvalidEventPayload {
            event_type: "widget.created".into(),
            event_revision: 1,
            source,
        };
        assert_eq!(e.code(), "GRAVEN_INVALID_EVENT_PAYLOAD");
        let Error::InvalidEventPayload {
            event_type,
            event_revision,
            source,
        } = &e
        else {
            panic!("wrong variant");
        };
        assert_eq!(event_type, "widget.created");
        assert_eq!(*event_revision, 1);
        assert!(source.is_data());
        assert_eq!(
            e.to_string(),
            "invalid payload for event type: widget.created (revision 1)"
        );
    }

    #[test]
    fn invalid_event_family() {
        let e = Error::InvalidEventFamily {
            event_type: "widget.created".into(),
            revision: 2,
            defect: EventFamilyDefect::MissingUpcaster,
        };
        assert_eq!(e.code(), "GRAVEN_INVALID_EVENT_FAMILY");
        assert!(matches!(
            &e,
            Error::InvalidEventFamily {
                event_type,
                revision: 2,
                defect: EventFamilyDefect::MissingUpcaster,
            } if event_type == "widget.created"
        ));
        assert_eq!(
            e.to_string(),
            "invalid event family widget.created: missing-upcaster (revision 2)"
        );
    }

    #[test]
    fn duplicate_projector() {
        let e = Error::DuplicateProjector {
            name: "widgets".into(),
        };
        assert_eq!(e.code(), "GRAVEN_DUPLICATE_PROJECTOR");
        assert!(matches!(&e, Error::DuplicateProjector { name } if name == "widgets"));
        assert_eq!(e.to_string(), "duplicate projector: widgets");
    }

    #[test]
    fn stale_stream_version() {
        let e = Error::StaleStreamVersion {
            stream_id: "s1".into(),
            expected: 2,
            actual: 5,
        };
        assert_eq!(e.code(), "GRAVEN_STALE_STREAM_VERSION");
        assert!(matches!(
            &e,
            Error::StaleStreamVersion { stream_id, expected: 2, actual: 5 } if stream_id == "s1"
        ));
        assert_eq!(
            e.to_string(),
            "stale stream version for s1: expected 2, actual 5"
        );
    }

    #[test]
    fn stream_version_conflict() {
        let e = Error::StreamVersionConflict {
            stream_id: "s1".into(),
            expected: 3,
        };
        assert_eq!(e.code(), "GRAVEN_STREAM_VERSION_CONFLICT");
        assert!(matches!(
            &e,
            Error::StreamVersionConflict { stream_id, expected: 3 } if stream_id == "s1"
        ));
        assert_eq!(e.to_string(), "stream version conflict for s1: expected 3");
    }

    #[test]
    fn duplicate_event_id() {
        let e = Error::DuplicateEventId {
            stream_id: "s1".into(),
            event_id: "e1".into(),
        };
        assert_eq!(e.code(), "GRAVEN_DUPLICATE_EVENT_ID");
        assert!(matches!(
            &e,
            Error::DuplicateEventId { stream_id, event_id } if stream_id == "s1" && event_id == "e1"
        ));
        assert_eq!(e.to_string(), "duplicate event id for stream s1: e1");
    }

    #[test]
    fn concurrent_modification() {
        let e = Error::ConcurrentModification {
            stream_id: "s1".into(),
            attempts: 3,
        };
        assert_eq!(e.code(), "GRAVEN_CONCURRENT_MODIFICATION");
        assert!(matches!(
            &e,
            Error::ConcurrentModification { stream_id, attempts: 3 } if stream_id == "s1"
        ));
        assert!(e.to_string().contains("3 attempts"));
        assert_eq!(
            e.to_string(),
            "concurrent modification of stream s1 after 3 attempts"
        );
    }

    #[test]
    fn projection_not_rebuildable() {
        let e = Error::ProjectionNotRebuildable {
            projection: "widgets".into(),
        };
        assert_eq!(e.code(), "GRAVEN_PROJECTION_NOT_REBUILDABLE");
        assert!(matches!(
            &e,
            Error::ProjectionNotRebuildable { projection } if projection == "widgets"
        ));
        assert_eq!(
            e.to_string(),
            "projection is not rebuildable (no wipe): widgets"
        );
    }

    #[test]
    fn projection_failed() {
        let e = Error::ProjectionFailed {
            projection: "widgets".into(),
            source: "boom".into(),
        };
        assert_eq!(e.code(), "GRAVEN_PROJECTION_FAILED");
        assert!(matches!(
            &e,
            Error::ProjectionFailed { projection, source } if projection == "widgets" && source.to_string() == "boom"
        ));
        assert_eq!(e.to_string(), "projection widgets failed");
    }
}
