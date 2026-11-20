use std::fmt;

/// Type-erased error carried by [`Error::Store`], [`Error::InvalidStoredRow`] and
/// [`Error::ProjectionFailed`], and returned by projection and projector callbacks.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Every error graven returns; [`Error::code`] gives the TS library's code for each variant.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// An event's type has no registered [`EventFamily`](crate::EventFamily), on encode or decode.
    #[error("unknown event type: {event_type}")]
    UnknownEventType {
        /// The unregistered type.
        event_type: String,
    },
    /// A stored event's revision is neither its family's latest nor one of its upcasters'.
    #[error("unknown revision {event_revision} for event type: {event_type}")]
    UnknownEventRevision {
        /// The stored event's type.
        event_type: String,
        /// The revision no decoder handles.
        event_revision: u32,
    },
    /// A payload fails to serialize, or a stored payload does not match its revision's shape.
    #[error("invalid payload for event type: {event_type} (revision {event_revision})")]
    InvalidEventPayload {
        /// The event's type.
        event_type: String,
        /// The revision the payload was (de)serialized as.
        event_revision: u32,
        /// The serde error.
        source: serde_json::Error,
    },
    /// [`EventRegistryBuilder::build`](crate::EventRegistryBuilder::build) found an invalid family;
    /// `defect` names which rule it broke.
    #[error("invalid event family {event_type}: {defect} (revision {revision})")]
    InvalidEventFamily {
        /// The offending family's type.
        event_type: String,
        /// The revision at fault: the latest one for [`EventFamilyDefect::DuplicateType`], else
        /// the duplicated, out-of-range or missing upcaster revision.
        revision: u32,
        /// Which rule the family broke.
        defect: EventFamilyDefect,
    },
    /// Two catch-up projectors passed to the same runner share a name.
    #[error("duplicate projector: {name}")]
    DuplicateProjector {
        /// The shared name.
        name: String,
    },
    /// An append's expected version differs from the stream's current version: the stream moved
    /// between the read and the append. `decide` retries on it.
    #[error("stale stream version for {stream_id}: expected {expected}, actual {actual}")]
    StaleStreamVersion {
        /// The stream concerned.
        stream_id: String,
        /// Version the append expected; `0` for
        /// [`ExpectedVersion::NoStream`](crate::ExpectedVersion::NoStream).
        expected: u64,
        /// Version the stream was actually at.
        actual: u64,
    },
    /// The database's `(stream_id, stream_version)` unique constraint rejected an append: another
    /// writer appended the same version first. `decide` retries on it.
    #[error("stream version conflict for {stream_id}: expected {expected}")]
    StreamVersionConflict {
        /// The stream concerned.
        stream_id: String,
        /// Version the stream was at when the append checked it.
        expected: u64,
    },
    /// An appended event's `event_id` is already in the log.
    #[error("duplicate event id for stream {stream_id}: {event_id}")]
    DuplicateEventId {
        /// The stream the rejected event was appended to.
        stream_id: String,
        /// The id already present.
        event_id: String,
    },
    /// `decide` hit a version conflict on each of its `max_attempts` attempts.
    #[error("concurrent modification of stream {stream_id} after {attempts} attempts")]
    ConcurrentModification {
        /// The stream concerned.
        stream_id: String,
        /// Attempts made, equal to `max_attempts`.
        attempts: u32,
    },
    /// A rebuild was asked for a projection or projector with no wipe; returned before anything
    /// is wiped.
    #[error("projection is not rebuildable (no wipe): {projection}")]
    ProjectionNotRebuildable {
        /// Name of the projection or projector.
        projection: String,
    },
    /// A store read a row whose columns don't decode to a valid stored value.
    #[error("invalid row in {table}")]
    InvalidStoredRow {
        /// Table the row came from.
        table: String,
        /// Why it failed to decode.
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// A projection registered for this aggregate type was built over a different
    /// [`Aggregate`](crate::Aggregate) object than the one `decide` or the projection was called
    /// with; nothing is appended.
    #[error("projection {projection} is bound to another {aggregate_type} aggregate object")]
    ProjectionAggregateMismatch {
        /// The projection's name.
        projection: String,
        /// The aggregate type both objects share.
        aggregate_type: String,
    },
    /// A wipe or apply failed during a rebuild or a catch-up projector run.
    #[error("projection {projection} failed")]
    ProjectionFailed {
        /// Name of the projection or projector that failed.
        projection: String,
        /// The error its wipe or apply returned.
        source: BoxError,
    },
    /// No TS equivalent: there the driver's own error propagates.
    #[error("store failure")]
    Store {
        /// The underlying driver or I/O error.
        source: BoxError,
    },
    /// No TS equivalent: there `resolveTableNames` throws a plain `RangeError`.
    #[error("invalid table name for {table}: {name}")]
    InvalidTableName {
        /// Which `TableNames` field was rejected.
        table: String,
        /// The rejected name.
        name: String,
    },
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

/// The rule an [`EventFamily`](crate::EventFamily) broke, carried by [`Error::InvalidEventFamily`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventFamilyDefect {
    /// Two families share an event type.
    DuplicateType,
    /// Two upcasters of one family share a revision.
    DuplicateRevision,
    /// An upcaster's revision is below 1 or not below the family's latest revision.
    RevisionOutOfRange,
    /// A revision between 1 and the latest has no upcaster.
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
