use std::collections::{HashMap, HashSet};

use serde::{Serialize, de::DeserializeOwned};

use crate::errors::{Error, EventFamilyDefect};
use crate::types::{StoredEvent, TimedEvent};

/// Implemented by an aggregate's event enum. Its `Serialize` must output the bare payload of the
/// variant (`#[serde(untagged)]` on a newtype-variant enum), since `event_type` travels separately.
pub trait Event: Serialize {
    /// Type name stored with the event; must match the [`EventFamily`] registered for the variant.
    fn event_type(&self) -> &'static str;
}

type Decoder<E> = Box<dyn Fn(&serde_json::Value) -> Result<E, serde_json::Error> + Send + Sync>;

struct Upcaster<E> {
    revision: u32,
    decode: Decoder<E>,
}

/// Typed while being built, so an upcaster must return this family's payload `P`.
pub struct EventFamily<E, P> {
    event_type: &'static str,
    latest_revision: u32,
    wrap: fn(P) -> E,
    previous: Vec<Upcaster<E>>,
}

impl<E: 'static, P: DeserializeOwned + 'static> EventFamily<E, P> {
    /// A family whose payloads are stored at `latest_revision` (from 1); `wrap` lifts the payload
    /// into the event enum. Each older revision needs an [`EventFamily::upcaster`].
    #[must_use]
    pub fn new(event_type: &'static str, latest_revision: u32, wrap: fn(P) -> E) -> Self {
        Self {
            event_type,
            latest_revision,
            wrap,
            previous: Vec::new(),
        }
    }

    /// Parses a payload stored at `revision` as `O` and turns it into the latest shape.
    #[must_use]
    pub fn upcaster<O: DeserializeOwned + 'static>(
        mut self,
        revision: u32,
        upcast: impl Fn(O) -> P + Send + Sync + 'static,
    ) -> Self {
        let wrap = self.wrap;
        self.previous.push(Upcaster {
            revision,
            decode: Box::new(move |v| O::deserialize(v).map(|o| wrap(upcast(o)))),
        });
        self
    }
}

struct ErasedFamily<E> {
    event_type: &'static str,
    latest_revision: u32,
    latest: Decoder<E>,
    previous: Vec<Upcaster<E>>,
}

/// Collects event families; see [`EventRegistry::builder`].
pub struct EventRegistryBuilder<E> {
    families: Vec<ErasedFamily<E>>,
}

impl<E: 'static> EventRegistryBuilder<E> {
    /// Adds a family; [`EventRegistryBuilder::build`] checks it.
    #[must_use]
    pub fn family<P: DeserializeOwned + 'static>(mut self, family: EventFamily<E, P>) -> Self {
        let wrap = family.wrap;
        self.families.push(ErasedFamily {
            event_type: family.event_type,
            latest_revision: family.latest_revision,
            latest: Box::new(move |v| P::deserialize(v).map(wrap)),
            previous: family.previous,
        });
        self
    }

    /// Validates the families and freezes them into a registry.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidEventFamily`] when an event type is registered twice, or a family's
    /// upcasters repeat a revision, fall outside `1..latest_revision`, or leave one uncovered.
    pub fn build(self) -> Result<EventRegistry<E>, Error> {
        let mut by_type = HashMap::with_capacity(self.families.len());
        for family in self.families {
            let defect = |revision, defect| Error::InvalidEventFamily {
                event_type: family.event_type.to_owned(),
                revision,
                defect,
            };
            if by_type.contains_key(family.event_type) {
                return Err(defect(
                    family.latest_revision,
                    EventFamilyDefect::DuplicateType,
                ));
            }
            let mut seen = HashSet::with_capacity(family.previous.len());
            for upcaster in &family.previous {
                if !seen.insert(upcaster.revision) {
                    return Err(defect(
                        upcaster.revision,
                        EventFamilyDefect::DuplicateRevision,
                    ));
                }
                if upcaster.revision < 1 || upcaster.revision >= family.latest_revision {
                    return Err(defect(
                        upcaster.revision,
                        EventFamilyDefect::RevisionOutOfRange,
                    ));
                }
            }
            if let Some(missing) = (1..family.latest_revision).find(|r| !seen.contains(r)) {
                return Err(defect(missing, EventFamilyDefect::MissingUpcaster));
            }
            by_type.insert(family.event_type, family);
        }
        Ok(EventRegistry { by_type })
    }
}

/// Encodes events to their latest revision and decodes stored ones, upcasting older revisions.
pub struct EventRegistry<E> {
    by_type: HashMap<&'static str, ErasedFamily<E>>,
}

/// An event as [`EventRegistry::encode`] serializes it, ready to append.
#[derive(Debug, Clone, PartialEq)]
pub struct EncodedEvent {
    /// The event's [`Event::event_type`].
    pub event_type: &'static str,
    /// The family's latest revision.
    pub event_revision: u32,
    /// The variant's bare payload as JSON.
    pub payload: serde_json::Value,
}

impl<E> EventRegistry<E> {
    /// Starts an empty registry builder.
    #[must_use]
    pub fn builder() -> EventRegistryBuilder<E> {
        EventRegistryBuilder {
            families: Vec::new(),
        }
    }
}

impl<E: Event> EventRegistry<E> {
    /// Stamps `event` with its family's latest revision and serializes its payload.
    ///
    /// # Errors
    ///
    /// [`Error::UnknownEventType`] when no family is registered for the event's type;
    /// [`Error::InvalidEventPayload`] when the payload fails to serialize.
    pub fn encode(&self, event: &E) -> Result<EncodedEvent, Error> {
        let event_type = event.event_type();
        let family = self
            .by_type
            .get(event_type)
            .ok_or_else(|| Error::UnknownEventType {
                event_type: event_type.to_owned(),
            })?;
        let payload = serde_json::to_value(event).map_err(|source| Error::InvalidEventPayload {
            event_type: event_type.to_owned(),
            event_revision: family.latest_revision,
            source,
        })?;
        Ok(EncodedEvent {
            event_type,
            event_revision: family.latest_revision,
            payload,
        })
    }

    /// Decodes a stored event into the latest shape, upcasting older revisions.
    ///
    /// # Errors
    ///
    /// [`Error::UnknownEventType`] when no family is registered for the stored type;
    /// [`Error::UnknownEventRevision`] when the family has no decoder for the stored revision;
    /// [`Error::InvalidEventPayload`] when the payload does not match that revision's shape.
    pub fn decode(&self, stored: &StoredEvent) -> Result<TimedEvent<E>, Error> {
        let event_type = &stored.event.event.event_type;
        let family =
            self.by_type
                .get(event_type.as_str())
                .ok_or_else(|| Error::UnknownEventType {
                    event_type: event_type.clone(),
                })?;
        let decode = if stored.event_revision == family.latest_revision {
            &family.latest
        } else {
            &family
                .previous
                .iter()
                .find(|u| u.revision == stored.event_revision)
                .ok_or_else(|| Error::UnknownEventRevision {
                    event_type: event_type.clone(),
                    event_revision: stored.event_revision,
                })?
                .decode
        };
        let event =
            decode(&stored.event.event.payload).map_err(|source| Error::InvalidEventPayload {
                event_type: event_type.clone(),
                event_revision: stored.event_revision,
                source,
            })?;
        Ok(TimedEvent {
            event,
            occurred_at: stored.event.occurred_at,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{BaseEvent, EventMetadata};
    use serde::Deserialize;
    use serde_json::{Value, json};

    fn ts() -> jiff::Timestamp {
        "2026-01-01T00:00:00Z".parse().unwrap()
    }

    fn stored(event_type: &str, event_revision: u32, payload: Value) -> StoredEvent {
        StoredEvent {
            global_position: 1,
            stream_id: "s1".into(),
            stream_version: 1,
            aggregate_type: "widget".into(),
            event_id: "e1".into(),
            event_revision,
            event: TimedEvent {
                event: BaseEvent {
                    event_type: event_type.into(),
                    payload,
                },
                occurred_at: ts(),
            },
            metadata: EventMetadata {
                correlation_id: "c1".into(),
                causation_id: None,
                actor: None,
            },
            recorded_at: ts(),
        }
    }

    fn family_defect<E>(r: Result<EventRegistry<E>, Error>) -> Option<EventFamilyDefect> {
        match r {
            Ok(_) => None,
            Err(Error::InvalidEventFamily { defect, .. }) => Some(defect),
            Err(e) => panic!("unexpected error: {e}"),
        }
    }

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Empty {}

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Created {
        name: String,
    }

    #[derive(Serialize, Debug, PartialEq)]
    #[serde(untagged)]
    enum WidgetEvent {
        Created(Created),
        Deleted(Empty),
    }

    impl Event for WidgetEvent {
        fn event_type(&self) -> &'static str {
            match self {
                Self::Created(_) => "widget.created",
                Self::Deleted(_) => "widget.deleted",
            }
        }
    }

    fn widget_registry() -> EventRegistry<WidgetEvent> {
        EventRegistry::builder()
            .family(EventFamily::new("widget.created", 1, WidgetEvent::Created))
            .build()
            .unwrap()
    }

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct CreatedV2 {
        name: String,
        sku: String,
    }

    #[derive(Deserialize)]
    struct CreatedV1 {
        name: String,
    }

    #[derive(Serialize, Debug, PartialEq)]
    #[serde(untagged)]
    enum WidgetV2Event {
        Created(CreatedV2),
    }

    impl Event for WidgetV2Event {
        fn event_type(&self) -> &'static str {
            match self {
                Self::Created(_) => "widget.created",
            }
        }
    }

    fn v1_to_v2(v1: CreatedV1) -> CreatedV2 {
        CreatedV2 {
            name: v1.name,
            sku: "unknown".into(),
        }
    }

    fn family_v3(revisions: &[u32]) -> EventFamily<WidgetV2Event, CreatedV2> {
        family_at(3, revisions)
    }

    fn family_at(latest: u32, revisions: &[u32]) -> EventFamily<WidgetV2Event, CreatedV2> {
        revisions.iter().fold(
            EventFamily::new("widget.created", latest, WidgetV2Event::Created),
            |f, &r| f.upcaster(r, v1_to_v2),
        )
    }

    #[test]
    fn encode_stamps_latest_revision() {
        let encoded = widget_registry()
            .encode(&WidgetEvent::Created(Created { name: "a".into() }))
            .unwrap();
        assert_eq!(
            encoded,
            EncodedEvent {
                event_type: "widget.created",
                event_revision: 1,
                payload: json!({"name": "a"}),
            }
        );
    }

    #[test]
    fn encode_rejects_unregistered_type() {
        let err = widget_registry()
            .encode(&WidgetEvent::Deleted(Empty {}))
            .unwrap_err();
        assert!(
            matches!(err, Error::UnknownEventType { event_type } if event_type == "widget.deleted")
        );
    }

    #[test]
    fn decode_rejects_invalid_payload() {
        let err = widget_registry()
            .decode(&stored("widget.created", 1, json!({"name": 1})))
            .unwrap_err();
        let Error::InvalidEventPayload {
            event_type,
            event_revision,
            source,
        } = err
        else {
            panic!("wrong variant: {err}");
        };
        assert_eq!(event_type, "widget.created");
        assert_eq!(event_revision, 1);
        assert!(source.is_data());
    }

    #[test]
    fn decode_upcasts_older_revision() {
        let registry = EventRegistry::builder()
            .family(family_at(2, &[1]))
            .build()
            .unwrap();
        let decoded = registry
            .decode(&stored("widget.created", 1, json!({"name": "a"})))
            .unwrap();
        assert_eq!(
            decoded.event,
            WidgetV2Event::Created(CreatedV2 {
                name: "a".into(),
                sku: "unknown".into(),
            })
        );
        assert_eq!(decoded.occurred_at, ts());
    }

    #[test]
    fn decode_rejects_unknown_revision() {
        let err = widget_registry()
            .decode(&stored("widget.created", 5, json!({"name": "a"})))
            .unwrap_err();
        assert!(matches!(
            err,
            Error::UnknownEventRevision {
                event_revision: 5,
                ..
            }
        ));
    }

    #[test]
    fn build_rejects_duplicate_type() {
        let r = EventRegistry::builder()
            .family(EventFamily::new("widget.created", 1, WidgetEvent::Created))
            .family(EventFamily::new("widget.created", 1, WidgetEvent::Created))
            .build();
        assert_eq!(family_defect(r), Some(EventFamilyDefect::DuplicateType));
    }

    #[test]
    fn build_rejects_missing_upcaster() {
        let r = EventRegistry::builder().family(family_v3(&[1])).build();
        assert_eq!(family_defect(r), Some(EventFamilyDefect::MissingUpcaster));
    }

    #[test]
    fn build_rejects_duplicate_revision() {
        let r = EventRegistry::builder()
            .family(family_v3(&[1, 1, 2]))
            .build();
        assert_eq!(family_defect(r), Some(EventFamilyDefect::DuplicateRevision));
    }

    #[test]
    fn build_rejects_revision_at_latest() {
        let r = EventRegistry::builder()
            .family(family_v3(&[1, 2, 3]))
            .build();
        assert_eq!(
            family_defect(r),
            Some(EventFamilyDefect::RevisionOutOfRange)
        );
    }

    #[test]
    fn build_rejects_revision_zero() {
        let r = EventRegistry::builder()
            .family(family_at(2, &[0, 1]))
            .build();
        assert_eq!(
            family_defect(r),
            Some(EventFamilyDefect::RevisionOutOfRange)
        );
    }

    #[test]
    fn decode_rejects_invalid_payload_at_latest() {
        let err = widget_registry()
            .decode(&stored("widget.created", 1, json!({"name": 123})))
            .unwrap_err();
        assert!(matches!(err, Error::InvalidEventPayload { .. }));
    }

    #[test]
    fn decode_rejects_unknown_type() {
        let err = widget_registry()
            .decode(&stored("widget.deleted", 1, json!({})))
            .unwrap_err();
        assert!(
            matches!(err, Error::UnknownEventType { event_type } if event_type == "widget.deleted")
        );
    }
}
