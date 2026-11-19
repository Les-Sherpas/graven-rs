use crate::events::EventRegistry;
use crate::types::TimedEvent;

/// The evolve half of a decider: how one aggregate type's state follows from its events.
pub struct Aggregate<S, E> {
    type_name: &'static str,
    events: EventRegistry<E>,
    initial_state: S,
    // fn pointer: cannot capture, keeps evolve pure of outside state.
    evolve: fn(S, &TimedEvent<E>) -> S,
}

impl<S, E> Aggregate<S, E> {
    #[must_use]
    pub fn new(
        aggregate_type: &'static str,
        events: EventRegistry<E>,
        initial_state: S,
        evolve: fn(S, &TimedEvent<E>) -> S,
    ) -> Self {
        Self {
            type_name: aggregate_type,
            events,
            initial_state,
            evolve,
        }
    }

    #[must_use]
    pub fn aggregate_type(&self) -> &'static str {
        self.type_name
    }

    #[must_use]
    pub fn events(&self) -> &EventRegistry<E> {
        &self.events
    }

    #[must_use]
    pub fn initial_state(&self) -> &S {
        &self.initial_state
    }

    #[must_use]
    pub fn evolve(&self, state: S, event: &TimedEvent<E>) -> S {
        (self.evolve)(state, event)
    }

    /// Current state of a stream: `events` folded over a clone of the initial state, in order.
    #[must_use]
    pub fn fold<'a>(&self, events: impl IntoIterator<Item = &'a TimedEvent<E>>) -> S
    where
        S: Clone,
        E: 'a,
    {
        events
            .into_iter()
            .fold(self.initial_state.clone(), self.evolve)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{Event, EventFamily};
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Empty {}

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Incremented {
        by: i64,
    }

    #[derive(Serialize, Debug, PartialEq)]
    #[serde(untagged)]
    enum CounterEvent {
        Created(Empty),
        Incremented(Incremented),
    }

    impl Event for CounterEvent {
        fn event_type(&self) -> &'static str {
            match self {
                Self::Created(_) => "counter.created",
                Self::Incremented(_) => "counter.incremented",
            }
        }
    }

    #[derive(Debug, Clone, PartialEq)]
    struct Counter {
        count: i64,
    }

    fn counter() -> Aggregate<Option<Counter>, CounterEvent> {
        let events = EventRegistry::builder()
            .family(EventFamily::new(
                "counter.created",
                1,
                CounterEvent::Created,
            ))
            .family(EventFamily::new(
                "counter.incremented",
                1,
                CounterEvent::Incremented,
            ))
            .build()
            .expect("valid families");
        Aggregate::new("counter", events, None, |state, event| match &event.event {
            CounterEvent::Created(_) => Some(Counter { count: 0 }),
            CounterEvent::Incremented(Incremented { by }) => Some(Counter {
                count: state.map_or(0, |c| c.count) + by,
            }),
        })
    }

    fn at(event: CounterEvent) -> TimedEvent<CounterEvent> {
        TimedEvent {
            event,
            occurred_at: jiff::Timestamp::now(),
        }
    }

    #[test]
    fn fold_applies_events_in_order() {
        let events = [
            at(CounterEvent::Created(Empty {})),
            at(CounterEvent::Incremented(Incremented { by: 3 })),
            at(CounterEvent::Incremented(Incremented { by: 4 })),
        ];
        assert_eq!(counter().fold(&events), Some(Counter { count: 7 }));
    }

    #[test]
    fn fold_of_no_events_is_initial_state() {
        assert_eq!(counter().fold(&[]), None);
    }
}
