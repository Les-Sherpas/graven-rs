use std::sync::atomic::{AtomicU64, Ordering};

use crate::events::EventRegistry;
use crate::types::TimedEvent;

static NEXT_AGGREGATE_ID: AtomicU64 = AtomicU64::new(0);

/// Identity of one `Aggregate` value: two aggregates built from identical config differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AggregateId(u64);

/// The state a decision left behind and the events it appended, as projections receive it.
#[derive(Debug, Clone, PartialEq)]
pub struct StateWithEvents<S, E> {
    /// State after the appended events.
    pub state: S,
    /// Events this decision appended, in stream order, elided no-ops excluded.
    pub appended: Vec<TimedEvent<E>>,
}

/// The evolve half of a decider: how one aggregate type's state follows from its events.
pub struct Aggregate<S, E> {
    id: AggregateId,
    type_name: &'static str,
    events: EventRegistry<E>,
    initial_state: S,
    // fn pointer: cannot capture, keeps evolve pure of outside state.
    evolve: fn(S, &TimedEvent<E>) -> S,
    no_op: Option<fn(&S, &S) -> bool>,
}

impl<S, E> Aggregate<S, E> {
    /// Each call gets a new [`AggregateId`]; `aggregate_type` is the type stored on each event
    /// row and the key projections are matched on.
    #[must_use]
    pub fn new(
        aggregate_type: &'static str,
        events: EventRegistry<E>,
        initial_state: S,
        evolve: fn(S, &TimedEvent<E>) -> S,
    ) -> Self {
        Self {
            id: AggregateId(NEXT_AGGREGATE_ID.fetch_add(1, Ordering::Relaxed)),
            type_name: aggregate_type,
            events,
            initial_state,
            evolve,
            no_op: None,
        }
    }

    /// `decide` drops an emitted event whose evolve leaves the state equal to before it.
    #[must_use]
    pub fn elide_no_ops(mut self) -> Self
    where
        S: PartialEq,
    {
        self.no_op = Some(<S as PartialEq>::eq);
        self
    }

    /// Whether [`Aggregate::elide_no_ops`] was called.
    #[must_use]
    pub fn elides_no_ops(&self) -> bool {
        self.no_op.is_some()
    }

    /// Unique to this value: inline projections must be built over this very object.
    #[must_use]
    pub fn id(&self) -> AggregateId {
        self.id
    }

    /// The type name given to [`Aggregate::new`].
    #[must_use]
    pub fn aggregate_type(&self) -> &'static str {
        self.type_name
    }

    /// Decodes and upcasts this aggregate's stored events.
    #[must_use]
    pub fn events(&self) -> &EventRegistry<E> {
        &self.events
    }

    /// State of a stream with no events.
    #[must_use]
    pub fn initial_state(&self) -> &S {
        &self.initial_state
    }

    /// Applies the `evolve` function given to [`Aggregate::new`].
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

    /// Evolves `state` by `event`; `false` when no-op elision is on and the state is unchanged,
    /// in which case the state before the event is returned.
    pub(crate) fn evolve_unless_no_op(&self, state: S, event: &TimedEvent<E>) -> (S, bool)
    where
        S: Clone,
    {
        match self.no_op {
            None => ((self.evolve)(state, event), true),
            Some(eq) => {
                let next = (self.evolve)(state.clone(), event);
                if eq(&state, &next) {
                    (state, false)
                } else {
                    (next, true)
                }
            }
        }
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
