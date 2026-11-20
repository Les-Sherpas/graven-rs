use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use crate::aggregate::{Aggregate, StateWithEvents};
use crate::errors::Error;
use crate::events::{EncodedEvent, Event};
use crate::store::{
    EventStore, EventStoreTransaction, ProjectInput, Projection, ProjectionErrorContext,
};
use crate::types::{
    AppendRequest, EventMetadata, EventToAppend, ExpectedVersion, StoredEvent, TimedEvent,
};

pub struct Proposal<E, R> {
    pub emit: Vec<E>,
    pub result: R,
}

#[derive(Debug, Clone, PartialEq)]
pub enum DecideOutcome<R> {
    Appended {
        result: R,
        version: u64,
        events: Vec<StoredEvent>,
    },
    /// The decision returned `None`.
    Refused,
    /// Every emitted event was elided as a no-op.
    NoOp,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetadataOverrides {
    pub correlation_id: Option<String>,
    pub causation_id: Option<String>,
    pub actor: Option<String>,
}

pub struct DecideOptions {
    pub metadata: MetadataOverrides,
    pub occurred_at: Option<jiff::Timestamp>,
    /// `None`: UUID v4.
    pub new_id: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    /// `None`: `jiff::Timestamp::now`.
    pub clock: Option<Arc<dyn Fn() -> jiff::Timestamp + Send + Sync>>,
    pub max_attempts: u32,
    /// Doubled per attempt.
    pub initial_delay: Duration,
    pub run_inline_projections: bool,
}

impl Default for DecideOptions {
    fn default() -> Self {
        Self {
            metadata: MetadataOverrides::default(),
            occurred_at: None,
            new_id: None,
            clock: None,
            max_attempts: 3,
            initial_delay: Duration::from_millis(25),
            run_inline_projections: true,
        }
    }
}

/// Folds the stream, asks `decision` for events, appends them and runs the inline projections over
/// this aggregate, all in one transaction. Retries on a version conflict, with exponential backoff.
///
/// # Errors
///
/// [`Error::ConcurrentModification`] after `max_attempts` version conflicts;
/// [`Error::ProjectionAggregateMismatch`] when a registered projection over this aggregate type was
/// built over another aggregate object; event decode/encode errors; any store error. A failing
/// projection is reported to the store's error handler, never returned.
pub async fn decide<St, S, E, R, F>(
    store: &St,
    aggregate: &Aggregate<S, E>,
    stream_id: &str,
    mut decision: F,
    options: &DecideOptions,
) -> Result<DecideOutcome<R>, Error>
where
    St: EventStore,
    S: Clone + Send + Sync + 'static,
    E: Event + Send + Sync + 'static,
    R: Send,
    F: FnMut(&S, &[TimedEvent<E>]) -> Option<Proposal<E, R>> + Send,
{
    let mut attempt: u32 = 1;
    loop {
        match attempt_decide(store, aggregate, stream_id, &mut decision, options).await {
            Err(Error::StaleStreamVersion { .. } | Error::StreamVersionConflict { .. }) => {
                if attempt >= options.max_attempts {
                    return Err(Error::ConcurrentModification {
                        stream_id: stream_id.to_owned(),
                        attempts: attempt,
                    });
                }
                let delay = 2u32
                    .checked_pow(attempt - 1)
                    .and_then(|factor| options.initial_delay.checked_mul(factor))
                    .unwrap_or(Duration::MAX);
                tokio::time::sleep(delay).await;
                attempt += 1;
            }
            other => return other,
        }
    }
}

async fn attempt_decide<St, S, E, R, F>(
    store: &St,
    aggregate: &Aggregate<S, E>,
    stream_id: &str,
    decision: &mut F,
    options: &DecideOptions,
) -> Result<DecideOutcome<R>, Error>
where
    St: EventStore,
    S: Clone + Send + Sync + 'static,
    E: Event + Send + Sync + 'static,
    R: Send,
    F: FnMut(&S, &[TimedEvent<E>]) -> Option<Proposal<E, R>> + Send,
{
    let mut tx = store.begin().await?;

    let projections: Vec<_> = if options.run_inline_projections {
        tx.projections()
            .iter()
            .filter(|p| p.aggregate_type() == aggregate.aggregate_type())
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    if let Some(p) = projections
        .iter()
        .find(|p| p.aggregate_id() != aggregate.id())
    {
        return Err(Error::ProjectionAggregateMismatch {
            projection: p.name().to_owned(),
            aggregate_type: aggregate.aggregate_type().to_owned(),
        });
    }
    for p in &projections {
        tx.lock_projection_shared(p.name()).await?;
    }
    tx.lock_stream(stream_id).await?;

    let existing = tx.read_stream(stream_id).await?;
    let events = existing
        .iter()
        .map(|row| aggregate.events().decode(row))
        .collect::<Result<Vec<_>, _>>()?;
    let state = aggregate.fold(&events);

    let Some(Proposal { emit, result }) = decision(&state, &events) else {
        return Ok(DecideOutcome::Refused);
    };

    let occurred_at = options.occurred_at.unwrap_or_else(|| {
        options
            .clock
            .as_ref()
            .map_or_else(jiff::Timestamp::now, |c| c())
    });
    let Some((next, encoded, appended)) = evolve_proposal(aggregate, state, emit, occurred_at)?
    else {
        return Ok(DecideOutcome::NoOp);
    };

    let new_id = || {
        options
            .new_id
            .as_ref()
            .map_or_else(|| uuid::Uuid::new_v4().to_string(), |f| f())
    };
    let to_append = encoded
        .into_iter()
        .map(|e| EventToAppend {
            event_id: new_id(),
            event_type: e.event_type.to_owned(),
            event_revision: e.event_revision,
            payload: e.payload,
            occurred_at,
        })
        .collect();
    let overrides = &options.metadata;
    let appended_result = tx
        .append(AppendRequest {
            stream_id: stream_id.to_owned(),
            aggregate_type: aggregate.aggregate_type().to_owned(),
            expected: existing.last().map_or(ExpectedVersion::NoStream, |e| {
                ExpectedVersion::Exact(e.stream_version)
            }),
            events: to_append,
            metadata: EventMetadata {
                correlation_id: overrides.correlation_id.clone().unwrap_or_else(new_id),
                causation_id: overrides.causation_id.clone(),
                actor: overrides.actor.clone(),
            },
        })
        .await?;

    if !projections.is_empty() {
        let fold = StateWithEvents {
            state: next,
            appended,
        };
        apply_inline_projections(
            &mut tx,
            &projections,
            stream_id,
            appended_result.new_version,
            &fold,
        )
        .await?;
    }

    tx.commit().await?;
    Ok(DecideOutcome::Appended {
        result,
        version: appended_result.new_version,
        events: appended_result.stored,
    })
}

type Evolved<S, E> = (S, Vec<EncodedEvent>, Vec<TimedEvent<E>>);

/// Encodes `emit` and folds it onto `state`, dropping no-op events when the aggregate opts in;
/// `None` when it opts in and every event was a no-op.
fn evolve_proposal<S: Clone, E: Event>(
    aggregate: &Aggregate<S, E>,
    state: S,
    emit: Vec<E>,
    occurred_at: jiff::Timestamp,
) -> Result<Option<Evolved<S, E>>, Error> {
    let mut next = state;
    let mut encoded = Vec::with_capacity(emit.len());
    let mut appended = Vec::with_capacity(emit.len());
    for event in emit {
        let encoding = aggregate.events().encode(&event)?;
        let timed = TimedEvent { event, occurred_at };
        let (evolved, applied) = aggregate.evolve_unless_no_op(next, &timed);
        next = evolved;
        if applied {
            encoded.push(encoding);
            appended.push(timed);
        }
    }
    if aggregate.elides_no_ops() && appended.is_empty() {
        return Ok(None);
    }
    Ok(Some((next, encoded, appended)))
}

/// Runs each projection in a savepoint; a failure rolls back only that projection's writes and
/// goes to the store's error handler.
async fn apply_inline_projections<Tx: EventStoreTransaction>(
    tx: &mut Tx,
    projections: &[Arc<dyn Projection<Tx::Writer>>],
    stream_id: &str,
    version: u64,
    fold: &(dyn Any + Send + Sync),
) -> Result<(), Error> {
    for p in projections {
        let savepoint = tx.savepoint().await?;
        let outcome = p
            .project(ProjectInput {
                stream_id,
                version,
                fold,
                writer: tx.writer(),
            })
            .await;
        match outcome {
            Ok(()) => tx.release_savepoint(savepoint).await?,
            Err(error) => {
                tx.rollback_to_savepoint(savepoint).await?;
                tx.on_projection_error(
                    &*error,
                    ProjectionErrorContext {
                        projection: p.name(),
                        stream_id,
                    },
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::events::{EventFamily, EventRegistry};
    use crate::memory::{InMemorySavepoint, InMemoryStore, InMemoryTransaction};
    use crate::memory_tables::Tables;
    use crate::projection::{AggregateProjection, ProjectionContext};
    use crate::store::GlobalReadOptions;
    use crate::types::AppendResult;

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

    type State = Option<Counter>;

    fn make_counter(elide: bool) -> Aggregate<State, CounterEvent> {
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
            .unwrap();
        let counter = Aggregate::new("counter", events, None, |state: State, event| match &event
            .event
        {
            CounterEvent::Created(_) => Some(Counter { count: 0 }),
            CounterEvent::Incremented(Incremented { by: 0 }) => {
                state.or(Some(Counter { count: 0 }))
            }
            CounterEvent::Incremented(Incremented { by }) => Some(Counter {
                count: state.map_or(0, |c| c.count) + by,
            }),
        });
        if elide {
            counter.elide_no_ops()
        } else {
            counter
        }
    }

    type Decision = fn(&State, &[TimedEvent<CounterEvent>]) -> Option<Proposal<CounterEvent, ()>>;

    fn created() -> Decision {
        |_, _| {
            Some(Proposal {
                emit: vec![CounterEvent::Created(Empty {})],
                result: (),
            })
        }
    }

    fn incremented(
        by: i64,
    ) -> impl FnMut(&State, &[TimedEvent<CounterEvent>]) -> Option<Proposal<CounterEvent, ()>> + Send
    {
        move |_, _| {
            Some(Proposal {
                emit: vec![CounterEvent::Incremented(Incremented { by })],
                result: (),
            })
        }
    }

    #[tokio::test]
    async fn appends_and_increments_the_version_across_two_calls() {
        let store = InMemoryStore::new();
        let counter = make_counter(false);
        let options = DecideOptions::default();

        let first = decide(
            &store,
            &counter,
            "c1",
            |_, _| {
                Some(Proposal {
                    emit: vec![CounterEvent::Created(Empty {})],
                    result: "created",
                })
            },
            &options,
        )
        .await
        .unwrap();
        assert!(matches!(
            first,
            DecideOutcome::Appended {
                result: "created",
                version: 1,
                ..
            }
        ));

        let second = decide(
            &store,
            &counter,
            "c1",
            |state: &State, _| {
                Some(Proposal {
                    emit: vec![CounterEvent::Incremented(Incremented { by: 5 })],
                    result: state.clone(),
                })
            },
            &options,
        )
        .await
        .unwrap();
        assert!(matches!(
            second,
            DecideOutcome::Appended {
                result: Some(Counter { count: 0 }),
                version: 2,
                ..
            }
        ));

        let versions: Vec<_> = store
            .read_stream("c1")
            .await
            .unwrap()
            .iter()
            .map(|e| e.stream_version)
            .collect();
        assert_eq!(versions, [1, 2]);
    }

    #[tokio::test]
    async fn a_none_decision_is_refused_and_appends_nothing() {
        let store = InMemoryStore::new();
        let outcome = decide(
            &store,
            &make_counter(false),
            "c1",
            |_, _| None::<Proposal<CounterEvent, ()>>,
            &DecideOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(outcome, DecideOutcome::Refused);
        assert_eq!(store.current_position().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn an_elided_no_op_returns_no_op_and_leaves_the_position() {
        let store = InMemoryStore::new();
        let counter = make_counter(true);
        let options = DecideOptions::default();
        decide(&store, &counter, "c1", created(), &options)
            .await
            .unwrap();
        let before = store.current_position().await.unwrap();

        let outcome = decide(&store, &counter, "c1", incremented(0), &options)
            .await
            .unwrap();
        assert_eq!(outcome, DecideOutcome::NoOp);
        assert_eq!(store.current_position().await.unwrap(), before);
    }

    #[tokio::test]
    async fn two_concurrent_decides_on_one_stream_both_append() {
        let store = InMemoryStore::new();
        let counter = make_counter(false);
        let options = DecideOptions::default();
        decide(&store, &counter, "c1", created(), &options)
            .await
            .unwrap();

        let (a, b) = tokio::join!(
            decide(&store, &counter, "c1", incremented(1), &options),
            decide(&store, &counter, "c1", incremented(1), &options),
        );
        a.unwrap();
        b.unwrap();

        assert_eq!(store.read_stream("c1").await.unwrap().len(), 3);
        assert_eq!(store.current_position().await.unwrap(), 3);
    }

    #[tokio::test]
    async fn a_direct_append_against_a_stale_version_is_rejected() {
        let store = InMemoryStore::new();
        let counter = make_counter(false);
        let options = DecideOptions::default();
        decide(&store, &counter, "c1", created(), &options)
            .await
            .unwrap();
        decide(&store, &counter, "c1", incremented(1), &options)
            .await
            .unwrap();

        let mut tx = store.begin().await.unwrap();
        let error = tx
            .append(AppendRequest {
                stream_id: "c1".into(),
                aggregate_type: "counter".into(),
                expected: ExpectedVersion::Exact(0),
                events: vec![EventToAppend {
                    event_id: "x".into(),
                    event_type: "counter.incremented".into(),
                    event_revision: 1,
                    payload: serde_json::json!({ "by": 1 }),
                    occurred_at: jiff::Timestamp::now(),
                }],
                metadata: EventMetadata {
                    correlation_id: "x".into(),
                    causation_id: None,
                    actor: None,
                },
            })
            .await
            .unwrap_err();
        assert!(matches!(error, Error::StaleStreamVersion { .. }));
    }

    #[tokio::test]
    async fn the_clock_option_stamps_occurred_at() {
        let store = InMemoryStore::new();
        let fixed: jiff::Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();
        decide(
            &store,
            &make_counter(false),
            "c1",
            created(),
            &DecideOptions {
                clock: Some(Arc::new(move || fixed)),
                ..DecideOptions::default()
            },
        )
        .await
        .unwrap();

        let stored = store.read_stream("c1").await.unwrap();
        assert_eq!(stored[0].event.occurred_at, fixed);
    }

    type Intercept = Arc<dyn Fn(&AppendRequest) -> Result<(), Error> + Send + Sync>;

    /// Runs every `append` through `intercept` first; every other member forwards unchanged.
    struct Intercepted {
        inner: InMemoryStore,
        intercept: Intercept,
    }

    struct InterceptedTx {
        inner: InMemoryTransaction,
        intercept: Intercept,
    }

    impl EventStore for Intercepted {
        type Writer = Tables;
        type Transaction = InterceptedTx;

        async fn begin(&self) -> Result<InterceptedTx, Error> {
            Ok(InterceptedTx {
                inner: self.inner.begin().await?,
                intercept: Arc::clone(&self.intercept),
            })
        }

        async fn append(&self, request: AppendRequest) -> Result<AppendResult, Error> {
            (self.intercept)(&request)?;
            self.inner.append(request).await
        }

        fn write_checkpoint(
            &self,
            projector_name: &str,
            position: u64,
        ) -> impl Future<Output = Result<(), Error>> + Send {
            self.inner.write_checkpoint(projector_name, position)
        }

        fn read_stream(
            &self,
            stream_id: &str,
        ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
            self.inner.read_stream(stream_id)
        }

        fn read_global(
            &self,
            options: &GlobalReadOptions,
        ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
            self.inner.read_global(options)
        }

        fn read_stream_ids(
            &self,
            aggregate_type: &str,
        ) -> impl Future<Output = Result<Vec<String>, Error>> + Send {
            self.inner.read_stream_ids(aggregate_type)
        }

        fn current_position(&self) -> impl Future<Output = Result<u64, Error>> + Send {
            self.inner.current_position()
        }

        fn read_checkpoint(
            &self,
            projector_name: &str,
        ) -> impl Future<Output = Result<u64, Error>> + Send {
            self.inner.read_checkpoint(projector_name)
        }
    }

    impl EventStoreTransaction for InterceptedTx {
        type Writer = Tables;
        type Savepoint = InMemorySavepoint;

        fn read_stream(
            &mut self,
            stream_id: &str,
        ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
            self.inner.read_stream(stream_id)
        }

        fn read_global(
            &mut self,
            options: &GlobalReadOptions,
        ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
            self.inner.read_global(options)
        }

        fn read_stream_ids(
            &mut self,
            aggregate_type: &str,
        ) -> impl Future<Output = Result<Vec<String>, Error>> + Send {
            self.inner.read_stream_ids(aggregate_type)
        }

        fn current_position(&mut self) -> impl Future<Output = Result<u64, Error>> + Send {
            self.inner.current_position()
        }

        fn read_checkpoint(
            &mut self,
            projector_name: &str,
        ) -> impl Future<Output = Result<u64, Error>> + Send {
            self.inner.read_checkpoint(projector_name)
        }

        fn writer(&mut self) -> &mut Tables {
            self.inner.writer()
        }

        fn projections(&self) -> &[Arc<dyn Projection<Tables>>] {
            self.inner.projections()
        }

        fn on_projection_error(
            &self,
            error: &(dyn std::error::Error + Send + Sync + 'static),
            context: ProjectionErrorContext<'_>,
        ) {
            self.inner.on_projection_error(error, context);
        }

        async fn append(&mut self, request: AppendRequest) -> Result<AppendResult, Error> {
            (self.intercept)(&request)?;
            self.inner.append(request).await
        }

        fn write_checkpoint(
            &mut self,
            projector_name: &str,
            position: u64,
        ) -> impl Future<Output = Result<(), Error>> + Send {
            self.inner.write_checkpoint(projector_name, position)
        }

        fn lock_stream(
            &mut self,
            stream_id: &str,
        ) -> impl Future<Output = Result<(), Error>> + Send {
            self.inner.lock_stream(stream_id)
        }

        fn lock_projection_shared(
            &mut self,
            projection_name: &str,
        ) -> impl Future<Output = Result<(), Error>> + Send {
            self.inner.lock_projection_shared(projection_name)
        }

        fn lock_projection_exclusive(
            &mut self,
            projection_name: &str,
        ) -> impl Future<Output = Result<(), Error>> + Send {
            self.inner.lock_projection_exclusive(projection_name)
        }

        fn lock_checkpoint(
            &mut self,
            projector_name: &str,
        ) -> impl Future<Output = Result<u64, Error>> + Send {
            self.inner.lock_checkpoint(projector_name)
        }

        fn savepoint(&mut self) -> impl Future<Output = Result<InMemorySavepoint, Error>> + Send {
            self.inner.savepoint()
        }

        fn release_savepoint(
            &mut self,
            savepoint: InMemorySavepoint,
        ) -> impl Future<Output = Result<(), Error>> + Send {
            self.inner.release_savepoint(savepoint)
        }

        fn rollback_to_savepoint(
            &mut self,
            savepoint: InMemorySavepoint,
        ) -> impl Future<Output = Result<(), Error>> + Send {
            self.inner.rollback_to_savepoint(savepoint)
        }

        fn commit(self) -> impl Future<Output = Result<(), Error>> + Send {
            self.inner.commit()
        }
    }

    fn intercepted(
        store: &InMemoryStore,
        intercept: impl Fn(&AppendRequest) -> Result<(), Error> + Send + Sync + 'static,
    ) -> Intercepted {
        Intercepted {
            inner: store.clone(),
            intercept: Arc::new(intercept),
        }
    }

    fn stale(request: &AppendRequest) -> Error {
        Error::StaleStreamVersion {
            stream_id: request.stream_id.clone(),
            expected: 0,
            actual: 1,
        }
    }

    #[tokio::test]
    async fn retries_a_stale_version_and_succeeds() {
        let store = InMemoryStore::new();
        let counter = make_counter(false);
        decide(&store, &counter, "c1", created(), &DecideOptions::default())
            .await
            .unwrap();

        let calls = Arc::new(AtomicU32::new(0));
        let seen = Arc::clone(&calls);
        let flaky = intercepted(&store, move |request| {
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(stale(request))
            } else {
                Ok(())
            }
        });

        let outcome = decide(
            &flaky,
            &counter,
            "c1",
            incremented(1),
            &DecideOptions {
                initial_delay: Duration::from_millis(1),
                ..DecideOptions::default()
            },
        )
        .await
        .unwrap();
        assert!(matches!(outcome, DecideOutcome::Appended { .. }));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn persistent_stale_versions_end_in_concurrent_modification() {
        let store = InMemoryStore::new();
        let always_stale = intercepted(&store, |request| Err(stale(request)));

        let error = decide(
            &always_stale,
            &make_counter(false),
            "c1",
            created(),
            &DecideOptions {
                max_attempts: 2,
                initial_delay: Duration::from_millis(1),
                ..DecideOptions::default()
            },
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, Error::ConcurrentModification { stream_id, attempts: 2 } if stream_id == "c1")
        );
    }

    #[tokio::test]
    async fn a_non_retryable_error_propagates_without_retrying() {
        let store = InMemoryStore::new();
        let calls = Arc::new(AtomicU32::new(0));
        let seen = Arc::clone(&calls);
        let broken = intercepted(&store, move |request| {
            seen.fetch_add(1, Ordering::SeqCst);
            Err(Error::DuplicateEventId {
                stream_id: request.stream_id.clone(),
                event_id: "x".into(),
            })
        });

        let error = decide(
            &broken,
            &make_counter(false),
            "c1",
            created(),
            &DecideOptions::default(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, Error::DuplicateEventId { .. }));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn disabled_inline_projections_skip_even_a_mismatched_projection() {
        let counter = make_counter(false);
        let other_counter = Arc::new(make_counter(false));
        let ran = Arc::new(AtomicU32::new(0));
        let seen = Arc::clone(&ran);
        let projection = AggregateProjection::new(
            "widgets",
            other_counter,
            move |_: ProjectionContext<'_, State, CounterEvent, Tables>| {
                seen.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            },
        );
        let store = InMemoryStore::builder().projection(projection).build();

        let outcome = decide(
            &store,
            &counter,
            "c1",
            created(),
            &DecideOptions {
                run_inline_projections: false,
                ..DecideOptions::default()
            },
        )
        .await
        .unwrap();
        assert!(matches!(outcome, DecideOutcome::Appended { .. }));
        assert_eq!(ran.load(Ordering::SeqCst), 0);
    }
}
