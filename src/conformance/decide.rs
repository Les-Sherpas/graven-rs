use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::{Harness, Setup, open};
use crate::aggregate::Aggregate;
use crate::decide::{DecideOptions, DecideOutcome, Proposal, decide};
use crate::errors::Error;
use crate::events::{Event, EventFamily, EventRegistry};
use crate::projection::{AggregateProjection, ProjectionContext};
use crate::store::{
    EventStore, EventStoreTransaction, GlobalReadOptions, Projection, ProjectionErrorContext,
};
use crate::types::{
    AppendRequest, AppendResult, EventMetadata, EventToAppend, ExpectedVersion, StoredEvent,
    TimedEvent,
};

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
    let counter = Aggregate::new(
        "counter",
        events,
        None,
        |state: State, event| match &event.event {
            CounterEvent::Created(_) => Some(Counter { count: 0 }),
            CounterEvent::Incremented(Incremented { by: 0 }) => {
                state.or(Some(Counter { count: 0 }))
            }
            CounterEvent::Incremented(Incremented { by }) => Some(Counter {
                count: state.map_or(0, |c| c.count) + by,
            }),
        },
    );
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
) -> impl FnMut(&State, &[TimedEvent<CounterEvent>]) -> Option<Proposal<CounterEvent, ()>> + Send {
    move |_, _| {
        Some(Proposal {
            emit: vec![CounterEvent::Incremented(Incremented { by })],
            result: (),
        })
    }
}

pub(crate) async fn appends_and_increments_the_version_across_two_calls<H: Harness>() {
    let (store, _guard) = open::<H>().await;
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

pub(crate) async fn a_none_decision_is_refused_and_appends_nothing<H: Harness>() {
    let (store, _guard) = open::<H>().await;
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

pub(crate) async fn an_elided_no_op_returns_no_op_and_leaves_the_position<H: Harness>() {
    let (store, _guard) = open::<H>().await;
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

pub(crate) async fn two_concurrent_decides_on_one_stream_both_append<H: Harness>() {
    let (store, _guard) = open::<H>().await;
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

pub(crate) async fn a_direct_append_against_a_stale_version_is_rejected<H: Harness>() {
    let (store, _guard) = open::<H>().await;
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

pub(crate) async fn the_clock_option_stamps_occurred_at<H: Harness>() {
    let (store, _guard) = open::<H>().await;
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
struct Intercepted<St> {
    inner: St,
    intercept: Intercept,
}

struct InterceptedTx<Tx> {
    inner: Tx,
    intercept: Intercept,
}

impl<St: EventStore> EventStore for Intercepted<St> {
    type Writer = St::Writer;
    type Transaction = InterceptedTx<St::Transaction>;

    async fn begin(&self) -> Result<Self::Transaction, Error> {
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

impl<Tx: EventStoreTransaction> EventStoreTransaction for InterceptedTx<Tx> {
    type Writer = Tx::Writer;
    type Savepoint = Tx::Savepoint;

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

    fn writer(&mut self) -> &mut Tx::Writer {
        self.inner.writer()
    }

    fn projections(&self) -> &[Arc<dyn Projection<Tx::Writer>>] {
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

    fn lock_stream(&mut self, stream_id: &str) -> impl Future<Output = Result<(), Error>> + Send {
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

    fn savepoint(&mut self) -> impl Future<Output = Result<Tx::Savepoint, Error>> + Send {
        self.inner.savepoint()
    }

    fn release_savepoint(
        &mut self,
        savepoint: Tx::Savepoint,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        self.inner.release_savepoint(savepoint)
    }

    fn rollback_to_savepoint(
        &mut self,
        savepoint: Tx::Savepoint,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        self.inner.rollback_to_savepoint(savepoint)
    }

    fn commit(self) -> impl Future<Output = Result<(), Error>> + Send {
        self.inner.commit()
    }
}

fn intercepted<St: Clone>(
    store: &St,
    intercept: impl Fn(&AppendRequest) -> Result<(), Error> + Send + Sync + 'static,
) -> Intercepted<St> {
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

pub(crate) async fn retries_a_stale_version_and_succeeds<H: Harness>() {
    let (store, _guard) = open::<H>().await;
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

pub(crate) async fn persistent_stale_versions_end_in_concurrent_modification<H: Harness>() {
    let (store, _guard) = open::<H>().await;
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

pub(crate) async fn a_non_retryable_error_propagates_without_retrying<H: Harness>() {
    let (store, _guard) = open::<H>().await;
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

pub(crate) async fn disabled_inline_projections_skip_even_a_mismatched_projection<H: Harness>() {
    let counter = make_counter(false);
    let other_counter = Arc::new(make_counter(false));
    let ran = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&ran);
    let projection = AggregateProjection::new(
        "widgets",
        other_counter,
        move |_: ProjectionContext<'_, State, CounterEvent, H::Writer>| {
            seen.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        },
    );
    let (store, _guard) = H::open(Setup::default().projection(projection)).await;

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

pub(crate) async fn a_throwing_projection_with_the_default_handler_does_not_fail_decide<
    H: Harness,
>() {
    let counter = Arc::new(make_counter(false));
    let projection = AggregateProjection::new(
        "counters",
        Arc::clone(&counter),
        |_: ProjectionContext<'_, State, CounterEvent, H::Writer>| {
            Box::pin(async { Err("boom".into()) })
        },
    );
    let (store, _guard) = H::open(Setup::default().projection(projection)).await;

    let outcome = decide(&store, &counter, "c1", created(), &DecideOptions::default())
        .await
        .unwrap();
    assert!(matches!(outcome, DecideOutcome::Appended { .. }));
}
