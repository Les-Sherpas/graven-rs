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

/// What a decision returns to append: events to emit and a value handed back to the caller.
pub struct Proposal<E, R> {
    /// Events to append, in order.
    pub emit: Vec<E>,
    /// Returned in [`DecideOutcome::Appended`] once the transaction commits.
    pub result: R,
}

/// How a [`decide`] call ended without error.
#[derive(Debug, Clone, PartialEq)]
pub enum DecideOutcome<R> {
    /// Events were appended and the transaction committed.
    Appended {
        /// The proposal's `result`.
        result: R,
        /// The stream's version after the append.
        version: u64,
        /// The appended rows as stored, in stream order.
        events: Vec<StoredEvent>,
    },
    /// The decision returned `None`.
    Refused,
    /// Every emitted event was elided as a no-op.
    NoOp,
}

/// Metadata stamped on every event of one append; `None` fields fall back as documented.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetadataOverrides {
    /// `None`: a fresh id from `new_id`, shared by the append's events.
    pub correlation_id: Option<String>,
    /// Id of the message or event that caused this one; `None` stored as is.
    pub causation_id: Option<String>,
    /// Who triggered the decision; `None` stored as is.
    pub actor: Option<String>,
}

/// Knobs of one [`decide`] call; [`Default`] gives the values documented per field.
pub struct DecideOptions {
    /// Metadata of the appended events.
    pub metadata: MetadataOverrides,
    /// `occurred_at` of every appended event; `None`: `clock` at decision time.
    pub occurred_at: Option<jiff::Timestamp>,
    /// `None`: UUID v4.
    pub new_id: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    /// `None`: `jiff::Timestamp::now`.
    pub clock: Option<Arc<dyn Fn() -> jiff::Timestamp + Send + Sync>>,
    /// Attempts before [`Error::ConcurrentModification`], counting the first. Default 3.
    pub max_attempts: u32,
    /// Wait before the second attempt, doubled per attempt. Default 25 ms.
    pub initial_delay: Duration,
    /// `false` skips the store's inline projections for this call. Default `true`.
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
