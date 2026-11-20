use crate::errors::Error;
use crate::store::ProjectionErrorContext;
use crate::types::{AppendRequest, BaseEvent, ExpectedVersion, StoredEvent, TimedEvent};

/// # Errors
///
/// [`Error::StaleStreamVersion`] when `current_version` differs from the request's expectation.
pub fn assert_expected_version(request: &AppendRequest, current_version: u64) -> Result<(), Error> {
    let expected = match request.expected {
        ExpectedVersion::NoStream => 0,
        ExpectedVersion::Exact(version) => version,
    };
    if current_version == expected {
        Ok(())
    } else {
        Err(Error::StaleStreamVersion {
            stream_id: request.stream_id.clone(),
            expected,
            actual: current_version,
        })
    }
}

#[must_use]
pub fn build_stored_events(
    request: AppendRequest,
    base_position: u64,
    current_version: u64,
    recorded_at: jiff::Timestamp,
) -> Vec<StoredEvent> {
    request
        .events
        .into_iter()
        .zip(1u64..)
        .map(|(event, k)| StoredEvent {
            global_position: base_position + k,
            stream_id: request.stream_id.clone(),
            stream_version: current_version + k,
            aggregate_type: request.aggregate_type.clone(),
            event_id: event.event_id,
            event_revision: event.event_revision,
            event: TimedEvent {
                event: BaseEvent {
                    event_type: event.event_type,
                    payload: event.payload,
                },
                occurred_at: event.occurred_at,
            },
            metadata: request.metadata.clone(),
            recorded_at,
        })
        .collect()
}

pub fn default_projection_error_handler(
    error: &(dyn std::error::Error + Send + Sync + 'static),
    context: ProjectionErrorContext<'_>,
) {
    log::error!(
        "graven: projection {} failed for stream {}: {error}",
        context.projection,
        context.stream_id
    );
}
