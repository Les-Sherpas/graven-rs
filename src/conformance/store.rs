use std::sync::Mutex;
use std::time::Duration;

use super::{Harness, open, rows};
use crate::errors::Error;
use crate::store::{EventStoreTransaction, GlobalReadOptions};
use crate::types::{AppendRequest, EventMetadata, EventToAppend, ExpectedVersion, StoredEvent};

pub(crate) fn event(event_id: &str, event_type: &str) -> EventToAppend {
    EventToAppend {
        event_id: event_id.into(),
        event_type: event_type.into(),
        event_revision: 1,
        payload: serde_json::json!({}),
        occurred_at: jiff::Timestamp::now(),
    }
}

pub(crate) fn request(
    stream_id: &str,
    aggregate_type: &str,
    expected: ExpectedVersion,
    events: Vec<EventToAppend>,
) -> AppendRequest {
    AppendRequest {
        stream_id: stream_id.into(),
        aggregate_type: aggregate_type.into(),
        expected,
        events,
        metadata: EventMetadata {
            correlation_id: "c".into(),
            causation_id: None,
            actor: None,
        },
    }
}

fn widget_created(stream_id: &str, expected: ExpectedVersion, event_id: &str) -> AppendRequest {
    request(
        stream_id,
        "widget",
        expected,
        vec![event(event_id, "widget.created")],
    )
}

fn all(from_position: u64, aggregate_type: Option<&str>) -> GlobalReadOptions {
    GlobalReadOptions {
        from_position,
        limit: 10,
        aggregate_type: aggregate_type.map(str::to_owned),
    }
}

fn ids(events: &[StoredEvent]) -> Vec<&str> {
    events.iter().map(|e| e.event_id.as_str()).collect()
}

pub(crate) async fn appends_and_reads_a_stream_in_version_order<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let mut tx = store.begin().await.unwrap();
    tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();
    let result = tx
        .append(widget_created("s1", ExpectedVersion::Exact(1), "e2"))
        .await
        .unwrap();
    tx.commit().await.unwrap();

    assert_eq!(result.new_version, 2);
    let events = store.read_stream("s1").await.unwrap();
    let versions: Vec<_> = events.iter().map(|e| e.stream_version).collect();
    assert_eq!(versions, [1, 2]);
    assert_eq!(store.current_position().await.unwrap(), 2);
}

pub(crate) async fn stale_version_is_rejected<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    store
        .append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();

    let error = store
        .append(widget_created("s1", ExpectedVersion::Exact(0), "e2"))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::StaleStreamVersion {
            expected: 0,
            actual: 1,
            ..
        }
    ));
}

pub(crate) async fn no_stream_against_an_existing_stream_is_stale_with_expected_0<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    store
        .append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();

    let error = store
        .append(widget_created("s1", ExpectedVersion::NoStream, "e2"))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::StaleStreamVersion { expected: 0, .. }
    ));
}

pub(crate) async fn repeated_event_id_across_streams_is_rejected<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    store
        .append(widget_created("s1", ExpectedVersion::NoStream, "dup"))
        .await
        .unwrap();

    let error = store
        .append(widget_created("s2", ExpectedVersion::NoStream, "dup"))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::DuplicateEventId { stream_id, event_id } if stream_id == "s2" && event_id == "dup")
    );
}

pub(crate) async fn a_rejected_append_leaves_its_transaction_usable<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let mut tx = store.begin().await.unwrap();
    tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();
    let error = tx
        .append(request(
            "s2",
            "widget",
            ExpectedVersion::NoStream,
            vec![event("e2", "widget.created"), event("e1", "widget.created")],
        ))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::DuplicateEventId { .. }));
    tx.append(widget_created("s3", ExpectedVersion::NoStream, "e3"))
        .await
        .unwrap();
    tx.commit().await.unwrap();

    assert_eq!(store.read_stream("s2").await.unwrap(), []);
    let log = store.read_global(&all(0, None)).await.unwrap();
    assert_eq!(ids(&log), ["e1", "e3"]);
    let positions: Vec<_> = log.iter().map(|e| e.global_position).collect();
    assert_eq!(positions, [1, 2]);
}

pub(crate) async fn dropping_a_transaction_rolls_back_its_append<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let mut tx = store.begin().await.unwrap();
    tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();
    drop(tx);

    assert_eq!(store.read_stream("s1").await.unwrap(), []);
    assert_eq!(store.current_position().await.unwrap(), 0);
}

pub(crate) async fn serialises_two_concurrent_appends_on_one_stream<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let append = |event_id: &'static str| {
        let store = store.clone();
        async move {
            let mut tx = store.begin().await.unwrap();
            tx.lock_stream("s1").await.unwrap();
            let existing = tx.read_stream("s1").await.unwrap();
            let expected = existing.last().map_or(ExpectedVersion::NoStream, |e| {
                ExpectedVersion::Exact(e.stream_version)
            });
            // Yield while holding the stream lock, so the other append queues on it.
            tokio::task::yield_now().await;
            tx.append(widget_created("s1", expected, event_id))
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
    };

    tokio::join!(append("a"), append("b"));

    let events = store.read_stream("s1").await.unwrap();
    let versions: Vec<_> = events.iter().map(|e| e.stream_version).collect();
    assert_eq!(versions, [1, 2]);
    assert_eq!(store.current_position().await.unwrap(), 2);
}

pub(crate) async fn read_global_filters_by_aggregate_type_and_respects_from_position_and_limit<
    H: Harness,
>() {
    let (store, _guard) = open::<H>().await;
    let mut tx = store.begin().await.unwrap();
    tx.append(request(
        "s1",
        "widget",
        ExpectedVersion::NoStream,
        vec![event("e1", "widget.created"), event("e2", "widget.created")],
    ))
    .await
    .unwrap();
    tx.append(request(
        "s2",
        "gadget",
        ExpectedVersion::NoStream,
        vec![event("e3", "gadget.created")],
    ))
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let widgets = store.read_global(&all(0, Some("widget"))).await.unwrap();
    assert_eq!(ids(&widgets), ["e1", "e2"]);
    let after_one = store.read_global(&all(1, None)).await.unwrap();
    assert_eq!(ids(&after_one), ["e2", "e3"]);
    let limited = store
        .read_global(&GlobalReadOptions {
            from_position: 0,
            limit: 1,
            aggregate_type: None,
        })
        .await
        .unwrap();
    assert_eq!(ids(&limited), ["e1"]);
}

pub(crate) async fn read_global_with_no_filter_returns_every_aggregate_type<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let mut tx = store.begin().await.unwrap();
    tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();
    tx.append(request(
        "s2",
        "gadget",
        ExpectedVersion::NoStream,
        vec![event("e2", "gadget.created")],
    ))
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let events = store.read_global(&all(0, None)).await.unwrap();
    assert_eq!(ids(&events), ["e1", "e2"]);
}

pub(crate) async fn read_global_in_a_transaction_sees_committed_and_pending_events<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    store
        .append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();

    let mut tx = store.begin().await.unwrap();
    tx.append(widget_created("s2", ExpectedVersion::NoStream, "e2"))
        .await
        .unwrap();
    let seen = tx.read_global(&all(0, None)).await.unwrap();
    assert_eq!(ids(&seen), ["e1", "e2"]);
}

pub(crate) async fn read_stream_in_a_transaction_sees_pending_events<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let mut tx = store.begin().await.unwrap();
    tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();
    let seen = tx.read_stream("s1").await.unwrap();
    assert_eq!(ids(&seen), ["e1"]);
}

pub(crate) async fn read_stream_ids_lists_each_stream_of_a_type_once<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let mut tx = store.begin().await.unwrap();
    tx.append(widget_created("s2", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();
    tx.append(widget_created("s1", ExpectedVersion::NoStream, "e2"))
        .await
        .unwrap();
    tx.append(widget_created("s2", ExpectedVersion::Exact(1), "e3"))
        .await
        .unwrap();
    tx.append(request(
        "g1",
        "gadget",
        ExpectedVersion::NoStream,
        vec![event("e4", "gadget.created")],
    ))
    .await
    .unwrap();
    tx.commit().await.unwrap();

    assert_eq!(store.read_stream_ids("widget").await.unwrap(), ["s2", "s1"]);
}

pub(crate) async fn checkpoints_default_to_0_and_persist<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    assert_eq!(store.read_checkpoint("proj").await.unwrap(), 0);

    let mut tx = store.begin().await.unwrap();
    tx.write_checkpoint("proj", 5).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(store.read_checkpoint("proj").await.unwrap(), 5);
}

pub(crate) async fn store_write_checkpoint_runs_in_its_own_transaction<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    store.write_checkpoint("proj", 7).await.unwrap();
    assert_eq!(store.read_checkpoint("proj").await.unwrap(), 7);
}

pub(crate) async fn store_append_runs_in_its_own_transaction<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let result = store
        .append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();
    assert_eq!(result.new_version, 1);
    assert_eq!(store.read_stream("s1").await.unwrap().len(), 1);
}

pub(crate) async fn savepoint_rollback_drops_its_writes_only<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let mut tx = store.begin().await.unwrap();
    H::put(tx.writer(), "t", "a", "1");
    let savepoint = tx.savepoint().await.unwrap();
    H::put(tx.writer(), "t", "b", "2");
    tx.append(widget_created("s0", ExpectedVersion::NoStream, "e0"))
        .await
        .unwrap();
    tx.rollback_to_savepoint(savepoint).await.unwrap();
    tx.append(widget_created("s1", ExpectedVersion::NoStream, "e1"))
        .await
        .unwrap();
    tx.commit().await.unwrap();

    assert_eq!(rows(&store, "t").await, [("a".into(), "1".into())]);
    assert_eq!(store.read_stream("s0").await.unwrap(), []);
    let s1 = store.read_stream("s1").await.unwrap();
    assert_eq!(s1.len(), 1);
    assert_eq!(s1[0].global_position, 1);
}

pub(crate) async fn an_upgraded_projection_lock_blocks_another_shared_lock_until_commit<
    H: Harness,
>() {
    let (store, _guard) = open::<H>().await;
    let order = Mutex::new(Vec::new());
    let mut holder = store.begin().await.unwrap();
    holder.lock_projection_shared("p").await.unwrap();
    holder.lock_projection_exclusive("p").await.unwrap();

    tokio::join!(
        async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            order.lock().unwrap().push("holder-commits");
            holder.commit().await.unwrap();
        },
        async {
            let mut reader = store.begin().await.unwrap();
            reader.lock_projection_shared("p").await.unwrap();
            order.lock().unwrap().push("reader-locked");
        },
    );
    assert_eq!(*order.lock().unwrap(), ["holder-commits", "reader-locked"]);
}
