use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::Notify;

use super::{Harness, open, rows, write};
use crate::aggregate::Aggregate;
use crate::errors::Error;
use crate::events::{Event, EventFamily, EventRegistry};
use crate::projector::{
    CatchUpProjector, DEFAULT_BATCH_SIZE, Projector, ProjectorContext, ProjectorOptions,
    ProjectorStatus, rebuild_projector, run_projector, start_projectors,
};
use crate::types::{AppendRequest, BaseEvent, EventMetadata, EventToAppend, ExpectedVersion};

type Ctx<'a, W> = ProjectorContext<'a, BaseEvent, W>;
type Log = Arc<Mutex<Vec<String>>>;

fn event(event_id: &str) -> EventToAppend {
    EventToAppend {
        event_id: event_id.into(),
        event_type: "widget.created".into(),
        event_revision: 1,
        payload: json!({}),
        occurred_at: jiff::Timestamp::now(),
    }
}

fn request(stream_id: &str, aggregate_type: &str, events: Vec<EventToAppend>) -> AppendRequest {
    AppendRequest {
        stream_id: stream_id.into(),
        aggregate_type: aggregate_type.into(),
        expected: ExpectedVersion::NoStream,
        events,
        metadata: EventMetadata {
            correlation_id: "c1".into(),
            causation_id: None,
            actor: None,
        },
    }
}

async fn store_with<H: Harness>(event_ids: &[&str]) -> (H, Box<dyn std::any::Any>) {
    let (store, guard) = open::<H>().await;
    store
        .append(request(
            "s1",
            "widget",
            event_ids.iter().map(|id| event(id)).collect(),
        ))
        .await
        .unwrap();
    (store, guard)
}

async fn append_one<H: Harness>(store: &H, event_id: &str) {
    store
        .append(request(event_id, "widget", vec![event(event_id)]))
        .await
        .unwrap();
}

fn logged(log: &Log) -> Vec<String> {
    log.lock().unwrap().clone()
}

/// Records each event id in `log`.
fn collector<W: Send + Sync + 'static>(name: &str, log: &Log) -> CatchUpProjector<BaseEvent, W> {
    let log = Arc::clone(log);
    CatchUpProjector::new(name, move |ctx: Ctx<'_, W>| {
        log.lock().unwrap().push(ctx.stored.event_id.clone());
        Box::pin(async { Ok(()) })
    })
}

fn noop<W: Send + Sync + 'static>(name: &str) -> Arc<dyn Projector<W>> {
    Arc::new(CatchUpProjector::new(name, |_: Ctx<'_, W>| {
        Box::pin(async { Ok(()) })
    }))
}

pub(crate) async fn consumes_every_appended_event_and_advances_the_checkpoint<H: Harness>() {
    let (store, _guard) = store_with::<H>(&["e1", "e2", "e3"]).await;
    let log = Log::default();
    let projector = collector("collector", &log);

    let consumed = run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
        .await
        .unwrap();
    assert_eq!(consumed, 3);
    assert_eq!(logged(&log), ["e1", "e2", "e3"]);
    assert_eq!(store.read_checkpoint("collector").await.unwrap(), 3);

    let second = run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
        .await
        .unwrap();
    assert_eq!(second, 0);
}

pub(crate) async fn batches_smaller_than_the_log_still_reach_its_end<H: Harness>() {
    let (store, _guard) = store_with::<H>(&["e1", "e2", "e3"]).await;
    let log = Log::default();
    let projector = collector("collector", &log);

    let batch = NonZeroUsize::new(2).unwrap();
    assert_eq!(run_projector(&store, &projector, batch).await.unwrap(), 3);
    assert_eq!(logged(&log), ["e1", "e2", "e3"]);
}

pub(crate) async fn two_concurrent_runners_of_one_projector_apply_each_event_exactly_once<
    H: Harness,
>() {
    let (store, _guard) = store_with::<H>(&["e1", "e2", "e3"]).await;
    let log = Log::default();
    let projector = {
        let log = Arc::clone(&log);
        CatchUpProjector::new("collector", move |ctx: Ctx<'_, H::Writer>| {
            log.lock().unwrap().push(ctx.stored.event_id.clone());
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(1)).await;
                Ok(())
            })
        })
    };

    let (a, b) = tokio::join!(
        run_projector(&store, &projector, DEFAULT_BATCH_SIZE),
        run_projector(&store, &projector, DEFAULT_BATCH_SIZE),
    );
    assert_eq!(logged(&log), ["e1", "e2", "e3"]);
    assert_eq!(a.unwrap() + b.unwrap(), 3);
    assert_eq!(store.read_checkpoint("collector").await.unwrap(), 3);
}

pub(crate) async fn leaves_the_checkpoint_at_the_last_successful_event_when_apply_fails<
    H: Harness,
>() {
    let (store, _guard) = store_with::<H>(&["e1", "e2", "e3"]).await;
    let log = Log::default();
    let projector = {
        let log = Arc::clone(&log);
        CatchUpProjector::new("collector", move |ctx: Ctx<'_, H::Writer>| {
            let failed = ctx.stored.event_id == "e2";
            if !failed {
                log.lock().unwrap().push(ctx.stored.event_id.clone());
            }
            Box::pin(async move { if failed { Err("boom".into()) } else { Ok(()) } })
        })
    };

    let error = run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
        .await
        .unwrap_err();
    assert!(matches!(
        &error,
        Error::ProjectionFailed { projection, source }
            if projection == "collector" && source.to_string() == "boom"
    ));
    assert_eq!(logged(&log), ["e1"]);
    assert_eq!(store.read_checkpoint("collector").await.unwrap(), 1);
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
struct Provisioned {
    minutes: u64,
    source: String,
}

#[derive(Deserialize)]
struct ProvisionedV1 {
    minutes: u64,
}

#[derive(Serialize, Debug, PartialEq)]
#[serde(untagged)]
enum WalletEvent {
    Provisioned(Provisioned),
}

impl Event for WalletEvent {
    fn event_type(&self) -> &'static str {
        "wallet.provisioned"
    }
}

pub(crate) async fn a_projector_bound_to_an_aggregate_receives_the_upcast_payload_of_its_type_only<
    H: Harness,
>() {
    let events = EventRegistry::builder()
        .family(
            EventFamily::new("wallet.provisioned", 2, WalletEvent::Provisioned).upcaster(
                1,
                |v1: ProvisionedV1| Provisioned {
                    minutes: v1.minutes,
                    source: "legacy".into(),
                },
            ),
        )
        .build()
        .unwrap();
    let wallet = Arc::new(Aggregate::new("wallet", events, (), |(), _| ()));
    let (store, _guard) = store_with::<H>(&["widget-1"]).await;
    store
        .append(request(
            "wallet-legacy",
            "wallet",
            vec![EventToAppend {
                event_id: "evt-1".into(),
                event_type: "wallet.provisioned".into(),
                event_revision: 1,
                payload: json!({ "minutes": 50 }),
                occurred_at: "2025-01-01T00:00:00Z".parse().unwrap(),
            }],
        ))
        .await
        .unwrap();

    let payloads = Arc::new(Mutex::new(Vec::new()));
    let projector = {
        let payloads = Arc::clone(&payloads);
        CatchUpProjector::for_aggregate(
            "wallet-provisioned",
            wallet,
            move |ctx: ProjectorContext<'_, WalletEvent, H::Writer>| {
                let WalletEvent::Provisioned(p) = ctx.event;
                payloads.lock().unwrap().push(p.clone());
                Box::pin(async { Ok(()) })
            },
        )
    };

    assert_eq!(
        run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        *payloads.lock().unwrap(),
        [Provisioned {
            minutes: 50,
            source: "legacy".into()
        }]
    );
}

const SEEN: &str = "seen";

fn put_seen<H: Harness>(Ctx { stored, writer, .. }: Ctx<'_, H::Writer>) {
    H::put(
        writer,
        SEEN,
        &stored.event_id,
        &stored.global_position.to_string(),
    );
}

fn wipe_seen<H: Harness>(
    writer: &mut H::Writer,
) -> crate::store::BoxFuture<'_, Result<(), crate::errors::BoxError>> {
    H::clear(writer, SEEN);
    Box::pin(async { Ok(()) })
}

/// Writes each event's position into the `seen` table, keyed by event id; rebuildable.
fn into_seen<H: Harness>(name: &str) -> CatchUpProjector<BaseEvent, H::Writer> {
    CatchUpProjector::new(name, |ctx: Ctx<'_, H::Writer>| {
        put_seen::<H>(ctx);
        Box::pin(async { Ok(()) })
    })
    .with_wipe(wipe_seen::<H>)
}

fn seen_rows(pairs: &[(&str, u64)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(id, position)| ((*id).to_owned(), position.to_string()))
        .collect()
}

pub(crate) async fn rebuild_wipes_and_replays_from_position_zero<H: Harness>() {
    let (store, _guard) = store_with::<H>(&["e1", "e2"]).await;
    let projector = into_seen::<H>("seen");
    run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
        .await
        .unwrap();
    write(&store, |writer| {
        H::clear(writer, SEEN);
        H::put(writer, SEEN, "e2", "2");
        H::put(writer, SEEN, "stale", "99");
    })
    .await;

    let batch = NonZeroUsize::new(1).unwrap();
    assert_eq!(
        rebuild_projector(&store, &projector, batch).await.unwrap(),
        2
    );
    assert_eq!(rows(&store, SEEN).await, seen_rows(&[("e1", 1), ("e2", 2)]));
    assert_eq!(store.read_checkpoint("seen").await.unwrap(), 2);

    append_one(&store, "e3").await;
    assert_eq!(
        run_projector(&store, &projector, DEFAULT_BATCH_SIZE)
            .await
            .unwrap(),
        1
    );
}

pub(crate) async fn rebuild_rejects_a_wipe_less_projector<H: Harness>() {
    let (store, _guard) = store_with::<H>(&["e1"]).await;
    let projector = collector("collector", &Log::default());

    let error = rebuild_projector(&store, &projector, DEFAULT_BATCH_SIZE)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::ProjectionNotRebuildable { projection } if projection == "collector")
    );
}

pub(crate) async fn a_failing_rebuild_leaves_the_read_model_and_checkpoint_as_they_were<
    H: Harness,
>() {
    let (store, _guard) = store_with::<H>(&["e1", "e2"]).await;
    run_projector(&store, &into_seen::<H>("seen"), DEFAULT_BATCH_SIZE)
        .await
        .unwrap();
    let failing = CatchUpProjector::new("seen", |ctx: Ctx<'_, H::Writer>| {
        let fail = ctx.stored.event_id == "e2";
        Box::pin(async move { if fail { Err("boom".into()) } else { Ok(()) } })
    })
    .with_wipe(wipe_seen::<H>);

    let error = rebuild_projector(&store, &failing, DEFAULT_BATCH_SIZE)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::ProjectionFailed { .. }));
    assert_eq!(rows(&store, SEEN).await, seen_rows(&[("e1", 1), ("e2", 2)]));
    assert_eq!(store.read_checkpoint("seen").await.unwrap(), 2);
}

pub(crate) async fn a_runner_holding_a_batch_read_before_a_rebuild_drops_it<H: Harness>() {
    let (store, _guard) = store_with::<H>(&["e1", "e2"]).await;
    let in_apply = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let applied = Arc::new(AtomicUsize::new(0));
    let projector = {
        let (in_apply, release, applied) = (
            Arc::clone(&in_apply),
            Arc::clone(&release),
            Arc::clone(&applied),
        );
        CatchUpProjector::new("seen", move |ctx: Ctx<'_, H::Writer>| {
            let first = applied.fetch_add(1, Ordering::SeqCst) == 0;
            let (in_apply, release) = (Arc::clone(&in_apply), Arc::clone(&release));
            Box::pin(async move {
                if first {
                    in_apply.notify_one();
                    release.notified().await;
                }
                put_seen::<H>(ctx);
                Ok(())
            })
        })
        .with_wipe(wipe_seen::<H>)
    };

    let (ran, rebuilt) = tokio::join!(
        run_projector(&store, &projector, DEFAULT_BATCH_SIZE),
        async {
            in_apply.notified().await;
            let (rebuilt, ()) = tokio::join!(
                rebuild_projector(&store, &projector, DEFAULT_BATCH_SIZE),
                async {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    release.notify_one();
                }
            );
            rebuilt
        }
    );
    // The runner applied e1, then found the checkpoint moved by the rebuild and stopped.
    assert_eq!(ran.unwrap(), 1);
    assert_eq!(rebuilt.unwrap(), 2);
    assert_eq!(applied.load(Ordering::SeqCst), 3);
    assert_eq!(rows(&store, SEEN).await, seen_rows(&[("e1", 1), ("e2", 2)]));
    assert_eq!(store.read_checkpoint("seen").await.unwrap(), 2);
}

pub(crate) async fn start_rejects_two_projectors_sharing_a_name<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let result = start_projectors(
        store,
        vec![noop("dup"), noop("dup")],
        ProjectorOptions::default(),
    );
    assert!(matches!(result, Err(Error::DuplicateProjector { name }) if name == "dup"));
}

pub(crate) async fn wake_runs_a_pass_and_status_reports_lag<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let log = Log::default();
    // An interval far beyond the test: only the initial pass and wake() run a pass.
    let options = ProjectorOptions {
        interval: Duration::from_secs(1_000_000),
        ..ProjectorOptions::default()
    };
    let mut handle = start_projectors(
        store.clone(),
        vec![Arc::new(collector("collector", &log))],
        options,
    )
    .unwrap();
    tokio::task::yield_now().await;

    append_one(&store, "e1").await;
    assert_eq!(
        handle.status().await.unwrap(),
        [ProjectorStatus {
            name: "collector".into(),
            position: 0,
            lag: 1
        }]
    );
    handle.wake();
    while logged(&log).is_empty() {
        tokio::task::yield_now().await;
    }
    // stop() awaits the pass in progress, so its checkpoint write has committed.
    handle.stop().await;

    assert_eq!(logged(&log), ["e1"]);
    assert_eq!(
        handle.status().await.unwrap(),
        [ProjectorStatus {
            name: "collector".into(),
            position: 1,
            lag: 0
        }]
    );
}

pub(crate) async fn an_interval_tick_runs_a_pass_and_reports_a_failing_projector_to_on_error<
    H: Harness,
>() {
    let (store, _guard) = store_with::<H>(&["e1"]).await;
    let failing: Arc<dyn Projector<H::Writer>> =
        Arc::new(CatchUpProjector::new("failing", |_: Ctx<'_, H::Writer>| {
            Box::pin(async { Err("boom".into()) })
        }));
    let (sender, mut errors) = tokio::sync::mpsc::unbounded_channel();
    let options = ProjectorOptions {
        interval: Duration::from_millis(100),
        batch_size: DEFAULT_BATCH_SIZE,
        on_error: Arc::new(move |error, name| {
            let failed = matches!(error, Error::ProjectionFailed { .. });
            sender
                .send((tokio::time::Instant::now(), failed, name.to_owned()))
                .unwrap();
        }),
    };
    let mut handle = start_projectors(store, vec![failing], options).unwrap();

    let (first, failed, name) = errors.recv().await.unwrap();
    assert!(failed);
    assert_eq!(name, "failing");
    let (second, failed, name) = errors.recv().await.unwrap();
    assert!(failed);
    assert_eq!(name, "failing");
    assert_eq!(second - first, Duration::from_millis(100));

    handle.stop().await;
}

pub(crate) async fn wake_during_a_pass_runs_one_more_pass_after_it_never_alongside<H: Harness>() {
    let (store, _guard) = open::<H>().await;
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let log = Log::default();
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let slow = {
        let (started, release, log, in_flight, max_in_flight) = (
            Arc::clone(&started),
            Arc::clone(&release),
            Arc::clone(&log),
            Arc::clone(&in_flight),
            Arc::clone(&max_in_flight),
        );
        CatchUpProjector::new("slow", move |ctx: Ctx<'_, H::Writer>| {
            let (started, release, log, in_flight, max_in_flight) = (
                Arc::clone(&started),
                Arc::clone(&release),
                Arc::clone(&log),
                Arc::clone(&in_flight),
                Arc::clone(&max_in_flight),
            );
            Box::pin(async move {
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                max_in_flight.fetch_max(now, Ordering::SeqCst);
                if ctx.stored.event_id == "e1" {
                    started.notify_one();
                    release.notified().await;
                }
                log.lock().unwrap().push(ctx.stored.event_id.clone());
                in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            })
        })
    };

    append_one(&store, "e1").await;
    let options = ProjectorOptions {
        interval: Duration::from_secs(1_000_000),
        ..ProjectorOptions::default()
    };
    let mut handle = start_projectors(store.clone(), vec![Arc::new(slow)], options).unwrap();
    started.notified().await;

    // e2 lands after the first pass read its batch, so only a woken pass can apply it. The pass
    // holds a transaction while applying e1, so this append runs on a task of its own and lands
    // once that transaction ends: on the SQLite store it waits for the write lock.
    let appended = tokio::spawn({
        let store = store.clone();
        async move { append_one(&store, "e2").await }
    });
    tokio::task::yield_now().await;
    handle.wake();
    handle.wake();
    release.notify_one();
    appended.await.unwrap();
    handle.wake();

    tokio::time::timeout(Duration::from_secs(5), async {
        while logged(&log).len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    handle.stop().await;
    assert_eq!(logged(&log), ["e1", "e2"]);
    assert_eq!(max_in_flight.load(Ordering::SeqCst), 1);
}
