use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use super::{Harness, Setup, row, rows, write};
use crate::aggregate::Aggregate;
use crate::decide::{DecideOptions, DecideOutcome, Proposal, decide};
use crate::errors::Error;
use crate::events::{Event, EventFamily, EventRegistry};
use crate::projection::{AggregateProjection, ProjectionContext, RebuildResult, rebuild};

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
struct Widget {
    name: String,
}

#[derive(Serialize, Debug, PartialEq)]
#[serde(untagged)]
enum WidgetEvent {
    Created(Widget),
}

impl Event for WidgetEvent {
    fn event_type(&self) -> &'static str {
        "widget.created"
    }
}

type State = Option<Widget>;
type Ctx<'a, W> = ProjectionContext<'a, State, WidgetEvent, W>;
type WidgetAggregate = Arc<Aggregate<State, WidgetEvent>>;

fn make_widget() -> WidgetAggregate {
    let events = EventRegistry::builder()
        .family(EventFamily::new("widget.created", 1, WidgetEvent::Created))
        .build()
        .unwrap();
    Arc::new(Aggregate::new("widget", events, None, |_, event| {
        let WidgetEvent::Created(w) = &event.event;
        Some(w.clone())
    }))
}

fn put_state<H: Harness>(
    Ctx {
        stream_id,
        state,
        writer,
        ..
    }: Ctx<'_, H::Writer>,
    table: &str,
) {
    if let Some(widget) = state {
        H::put(writer, table, stream_id, &widget.name);
    }
}

/// Projects each stream's widget name into `table`, rebuildable.
fn into_table<H: Harness>(
    table: &'static str,
    widget: &WidgetAggregate,
) -> AggregateProjection<State, WidgetEvent, H::Writer> {
    AggregateProjection::new(table, Arc::clone(widget), move |ctx: Ctx<'_, H::Writer>| {
        put_state::<H>(ctx, table);
        Box::pin(async { Ok(()) })
    })
    .with_wipe(move |writer: &mut H::Writer| {
        H::clear(writer, table);
        Box::pin(async { Ok(()) })
    })
}

async fn create<H: Harness>(
    store: &H,
    widget: &Aggregate<State, WidgetEvent>,
    stream_id: &str,
    name: &str,
) -> Result<DecideOutcome<()>, Error> {
    let name = name.to_owned();
    decide(
        store,
        widget,
        stream_id,
        move |_, _| {
            Some(Proposal {
                emit: vec![WidgetEvent::Created(Widget { name: name.clone() })],
                result: (),
            })
        },
        &DecideOptions::default(),
    )
    .await
}

async fn corrupt<H: Harness>(store: &H, table: &str) {
    write(store, |writer| {
        H::clear(writer, table);
        H::put(writer, table, "stale", "garbage");
    })
    .await;
}

#[expect(clippy::unnecessary_wraps, reason = "compared against `row`'s Option")]
fn named(name: &str) -> Option<String> {
    Some(name.to_owned())
}

pub(crate) async fn apply_writes_the_state_folded_after_the_append<H: Harness>() {
    let widget = make_widget();
    let (store, _guard) =
        H::open(Setup::default().projection(into_table::<H>("widgets", &widget))).await;
    create(&store, &widget, "w1", "a").await.unwrap();

    assert_eq!(row(&store, "widgets", "w1").await, named("a"));
}

pub(crate) async fn a_projection_bound_to_a_twin_aggregate_rejects_decide<H: Harness>() {
    let widget = make_widget();
    let twin = make_widget();
    let (store, _guard) =
        H::open(Setup::default().projection(into_table::<H>("widgets", &twin))).await;

    let error = create(&store, &widget, "w1", "a").await.unwrap_err();
    assert!(matches!(
        &error,
        Error::ProjectionAggregateMismatch { projection, aggregate_type }
            if projection == "widgets" && aggregate_type == "widget"
    ));
    assert_eq!(store.read_stream("w1").await.unwrap(), []);
}

pub(crate) async fn a_failing_projection_rolls_back_its_writes_and_reports_without_blocking_the_append<
    H: Harness,
>() {
    let widget = make_widget();
    let errors = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&errors);
    let projection =
        AggregateProjection::new("widgets", Arc::clone(&widget), |ctx: Ctx<'_, H::Writer>| {
            H::put(ctx.writer, "widgets", "partial", "x");
            Box::pin(async { Err("boom".into()) })
        });
    let (store, _guard) = H::open(Setup::default().projection(projection).on_projection_error(
        move |_, _| {
            seen.fetch_add(1, Ordering::SeqCst);
        },
    ))
    .await;

    let outcome = create(&store, &widget, "w1", "a").await.unwrap();
    assert!(matches!(outcome, DecideOutcome::Appended { .. }));
    assert_eq!(errors.load(Ordering::SeqCst), 1);
    assert_eq!(row(&store, "widgets", "partial").await, None);
    assert_eq!(store.read_stream("w1").await.unwrap().len(), 1);
}

pub(crate) async fn a_second_projection_runs_when_the_first_fails<H: Harness>() {
    let widget = make_widget();
    let first = AggregateProjection::new("first", Arc::clone(&widget), |_: Ctx<'_, H::Writer>| {
        Box::pin(async { Err("boom".into()) })
    });
    let (store, _guard) = H::open(
        Setup::default()
            .projection(first)
            .projection(into_table::<H>("second", &widget))
            .on_projection_error(|_, _| {}),
    )
    .await;
    create(&store, &widget, "w1", "a").await.unwrap();

    assert_eq!(row(&store, "second", "w1").await, named("a"));
}

pub(crate) async fn rebuild_restores_every_row_and_is_idempotent<H: Harness>() {
    let widget = make_widget();
    let (store, _guard) =
        H::open(Setup::default().projection(into_table::<H>("widgets", &widget))).await;
    create(&store, &widget, "w1", "a").await.unwrap();
    create(&store, &widget, "w2", "b").await.unwrap();
    corrupt(&store, "widgets").await;

    let result = rebuild(&store, None).await.unwrap();
    assert_eq!(
        result,
        RebuildResult {
            projections: vec!["widgets".into()],
            streams: 2
        }
    );
    let expected = [("w1".into(), "a".into()), ("w2".into(), "b".into())];
    assert_eq!(rows(&store, "widgets").await, expected);

    let again = rebuild(&store, None).await.unwrap();
    assert_eq!(again.streams, 2);
    assert_eq!(rows(&store, "widgets").await, expected);
}

pub(crate) async fn rebuild_rejects_a_wipe_less_projection<H: Harness>() {
    let widget = make_widget();
    let wipeless = AggregateProjection::new("wipeless", widget, |_: Ctx<'_, H::Writer>| {
        Box::pin(async { Ok(()) })
    });
    let (store, _guard) = H::open(Setup::default().projection(wipeless)).await;

    let error = rebuild(&store, None).await.unwrap_err();
    assert!(
        matches!(&error, Error::ProjectionNotRebuildable { projection } if projection == "wipeless")
    );
}

pub(crate) async fn rebuild_of_a_named_projection_rebuilds_only_that_one<H: Harness>() {
    let widget = make_widget();
    let (store, _guard) = H::open(
        Setup::default()
            .projection(into_table::<H>("first", &widget))
            .projection(into_table::<H>("second", &widget)),
    )
    .await;
    create(&store, &widget, "w1", "a").await.unwrap();
    corrupt(&store, "first").await;
    corrupt(&store, "second").await;

    let result = rebuild(&store, Some("first")).await.unwrap();
    assert_eq!(
        result,
        RebuildResult {
            projections: vec!["first".into()],
            streams: 1
        }
    );
    assert_eq!(rows(&store, "first").await, [("w1".into(), "a".into())]);
    assert_eq!(
        rows(&store, "second").await,
        [("stale".into(), "garbage".into())]
    );
}

pub(crate) async fn a_rebuild_waits_for_a_decide_holding_the_shared_lock<H: Harness>() {
    let widget = make_widget();
    let log = Arc::new(Mutex::new(Vec::<&str>::new()));
    let gate = Arc::new(AtomicBool::new(false));
    let in_apply = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    let projection = {
        let (log, gate, in_apply, release) = (
            Arc::clone(&log),
            Arc::clone(&gate),
            Arc::clone(&in_apply),
            Arc::clone(&release),
        );
        let wipe_log = Arc::clone(&log);
        AggregateProjection::new(
            "widgets",
            Arc::clone(&widget),
            move |ctx: Ctx<'_, H::Writer>| {
                let gated = gate.swap(false, Ordering::SeqCst);
                let (log, in_apply, release) = (
                    Arc::clone(&log),
                    Arc::clone(&in_apply),
                    Arc::clone(&release),
                );
                Box::pin(async move {
                    if gated {
                        in_apply.notify_one();
                        release.notified().await;
                        log.lock().unwrap().push("decide-applied");
                    }
                    put_state::<H>(ctx, "widgets");
                    Ok(())
                })
            },
        )
        .with_wipe(move |writer: &mut H::Writer| {
            wipe_log.lock().unwrap().push("rebuild-wiped");
            H::clear(writer, "widgets");
            Box::pin(async { Ok(()) })
        })
    };
    let (store, _guard) = H::open(Setup::default().projection(projection)).await;
    create(&store, &widget, "w1", "a").await.unwrap();

    gate.store(true, Ordering::SeqCst);
    let (decided, rebuilt) = tokio::join!(create(&store, &widget, "w2", "b"), async {
        in_apply.notified().await;
        let (rebuilt, ()) = tokio::join!(rebuild(&store, None), async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(log.lock().unwrap().is_empty());
            release.notify_one();
        });
        rebuilt
    });
    decided.unwrap();
    rebuilt.unwrap();

    assert_eq!(*log.lock().unwrap(), ["decide-applied", "rebuild-wiped"]);
    assert_eq!(
        rows(&store, "widgets").await,
        [("w1".into(), "a".into()), ("w2".into(), "b".into())]
    );
}
