//! Store conformance suite: every test here is generic over [`Harness`] and runs once per store,
//! so the stores cannot drift apart. A test only one store can pass stays in that store's module.

mod decide;
mod projection;
mod projector;
mod store;

use std::any::Any;
use std::sync::Arc;

use crate::store::{
    EventStore, EventStoreTransaction, Projection, ProjectionErrorContext, ProjectionErrorHandler,
};

pub(crate) struct Setup<W> {
    pub projections: Vec<Arc<dyn Projection<W>>>,
    pub on_projection_error: Option<ProjectionErrorHandler>,
}

impl<W> Default for Setup<W> {
    fn default() -> Self {
        Self {
            projections: Vec::new(),
            on_projection_error: None,
        }
    }
}

impl<W> Setup<W> {
    pub fn projection(mut self, projection: impl Projection<W> + 'static) -> Self {
        self.projections.push(Arc::new(projection));
        self
    }

    pub fn on_projection_error(
        mut self,
        handler: impl Fn(&(dyn std::error::Error + Send + Sync + 'static), ProjectionErrorContext<'_>)
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.on_projection_error = Some(Arc::new(handler));
        self
    }
}

/// A store under test, plus a string key-value read model its writer can hold.
pub(crate) trait Harness: EventStore<Writer: 'static> + Clone + 'static {
    /// The guard keeps whatever backs the store (a temporary directory) alive.
    fn open(setup: Setup<Self::Writer>) -> impl Future<Output = (Self, Box<dyn Any>)>;
    fn put(writer: &mut Self::Writer, table: &str, key: &str, value: &str);
    fn clear(writer: &mut Self::Writer, table: &str);
    /// Sorted by key.
    fn rows(writer: &mut Self::Writer, table: &str) -> Vec<(String, String)>;
}

pub(crate) async fn open<H: Harness>() -> (H, Box<dyn Any>) {
    H::open(Setup::default()).await
}

/// The committed rows of `table`.
pub(crate) async fn rows<H: Harness>(store: &H, table: &str) -> Vec<(String, String)> {
    let mut tx = store.begin().await.unwrap();
    H::rows(tx.writer(), table)
}

pub(crate) async fn row<H: Harness>(store: &H, table: &str, key: &str) -> Option<String> {
    rows(store, table)
        .await
        .into_iter()
        .find_map(|(k, v)| (k == key).then_some(v))
}

/// Writes the read model directly, outside any projection.
pub(crate) async fn write<H: Harness>(store: &H, f: impl FnOnce(&mut H::Writer)) {
    let mut tx = store.begin().await.unwrap();
    f(tx.writer());
    tx.commit().await.unwrap();
}

mod memory_harness {
    use super::{Any, Harness, Setup};
    use crate::memory::InMemoryStore;
    use crate::memory_tables::{Table, Tables};

    struct Kv;
    impl Table for Kv {
        type Row = String;
    }

    fn key(table: &str, key: &str) -> String {
        format!("{table}\0{key}")
    }

    impl Harness for InMemoryStore {
        fn open(setup: Setup<Tables>) -> impl Future<Output = (Self, Box<dyn Any>)> {
            let mut builder = InMemoryStore::builder();
            builder.projections.extend(setup.projections);
            if let Some(handler) = setup.on_projection_error {
                builder =
                    builder.on_projection_error(move |error, context| handler(error, context));
            }
            let guard: Box<dyn Any> = Box::new(());
            std::future::ready((builder.build(), guard))
        }

        fn put(writer: &mut Tables, table: &str, k: &str, value: &str) {
            writer.table::<Kv>().insert(key(table, k), value.to_owned());
        }

        fn clear(writer: &mut Tables, table: &str) {
            let prefix = key(table, "");
            writer.table::<Kv>().retain(|k, _| !k.starts_with(&prefix));
        }

        fn rows(writer: &mut Tables, table: &str) -> Vec<(String, String)> {
            let prefix = key(table, "");
            let mut rows: Vec<_> = writer
                .table::<Kv>()
                .iter()
                .filter_map(|(k, v)| Some((k.strip_prefix(&prefix)?.to_owned(), v.clone())))
                .collect();
            rows.sort();
            rows
        }
    }
}

#[cfg(feature = "sqlite")]
mod sqlite_harness {
    use rusqlite::params;

    use super::{Any, Harness, Setup};
    use crate::sqlite::{SqliteStore, SqliteWriter};

    impl Harness for SqliteStore {
        async fn open(setup: Setup<SqliteWriter>) -> (Self, Box<dyn Any>) {
            let dir = tempfile::tempdir().unwrap();
            let mut builder = SqliteStore::builder(dir.path().join("graven.sqlite"));
            builder.projections.extend(setup.projections);
            if let Some(handler) = setup.on_projection_error {
                builder =
                    builder.on_projection_error(move |error, context| handler(error, context));
            }
            let store = builder.open().unwrap();
            store.migrate().await.unwrap();
            super::write(&store, |writer| {
                writer
                    .connection()
                    .execute_batch(
                        "CREATE TABLE kv (tbl TEXT, key TEXT, value TEXT, PRIMARY KEY (tbl, key))",
                    )
                    .unwrap();
            })
            .await;
            (store, Box::new(dir))
        }

        fn put(writer: &mut SqliteWriter, table: &str, key: &str, value: &str) {
            writer
                .connection()
                .execute(
                    "INSERT OR REPLACE INTO kv (tbl, key, value) VALUES (?1, ?2, ?3)",
                    params![table, key, value],
                )
                .unwrap();
        }

        fn clear(writer: &mut SqliteWriter, table: &str) {
            writer
                .connection()
                .execute("DELETE FROM kv WHERE tbl = ?1", [table])
                .unwrap();
        }

        fn rows(writer: &mut SqliteWriter, table: &str) -> Vec<(String, String)> {
            let connection = writer.connection();
            let mut statement = connection
                .prepare("SELECT key, value FROM kv WHERE tbl = ?1 ORDER BY key")
                .unwrap();
            statement
                .query_map([table], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        }
    }
}

/// One `#[tokio::test]` per entry, calling `$module::$name::<$store>()`.
macro_rules! suite {
    ($store:ty; $($module:ident :: $name:ident $(($($args:tt)*))?),* $(,)?) => {
        $(
            #[tokio::test $(($($args)*))?]
            async fn $name() {
                crate::conformance::$module::$name::<$store>().await;
            }
        )*
    };
}

/// Every conformance test, once. A generic test missing here is dead code, which the lint fails.
macro_rules! all_tests {
    ($store:ty) => {
        suite!($store;
            store::appends_and_reads_a_stream_in_version_order,
            store::stale_version_is_rejected,
            store::no_stream_against_an_existing_stream_is_stale_with_expected_0,
            store::repeated_event_id_across_streams_is_rejected,
            store::a_rejected_append_leaves_its_transaction_usable,
            store::dropping_a_transaction_rolls_back_its_append,
            store::serialises_two_concurrent_appends_on_one_stream,
            store::read_global_filters_by_aggregate_type_and_respects_from_position_and_limit,
            store::read_global_with_no_filter_returns_every_aggregate_type,
            store::read_global_in_a_transaction_sees_committed_and_pending_events,
            store::read_stream_in_a_transaction_sees_pending_events,
            store::read_stream_ids_lists_each_stream_of_a_type_once,
            store::checkpoints_default_to_0_and_persist,
            store::store_write_checkpoint_runs_in_its_own_transaction,
            store::store_append_runs_in_its_own_transaction,
            store::savepoint_rollback_drops_its_writes_only,
            store::an_upgraded_projection_lock_blocks_another_shared_lock_until_commit,
            decide::appends_and_increments_the_version_across_two_calls,
            decide::a_none_decision_is_refused_and_appends_nothing,
            decide::an_elided_no_op_returns_no_op_and_leaves_the_position,
            decide::two_concurrent_decides_on_one_stream_both_append,
            decide::a_direct_append_against_a_stale_version_is_rejected,
            decide::the_clock_option_stamps_occurred_at,
            decide::retries_a_stale_version_and_succeeds,
            decide::persistent_stale_versions_end_in_concurrent_modification,
            decide::a_non_retryable_error_propagates_without_retrying,
            decide::disabled_inline_projections_skip_even_a_mismatched_projection,
            decide::a_throwing_projection_with_the_default_handler_does_not_fail_decide,
            projection::apply_writes_the_state_folded_after_the_append,
            projection::a_projection_bound_to_a_twin_aggregate_rejects_decide,
            projection::a_failing_projection_rolls_back_its_writes_and_reports_without_blocking_the_append,
            projection::a_second_projection_runs_when_the_first_fails,
            projection::rebuild_restores_every_row_and_is_idempotent,
            projection::rebuild_rejects_a_wipe_less_projection,
            projection::rebuild_of_a_named_projection_rebuilds_only_that_one,
            projection::a_rebuild_waits_for_a_decide_holding_the_shared_lock,
            projector::consumes_every_appended_event_and_advances_the_checkpoint,
            projector::batches_smaller_than_the_log_still_reach_its_end,
            projector::two_concurrent_runners_of_one_projector_apply_each_event_exactly_once,
            projector::leaves_the_checkpoint_at_the_last_successful_event_when_apply_fails,
            projector::a_projector_bound_to_an_aggregate_receives_the_upcast_payload_of_its_type_only,
            projector::rebuild_wipes_and_replays_from_position_zero,
            projector::rebuild_rejects_a_wipe_less_projector,
            projector::a_failing_rebuild_leaves_the_read_model_and_checkpoint_as_they_were,
            projector::a_runner_holding_a_batch_read_before_a_rebuild_drops_it,
            projector::start_rejects_two_projectors_sharing_a_name,
            projector::wake_runs_a_pass_and_status_reports_lag,
            projector::an_interval_tick_runs_a_pass_and_reports_a_failing_projector_to_on_error(start_paused = true),
            projector::wake_during_a_pass_runs_one_more_pass_after_it_never_alongside,
        );
    };
}

mod in_memory {
    all_tests!(crate::memory::InMemoryStore);
}

#[cfg(feature = "sqlite")]
mod sqlite {
    all_tests!(crate::sqlite::SqliteStore);
}
