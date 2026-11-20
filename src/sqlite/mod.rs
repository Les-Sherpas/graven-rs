mod schema;

use std::future::ready;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, Params, Row, params};
use tokio::sync::OwnedMutexGuard;

pub use self::schema::TableNames;
use self::schema::{Queries, migration};
use crate::adapter::{
    assert_expected_version, build_stored_events, default_projection_error_handler,
};
use crate::errors::{BoxError, Error};
use crate::store::{
    EventStore, EventStoreTransaction, GlobalReadOptions, Projection, ProjectionErrorContext,
    ProjectionErrorHandler,
};
use crate::types::{
    AppendRequest, AppendResult, BaseEvent, EventMetadata, StoredEvent, TimedEvent,
};

type Clock = Arc<dyn Fn() -> jiff::Timestamp + Send + Sync>;

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store {
            source: Box::new(error),
        }
    }
}

/// What projections write through: the connection running the current transaction.
pub struct SqliteWriter {
    // Only reached through `&mut self` (`get_mut`, no locking); the mutex makes the writer `Sync`.
    connection: Mutex<Connection>,
}

impl SqliteWriter {
    /// Statements run on it join the store's transaction and its savepoints. Never `COMMIT`,
    /// `ROLLBACK` or `BEGIN` on it: the transaction belongs to the store.
    pub fn connection(&mut self) -> &Connection {
        self.connection
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// An event store in one SQLite database file; clones share one store.
///
/// Every transaction runs under `BEGIN IMMEDIATE`, holding the database's write lock from its
/// first statement to its end, so transactions of one store run one at a time. The store's own
/// locks (`lock_stream`, `lock_projection_*`, `lock_checkpoint`) are therefore already held and
/// take nothing more. Reads outside a transaction go through a second connection and see the last
/// commit (WAL), without waiting for the writer.
#[derive(Clone)]
pub struct SqliteStore {
    shared: Arc<Shared>,
}

struct Shared {
    writer: Arc<tokio::sync::Mutex<SqliteWriter>>,
    reader: Mutex<Connection>,
    tables: TableNames,
    queries: Queries,
    clock: Clock,
    projections: Vec<Arc<dyn Projection<SqliteWriter>>>,
    on_projection_error: ProjectionErrorHandler,
}

/// Configures a [`SqliteStore`]; see [`SqliteStore::builder`].
pub struct SqliteStoreBuilder {
    path: PathBuf,
    tables: TableNames,
    busy_timeout: Duration,
    clock: Clock,
    pub(crate) projections: Vec<Arc<dyn Projection<SqliteWriter>>>,
    on_projection_error: ProjectionErrorHandler,
}

impl SqliteStoreBuilder {
    /// Renames graven's tables; default [`TableNames::default`]. Checked by
    /// [`SqliteStoreBuilder::open`].
    #[must_use]
    pub fn tables(mut self, tables: TableNames) -> Self {
        self.tables = tables;
        self
    }

    /// How long a statement waits for another connection's lock before failing. Default 5 s.
    #[must_use]
    pub fn busy_timeout(mut self, timeout: Duration) -> Self {
        self.busy_timeout = timeout;
        self
    }

    /// Registers an inline projection; projections run in registration order.
    #[must_use]
    pub fn projection(mut self, projection: impl Projection<SqliteWriter> + 'static) -> Self {
        self.projections.push(Arc::new(projection));
        self
    }

    /// Replaces the handler called when an inline projection fails; default logs at `error`
    /// level.
    #[must_use]
    pub fn on_projection_error(
        mut self,
        handler: impl Fn(&(dyn std::error::Error + Send + Sync + 'static), ProjectionErrorContext<'_>)
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.on_projection_error = Arc::new(handler);
        self
    }

    /// Replaces the source of `recorded_at` and the `updated_at` columns; default
    /// `jiff::Timestamp::now`.
    #[must_use]
    pub fn clock(mut self, clock: impl Fn() -> jiff::Timestamp + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Opens the database file, creating it if absent, and switches it to WAL. Does not create
    /// the tables: see [`SqliteStore::migrate`].
    ///
    /// # Errors
    ///
    /// [`Error::InvalidTableName`] when a table name is not a plain identifier;
    /// [`Error::Store`] when the file cannot be opened or does not take WAL (`:memory:` does not).
    pub fn open(self) -> Result<SqliteStore, Error> {
        self.tables.validate()?;
        let writer = self.connect()?;
        let mode: String =
            writer.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::Store {
                source: format!("journal_mode is {mode}, not wal").into(),
            });
        }
        let reader = self.connect()?;
        Ok(SqliteStore {
            shared: Arc::new(Shared {
                writer: Arc::new(tokio::sync::Mutex::new(SqliteWriter {
                    connection: Mutex::new(writer),
                })),
                reader: Mutex::new(reader),
                queries: Queries::new(&self.tables),
                tables: self.tables,
                clock: self.clock,
                projections: self.projections,
                on_projection_error: self.on_projection_error,
            }),
        })
    }

    fn connect(&self) -> Result<Connection, Error> {
        let connection = Connection::open(&self.path)?;
        connection.busy_timeout(self.busy_timeout)?;
        Ok(connection)
    }
}

impl SqliteStore {
    /// Starts a builder for the database file at `path`; nothing is opened until
    /// [`SqliteStoreBuilder::open`].
    #[must_use]
    pub fn builder(path: impl Into<PathBuf>) -> SqliteStoreBuilder {
        SqliteStoreBuilder {
            path: path.into(),
            tables: TableNames::default(),
            busy_timeout: Duration::from_secs(5),
            clock: Arc::new(jiff::Timestamp::now),
            projections: Vec::new(),
            on_projection_error: Arc::new(default_projection_error_handler),
        }
    }

    /// Creates the five tables and the position counter row, in one transaction; tables already
    /// there are left as they are, so it can run on every start.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when a statement fails; nothing is created then.
    pub async fn migrate(&self) -> Result<(), Error> {
        let mut writer = self.shared.writer.lock().await;
        let connection = writer.connection();
        connection.execute_batch("BEGIN IMMEDIATE")?;
        match connection.execute_batch(&migration(&self.shared.tables)) {
            Ok(()) => Ok(connection.execute_batch("COMMIT")?),
            Err(error) => {
                connection.execute_batch("ROLLBACK")?;
                Err(error.into())
            }
        }
    }
}

impl Shared {
    // Never held across an `.await`.
    fn reader(&self) -> MutexGuard<'_, Connection> {
        self.reader.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn select_events(
        &self,
        connection: &Connection,
        sql: &str,
        params: impl Params,
    ) -> Result<Vec<StoredEvent>, Error> {
        let mut statement = connection.prepare_cached(sql)?;
        let rows = statement
            .query_map(params, RawEvent::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .map(|row| row.decode(&self.tables.events))
            .collect()
    }

    fn read_stream(
        &self,
        connection: &Connection,
        stream_id: &str,
    ) -> Result<Vec<StoredEvent>, Error> {
        self.select_events(connection, &self.queries.read_stream, [stream_id])
    }

    fn read_global(
        &self,
        connection: &Connection,
        options: &GlobalReadOptions,
    ) -> Result<Vec<StoredEvent>, Error> {
        let from = sql_integer(options.from_position)?;
        let limit = i64::try_from(options.limit).unwrap_or(i64::MAX);
        match &options.aggregate_type {
            None => self.select_events(connection, &self.queries.read_global, params![from, limit]),
            Some(aggregate_type) => self.select_events(
                connection,
                &self.queries.read_global_of_type,
                params![from, aggregate_type, limit],
            ),
        }
    }

    fn read_stream_ids(
        &self,
        connection: &Connection,
        aggregate_type: &str,
    ) -> Result<Vec<String>, Error> {
        let mut statement = connection.prepare_cached(&self.queries.read_stream_ids)?;
        let ids = statement
            .query_map([aggregate_type], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(ids)
    }

    fn current_position(&self, connection: &Connection) -> Result<u64, Error> {
        Self::select_integer(
            connection,
            &self.queries.current_position,
            (),
            &self.tables.positions,
        )
    }

    fn read_checkpoint(&self, connection: &Connection, projector_name: &str) -> Result<u64, Error> {
        Self::select_integer(
            connection,
            &self.queries.read_checkpoint,
            [projector_name],
            &self.tables.checkpoints,
        )
    }

    fn stream_version(&self, connection: &Connection, stream_id: &str) -> Result<u64, Error> {
        Self::select_integer(
            connection,
            &self.queries.stream_version,
            [stream_id],
            &self.tables.streams,
        )
    }

    /// The first column of the one matching row; 0 when there is none.
    fn select_integer(
        connection: &Connection,
        sql: &str,
        params: impl Params,
        table: &str,
    ) -> Result<u64, Error> {
        let value: Option<i64> = connection
            .prepare_cached(sql)?
            .query_row(params, |row| row.get(0))
            .optional()?;
        value.map_or(Ok(0), |value| stored_integer(value, table))
    }

    fn append(
        &self,
        connection: &Connection,
        request: AppendRequest,
    ) -> Result<AppendResult, Error> {
        let current = self.stream_version(connection, &request.stream_id)?;
        assert_expected_version(&request, current)?;
        if request.events.is_empty() {
            return Ok(AppendResult {
                new_version: current,
                stored: Vec::new(),
            });
        }
        // A rejected append leaves nothing behind, so its transaction can still commit.
        connection.execute_batch("SAVEPOINT graven_append")?;
        let result = self.append_rows(connection, request, current);
        if result.is_ok() {
            connection.execute_batch("RELEASE graven_append")?;
        } else {
            connection.execute_batch("ROLLBACK TO graven_append; RELEASE graven_append")?;
        }
        result
    }

    fn append_rows(
        &self,
        connection: &Connection,
        request: AppendRequest,
        current: u64,
    ) -> Result<AppendResult, Error> {
        let base = self.current_position(connection)?;
        let now = (self.clock)();
        let stored = build_stored_events(request, base, current, now);
        let Some(last) = stored.last() else {
            unreachable!("append_rows is only called with events");
        };

        let mut insert = connection.prepare_cached(&self.queries.insert_event)?;
        for row in &stored {
            insert
                .execute(params![
                    sql_integer(row.global_position)?,
                    row.stream_id,
                    sql_integer(row.stream_version)?,
                    row.aggregate_type,
                    row.event_id,
                    row.event.event.event_type,
                    row.event_revision,
                    json_text(&row.event.event.payload)?,
                    json_text(&row.metadata)?,
                    row.event.occurred_at.to_string(),
                    row.recorded_at.to_string(),
                ])
                .map_err(|error| insert_error(error, row, current))?;
        }
        connection
            .prepare_cached(&self.queries.set_position)?
            .execute([sql_integer(last.global_position)?])?;
        connection
            .prepare_cached(&self.queries.upsert_stream)?
            .execute(params![
                last.stream_id,
                sql_integer(last.stream_version)?,
                now.to_string(),
            ])?;

        Ok(AppendResult {
            new_version: last.stream_version,
            stored,
        })
    }

    fn write_checkpoint(
        &self,
        connection: &Connection,
        projector_name: &str,
        position: u64,
    ) -> Result<(), Error> {
        connection
            .prepare_cached(&self.queries.upsert_checkpoint)?
            .execute(params![
                projector_name,
                sql_integer(position)?,
                (self.clock)().to_string(),
            ])?;
        Ok(())
    }
}

/// SQLite names the columns of a failed unique constraint, not the constraint:
/// `UNIQUE constraint failed: graven_events.event_id`.
fn insert_error(error: rusqlite::Error, row: &StoredEvent, current: u64) -> Error {
    if let rusqlite::Error::SqliteFailure(failure, Some(message)) = &error
        && failure.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
    {
        if message.ends_with(".event_id") {
            return Error::DuplicateEventId {
                stream_id: row.stream_id.clone(),
                event_id: row.event_id.clone(),
            };
        }
        if message.ends_with(".stream_version") {
            return Error::StreamVersionConflict {
                stream_id: row.stream_id.clone(),
                expected: current,
            };
        }
    }
    error.into()
}

fn sql_integer(value: u64) -> Result<i64, Error> {
    i64::try_from(value).map_err(|error| Error::Store {
        source: Box::new(error),
    })
}

fn json_text(value: &impl serde::Serialize) -> Result<String, Error> {
    serde_json::to_string(value).map_err(|error| Error::Store {
        source: Box::new(error),
    })
}

fn invalid_row(table: &str) -> impl Fn(BoxError) -> Error + '_ {
    move |source| Error::InvalidStoredRow {
        table: table.to_owned(),
        source,
    }
}

fn stored_integer(value: i64, table: &str) -> Result<u64, Error> {
    u64::try_from(value).map_err(|error| invalid_row(table)(Box::new(error)))
}

/// An events row as SQLite returns it, before its columns are checked.
struct RawEvent {
    global_position: i64,
    stream_id: String,
    stream_version: i64,
    aggregate_type: String,
    event_id: String,
    event_type: String,
    event_revision: i64,
    payload: String,
    metadata: String,
    occurred_at: String,
    recorded_at: String,
}

impl RawEvent {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            global_position: row.get(0)?,
            stream_id: row.get(1)?,
            stream_version: row.get(2)?,
            aggregate_type: row.get(3)?,
            event_id: row.get(4)?,
            event_type: row.get(5)?,
            event_revision: row.get(6)?,
            payload: row.get(7)?,
            metadata: row.get(8)?,
            occurred_at: row.get(9)?,
            recorded_at: row.get(10)?,
        })
    }

    fn decode(self, table: &str) -> Result<StoredEvent, Error> {
        let invalid = invalid_row(table);
        let timestamp = |text: &str| {
            text.parse::<jiff::Timestamp>()
                .map_err(|error| invalid(Box::new(error)))
        };
        Ok(StoredEvent {
            global_position: stored_integer(self.global_position, table)?,
            stream_id: self.stream_id,
            stream_version: stored_integer(self.stream_version, table)?,
            aggregate_type: self.aggregate_type,
            event_id: self.event_id,
            event_revision: u32::try_from(self.event_revision)
                .map_err(|error| invalid(Box::new(error)))?,
            event: TimedEvent {
                event: BaseEvent {
                    event_type: self.event_type,
                    payload: serde_json::from_str(&self.payload)
                        .map_err(|error| invalid(Box::new(error)))?,
                },
                occurred_at: timestamp(&self.occurred_at)?,
            },
            metadata: serde_json::from_str::<EventMetadata>(&self.metadata)
                .map_err(|error| invalid(Box::new(error)))?,
            recorded_at: timestamp(&self.recorded_at)?,
        })
    }
}

impl EventStore for SqliteStore {
    type Writer = SqliteWriter;
    type Transaction = SqliteTransaction;

    async fn begin(&self) -> Result<SqliteTransaction, Error> {
        let mut writer = Arc::clone(&self.shared.writer).lock_owned().await;
        let connection = writer.connection();
        // A transaction whose drop-time ROLLBACK failed would otherwise fail every BEGIN after it.
        if !connection.is_autocommit() {
            connection.execute_batch("ROLLBACK")?;
        }
        connection.execute_batch("BEGIN IMMEDIATE")?;
        Ok(SqliteTransaction {
            shared: Arc::clone(&self.shared),
            writer,
            savepoints: 0,
            open: true,
        })
    }

    async fn append(&self, request: AppendRequest) -> Result<AppendResult, Error> {
        let mut tx = self.begin().await?;
        let result = tx.append(request).await?;
        tx.commit().await?;
        Ok(result)
    }

    async fn write_checkpoint(&self, projector_name: &str, position: u64) -> Result<(), Error> {
        let mut tx = self.begin().await?;
        tx.write_checkpoint(projector_name, position).await?;
        tx.commit().await
    }

    fn read_stream(
        &self,
        stream_id: &str,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
        ready(self.shared.read_stream(&self.shared.reader(), stream_id))
    }

    fn read_global(
        &self,
        options: &GlobalReadOptions,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
        ready(self.shared.read_global(&self.shared.reader(), options))
    }

    fn read_stream_ids(
        &self,
        aggregate_type: &str,
    ) -> impl Future<Output = Result<Vec<String>, Error>> + Send {
        ready(
            self.shared
                .read_stream_ids(&self.shared.reader(), aggregate_type),
        )
    }

    fn current_position(&self) -> impl Future<Output = Result<u64, Error>> + Send {
        ready(self.shared.current_position(&self.shared.reader()))
    }

    fn read_checkpoint(
        &self,
        projector_name: &str,
    ) -> impl Future<Output = Result<u64, Error>> + Send {
        ready(
            self.shared
                .read_checkpoint(&self.shared.reader(), projector_name),
        )
    }
}

/// Holds the store's writer, and the database's write lock, until committed or dropped; dropping
/// it without `commit` rolls back.
pub struct SqliteTransaction {
    shared: Arc<Shared>,
    writer: OwnedMutexGuard<SqliteWriter>,
    savepoints: u64,
    open: bool,
}

/// A named SQL `SAVEPOINT` in a [`SqliteTransaction`]; rolling back to it discards the writes
/// made since, through the writer included.
#[must_use]
pub struct SqliteSavepoint {
    name: String,
}

impl Drop for SqliteTransaction {
    fn drop(&mut self) {
        if self.open
            && let Err(error) = self.writer.connection().execute_batch("ROLLBACK")
        {
            log::warn!("graven: rolling back a dropped SQLite transaction failed: {error}");
        }
    }
}

impl EventStoreTransaction for SqliteTransaction {
    type Writer = SqliteWriter;
    type Savepoint = SqliteSavepoint;

    fn read_stream(
        &mut self,
        stream_id: &str,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
        ready(self.shared.read_stream(self.writer.connection(), stream_id))
    }

    fn read_global(
        &mut self,
        options: &GlobalReadOptions,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, Error>> + Send {
        ready(self.shared.read_global(self.writer.connection(), options))
    }

    fn read_stream_ids(
        &mut self,
        aggregate_type: &str,
    ) -> impl Future<Output = Result<Vec<String>, Error>> + Send {
        ready(
            self.shared
                .read_stream_ids(self.writer.connection(), aggregate_type),
        )
    }

    fn current_position(&mut self) -> impl Future<Output = Result<u64, Error>> + Send {
        ready(self.shared.current_position(self.writer.connection()))
    }

    fn read_checkpoint(
        &mut self,
        projector_name: &str,
    ) -> impl Future<Output = Result<u64, Error>> + Send {
        ready(
            self.shared
                .read_checkpoint(self.writer.connection(), projector_name),
        )
    }

    fn writer(&mut self) -> &mut SqliteWriter {
        &mut self.writer
    }

    fn projections(&self) -> &[Arc<dyn Projection<SqliteWriter>>] {
        &self.shared.projections
    }

    fn on_projection_error(
        &self,
        error: &(dyn std::error::Error + Send + Sync + 'static),
        context: ProjectionErrorContext<'_>,
    ) {
        (self.shared.on_projection_error)(error, context);
    }

    fn append(
        &mut self,
        request: AppendRequest,
    ) -> impl Future<Output = Result<AppendResult, Error>> + Send {
        ready(self.shared.append(self.writer.connection(), request))
    }

    fn write_checkpoint(
        &mut self,
        projector_name: &str,
        position: u64,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        ready(
            self.shared
                .write_checkpoint(self.writer.connection(), projector_name, position),
        )
    }

    // The locks below are held already: `BEGIN IMMEDIATE` took the database's write lock.

    fn lock_stream(&mut self, _stream_id: &str) -> impl Future<Output = Result<(), Error>> + Send {
        ready(Ok(()))
    }

    fn lock_projection_shared(
        &mut self,
        _projection_name: &str,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        ready(Ok(()))
    }

    fn lock_projection_exclusive(
        &mut self,
        _projection_name: &str,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        ready(Ok(()))
    }

    fn lock_checkpoint(
        &mut self,
        projector_name: &str,
    ) -> impl Future<Output = Result<u64, Error>> + Send {
        self.read_checkpoint(projector_name)
    }

    fn savepoint(&mut self) -> impl Future<Output = Result<SqliteSavepoint, Error>> + Send {
        self.savepoints += 1;
        let name = format!("graven_sp_{}", self.savepoints);
        let result = self
            .writer
            .connection()
            .execute_batch(&format!("SAVEPOINT {name}"));
        ready(
            result
                .map(|()| SqliteSavepoint { name })
                .map_err(Error::from),
        )
    }

    fn release_savepoint(
        &mut self,
        savepoint: SqliteSavepoint,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        let sql = format!("RELEASE {}", savepoint.name);
        ready(
            self.writer
                .connection()
                .execute_batch(&sql)
                .map_err(Error::from),
        )
    }

    fn rollback_to_savepoint(
        &mut self,
        savepoint: SqliteSavepoint,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        let name = savepoint.name;
        // ROLLBACK TO keeps the savepoint open; RELEASE ends it like the in-memory store does.
        let sql = format!("ROLLBACK TO {name}; RELEASE {name}");
        ready(
            self.writer
                .connection()
                .execute_batch(&sql)
                .map_err(Error::from),
        )
    }

    fn commit(mut self) -> impl Future<Output = Result<(), Error>> + Send {
        let result = self.writer.connection().execute_batch("COMMIT");
        self.open = result.is_err();
        ready(result.map_err(Error::from))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{EventToAppend, ExpectedVersion};

    fn tables_in(connection: &Connection) -> Vec<String> {
        let mut statement = connection
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    #[tokio::test]
    async fn migrate_creates_the_five_configured_tables_and_can_run_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("graven.sqlite");
        let store = SqliteStore::builder(&path)
            .tables(TableNames {
                events: "my_events".into(),
                ..TableNames::default()
            })
            .open()
            .unwrap();
        store.migrate().await.unwrap();
        store.write_checkpoint("p", 3).await.unwrap();
        store.migrate().await.unwrap();

        assert_eq!(
            tables_in(&Connection::open(&path).unwrap()),
            [
                "graven_checkpoints",
                "graven_locks",
                "graven_positions",
                "graven_streams",
                "my_events"
            ]
        );
        assert_eq!(store.read_checkpoint("p").await.unwrap(), 3);
    }

    #[test]
    fn open_rejects_a_table_name_that_is_not_an_identifier() {
        let dir = tempfile::tempdir().unwrap();
        let result = SqliteStore::builder(dir.path().join("graven.sqlite"))
            .tables(TableNames {
                locks: "locks\"; DROP TABLE x; --".into(),
                ..TableNames::default()
            })
            .open();
        assert!(matches!(result, Err(Error::InvalidTableName { table, .. }) if table == "locks"));
    }

    #[tokio::test]
    async fn every_column_survives_reopening_the_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("graven.sqlite");
        let occurred_at: jiff::Timestamp = "2026-03-04T05:06:07.123456789Z".parse().unwrap();
        let request = AppendRequest {
            stream_id: "s1".into(),
            aggregate_type: "widget".into(),
            expected: ExpectedVersion::NoStream,
            events: vec![EventToAppend {
                event_id: "e1".into(),
                event_type: "widget.created".into(),
                event_revision: 2,
                payload: serde_json::json!({ "name": "a", "tags": [1, null, "x"] }),
                occurred_at,
            }],
            metadata: EventMetadata {
                correlation_id: "c".into(),
                causation_id: Some("cause".into()),
                actor: Some("me".into()),
            },
        };

        let written = {
            let store = SqliteStore::builder(&path).open().unwrap();
            store.migrate().await.unwrap();
            store.append(request).await.unwrap().stored
        };
        let reopened = SqliteStore::builder(&path).open().unwrap();

        assert_eq!(reopened.read_stream("s1").await.unwrap(), written);
        assert_eq!(reopened.current_position().await.unwrap(), 1);
    }
}
