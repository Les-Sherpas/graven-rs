use crate::errors::Error;

/// Names of graven's five tables. Constraint and index names derive from them, so each must be a
/// plain identifier (`[A-Za-z_][A-Za-z0-9_]*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableNames {
    /// The event log. Default `graven_events`.
    pub events: String,
    /// Each stream's current version. Default `graven_streams`.
    pub streams: String,
    /// The single row holding the last global position handed out. Default `graven_positions`.
    pub positions: String,
    /// Each catch-up projector's position. Default `graven_checkpoints`.
    pub checkpoints: String,
    /// Lock keys; created for parity with the TS SQL store, never written here (`BEGIN
    /// IMMEDIATE` already serialises transactions). Default `graven_locks`.
    pub locks: String,
}

impl Default for TableNames {
    fn default() -> Self {
        Self {
            events: "graven_events".into(),
            streams: "graven_streams".into(),
            positions: "graven_positions".into(),
            checkpoints: "graven_checkpoints".into(),
            locks: "graven_locks".into(),
        }
    }
}

impl TableNames {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        let names = [
            ("events", &self.events),
            ("streams", &self.streams),
            ("positions", &self.positions),
            ("checkpoints", &self.checkpoints),
            ("locks", &self.locks),
        ];
        match names.into_iter().find(|(_, name)| !is_identifier(name)) {
            Some((table, name)) => Err(Error::InvalidTableName {
                table: table.to_owned(),
                name: name.clone(),
            }),
            None => Ok(()),
        }
    }
}

fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

const EVENT_COLUMNS: &str = "global_position, stream_id, stream_version, aggregate_type, event_id, \
     event_type, event_revision, payload, metadata, occurred_at, recorded_at";

/// Every name is validated by [`TableNames::validate`], so quoting it cannot be escaped; quoting
/// keeps a name that is also an SQL keyword usable.
pub(crate) fn migration(t: &TableNames) -> String {
    let TableNames {
        events,
        streams,
        positions,
        checkpoints,
        locks,
    } = t;
    format!(
        r#"
CREATE TABLE IF NOT EXISTS "{positions}" (
    id INTEGER PRIMARY KEY,
    position INTEGER NOT NULL
);
INSERT OR IGNORE INTO "{positions}" (id, position) VALUES (1, 0);
CREATE TABLE IF NOT EXISTS "{streams}" (
    stream_id TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS "{events}" (
    global_position INTEGER PRIMARY KEY,
    stream_id TEXT NOT NULL,
    stream_version INTEGER NOT NULL,
    aggregate_type TEXT NOT NULL,
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_revision INTEGER NOT NULL,
    payload TEXT NOT NULL,
    metadata TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    CONSTRAINT "{events}_stream_version_key" UNIQUE (stream_id, stream_version),
    CONSTRAINT "{events}_event_id_key" UNIQUE (event_id)
);
CREATE INDEX IF NOT EXISTS "{events}_aggregate_position_idx"
    ON "{events}" (aggregate_type, global_position);
CREATE TABLE IF NOT EXISTS "{checkpoints}" (
    projector TEXT PRIMARY KEY,
    position INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS "{locks}" (
    lock_key TEXT PRIMARY KEY
);
"#
    )
}

/// The store's statements, rendered once with the configured table names.
pub(crate) struct Queries {
    pub read_stream: String,
    pub read_global: String,
    pub read_global_of_type: String,
    pub read_stream_ids: String,
    pub current_position: String,
    pub set_position: String,
    pub read_checkpoint: String,
    pub upsert_checkpoint: String,
    pub stream_version: String,
    pub upsert_stream: String,
    pub insert_event: String,
}

impl Queries {
    pub(crate) fn new(t: &TableNames) -> Self {
        let TableNames {
            events,
            streams,
            positions,
            checkpoints,
            ..
        } = t;
        Self {
            read_stream: format!(
                r#"SELECT {EVENT_COLUMNS} FROM "{events}" WHERE stream_id = ?1 ORDER BY stream_version"#
            ),
            read_global: format!(
                r#"SELECT {EVENT_COLUMNS} FROM "{events}" WHERE global_position > ?1
                   ORDER BY global_position LIMIT ?2"#
            ),
            read_global_of_type: format!(
                r#"SELECT {EVENT_COLUMNS} FROM "{events}" WHERE global_position > ?1
                   AND aggregate_type = ?2 ORDER BY global_position LIMIT ?3"#
            ),
            read_stream_ids: format!(
                r#"SELECT stream_id FROM "{events}" WHERE aggregate_type = ?1
                   GROUP BY stream_id ORDER BY MIN(global_position)"#
            ),
            current_position: format!(r#"SELECT position FROM "{positions}" WHERE id = 1"#),
            set_position: format!(r#"UPDATE "{positions}" SET position = ?1 WHERE id = 1"#),
            read_checkpoint: format!(
                r#"SELECT position FROM "{checkpoints}" WHERE projector = ?1"#
            ),
            upsert_checkpoint: format!(
                r#"INSERT INTO "{checkpoints}" (projector, position, updated_at) VALUES (?1, ?2, ?3)
                   ON CONFLICT (projector)
                   DO UPDATE SET position = excluded.position, updated_at = excluded.updated_at"#
            ),
            stream_version: format!(r#"SELECT version FROM "{streams}" WHERE stream_id = ?1"#),
            upsert_stream: format!(
                r#"INSERT INTO "{streams}" (stream_id, version, updated_at) VALUES (?1, ?2, ?3)
                   ON CONFLICT (stream_id)
                   DO UPDATE SET version = excluded.version, updated_at = excluded.updated_at"#
            ),
            insert_event: format!(
                r#"INSERT INTO "{events}" ({EVENT_COLUMNS})
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)"#
            ),
        }
    }
}
