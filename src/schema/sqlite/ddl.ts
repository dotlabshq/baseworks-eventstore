/**
 * Canonical SQLite / libSQL schema DDL for the event log, as an importable string.
 *
 * The single source of truth for the table shape — apply it on boot with
 * `client.executeMultiple(SQLITE_SCHEMA_SQL)`. Importing the constant (rather
 * than reading a `.sql` file) keeps working once the code is bundled / installed.
 */
export const SQLITE_SCHEMA_SQL = `CREATE TABLE IF NOT EXISTS events (
  global_seq     INTEGER PRIMARY KEY AUTOINCREMENT,
  id             TEXT    NOT NULL UNIQUE,
  tenant         TEXT    NOT NULL,
  stream_id      TEXT    NOT NULL,
  version        INTEGER NOT NULL,
  type           TEXT    NOT NULL,
  actor          TEXT    NOT NULL,
  payload        TEXT    NOT NULL,
  causation_id   TEXT,
  correlation_id TEXT,
  metadata       TEXT    NOT NULL,
  recorded_at    INTEGER NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS events_tenant_stream_version_uq
  ON events (tenant, stream_id, version);
`
