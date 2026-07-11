import { integer, sqliteTable, text, uniqueIndex } from 'drizzle-orm/sqlite-core'

/**
 * Append-only event log (SQLite / libSQL dialect).
 *
 * `global_seq` is an autoincrement primary key — the store never sets it; the
 * database assigns the monotonic global write order. `UNIQUE(stream_id, version)`
 * is the hard integrity guarantee behind optimistic concurrency: a given version
 * of a stream can be written exactly once.
 */
export const events = sqliteTable(
  'events',
  {
    globalSeq: integer('global_seq').primaryKey({ autoIncrement: true }),
    id: text('id').notNull().unique(),
    tenant: text('tenant').notNull(),
    streamId: text('stream_id').notNull(),
    version: integer('version').notNull(),
    type: text('type').notNull(),
    actor: text('actor').notNull(),
    payload: text('payload').notNull(), // JSON string
    causationId: text('causation_id'),
    correlationId: text('correlation_id'),
    metadata: text('metadata').notNull(), // JSON string
    recordedAt: integer('recorded_at').notNull(), // epoch ms
  },
  (t) => [uniqueIndex('events_tenant_stream_version_uq').on(t.tenant, t.streamId, t.version)],
)

// Row types derived from the table — the single source of truth for the persisted
// shape (payload/metadata are JSON strings here). SQLite is the canonical dialect;
// the PostgreSQL table is column-identical by construction.
export type EventRow = typeof events.$inferSelect
export type NewEventRow = typeof events.$inferInsert
