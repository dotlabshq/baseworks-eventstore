import { bigint, bigserial, pgTable, text, uniqueIndex } from 'drizzle-orm/pg-core'

/**
 * Append-only event log (PostgreSQL dialect) — same shape as the SQLite table.
 *
 * `global_seq` is a bigserial (the monotonic global write order, assigned by the
 * database). `UNIQUE(stream_id, version)` guarantees a stream version is written
 * exactly once. Payload/metadata are kept as text JSON to stay dialect-parallel
 * with SQLite; they can be promoted to `jsonb` later without changing the repo.
 */
export const events = pgTable(
  'events',
  {
    globalSeq: bigserial('global_seq', { mode: 'number' }).primaryKey(),
    id: text('id').notNull().unique(),
    tenant: text('tenant').notNull(),
    streamId: text('stream_id').notNull(),
    version: bigint('version', { mode: 'number' }).notNull(),
    type: text('type').notNull(),
    actor: text('actor').notNull(),
    payload: text('payload').notNull(),
    causationId: text('causation_id'),
    correlationId: text('correlation_id'),
    metadata: text('metadata').notNull(),
    recordedAt: bigint('recorded_at', { mode: 'number' }).notNull(),
  },
  (t) => [uniqueIndex('events_tenant_stream_version_uq').on(t.tenant, t.streamId, t.version)],
)

// Row types derived from the table (same names/shape as the SQLite variant).
export type EventRow = typeof events.$inferSelect
export type NewEventRow = typeof events.$inferInsert
