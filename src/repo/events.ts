import { and, asc, eq, gt, max } from 'drizzle-orm'
import { sealEvent, StoredEventSchema, type NewEventInput, type StoredEvent } from '../event.js'
// Type-only import (erased at build) — the canonical persisted row shape, derived
// from the Drizzle table. Keeps the repo dialect-agnostic at runtime.
import type { EventRow } from '../schema/sqlite/events.js'

// Dialect-agnostic, following the @baseworks/organization repo convention:
// the repo receives a drizzle `db` and the `events` table, untyped, so the same
// code works against both the SQLite and PostgreSQL schema variants.
// eslint-disable-next-line @typescript-eslint/no-explicit-any
type AnyDB = any
// eslint-disable-next-line @typescript-eslint/no-explicit-any
type AnyTable = any

/** Raised by `append` when the stream has moved on since the caller last read it. */
export class ConcurrencyError extends Error {
  constructor(
    readonly tenant: string,
    readonly streamId: string,
    readonly expected: number,
    readonly actual: number,
  ) {
    super(
      `concurrency conflict on stream "${streamId}" (tenant "${tenant}"): ` +
        `expected version ${expected} but stream is at ${actual}`,
    )
    this.name = 'ConcurrencyError'
  }
}

export interface AppendResult {
  events: StoredEvent[]
  /** The stream version after this append (== last event's version). */
  version: number
}

/**
 * The append-only, multi-tenant event store.
 *
 * Every operation is scoped to a `tenant` (an Organization id) — the hard
 * isolation boundary. There is deliberately no `update` or `delete`: events are
 * immutable facts (Charter Principle 9). Corrections are made by appending *new*
 * events, never by rewriting history.
 */
export function createEventStoreRepo(db: AnyDB, schema: { events: AnyTable }) {
  const { events } = schema

  async function currentVersion(tenant: string, streamId: string): Promise<number> {
    const rows = await db
      .select({ v: max(events.version) })
      .from(events)
      .where(and(eq(events.tenant, tenant), eq(events.streamId, streamId)))
    return rows[0]?.v ?? 0
  }

  function fromRow(row: EventRow): StoredEvent {
    return StoredEventSchema.parse({
      tenant: row.tenant,
      id: row.id,
      streamId: row.streamId,
      version: row.version,
      globalSeq: row.globalSeq,
      type: row.type,
      actor: row.actor,
      payload: JSON.parse(row.payload),
      causationId: row.causationId ?? undefined,
      correlationId: row.correlationId ?? undefined,
      metadata: JSON.parse(row.metadata),
      recordedAt: row.recordedAt,
    })
  }

  return {
    /** Current version of a stream within a tenant: 0 if it has no events yet. */
    streamVersion(tenant: string, streamId: string): Promise<number> {
      return currentVersion(tenant, streamId)
    },

    /**
     * Append events to the end of a stream within a tenant.
     *
     * `expectedVersion` is the version the caller believes the stream is at.
     * If it no longer matches, the append is rejected with a ConcurrencyError.
     * The `UNIQUE(tenant, stream_id, version)` index is the ultimate backstop:
     * even under a race, the database refuses a duplicate stream version.
     */
    async append(
      tenant: string,
      streamId: string,
      expectedVersion: number,
      newEvents: NewEventInput[],
    ): Promise<AppendResult> {
      if (newEvents.length === 0) {
        return { events: [], version: expectedVersion }
      }

      const current = await currentVersion(tenant, streamId)
      if (current !== expectedVersion) {
        throw new ConcurrencyError(tenant, streamId, expectedVersion, current)
      }

      const rows = newEvents.map((e, i) => {
        const sealed = sealEvent({ ...e, streamId }, { tenant, version: current + i + 1 })
        return {
          id: sealed.id,
          tenant: sealed.tenant,
          streamId: sealed.streamId,
          version: sealed.version,
          type: sealed.type,
          actor: sealed.actor,
          payload: JSON.stringify(sealed.payload),
          causationId: sealed.causationId ?? null,
          correlationId: sealed.correlationId ?? null,
          metadata: JSON.stringify(sealed.metadata),
          recordedAt: sealed.recordedAt,
        }
      })

      const inserted: EventRow[] = await db.insert(events).values(rows).returning()
      const stored = inserted.map(fromRow)
      return { events: stored, version: current + newEvents.length }
    },

    /** Read one stream's full history within a tenant, in version order. */
    async readStream(
      tenant: string,
      streamId: string,
      opts: { fromVersion?: number } = {},
    ): Promise<StoredEvent[]> {
      const fromVersion = opts.fromVersion ?? 0
      const rows: EventRow[] = await db
        .select()
        .from(events)
        .where(
          and(
            eq(events.tenant, tenant),
            eq(events.streamId, streamId),
            gt(events.version, fromVersion),
          ),
        )
        .orderBy(asc(events.version))
      return rows.map(fromRow)
    },

    /**
     * Read every event within a tenant that carries a given `correlationId`, in
     * global order. Useful for tracing a flow across streams (e.g. every child
     * created from a parent node).
     */
    async readByCorrelation(tenant: string, correlationId: string): Promise<StoredEvent[]> {
      const rows: EventRow[] = await db
        .select()
        .from(events)
        .where(and(eq(events.tenant, tenant), eq(events.correlationId, correlationId)))
        .orderBy(asc(events.globalSeq))
      return rows.map(fromRow)
    },

    /** Read every event within a tenant, across all its streams, in global order. */
    async readAll(
      tenant: string,
      opts: { fromGlobalSeq?: number } = {},
    ): Promise<StoredEvent[]> {
      const fromGlobalSeq = opts.fromGlobalSeq ?? 0
      const rows: EventRow[] = await db
        .select()
        .from(events)
        .where(and(eq(events.tenant, tenant), gt(events.globalSeq, fromGlobalSeq)))
        .orderBy(asc(events.globalSeq))
      return rows.map(fromRow)
    },
  }
}

export type EventStoreRepo = ReturnType<typeof createEventStoreRepo>
