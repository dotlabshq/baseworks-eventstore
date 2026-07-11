import { beforeEach, describe, expect, it } from 'vitest'
import { createClient } from '@libsql/client'
import { drizzle } from 'drizzle-orm/libsql'
import { events, SQLITE_SCHEMA_SQL } from '../schema/sqlite/index.js'
import { ConcurrencyError, createEventStoreRepo, type EventStoreRepo } from './events.js'

const ORG = 'org-acme' // tenant under test

let repo: EventStoreRepo

beforeEach(async () => {
  const client = createClient({ url: ':memory:' })
  await client.executeMultiple(SQLITE_SCHEMA_SQL)
  const db = drizzle(client, { schema: { events } })
  repo = createEventStoreRepo(db, { events })
})

describe('event store — append & read', () => {
  it('appends to a new stream starting at version 1, assigning global order', async () => {
    const { events: stored, version } = await repo.append(ORG, 'intent-1', 0, [
      { type: 'IntentCaptured', streamId: 'intent-1', actor: 'alice', payload: { statement: 'x' } },
      { type: 'IntentClarified', streamId: 'intent-1', actor: 'system', payload: { q: 'scope?' } },
    ])

    expect(stored.map((e) => e.version)).toEqual([1, 2])
    expect(version).toBe(2)
    expect(stored[0]!.tenant).toBe(ORG)
    expect(stored[0]!.globalSeq).toBeGreaterThan(0)
    expect(stored[1]!.globalSeq).toBeGreaterThan(stored[0]!.globalSeq)
    // payload round-trips back to an object, not a JSON string
    expect(stored[0]!.payload).toEqual({ statement: 'x' })
  })

  it('readStream returns the full history in version order with parsed payloads', async () => {
    await repo.append(ORG, 'intent-1', 0, [
      { type: 'IntentCaptured', streamId: 'intent-1', actor: 'alice', payload: { n: 1 } },
    ])
    await repo.append(ORG, 'intent-1', 1, [
      { type: 'IntentClarified', streamId: 'intent-1', actor: 'bob', payload: { n: 2 } },
    ])

    const history = await repo.readStream(ORG, 'intent-1')
    expect(history.map((e) => e.type)).toEqual(['IntentCaptured', 'IntentClarified'])
    expect(history.map((e) => e.payload)).toEqual([{ n: 1 }, { n: 2 }])
  })

  it('rejects an append whose expectedVersion is stale (optimistic concurrency)', async () => {
    await repo.append(ORG, 'm-1', 0, [{ type: 'MissionCreated', streamId: 'm-1', actor: 'a' }])

    await expect(
      repo.append(ORG, 'm-1', 0, [{ type: 'MissionApproved', streamId: 'm-1', actor: 'a' }]),
    ).rejects.toBeInstanceOf(ConcurrencyError)

    // The correct expectedVersion succeeds.
    const { version } = await repo.append(ORG, 'm-1', 1, [
      { type: 'MissionApproved', streamId: 'm-1', actor: 'a' },
    ])
    expect(version).toBe(2)
  })

  it('streamVersion reflects the latest version (0 for an unknown stream)', async () => {
    expect(await repo.streamVersion(ORG, 'nope')).toBe(0)
    await repo.append(ORG, 'm-1', 0, [{ type: 'MissionCreated', streamId: 'm-1', actor: 'a' }])
    expect(await repo.streamVersion(ORG, 'm-1')).toBe(1)
  })

  it('readByCorrelation returns events tagged with a correlationId', async () => {
    await repo.append(ORG, 'child-1', 0, [
      { type: 'ChildCreated', streamId: 'child-1', actor: 'x', correlationId: 'parent-1' },
    ])
    await repo.append(ORG, 'child-2', 0, [
      { type: 'ChildCreated', streamId: 'child-2', actor: 'x', correlationId: 'parent-1' },
    ])
    await repo.append(ORG, 'other', 0, [
      { type: 'OtherCreated', streamId: 'other', actor: 'x', correlationId: 'parent-9' },
    ])

    const kids = await repo.readByCorrelation(ORG, 'parent-1')
    expect(kids.map((e) => e.streamId)).toEqual(['child-1', 'child-2'])
    expect(await repo.readByCorrelation(ORG, 'nope')).toEqual([])
  })

  it('readAll returns events across streams in global write order', async () => {
    await repo.append(ORG, 'a', 0, [{ type: 'AlphaHappened', streamId: 'a', actor: 'x' }])
    await repo.append(ORG, 'b', 0, [{ type: 'BetaHappened', streamId: 'b', actor: 'x' }])
    await repo.append(ORG, 'a', 1, [{ type: 'AlphaAgain', streamId: 'a', actor: 'x' }])

    const all = await repo.readAll(ORG)
    expect(all.map((e) => e.type)).toEqual(['AlphaHappened', 'BetaHappened', 'AlphaAgain'])

    const seqs = all.map((e) => e.globalSeq)
    expect([...seqs].sort((p, q) => p - q)).toEqual(seqs) // strictly increasing

    // Incremental replay from a cursor.
    const tail = await repo.readAll(ORG, { fromGlobalSeq: seqs[0]! })
    expect(tail.map((e) => e.type)).toEqual(['BetaHappened', 'AlphaAgain'])
  })
})

describe('event store — tenant isolation', () => {
  it('isolates streams that share an id across different tenants', async () => {
    const ORG_A = 'org-a'
    const ORG_B = 'org-b'

    // Same streamId "m-1" in two tenants — both legitimately start at version 1.
    await repo.append(ORG_A, 'm-1', 0, [{ type: 'MissionCreated', streamId: 'm-1', actor: 'a' }])
    await repo.append(ORG_B, 'm-1', 0, [{ type: 'MissionCreated', streamId: 'm-1', actor: 'b' }])

    // Each tenant sees only its own event on that stream.
    const a = await repo.readStream(ORG_A, 'm-1')
    const b = await repo.readStream(ORG_B, 'm-1')
    expect(a).toHaveLength(1)
    expect(b).toHaveLength(1)
    expect(a[0]!.actor).toBe('a')
    expect(b[0]!.actor).toBe('b')

    // readAll never crosses the tenant boundary.
    expect(await repo.readAll(ORG_A)).toHaveLength(1)
    expect(await repo.readAll(ORG_B)).toHaveLength(1)

    // Version tracking is per-tenant.
    expect(await repo.streamVersion(ORG_A, 'm-1')).toBe(1)
    expect(await repo.streamVersion(ORG_B, 'm-1')).toBe(1)
  })
})
