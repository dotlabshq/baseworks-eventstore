import { beforeEach, describe, expect, it } from 'vitest'
import { createClient } from '@libsql/client'
import { drizzle } from 'drizzle-orm/libsql'
import { events, SQLITE_SCHEMA_SQL } from './schema/sqlite/index.js'
import { createEventStoreRepo, type EventStoreRepo } from './repo/events.js'
import { fold, rebuildAll, rebuildStream, type Projector } from './projection.js'
import type { StoredEvent } from './event.js'

const ORG = 'org-acme'

// ── Example projections (mission is a domain concept, so it lives in the test,
//    not in the generic package) ──────────────────────────────────────────────

type MissionStatus = 'created' | 'approved' | 'completed'

interface MissionState {
  id: string | null
  status: MissionStatus | 'unknown'
  title: string | null
}

// Aggregate projection: fold ONE mission's stream into its current state.
const missionProjector: Projector<MissionState> = {
  init: () => ({ id: null, status: 'unknown', title: null }),
  apply: (s, e) => {
    switch (e.type) {
      case 'MissionCreated':
        return { id: e.streamId, status: 'created', title: (e.payload['title'] as string) ?? null }
      case 'MissionApproved':
        return { ...s, status: 'approved' }
      case 'MissionCompleted':
        return { ...s, status: 'completed' }
      default:
        return s
    }
  },
}

// Read-model projection: fold MANY streams into a missionId → status map.
type MissionsView = Record<string, MissionStatus>
const missionsViewProjector: Projector<MissionsView> = {
  init: () => ({}),
  apply: (s, e) => {
    switch (e.type) {
      case 'MissionCreated':
        return { ...s, [e.streamId]: 'created' }
      case 'MissionApproved':
        return { ...s, [e.streamId]: 'approved' }
      case 'MissionCompleted':
        return { ...s, [e.streamId]: 'completed' }
      default:
        return s
    }
  },
}

let repo: EventStoreRepo

beforeEach(async () => {
  const client = createClient({ url: ':memory:' })
  await client.executeMultiple(SQLITE_SCHEMA_SQL)
  const db = drizzle(client, { schema: { events } })
  repo = createEventStoreRepo(db, { events })
})

describe('projection — fold (pure)', () => {
  it('derives current state from a sequence of events', () => {
    const stream: StoredEvent[] = [
      makeEvent('MissionCreated', 1, { title: 'Ship v2' }),
      makeEvent('MissionApproved', 2),
    ]
    expect(fold(missionProjector, stream)).toEqual({
      id: 'm-1',
      status: 'approved',
      title: 'Ship v2',
    })
  })

  it('ignores unrelated event types', () => {
    const stream: StoredEvent[] = [
      makeEvent('MissionCreated', 1, { title: 'X' }),
      makeEvent('SomethingElseHappened', 2),
    ]
    expect(fold(missionProjector, stream).status).toBe('created')
  })
})

describe('projection — rebuildStream (aggregate)', () => {
  it('rebuilds a mission\'s state from its stored stream', async () => {
    await repo.append(ORG, 'm-1', 0, [
      { type: 'MissionCreated', streamId: 'm-1', actor: 'a', payload: { title: 'Ship v2' } },
    ])
    await repo.append(ORG, 'm-1', 1, [{ type: 'MissionApproved', streamId: 'm-1', actor: 'a' }])

    const state = await rebuildStream(repo, missionProjector, ORG, 'm-1')
    expect(state).toEqual({ id: 'm-1', status: 'approved', title: 'Ship v2' })
  })

  it('continues incrementally from a prior state (fold `from`)', async () => {
    await repo.append(ORG, 'm-1', 0, [
      { type: 'MissionCreated', streamId: 'm-1', actor: 'a', payload: { title: 'X' } },
    ])
    const s1 = await rebuildStream(repo, missionProjector, ORG, 'm-1')
    expect(s1.status).toBe('created')

    // Later events arrive — fold only the new ones onto the saved state.
    const { events: fresh } = await repo.append(ORG, 'm-1', 1, [
      { type: 'MissionCompleted', streamId: 'm-1', actor: 'a' },
    ])
    const s2 = fold(missionProjector, fresh, s1)
    expect(s2.status).toBe('completed')
    expect(s2.title).toBe('X') // carried over from s1
  })
})

describe('projection — rebuildAll (cross-stream read model)', () => {
  it('folds many streams in global order into one view', async () => {
    await repo.append(ORG, 'm-1', 0, [{ type: 'MissionCreated', streamId: 'm-1', actor: 'a' }])
    await repo.append(ORG, 'm-2', 0, [{ type: 'MissionCreated', streamId: 'm-2', actor: 'a' }])
    await repo.append(ORG, 'm-1', 1, [{ type: 'MissionApproved', streamId: 'm-1', actor: 'a' }])

    const view = await rebuildAll(repo, missionsViewProjector, ORG)
    expect(view).toEqual({ 'm-1': 'approved', 'm-2': 'created' })
  })
})

// Build a minimal StoredEvent for pure tests (fold only reads type/streamId/payload).
function makeEvent(type: string, version: number, payload: Record<string, unknown> = {}): StoredEvent {
  return {
    tenant: ORG,
    id: `00000000-0000-4000-8000-${String(version).padStart(12, '0')}`,
    streamId: 'm-1',
    version,
    globalSeq: version,
    type,
    actor: 'tester',
    payload,
    metadata: {},
    recordedAt: 0,
  }
}
