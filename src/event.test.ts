import { describe, it, expect } from 'vitest'
import { NewEventSchema, SealedEventSchema, sealEvent } from './event.js'

describe('event envelope', () => {
  it('accepts a well-formed new event and applies defaults', () => {
    const e = NewEventSchema.parse({
      type: 'IntentCaptured',
      streamId: 'intent-123',
      actor: 'member-alice',
      payload: { statement: 'Build authentication' },
    })

    expect(e.type).toBe('IntentCaptured')
    expect(e.payload).toEqual({ statement: 'Build authentication' })
    expect(e.metadata).toEqual({}) // default applied
  })

  it('rejects a non-PascalCase event type', () => {
    expect(() =>
      NewEventSchema.parse({ type: 'intent_captured', streamId: 's', actor: 'a' }),
    ).toThrow()
  })

  it('rejects an empty stream id', () => {
    expect(() =>
      NewEventSchema.parse({ type: 'IntentCaptured', streamId: '', actor: 'a' }),
    ).toThrow()
  })

  it('seals a new event into a persist-ready fact', () => {
    const sealed = sealEvent(
      { type: 'MissionApproved', streamId: 'mission-1', actor: 'member-bob' },
      { tenant: 'org-1', version: 3, id: '11111111-1111-4111-8111-111111111111', recordedAt: 1_767_520_800_000 },
    )

    // Round-trips through the sealed schema unchanged.
    expect(SealedEventSchema.parse(sealed)).toEqual(sealed)
    expect(sealed.tenant).toBe('org-1')
    expect(sealed.version).toBe(3)
    expect(sealed.recordedAt).toBe(1_767_520_800_000)
    // globalSeq is NOT assigned here — that is the store's job.
    expect('globalSeq' in sealed).toBe(false)
  })

  it('assigns id and recordedAt when not provided', () => {
    const before = Date.now()
    const sealed = sealEvent(
      { type: 'KnowledgeVerified', streamId: 'k-1', actor: 'system' },
      { tenant: 'org-1', version: 1 },
    )

    expect(sealed.id).toMatch(/^[0-9a-f-]{36}$/)
    expect(sealed.recordedAt).toBeGreaterThanOrEqual(before)
  })
})
