import { z } from 'zod'
import { randomUUID } from 'node:crypto'

/**
 * The Event envelope — the atom of the whole platform.
 *
 * Charter Principle 9  — Events are immutable historical facts.
 * Meta-Model §10 / §11 — every change emits an event; state is *derived* from events.
 * Ontology §6          — events are historical truth and never change.
 *
 * An event belongs to exactly one **stream**: the append-only history of a single
 * entity / aggregate, addressed by that entity's node id (e.g. a Mission's id).
 * Within a stream, `version` is a strictly increasing position (1, 2, 3, …) — it
 * gives ordering and enables optimistic concurrency. `globalSeq` orders events
 * across *all* streams so the whole log can be replayed deterministically.
 *
 * The envelope exists in three progressively-complete shapes:
 *
 *   NewEvent    the intent to record a fact (caller-supplied)
 *      └─ + id, version, recordedAt  (assigned before the write)
 *   SealedEvent the fact, ready to persist
 *      └─ + globalSeq                (assigned *by the store* at write time)
 *   StoredEvent the immutable fact as it lives in the log
 */

/** A stream is the history of one entity; addressed by that entity's node id. */
export const StreamIdSchema = z.string().min(1)

/** Event type names are PascalCase, past-tense facts: "IntentCaptured", "MissionApproved". */
export const EventTypeSchema = z
  .string()
  .regex(/^[A-Z][A-Za-z0-9]+$/, 'event type must be PascalCase, e.g. "IntentCaptured"')

/**
 * NewEvent — the *intent to record* a fact. This is what a caller hands to the
 * store. It carries no id / version / position yet: the store assigns those at
 * append time so history stays authoritative and monotonic.
 */
export const NewEventSchema = z.object({
  /** What happened, semantically. Immutable once stored. */
  type: EventTypeSchema,
  /** Which entity's history this fact belongs to. */
  streamId: StreamIdSchema,
  /** Provenance — the Member / Identity that caused this fact ("who created me?"). */
  actor: z.string().min(1),
  /** Event-specific data. Immutable once stored. */
  payload: z.record(z.unknown()).default({}),
  /** Causation — the command / event id that directly caused this one. */
  causationId: z.string().optional(),
  /** Correlation — groups every event belonging to one logical flow (e.g. one Intent). */
  correlationId: z.string().optional(),
  /** Free-form, extensible metadata bag. */
  metadata: z.record(z.unknown()).default({}),
})
/** Output shape — `payload`/`metadata` are always present after parsing. */
export type NewEvent = z.infer<typeof NewEventSchema>
/** Input shape — `payload`/`metadata` may be omitted (defaults fill them). */
export type NewEventInput = z.input<typeof NewEventSchema>

/**
 * SealedEvent — a NewEvent that has been assigned its identity, stream position
 * and time, and is ready to be written. It still lacks `globalSeq`, which only
 * the store can assign (the log's monotonic write order).
 */
export const SealedEventSchema = NewEventSchema.extend({
  /** Tenant / isolation boundary (an Organization id). Assigned by the store. */
  tenant: z.string().min(1),
  /** The event's own globally-unique identity. */
  id: z.string().uuid(),
  /** Position within its stream: 1 for the first event, 2 for the next, … */
  version: z.number().int().positive(),
  /** Epoch-ms instant the fact was recorded. */
  recordedAt: z.number().int().nonnegative(),
})
export type SealedEvent = z.infer<typeof SealedEventSchema>

/**
 * StoredEvent — the immutable fact as it lives in the log, with the global order
 * the store assigned on write.
 */
export const StoredEventSchema = SealedEventSchema.extend({
  /** Monotonic order across the whole log; enables full deterministic replay. */
  globalSeq: z.number().int().positive(),
})
export type StoredEvent = z.infer<typeof StoredEventSchema>

/** Coordinates assigned before the write. `globalSeq` is intentionally not here. */
export interface SealParams {
  /** Tenant / isolation boundary (Organization id). */
  tenant: string
  version: number
  /** Injectable for deterministic tests; defaults to a random UUID. */
  id?: string
  /** Injectable for deterministic tests; defaults to now (epoch ms). */
  recordedAt?: number
}

/**
 * Seal a NewEvent into a SealedEvent by assigning identity, stream position and
 * time. Pure — id and clock are injectable so the whole thing is deterministic
 * under test. The store assigns `globalSeq` afterwards.
 */
export function sealEvent(input: NewEventInput, params: SealParams): SealedEvent {
  const parsed = NewEventSchema.parse(input)
  return SealedEventSchema.parse({
    ...parsed,
    tenant: params.tenant,
    id: params.id ?? randomUUID(),
    version: params.version,
    recordedAt: params.recordedAt ?? Date.now(),
  })
}
