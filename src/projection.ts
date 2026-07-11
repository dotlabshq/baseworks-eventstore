import type { StoredEvent } from './event.js'
import type { EventStoreRepo } from './repo/events.js'

/**
 * A Projector folds a sequence of events into a derived state value.
 *
 * Meta-Model §11 — "State Is Derived": current state is not primary data, it is
 * the interpretation of historical events. A projection makes that concrete: a
 * pure reducer (`apply`) run over events in order, starting from `init()`.
 */
export interface Projector<S> {
  /** The initial state, before any event is applied. */
  init: () => S
  /** Fold one event into the state. MUST be pure (no I/O, no input mutation). */
  apply: (state: S, event: StoredEvent) => S
}

/**
 * Fold events into a single state value. Pure and deterministic: the same events
 * in the same order always produce the same state — which is exactly why the
 * log's global order matters (see `globalSeq`).
 *
 * `from` lets a projection continue *incrementally* from a previously-computed
 * state by folding only newly-arrived events onto it.
 */
export function fold<S>(projector: Projector<S>, events: StoredEvent[], from?: S): S {
  let state = from ?? projector.init()
  for (const event of events) {
    state = projector.apply(state, event)
  }
  return state
}

/**
 * Rebuild one aggregate's current state by folding its full stream, in version
 * order. Use for a single entity (e.g. the current state of one Mission).
 */
export async function rebuildStream<S>(
  repo: EventStoreRepo,
  projector: Projector<S>,
  tenant: string,
  streamId: string,
): Promise<S> {
  const events = await repo.readStream(tenant, streamId)
  return fold(projector, events)
}

/**
 * Rebuild a read model that spans many streams by folding a tenant's whole log
 * in global write order (`globalSeq`). Use for cross-entity views (e.g. every
 * active Mission in the tenant). Pass `fromGlobalSeq` to catch up incrementally.
 */
export async function rebuildAll<S>(
  repo: EventStoreRepo,
  projector: Projector<S>,
  tenant: string,
  opts: { fromGlobalSeq?: number } = {},
): Promise<S> {
  const events = await repo.readAll(tenant, opts)
  return fold(projector, events)
}
