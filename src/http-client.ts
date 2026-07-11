import { ConcurrencyError, type AppendResult, type EventStoreRepo } from './repo/events.js'
import type { NewEventInput, StoredEvent } from './event.js'

/**
 * HTTP client that implements the exact `EventStoreRepo` interface by talking to
 * an `eventstore-service` over HTTP. Because it satisfies the same interface, any
 * domain code (commands, projections) works unchanged whether the store is
 * in-process or remote.
 */
export function createEventStoreHttpClient(baseUrl: string): EventStoreRepo {
  const base = baseUrl.replace(/\/$/, '')
  const enc = encodeURIComponent

  async function getJson<T>(path: string, tenant: string): Promise<T> {
    const res = await fetch(`${base}${path}`, {
      headers: {
        'X-Tenant-ID': tenant,
      },
    })
    if (!res.ok) {
      throw new Error(`eventstore GET ${path} failed: ${res.status} ${res.statusText}`)
    }
    return res.json() as Promise<T>
  }

  return {
    async streamVersion(tenant, streamId) {
      const d = await getJson<{ version: number }>(
        `/v1/streams/${enc(streamId)}/version`,
        tenant,
      )
      return d.version
    },

    async append(tenant, streamId, expectedVersion, newEvents: NewEventInput[]) {
      const res = await fetch(`${base}/v1/streams/${enc(streamId)}`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'X-Tenant-ID': tenant,
        },
        body: JSON.stringify({ expectedVersion, events: newEvents }),
      })
      if (res.status === 409) {
        const d = (await res.json().catch(() => ({}))) as { actual?: number }
        throw new ConcurrencyError(tenant, streamId, expectedVersion, d.actual ?? -1)
      }
      if (!res.ok) {
        throw new Error(`eventstore append failed: ${res.status} ${await res.text().catch(() => '')}`)
      }
      return (await res.json()) as AppendResult
    },

    readStream(tenant, streamId, opts = {}) {
      const q = opts.fromVersion ? `?fromVersion=${opts.fromVersion}` : ''
      return getJson<StoredEvent[]>(`/v1/streams/${enc(streamId)}${q}`, tenant)
    },

    readByCorrelation(tenant, correlationId) {
      return getJson<StoredEvent[]>(`/v1/events/by-correlation/${enc(correlationId)}`, tenant)
    },

    readAll(tenant, opts = {}) {
      const q = opts.fromGlobalSeq ? `?fromGlobalSeq=${opts.fromGlobalSeq}` : ''
      return getJson<StoredEvent[]>(`/v1/events${q}`, tenant)
    },
  }
}
