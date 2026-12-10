import type Dexie from 'dexie'
import type { CollectionDef } from '../define'
import { withLock } from '../lock'
import { SyncError, type StreamKey, type Transport } from '../protocol'
import { reconcileQuietly } from './reconcile'
import { applyResponse, readStreams } from './store'

export interface RoundContext {
  db: Dexie
  defs: CollectionDef[]
  transport: Transport
  clientId: string
  limit: number
  maxStreamsPerRequest: number
  isClosed(): boolean
  /** Reconcile one stream drained this round whose last reconciliation is older than this (ms); unset = never. */
  reconcileAfter?: number
}

export type RoundError = { key: StreamKey; code: string; message: string }

const MAX_REQUESTS = 1000

/**
 * Pulls every stream in `keys` until none has more, under a lock shared by all tabs on the database.
 * Applied pages stay applied when the transport fails; the failure is rethrown. Once `isClosed()` is
 * true the round stops without writing. With `reconcileAfter`, the stalest drained stream is then
 * reconciled, still under the lock, so local state matches the server as of its checkpoint.
 */
export function runRound(ctx: RoundContext, keys: StreamKey[]): Promise<{ errors: RoundError[] }> {
  return withLock(`apartx-sync:${ctx.db.name}:round`, async () => {
    const errors: RoundError[] = []
    const drained: StreamKey[] = []
    let pending = keys
    let requests = 0
    while (pending.length > 0) {
      const empty: StreamKey[] = []
      const fed: StreamKey[] = []
      for (let i = 0; i < pending.length; i += ctx.maxStreamsPerRequest) {
        if (ctx.isClosed()) return { errors }
        const batch = pending.slice(i, i + ctx.maxStreamsPerRequest)
        const states = await readStreams(ctx.db, batch)
        if (ctx.isClosed()) return { errors }
        if (++requests > MAX_REQUESTS) throw new SyncError('bad_request', 'pull round did not converge')
        const response = await ctx.transport.pull({
          clientId: ctx.clientId,
          limit: ctx.limit,
          streams: states.map((s) => ({ collection: s.collection, scope: s.scope, checkpoint: s.checkpoint })),
        })
        if (ctx.isClosed()) return { errors }
        if (response.streams.length !== batch.length) {
          throw new SyncError('bad_request', `expected ${batch.length} streams in the response, got ${response.streams.length}`)
        }
        await applyResponse(
          ctx.db,
          batch.map((key, j) => ({ key, response: response.streams[j], gen: states[j].gen })),
          ctx.defs,
        )
        batch.forEach((key, j) => {
          const stream = response.streams[j]
          if (stream.error) {
            errors.push({ key, code: stream.error.code, message: stream.error.message })
            return
          }
          if (!stream.hasMore) {
            drained.push(key)
            return
          }
          if (stream.changes.length === 0) empty.push(key)
          if (stream.changes.length > 0) fed.push(key)
        })
      }
      // Streams that got nothing (the server ran out of budget before them) go first next time.
      pending = [...empty, ...fed]
    }
    if (ctx.reconcileAfter !== undefined && !ctx.isClosed()) await reconcileStalest(ctx, drained, ctx.reconcileAfter)
    return { errors }
  })
}

async function reconcileStalest(ctx: RoundContext, keys: StreamKey[], after: number): Promise<void> {
  const now = Date.now()
  const stale = (await readStreams(ctx.db, keys)).filter(
    (s) => s.lastPulledAt !== null && now - (s.lastDigestAt ?? 0) > after,
  )
  if (stale.length === 0) return
  const stalest = stale.reduce((a, b) => ((b.lastDigestAt ?? 0) < (a.lastDigestAt ?? 0) ? b : a))
  await reconcileQuietly(ctx, { collection: stalest.collection, scope: stalest.scope })
}
