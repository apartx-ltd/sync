import type Dexie from 'dexie'
import type { CollectionDef } from '../define'
import { withLock } from '../lock'
import { SyncError, type StreamKey, type ClientTransport } from '../protocol'
import { reconcileQuietly, SUSPECT_AGE, type ReconcileResult } from './reconcile'
import { timed } from '../timed'
import { rebase, type OutboxRow, type WriteDeps } from '../write/overlay'
import {
  ackedLimit,
  applyResponse,
  claimStreams,
  doubtedStreams,
  liveAcked,
  markDoubtsChecked,
  readStreams,
  sweepLapsed,
  type StreamState,
} from './store'

export interface RoundContext {
  db: Dexie
  defs: CollectionDef[]
  transport: ClientTransport
  clientId: string
  /** This instance's id for its leases on the streams it pulls. */
  tabId: string
  /** How long a lease keeps a stream live (ms). */
  scopeLease: number
  now(): number
  limit: number
  maxStreamsPerRequest: number
  isClosed(): boolean
  /** Reconcile one stream drained this round whose last reconciliation is older than this (ms); unset = never. */
  reconcileAfter?: number
  /** Every pull and digest request rejects with `internal` after this many ms; unset = no limit. */
  requestTimeout?: number
  /** The write path: server data is applied under the queued mutations, acknowledged ones leave the queue. */
  write?: WriteDeps
}

export type RoundError = { key: StreamKey; code: string; message: string }

const MAX_REQUESTS = 1000

/**
 * Pulls every stream in `keys` until none has more, under a lock shared by all tabs on the database.
 * First, before any request, it stamps this tab's lease on them (a dirty one is reset), then settles
 * doubted docs of streams whose leases lapsed. With no streams but sent mutations queued, it sends one
 * pull without streams to learn `ackedThrough`, so those mutations still leave the queue.
 * Applied pages stay applied when the transport fails; the failure is rethrown. Once `isClosed()` is
 * true the round stops without writing. Once its own streams drained, the round pulls doubted streams of
 * other tabs as a guest (see `pullGuests`). With `reconcileAfter`, one drained stream (ripe suspects
 * first, then the stalest digest) is then reconciled, still under the lock, so local state matches
 * the server as of its checkpoint. A round stops after 1000 requests: `more` is then true, and the
 * next round continues from the stored checkpoints.
 */
export function runRound(
  ctx: RoundContext,
  keys: StreamKey[],
): Promise<{ errors: RoundError[]; reset?: boolean; more?: boolean }> {
  return withLock(`apartx-sync:${ctx.db.name}:round`, async () => {
    const errors: RoundError[] = []
    const drained: StreamKey[] = []
    /** The ack of the pull without streams (no stream to pull, sent mutations queued). */
    let ackedThrough: number | undefined
    /** Some response came back: the queue may shrink. */
    let answered = false
    if (ctx.isClosed()) return { errors }
    const clock = { now: ctx.now(), lease: ctx.scopeLease }
    await claimStreams(ctx.db, keys, ctx.tabId, clock)
    await sweepLapsed(ctx.db, clock, ctx.write)
    // No stream to pull, yet sent mutations wait for their ack: one pull without streams learns `ackedThrough`.
    if (keys.length === 0 && ctx.write && (await ctx.db.table('_outbox').filter((row: OutboxRow) => row.sent === true).count()) > 0) {
      const response = await timed(ctx.transport.pull({ clientId: ctx.clientId, limit: ctx.limit, streams: [] }), ctx.requestTimeout)
      if (ctx.isClosed()) return { errors }
      ackedThrough = response.ackedThrough
      answered = true
    }
    /**
     * Pages `streams` until none has more, on the request budget `budget`: per-stream errors go to
     * `failed`, drained streams to `done`. Returns 'closed' once `isClosed()` (nothing written after it),
     * 'more' when the budget ran out on a backlog; throws on a transport failure or a looping server.
     */
    const pullAll: PullAll = async (streams, failed, done, budget) => {
      let pending = streams
      while (pending.length > 0) {
        const empty: StreamKey[] = []
        const fed: StreamKey[] = []
        for (let i = 0; i < pending.length; i += ctx.maxStreamsPerRequest) {
          if (ctx.isClosed()) return 'closed'
          const batch = pending.slice(i, i + ctx.maxStreamsPerRequest)
          const states = await readStreams(ctx.db, batch)
          if (ctx.isClosed()) return 'closed'
          if (++budget.used > budget.max) {
            // No checkpoint moved in the last hundred requests: the server is looping. Otherwise this is
            // just a big backlog; the pages are applied, and the caller runs another round to go on from here.
            if (budget.used - budget.movedAt > 100) throw new SyncError('bad_request', 'pull round did not converge')
            return 'more'
          }
          const response = await timed(
            ctx.transport.pull({
              clientId: ctx.clientId,
              limit: ctx.limit,
              streams: states.map((s) => ({ collection: s.collection, scope: s.scope, checkpoint: s.checkpoint })),
            }),
            ctx.requestTimeout,
          )
          if (ctx.isClosed()) return 'closed'
          if (response.streams.length !== batch.length) {
            throw new SyncError('bad_request', `expected ${batch.length} streams in the response, got ${response.streams.length}`)
          }
          answered = true
          // The page holds the effect of every mutation of this client up to its ack and of none above it: the
          // server answers `busy` while one runs (or keeps finishing) and re-reads when one finished during the query. A stream that
          // drains here holds them all, up to `ackCap` when it paged on from an earlier read (a lagged source).
          await applyResponse(
            ctx.db,
            batch.map((key, j) => ({ key, response: response.streams[j], gen: states[j].gen })),
            ctx.defs,
            { now: ctx.now(), lease: ctx.scopeLease, tabId: ctx.tabId, ackedThrough: response.ackedThrough },
            ctx.write,
          )
          batch.forEach((key, j) => {
            const stream = response.streams[j]
            if (stream.error) {
              failed.push({ key, code: stream.error.code, message: stream.error.message })
              return
            }
            if (!stream.hasMore) {
              done.push(key)
              return
            }
            if (JSON.stringify(stream.checkpoint) !== JSON.stringify(states[j].checkpoint)) budget.movedAt = budget.used
            if (stream.changes.length === 0) empty.push(key)
            if (stream.changes.length > 0) fed.push(key)
          })
        }
        // Streams that got nothing (the server ran out of budget before them) go first next time.
        pending = [...empty, ...fed]
      }
      return undefined
    }
    const stop = await pullAll(keys, errors, drained, { max: MAX_REQUESTS, used: 0, movedAt: 0 })
    if (stop === 'closed') return { errors }
    if (stop === 'more') return { errors, more: true }
    await pullGuests(ctx, keys, pullAll)
    if (ctx.isClosed()) return { errors }
    // The round drained: acknowledged mutations leave the queue once every live stream caught up with them;
    // with no live stream, the ack of the pull without streams.
    if (ctx.write && answered) {
      const clock = { now: ctx.now(), lease: ctx.scopeLease }
      const fallback = ackedThrough ?? (((await ctx.db.table('_meta').get('acked'))?.value as number | undefined) ?? 0)
      await ctx.db.table('_meta').put({ key: 'acked', value: await ackedLimit(ctx.db, clock, fallback) })
      await rebase(ctx.write, {
        ackedThrough: () => ackedLimit(ctx.db, clock, fallback),
        limit: () => liveAcked(ctx.db, clock),
      })
    }
    if (ctx.reconcileAfter === undefined) return { errors }
    const result = await reconcileStalest(ctx, drained, ctx.reconcileAfter)
    return { errors, reset: result === 'reset' }
  })
}

/** At most this many streams are pulled as a guest in one round; the rest wait for the next. */
const MAX_GUESTS = 20
/** Requests guest pulls may make in one round, apart from the budget of the round's own streams. */
const MAX_GUEST_REQUESTS = 50

type Budget = { max: number; used: number; movedAt: number }
type PullAll = (streams: StreamKey[], failed: RoundError[], done: StreamKey[], budget: Budget) => Promise<'closed' | 'more' | undefined>

/** Guest failures already warned about, per database: `collection|scope` and the kind (error code or 'transport'). */
const warnedGuests = new WeakMap<Dexie, Set<string>>()

/**
 * Guest pulls: streams another tab leases that got a doubt (a doc this tab saw leave also sits there)
 * are drained once from their stored checkpoint, without taking a lease, so the doubt resolves in this
 * round: a delivered `deleted` drops the membership, a delivered doc lifts the doubt. A stream that
 * drained is marked checked and not pulled as a guest again until a new doubt. Guests have their own
 * budget of 50 requests per round. Failures of a guest (its error, a transport failure, the budget
 * running out) are left for the next round: they neither reject the round nor appear among its errors.
 * An error or a transport failure is warned about once per stream and kind, until the stream drains.
 */
async function pullGuests(ctx: RoundContext, own: StreamKey[], pullAll: PullAll): Promise<void> {
  const clock = { now: ctx.now(), lease: ctx.scopeLease }
  const guests = await doubtedStreams(ctx.db, clock, own, MAX_GUESTS, ctx.defs.map((d) => d.name))
  if (guests.length === 0) return
  const done: StreamKey[] = []
  const failed: RoundError[] = []
  let warned = warnedGuests.get(ctx.db)
  if (!warned) warnedGuests.set(ctx.db, (warned = new Set()))
  const name = (k: StreamKey) => `${k.collection}|${k.scope ?? 'none'}`
  const warn = (k: StreamKey, kind: string, message: string) => {
    const id = `${name(k)}\n${kind}`
    if (warned.has(id)) return
    warned.add(id)
    console.warn(`@apartx/sync: guest pull of "${name(k)}" failed: ${message}`)
  }
  try {
    await pullAll(guests, failed, done, { max: MAX_GUEST_REQUESTS, used: 0, movedAt: 0 })
  } catch (e) {
    // Left for the next round, like a guest's own error.
    const message = e instanceof Error ? e.message : String(e)
    const settled = new Set([...done, ...failed.map((f) => f.key)].map(name))
    for (const k of guests) if (!settled.has(name(k))) warn(k, 'transport', message)
  }
  for (const f of failed) warn(f.key, f.code, f.message)
  for (const k of done) for (const id of [...warned]) if (id.startsWith(`${name(k)}\n`)) warned.delete(id)
  if (ctx.isClosed() || done.length === 0) return
  await markDoubtsChecked(ctx.db, done)
}

const oldest = (states: StreamState[], at: (s: StreamState) => number): StreamState | undefined =>
  states.reduce<StreamState | undefined>((a, b) => (a && at(a) <= at(b) ? a : b), undefined)

/** Reconciles one stream: ripe suspects to confirm first, otherwise the stalest digest. */
async function reconcileStalest(ctx: RoundContext, keys: StreamKey[], after: number): Promise<ReconcileResult | 'failed' | undefined> {
  const now = Date.now()
  const pulled = (await readStreams(ctx.db, keys)).filter((s) => s.lastPulledAt !== null)
  const ripe = pulled.filter((s) => s.suspects?.length && now - (s.suspectsAt ?? 0) >= SUSPECT_AGE)
  const stale = pulled.filter((s) => now - (s.lastDigestAt ?? 0) > after)
  const pick = oldest(ripe, (s) => s.suspectsAt ?? 0) ?? oldest(stale, (s) => s.lastDigestAt ?? 0)
  if (!pick) return undefined
  return reconcileQuietly(ctx, { collection: pick.collection, scope: pick.scope })
}
