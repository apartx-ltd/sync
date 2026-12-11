import type Dexie from 'dexie'
import { bucketOf, digestIds } from '../digest'
import { SyncError, type BucketDigest, type DigestRequest, type DigestResponse, type StreamKey, type Transport } from '../protocol'
import type { WriteDeps } from '../write/overlay'
import { dropMembers, markReset, markSuspects, memberIds, readStreams, touchDigest } from './store'

export type ReconcileResult = 'match' | 'swept' | 'suspect' | 'reset' | 'skipped'

/**
 * What reconciliation needs; `requestTimeout` (ms) bounds every digest request; `now`, `scopeLease` and
 * `tabId` decide which streams are live (and which this tab syncs) when a dropped ghost was shared.
 */
export type ReconcileContext = {
  db: Dexie
  transport: Transport
  requestTimeout?: number
  now(): number
  scopeLease: number
  tabId: string
  /** The write path: dropped ghosts are removed under the queued mutations. */
  write?: WriteDeps
}

/** Rejects with `SyncError('internal', 'request timed out')` when `request` takes longer than `ms`. */
export function timed<T>(request: Promise<T>, ms: number | undefined): Promise<T> {
  if (ms === undefined) return request
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new SyncError('internal', 'request timed out')), ms)
  })
  request.catch(() => {}) // a late rejection after the timeout must not be unhandled
  return Promise.race([request, timeout]).finally(() => clearTimeout(timer))
}

/** How old suspects must be before a reconciliation that sees them again resets the stream. */
export const SUSPECT_AGE = 30_000

const same = (a?: BucketDigest, b?: BucketDigest) => a?.count === b?.count && a?.hash === b?.hash

/**
 * Compares the stream's local membership with the server's id set by digest and repairs drift.
 * Local ids the server no longer has are dropped. Server ids missing locally may only be newer than
 * the stream's checkpoint, so in `'confirm'` mode they become suspects first and the stream is reset
 * only when a reconciliation at least `SUSPECT_AGE` later still misses one of them; `'immediate'`
 * resets at once. Takes no lock: the caller holds the round lock.
 */
export async function reconcileStream(
  ctx: ReconcileContext,
  key: StreamKey,
  mode: 'confirm' | 'immediate' = 'confirm',
): Promise<ReconcileResult> {
  const transport = ctx.transport
  if (!transport.digest) return 'skipped'
  const digest = (want: DigestRequest['want']): Promise<DigestResponse> =>
    timed(transport.digest!({ collection: key.collection, scope: key.scope, want }), ctx.requestTimeout)
  const local = await memberIds(ctx.db, key)
  const mine = digestIds(local)

  let total: BucketDigest
  try {
    total = (await digest('total')).total
  } catch (error) {
    if (!(error instanceof SyncError) || error.code !== 'not_available') throw error
    await touchDigest(ctx.db, key, Date.now())
    return 'skipped'
  }
  if (same(total, mine.total)) return clean(ctx.db, key, 'match')

  const { buckets = {} } = await digest('buckets')
  const keys = [...new Set([...Object.keys(buckets), ...Object.keys(mine.buckets)])]
  const mismatched = keys.filter((b) => !same(buckets[b], mine.buckets[b])).sort()
  if (mismatched.length === 0) return clean(ctx.db, key, 'match')
  const { ids = {} } = await digest({ ids: mismatched })
  const suspect = new Set(mismatched)
  const theirs = new Set(mismatched.flatMap((b) => ids[b] ?? []))
  const ours = new Set(local)

  const ghosts = local.filter((id) => suspect.has(bucketOf(id)) && !theirs.has(id))
  if (ghosts.length > 0) {
    await dropMembers(ctx.db, key, ghosts, { now: ctx.now(), lease: ctx.scopeLease, tabId: ctx.tabId }, ctx.write)
  }
  const missing = [...theirs].filter((id) => !ours.has(id))
  if (missing.length === 0) return clean(ctx.db, key, 'swept')
  if (mode === 'immediate') return reset(ctx.db, key)

  const now = Date.now()
  const [state] = await readStreams(ctx.db, [key])
  const previous = new Set(state.suspects ?? [])
  const ripe = state.suspectsAt !== undefined && now - state.suspectsAt >= SUSPECT_AGE
  if (ripe && missing.some((id) => previous.has(id))) return reset(ctx.db, key)
  // Young suspects stay as they are, so their age keeps counting toward confirmation.
  if (previous.size > 0 && !ripe) return 'suspect'
  await markSuspects(ctx.db, key, missing, now)
  return 'suspect'
}

async function clean(db: Dexie, key: StreamKey, result: 'match' | 'swept'): Promise<ReconcileResult> {
  await touchDigest(db, key, Date.now())
  return result
}

async function reset(db: Dexie, key: StreamKey): Promise<ReconcileResult> {
  await markReset(db, key)
  return 'reset'
}

/** Reconciles and reports a failure as a warning: reconciliation never fails its caller. */
export async function reconcileQuietly(
  ctx: ReconcileContext,
  key: StreamKey,
  mode: 'confirm' | 'immediate' = 'confirm',
): Promise<ReconcileResult | 'failed'> {
  try {
    return await reconcileStream(ctx, key, mode)
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    console.warn(`@apartx/sync: reconciliation of "${key.collection}" (scope ${key.scope ?? 'none'}) failed: ${message}`)
    return 'failed'
  }
}
