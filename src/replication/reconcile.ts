import type Dexie from 'dexie'
import { bucketOf, digestIds } from '../digest'
import {
  SyncError,
  type BucketDigest,
  type ClientTransport,
  type DigestId,
  type DigestRequest,
  type DigestResponse,
  type StreamKey,
} from '../protocol'
import { timed } from '../timed'
import type { WriteDeps } from '../write/overlay'
import { dropMembers, markReset, markSuspects, memberDigestIds, readStreams, touchDigest } from './store'

export type ReconcileResult = 'match' | 'swept' | 'suspect' | 'reset' | 'skipped'

/**
 * What reconciliation needs; `requestTimeout` (ms) bounds every digest request; `now`, `scopeLease` and
 * `tabId` decide which streams are live (and which this tab syncs) when a dropped ghost was shared.
 */
export type ReconcileContext = {
  db: Dexie
  transport: ClientTransport
  requestTimeout?: number
  now(): number
  scopeLease: number
  tabId: string
  /** The write path: dropped ghosts are removed under the queued mutations. */
  write?: WriteDeps
}


/** How old suspects must be before a reconciliation that sees them again resets the stream. */
export const SUSPECT_AGE = 30_000

const same = (a?: BucketDigest, b?: BucketDigest) => a?.count === b?.count && a?.hash === b?.hash

/**
 * Compares the stream's local membership with the server's id set by digest and repairs drift. Both sides
 * digest (id, change number) where they have numbers, so a row held at an older number than the server's is
 * found like a missing id; the request carries the stream's checkpoint as the consistency token, so the
 * server's list is never older than the stream's last read.
 * Local ids the server no longer has are dropped. Server ids missing (or behind) locally may only be newer than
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
  // The stream's checkpoint, as it stands, is the consistency token: the server lists ids no older than it.
  const [{ checkpoint }] = await readStreams(ctx.db, [key])
  const token = checkpoint === null || checkpoint === undefined ? {} : { token: checkpoint }
  const digest = (want: DigestRequest['want']): Promise<DigestResponse> =>
    timed(transport.digest!({ collection: key.collection, scope: key.scope, want, ...token }), ctx.requestTimeout)
  const local = await memberDigestIds(ctx.db, key)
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
  const theirs = numbered(mismatched.flatMap((b) => ids[b] ?? []))
  const ours = numbered(local)

  const ghosts = [...ours.keys()].filter((id) => suspect.has(bucketOf(id)) && !theirs.has(id))
  if (ghosts.length > 0) {
    await dropMembers(ctx.db, key, ghosts, { now: ctx.now(), lease: ctx.scopeLease, tabId: ctx.tabId }, ctx.write)
  }
  // Behind the server: ids it has that the stream lacks, and rows held at a lower number than the server's (or at
  // none). Both may be newer than the stream's checkpoint, and a re-read of the stream repairs both. A row held
  // at a higher number than the server lists is left alone: re-reading cannot take a row back (rule 7).
  const missing = [...theirs]
    .filter(([id, n]) => {
      if (!ours.has(id)) return true
      const mine = ours.get(id)
      return n !== undefined && (mine === undefined || mine < n)
    })
    .map(([id]) => id)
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

/** Digest items by id, with their change number (undefined for a plain id). */
const numbered = (items: DigestId[]) =>
  new Map<string, number | undefined>(items.map((item) => (typeof item === 'string' ? [item, undefined] : [item.id, item.n])))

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
