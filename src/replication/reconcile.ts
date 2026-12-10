import type Dexie from 'dexie'
import { bucketOf, digestIds } from '../digest'
import type { BucketDigest, StreamKey, Transport } from '../protocol'
import { dropMembers, markReset, memberIds, touchDigest } from './store'

export type ReconcileResult = 'match' | 'swept' | 'reset' | 'skipped'

const same = (a?: BucketDigest, b?: BucketDigest) => a?.count === b?.count && a?.hash === b?.hash

/**
 * Compares the stream's local membership with the server's id set by digest and repairs drift:
 * local ids the server no longer has are dropped; ids missing locally mark the stream for a full
 * re-pull. Takes no lock: the caller holds the round lock.
 */
export async function reconcileStream(ctx: { db: Dexie; transport: Transport }, key: StreamKey): Promise<ReconcileResult> {
  const digest = ctx.transport.digest?.bind(ctx.transport)
  if (!digest) return 'skipped'
  const local = await memberIds(ctx.db, key)
  const mine = digestIds(local)
  const stream = { collection: key.collection, scope: key.scope }

  const { total } = await digest({ ...stream, want: 'total' })
  if (same(total, mine.total)) {
    await touchDigest(ctx.db, key, Date.now())
    return 'match'
  }

  const { buckets = {} } = await digest({ ...stream, want: 'buckets' })
  const keys = [...new Set([...Object.keys(buckets), ...Object.keys(mine.buckets)])]
  const mismatched = keys.filter((b) => !same(buckets[b], mine.buckets[b])).sort()
  const suspect = new Set(mismatched)
  const { ids = {} } = await digest({ ...stream, want: { ids: mismatched } })
  const theirs = new Set(mismatched.flatMap((b) => ids[b] ?? []))
  const ours = new Set(local)

  const ghosts = local.filter((id) => suspect.has(bucketOf(id)) && !theirs.has(id))
  if (ghosts.length > 0) await dropMembers(ctx.db, key, ghosts)
  if ([...theirs].some((id) => !ours.has(id))) {
    await markReset(ctx.db, key)
    return 'reset'
  }
  await touchDigest(ctx.db, key, Date.now())
  return 'swept'
}

/** Reconciles and reports a failure as a warning: reconciliation never fails its caller. */
export async function reconcileQuietly(ctx: { db: Dexie; transport: Transport }, key: StreamKey): Promise<void> {
  try {
    await reconcileStream(ctx, key)
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    console.warn(`@apartx/sync: reconciliation of "${key.collection}" (scope ${key.scope ?? 'none'}) failed: ${message}`)
  }
}
