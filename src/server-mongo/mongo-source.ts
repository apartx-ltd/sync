import { createHash } from 'node:crypto'
import type { Collection, Document, Filter } from 'mongodb'
import { SyncError, type Change, type Doc } from '../protocol'
import type { Source } from '../server/index'
import type { RemovalCursor, Removals } from './removals'
import type { TrackedTarget } from './tracked'

export interface MongoSourceOptions<Ctx extends object, T extends Doc> {
  collection: Collection<any>
  /** Field holding the access value of a doc; a doc is visible when it is one of `access(ctx)`. */
  accessField?: string
  access?(ctx: Ctx): string[] | Promise<string[]>
  /** Maps a scope string to a filter; throws `SyncError('invalid_scope')` for an unknown one. */
  scope?(scope: string): Filter<Document>
  filter?: Filter<Document> | ((ctx: Ctx, scope: string | null) => Filter<Document> | Promise<Filter<Document>>)
  /** Changes whenever what `ctx` may see changes; required with a filter function and no `access`. */
  accessVersion?(ctx: Ctx): string | Promise<string>
  /** A MongoDB projection of plain 0/1 values (no operators); `_id` is always kept. */
  fields?: Document
  /** Fields put in front of the required index, e.g. the fields a filter function matches on by equality. */
  indexKeys?: Document
  /** Adds data to live docs, a page at a time; must return the same docs in the same order. */
  enrich?(docs: T[], ctx: Ctx): T[] | Promise<T[]>
  /**
   * Default `'updatedAt'`. Every doc must carry it as a Date (`tracked()` writes stamp it); a pulled doc
   * without one is an error, so existing data needs a backfill.
   */
  updatedAt?: string
  /** Soft removal: a doc whose field is set (not null) is sent as deleted. Unset — no soft removal. */
  removedAt?: string
  /** Fields that decide which scope a doc is in; changing one is logged like a removal. Default `[]`. */
  membershipFields?: string[]
  removals?: Removals
  /**
   * How far behind now the checkpoint stays, to catch writes committed late. Default 10000. Must exceed the
   * largest clock skew between app servers plus the longest delay from stamping to commit; it applies to both
   * `updatedAt` and the removal log's `at`.
   */
  lagMs?: number
  now?(): number
}

export type MongoSource<Ctx extends object, T extends Doc = Doc> = Source<Ctx> &
  TrackedTarget & {
    ids(ctx: Ctx, req: { scope: string | null; memo?: object }): AsyncIterable<string>
    /** Indexes the pull query needs on the collection. */
    requiredIndexes(): Document[]
  }

type Checkpoint = { t: number; id: string; r: RemovalCursor; a: string }

const MAX_ID = 'ffffffffffffffffffffffff'
const DAY = 86400_000
const REMOVALS_PER_PULL = 1000

/** Largest time value a Date can hold. */
const MAX_TIME = 8.64e15

const isTime = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v) && Math.abs(v) <= MAX_TIME
const isObject = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v)

/** The checkpoint comes from the client: anything but the exact shape is `'invalid'`. */
function parseCheckpoint(v: unknown): Checkpoint | null | 'invalid' {
  if (v === null || v === undefined) return null
  const ok =
    isObject(v) &&
    isTime(v.t) &&
    typeof v.id === 'string' &&
    typeof v.a === 'string' &&
    isObject(v.r) &&
    isTime(v.r.at) &&
    typeof v.r.id === 'string' &&
    /^[0-9a-f]{24}$/.test(v.r.id)
  if (!ok) return 'invalid'
  return v as Checkpoint
}

/** Internal queries use string `_id`s, which the driver's default `Document` typing rejects. */
type Query = Filter<any>

const and = (...filters: Query[]): Query => {
  const parts = filters.filter((f) => Object.keys(f).length > 0)
  return parts.length === 0 ? {} : { $and: parts }
}

/** Later of two (t, id) positions. */
const later = (a: { t: number; id: string }, b: { t: number; id: string }) =>
  b.t > a.t || (b.t === a.t && b.id > a.id) ? b : a

/**
 * The projection to read with: `fields` plus the bookkeeping fields, and which of those
 * the caller's projection would have dropped (they are stripped before sending).
 */
function readProjection(fields: Document | undefined, extra: string[]) {
  if (!fields) return { projection: undefined, hidden: [] as string[] }
  if (Object.values(fields).some((v) => typeof v !== 'number')) throw new Error('mongoSource: fields values must be 0 or 1')
  const projection: Document = { ...fields }
  delete projection._id
  const inclusion = Object.values(projection).some((v) => v !== 0)
  const hidden: string[] = []
  for (const f of extra) {
    const dropped = inclusion ? !fields[f] : fields[f] === 0
    if (dropped) hidden.push(f)
    if (inclusion) projection[f] = 1
    if (!inclusion) delete projection[f]
  }
  return { projection, hidden }
}

/**
 * A `Source` over a MongoDB collection, paged by (`updatedAt`, `_id`) with a removal log for deletes.
 * Create `requiredIndexes()` on the collection.
 *
 * The removal log is kept per access value, so a `deleted` id never leaves the caller's access values:
 * `access` must be the visibility boundary. A narrowing `filter` will reveal the ids (not the contents) of
 * docs removed within the same access value, and sibling scopes receive harmless deletes for ids they never
 * had. With a filter function instead of `access` there are no removal events at all: deletions surface only
 * through the client's reconciliation (`reconcileAfter`). With more than about 200 access values per caller MongoDB stops
 * merging the per-value index ranges and falls back to a blocking in-memory sort.
 */
export function mongoSource<Ctx extends object, T extends Doc>(o: MongoSourceOptions<Ctx, T>): MongoSource<Ctx, T> {
  const byAccess = !!o.accessField && !!o.access
  const byFilter = typeof o.filter === 'function' && !!o.accessVersion
  if (!byAccess && !byFilter) throw new Error('mongoSource needs accessField + access, or a filter function + accessVersion')
  if (!!o.accessField !== !!o.access) throw new Error('mongoSource: accessField and access go together')

  const collection = o.collection
  const u = o.updatedAt ?? 'updatedAt'
  const lagMs = o.lagMs ?? 10_000
  const now = o.now ?? Date.now
  const { accessField, removedAt, removals } = o
  const { projection, hidden } = readProjection(o.fields, removedAt ? [u, removedAt] : [u])
  const alive: Query = removedAt ? { [removedAt]: null } : {}

  // Removal events older than the log keeps may be gone: a checkpoint behind them must start over.
  const resetAfterMs = ((removals?.ttlDays ?? 30) - 1) * DAY

  // `access(ctx)` once per server request (`memo`); a direct call without one is not cached.
  const accessCache = new WeakMap<object, Promise<string[]>>()
  const accessOf = (ctx: Ctx, memo?: object): Promise<string[]> => {
    if (!o.access) return Promise.resolve([])
    if (!memo) return Promise.resolve(o.access(ctx))
    let A = accessCache.get(memo)
    if (!A) {
      A = Promise.resolve(o.access(ctx))
      accessCache.set(memo, A)
    }
    return A
  }

  async function condition(ctx: Ctx, scope: string | null, A: string[]): Promise<Query> {
    if (scope !== null && !o.scope && typeof o.filter !== 'function') {
      throw new SyncError('invalid_scope', 'this collection has no scopes')
    }
    const extra = typeof o.filter === 'function' ? await o.filter(ctx, scope) : (o.filter ?? {})
    return and(
      accessField ? { [accessField]: { $in: A } } : {},
      scope !== null && o.scope ? o.scope(scope) : {},
      extra,
    )
  }

  /** Strictly after (t, id), written so the planner keeps the index order (an `$or` here forces a sort). */
  const after = (t: number, id: string): Query => ({
    [u]: { $gte: new Date(t) },
    $nor: [{ [u]: new Date(t), _id: { $lte: id } }],
  })

  const timeOf = (d: Document): number => {
    if (typeof d._id !== 'string') throw new Error(`${collection.collectionName}: _id must be a string, got ${String(d._id)}`)
    const v = d[u]
    if (!(v instanceof Date)) {
      throw new Error(`${collection.collectionName}/${d._id}: ${u} must be a Date (backfill required)`)
    }
    return v.getTime()
  }

  async function enriched(docs: T[], ctx: Ctx): Promise<T[]> {
    if (!o.enrich || docs.length === 0) return docs
    const out = await o.enrich(docs, ctx)
    const same = Array.isArray(out) && out.length === docs.length && out.every((d, i) => d?._id === docs[i]._id)
    if (!same) throw new Error('enrich must return the same docs in the same order')
    return out
  }

  return {
    options: {
      collection,
      accessField,
      updatedAt: u,
      membershipFields: o.membershipFields ?? [],
      removals,
      now,
    },

    requiredIndexes() {
      return [{ ...o.indexKeys, ...(accessField ? { [accessField]: 1 } : {}), [u]: 1, _id: 1 }]
    },

    async pull(ctx, { scope, checkpoint, limit, memo }) {
      const parsed = parseCheckpoint(checkpoint)
      if (parsed === 'invalid') return { changes: [], checkpoint: null, hasMore: true, reset: true }
      const cp = parsed
      const A = await accessOf(ctx, memo)
      const cond = await condition(ctx, scope, A)
      const a = o.accessVersion
        ? await o.accessVersion(ctx)
        : createHash('sha1').update([...new Set(A)].sort().join('\n')).digest('hex').slice(0, 16)
      const at = now()
      const horizon = at - lagMs
      if (cp && (cp.a !== a || cp.r.at < at - resetAfterMs)) {
        return { changes: [], checkpoint: null, hasMore: true, reset: true }
      }

      const docs = await collection
        .find(and(cond, cp ? after(cp.t, cp.id) : alive), projection ? { projection } : {})
        .sort({ [u]: 1, _id: 1 })
        .limit(limit + 1)
        .toArray()
      let hasMore = docs.length > limit
      const page = hasMore ? docs.slice(0, limit) : docs
      const times = page.map(timeOf)
      const lastTime = times.at(-1)

      // The checkpoint never passes the horizon: docs beyond it are sent now and again until it passes them.
      const prev = { t: cp?.t ?? 0, id: cp?.id ?? '' }
      let pos = prev
      if (lastTime !== undefined && lastTime <= horizon) pos = { t: lastTime, id: page[page.length - 1]._id }
      if (lastTime !== undefined && lastTime > horizon) {
        pos = later({ t: horizon, id: '' }, prev)
        hasMore = false
      }

      const isRemoved = (d: Document) => !!removedAt && d[removedAt] !== null && d[removedAt] !== undefined
      const live = await enriched(
        page.filter((d) => !isRemoved(d)).map((d) => {
          for (const f of hidden) delete d[f]
          return d as T
        }),
        ctx,
      )
      const liveById = new Map(live.map((d) => [String(d._id), d]))
      const changes: Change[] = page.map((d) =>
        isRemoved(d) ? { id: String(d._id), deleted: true } : { id: String(d._id), doc: liveById.get(String(d._id))! },
      )

      let r: RemovalCursor = cp?.r ?? { at: horizon, id: MAX_ID }
      if (!hasMore && removals && accessField) {
        const ev = await removals.read(collection.collectionName, A, { after: r, untilMs: horizon, limit: REMOVALS_PER_PULL })
        r = ev.next ?? r
        hasMore = ev.more
        const sent = new Set(changes.map((c) => c.id))
        const ids = ev.ids.filter((id) => !sent.has(id))
        if (ids.length > 0) {
          const visible = await collection
            .find(and({ _id: { $in: ids } }, cond, alive), { projection: { _id: 1 } })
            .toArray()
          const still = new Set(visible.map((d) => String(d._id)))
          for (const id of ids) if (!still.has(id)) changes.push({ id, deleted: true })
        }
      }
      if (!hasMore && !(removals && accessField) && horizon > r.at) r = { at: horizon, id: MAX_ID }

      return { changes, checkpoint: { t: pos.t, id: pos.id, r, a }, hasMore }
    },

    async *ids(ctx, { scope, memo }) {
      const cond = await condition(ctx, scope, await accessOf(ctx, memo))
      for await (const d of collection.find(and(cond, alive), { projection: { _id: 1 } })) yield String(d._id)
    },
  }
}
