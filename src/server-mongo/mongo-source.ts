import { createHash } from 'node:crypto'
import type { Collection, Document, Filter } from 'mongodb'
import { SyncError, SyncRejected, type Change, type Doc, type StreamResponse } from '../protocol'
import type { Source, SourceWrite } from '../server/index'
import { membershipMatch, MembershipFieldError } from './membership-match'
import { ACCESS_CHUNK, chunks, compareIds, isServerError, mergeSorted, missingHint } from './merge'
import type { Numbers } from './numbers'
import type { Removals } from './removals'

/** Time-based removal position of the 0.8 checkpoint; replaced in task 7 by the change-number cursor. */
interface TimeCursor {
  at: number
  id: string
  /** The change number of the event at `id`, so a page of the log follows the one before it. */
  n?: number
}
import { tracked, type TrackedTarget } from './tracked'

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
  /**
   * Access mode only. The fields after `accessField` in the index a first load reads in, each `1`, e.g.
   * `{ day: 1 }` when scopes are ranges of `day`. The snapshot index is `{ [accessField]: 1, ...snapshotIndex, _id: 1 }`.
   * Default `{}`; it must not name `_id`, `accessField`, `updatedAt` or `removedAt`. Every field named here
   * must be present on every synced doc and hold a string, a number or a Date there (not null, not an
   * array); docs may mix these types in one field and are read in index order (numbers, strings, Dates).
   * A snapshot page that meets anything else fails with an error naming the doc and the field.
   */
  snapshotIndex?: Document
  /** Adds data to live docs, a page at a time; must return the same docs in the same order. */
  enrich?(docs: T[], ctx: Ctx): T[] | Promise<T[]>
  /**
   * Default `'updatedAt'`. Every doc must carry it as a Date (`tracked()` writes stamp it); a pulled doc
   * without one is an error, so existing data needs a backfill.
   */
  updatedAt?: string
  /** Soft removal: a doc whose field is set (not null) is sent as deleted. Unset — no soft removal. */
  removedAt?: string
  /**
   * Fields that decide which scope a doc is in; changing one is logged like a removal. Default `[]`.
   * With `removals` in access mode every field `scope()` and `filter` read must be listed here (top-level
   * names; a path reads its root): a static filter that reads another fails at creation, a scope or filter
   * function result at the pull.
   */
  membershipFields?: string[]
  removals?: Removals
  /** The change numbers every tracked write of this collection takes. */
  numbers: Numbers
  /** The doc field holding the change number of the doc's last write; default `'_n'`. */
  numberField?: string
  /**
   * How far behind now the checkpoint stays, to catch writes committed late. Default 10000. Must exceed the
   * largest clock skew between app servers plus the longest delay from stamping to commit; it applies to both
   * `updatedAt` and the removal log's `at`. It delays nothing: a pull sends every doc and removal visible
   * now, and only the checkpoint a drained stream keeps stays this far behind, so the next round sends the
   * newer ones again.
   */
  lagMs?: number
  now?(): number
  /**
   * Enables the built-in CRUD mutations for this collection; without it the source accepts no writes.
   * Needs `accessField` + `access`: a source with a filter function and `writes` throws at construction, since
   * nothing would stop an update or insert from setting the fields its filter reads.
   * A write reaches only the caller's own docs: `{ _id, accessField ∈ access(ctx) }` (plus a static `filter`,
   * and with `removedAt` only live docs for update and remove). `allow` runs on the new doc for insert and on
   * the current doc for update and remove. Updates may not name `_id`, `accessField`, `updatedAt` or
   * `removedAt`, so an update cannot take a doc out of the caller's access; an insert must carry one of the
   * caller's access values. Writes go through `tracked()` (stamp `updatedAt`, log removals and scope moves);
   * `remove` sets `removedAt` when the source has one, deletes otherwise. A MongoDB server error of a write
   * (a bad value, a unique index) rejects it as `bad_request`, unless it is transient (then it is retried).
   */
  writes?: { allow(ctx: Ctx, op: 'insert' | 'update' | 'remove', doc: Document): boolean | Promise<boolean> }
}

export type MongoSource<Ctx extends object, T extends Doc = Doc> = Source<Ctx> &
  TrackedTarget & {
    ids(ctx: Ctx, req: { scope: string | null; memo?: object }): AsyncIterable<string>
    /** Indexes the pull query needs on the collection. */
    requiredIndexes(): Document[]
  }

/**
 * The incremental checkpoint. (`t`, `id`) and `r` are durable: they never pass the horizon (`now - lagMs`),
 * so a write committed late with an older stamp is still read by the next round. Within one round the pages
 * go on past the horizon from the volatile keysets `v` (docs) and `vr` (removal events), which a page that
 * ends the stream never returns: the next round starts again from the durable position. `va` is the ack
 * read before the page that first set a volatile keyset; pages read from them answer it as `ackCap`, since a
 * write finished after that read may carry a stamp before the keyset and is only read by the next round.
 */
type Checkpoint = {
  t: number
  id: string
  r: TimeCursor
  a: string
  v?: { t: number; id: string }
  vr?: TimeCursor
  va?: number
}

/** A snapshot index key value; in a checkpoint a Date travels as `{ $date: ms }`. */
type KeyValue = string | number | Date
/** Snapshot position `s` = [access value, ...snapshot field values, _id] of the last doc sent. */
type SnapshotCheckpoint = { s: KeyValue[]; t: number; r: TimeCursor; a: string }

const MAX_ID = 'ffffffffffffffffffffffff'
const DAY = 86400_000
const REMOVALS_PER_PULL = 1000

/** Largest time value a Date can hold. */
const MAX_TIME = 8.64e15

const isTime = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v) && Math.abs(v) <= MAX_TIME
const isObject = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v)

const isRemovalCursor = (v: unknown): v is TimeCursor =>
  isObject(v) &&
  isTime(v.at) &&
  typeof v.id === 'string' &&
  /^[0-9a-f]{24}$/.test(v.id) &&
  (v.n === undefined || (Number.isInteger(v.n) && (v.n as number) >= 0))

const kindOf = (v: unknown): 'string' | 'number' | 'Date' | null => {
  if (typeof v === 'string') return 'string'
  if (typeof v === 'number' && Number.isFinite(v)) return 'number'
  if (v instanceof Date && isTime(v.getTime())) return 'Date'
  return null
}

/** The `$type`s an index orders after a value of each key type, without arrays (they loosen the bounds). */
const LATER_TYPES = {
  number: ['string', 'object', 'binData', 'objectId', 'bool', 'date', 'timestamp', 'regex'],
  string: ['object', 'binData', 'objectId', 'bool', 'date', 'timestamp', 'regex'],
  Date: ['timestamp', 'regex'],
} as const

const encodeKey = (v: KeyValue) => (v instanceof Date ? { $date: v.getTime() } : v)

/** A key value from the client: a string, a finite number or exactly `{ $date: ms }`; anything else is `undefined`. */
function decodeKey(v: unknown): KeyValue | undefined {
  if (kindOf(v) === 'string' || kindOf(v) === 'number') return v as KeyValue
  if (!isObject(v) || Object.keys(v).length !== 1 || !isTime(v.$date)) return undefined
  return new Date(v.$date)
}

/**
 * The checkpoint comes from the client: anything but an exact shape is `'invalid'`. A snapshot checkpoint
 * (`s`, never `id`) needs `fields`, the snapshot index fields; without them only the incremental shape exists.
 */
function parseCheckpoint(v: unknown, fields: string[] | null): Checkpoint | SnapshotCheckpoint | null | 'invalid' {
  if (v === null || v === undefined) return null
  if (!isObject(v) || !isTime(v.t) || typeof v.a !== 'string' || !isRemovalCursor(v.r)) return 'invalid'
  if (!('s' in v)) {
    if (typeof v.id !== 'string') return 'invalid'
    if (v.v !== undefined && !(isObject(v.v) && isTime(v.v.t) && typeof v.v.id === 'string')) return 'invalid'
    if (v.vr !== undefined && !isRemovalCursor(v.vr)) return 'invalid'
    if (v.va !== undefined && !(Number.isSafeInteger(v.va) && (v.va as number) >= 0)) return 'invalid'
    return v as Checkpoint
  }
  const keys = Object.keys(v)
  if (!fields || keys.length !== 4 || !Array.isArray(v.s) || v.s.length !== fields.length + 2) return 'invalid'
  const [access, ...rest] = v.s as unknown[]
  const id = rest.pop()
  if (typeof access !== 'string' || typeof id !== 'string') return 'invalid'
  const values = rest.map(decodeKey)
  if (values.some((x) => x === undefined)) return 'invalid'
  return { s: [access, ...(values as KeyValue[]), id], t: v.t, r: v.r, a: v.a }
}

/** Internal queries use string `_id`s, which the driver's default `Document` typing rejects. */
type Query = Filter<any>

const and = (...filters: Query[]): Query => {
  const parts = filters.filter((f) => Object.keys(f).length > 0)
  return parts.length === 0 ? {} : { $and: parts }
}

/** Later of two removal cursors. */
const laterCursor = (a: TimeCursor, b: TimeCursor) => (b.at > a.at || (b.at === a.at && b.id > a.id) ? b : a)

/** Later of two (t, id) positions, ids in MongoDB's order. */
const later = (a: { t: number; id: string }, b: { t: number; id: string }) =>
  b.t > a.t || (b.t === a.t && compareIds(b.id, a.id) > 0) ? b : a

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

/** The fields of `snapshotIndex`, validated: plain top-level names, each `1`, not `_id` nor a `reserved` field. */
function snapshotFieldsOf(index: Document | undefined, reserved: string[]): string[] {
  if (index === undefined) return []
  if (!isObject(index)) throw new Error('mongoSource: snapshotIndex must be an object of fields')
  for (const [f, v] of Object.entries(index)) {
    if (v !== 1) throw new Error(`mongoSource: snapshotIndex.${f} must be 1 (ascending)`)
    if (f === '_id' || reserved.includes(f)) throw new Error(`mongoSource: snapshotIndex must not name ${f}`)
    if (f.includes('.') || f.startsWith('$')) throw new Error(`mongoSource: snapshotIndex field ${f} must be a top-level field`)
  }
  return Object.keys(index)
}

/**
 * A `Source` over a MongoDB collection, paged by (`updatedAt`, `_id`) with a removal log for deletes.
 * Create `requiredIndexes()` on the collection; access mode reads through them by hint, so a missing one fails
 * the pull.
 *
 * In access mode a stream starts with a snapshot: the first load (and the one after a reset) reads the scope
 * in snapshot index order (`accessField`, `snapshotIndex`, `_id`), with tight index bounds whatever the number
 * of access values. It then goes on with the incremental phase from the time the snapshot started. A filter
 * function source has no snapshot phase.
 *
 * The removal log is kept per access value, so a `deleted` id never leaves the caller's access values:
 * `access` must be the visibility boundary. Each event also keeps the doc's access and membership values,
 * and a stream reads only the events its scope and filter match on them. A filter the log cannot match
 * (`$expr`, `$where`, `$text`, a condition on `_id`) and events written by 0.3 are not narrowed: they reach
 * every scope of the access value, as before. With a filter function instead of `access` there are no removal
 * events at all: deletions surface only through the client's reconciliation (`reconcileAfter`). In the
 * incremental phase a long access list is read in chunks of `ACCESS_CHUNK` values, one query each in index
 * order, merged in the process: no in-memory sort whatever the number of access values.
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
  const numberField = o.numberField ?? '_n'
  // accessField leads the index; updatedAt and removedAt change on writes that must not move a doc in a snapshot
  const snapshotFields = byAccess
    ? snapshotFieldsOf(o.snapshotIndex, [accessField!, u, ...(removedAt ? [removedAt] : [])])
    : null
  if (!byAccess && o.snapshotIndex !== undefined) throw new Error('mongoSource: snapshotIndex needs accessField + access')
  const snapshotKey: Document | null = snapshotFields && {
    [accessField!]: 1,
    ...Object.fromEntries(snapshotFields.map((f) => [f, 1])),
    _id: 1,
  }
  const { projection, hidden } = readProjection(o.fields, [
    u,
    ...(removedAt ? [removedAt] : []),
    ...(snapshotFields ? [accessField!, ...snapshotFields] : []),
  ])
  const alive: Query = removedAt ? { [removedAt]: null } : {}

  // The removal log keeps the access and membership values of each event; a stream reads the events of its
  // scope only, so every field the scope and the filter read must be among them.
  const narrowed = byAccess && !!removals
  const logged = [accessField!, ...(o.membershipFields ?? [])]
  // A write logs the value of a top-level field; a path would never be captured.
  for (const f of o.membershipFields ?? []) {
    if (f.includes('.') || f.startsWith('$')) throw new Error(`mongoSource: membershipFields entry ${f} must be a top-level field`)
  }
  /** The scope condition as a removal log match and the root fields it reads; `null` reads the log unnarrowed. */
  const removalMatch = (cond: Query): { match: Query; roots: string[] } | null => {
    try {
      const m = membershipMatch(cond, logged)
      return m && Object.keys(m.match).length > 0 ? m : null
    } catch (e) {
      if (!(e instanceof MembershipFieldError)) throw e
      throw new Error(`${collection.collectionName}: scope or filter reads ${e.field}, add it to membershipFields`)
    }
  }
  if (narrowed && o.filter && typeof o.filter !== 'function') removalMatch(o.filter)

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

  /** The scope filter and the static (or function) filter, without the access condition. */
  async function scoped(ctx: Ctx, scope: string | null): Promise<Query> {
    if (scope !== null && !o.scope && typeof o.filter !== 'function') {
      throw new SyncError('invalid_scope', 'this collection has no scopes')
    }
    const extra = typeof o.filter === 'function' ? await o.filter(ctx, scope) : (o.filter ?? {})
    return and(scope !== null && o.scope ? o.scope(scope) : {}, extra)
  }

  const condition = async (ctx: Ctx, scope: string | null, A: string[]): Promise<Query> =>
    and(accessField ? { [accessField]: { $in: A } } : {}, await scoped(ctx, scope))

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

  const incremental: Document = { ...o.indexKeys, ...(accessField ? { [accessField]: 1 } : {}), [u]: 1, _id: 1 }

  const isRemoved = (d: Document) => !!removedAt && d[removedAt] !== null && d[removedAt] !== undefined

  /** Docs as changes: removed ones as deleted, live ones stripped of bookkeeping fields and enriched. */
  async function toChanges(page: Document[], ctx: Ctx): Promise<Change[]> {
    const live = await enriched(
      page.filter((d) => !isRemoved(d)).map((d) => {
        for (const f of hidden) delete d[f]
        return d as T
      }),
      ctx,
    )
    const liveById = new Map(live.map((d) => [String(d._id), d]))
    return page.map((d) =>
      isRemoved(d) ? { id: String(d._id), deleted: true } : { id: String(d._id), doc: liveById.get(String(d._id))! },
    )
  }

  /** A page read through `index`; a missing index fails with a message pointing at `requiredIndexes()`. */
  async function readIndexed(filter: Query, index: Document, sort: Document, limit: number): Promise<Document[]> {
    try {
      return await collection
        .find(filter, projection ? { projection } : {})
        .hint(index)
        .sort(sort)
        .limit(limit)
        .toArray()
    } catch (e) {
      if (missingHint(e)) {
        throw new Error(`${collection.collectionName}: index ${JSON.stringify(index)} is missing, create requiredIndexes()`, { cause: e })
      }
      throw e
    }
  }

  /** The doc's snapshot key; fails on a value outside the type contract. */
  function snapshotKeyOf(d: Document): KeyValue[] {
    const values = snapshotFields!.map((f) => {
      const v = d[f]
      if (kindOf(v)) return v as KeyValue
      const where = `${collection.collectionName}/${String(d._id)}: snapshot field ${f}`
      throw new Error(`${where} must hold a string, number or Date on every doc, got ${v === undefined ? 'nothing' : String(v)}`)
    })
    return [d[accessField!] as string, ...values, d._id as string]
  }

  /**
   * The first load (access mode): pages in snapshot index order, then the incremental phase from `t0`.
   * Correct because anything written while the snapshot runs has `updatedAt >= t0` or a removal event after
   * `r0`, so the incremental phase delivers it; repeats are harmless.
   *
   * After the cursor `[a, v1..vn, id]` the rest of the index is read as a chain of keyset queries, each an
   * equality prefix plus `$gt` on the next field, so every query has tight index bounds (no residual filter
   * re-reads ties): `{a, v1..vn, _id > id}`, `{a, v1..v(n-1), fn > vn}`, ..., `{a, f1 > v1}`, then the access
   * values after `a`. A `$gt` bound is typed, so each field step is followed by the same prefix with
   * `fk: { $type: <types ordered after vk's> }`: docs of a later type are read, not passed over, and the
   * bounds stay tight. A value outside the contract (missing, null, a boolean, an object) is thus always met.
   */
  async function snapshotPull(
    ctx: Ctx,
    cp: SnapshotCheckpoint | null,
    o2: { A: string[]; scopeCond: Query; limit: number; a: string; horizon: number },
  ): Promise<StreamResponse> {
    const { A, scopeCond, limit, a, horizon } = o2
    const af = accessField!
    const t0 = cp?.t ?? horizon
    const r0 = cp?.r ?? { at: horizon, id: MAX_ID }
    const steps: Query[] = []
    if (!cp) steps.push({ [af]: { $in: A } })
    if (cp) {
      const [owner, ...values] = cp.s
      const keys = [...snapshotFields!, '_id']
      for (let k = keys.length - 1; k >= 0; k--) {
        const step: Query = { [af]: owner }
        for (let j = 0; j < k; j++) step[keys[j]] = values[j]
        step[keys[k]] = { $gt: values[k] }
        steps.push(step)
        if (k < keys.length - 1) steps.push({ ...step, [keys[k]]: { $type: [...LATER_TYPES[kindOf(values[k])!]] } })
      }
      steps.push({ [af]: { $in: A, $gt: owner } })
    }
    const docs: Document[] = []
    for (const step of steps) {
      if (docs.length > limit) break
      docs.push(...(await readIndexed(and(step, scopeCond, alive), snapshotKey!, snapshotKey!, limit + 1 - docs.length)))
    }
    const hasMore = docs.length > limit
    const page = hasMore ? docs.slice(0, limit) : docs
    let last: KeyValue[] = cp?.s ?? []
    for (const d of page) {
      timeOf(d)
      last = snapshotKeyOf(d)
    }
    const changes = await toChanges(page, ctx)
    if (!hasMore) return { changes, checkpoint: { t: t0, id: '', r: r0, a }, hasMore: true }
    return { changes, checkpoint: { s: last.map(encodeKey), t: t0, r: r0, a }, hasMore: true }
  }

  const source: MongoSource<Ctx, T> = {
    options: {
      collection,
      accessField,
      updatedAt: u,
      membershipFields: o.membershipFields ?? [],
      removals,
      numbers: o.numbers,
      numberField,
      now,
    },

    requiredIndexes() {
      return snapshotKey ? [incremental, snapshotKey] : [incremental]
    },

    async pull(ctx, { scope, checkpoint, limit, memo, ackedThrough = 0 }) {
      const reset = { changes: [], checkpoint: null, hasMore: true, reset: true }
      const parsed = parseCheckpoint(checkpoint, snapshotFields)
      if (parsed === 'invalid') return reset
      const A = await accessOf(ctx, memo)
      const scopeCond = await scoped(ctx, scope)
      const narrow = narrowed ? removalMatch(scopeCond) : null
      const a = o.accessVersion
        ? await o.accessVersion(ctx)
        : createHash('sha1').update([...new Set(A)].sort().join('\n')).digest('hex').slice(0, 16)
      const at = now()
      const horizon = at - lagMs
      if (parsed && (parsed.a !== a || parsed.r.at < at - resetAfterMs)) return reset
      if (snapshotFields && (parsed === null || 's' in parsed)) {
        if (parsed && !A.includes(parsed.s[0] as string)) return reset
        return snapshotPull(ctx, parsed, { A, scopeCond, limit, a, horizon })
      }
      if (parsed && 's' in parsed) return reset
      const cp = parsed
      const cond = and(accessField ? { [accessField]: { $in: A } } : {}, scopeCond)

      // Docs: from the volatile keyset when the round already paged past the horizon, else from the durable one.
      const from = cp?.v ?? cp
      const position = from ? after(from.t, from.id) : alive
      const sort: Record<string, 1> = { [u]: 1, _id: 1 }
      // Access mode hints its index: next to the snapshot index the planner may otherwise pick a blocking sort.
      // A long access list is read per chunk, each in index order, and merged here: past ~200 values in one
      // `$in` MongoDB sorts in memory. The first limit + 1 of the union lie in the first limit + 1 of the chunks.
      const docs = snapshotFields
        ? mergeSorted(
            await Promise.all(
              chunks([...new Set(A)], ACCESS_CHUNK).map((part) =>
                readIndexed(and({ [accessField!]: { $in: part } }, scopeCond, position), incremental, sort, limit + 1),
              ),
            ),
            (p, q) => timeOf(p) - timeOf(q) || compareIds(p._id, q._id),
            limit + 1,
          )
        : await collection
            .find(and(cond, position), projection ? { projection } : {})
            .sort(sort)
            .limit(limit + 1)
            .toArray()
      let hasMore = docs.length > limit
      const page = hasMore ? docs.slice(0, limit) : docs
      const times = page.map(timeOf)
      const lastTime = times.at(-1)

      // Everything visible is sent, past the horizon too. The durable position moves only up to the horizon,
      // and only on a page read from it; past the horizon the round goes on from `v`.
      let pos = { t: cp?.t ?? 0, id: cp?.id ?? '' }
      let v = cp?.v
      if (lastTime !== undefined) {
        const last = { t: lastTime, id: String(page[page.length - 1]._id) }
        if (v) v = last
        else if (lastTime <= horizon) pos = last
        else {
          // Sorted by time: every doc up to the horizon after `pos` is in this page.
          pos = later({ t: horizon, id: '' }, pos)
          v = last
        }
      }

      const changes = await toChanges(page, ctx)

      // Removal events are read up to now; the durable cursor `r` stops at the horizon, `vr` goes on past it.
      let r: TimeCursor = cp?.r ?? { at: horizon, id: MAX_ID }
      let vr = cp?.vr
      if (!hasMore && removals && accessField) {
        const from = vr ?? r
        // replaced in task 7: a position at the end of time (MAX_ID) reads the log from the start; within a round
        // the pages follow each other by (n, id)
        const ev = await removals.read(collection.collectionName, A, {
          after: from.id === MAX_ID ? null : { n: from.n ?? 0, id: from.id },
          limit: REMOVALS_PER_PULL,
          ...(narrow ?? {}),
        })
        hasMore = ev.more
        const next: TimeCursor =
          ev.more && ev.next ? { at: from.at, id: ev.next.id, n: ev.next.n } : { at, id: ev.next?.id ?? MAX_ID, ...(ev.next ? { n: ev.next.n } : {}) }
        if (!vr) r = laterCursor(r, next.at <= horizon ? next : { at: horizon, id: MAX_ID })
        vr = next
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

      // The ack before the first volatile read caps the stream's ack (a keyset from before `va` existed: 0).
      const volatile = !!(cp?.v || cp?.vr)
      const va = volatile ? (cp?.va ?? 0) : ackedThrough
      const cap = volatile ? { ackCap: va } : {}
      // A page that ends the stream returns the durable position only: the next round reads again from it,
      // which catches a write committed late with a stamp before the horizon.
      if (!hasMore) return { changes, checkpoint: { t: pos.t, id: pos.id, r, a }, hasMore, ...cap }
      if (!v && !vr) return { changes, checkpoint: { t: pos.t, id: pos.id, r, a }, hasMore }
      return { changes, checkpoint: { t: pos.t, id: pos.id, r, a, ...(v ? { v } : {}), ...(vr ? { vr } : {}), va }, hasMore, ...cap }
    },

    async *ids(ctx, { scope, memo }) {
      const cond = await condition(ctx, scope, await accessOf(ctx, memo))
      for await (const d of collection.find(and(cond, alive), { projection: { _id: 1 } })) yield String(d._id)
    },
  }
  if (o.writes && !byAccess) {
    // A filter function cannot tell which fields decide access, so an update could move a doc to another tenant.
    throw new SyncError('bad_request', 'mongoSource: CRUD writes need accessField + access, not a filter function')
  }
  if (o.writes) source.write = crudWrites(source, o.writes.allow)
  return source

  /** The CRUD writes; see `writes` in the options. */
  function crudWrites(target: TrackedTarget, allow: NonNullable<MongoSourceOptions<Ctx, T>['writes']>['allow']): SourceWrite<Ctx> {
    /** The caller's own docs with this id, removed ones included. */
    const own = async (ctx: Ctx, id: string): Promise<Query> => and({ _id: id }, await condition(ctx, null, await accessOf(ctx)))
    const forbidden = (op: string) => new SyncRejected({ code: 'forbidden', message: `${op} not allowed` })
    const writer = (signal?: (keys?: string[]) => void) => tracked(target, signal ? { signal } : {})

    return {
      protectedFields: [...(accessField ? [accessField] : []), u, numberField, ...(removedAt ? [removedAt] : [])],

      async insert(ctx, doc, w) {
        if (removedAt && doc[removedAt] !== undefined && doc[removedAt] !== null) {
          throw new SyncRejected({ code: 'forbidden_field', message: `field not allowed: ${removedAt}` })
        }
        const exists = async () => {
          if (await collection.findOne(await own(ctx, doc._id), { projection: { _id: 1 } })) return
          throw new SyncRejected({ code: 'conflict', message: `id already exists: ${doc._id}` })
        }
        if (await collection.findOne({ _id: doc._id } as Query, { projection: { _id: 1 } })) return exists()
        if (accessField && !(await accessOf(ctx)).includes(doc[accessField] as string)) throw forbidden('insert')
        if (!(await allow(ctx, 'insert', doc))) throw forbidden('insert')
        try {
          await writer(w?.signal).insertOne(doc)
        } catch (e) {
          // Inserted meanwhile by someone else: answered as if it had been there before.
          if ((e as { code?: unknown }).code === 11000) return exists()
          throw rejection(e)
        }
      },

      async update(ctx, id, modifier, w) {
        const filter = and(await own(ctx, id), alive)
        const doc = await collection.findOne(filter)
        if (!doc) return
        if (!(await allow(ctx, 'update', doc))) throw forbidden('update')
        try {
          await writer(w?.signal).updateOne(filter, modifier)
        } catch (e) {
          throw rejection(e)
        }
      },

      async remove(ctx, id, w) {
        const filter = and(await own(ctx, id), alive)
        const doc = await collection.findOne(filter)
        if (!doc) return
        if (!(await allow(ctx, 'remove', doc))) throw forbidden('remove')
        try {
          if (removedAt) await writer(w?.signal).updateOne(filter, { $set: { [removedAt]: new Date(now()) } })
          else await writer(w?.signal).deleteOne(filter)
        } catch (e) {
          throw rejection(e)
        }
      },
    }
  }
}

/** Server errors that may pass by themselves: network, primary stepdown, interruption, timeouts. */
const TRANSIENT_CODES = new Set([6, 7, 50, 89, 91, 189, 262, 9001, 10107, 11600, 11602, 13435, 13436])

/**
 * A MongoDB server error of a CRUD write is the client's doing (a bad value, a unique index, a schema
 * validator) and is rejected for good as `bad_request`, unless it is transient: a retryable or transient
 * transaction label or a code of `TRANSIENT_CODES`. Anything else (network errors) is thrown as is, to retry.
 */
export function rejection(e: unknown): unknown {
  if (!isServerError(e)) return e
  if (e.hasErrorLabel?.('RetryableWriteError') || e.hasErrorLabel?.('TransientTransactionError')) return e
  if (typeof e.code === 'number' && TRANSIENT_CODES.has(e.code)) return e
  return new SyncRejected({ code: 'bad_request', message: e.message })
}
