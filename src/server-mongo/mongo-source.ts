import { createHash } from 'node:crypto'
import { Timestamp, type ClientSession, type Collection, type Db, type Document, type Filter } from 'mongodb'
import { SyncError, SyncRejected, type Change, type Doc, type StreamResponse } from '../protocol'
import type { Source, SourceWrite } from '../server/index'
import { membershipMatch, MembershipFieldError } from './membership-match'
import { ACCESS_CHUNK, chunks, compareIds, isServerError, mergeSorted, missingHint } from './merge'
import type { Numbers } from './numbers'
import type { RemovalCursor, Removals } from './removals'
import { RETAG, TAGS, TAGS_VERSION, TagError, tagRules, type AccessRule, type TagFunction, type TagRules } from './tags'
import { tracked, type TrackedTarget } from './tracked'
import { writeHooksInternal, type WriteHooksInternal } from './write-hooks'

export interface MongoSourceOptions<Ctx extends object, T extends Doc> {
  collection: Collection<any>
  /**
   * Tag mode: a doc is visible when one of its tags (`_tags`, stamped by `tracked()` writes) is one of the caller's.
   * Each rule tags a doc `field:value` for each value of its field and gives the caller `field:value` for each of
   * `values(ctx)`; see `tagRules`. Goes with `tags`, either or both; not with a filter function.
   */
  access?: AccessRule<Ctx>[]
  /** Tags a field rule cannot express (`public`, a role); see `TagFunction`. */
  tags?: TagFunction<Ctx>
  /**
   * The version of the tag rules (default 1); raise it whenever `access` or `tags` change. A pull or `ids()` meeting a
   * doc tagged under another version (`_tv`) fails with `SyncError('stale_rules')` until the docs are tagged again.
   */
  rulesVersion?: number
  /** Maps a scope string to a filter; throws `SyncError('invalid_scope')` for an unknown one. */
  scope?(scope: string): Filter<Document>
  filter?: Filter<Document> | ((ctx: Ctx, scope: string | null) => Filter<Document> | Promise<Filter<Document>>)
  /** Changes whenever what `ctx` may see changes; required with a filter function (which takes no tag rules). */
  accessVersion?(ctx: Ctx): string | Promise<string>
  /** A MongoDB projection of plain 0/1 values (no operators); `_id` is always kept. `_tags` and `_tv` never go out. */
  fields?: Document
  /** Fields put in front of the required index, e.g. the fields a filter function matches on by equality. */
  indexKeys?: Document
  /**
   * Tag mode only. The fields after `_tags` in the index a first load reads in, each `1`, e.g. `{ day: 1 }` when
   * scopes are ranges of `day`. The snapshot index is `{ _tags: 1, ...snapshotIndex, _id: 1 }`.
   * Default `{}`; it must not name `_id`, `_tags`, `_tv`, `updatedAt`, `numberField` or `removedAt`. Every field named here
   * must be present on every synced doc and hold a string, a number or a Date there (not null, not an
   * array); docs may mix these types in one field and are read in index order (numbers, strings, Dates).
   * A snapshot page that meets anything else fails with an error naming the doc and the field.
   */
  snapshotIndex?: Document
  /** Adds data to live docs, a page at a time; must return the same docs in the same order. */
  enrich?(docs: T[], ctx: Ctx): T[] | Promise<T[]>
  /**
   * Default `'updatedAt'`: the field `tracked()` writes stamp with the server's time. It is a plain date for
   * screens; nothing in the sync is ordered by it (the change number `numberField` is).
   */
  updatedAt?: string
  /** Soft removal: a doc whose field is set (not null) is sent as deleted. Unset — no soft removal. */
  removedAt?: string
  /**
   * Fields that decide which scope a doc is in; changing one is logged like a removal. Default `[]`.
   * With `removals` in tag mode every field `scope()` and `filter` read must be listed here (top-level
   * names; a path reads its root): a static filter that reads another fails at creation, a scope or filter
   * function result at the pull.
   */
  membershipFields?: string[]
  removals?: Removals
  /**
   * The change numbers every tracked write of this collection takes. Like `removals`, on the collection's own
   * `MongoClient`: a pull reads all three in one session of that client.
   */
  numbers: Numbers
  /**
   * The doc field holding the change number of the doc's last write; default `'_n'`. Only the stored name: on the
   * wire the number is always `_n` (a doc goes out with it as `_n`), and a CRUD write may set neither field.
   */
  numberField?: string
  /** Wall clock: the age of a checkpoint against the removal log's TTL, and `removedAt` of a CRUD remove. */
  now?(): number
  /**
   * Enables the built-in CRUD mutations for this collection; without it the source accepts no writes.
   * Needs tag rules: a source with a filter function and `writes` throws at construction, since
   * nothing would stop an update or insert from setting the fields its filter reads.
   * A write reaches only the caller's own docs: `{ _id, _tags ∈ the caller's tags }` (plus a static `filter`,
   * and with `removedAt` only live docs for update and remove). `allow` runs on the new doc for insert and on
   * the current doc for update and remove. Updates may not name `_id`, a field of the tag rules, `_tags`, `_tv`,
   * `updatedAt` or `removedAt`, so an update cannot take a doc out of the caller's access; an insert must carry one
   * of the caller's tags. Writes go through `tracked()` (stamp `updatedAt`, log removals and scope moves);
   * `remove` sets `removedAt` when the source has one, deletes otherwise. A MongoDB server error of a write
   * (a bad value, a unique index) rejects it as `bad_request`, unless it is transient (then it is retried).
   */
  writes?: { allow(ctx: Ctx, op: 'insert' | 'update' | 'remove', doc: Document): boolean | Promise<boolean> }
}

export type MongoSource<Ctx extends object, T extends Doc = Doc> = Source<Ctx> &
  TrackedTarget & {
    /** The tag rules of the source; `null` with a filter function. */
    readonly rules: TagRules<Ctx> | null
    /** Each visible id with its change number, read no older than the token of `checkpoint` (see `Source.ids`). */
    ids(ctx: Ctx, req: { scope: string | null; memo?: object; checkpoint?: unknown }): AsyncIterable<{ id: string; n: number }>
    /** Indexes the pull query needs on the collection. */
    requiredIndexes(): Document[]
    /**
     * Checks that the server is a replica set (a pull reads by majority in a causally consistent session, a
     * tracked write waits for the majority) and creates `requiredIndexes()`; a standalone server throws.
     */
    ensureIndexes(): Promise<void>
    /**
     * Stamps a change number on every doc that has none (a collection that existed before it was synced), `batch`
     * docs (default 1000) under one number each time, conditionally: a doc a tracked write numbered meanwhile
     * keeps its higher number. Safe to repeat and to run under load. Moves no doc, so it logs no departure and
     * leaves `updatedAt` alone. Until it has run, a first load or a by-id read meeting such a doc fails with
     * `SyncError('internal')` naming the collection.
     */
    backfill(o?: { batch?: number }): Promise<{ stamped: number }>
    /**
     * Tags the docs again by the rules (tag mode only), `batch` docs (default 1000) at a time in `_id` order, each
     * batch under one write number: `'stale'` (default) the docs tagged under another rules version or hidden
     * (`~retag`, a writer died between hiding and tagging), `'all'` every doc (a check: it also finds tags a write
     * past the framework spoiled). A doc whose `_tags`/`_tv` differ from what the rules give is stamped
     * conditionally on the number it was read with, its number raised (a device already past it reads it again
     * under its new tags; `updatedAt` stays) and a departure logged under the tags it loses. It signals nothing:
     * devices get the fixed docs at their next poll; `Published.retag()` runs it and signals the old and the new tags
     * of each doc it fixed. A doc whose fields no rule can read is hidden (`~retag`, the current version) and counted in
     * `failed`; each `'stale'` pass checks it again. Safe to repeat and to run under load: a doc a write changed
     * meanwhile is read again (up to 20 times, then `SyncError('retry')`). `checked`: the docs read.
     */
    retag(o?: { docs?: 'stale' | 'all'; batch?: number }): Promise<{ checked: number; fixed: number; failed: number }>
  }

/** The `retag` of each source, over the write rules it is given: a published collection's signal. */
const retaggers = new WeakMap<object, (hooks: WriteHooksInternal, o?: Parameters<MongoSource<any>['retag']>[0]) => ReturnType<MongoSource<any>['retag']>>()

/** `source.retag(o)` through `hooks`, which signal the tags it changes. @internal */
export function retagThrough(source: MongoSource<any, any>, hooks: WriteHooksInternal, o?: Parameters<MongoSource<any>['retag']>[0]) {
  return retaggers.get(source)!(hooks, o)
}

/**
 * A position in the docs, in (change number, `_id`) order: every doc up to (`n`, `id`) has been sent.
 * `id: null` stands past every doc of number `n` (a doc of one number may be any string, so no id can).
 */
type DocCursor = { n: number; id: string | null }

/**
 * The incremental checkpoint. (`n`, `id`) and `r` are durable: they never pass the safe mark (every write up to
 * it has finished), so a write that took a lower number and finishes later is still read by the next round.
 * Within one round the pages go on past the safe mark from the volatile keysets `v` (docs) and `vr` (removal
 * events), which a page that ends the stream never returns: the next round starts again from the durable
 * position. `va` is the ack read before the page that first set a volatile keyset; pages read from them answer
 * it as `ackCap`, since a write finished after that read may carry a number before the keyset and is only read
 * by the next round. `ts` is the wall time of the read the durable `r` stands for: a checkpoint older than the
 * removal log keeps is reset. `c` is the consistency token: the operation time of the pull's session, from which
 * the next pull's session starts, so no read of it is older than what this one read. `a` is the fingerprint of what
 * the caller may see (the caller's tags and the rules version, or `accessVersion`): when it changes, the stream resets.
 */
type Checkpoint = DocCursor & {
  r: RemovalCursor
  a: string
  ts: number
  v?: { n: number; id: string }
  vr?: RemovalCursor
  va?: number
  c?: Token
}

/** A cluster time (`Timestamp`) as plain numbers: seconds `t` and the increment `i`. */
type Token = { t: number; i: number }

/** A snapshot index key value; in a checkpoint a Date travels as `{ $date: ms }`. */
type KeyValue = string | number | Date
/**
 * Snapshot position `s` = [tag being read, ...snapshot field values, _id] of the last doc sent; `n`, `r` and `ts`
 * are the safe mark, the removal position and the time of the snapshot's start, where the incremental phase begins;
 * `c` is the consistency token, as in the incremental checkpoint.
 */
type SnapshotCheckpoint = { s: KeyValue[]; n: number; r: RemovalCursor; a: string; ts: number; c?: Token }

/** The removal log id past every event of one number (log ids are ObjectIds). */
const END_OF_NUMBER = 'ffffffffffffffffffffffff'
const DAY = 86400_000
const REMOVALS_PER_PULL = 1000

/** Largest time value a Date can hold. */
const MAX_TIME = 8.64e15

/** The collection's database: the public `collection.db` of driver 7, the internal `s.db` driver 6 keeps it in. */
const dbOf = (collection: Collection<any>): Db => collection.db ?? (collection as unknown as { s: { db: Db } }).s.db

const isTime = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v) && Math.abs(v) <= MAX_TIME
const isObject = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v)
const isNumber = (v: unknown): v is number => Number.isSafeInteger(v) && (v as number) >= 0

const isRemovalCursor = (v: unknown): v is RemovalCursor =>
  isObject(v) && isNumber(v.n) && typeof v.id === 'string' && /^[0-9a-f]{24}$/.test(v.id)

/** A cluster time: both halves are unsigned 32-bit integers. */
const isToken = (v: unknown): v is Token => isObject(v) && isNumber(v.t) && isNumber(v.i) && v.t <= 0xffffffff && v.i <= 0xffffffff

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
 * The checkpoint comes from the client: anything but an exact shape is `'invalid'`, which resets the stream; so
 * is a checkpoint of 0.8 (ordered by time, with `t`). A snapshot checkpoint (`s`, never `id`) needs `fields`, the
 * snapshot index fields; without them only the incremental shape exists.
 */
function parseCheckpoint(v: unknown, fields: string[] | null): Checkpoint | SnapshotCheckpoint | null | 'invalid' {
  if (v === null || v === undefined) return null
  if (!isObject(v) || 't' in v || !isNumber(v.n) || typeof v.a !== 'string' || !isRemovalCursor(v.r) || !isTime(v.ts)) {
    return 'invalid'
  }
  if (!('s' in v)) {
    if (typeof v.id !== 'string' && v.id !== null) return 'invalid'
    if (v.v !== undefined && !(isObject(v.v) && isNumber(v.v.n) && typeof v.v.id === 'string')) return 'invalid'
    if (v.vr !== undefined && !isRemovalCursor(v.vr)) return 'invalid'
    if (v.va !== undefined && !isNumber(v.va)) return 'invalid'
    if (v.c !== undefined && !isToken(v.c)) return 'invalid'
    return v as Checkpoint
  }
  const keys = Object.keys(v)
  if (v.c !== undefined && !isToken(v.c)) return 'invalid'
  const size = v.c === undefined ? 5 : 6
  if (!fields || keys.length !== size || !Array.isArray(v.s) || v.s.length !== fields.length + 2) return 'invalid'
  const [tag, ...rest] = v.s as unknown[]
  const id = rest.pop()
  if (typeof tag !== 'string' || typeof id !== 'string') return 'invalid'
  const values = rest.map(decodeKey)
  if (values.some((x) => x === undefined)) return 'invalid'
  return { s: [tag, ...(values as KeyValue[]), id], n: v.n, r: v.r, a: v.a, ts: v.ts, ...(v.c ? { c: v.c } : {}) }
}

/** How every read of one pull goes: in its session, by majority. */
type Reads = { session: ClientSession; readConcern: { level: 'majority' } }

/**
 * The server refused a read after a cluster time it has not reached: InvalidOptions (72), "readConcern
 * afterClusterTime value must not be greater than the current clusterTime" (mongod and mongos alike).
 */
const aheadOfNode = (e: unknown) =>
  isServerError(e) && e.code === 72 && /must not be greater than the current clusterTime/.test(e.message)

/** Internal queries use string `_id`s, which the driver's default `Document` typing rejects. */
type Query = Filter<any>

const and = (...filters: Query[]): Query => {
  const parts = filters.filter((f) => Object.keys(f).length > 0)
  return parts.length === 0 ? {} : { $and: parts }
}

/** Order of two removal cursors (hex ids of one length compare as strings). */
const compareRemovals = (a: RemovalCursor, b: RemovalCursor) => a.n - b.n || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)

/** Order of two doc positions, ids in MongoDB's order, `null` after every id. */
const compareDocs = (a: DocCursor, b: DocCursor) => {
  if (a.n !== b.n) return a.n - b.n
  if (a.id === b.id) return 0
  if (a.id === null) return 1
  if (b.id === null) return -1
  return compareIds(a.id, b.id)
}

const latest = <C>(compare: (a: C, b: C) => number, a: C, b: C) => (compare(b, a) > 0 ? b : a)
const earliest = <C>(compare: (a: C, b: C) => number, a: C, b: C) => (compare(b, a) < 0 ? b : a)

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
 * A `Source` over a MongoDB collection, paged by (change number `numberField`, `_id`) with a removal log for
 * deletes. Create `requiredIndexes()` on the collection; tag mode reads through them by hint, so a missing one
 * fails the pull.
 *
 * A pull reads `numbers.safe()` first, then the docs and removal events after its position, those of writes still
 * in flight included; the position it returns never passes the safe mark, so a write that took a lower number and
 * finishes later is read by the next round.
 *
 * In tag mode a doc is visible when one of its tags (`_tags`) is one of the caller's (`rules.userTags`), and a
 * stream starts with a snapshot: the first load (and the one after a reset) reads the scope one tag of the caller
 * at a time, in sorted tag order, each in snapshot index order (`_tags`, `snapshotIndex`, `_id`), with tight index
 * bounds whatever the number of tags. A doc holding two of the caller's tags comes once for each. It then goes on
 * with the incremental phase from the safe mark read when the snapshot started. A filter function source has no
 * snapshot phase. A change of the caller's tags (or of `rulesVersion`) resets the stream. Before reading, each pull
 * and `ids()` checks that no doc is tagged under another rules version (once per server request): one is,
 * `SyncError('stale_rules')`.
 *
 * The removal log keeps the tags a doc had, so a `deleted` id never leaves the caller's tags. Each event also
 * keeps the doc's membership values, and a stream reads only the events its scope and filter match on them. A
 * filter the log cannot match (`$expr`, `$where`, `$text`, a condition on `_id`) and events written by 0.3 are not
 * narrowed: they reach every scope of the tag. With a filter function instead of tag rules there are no removal
 * events at all: deletions surface only through the client's reconciliation (`reconcileAfter`). In the
 * incremental phase a long tag list is read in chunks of `ACCESS_CHUNK` tags, one query each in index order,
 * merged in the process (a doc in two chunks once): no in-memory sort whatever the number of tags.
 */
export function mongoSource<Ctx extends object, T extends Doc>(o: MongoSourceOptions<Ctx, T>): MongoSource<Ctx, T> {
  if (o.access !== undefined && !Array.isArray(o.access)) {
    throw new Error('mongoSource: access is a list of rules since 0.10, e.g. access: [{ field, values }]')
  }
  const byTags = o.access !== undefined || o.tags !== undefined
  const byFilter = typeof o.filter === 'function' && !!o.accessVersion
  if (byTags && typeof o.filter === 'function') throw new Error('mongoSource: tag rules and a filter function do not go together')
  if (!byTags && !byFilter) throw new Error('mongoSource needs tag rules (access, tags), or a filter function + accessVersion')
  const rules: TagRules<Ctx> | null = byTags ? tagRules<Ctx>({ access: o.access, tags: o.tags, version: o.rulesVersion }) : null

  const collection = o.collection
  const u = o.updatedAt ?? 'updatedAt'
  const now = o.now ?? Date.now
  const { removedAt, removals, numbers } = o
  const numberField = o.numberField ?? '_n'
  const name = collection.collectionName
  // A lost numbers record would restart the numbers below those devices have read past: the first take (and
  // `ensureIndexes`) starts it again above the highest number a doc carries. Read through the number index when
  // there is one (filter mode without `indexKeys`), else by a scan, once per process and only when the record is missing.
  numbers.register(name, async () => {
    const [top] = await collection
      .find({ [numberField]: { $gte: 0 } }, { projection: { [numberField]: 1 }, sort: { [numberField]: -1 }, limit: 1, readConcern: { level: 'majority' } })
      .toArray()
    const v = top?.[numberField]
    return typeof v === 'number' && Number.isFinite(v) ? Math.floor(v) : 0
  })
  // `_tags` leads the index; `_tv`, updatedAt, the number and removedAt change on writes that must not move a doc
  // in a snapshot
  const snapshotFields = rules
    ? snapshotFieldsOf(o.snapshotIndex, [TAGS, TAGS_VERSION, u, numberField, ...(removedAt ? [removedAt] : [])])
    : null
  if (!rules && o.snapshotIndex !== undefined) throw new Error('mongoSource: snapshotIndex needs tag rules (access, tags)')
  const snapshotKey: Document | null = snapshotFields && {
    [TAGS]: 1,
    ...Object.fromEntries(snapshotFields.map((f) => [f, 1])),
    _id: 1,
  }
  /** A snapshot step's sort: the index after its `_tags` equality. */
  const snapshotSort: Document | null = snapshotFields && { ...Object.fromEntries(snapshotFields.map((f) => [f, 1])), _id: 1 }
  // The rules version a doc was tagged under is read with it (and never sent): see `readUnderRules`.
  const read = readProjection(o.fields, [numberField, ...(removedAt ? [removedAt] : []), ...(snapshotFields ?? []), ...(rules ? [TAGS_VERSION] : [])])
  const projection = read.projection
  // A doc's tags would show the ids of everyone who sees it: they never go out, whatever `fields` says.
  const hidden = [...read.hidden, TAGS, TAGS_VERSION]
  const alive: Query = removedAt ? { [removedAt]: null } : {}

  // The removal log keeps the membership values of each event; a stream reads the events of its scope only, so
  // every field the scope and the filter read must be among them.
  const narrowed = !!rules && !!removals
  const logged = [...(o.membershipFields ?? [])]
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

  /** The caller's tags, once per server request (`memo`); a direct call without one is not cached. */
  const tagsOf = (ctx: Ctx, memo?: object): Promise<string[]> => (rules ? rules.userTags(ctx, memo) : Promise.resolve([]))

  /**
   * The index the rules version check reads through; `retag()` walks the docs of each stale version through it in
   * `_id` order.
   */
  const versionKey = { [TAGS_VERSION]: 1, _id: 1 }

  // A doc tagged under other rules (a process of another release wrote it, or `rulesVersion` was raised) may be
  // visible by tags its fields no longer give: nothing is read until every doc is tagged again. Once per server
  // request (`memo`), in the session of the first read that needs it: a process with the old rules may write at
  // any time, so the check is never cached for long. One that writes after the check, while the request reads
  // its other streams, is met by the reads themselves (`readUnderRules`).
  const versionChecks = new WeakMap<object, Promise<void>>()
  const staleRules = () =>
    new SyncError('stale_rules', `${name}: docs are tagged under other rules than version ${rules!.version}, run retag() on the collection`)
  /** Docs a read met: one tagged under another rules version was read by tags its fields may not give. */
  const readUnderRules = (docs: Document[]): void => {
    if (rules && docs.some((d) => d[TAGS_VERSION] !== rules.version)) throw staleRules()
  }
  const checkVersion = async (reads: Reads): Promise<void> => {
    const version = rules!.version
    let stale: Document[]
    try {
      stale = await collection
        .find({ [TAGS_VERSION]: { $ne: version } }, { ...reads, projection: { _id: 1 } })
        .hint(versionKey)
        .limit(1)
        .toArray()
    } catch (e) {
      if (missingHint(e)) {
        throw new Error(`${name}: index ${JSON.stringify(versionKey)} is missing, create requiredIndexes()`, { cause: e })
      }
      throw e
    }
    if (stale.length > 0) throw staleRules()
  }
  const currentRules = (reads: Reads, memo?: object): Promise<void> => {
    if (!rules) return Promise.resolve()
    if (!memo) return checkVersion(reads)
    let check = versionChecks.get(memo)
    if (!check) {
      check = checkVersion(reads)
      versionChecks.set(memo, check)
    }
    return check
  }

  /** The scope filter and the static (or function) filter, without the access condition. */
  async function scoped(ctx: Ctx, scope: string | null): Promise<Query> {
    if (scope !== null && !o.scope && typeof o.filter !== 'function') {
      throw new SyncError('invalid_scope', 'this collection has no scopes')
    }
    const extra = typeof o.filter === 'function' ? await o.filter(ctx, scope) : (o.filter ?? {})
    return and(scope !== null && o.scope ? o.scope(scope) : {}, extra)
  }

  /** The caller's docs: one of their tags in tag mode. */
  const visible = (tags: string[]): Query => (rules ? { [TAGS]: { $in: tags } } : {})

  const condition = async (ctx: Ctx, scope: string | null, tags: string[]): Promise<Query> => and(visible(tags), await scoped(ctx, scope))

  const checkId = (d: Document): string => {
    if (typeof d._id !== 'string') throw new Error(`${name}: _id must be a string, got ${String(d._id)}`)
    return d._id
  }

  /** The doc's change number; a doc read by number always has one. */
  const numberOf = (d: Document): number => {
    const v = d[numberField]
    if (!isNumber(v)) {
      throw new SyncError('internal', `${name}/${String(d._id)}: ${numberField} must be a non-negative integer, run backfill() on the collection`)
    }
    return v
  }

  const byNumber = (p: Document, q: Document) => numberOf(p) - numberOf(q) || compareIds(checkId(p), checkId(q))

  async function enriched(docs: T[], ctx: Ctx): Promise<T[]> {
    if (!o.enrich || docs.length === 0) return docs
    const out = await o.enrich(docs, ctx)
    const same = Array.isArray(out) && out.length === docs.length && out.every((d, i) => d?._id === docs[i]._id)
    if (!same) throw new Error('enrich must return the same docs in the same order')
    return out
  }

  const incremental: Document = { ...o.indexKeys, ...(rules ? { [TAGS]: 1 } : {}), [numberField]: 1, _id: 1 }
  const order = { [numberField]: 1, _id: 1 } as const

  const isRemoved = (d: Document) => !!removedAt && d[removedAt] !== null && d[removedAt] !== undefined

  /**
   * Docs as changes: removed ones as deleted, live ones stripped of bookkeeping fields and enriched. A live doc
   * goes out with its change number as `_n`, whatever `numberField` and `fields` say: the device applies rows by
   * it and reconciliation compares it.
   */
  async function toChanges(page: Document[], ctx: Ctx): Promise<Change[]> {
    readUnderRules(page)
    const numberById = new Map(page.map((d) => [String(d._id), numberOf(d)]))
    const live = await enriched(
      page.filter((d) => !isRemoved(d)).map((d) => {
        for (const f of hidden) delete d[f]
        return d as T
      }),
      ctx,
    )
    const liveById = new Map(live.map((d) => [String(d._id), d]))
    return page.map((d) => {
      const id = String(d._id)
      return isRemoved(d) ? { id, deleted: true } : { id, doc: { ...liveById.get(id)!, _n: numberById.get(id)! } }
    })
  }

  /**
   * Runs `fn` with every read in one causally consistent session, by majority, started from the consistency
   * token `c`: no read is older than what the stream already read, even from a new primary whose majority
   * snapshot is behind for a moment (majority alone does not ensure that). A token ahead of the node (a lagging
   * node, or a token of another deployment) fails as `retry`.
   */
  async function inSession<R>(c: Token | undefined, fn: (reads: Reads) => Promise<R>): Promise<R> {
    const session = dbOf(collection).client.startSession({ causalConsistency: true })
    try {
      if (c) session.advanceOperationTime(new Timestamp(c))
      return await fn({ session, readConcern: { level: 'majority' } })
    } catch (e) {
      if (aheadOfNode(e)) throw new SyncError('retry', `${name}: the server has not reached the stream's consistency token yet`)
      throw e
    } finally {
      await session.endSession()
    }
  }

  /** A page read through `index`; a missing index fails with a message pointing at `requiredIndexes()`. */
  async function readIndexed(filter: Query, index: Document, sort: Document, limit: number, reads: Reads): Promise<Document[]> {
    try {
      return await collection
        .find(filter, { ...reads, ...(projection ? { projection } : {}) })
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

  /** The doc's snapshot key under the tag it was read by; fails on a value outside the type contract. */
  function snapshotKeyOf(d: Document, tag: string): KeyValue[] {
    const values = snapshotFields!.map((f) => {
      const v = d[f]
      if (kindOf(v)) return v as KeyValue
      const where = `${collection.collectionName}/${String(d._id)}: snapshot field ${f}`
      throw new Error(`${where} must hold a string, number or Date on every doc, got ${v === undefined ? 'nothing' : String(v)}`)
    })
    return [tag, ...values, d._id as string]
  }

  /**
   * Up to `limit + 1` docs strictly after `from` in (number, `_id`) order. Read as a range on the number (`>=` the
   * cursor's number, `>` past a whole number) with the ties already passed skipped here: the keyset form
   * `$or: [{ n > X }, { n: X, _id > Y }]` makes MongoDB sort in memory. A read short of fresh docs after the skip
   * (many docs of one number, a batch) is repeated twice as large until it holds `limit + 1` or the range ends.
   */
  async function readAfter(base: Query, from: DocCursor, limit: number, index: Document | null, reads: Reads): Promise<Document[]> {
    const { n, id } = from
    const range = and(base, { [numberField]: id === null ? { $gt: n } : { $gte: n } })
    const passed = (d: Document) => id !== null && numberOf(d) === n && compareIds(checkId(d), id) <= 0
    // Usually the doc at the cursor is the only one passed: one more than the page needs.
    for (let lim = limit + (id === null ? 1 : 2); ; lim *= 2) {
      const raw = index
        ? await readIndexed(range, index, order, lim, reads)
        : await collection.find(range, { ...reads, ...(projection ? { projection } : {}) }).sort(order).limit(lim).toArray()
      const fresh = raw.filter((d) => !passed(d))
      if (fresh.length > limit || raw.length < lim) return fresh.slice(0, limit + 1)
    }
  }

  /**
   * `readAfter` over the docs holding one of `tags`, through the incremental index: next to the snapshot index the
   * planner may otherwise pick a blocking sort. A long tag list is read per chunk, each in index order, and merged
   * here: past ~200 values in one `$in` MongoDB sorts in memory. The first limit + 1 of the union lie in the first
   * limit + 1 of the chunks. MongoDB sends a doc once per query however many of its tags matched; a doc with tags
   * in two chunks is in both, at the same place (equal docs are adjacent once merged): the repeat is dropped before
   * the cut.
   */
  async function readTagged(base: Query, tags: string[], from: DocCursor, limit: number, reads: Reads): Promise<Document[]> {
    const pages = await Promise.all(
      chunks(tags, ACCESS_CHUNK).map((part) => readAfter(and({ [TAGS]: { $in: part } }, base), from, limit, incremental, reads)),
    )
    const merged = mergeSorted(pages, byNumber, pages.reduce((sum, p) => sum + p.length, 0))
    return merged.filter((d, i) => i === 0 || d._id !== merged[i - 1]._id).slice(0, limit + 1)
  }

  /**
   * The first load (tag mode): pages in snapshot index order, then the incremental phase from the safe mark
   * `n` read before the first page. Correct because a write numbered up to `n` had finished before any page was
   * read, and one numbered after it leaves its doc with a greater number or a removal event after `r` (logged
   * before the doc changes), which the incremental phase delivers; repeats are harmless.
   *
   * The caller's tags are read one at a time, in the order of `tags` (sorted): a sort on a multikey field orders a
   * doc by its least element, not by the one matched, so a `$in` over several tags is not safe to page. A doc
   * holding two of the caller's tags is sent under each. After the cursor `[tag, v1..vn, id]` the rest of the index
   * is read as a chain of keyset queries, each an equality prefix plus `$gt` on the next field, so every query has
   * tight index bounds (no residual filter re-reads ties): `{tag, v1..vn, _id > id}`, `{tag, v1..v(n-1), fn > vn}`,
   * ..., `{tag, f1 > v1}`, then each of the tags after `tag`. A `$gt` bound is typed, so each field step is followed
   * by the same prefix with `fk: { $type: <types ordered after vk's> }`: docs of a later type are read, not passed
   * over, and the bounds stay tight. A value outside the contract (missing, null, a boolean, an object) is thus
   * always met.
   */
  async function snapshotPull(
    ctx: Ctx,
    cp: SnapshotCheckpoint | null,
    o2: { tags: string[]; scopeCond: Query; limit: number; a: string; at: number; reads: Reads },
  ): Promise<StreamResponse> {
    const { tags, scopeCond, limit, a, at, reads } = o2
    // The safe mark first, before any page: the incremental phase starts from it.
    const n0 = cp ? cp.n : await numbers.safe(name, { session: reads.session })
    const r0: RemovalCursor = cp?.r ?? { n: n0, id: END_OF_NUMBER }
    const ts0 = cp?.ts ?? at
    const steps: { tag: string; q: Query }[] = []
    let next = 0
    if (cp) {
      const [tag, ...values] = cp.s as [string, ...KeyValue[]]
      const keys = [...snapshotFields!, '_id']
      for (let k = keys.length - 1; k >= 0; k--) {
        const step: Query = { [TAGS]: tag }
        for (let j = 0; j < k; j++) step[keys[j]] = values[j]
        step[keys[k]] = { $gt: values[k] }
        steps.push({ tag, q: step })
        if (k < keys.length - 1) steps.push({ tag, q: { ...step, [keys[k]]: { $type: [...LATER_TYPES[kindOf(values[k])!]] } } })
      }
      next = tags.indexOf(tag) + 1
    }
    for (const tag of tags.slice(next)) steps.push({ tag, q: { [TAGS]: tag } })
    const docs: { d: Document; tag: string }[] = []
    for (const { tag, q } of steps) {
      if (docs.length > limit) break
      const rows = await readIndexed(and(q, scopeCond, alive), snapshotKey!, snapshotSort!, limit + 1 - docs.length, reads)
      for (const d of rows) docs.push({ d, tag })
    }
    const hasMore = docs.length > limit
    const read = hasMore ? docs.slice(0, limit) : docs
    let last: KeyValue[] = cp?.s ?? []
    for (const { d, tag } of read) {
      checkId(d)
      numberOf(d)
      last = snapshotKeyOf(d, tag)
    }
    const page = read.map(({ d }) => d)
    const changes = await toChanges(page, ctx)
    if (!hasMore) return { changes, checkpoint: { n: n0, id: null, r: r0, a, ts: ts0 }, hasMore: true }
    return { changes, checkpoint: { s: last.map(encodeKey), n: n0, r: r0, a, ts: ts0 }, hasMore: true }
  }

  /** The write rules `backfill` and `retag` take their tickets from (no signal), made at the first batch. */
  let hooks: WriteHooksInternal | undefined

  /** See `MongoSource.retag`. */
  async function retag(through: WriteHooksInternal, { docs = 'stale', batch = 1000 }: { docs?: 'stale' | 'all'; batch?: number } = {}) {
    if (!rules) throw new Error(`${name}: retag() needs tag rules (access, tags)`)
    if (docs !== 'stale' && docs !== 'all') throw new Error(`retag: docs must be 'stale' or 'all', got ${String(docs)}`)
    if (!Number.isInteger(batch) || batch < 1) throw new Error('batch must be an integer >= 1')
    const out = { checked: 0, fixed: 0, failed: 0 }
    const projection = { ...through.projection, [TAGS_VERSION]: 1 }

    /** Retags the docs of `filter`, `batch` at a time in `_id` order through `index`, each batch under one ticket. */
    const walk = async (filter: Query, index: Document | null) => {
      let lastId: unknown
      for (;;) {
        const t = await through.begin()
        try {
          const cursor = collection.find(and(filter, lastId === undefined ? {} : { _id: { $gt: lastId } }), { projection, sort: { _id: 1 }, limit: batch })
          let page: Doc[]
          try {
            page = (await (index ? cursor.hint(index) : cursor).toArray()) as Doc[]
          } catch (e) {
            if (missingHint(e)) throw new Error(`${name}: index ${JSON.stringify(index)} is missing, create requiredIndexes()`, { cause: e })
            throw e
          }
          if (page.length === 0) return
          lastId = page[page.length - 1]._id
          const r = await through.retagDocs(page, t)
          out.checked += page.length
          out.fixed += r.fixed
          out.failed += r.failed
        } finally {
          await t.release()
        }
      }
    }

    if (docs === 'all') {
      await walk({}, null)
      return out
    }
    // The hidden docs first: one this pass cannot tag is hidden under the current version, so the version walks
    // below never read it again in the same run.
    await walk({ [TAGS]: RETAG }, snapshotKey)
    // Then each stale version on its own: an equality on `_tv` reads `{ _tv, _id }` in `_id` order, no sort, so the
    // run stays linear in the stale docs (a `$ne` would fetch and sort every remaining one for each batch). A missing
    // `_tv` is matched by the equality on null.
    const stale = await collection.distinct(TAGS_VERSION, { [TAGS_VERSION]: { $ne: rules.version } })
    const versions = [...new Set<unknown>([null, ...stale.filter((v) => v !== null)])]
    for (const v of versions) await walk({ [TAGS_VERSION]: v }, versionKey)
    return out
  }

  const source: MongoSource<Ctx, T> = {
    rules,
    options: {
      collection,
      rules,
      updatedAt: u,
      membershipFields: o.membershipFields ?? [],
      removals,
      numbers: o.numbers,
      numberField,
      now,
    },

    requiredIndexes() {
      return snapshotKey ? [incremental, snapshotKey, versionKey] : [incremental]
    },

    async ensureIndexes() {
      const admin = dbOf(collection).admin()
      const hello = await admin.command({ hello: 1 }).catch(() => admin.command({ isMaster: 1 }))
      if (!hello.setName) throw new Error('mongoSource needs a replica set (majority reads and writes)')
      for (const key of source.requiredIndexes()) await collection.createIndex(key)
    },

    async pull(ctx, { scope, checkpoint, limit, memo, ackedThrough = 0 }) {
      const reset = { changes: [], checkpoint: null, hasMore: true, reset: true }
      const parsed = parseCheckpoint(checkpoint, snapshotFields)
      if (parsed === 'invalid') return reset
      const tags = await tagsOf(ctx, memo)
      const scopeCond = await scoped(ctx, scope)
      const narrow = narrowed ? removalMatch(scopeCond) : null
      const a = rules
        ? createHash('sha1').update(`${rules.version}\n${tags.join('\n')}`).digest('hex').slice(0, 16)
        : await o.accessVersion!(ctx)
      const at = now()
      if (parsed && (parsed.a !== a || parsed.ts < at - resetAfterMs)) return reset
      // A caller without tags sees nothing: no first load, the incremental phase answers an empty stream.
      const snapshot = !!snapshotFields && tags.length > 0 && (parsed === null || 's' in parsed)
      if (snapshot && parsed && 's' in parsed && !tags.includes(parsed.s[0] as string)) return reset
      if (!snapshot && parsed && 's' in parsed) return reset

      // Every read of the pull goes through one session started from the checkpoint's token. The new token is
      // the session's operation time after the reads.
      return inSession(parsed?.c, async (reads) => {
        await currentRules(reads, memo)
        const res = snapshot
          ? await snapshotPull(ctx, parsed as SnapshotCheckpoint | null, { tags, scopeCond, limit, a, at, reads })
          : await incrementalPull(parsed as Checkpoint | null, { ctx, tags, scopeCond, narrow, limit, a, at, ackedThrough, reads })
        const t = reads.session.operationTime
        const c = t ? { t: t.t, i: t.i } : parsed?.c
        return c && res.checkpoint ? { ...res, checkpoint: { ...(res.checkpoint as object), c } } : res
      })
    },

    /**
     * Read in a session started from the token of `checkpoint` (the stream's, as the client stored it): a doc the
     * device received is never missing from a read older than its pull. Any checkpoint without a valid token
     * reads by majority from no token. Listed in one go, once the session's reads are done.
     */
    async *ids(ctx, { scope, memo, checkpoint }) {
      const cond = await condition(ctx, scope, await tagsOf(ctx, memo))
      const c = isObject(checkpoint) && isToken(checkpoint.c) ? checkpoint.c : undefined
      const listed = await inSession(c, async (reads) => {
        await currentRules(reads, memo)
        const out: { id: string; n: number }[] = []
        for await (const d of collection.find(and(cond, alive), { ...reads, projection: { _id: 1, [numberField]: 1, ...(rules ? { [TAGS_VERSION]: 1 } : {}) } })) {
          readUnderRules([d])
          out.push({ id: String(d._id), n: numberOf(d) })
        }
        return out
      })
      yield* listed
    },

    async backfill({ batch = 1000 } = {}) {
      if (!Number.isInteger(batch) || batch < 1) throw new Error('batch must be an integer >= 1')
      // Not a non-negative safe integer (what `numberOf` accepts): absent, null, a string, negative, a float, NaN.
      const v = `$${numberField}`
      const invalid = {
        $expr: {
          $not: [
            {
              $cond: [
                { $in: [{ $type: v }, ['int', 'long', 'double']] },
                { $and: [{ $gte: [v, 0] }, { $lte: [v, Number.MAX_SAFE_INTEGER] }, { $eq: [v, { $trunc: v }] }] },
                false,
              ],
            },
          ],
        },
      }
      let stamped = 0
      let lastId: unknown
      for (;;) {
        const filter = lastId === undefined ? invalid : { ...invalid, _id: { $gt: lastId } }
        const ids = (await collection.find(filter, { projection: { _id: 1 }, sort: { _id: 1 }, limit: batch, readConcern: { level: 'majority' } }).toArray()).map((d) => d._id)
        if (ids.length === 0) return { stamped }
        lastId = ids[ids.length - 1]
        // A ticket like any write's: bounded in time, and stamped again should it land after a reap.
        const ticket = await (hooks ??= writeHooksInternal(source)).begin()
        try {
          ticket.assertAlive(ids)
          // Conditional: a doc a tracked write numbered meanwhile now has a valid number and is left alone.
          const r = await collection.updateMany(
            { _id: { $in: ids }, ...invalid },
            { $set: { [numberField]: ticket.n } },
            { writeConcern: { w: 'majority' }, maxTimeMS: numbers.writeTimeoutMs },
          )
          stamped += r.modifiedCount
        } finally {
          await ticket.release()
        }
      }
    },

    retag(r) {
      return retag((hooks ??= writeHooksInternal(source)), r)
    },
  }
  retaggers.set(source, retag)

  /** The incremental phase of a pull (after the snapshot in tag mode, the only one with a filter function). */
  async function incrementalPull(
    cp: Checkpoint | null,
    o2: {
      ctx: Ctx
      tags: string[]
      scopeCond: Query
      narrow: { match: Query; roots: string[] } | null
      limit: number
      a: string
      at: number
      ackedThrough: number
      reads: Reads
    },
  ): Promise<StreamResponse> {
    const { ctx, tags, scopeCond, narrow, limit, a, at, ackedThrough, reads } = o2
    const cond = and(visible(tags), scopeCond)

    // (1) The safe mark, before any data: every write numbered up to it has finished, so the docs and events
    // read next hold all of them. Read after the data, it could count a write whose doc the data read missed.
    const safe = await numbers.safe(name, { session: reads.session })
    const mark: DocCursor = { n: safe, id: null }

    // (2) Docs: from the volatile keyset when the round already paged past the safe mark, else from the durable
    // one; above the safe mark too (writes in flight that already wrote their doc). A first load of a filter
    // function source (no snapshot phase) reads every live doc from before the first number.
    const from: DocCursor = cp?.v ?? (cp ? { n: cp.n, id: cp.id } : { n: -1, id: null })
    const base = cp ? scopeCond : and(scopeCond, alive)
    const docs = rules ? await readTagged(base, tags, from, limit, reads) : await readAfter(base, from, limit, null, reads)
    let hasMore = docs.length > limit
    const page = hasMore ? docs.slice(0, limit) : docs

    // Everything read is sent, above the safe mark too. The durable position moves only up to the safe mark,
    // and only on a page read from it; above it the round goes on from `v`.
    let pos: DocCursor = cp ? { n: cp.n, id: cp.id } : from
    let v = cp?.v
    const lastDoc = page.at(-1)
    if (lastDoc) {
      const last = { n: numberOf(lastDoc), id: checkId(lastDoc) }
      if (v) v = last
      else if (last.n <= safe) pos = last
      else {
        // In number order: every doc up to the safe mark after `pos` is in this page.
        pos = latest(compareDocs, pos, mark)
        v = last
      }
    }
    // A short page read from the durable position held every doc up to the safe mark.
    if (!hasMore && !v) pos = latest(compareDocs, pos, mark)

    const changes = await toChanges(page, ctx)

    // (3) Removal events after the position, above the safe mark too; the durable cursor `r` stops at the safe
    // mark, `vr` goes on past it. `ts` is when the log was last read from `r`.
    const top: RemovalCursor = { n: safe, id: END_OF_NUMBER }
    let r: RemovalCursor = cp?.r ?? top
    let vr = cp?.vr
    let ts = cp?.ts ?? at
    if (!hasMore && removals && rules) {
      const ev = await removals.read(name, tags, {
        after: vr ?? r,
        limit: REMOVALS_PER_PULL,
        ...(narrow ?? {}),
        session: reads.session,
      })
      hasMore = ev.more
      if (!vr) {
        // Read from `r` to the end: every event numbered up to the safe mark was scanned, matched or not (the
        // fields an event is matched on never change), so `r` goes to the safe mark and the next round does not
        // scan them again. Cut short by the limit, it goes to the last event read, if that is not past the mark.
        r = latest(compareRemovals, r, ev.more ? earliest(compareRemovals, ev.next!, top) : top)
        // Only a read to the end renews the age: after a cut read, the unread events are as old as before.
        if (!ev.more) ts = at
        if (ev.more && compareRemovals(ev.next!, top) > 0) vr = ev.next!
      } else if (ev.more) vr = ev.next!
      // (4) Departures are checked against the doc as it is now, read after the events: a doc that matches the
      // stream (its write moved it back, or the writer died between the event and the doc) is not deleted.
      const sent = new Set(changes.map((c) => c.id))
      const ids = ev.ids.filter((id) => !sent.has(id))
      if (ids.length > 0) {
        const found = await collection.find(and({ _id: { $in: ids } }, cond, alive), { ...reads, projection: { _id: 1 } }).toArray()
        const still = new Set(found.map((d) => String(d._id)))
        for (const id of ids) if (!still.has(id)) changes.push({ id, deleted: true })
      }
    }
    if (!hasMore && !(removals && rules)) {
      r = latest(compareRemovals, r, top)
      ts = at
    }

    // The ack before the first volatile read caps the stream's ack (a keyset from before `va` existed: 0).
    const volatile = !!(cp?.v || cp?.vr)
    const va = volatile ? (cp?.va ?? 0) : ackedThrough
    const cap = volatile ? { ackCap: va } : {}
    // (5) A page that ends the stream returns the durable position only, never past the safe mark: the next
    // round reads again from it, which catches a write that took a lower number and finished later.
    const durable: Checkpoint = { n: pos.n, id: pos.id, r, a, ts }
    if (!hasMore) return { changes, checkpoint: durable, hasMore, ...cap }
    if (!v && !vr) return { changes, checkpoint: durable, hasMore }
    return { changes, checkpoint: { ...durable, ...(v ? { v } : {}), ...(vr ? { vr } : {}), va }, hasMore, ...cap }
  }

  if (o.writes && !rules) {
    // A filter function cannot tell which fields decide access, so an update could move a doc to another tenant.
    throw new SyncError('bad_request', 'mongoSource: CRUD writes need tag rules (access, tags), not a filter function')
  }
  if (o.writes) source.write = crudWrites(source, rules!, o.writes.allow)
  return source

  /** The CRUD writes; see `writes` in the options. */
  function crudWrites(
    target: TrackedTarget,
    rules: TagRules<Ctx>,
    allow: NonNullable<MongoSourceOptions<Ctx, T>['writes']>['allow'],
  ): SourceWrite<Ctx> {
    /** The caller's own docs with this id, removed ones included. */
    const own = async (ctx: Ctx, id: string): Promise<Query> => and({ _id: id }, await condition(ctx, null, await tagsOf(ctx)))
    const forbidden = (op: string) => new SyncRejected({ code: 'forbidden', message: `${op} not allowed` })
    const writer = (signal?: (keys?: string[]) => void) => tracked(target, signal ? { signal } : {})
    /** Whether the doc would carry one of the caller's tags; a value no rule can read rejects the insert. */
    const mine = async (ctx: Ctx, doc: Doc): Promise<boolean> => {
      let tags: string[]
      try {
        tags = rules.docTags(doc)
      } catch (e) {
        if (e instanceof TagError) throw new SyncRejected({ code: 'bad_request', message: e.message })
        throw e
      }
      const own = new Set(await tagsOf(ctx))
      return tags.some((t) => own.has(t))
    }

    return {
      // `_n` as well: the wire name of the number, whatever the number field (a client's own `_n` is never stored).
      protectedFields: [...new Set([...rules.fields, TAGS, TAGS_VERSION, u, numberField, '_n', ...(removedAt ? [removedAt] : [])])],

      async insert(ctx, doc, w) {
        if (removedAt && doc[removedAt] !== undefined && doc[removedAt] !== null) {
          throw new SyncRejected({ code: 'forbidden_field', message: `field not allowed: ${removedAt}` })
        }
        const exists = async () => {
          if (await collection.findOne(await own(ctx, doc._id), { projection: { _id: 1 } })) return
          throw new SyncRejected({ code: 'conflict', message: `id already exists: ${doc._id}` })
        }
        if (await collection.findOne({ _id: doc._id } as Query, { projection: { _id: 1 } })) return exists()
        if (!(await mine(ctx, doc))) throw forbidden('insert')
        if (!(await allow(ctx, 'insert', doc))) throw forbidden('insert')
        // The number field is stamped over; a client's `_n` (the wire name) is dropped when it is another field.
        const { _n: _, ...rest } = doc
        try {
          await writer(w?.signal).insertOne(numberField === '_n' ? doc : rest)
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
  // A write left a value in a field of the tag rules that no rule can read: the client's doing.
  if (e instanceof TagError) return new SyncRejected({ code: 'bad_request', message: e.message })
  if (!isServerError(e)) return e
  if (e.hasErrorLabel?.('RetryableWriteError') || e.hasErrorLabel?.('TransientTransactionError')) return e
  if (typeof e.code === 'number' && TRANSIENT_CODES.has(e.code)) return e
  return new SyncRejected({ code: 'bad_request', message: e.message })
}
