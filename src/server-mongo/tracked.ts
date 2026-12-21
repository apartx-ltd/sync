import type {
  AnyBulkWriteOperation,
  BulkWriteOptions,
  ClientSession,
  Collection,
  DeleteOptions,
  Document,
  Filter,
  FindOneAndDeleteOptions,
  FindOneAndReplaceOptions,
  FindOneAndUpdateOptions,
  FindOptions,
  InsertOneOptions,
  ReplaceOptions,
  UpdateFilter,
  UpdateOptions,
} from 'mongodb'
import { isDeepStrictEqual } from 'node:util'
import { SyncError, type Doc } from '../protocol'
import type { Numbers } from './numbers'
import type { Removals } from './removals'
import { TAGS, TAGS_VERSION, heldTags, type TagRules } from './tags'
import { writeHooks, type WriteTicket } from './write-hooks'

/** What `tracked()` needs from a source; `mongoSource` provides it. */
export interface TrackedTarget {
  options: {
    collection: Collection<any>
    /** The tag rules every write stamps `_tags` and `_tv` by; `null` (a filter function source): no tags, no departures. */
    rules: TagRules<any> | null
    updatedAt: string
    membershipFields: string[]
    removals?: Removals
    /** Where every write takes its change number. */
    numbers: Numbers
    /** The doc field holding the change number of its last write. */
    numberField: string
    now(): number
  }
}

// Driver options every tracked op passes through. Options that change the shape of what the driver returns
// (`raw`, `explain`, `includeResultMetadata`, ...) would break tracking and are not offered; `raw` and `explain`
// are also refused at runtime on every op, for untyped callers (`trackedCollection`).
type Passed = 'session' | 'comment' | 'writeConcern' | 'maxTimeMS' | 'timeoutMS'

export type TrackedInsertOneOptions = Pick<InsertOneOptions, Passed | 'bypassDocumentValidation'>
/** `batch` is the library's own option (docs per insert, default 1000), never passed to the driver. */
export type TrackedInsertManyOptions = Pick<BulkWriteOptions, Passed | 'bypassDocumentValidation' | 'ordered'> & { batch?: number }
export type TrackedUpdateOptions = Pick<UpdateOptions, Passed | 'arrayFilters' | 'bypassDocumentValidation' | 'collation' | 'hint' | 'let' | 'upsert'>
export type TrackedReplaceOptions = Pick<ReplaceOptions, Passed | 'bypassDocumentValidation' | 'collation' | 'hint' | 'let' | 'sort' | 'upsert'>
/** `batch` is the library's own option (docs per write), never passed to the driver; `upsert` throws. */
export type TrackedUpdateManyOptions = TrackedUpdateOptions & { batch?: number }
export type TrackedFindOneAndUpdateOptions = Pick<
  FindOneAndUpdateOptions,
  Passed | 'arrayFilters' | 'bypassDocumentValidation' | 'collation' | 'hint' | 'let' | 'projection' | 'returnDocument' | 'sort' | 'upsert'
>
export type TrackedFindOneAndDeleteOptions = Pick<FindOneAndDeleteOptions, Passed | 'collation' | 'hint' | 'let' | 'projection' | 'sort'>
export type TrackedDeleteOptions = Pick<DeleteOptions, Passed | 'collation' | 'hint' | 'let'>
/** `batch` is the library's own option (docs per delete), never passed to the driver. */
export type TrackedDeleteManyOptions = TrackedDeleteOptions & { batch?: number }
/** Apply to every operation of the bulk; `ordered: false` is accepted but not honoured (the first failure stops the rest). */
export type TrackedBulkWriteOptions = Pick<BulkWriteOptions, Passed | 'bypassDocumentValidation' | 'let' | 'ordered'>

/** Counts of a tracked bulk write, as the driver's `BulkWriteResult` names them. */
export interface TrackedBulkWriteResult {
  insertedCount: number
  matchedCount: number
  modifiedCount: number
  deletedCount: number
  upsertedCount: number
}

/**
 * Every op takes the driver's options last and passes its `session` to every driver call it makes and to the
 * removal log, so a write and the events describing it commit or abort together.
 */
export interface Tracked {
  insertOne(doc: Document, opts?: TrackedInsertOneOptions): Promise<void>
  /**
   * Stamps and inserts the docs `batch` at a time (default 1000), one driver call and one number per batch;
   * signals each tag once per batch. Every `_id` must be a string. When the driver fails midway (a
   * duplicate key), the docs it did insert are signalled before the error is rethrown, and no later batch runs,
   * whatever `ordered` says.
   */
  insertMany(docs: Document[], opts?: TrackedInsertManyOptions): Promise<void>
  /**
   * Updates the first matching doc; returns 1 when a doc was updated or inserted, else 0. With `upsert`,
   * the `_id` must be a string from the filter's `_id` or from `$setOnInsert._id`.
   */
  updateOne(filter: Filter<Document>, update: UpdateFilter<Document>, opts?: TrackedUpdateOptions): Promise<number>
  /**
   * Replaces the first matching doc whole (its `_id` is kept, `updatedAt` stamped); returns 1 when a doc was
   * replaced or inserted, else 0. With `upsert`, the `_id` must be a string from the filter's `_id` or the doc's `_id`.
   */
  replaceOne(filter: Filter<Document>, doc: Document, opts?: TrackedReplaceOptions): Promise<number>
  /**
   * Updates the docs matching the filter when it is read, each once: a doc changed by another writer before its
   * write is read again and updated if it still matches, else left out. Returns the count updated. `upsert` is not
   * supported. `collation`, `let` and `hint` apply to the read that selects the docs.
   */
  updateMany(filter: Filter<Document>, update: UpdateFilter<Document>, opts?: TrackedUpdateManyOptions): Promise<number>
  /**
   * Returns what the driver would return for the same `returnDocument`, `projection`, `sort`, `upsert`. The
   * projection must not reach inside a tracked field (a sub-path, `$slice`, `$elemMatch` on it).
   * `includeResultMetadata` is refused.
   */
  findOneAndUpdate(filter: Filter<Document>, update: UpdateFilter<Document>, opts?: TrackedFindOneAndUpdateOptions): Promise<Document | null>
  /**
   * Returns the deleted doc as the driver would (the caller's `projection` honoured) and logs its removal.
   * `includeResultMetadata` is refused.
   */
  findOneAndDelete(filter: Filter<Document>, opts?: TrackedFindOneAndDeleteOptions): Promise<Document | null>
  deleteOne(filter: Filter<Document>, opts?: TrackedDeleteOptions): Promise<number>
  /** `collation`, `let` and `hint` apply to the reads that select the docs. */
  deleteMany(filter: Filter<Document>, opts?: TrackedDeleteManyOptions): Promise<number>
  /**
   * Runs `insertOne`, `updateOne`, `updateMany`, `replaceOne`, `deleteOne`, `deleteMany` operations one after
   * another through the tracked methods above (not as one driver bulk). Every operation is checked before any
   * runs: another key, `updateMany` with `upsert`, or an upserting `updateOne` / `replaceOne` without a string `_id`, throws. The first failure stops the rest, whatever `ordered`
   * says; the operations already run stay applied. `modifiedCount` equals `matchedCount`: the `updatedAt` stamp
   * changes every matched doc. Operations are typed over `any` docs: tracked `_id`s are strings, not ObjectIds.
   */
  bulkWrite(ops: AnyBulkWriteOperation<any>[], opts?: TrackedBulkWriteOptions): Promise<TrackedBulkWriteResult>
}

/** The methods of `Tracked`, the only ones `tracked()` exposes; the check below fails to compile when they drift. */
const TRACKED_KEYS = [
  'insertOne',
  'insertMany',
  'updateOne',
  'replaceOne',
  'updateMany',
  'findOneAndUpdate',
  'findOneAndDelete',
  'deleteOne',
  'deleteMany',
  'bulkWrite',
] as const satisfies readonly (keyof Tracked)[]
const trackedKeysComplete: Exclude<keyof Tracked, (typeof TRACKED_KEYS)[number]> extends never ? true : never = true
void trackedKeysComplete

/** Outcome of an internal single-doc update: the matched count and the `_id` of a doc inserted by upsert. */
export interface UpdateOneResult {
  matched: number
  upsertedId?: unknown
}

/** `Tracked` plus internal variants that report upsert details; not exported from the package. */
export interface TrackedInternal extends Tracked {
  updateOneResult(filter: Filter<Document>, update: UpdateFilter<Document>, opts?: TrackedUpdateOptions): Promise<UpdateOneResult>
  replaceOneResult(filter: Filter<Document>, doc: Document, opts?: TrackedReplaceOptions): Promise<UpdateOneResult>
  /** `bulkWrite` plus the `_id`s inserted and upserted, keyed by the op's index in `ops`, as the driver reports them. */
  bulkWriteResult(ops: AnyBulkWriteOperation<any>[], opts?: TrackedBulkWriteOptions): Promise<BulkWriteIdsResult>
}

/** Counts of a bulk write plus the `_id`s it inserted and upserted, keyed by op index. */
export interface BulkWriteIdsResult extends TrackedBulkWriteResult {
  insertedIds: Record<number, unknown>
  upsertedIds: Record<number, unknown>
}

const BULK_OPS = new Set(['insertOne', 'updateOne', 'updateMany', 'replaceOne', 'deleteOne', 'deleteMany'])

const UPSERT_ID = 'upsert needs a string _id in the filter or in $setOnInsert'

/** Conditional writes of one doc before giving up with `retry`. */
const ATTEMPTS = 20
/** A step's answer: the doc changed under the write, read it again. */
const AGAIN = Symbol('again')
const DUPLICATE_KEY = 11000

const isOn = (v: unknown) => (typeof v === 'number' || typeof v === 'boolean') && Boolean(v)
const isOff = (v: unknown) => (typeof v === 'number' || typeof v === 'boolean') && !v

const defined = <T extends object>(o: T): T => Object.fromEntries(Object.entries(o).filter(([, v]) => v !== undefined)) as T

type ReadInput = Pick<TrackedDeleteOptions, Passed | 'collation' | 'hint' | 'let'>

/** Options for a read of the caller's filter: what decides which docs match it, plus the session and limits. */
const filterRead = (o: ReadInput): FindOptions =>
  defined({ session: o.session, collation: o.collation, hint: o.hint, let: o.let, comment: o.comment, maxTimeMS: o.maxTimeMS, timeoutMS: o.timeoutMS })

type WriteInput = Pick<UpdateOptions, Passed | 'arrayFilters' | 'bypassDocumentValidation' | 'collation' | 'let'>

/**
 * Options for the conditional write of one doc found by `_id` and number: what the caller's filter and modifier
 * need (collation, let, arrayFilters), not the read's hint or sort. Its time is capped at `capMs`: a write must
 * end before the number it carries can be reaped.
 */
const docWrite = (o: WriteInput, capMs: number) =>
  defined({
    session: o.session,
    comment: o.comment,
    writeConcern: o.writeConcern,
    bypassDocumentValidation: o.bypassDocumentValidation,
    arrayFilters: o.arrayFilters,
    collation: o.collation,
    let: o.let,
    ...capped(o, capMs),
  })

/** The caller's time limit, not longer than `capMs`; `timeoutMS` when the caller uses it, `maxTimeMS` otherwise. */
const capped = (o: { maxTimeMS?: number; timeoutMS?: number }, capMs: number) =>
  o.timeoutMS !== undefined
    ? { timeoutMS: o.timeoutMS > 0 ? Math.min(o.timeoutMS, capMs) : capMs }
    : { maxTimeMS: o.maxTimeMS ? Math.min(o.maxTimeMS, capMs) : capMs }

const refuseMetadata = (opts: object) => {
  if ((opts as { includeResultMetadata?: unknown }).includeResultMetadata) {
    throw new Error('includeResultMetadata is not supported: tracking reads the returned doc')
  }
}

/**
 * `raw` and `explain` change what the driver returns; refused on every op, for untyped callers too. `explain` is
 * refused whenever given: the driver explains on any non-null value, `false` included.
 */
const refuseShape = (opts: object | undefined) => {
  const o = (opts ?? {}) as { raw?: unknown; explain?: unknown }
  if (o.raw) throw new Error('raw is not supported: tracking reads what the driver returns')
  if (o.explain !== undefined && o.explain !== null) throw new Error('explain is not supported: tracking reads what the driver returns')
}

/**
 * Runs `fn` on every item, at most `width` at a time, and answers once every started call has settled: a
 * write must not land after the number it carries is released. After a failure (a throw of `fn` itself included,
 * such as `ticket.assertAlive()` before the write) no further item starts; an item not started has no result
 * (`undefined`). For an application's own write layer writing many docs under one ticket.
 *
 * @internal Exported for the package's Meteor layer; may change without notice.
 */
export async function settleAll<T, R>(items: T[], width: number, fn: (item: T) => Promise<R>): Promise<(PromiseSettledResult<R> | undefined)[]> {
  const out: (PromiseSettledResult<R> | undefined)[] = new Array(items.length).fill(undefined)
  let next = 0
  let failed = false
  const worker = async () => {
    while (!failed && next < items.length) {
      const i = next++
      try {
        out[i] = { status: 'fulfilled', value: await fn(items[i]) }
      } catch (reason) {
        failed = true
        out[i] = { status: 'rejected', reason }
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(width, items.length) }, worker))
  return out
}

/** The `_id`s a failed bulk insert did insert, keyed by the index of the doc; `undefined` when the error says nothing. */
const insertedBefore = (e: unknown): Record<number, unknown> | undefined => {
  const ids = e !== null && typeof e === 'object' ? (e as { insertedIds?: unknown }).insertedIds : undefined
  return ids !== null && typeof ids === 'object' ? (ids as Record<number, unknown>) : undefined
}

/**
 * Merges the tracking fields into a caller's projection so one driver call serves both; `strip` lists the
 * tracking fields to delete from the result before handing it back. Throws when the caller's projection
 * reaches inside a tracked field (the two cannot be merged without a path collision).
 */
function mergeProjection(tracking: string[], caller?: Document): { projection?: Document; strip: string[] } {
  if (!caller || Object.keys(caller).length === 0) return { projection: undefined, strip: [] }
  const projection: Document = { ...caller }
  const strip: string[] = []
  // MongoDB's mode: a truthy value, an expression or `$elemMatch` on a field selects inclusion; `$slice` and `$meta`
  // alone do not decide it; a truthy `_id` with no excluded field is inclusion too (`{ _id: 1 }` returns only `_id`).
  const neutral = (v: unknown) =>
    v !== null && typeof v === 'object' && !Array.isArray(v) && Object.keys(v).length === 1 && ('$slice' in v || '$meta' in v)
  const fields = Object.entries(caller).filter(([k]) => k !== '_id')
  const inclusion =
    fields.some(([, v]) => !isOff(v) && !neutral(v)) || (isOn(caller._id) && !fields.some(([, v]) => isOff(v)))
  for (const f of tracking) {
    if (f === '_id') {
      if (isOff(caller._id)) {
        delete projection._id
        strip.push('_id')
      }
      continue
    }
    const keys = Object.keys(caller).filter((k) => k === f || f.startsWith(`${k}.`) || k.startsWith(`${f}.`))
    const covered = keys.some((k) => (k === f || f.startsWith(`${k}.`)) && (inclusion ? isOn(caller[k]) : false))
    if (covered) continue
    if (keys.some((k) => k.startsWith(`${f}.`) || (k !== f && isOff(caller[k])) || (!isOn(caller[k]) && !isOff(caller[k])))) {
      throw new Error(`the projection must not reach inside the tracked field ${f}`)
    }
    if (inclusion) {
      projection[f] = 1
      strip.push(f)
      continue
    }
    if (keys.includes(f)) {
      delete projection[f]
      strip.push(f)
    }
  }
  return { projection, strip }
}

const stripPaths = (doc: Document | null, paths: string[]) => {
  if (!doc || paths.length === 0) return doc
  const out: Document = { ...doc }
  for (const path of paths) {
    const parts = path.split('.')
    let node: any = out
    for (let i = 0; i < parts.length - 1 && node; i++) {
      node[parts[i]] = node[parts[i]] && typeof node[parts[i]] === 'object' ? { ...node[parts[i]] } : node[parts[i]]
      node = node[parts[i]]
    }
    if (node && typeof node === 'object') delete node[parts[parts.length - 1]]
  }
  return out
}

/**
 * Write wrappers that stamp `updatedAt` and the change number, and log removals and scope moves.
 * - `updatedAt` and the number field supplied by the caller are overwritten.
 * - A write of one doc takes a number, reads the doc, logs its departure when it may leave its tags or scope
 *   (as a write over a doc tagged under other rules does: it tags the doc anew), then writes it only if it still
 *   carries the number and rules version it was read with; when another write got there first it reads again (up
 *   to 20 attempts, then `SyncError('retry')`). A doc's number only grows. The number is released whatever
 *   happens; a departure logged for a write that then failed is harmless.
 * - An upsert that finds no doc inserts only (it never updates a doc it did not read); a duplicate key from a
 *   doc inserted meanwhile that the filter matches makes it an update.
 * - `insertMany`, `updateMany` and `deleteMany` work in batches (`batch`, default 1000), one number per batch. A batch's
 *   departures are all logged before any doc of it is written; then every doc is written on its own condition
 *   (the number it was read with). The docs whose condition missed are read again and written in another pass,
 *   so a non-idempotent modifier (`$inc`) applies once per doc; a doc that no longer matches the filter when read
 *   again is dropped. After 20 passes the call fails with `SyncError('retry')`.
 * - `deleteMany` reads the filter through one cursor, holds one batch in memory, then repeats the read until it is
 *   empty to catch docs that started matching meanwhile. `updateMany` holds the projections of all matching docs,
 *   then writes them batch by batch; docs that start matching meanwhile are not chased. A failure midway leaves the
 *   batches already done done; a re-run of `deleteMany` finishes the rest.
 * - A batch's ids go in one `$in`: keep `batch` in the thousands; hundreds of thousands hit the 16 MB BSON
 *   document limit.
 * - A write that may have landed after this process could be declared dead (a pause, a write slow to land, a
 *   transaction committed late) has its docs stamped again under a fresh number, and its departures logged again,
 *   before its number goes (see `WriteTicket.release`).
 */
export function tracked(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): Tracked {
  const t = trackedInternal(target, o)
  // Only the public methods: the internal variants must not leak through a spread or an `Object.keys`.
  return Object.fromEntries(TRACKED_KEYS.map((k) => [k, t[k]])) as unknown as Tracked
}

/** `tracked()` with the internal variants; used inside the package only. */
export function trackedInternal(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): TrackedInternal {
  const { collection, rules, membershipFields, numbers, numberField } = target.options
  const hooks = writeHooks(target, o)
  const projection = hooks.projection
  const trackingFields = Object.keys(projection)
  const capMs = numbers.writeTimeoutMs
  // No doc carries a negative number: an upsert filtered by this as well can only insert.
  const absent = { [numberField]: { $lt: 0 } }
  // A replacement is stamped with its own tags: comparing them covers every field of the rules. Its rules version
  // too: a doc tagged under other rules is tagged anew, its departure logged with every tag it had.
  const scopeFields = rules ? [TAGS, TAGS_VERSION, ...membershipFields] : []
  /** A stamp for checking a doc or modifier before any driver call; the result is discarded. */
  const probe = { n: 0 }

  /** The caller's filter narrowed to the doc read and to the number it was read with. */
  const at = (filter: Filter<Document>, before: Document): Filter<Document> => ({
    $and: [filter, { _id: before._id }, hooks.unchanged(before as Doc)],
  })

  /**
   * One doc's write: a number, `step` repeated while it answers `AGAIN` (the doc changed under it), the number
   * released whatever happens.
   */
  const once = async <R>(session: ClientSession | undefined, step: (ticket: WriteTicket) => Promise<R | typeof AGAIN>): Promise<R> => {
    const ticket = await hooks.begin(session ? { session } : {})
    try {
      for (let i = 0; i < ATTEMPTS; i++) {
        const r = await step(ticket)
        if (r !== AGAIN) return r
      }
      throw new SyncError('retry', `${collection.collectionName}: the doc changed under ${ATTEMPTS} attempts to write it`)
    } finally {
      await ticket.release()
    }
  }

  /**
   * The doc as a write answered it (hidden by the write), tagged by `settleTags`: the tags, the rules version and the
   * number it stamped in place of the hiding ones (fields the doc holds only). When another writer settled the doc
   * first (or removed it) the tags and number are read from the doc as it is, never the reserved ones. `before`: the
   * doc as read before the write; should settling fail, its tags are signalled (the write took the doc out of them).
   */
  const settled = async (doc: Document, id: unknown, ticket: WriteTicket, session: ClientSession | undefined, before?: Document): Promise<Document> => {
    let s: { _tags: string[]; _tv?: number; n?: number } | null
    try {
      s = await hooks.settleTags(id, ticket, session ? { session } : {})
      if (!s) {
        const now = await collection.findOne({ _id: id }, { projection: { [TAGS]: 1, [TAGS_VERSION]: 1, [numberField]: 1 }, ...(session ? { session } : {}) })
        s = now ? { _tags: heldTags(now[TAGS]), _tv: now[TAGS_VERSION], n: now[numberField] } : { _tags: heldTags(doc[TAGS]) }
      }
    } catch (e) {
      if (before) hooks.removed([before as Doc])
      throw e
    }
    return {
      ...doc,
      ...(TAGS in doc ? { [TAGS]: s._tags } : {}),
      ...(TAGS_VERSION in doc && s._tv !== undefined ? { [TAGS_VERSION]: s._tv } : {}),
      ...(numberField in doc && s.n !== undefined ? { [numberField]: s.n } : {}),
    }
  }

  /** The doc a write of one doc starts from: the first match of the caller's filter, sort and read options. */
  const readOne = (filter: Filter<Document>, opts: ReadInput & { sort?: FindOptions['sort'] }, fields: Document | undefined) =>
    collection.findOne(filter, { ...filterRead(opts), ...(opts.sort ? { sort: opts.sort } : {}), projection: fields })

  /**
   * An upsert that found no doc: inserts by the caller's filter plus `absent`, so it never updates a doc it did not
   * read. Answers the inserted doc (by `fields`), or `AGAIN` when a doc the filter matches was inserted meanwhile.
   * `own` is the `_id` the upsert names besides the filter's (`$setOnInsert._id`, the replacement's `_id`). `hidden`:
   * an update inserted the doc hidden (see `WriteHooks.update`), and it is tagged before the number goes.
   */
  const insertMissing = async (
    filter: Filter<Document>,
    own: unknown,
    opts: ReadInput & WriteInput,
    ticket: WriteTicket,
    fields: Document | undefined,
    hidden: boolean,
    write: (filter: Filter<Document>, options: FindOneAndUpdateOptions & FindOneAndReplaceOptions) => Promise<Document | null>,
  ): Promise<Document | typeof AGAIN> => {
    // The inserted doc's `_id`: the filter's when it names a string one, else the upsert's own (see requireUpsertId).
    ticket.assertAlive([typeof (filter as Document)._id === 'string' ? (filter as Document)._id : own])
    try {
      const written = await write({ $and: [filter, absent] }, { ...docWrite(opts, capMs), projection: fields, returnDocument: 'after', upsert: true })
      if (!written) return AGAIN
      const after = hidden ? await settled(written, written._id, ticket, opts.session) : written
      hooks.inserted(after as Doc)
      return after
    } catch (e) {
      // A duplicate key on a doc the filter does not match is the caller's, as the driver would throw it.
      if ((e as { code?: unknown }).code !== DUPLICATE_KEY) throw e
      if (!(await readOne(filter, opts, { _id: 1 }))) throw e
      return AGAIN
    }
  }

  /**
   * One batch of a write of many docs under one number. Each pass: `ahead` over the docs, the departures of those
   * `leave` picks logged, `assertAlive`, then `pass` writes every doc conditionally and answers the docs to write
   * again, already read again (those whose condition missed and that still match). Up to 20 passes, then
   * `SyncError('retry')`; the number is released whatever happens.
   */
  const batched = async (
    session: ClientSession | undefined,
    docs: Document[],
    leave: (docs: Document[]) => Document[],
    pass: (docs: Document[], ticket: WriteTicket) => Promise<Document[]>,
  ) => {
    const ticket = await hooks.begin(session ? { session } : {})
    try {
      for (let i = 0; docs.length > 0; i++) {
        if (i === ATTEMPTS) throw new SyncError('retry', `${collection.collectionName}: the docs changed under ${ATTEMPTS} attempts to write them`)
        await ticket.ahead(docs as Doc[])
        const leaving = leave(docs)
        if (leaving.length > 0) await hooks.leaving(leaving as Doc[], ticket, { session })
        ticket.assertAlive(docs.map((d) => d._id))
        docs = await pass(docs, ticket)
      }
    } finally {
      await ticket.release()
    }
  }

  /** The docs of `docs` that still match the filter, read again by `_id` (the caller's hint is for the filter alone). */
  const reread = (filter: Filter<Document>, opts: ReadInput, docs: Document[]) =>
    collection.find({ $and: [filter, { _id: { $in: docs.map((d) => d._id) } }] }, { ...filterRead({ ...opts, hint: undefined }), projection }).toArray()

  const batchSize = (batch = 1000) => {
    if (!Number.isInteger(batch) || batch < 1) throw new Error('batch must be an integer >= 1')
    return batch
  }

  // A modifier with no `$` key at all is a whole document: updateOne treats it as a replacement.
  const isReplacement = (u: unknown) =>
    u !== null && typeof u === 'object' && !Array.isArray(u) && Object.keys(u).length > 0 && Object.keys(u).every((k) => !k.startsWith('$'))

  /** The modifier stamped; `before`, the doc read for the write, decides whether it hides the doc (see `WriteHooks.retags`). */
  const stamp = (update: UpdateFilter<Document>, t: { n: number }, before?: Document) =>
    hooks.update(update as Record<string, unknown>, t, before as Doc | undefined) as UpdateFilter<Document>
  const movesDoc = (u: UpdateFilter<Document>, before: Document) => hooks.moves(u as Record<string, unknown>, before as Doc)
  const retagsDoc = (u: UpdateFilter<Document>, before: Document) => hooks.retags(u as Record<string, unknown>, before as Doc)

  const requireUpsertId = (filter: Filter<Document>, id: unknown) => {
    if (typeof (filter as Document)._id !== 'string' && typeof id !== 'string') throw new SyncError('bad_request', UPSERT_ID)
  }

  const replaceOneResult: TrackedInternal['replaceOneResult'] = async (filter, doc, opts = {}) => {
    refuseShape(opts)
    if (opts.upsert) requireUpsertId(filter, (doc as Document)._id)
    hooks.replace(doc, probe)
    return once(opts.session, async (ticket) => {
      const before = await readOne(filter, opts, projection)
      if (!before) {
        if (!opts.upsert) return { matched: 0 }
        // Tagged under the `_id` it is inserted with: the filter's when a string, else its own (see requireUpsertId).
        const id = typeof (filter as Document)._id === 'string' ? (filter as Document)._id : (doc as Document)._id
        const after = await insertMissing(filter, (doc as Document)._id, opts, ticket, projection, false, (f, w) => collection.findOneAndReplace(f, hooks.replace(doc, ticket, { id }), w))
        return after === AGAIN ? AGAIN : { matched: 0, upsertedId: after._id }
      }
      await ticket.ahead([before as Doc])
      const replacement = hooks.replace(doc, ticket, { id: before._id })
      // The replacement names every tracked field it keeps: a departure is logged only when one changes.
      if (scopeFields.some((f) => !isDeepStrictEqual(before[f], replacement[f]))) await hooks.leaving([before as Doc], ticket, { session: opts.session })
      ticket.assertAlive([before._id])
      const after = await collection.findOneAndReplace(at(filter, before), replacement, { ...docWrite(opts, capMs), projection, returnDocument: 'after' })
      if (!after) return AGAIN
      hooks.updated([before as Doc], [after as Doc])
      return { matched: 1 }
    })
  }

  const updateOneResult: TrackedInternal['updateOneResult'] = async (filter, u, opts = {}) => {
    refuseShape(opts)
    if (isReplacement(u)) return replaceOneResult(filter, u as Document, opts)
    if (opts.upsert) requireUpsertId(filter, (u as Document).$setOnInsert?._id)
    stamp(u, probe)
    return once(opts.session, async (ticket) => {
      const before = await readOne(filter, opts, projection)
      if (!before) {
        if (!opts.upsert) return { matched: 0 }
        const after = await insertMissing(filter, (u as Document).$setOnInsert?._id, opts, ticket, projection, !!rules, (f, w) => collection.findOneAndUpdate(f, stamp(u, ticket), w))
        return after === AGAIN ? AGAIN : { matched: 0, upsertedId: after._id }
      }
      await ticket.ahead([before as Doc])
      if (movesDoc(u, before)) await hooks.leaving([before as Doc], ticket, { session: opts.session })
      ticket.assertAlive([before._id])
      const written = await collection.findOneAndUpdate(at(filter, before), stamp(u, ticket, before), { ...docWrite(opts, capMs), projection, returnDocument: 'after' })
      if (!written) return AGAIN
      const after = retagsDoc(u, before) ? await settled(written, before._id, ticket, opts.session, before) : written
      hooks.updated([before as Doc], [after as Doc])
      return { matched: 1 }
    })
  }

  /** Deletes the first doc of the filter; answers it as read before the delete (by `fields`), or null when none matched. */
  const deleteFirst = (filter: Filter<Document>, opts: ReadInput & { sort?: FindOptions['sort'] }, fields: Document | undefined) =>
    once(opts.session, async (ticket) => {
      const before = await readOne(filter, opts, fields)
      if (!before) return null
      await ticket.ahead([before as Doc])
      await hooks.leaving([before as Doc], ticket, { session: opts.session })
      ticket.assertAlive([before._id])
      const gone = await collection.findOneAndDelete(at(filter, before), { ...docWrite(opts, capMs), projection: { _id: 1 } })
      if (!gone) return AGAIN
      hooks.removed([before as Doc])
      return before
    })

  const counted = (r: UpdateOneResult) => (r.upsertedId === undefined ? r.matched : 1)

  const self: TrackedInternal = {
    updateOneResult,
    replaceOneResult,

    async insertOne(doc, opts = {}) {
      refuseShape(opts)
      hooks.insert(doc as Doc, probe)
      const ticket = await hooks.begin(opts.session ? { session: opts.session } : {})
      try {
        const stamped = hooks.insert(doc as Doc, ticket)
        ticket.assertAlive([stamped._id])
        await collection.insertOne(stamped, { ...opts, ...capped(opts, capMs) })
        hooks.inserted(stamped)
      } finally {
        await ticket.release()
      }
    },

    async insertMany(docs, opts = {}) {
      refuseShape(opts)
      const { batch, ...driver } = opts
      const size = batchSize(batch)
      for (const d of docs) hooks.insert(d as Doc, probe)
      // One number per batch: a pull stopped inside one number reads all its docs again.
      for (let i = 0; i < docs.length; i += size) {
        const ticket = await hooks.begin(opts.session ? { session: opts.session } : {})
        try {
          const stamped = docs.slice(i, i + size).map((d) => hooks.insert(d as Doc, ticket))
          ticket.assertAlive(stamped.map((d) => d._id))
          try {
            await collection.insertMany(stamped, { ...driver, ...capped(driver, capMs) })
          } catch (e) {
            // A bulk write error names the docs that did go in (by their index); they are signalled all the same.
            const ids = insertedBefore(e)
            if (ids) hooks.touched(Object.keys(ids).map((k) => stamped[Number(k)]).filter((d) => d !== undefined))
            throw e
          }
          hooks.touched(stamped)
        } finally {
          await ticket.release()
        }
      }
    },

    async replaceOne(filter, doc, opts) {
      return counted(await replaceOneResult(filter, doc, opts))
    },

    async updateOne(filter, u, opts) {
      return counted(await updateOneResult(filter, u, opts))
    },

    async findOneAndUpdate(filter, u, opts = {}) {
      refuseMetadata(opts)
      refuseShape(opts)
      const { returnDocument = 'before', projection: callerProjection, ...rest } = opts
      const { session } = rest
      if (rest.upsert) requireUpsertId(filter, (u as Document).$setOnInsert?._id)
      const merged = mergeProjection(trackingFields, callerProjection)
      stamp(u, probe)
      const wantBefore = returnDocument === 'before'
      // One read: the doc before (with the caller's fields when they want it back); the write answers the doc after.
      // The write is conditional on the number read, so the doc read is the doc the write changed.
      const afterFields = wantBefore ? projection : merged.projection
      return once(session, async (ticket) => {
        const before = await readOne(filter, rest, wantBefore ? merged.projection : projection)
        if (!before) {
          if (!rest.upsert) return null
          const after = await insertMissing(filter, (u as Document).$setOnInsert?._id, rest, ticket, afterFields, !!rules, (f, w) => collection.findOneAndUpdate(f, stamp(u, ticket), w))
          if (after === AGAIN) return AGAIN
          return wantBefore ? null : stripPaths(after, merged.strip)
        }
        await ticket.ahead([before as Doc])
        if (movesDoc(u, before)) await hooks.leaving([before as Doc], ticket, { session })
        ticket.assertAlive([before._id])
        const written = await collection.findOneAndUpdate(at(filter, before), stamp(u, ticket, before), {
          ...docWrite(rest, capMs),
          projection: afterFields,
          returnDocument: 'after',
        })
        if (!written) return AGAIN
        const after = retagsDoc(u, before) ? await settled(written, before._id, ticket, session, before) : written
        hooks.updated([before as Doc], [after as Doc])
        return stripPaths(wantBefore ? before : after, merged.strip)
      })
    },

    async findOneAndDelete(filter, opts = {}) {
      refuseMetadata(opts)
      refuseShape(opts)
      const merged = mergeProjection(trackingFields, opts.projection)
      return deleteFirst(filter, opts, merged.projection).then((doc) => stripPaths(doc, merged.strip))
    },

    async updateMany(filter, u, opts = {}) {
      refuseShape(opts)
      if (opts.upsert) throw new Error('updateMany: upsert is not supported')
      const { batch, upsert: _, hint: __, ...write } = opts
      const size = batchSize(batch)
      const { session } = opts
      stamp(u, probe)
      // Read once, whole: a doc still matching after its write must not come round again in a later batch.
      const before = await collection.find(filter, { ...filterRead(opts), projection }).toArray()
      // Without a session the writes of a pass run side by side; a session takes one operation at a time.
      const width = session ? 1 : 16
      let matched = 0
      // Each doc decides for itself: one tagged under other rules is hidden and tagged anew, its batch-mates are not.
      const moving = (docs: Document[]) => docs.filter((d) => movesDoc(u, d))
      for (let i = 0; i < before.length; i += size) {
        await batched(session, before.slice(i, i + size), moving, async (docs, ticket) => {
          // One conditional write per doc: its answer says whether this doc was written, so only the missed retry.
          // Liveness is checked right before each write: a pause mid-pass must not start writes under a reaped number.
          const results = await settleAll(docs, width, (d) => {
            ticket.assertAlive([d._id])
            return collection.findOneAndUpdate(at(filter, d), stamp(u, ticket, d), {
              ...docWrite(write, capMs),
              projection: movesDoc(u, d) ? projection : { _id: 1 },
              returnDocument: 'after',
            })
          })
          const written: Document[] = []
          const after: Document[] = []
          const missed: Document[] = []
          let failure: PromiseRejectedResult | undefined
          for (const [k, r] of results.entries()) {
            if (r?.status === 'rejected') failure ??= r
            else if (r?.value) {
              written.push(docs[k])
              after.push(r.value)
            } else if (r) missed.push(docs[k])
          }
          matched += written.length
          // The docs written hidden are tagged before the number goes (a failure is thrown after the signal).
          for (const [k, d] of written.entries()) {
            if (!retagsDoc(u, d)) continue
            try {
              after[k] = await settled(after[k], d._id, ticket, session)
            } catch (e) {
              failure ??= { status: 'rejected', reason: e }
            }
          }
          // A doc that cannot move was answered by its `_id` alone: only the tags it had are signalled.
          hooks.updated(written as Doc[], after as Doc[])
          if (failure) throw failure.reason
          return missed.length === 0 ? [] : reread(filter, opts, missed)
        })
      }
      return matched
    },

    async deleteOne(filter, opts = {}) {
      refuseShape(opts)
      return (await deleteFirst(filter, opts, projection)) ? 1 : 0
    },

    async deleteMany(filter, opts = {}) {
      refuseShape(opts)
      const { batch, hint: _, ...write } = opts
      const { session } = opts
      const size = batchSize(batch)
      const read = filterRead(opts)
      const { collation, ...rest } = write
      const bulk = { ...defined({ session, comment: rest.comment, writeConcern: rest.writeConcern, let: rest.let }), ...capped(rest, capMs), ordered: false }
      // Deletes one batch under one number, its departures logged first; signals; returns the deleted count.
      const removeBatch = async (first: Document[]) => {
        let count = 0
        await batched(session, first, (docs) => docs, async (docs) => {
          // One delete per doc, conditional on the number read: deletes are idempotent, so the docs still there
          // after the bulk are the ones whose condition missed.
          const ops = docs.map((d) => ({ deleteOne: { filter: at(filter, d), ...(collation ? { collation } : {}) } }))
          let res
          try {
            res = await collection.bulkWrite(ops, bulk)
          } catch (e) {
            // Some docs went and which is unknown: signal them all.
            hooks.removed(docs as Doc[])
            throw e
          }
          count += res.deletedCount
          if (res.deletedCount === docs.length) {
            hooks.removed(docs as Doc[])
            return []
          }
          const left = await reread(filter, opts, docs)
          const kept = new Set(left.map((d) => String(d._id)))
          hooks.removed(docs.filter((d) => !kept.has(String(d._id))) as Doc[])
          return left
        })
        return count
      }
      let deleted = 0
      // One cursor over the filter: an unindexed filter is scanned once, not once per batch.
      const cursor = collection.find(filter, { ...read, projection }).batchSize(size)
      try {
        let docs: Document[] = []
        for await (const doc of cursor) {
          docs.push(doc)
          if (docs.length < size) continue
          deleted += await removeBatch(docs)
          docs = []
        }
        if (docs.length > 0) deleted += await removeBatch(docs)
      } finally {
        await cursor.close()
      }
      // Docs that started matching during the run: repeat until the filter reads empty.
      for (;;) {
        const docs = await collection.find(filter, { ...read, projection }).limit(size).toArray()
        if (docs.length === 0) return deleted
        deleted += await removeBatch(docs)
      }
    },

    async bulkWrite(ops, opts) {
      const { insertedIds: _, upsertedIds: __, ...counts } = await self.bulkWriteResult(ops, opts)
      return counts
    },

    async bulkWriteResult(ops, opts = {}) {
      // Checked whole before anything runs, so a bad operation late in the list writes nothing.
      refuseShape(opts)
      for (const op of ops) {
        const keys = Object.keys(op ?? {})
        if (keys.length !== 1 || !BULK_OPS.has(keys[0])) throw new Error(`bulkWrite: unsupported operation ${keys.join(',')}`)
        refuseShape((op as Record<string, object>)[keys[0]])
        // The rules the op's own method applies to its document; the stamped results are discarded.
        if ('insertOne' in op) hooks.insert(op.insertOne.document as Doc, probe)
        if ('replaceOne' in op) hooks.replace(op.replaceOne.replacement as Document, probe)
        if ('updateOne' in op && !isReplacement(op.updateOne.update)) stamp(op.updateOne.update as UpdateFilter<Document>, probe)
        if ('updateMany' in op) stamp(op.updateMany.update as UpdateFilter<Document>, probe)
        if ('updateMany' in op && op.updateMany.upsert) throw new Error('updateMany: upsert is not supported')
        if ('updateOne' in op && op.updateOne.upsert) {
          const u = op.updateOne.update as Document
          requireUpsertId(op.updateOne.filter, isReplacement(u) ? u._id : u.$setOnInsert?._id)
        }
        if ('replaceOne' in op && op.replaceOne.upsert) requireUpsertId(op.replaceOne.filter, (op.replaceOne.replacement as Document)._id)
      }
      const { ordered: _, ...shared } = opts
      const { let: __, ...insertShared } = shared
      const { bypassDocumentValidation: ___, ...deleteShared } = shared
      const res: BulkWriteIdsResult = {
        insertedCount: 0,
        matchedCount: 0,
        modifiedCount: 0,
        deletedCount: 0,
        upsertedCount: 0,
        insertedIds: {},
        upsertedIds: {},
      }
      const add = (i: number, r: UpdateOneResult) => {
        res.matchedCount += r.matched
        res.modifiedCount += r.matched
        if (r.upsertedId === undefined) return
        res.upsertedCount++
        res.upsertedIds[i] = r.upsertedId
      }
      for (const [i, op] of ops.entries()) {
        if ('insertOne' in op) {
          await self.insertOne(op.insertOne.document, insertShared)
          res.insertedCount++
          res.insertedIds[i] = op.insertOne.document._id
        } else if ('updateOne' in op) {
          const { filter, update, ...o } = op.updateOne
          add(i, await updateOneResult(filter, update as UpdateFilter<Document>, { ...shared, ...o }))
        } else if ('replaceOne' in op) {
          const { filter, replacement, ...o } = op.replaceOne
          add(i, await replaceOneResult(filter, replacement, { ...shared, ...o }))
        } else if ('updateMany' in op) {
          const { filter, update, ...o } = op.updateMany
          add(i, { matched: await self.updateMany(filter, update as UpdateFilter<Document>, { ...shared, ...o }) })
        } else if ('deleteOne' in op) {
          const { filter, ...o } = op.deleteOne
          res.deletedCount += await self.deleteOne(filter, { ...deleteShared, ...o })
        } else {
          const { filter, ...o } = op.deleteMany
          res.deletedCount += await self.deleteMany(filter, { ...deleteShared, ...o })
        }
      }
      return res
    },
  }
  return self
}
