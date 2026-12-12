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
import { SyncError, type Doc } from '../protocol'
import type { Removals } from './removals'
import { writeHooks } from './write-hooks'

/** What `tracked()` needs from a source; `mongoSource` provides it. */
export interface TrackedTarget {
  options: {
    collection: Collection<any>
    accessField?: string
    updatedAt: string
    membershipFields: string[]
    removals?: Removals
    now(): number
  }
}

// Driver options every tracked op passes through. Options that change the shape of what the driver returns
// (`raw`, `explain`, `includeResultMetadata`, ...) would break tracking and are not offered; `raw` and `explain`
// are also refused at runtime on every op, for untyped callers (`trackedCollection`).
type Passed = 'session' | 'comment' | 'writeConcern' | 'maxTimeMS' | 'timeoutMS'

export type TrackedInsertOneOptions = Pick<InsertOneOptions, Passed | 'bypassDocumentValidation'>
export type TrackedInsertManyOptions = Pick<BulkWriteOptions, Passed | 'bypassDocumentValidation' | 'ordered'>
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
   * Stamps and inserts every doc in one driver call; signals each access key once. Every `_id` must be a string.
   * When the driver fails midway (a duplicate key), the docs it did insert are signalled before the error is rethrown.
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
  /** `upsert` is not supported. `collation`, `let` and `hint` apply to the read that selects the docs. */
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

const isOn = (v: unknown) => (typeof v === 'number' || typeof v === 'boolean') && Boolean(v)
const isOff = (v: unknown) => (typeof v === 'number' || typeof v === 'boolean') && !v

const defined = <T extends object>(o: T): T => Object.fromEntries(Object.entries(o).filter(([, v]) => v !== undefined)) as T

type ReadInput = Pick<TrackedDeleteOptions, Passed | 'collation' | 'hint' | 'let'>

/** Options for a read of the caller's filter: what decides which docs match it, plus the session and limits. */
const filterRead = (o: ReadInput): FindOptions =>
  defined({ session: o.session, collation: o.collation, hint: o.hint, let: o.let, comment: o.comment, maxTimeMS: o.maxTimeMS, timeoutMS: o.timeoutMS })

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
 * Write wrappers that stamp `updatedAt` and log removals and scope moves.
 * - `updatedAt` supplied by the caller is overwritten.
 * - `deleteMany` works in batches (`batch`, default 1000): it reads the filter through one cursor, holds one
 *   batch in memory, then repeats the read until it is empty to catch docs that started matching meanwhile.
 *   `updateMany` holds the projections of all matching docs, then writes them in chunks of `batch`. A failure
 *   midway leaves the batches already done done; a re-run of `deleteMany` finishes the rest.
 * - A batch's ids go in one `$in`: keep `batch` in the thousands; hundreds of thousands hit the 16 MB BSON
 *   document limit.
 * - If logging a removal fails after the write succeeded, the call rejects although the write is applied;
 *   reconciliation repairs the missing event.
 */
export function tracked(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): Tracked {
  const t = trackedInternal(target, o)
  // Only the public methods: the internal variants must not leak through a spread or an `Object.keys`.
  return Object.fromEntries(TRACKED_KEYS.map((k) => [k, t[k]])) as unknown as Tracked
}

/** `tracked()` with the internal variants; used inside the package only. */
export function trackedInternal(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): TrackedInternal {
  const { collection, accessField } = target.options
  const hooks = writeHooks(target, o)
  const projection = hooks.projection
  const trackingFields = Object.keys(projection)

  const batchSize = (batch = 1000) => {
    if (!Number.isInteger(batch) || batch < 1) throw new Error('batch must be an integer >= 1')
    return batch
  }

  // A modifier with no `$` key at all is a whole document: updateOne treats it as a replacement.
  const isReplacement = (u: unknown) =>
    u !== null && typeof u === 'object' && !Array.isArray(u) && Object.keys(u).length > 0 && Object.keys(u).every((k) => !k.startsWith('$'))

  const stamp = (update: UpdateFilter<Document>) => hooks.update(update as Record<string, unknown>) as UpdateFilter<Document>

  // Reads by `_id` after a write take the session only: the caller's collation or hint is for their filter.
  const afterWrite = async (before: Document[], matched: number, moves: boolean, session: ClientSession | undefined) => {
    if (!accessField) return matched
    if (!moves) {
      hooks.touched(before as Doc[])
      return matched
    }
    const after = await collection.find({ _id: { $in: before.map((d) => d._id) } }, { projection, session }).toArray()
    await hooks.updated(before as Doc[], after as Doc[], { session })
    return matched
  }

  // Under upsert `updatedAt` must not also sit in `$setOnInsert` (a conflict for the driver); the `$set` stamp wins.
  const stampUpsert = (update: UpdateFilter<Document>, upsert: boolean | undefined) => {
    const stamped = stamp(update) as Record<string, any>
    const onInsert = stamped.$setOnInsert as Record<string, unknown> | undefined
    if (!upsert || !onInsert || !(target.options.updatedAt in onInsert)) return stamped as UpdateFilter<Document>
    const { [target.options.updatedAt]: _, ...rest } = onInsert
    return { ...stamped, $setOnInsert: rest } as UpdateFilter<Document>
  }

  const requireUpsertId = (filter: Filter<Document>, id: unknown) => {
    if (typeof (filter as Document)._id !== 'string' && typeof id !== 'string') throw new SyncError('bad_request', UPSERT_ID)
  }

  // After an upsert inserted a doc: read its tracking projection by `_id` and signal its key.
  const afterInsert = async (id: unknown, session: ClientSession | undefined) => {
    if (!accessField) return
    const doc = await collection.findOne({ _id: id }, { projection, session })
    if (doc) hooks.inserted(doc as Doc)
  }

  const replaceOneResult: TrackedInternal['replaceOneResult'] = async (filter, doc, opts = {}) => {
    refuseShape(opts)
    if (opts.upsert) requireUpsertId(filter, (doc as Document)._id)
    const replacement = hooks.replace(doc)
    const res = await collection.findOneAndReplace(filter, replacement, {
      // The driver types `hint` of findOneAnd* as a document only; the server takes an index name too.
      ...(opts as FindOneAndReplaceOptions),
      projection,
      returnDocument: 'before',
      includeResultMetadata: true,
    })
    const before = res.value
    if (!before) {
      const upsertedId = res.lastErrorObject?.upserted
      if (upsertedId === undefined) return { matched: 0 }
      hooks.inserted({ ...replacement, _id: upsertedId } as Doc)
      return { matched: 0, upsertedId }
    }
    await hooks.updated([before as Doc], [{ ...replacement, _id: before._id } as Doc], { session: opts.session })
    return { matched: 1 }
  }

  const updateOneResult: TrackedInternal['updateOneResult'] = async (filter, u, opts = {}) => {
    refuseShape(opts)
    if (isReplacement(u)) return replaceOneResult(filter, u as Document, opts)
    if (opts.upsert) requireUpsertId(filter, (u as Document).$setOnInsert?._id)
    const stamped = stampUpsert(u, opts.upsert)
    const res = await collection.findOneAndUpdate(filter, stamped, {
      ...(opts as FindOneAndUpdateOptions),
      projection,
      returnDocument: 'before',
      upsert: Boolean(opts.upsert),
      includeResultMetadata: true,
    })
    const before = res.value
    if (!before) {
      const upsertedId = res.lastErrorObject?.upserted
      if (upsertedId === undefined) return { matched: 0 }
      await afterInsert(upsertedId, opts.session)
      return { matched: 0, upsertedId }
    }
    return { matched: await afterWrite([before], 1, hooks.moves(u as Record<string, unknown>), opts.session) }
  }

  const counted = (r: UpdateOneResult) => (r.upsertedId === undefined ? r.matched : 1)

  const self: TrackedInternal = {
    updateOneResult,
    replaceOneResult,

    async insertOne(doc, opts = {}) {
      refuseShape(opts)
      const stamped = hooks.insert(doc as Doc)
      await collection.insertOne(stamped, opts)
      hooks.inserted(stamped)
    },

    async insertMany(docs, opts = {}) {
      refuseShape(opts)
      const stamped = docs.map((d) => hooks.insert(d as Doc))
      if (stamped.length === 0) return
      try {
        await collection.insertMany(stamped, opts)
      } catch (e) {
        // A bulk write error names the docs that did go in (by their index); they are signalled all the same.
        const ids = insertedBefore(e)
        if (ids) hooks.touched(Object.keys(ids).map((i) => stamped[Number(i)]).filter((d) => d !== undefined))
        throw e
      }
      hooks.touched(stamped)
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
      const stamped = stampUpsert(u, rest.upsert)
      const moves = hooks.moves(u as Record<string, unknown>)
      // Driver's own "after" is atomic and suffices when the doc cannot move: its access value is the one before.
      if (returnDocument === 'after' && !moves) {
        const res = await collection.findOneAndUpdate(filter, stamped, {
          ...rest,
          projection: merged.projection,
          returnDocument: 'after',
          includeResultMetadata: true,
        })
        if (!res.value) return null
        if (res.lastErrorObject?.upserted !== undefined) hooks.inserted(res.value as Doc)
        else hooks.touched([res.value as Doc])
        return stripPaths(res.value, merged.strip)
      }
      const wantBefore = returnDocument === 'before'
      const res = await collection.findOneAndUpdate(filter, stamped, {
        ...rest,
        projection: wantBefore ? merged.projection : projection,
        returnDocument: 'before',
        includeResultMetadata: true,
      })
      const before = res.value
      if (!before) {
        const upsertedId = res.lastErrorObject?.upserted
        if (upsertedId === undefined) return null
        // Nothing to signal without an access field and nothing asked back: no read. ("after" without an access field
        // never gets here: nothing moves, so the driver's own "after" served it above.)
        if (wantBefore && !accessField) return null
        // The one extra read: the inserted doc, with the caller's fields when they asked for it.
        const after = await collection.findOne({ _id: upsertedId }, { projection: wantBefore ? projection : merged.projection, session })
        if (after) hooks.inserted(after as Doc)
        return wantBefore ? null : stripPaths(after, merged.strip)
      }
      if (wantBefore) {
        await afterWrite([before], 1, moves, session)
        return stripPaths(before, merged.strip)
      }
      // A move with "after" requested: the before came from the driver, the after is the one extra read.
      const after = await collection.findOne({ _id: before._id }, { projection: merged.projection, session })
      if (accessField) await hooks.updated([before as Doc], after ? [after as Doc] : [], { session })
      return stripPaths(after, merged.strip)
    },

    async findOneAndDelete(filter, opts = {}) {
      refuseMetadata(opts)
      refuseShape(opts)
      const merged = mergeProjection(trackingFields, opts.projection)
      const doc = await collection.findOneAndDelete(filter, { ...opts, projection: merged.projection, includeResultMetadata: false })
      if (!doc) return null
      await hooks.removed([doc as Doc], { session: opts.session })
      return stripPaths(doc, merged.strip)
    },

    async updateMany(filter, u, opts = {}) {
      refuseShape(opts)
      if (opts.upsert) throw new Error('updateMany: upsert is not supported')
      const { batch, upsert: _, hint: __, ...write } = opts
      const size = batchSize(batch)
      const stamped = stamp(u)
      const moves = hooks.moves(u as Record<string, unknown>)
      const before = await collection.find(filter, { ...filterRead(opts), projection }).toArray()
      let matched = 0
      for (let i = 0; i < before.length; i += size) {
        const chunk = before.slice(i, i + size)
        // The caller's hint is for their filter; the chunk is found by `_id`.
        const res = await collection.updateMany({ $and: [{ _id: { $in: chunk.map((d) => d._id) } }, filter] }, stamped, write)
        matched += await afterWrite(chunk, res.matchedCount, moves, opts.session)
      }
      return matched
    },

    async deleteOne(filter, opts = {}) {
      refuseShape(opts)
      const doc = await collection.findOneAndDelete(filter, { ...(opts as FindOneAndDeleteOptions), projection, includeResultMetadata: false })
      if (!doc) return 0
      await hooks.removed([doc as Doc], { session: opts.session })
      return 1
    },

    async deleteMany(filter, opts = {}) {
      refuseShape(opts)
      const { batch, hint: _, ...write } = opts
      const { session } = opts
      const size = batchSize(batch)
      const read = filterRead(opts)
      // Deletes one batch, logs the docs actually deleted and signals; returns the deleted count.
      const removeBatch = async (docs: Document[]) => {
        // The caller's hint is for their filter; the batch is found by `_id`.
        const res = await collection.deleteMany({ $and: [{ _id: { $in: docs.map((d) => d._id) } }, filter] }, write)
        const gone =
          res.deletedCount === docs.length
            ? docs
            : await collection.find({ _id: { $in: docs.map((d) => d._id) } }, { projection: { _id: 1 }, session }).toArray().then((alive) => {
                const left = new Set(alive.map((d) => String(d._id)))
                return docs.filter((d) => !left.has(String(d._id)))
              })
        await hooks.removed(gone as Doc[], { session })
        return res.deletedCount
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
        if ('insertOne' in op) hooks.insert(op.insertOne.document as Doc)
        if ('replaceOne' in op) hooks.replace(op.replaceOne.replacement as Document)
        if ('updateOne' in op && !isReplacement(op.updateOne.update)) stamp(op.updateOne.update as UpdateFilter<Document>)
        if ('updateMany' in op) stamp(op.updateMany.update as UpdateFilter<Document>)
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
