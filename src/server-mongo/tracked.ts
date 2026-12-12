import type { Collection, Document, Filter, FindOneAndDeleteOptions, FindOneAndUpdateOptions, UpdateFilter } from 'mongodb'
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

export interface Tracked {
  insertOne(doc: Document): Promise<void>
  /** Stamps and inserts every doc in one driver call; signals each access key once. Every `_id` must be a string. */
  insertMany(docs: Document[]): Promise<void>
  /**
   * Updates the first matching doc; returns 1 when a doc was updated or inserted, else 0. With `upsert`,
   * the `_id` must be a string from the filter's `_id` or from `$setOnInsert._id`.
   */
  updateOne(filter: Filter<Document>, update: UpdateFilter<Document>, opts?: { upsert?: boolean }): Promise<number>
  /**
   * Replaces the first matching doc whole (its `_id` is kept, `updatedAt` stamped); returns 1 when a doc was
   * replaced or inserted, else 0. With `upsert`, the `_id` must be a string from the filter's `_id` or the doc's `_id`.
   */
  replaceOne(filter: Filter<Document>, doc: Document, opts?: Record<string, unknown>): Promise<number>
  /** `upsert` is not supported. */
  updateMany(filter: Filter<Document>, update: UpdateFilter<Document>, opts?: { batch?: number; upsert?: boolean }): Promise<number>
  /**
   * Returns what the driver would return for the same `returnDocument`, `projection`, `sort`, `upsert`. The
   * projection must not reach inside a tracked field (a sub-path, `$slice`, `$elemMatch` on it).
   */
  findOneAndUpdate(filter: Filter<Document>, update: UpdateFilter<Document>, opts?: FindOneAndUpdateOptions): Promise<Document | null>
  /** Returns the deleted doc as the driver would (the caller's `projection` honoured) and logs its removal. */
  findOneAndDelete(filter: Filter<Document>, opts?: FindOneAndDeleteOptions): Promise<Document | null>
  deleteOne(filter: Filter<Document>): Promise<number>
  deleteMany(filter: Filter<Document>, opts?: { batch?: number }): Promise<number>
}

/** Outcome of an internal single-doc update: the matched count and the `_id` of a doc inserted by upsert. */
export interface UpdateOneResult {
  matched: number
  upsertedId?: unknown
}

/** `Tracked` plus internal variants that report upsert details; not exported from the package. */
export interface TrackedInternal extends Tracked {
  updateOneResult(filter: Filter<Document>, update: UpdateFilter<Document>, opts?: { upsert?: boolean }): Promise<UpdateOneResult>
  replaceOneResult(filter: Filter<Document>, doc: Document, opts?: Record<string, unknown>): Promise<UpdateOneResult>
}

const UPSERT_ID = 'upsert needs a string _id in the filter or in $setOnInsert'

const isOn = (v: unknown) => (typeof v === 'number' || typeof v === 'boolean') && Boolean(v)
const isOff = (v: unknown) => (typeof v === 'number' || typeof v === 'boolean') && !v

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
  return trackedInternal(target, o)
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

  const afterWrite = async (before: Document[], matched: number, moves: boolean) => {
    if (!accessField) return matched
    if (!moves) {
      hooks.touched(before as Doc[])
      return matched
    }
    const after = await collection.find({ _id: { $in: before.map((d) => d._id) } }, { projection }).toArray()
    await hooks.updated(before as Doc[], after as Doc[])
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
  const afterInsert = async (id: unknown) => {
    if (!accessField) return
    const doc = await collection.findOne({ _id: id }, { projection })
    if (doc) hooks.inserted(doc as Doc)
  }

  const replaceOneResult: TrackedInternal['replaceOneResult'] = async (filter, doc, opts = {}) => {
    if (opts.upsert) requireUpsertId(filter, (doc as Document)._id)
    const replacement = hooks.replace(doc)
    const res = await collection.findOneAndReplace(filter, replacement, {
      ...opts,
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
    await hooks.updated([before as Doc], [{ ...replacement, _id: before._id } as Doc])
    return { matched: 1 }
  }

  const updateOneResult: TrackedInternal['updateOneResult'] = async (filter, u, opts = {}) => {
    if (isReplacement(u)) return replaceOneResult(filter, u as Document, opts)
    if (opts.upsert) requireUpsertId(filter, (u as Document).$setOnInsert?._id)
    const stamped = stampUpsert(u, opts.upsert)
    const res = await collection.findOneAndUpdate(filter, stamped, {
      projection,
      returnDocument: 'before',
      upsert: Boolean(opts.upsert),
      includeResultMetadata: true,
    })
    const before = res.value
    if (!before) {
      const upsertedId = res.lastErrorObject?.upserted
      if (upsertedId === undefined) return { matched: 0 }
      await afterInsert(upsertedId)
      return { matched: 0, upsertedId }
    }
    return { matched: await afterWrite([before], 1, hooks.moves(u as Record<string, unknown>)) }
  }

  const counted = (r: UpdateOneResult) => (r.upsertedId === undefined ? r.matched : 1)

  return {
    updateOneResult,
    replaceOneResult,

    async insertOne(doc) {
      const stamped = hooks.insert(doc as Doc)
      await collection.insertOne(stamped)
      hooks.inserted(stamped)
    },

    async insertMany(docs) {
      const stamped = docs.map((d) => hooks.insert(d as Doc))
      if (stamped.length === 0) return
      await collection.insertMany(stamped)
      hooks.touched(stamped)
    },

    async replaceOne(filter, doc, opts) {
      return counted(await replaceOneResult(filter, doc, opts))
    },

    async updateOne(filter, u, opts) {
      return counted(await updateOneResult(filter, u, opts))
    },

    async findOneAndUpdate(filter, u, opts = {}) {
      const { returnDocument = 'before', projection: callerProjection, ...rest } = opts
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
        // The one extra read: the inserted doc, with the caller's fields when they asked for it.
        const after = await collection.findOne({ _id: upsertedId }, { projection: wantBefore ? projection : merged.projection })
        if (after) hooks.inserted(after as Doc)
        return wantBefore ? null : stripPaths(after, merged.strip)
      }
      if (wantBefore) {
        await afterWrite([before], 1, moves)
        return stripPaths(before, merged.strip)
      }
      // A move with "after" requested: the before came from the driver, the after is the one extra read.
      const after = await collection.findOne({ _id: before._id }, { projection: merged.projection })
      if (accessField) await hooks.updated([before as Doc], after ? [after as Doc] : [])
      return stripPaths(after, merged.strip)
    },

    async findOneAndDelete(filter, opts = {}) {
      const merged = mergeProjection(trackingFields, opts.projection)
      const doc = await collection.findOneAndDelete(filter, { ...opts, projection: merged.projection, includeResultMetadata: false })
      if (!doc) return null
      await hooks.removed([doc as Doc])
      return stripPaths(doc, merged.strip)
    },

    async updateMany(filter, u, opts = {}) {
      if (opts.upsert) throw new Error('updateMany: upsert is not supported')
      const size = batchSize(opts.batch)
      const stamped = stamp(u)
      const moves = hooks.moves(u as Record<string, unknown>)
      const before = await collection.find(filter, { projection }).toArray()
      let matched = 0
      for (let i = 0; i < before.length; i += size) {
        const chunk = before.slice(i, i + size)
        const res = await collection.updateMany({ $and: [{ _id: { $in: chunk.map((d) => d._id) } }, filter] }, stamped)
        matched += await afterWrite(chunk, res.matchedCount, moves)
      }
      return matched
    },

    async deleteOne(filter) {
      const doc = await collection.findOneAndDelete(filter, { projection })
      if (!doc) return 0
      await hooks.removed([doc as Doc])
      return 1
    },

    async deleteMany(filter, opts = {}) {
      const size = batchSize(opts.batch)
      // Deletes one batch, logs the docs actually deleted and signals; returns the deleted count.
      const removeBatch = async (docs: Document[]) => {
        const res = await collection.deleteMany({ $and: [{ _id: { $in: docs.map((d) => d._id) } }, filter] })
        const gone =
          res.deletedCount === docs.length
            ? docs
            : await collection.find({ _id: { $in: docs.map((d) => d._id) } }, { projection: { _id: 1 } }).toArray().then((alive) => {
                const left = new Set(alive.map((d) => String(d._id)))
                return docs.filter((d) => !left.has(String(d._id)))
              })
        await hooks.removed(gone as Doc[])
        return res.deletedCount
      }
      let deleted = 0
      // One cursor over the filter: an unindexed filter is scanned once, not once per batch.
      const cursor = collection.find(filter, { projection }).batchSize(size)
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
        const docs = await collection.find(filter, { projection }).limit(size).toArray()
        if (docs.length === 0) return deleted
        deleted += await removeBatch(docs)
      }
    },
  }
}
