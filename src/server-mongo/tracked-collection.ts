import type { Collection, Document, Filter, UpdateFilter } from 'mongodb'
import { trackedInternal, type TrackedTarget, type UpdateOneResult } from './tracked'

// Synchronous in the driver, so they throw; the async ones reject.
const UNTRACKED_SYNC = ['initializeOrderedBulkOp', 'initializeUnorderedBulkOp']
const UNTRACKED_ASYNC = ['findOneAndReplace', 'drop', 'rename']

const notTracked = (name: string) => new Error(`${name} is not tracked: use bulkWrite or the untracked collection`)

/** An update outcome in the driver's `UpdateResult` shape; every matched doc counts as modified (`updatedAt` changes). */
const updateResult = (matched: number, upsertedId: unknown = null) => ({
  acknowledged: true,
  matchedCount: matched,
  modifiedCount: matched,
  upsertedCount: upsertedId === null ? 0 : 1,
  upsertedId,
})

const fromOne = (r: UpdateOneResult) => updateResult(r.matched, r.upsertedId ?? null)

/**
 * The source's collection with every write going through `tracked()`, answering in the driver's result shapes:
 * a drop-in for the driver `Collection` in code that writes to a synced collection, `bulkWrite` aside (below).
 * - `insertOne`, `insertMany`, `updateOne`, `updateMany`, `replaceOne`, `deleteOne`, `deleteMany`,
 *   `findOneAndUpdate` and `findOneAndDelete` are tracked, with the limits of `tracked()`.
 * - `bulkWrite` runs the ops one by one through `Tracked.bulkWrite` and answers with its counts plus `insertedIds`
 *   and `upsertedIds` keyed by op index; nothing else of the driver's `BulkWriteResult`. A failure rejects with the
 *   underlying error (e.g. a duplicate-key `MongoServerError`), not a `MongoBulkWriteError`; the ops before it stay applied.
 * - `initializeOrderedBulkOp` and `initializeUnorderedBulkOp` throw; `findOneAndReplace`, `drop` and `rename` reject:
 *   use `bulkWrite`, or the untracked collection when the write must bypass sync.
 * - Everything else (reads, indexes, `collectionName`, ...) is the collection's own, bound to it.
 */
export function trackedCollection(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): Collection<any> {
  const collection = target.options.collection
  const t = trackedInternal(target, o)
  const writes: Record<string, (...args: any[]) => unknown> = {
    async insertOne(doc: Document, opts?: object) {
      await t.insertOne(doc, opts)
      return { acknowledged: true, insertedId: doc._id }
    },
    async insertMany(docs: Document[], opts?: object) {
      await t.insertMany(docs, opts)
      return { acknowledged: true, insertedCount: docs.length, insertedIds: Object.fromEntries(docs.map((d, i) => [i, d._id])) }
    },
    async updateOne(filter: Filter<Document>, u: UpdateFilter<Document>, opts?: object) {
      return fromOne(await t.updateOneResult(filter, u, opts))
    },
    async replaceOne(filter: Filter<Document>, doc: Document, opts?: object) {
      return fromOne(await t.replaceOneResult(filter, doc, opts))
    },
    async updateMany(filter: Filter<Document>, u: UpdateFilter<Document>, opts?: object) {
      return updateResult(await t.updateMany(filter, u, opts))
    },
    async deleteOne(filter: Filter<Document>, opts?: object) {
      return { acknowledged: true, deletedCount: await t.deleteOne(filter, opts) }
    },
    async deleteMany(filter: Filter<Document>, opts?: object) {
      return { acknowledged: true, deletedCount: await t.deleteMany(filter, opts) }
    },
    findOneAndUpdate: t.findOneAndUpdate,
    findOneAndDelete: t.findOneAndDelete,
    bulkWrite: t.bulkWriteResult,
  }
  for (const name of UNTRACKED_SYNC) {
    writes[name] = () => {
      throw notTracked(name)
    }
  }
  for (const name of UNTRACKED_ASYNC) writes[name] = () => Promise.reject(notTracked(name))
  // One bound function per method, so `c.find === c.find` as on the collection itself.
  const bound = new Map<PropertyKey, { fn: Function; bound: Function }>()
  return new Proxy(collection, {
    get(c, key) {
      if (typeof key === 'string' && Object.hasOwn(writes, key)) return writes[key]
      const v = Reflect.get(c, key, c)
      if (typeof v !== 'function') return v
      const hit = bound.get(key)
      if (hit && hit.fn === v) return hit.bound
      const b = v.bind(c)
      bound.set(key, { fn: v, bound: b })
      return b
    },
  })
}
