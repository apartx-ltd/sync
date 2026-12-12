import type { Collection, Document, Filter, UpdateFilter } from 'mongodb'
import type { Doc } from '../protocol'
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
  updateOne(filter: Filter<Document>, update: UpdateFilter<Document>): Promise<number>
  updateMany(filter: Filter<Document>, update: UpdateFilter<Document>, o?: { batch?: number }): Promise<number>
  deleteOne(filter: Filter<Document>): Promise<number>
  deleteMany(filter: Filter<Document>, o?: { batch?: number }): Promise<number>
}

/**
 * Write wrappers that stamp `updatedAt` and log removals and scope moves.
 * - `updatedAt` supplied by the caller is overwritten.
 * - `deleteMany` works in batches (`batch`, default 1000) and holds one batch in memory; `updateMany` holds the
 *   projections of all matching docs, then writes them in chunks of `batch`. A failure midway leaves the
 *   batches already done done; a re-run of `deleteMany` finishes the rest.
 * - If logging a removal fails after the write succeeded, the call rejects although the write is applied;
 *   reconciliation repairs the missing event.
 */
export function tracked(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): Tracked {
  const { collection, accessField } = target.options
  const hooks = writeHooks(target, o)
  const projection = hooks.projection

  const batchSize = (batch = 1000) => {
    if (!Number.isInteger(batch) || batch < 1) throw new Error('batch must be an integer >= 1')
    return batch
  }

  const stamp = (update: UpdateFilter<Document>) => hooks.update(update as Record<string, unknown>) as UpdateFilter<Document>

  const afterWrite = async (before: Document[], matched: number) => {
    if (!accessField) return matched
    const after = await collection.find({ _id: { $in: before.map((d) => d._id) } }, { projection }).toArray()
    await hooks.updated(before as Doc[], after as Doc[])
    return matched
  }

  return {
    async insertOne(doc) {
      const stamped = hooks.insert(doc as Doc)
      await collection.insertOne(stamped)
      hooks.inserted(stamped)
    },

    async updateOne(filter, u) {
      const before = await collection.findOneAndUpdate(filter, stamp(u), { projection, returnDocument: 'before' })
      if (!before) return 0
      return afterWrite([before], 1)
    },

    async updateMany(filter, u, o = {}) {
      const size = batchSize(o.batch)
      const stamped = stamp(u)
      const before = await collection.find(filter, { projection }).toArray()
      let matched = 0
      for (let i = 0; i < before.length; i += size) {
        const chunk = before.slice(i, i + size)
        const res = await collection.updateMany({ $and: [{ _id: { $in: chunk.map((d) => d._id) } }, filter] }, stamped)
        matched += await afterWrite(chunk, res.matchedCount)
      }
      return matched
    },

    async deleteOne(filter) {
      const doc = await collection.findOneAndDelete(filter, { projection })
      if (!doc) return 0
      await hooks.removed([doc as Doc])
      return 1
    },

    async deleteMany(filter, o = {}) {
      const size = batchSize(o.batch)
      let deleted = 0
      for (;;) {
        const docs = await collection.find(filter, { projection }).limit(size).toArray()
        if (docs.length === 0) return deleted
        const res = await collection.deleteMany({ $and: [{ _id: { $in: docs.map((d) => d._id) } }, filter] })
        const gone =
          res.deletedCount === docs.length
            ? docs
            : await collection.find({ _id: { $in: docs.map((d) => d._id) } }, { projection: { _id: 1 } }).toArray().then((alive) => {
                const left = new Set(alive.map((d) => d._id))
                return docs.filter((d) => !left.has(d._id))
              })
        await hooks.removed(gone as Doc[])
        deleted += res.deletedCount
      }
    },
  }
}
