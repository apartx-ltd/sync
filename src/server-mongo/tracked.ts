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
  updateMany(filter: Filter<Document>, update: UpdateFilter<Document>): Promise<number>
  deleteOne(filter: Filter<Document>): Promise<number>
  deleteMany(filter: Filter<Document>): Promise<number>
}

/**
 * Write wrappers that stamp `updatedAt` and log removals and scope moves.
 * - `updatedAt` supplied by the caller is overwritten.
 * - `updateMany` / `deleteMany` load all matching ids into memory: keep filters bounded.
 * - If logging a removal fails after the write succeeded, the call rejects although the write is applied;
 *   reconciliation repairs the missing event.
 */
export function tracked(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): Tracked {
  const { collection, accessField } = target.options
  const hooks = writeHooks(target, o)
  const projection = hooks.projection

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

    async updateMany(filter, u) {
      const stamped = stamp(u)
      const before = await collection.find(filter, { projection }).toArray()
      if (before.length === 0) return 0
      const res = await collection.updateMany({ $and: [{ _id: { $in: before.map((d) => d._id) } }, filter] }, stamped)
      return afterWrite(before, res.matchedCount)
    },

    async deleteOne(filter) {
      const doc = await collection.findOneAndDelete(filter, { projection })
      if (!doc) return 0
      await hooks.removed([doc as Doc])
      return 1
    },

    async deleteMany(filter) {
      const docs = await collection.find(filter, { projection }).toArray()
      if (docs.length === 0) return 0
      const res = await collection.deleteMany({ $and: [{ _id: { $in: docs.map((d) => d._id) } }, filter] })
      const gone =
        res.deletedCount === docs.length
          ? docs
          : await collection.find({ _id: { $in: docs.map((d) => d._id) } }, { projection: { _id: 1 } }).toArray().then((alive) => {
              const left = new Set(alive.map((d) => d._id))
              return docs.filter((d) => !left.has(d._id))
            })
      await hooks.removed(gone as Doc[])
      return res.deletedCount
    },
  }
}
