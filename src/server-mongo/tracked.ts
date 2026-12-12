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
  /** Replaces the first matching doc whole (its `_id` is kept, `updatedAt` stamped); returns the matched count. */
  replaceOne(filter: Filter<Document>, doc: Document, opts?: Record<string, unknown>): Promise<number>
  updateMany(filter: Filter<Document>, update: UpdateFilter<Document>, opts?: { batch?: number }): Promise<number>
  deleteOne(filter: Filter<Document>): Promise<number>
  deleteMany(filter: Filter<Document>, opts?: { batch?: number }): Promise<number>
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
  const { collection, accessField } = target.options
  const hooks = writeHooks(target, o)
  const projection = hooks.projection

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

  const replaceOne: Tracked['replaceOne'] = async (filter, doc, opts = {}) => {
    const replacement = hooks.replace(doc)
    const before = await collection.findOneAndReplace(filter, replacement, { ...opts, projection, returnDocument: 'before' })
    if (!before) return 0
    await hooks.updated([before as Doc], [{ ...replacement, _id: before._id } as Doc])
    return 1
  }

  return {
    async insertOne(doc) {
      const stamped = hooks.insert(doc as Doc)
      await collection.insertOne(stamped)
      hooks.inserted(stamped)
    },

    replaceOne,

    async updateOne(filter, u) {
      if (isReplacement(u)) return replaceOne(filter, u as Document)
      const before = await collection.findOneAndUpdate(filter, stamp(u), { projection, returnDocument: 'before' })
      if (!before) return 0
      return afterWrite([before], 1, hooks.moves(u as Record<string, unknown>))
    },

    async updateMany(filter, u, opts = {}) {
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
