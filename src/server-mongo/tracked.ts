import type { Collection, Document, Filter, UpdateFilter } from 'mongodb'
import { isDeepStrictEqual } from 'node:util'
import { SyncError } from '../protocol'
import type { Removals } from './removals'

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
  const { collection, accessField, updatedAt, membershipFields, removals, now } = target.options
  const projection: Document = { _id: 1 }
  for (const f of [accessField, ...membershipFields]) if (f) projection[f] = 1

  const keyOf = (doc: Document | null | undefined): string | undefined => {
    const v = accessField ? doc?.[accessField] : undefined
    return v === undefined || v === null ? undefined : String(v)
  }

  const emit = (docs: Document[]) => {
    if (!o.signal) return
    const keys = [...new Set(docs.map(keyOf).filter((k): k is string => k !== undefined))]
    if (keys.length > 0) o.signal(keys)
  }

  const log = async (entries: { id: string; access: string }[]) => {
    if (removals && entries.length > 0) await removals.record(collection.collectionName, entries)
  }

  const stamp = (update: UpdateFilter<Document>): UpdateFilter<Document> => {
    if (Array.isArray(update)) throw new Error('operator update required')
    const keys = Object.keys(update as object)
    if (keys.length === 0 || keys.some((k) => !k.startsWith('$'))) throw new Error('operator update required')
    const set = (update as { $set?: Document }).$set
    return { ...update, $set: { ...set, [updatedAt]: new Date(now()) } }
  }

  const removed = async (docs: Document[]) => {
    if (!accessField) return
    await log(
      docs.flatMap((d) => {
        const access = keyOf(d)
        return access === undefined ? [] : [{ id: String(d._id), access }]
      }),
    )
  }

  /** Compares pre-images with the current documents, logs moves, signals every touched access key. */
  const afterWrite = async (before: Document[], matched: number) => {
    if (!accessField) return matched
    const after = new Map(
      (await collection.find({ _id: { $in: before.map((d) => d._id) } }, { projection }).toArray()).map((d) => [d._id, d]),
    )
    const moved: { id: string; access: string }[] = []
    const touched: Document[] = []
    for (const b of before) {
      const a = after.get(b._id)
      touched.push(b)
      if (a) touched.push(a)
      const access = keyOf(b)
      if (access === undefined || !a) continue
      if ([accessField, ...membershipFields].some((f) => !isDeepStrictEqual(b[f], a[f]))) {
        moved.push({ id: String(b._id), access })
      }
    }
    await log(moved)
    emit(touched)
    return matched
  }

  return {
    async insertOne(doc) {
      if (typeof doc._id !== 'string') throw new SyncError('bad_request', '_id must be a string')
      const stamped = { ...doc, [updatedAt]: new Date(now()) }
      await collection.insertOne(stamped)
      emit([stamped])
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
      await removed([doc])
      emit([doc])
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
      await removed(gone)
      emit(gone)
      return res.deletedCount
    },
  }
}
