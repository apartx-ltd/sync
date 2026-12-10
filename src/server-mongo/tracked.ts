import type { Collection, Document, Filter, UpdateFilter } from 'mongodb'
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

const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b)

/** Write wrappers that stamp `updatedAt` and log removals and scope moves. */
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

  const update = async (before: Document[], u: UpdateFilter<Document>, selector: Filter<Document>) => {
    if (before.length === 0) return 0
    const res = await collection.updateMany(selector, u)
    if (!accessField) return res.matchedCount
    const ids = before.map((d) => d._id)
    const after = new Map(
      (await collection.find({ _id: { $in: ids } }, { projection }).toArray()).map((d) => [d._id, d]),
    )
    const moved: { id: string; access: string }[] = []
    const touched: Document[] = []
    for (const b of before) {
      const a = after.get(b._id)
      touched.push(b)
      if (a) touched.push(a)
      const access = keyOf(b)
      if (access === undefined || !a) continue
      const changed = [accessField, ...membershipFields].some((f) => !same(b[f], a[f]))
      if (changed) moved.push({ id: String(b._id), access })
    }
    await log(moved)
    emit(touched)
    return res.matchedCount
  }

  return {
    async insertOne(doc) {
      const stamped = { ...doc, [updatedAt]: new Date(now()) }
      await collection.insertOne(stamped)
      emit([stamped])
    },

    async updateOne(filter, u) {
      const stamped = stamp(u)
      const doc = await collection.findOne(filter, { projection })
      if (!doc) return 0
      return update([doc], stamped, { _id: doc._id })
    },

    async updateMany(filter, u) {
      const stamped = stamp(u)
      const before = await collection.find(filter, { projection }).toArray()
      return update(before, stamped, { $and: [{ _id: { $in: before.map((d) => d._id) } }, filter] })
    },

    async deleteOne(filter) {
      const doc = await collection.findOne(filter, { projection })
      if (!doc) return 0
      const res = await collection.deleteOne({ _id: doc._id })
      if (res.deletedCount === 0) return 0
      await removed([doc])
      emit([doc])
      return res.deletedCount
    },

    async deleteMany(filter) {
      const docs = await collection.find(filter, { projection }).toArray()
      if (docs.length === 0) return 0
      const res = await collection.deleteMany({ $and: [{ _id: { $in: docs.map((d) => d._id) } }, filter] })
      await removed(docs)
      emit(docs)
      return res.deletedCount
    },
  }
}
