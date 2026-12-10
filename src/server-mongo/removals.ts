import type { Db } from 'mongodb'

export interface Removals {
  record(collection: string, entries: { id: string; access: string }[]): Promise<void>
  /** Events with `at > afterMs`, oldest first. `more` is true when capped by `limit` (then `next` is last `at` − 1 ms). */
  read(
    collection: string,
    access: string[],
    afterMs: number,
    limit: number,
  ): Promise<{ ids: string[]; next: number; more: boolean }>
  ensureIndexes(): Promise<void>
}

interface RemovalDoc {
  collection: string
  id: string
  access: string
  at: Date
}

export function mongoRemovals(
  db: Db,
  o: { collectionName?: string; ttlDays?: number; now?(): number } = {},
): Removals {
  const coll = db.collection<RemovalDoc>(o.collectionName ?? 'sync-removals')
  const ttlSeconds = (o.ttlDays ?? 30) * 86400
  const now = o.now ?? Date.now

  return {
    async record(collection, entries) {
      if (entries.length === 0) return
      const at = new Date(now())
      await coll.insertMany(entries.map((e) => ({ collection, id: e.id, access: e.access, at })))
    },

    async read(collection, access, afterMs, limit) {
      if (access.length === 0) return { ids: [], next: afterMs, more: false }
      const docs = await coll
        .find({ collection, access: { $in: access }, at: { $gt: new Date(afterMs) } })
        .sort({ at: 1, _id: 1 })
        .limit(limit + 1)
        .toArray()
      const more = docs.length > limit
      const page = more ? docs.slice(0, limit) : docs
      const last = page[page.length - 1]
      if (!last) return { ids: [], next: afterMs, more: false }
      return {
        ids: [...new Set(page.map((d) => d.id))],
        next: more ? last.at.getTime() - 1 : last.at.getTime(),
        more,
      }
    },

    async ensureIndexes() {
      await coll.createIndex({ collection: 1, access: 1, at: 1 })
      await coll.createIndex({ at: 1 }, { expireAfterSeconds: ttlSeconds })
    },
  }
}
