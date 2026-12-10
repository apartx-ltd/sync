import { ObjectId, type Db, type Filter } from 'mongodb'
import { SyncError } from '../protocol'

/** Position in the log: `id` is the hex ObjectId of the log document. */
export interface RemovalCursor {
  at: number
  id: string
}

const MAX_ID = 'ffffffffffffffffffffffff'

export interface Removals {
  /** How many days events are kept; a checkpoint older than that is reset. */
  readonly ttlDays: number
  /** Failures reject; see `tracked` for what that means for the write. */
  record(collection: string, entries: { id: string; access: string }[]): Promise<void>
  /**
   * Events with `at <= untilMs`, strictly after `after` in (at, _id) order, oldest first.
   * Capped by `limit`: `more` is true and `next` is the last returned event. Otherwise `more` is false
   * and `next` is `{ at: untilMs, id: max }` (or `after` when that is not ahead of it).
   */
  read(
    collection: string,
    access: string[],
    o: { after: RemovalCursor | null; untilMs: number; limit: number },
  ): Promise<{ ids: string[]; next: RemovalCursor | null; more: boolean }>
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
  const ttlDays = o.ttlDays ?? 30
  // A source resets a stream whose checkpoint is older than ttlDays - 1 days: below 2, every pull would.
  if (!(ttlDays >= 2)) throw new SyncError('bad_request', 'ttlDays must be at least 2: a stream whose checkpoint is older than ttlDays - 1 days is reset')
  const coll = db.collection<RemovalDoc>(o.collectionName ?? 'sync-removals')
  const ttlSeconds = ttlDays * 86400
  const now = o.now ?? Date.now

  return {
    ttlDays,

    async record(collection, entries) {
      if (entries.length === 0) return
      const at = new Date(now())
      await coll.insertMany(entries.map((e) => ({ collection, id: e.id, access: e.access, at })))
    },

    async read(collection, access, { after, untilMs, limit }) {
      if (!Number.isInteger(limit) || limit < 1) throw new SyncError('bad_request', 'limit must be an integer >= 1')
      if (!Number.isFinite(untilMs)) throw new SyncError('bad_request', 'untilMs must be a finite number')
      if (after && !(Number.isFinite(after.at) && typeof after.id === 'string' && /^[0-9a-f]{24}$/.test(after.id))) {
        throw new SyncError('bad_request', 'invalid removal cursor')
      }
      const end: RemovalCursor = { at: untilMs, id: MAX_ID }
      const ahead = !after || end.at > after.at || (end.at === after.at && end.id > after.id)
      const exhausted = ahead ? end : after
      if (access.length === 0) return { ids: [], next: exhausted, more: false }
      const filter: Filter<RemovalDoc> = { collection, access: { $in: access }, at: { $lte: new Date(untilMs) } }
      if (after) {
        const t = new Date(after.at)
        const id = new ObjectId(after.id)
        filter.$or = [{ at: { $gt: t } }, { at: t, _id: { $gt: id } }]
      }
      const docs = await coll.find(filter).sort({ at: 1, _id: 1 }).limit(limit + 1).toArray()
      const more = docs.length > limit
      const page = more ? docs.slice(0, limit) : docs
      const last = page[page.length - 1]
      return {
        ids: [...new Set(page.map((d) => d.id))],
        next: more && last ? { at: last.at.getTime(), id: last._id.toHexString() } : exhausted,
        more,
      }
    },

    async ensureIndexes() {
      await coll.createIndex({ collection: 1, access: 1, at: 1, _id: 1 })
      await coll.createIndex({ at: 1 }, { expireAfterSeconds: ttlSeconds })
    },
  }
}
