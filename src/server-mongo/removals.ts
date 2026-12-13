import { ObjectId, type ClientSession, type Db, type Document, type Filter } from 'mongodb'
import { SyncError } from '../protocol'
import { ACCESS_CHUNK, chunks, mergeSorted, missingHint } from './merge'

/** Position in the log: `id` is the hex ObjectId of the log document. */
export interface RemovalCursor {
  at: number
  id: string
}

const MAX_ID = 'ffffffffffffffffffffffff'
/** The index `read` goes through; `ensureIndexes()` creates it. */
const LOOKUP = { collection: 1, access: 1, at: 1, _id: 1 }

export interface Removals {
  /** How many days events are kept; a checkpoint older than that is reset. */
  readonly ttlDays: number
  /**
   * Failures reject; see `tracked` for what that means for the write. `fields` are the doc's access and
   * membership values before the write (only those it had), which `read` matches a scope against; `logged`
   * names the fields the writer kept, present on the doc or not. With `session`, the events are written in it, so
   * they commit or abort with the write they describe.
   */
  record(
    collection: string,
    entries: { id: string; access: string; fields?: Record<string, unknown>; logged?: string[] }[],
    o?: { session?: ClientSession },
  ): Promise<void>
  /**
   * Events with `at <= untilMs`, strictly after `after` in (at, _id) order, oldest first.
   * Capped by `limit`: `more` is true and `next` is the last returned event. Otherwise `more` is false
   * and `next` is `{ at: untilMs, id: max }` (or `after` when that is not ahead of it).
   * `match`, a filter on `fields.*` that reads the root fields `roots` (required with it), keeps only the
   * events it matches. An event is matched only when its `logged` names hold every one of `roots`: one written
   * without `fields` (by 0.3) or before a field of `roots` was logged always passes, since a missing value
   * there says nothing. `more` and `next` count the events returned.
   * Reads through the index `ensureIndexes()` creates: without it (and an access list) `read` fails.
   */
  read(
    collection: string,
    access: string[],
    o: { after: RemovalCursor | null; untilMs: number; limit: number; match?: Filter<Document>; roots?: string[] },
  ): Promise<{ ids: string[]; next: RemovalCursor | null; more: boolean }>
  /** Creates the lookup index `read` requires and the TTL index; call it before the first `read`. */
  ensureIndexes(): Promise<void>
}

interface RemovalDoc {
  collection: string
  id: string
  access: string
  at: Date
  fields?: Record<string, unknown>
  logged?: string[]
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

    async record(collection, entries, o = {}) {
      if (entries.length === 0) return
      const at = new Date(now())
      await coll.insertMany(
        entries.map((e) => ({
          collection,
          id: e.id,
          access: e.access,
          at,
          ...(e.fields ? { fields: e.fields } : {}),
          ...(e.logged ? { logged: e.logged } : {}),
        })),
        { session: o.session },
      )
    },

    async read(collection, access, { after, untilMs, limit, match, roots }) {
      if (!Number.isInteger(limit) || limit < 1) throw new SyncError('bad_request', 'limit must be an integer >= 1')
      if (!Number.isFinite(untilMs)) throw new SyncError('bad_request', 'untilMs must be a finite number')
      if (match && !Array.isArray(roots)) throw new SyncError('bad_request', 'match needs roots')
      if (after && !(Number.isFinite(after.at) && typeof after.id === 'string' && /^[0-9a-f]{24}$/.test(after.id))) {
        throw new SyncError('bad_request', 'invalid removal cursor')
      }
      const end: RemovalCursor = { at: untilMs, id: MAX_ID }
      const ahead = !after || end.at > after.at || (end.at === after.at && end.id > after.id)
      const exhausted = ahead ? end : after
      if (access.length === 0) return { ids: [], next: exhausted, more: false }
      // Strictly after the cursor without `$or`, which would force a sort; each chunk of the access list is read
      // in index order and the chunks are merged here, as one `$in` of more than ~200 values sorts in memory.
      const position: Filter<RemovalDoc> = after
        ? { at: { $gte: new Date(after.at), $lte: new Date(untilMs) }, $nor: [{ at: new Date(after.at), _id: { $lte: new ObjectId(after.id) } }] }
        : { at: { $lte: new Date(untilMs) } }
      // An event without the values of every field the match reads (0.3 format, or logged before a field was
      // added to membershipFields) cannot be told apart: it passes. A missing `logged` passes `$not: { $all }`.
      const scoped: Filter<RemovalDoc> = match
        ? { $or: [{ fields: { $exists: false } }, { logged: { $not: { $all: roots } } }, match as Filter<RemovalDoc>] }
        : {}
      // Hinted: near the end of the log the planner may otherwise pick the TTL index and sort.
      const pages = await Promise.all(
        chunks([...new Set(access)], ACCESS_CHUNK).map((part) =>
          coll
            .find({ collection, access: { $in: part }, ...position, ...scoped })
            .hint(LOOKUP)
            .sort({ at: 1, _id: 1 })
            .limit(limit + 1)
            .toArray(),
        ),
      ).catch((e: unknown) => {
        if (missingHint(e)) {
          throw new Error(`${coll.collectionName}: index ${JSON.stringify(LOOKUP)} is missing, call ensureIndexes()`, { cause: e })
        }
        throw e
      })
      const hex = (d: { _id: ObjectId }) => d._id.toHexString()
      const docs = mergeSorted(
        pages,
        (p, q) => p.at.getTime() - q.at.getTime() || (hex(p) < hex(q) ? -1 : hex(p) > hex(q) ? 1 : 0),
        limit + 1,
      )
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
      await coll.createIndex(LOOKUP)
      await coll.createIndex({ at: 1 }, { expireAfterSeconds: ttlSeconds })
    },
  }
}
