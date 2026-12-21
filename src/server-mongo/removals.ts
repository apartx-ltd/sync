import { ObjectId, type ClientSession, type Db, type Document, type Filter } from 'mongodb'
import { SyncError } from '../protocol'
import { ACCESS_CHUNK, chunks, mergeSorted, missingHint } from './merge'

/** Position in the log: the change number `n` and `id`, the hex ObjectId of the log document. */
export interface RemovalCursor {
  n: number
  id: string
}

/** The index `read` goes through; `ensureIndexes()` creates it. */
const LOOKUP = { collection: 1, tags: 1, n: 1, _id: 1 }

export interface Removals {
  /** How many days events are kept; a checkpoint older than that is reset. */
  readonly ttlDays: number
  /**
   * Failures reject; see `tracked` for what that means for the write. `tags` are the tags the doc had and is
   * leaving (an entry with none is skipped: no reader could see it). `fields` are the doc's access and
   * membership values before the write (only those it had), which `read` matches a scope against; `logged`
   * names the fields the writer kept, present on the doc or not. With `session`, the events are written in it, so
   * they commit or abort with the write they describe. Every entry of the call carries the change number `n`
   * (a non-negative integer) of the write.
   */
  record(
    collection: string,
    entries: { id: string; tags: string[]; fields?: Record<string, unknown>; logged?: string[] }[],
    o: { n: number; session?: ClientSession },
  ): Promise<void>
  /**
   * Events strictly after `after` in (n, _id) order, lowest first, as soon as they are recorded: there is no
   * time horizon, and the caller's cursor decides what is read again. An event with a lower `n` recorded after
   * a higher one is read by the call whose cursor is before it.
   * Capped by `limit`: `more` is true. `next` is the last event returned, or `after` (null for none) when
   * nothing was.
   * `match`, a filter on `fields.*` that reads the root fields `roots` (required with it), keeps only the
   * events it matches. An event is matched only when its `logged` names hold every one of `roots`: one written
   * without `fields` (by 0.3) or before a field of `roots` was logged always passes, since a missing value
   * there says nothing. `more` and `next` count the events returned.
   * Returns the events whose `tags` intersect `tags`, the reader's list; an event counts once, ids are unique
   * per page.
   * Reads through the index `ensureIndexes()` creates: without it (and a tag list) `read` fails. Reads by
   * majority; with `session` (a causally consistent one, not in a transaction) in it.
   */
  read(
    collection: string,
    tags: string[],
    o: { after: RemovalCursor | null; limit: number; match?: Filter<Document>; roots?: string[]; session?: ClientSession },
  ): Promise<{ ids: string[]; next: RemovalCursor | null; more: boolean }>
  /** Creates the lookup index `read` requires and the TTL index; call it before the first `read`. */
  ensureIndexes(): Promise<void>
}

interface RemovalDoc {
  collection: string
  id: string
  tags: string[]
  n: number
  /** Wall time of the write; only the TTL index reads it. */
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

    async record(collection, entries, o) {
      if (!Number.isInteger(o.n) || o.n < 0) throw new SyncError('bad_request', 'n must be a non-negative integer')
      const kept = entries.filter((e) => e.tags.length > 0)
      if (kept.length === 0) return
      const at = new Date(now())
      await coll.insertMany(
        kept.map((e) => ({
          collection,
          id: e.id,
          tags: e.tags,
          n: o.n,
          at,
          ...(e.fields ? { fields: e.fields } : {}),
          ...(e.logged ? { logged: e.logged } : {}),
        })),
        { session: o.session },
      )
    },

    async read(collection, tags, { after, limit, match, roots, session }) {
      if (!Number.isInteger(limit) || limit < 1) throw new SyncError('bad_request', 'limit must be an integer >= 1')
      if (match && !Array.isArray(roots)) throw new SyncError('bad_request', 'match needs roots')
      if (after && !(Number.isInteger(after.n) && after.n >= 0 && typeof after.id === 'string' && /^[0-9a-f]{24}$/.test(after.id))) {
        throw new SyncError('bad_request', 'invalid removal cursor')
      }
      if (tags.length === 0) return { ids: [], next: after, more: false }
      // Strictly after the cursor without `$or`, which would force a sort; each chunk of the tag list is read
      // in index order and the chunks are merged here, as one `$in` of more than ~200 values sorts in memory.
      const position: Filter<RemovalDoc> = after
        ? { n: { $gte: after.n }, $nor: [{ n: after.n, _id: { $lte: new ObjectId(after.id) } }] }
        : {}
      // An event without the values of every field the match reads (0.3 format, or logged before a field was
      // added to membershipFields) cannot be told apart: it passes. A missing `logged` passes `$not: { $all }`.
      const scoped: Filter<RemovalDoc> = match
        ? { $or: [{ fields: { $exists: false } }, { logged: { $not: { $all: roots } } }, match as Filter<RemovalDoc>] }
        : {}
      // Hinted: near the end of the log the planner may otherwise pick the TTL index and sort.
      const pages = await Promise.all(
        chunks([...new Set(tags)], ACCESS_CHUNK).map((part) =>
          coll
            .find(
              { collection, tags: { $in: part }, ...position, ...scoped },
              { readConcern: { level: 'majority' }, ...(session ? { session } : {}) },
            )
            .hint(LOOKUP)
            .sort({ n: 1, _id: 1 })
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
      // An event with tags in two chunks is in both pages, at the same place: merge them whole, drop the repeats
      // (equal events are adjacent), then cut.
      const merged = mergeSorted(
        pages,
        (p, q) => p.n - q.n || (hex(p) < hex(q) ? -1 : hex(p) > hex(q) ? 1 : 0),
        pages.reduce((sum, p) => sum + p.length, 0),
      )
      const docs = merged.filter((d, i) => i === 0 || hex(d) !== hex(merged[i - 1])).slice(0, limit + 1)
      const more = docs.length > limit
      const page = more ? docs.slice(0, limit) : docs
      const last = page[page.length - 1]
      return {
        ids: [...new Set(page.map((d) => d.id))],
        next: last ? { n: last.n, id: last._id.toHexString() } : after,
        more,
      }
    },

    async ensureIndexes() {
      await coll.createIndex(LOOKUP)
      await coll.createIndex({ at: 1 }, { expireAfterSeconds: ttlSeconds })
    },
  }
}
