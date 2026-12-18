import { isDeepStrictEqual } from 'node:util'
import type { ClientSession } from 'mongodb'
import { SyncError, type Doc } from '../protocol'
import type { TrackedTarget } from './tracked'

/** The rules of `tracked()` as steps an application's own write layer calls around its driver calls. */
export interface WriteHooks {
  /** Fields an update or delete must read before writing: `_id`, the access field, the membership fields. */
  readonly projection: Record<string, 1>
  /** The doc to insert, with `updatedAt` stamped (a caller's value is overwritten). Throws `bad_request` on a non-string `_id`. */
  insert(doc: Doc): Doc
  /** The modifier with `updatedAt` added to `$set`. Throws on a replacement or pipeline update. */
  update(modifier: Record<string, unknown>): Record<string, unknown>
  /** The replacement doc with `updatedAt` stamped (a caller's value is overwritten). Throws on an operator key or an array. */
  replace(doc: Record<string, unknown>): Record<string, unknown>
  /**
   * Whether the modifier can change the access field or a membership field, or holds an operator this
   * library does not know. `false` means the matched docs cannot leave their access value or scope, so
   * the re-read after the write can be skipped. Always `false` without an access field.
   */
  moves(modifier: Record<string, unknown>): boolean
  /** After an update that cannot move docs: signals the access values of `docs` (projections from before the write); no log. */
  touched(docs: Doc[]): void
  /** After an insert: signals the doc's access key. */
  inserted(doc: Doc): void
  /**
   * After an update: `before` and `after` are the projections of the matched docs; logs moves out of an access
   * key or a membership, signals every key touched. Pass the write's `session` so the log entry joins its transaction.
   */
  updated(before: Doc[], after: Doc[], o?: { session?: ClientSession }): Promise<void>
  /** After a delete: logs removals (in the write's `session`, when given), signals. */
  removed(docs: Doc[], o?: { session?: ClientSession }): Promise<void>
}

const KNOWN_OPERATORS = new Set([
  '$set', '$unset', '$inc', '$mul', '$min', '$max', '$push', '$pull', '$pullAll',
  '$addToSet', '$pop', '$currentDate', '$bit', '$setOnInsert', '$rename',
])

export function writeHooks(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): WriteHooks {
  const { collection, accessField, updatedAt, membershipFields, removals, now } = target.options
  const projection: Record<string, 1> = { _id: 1 }
  for (const f of [accessField, ...membershipFields]) if (f) projection[f] = 1

  const keyOf = (doc: Record<string, unknown> | null | undefined): string | undefined => {
    const v = accessField ? doc?.[accessField] : undefined
    return v === undefined || v === null ? undefined : String(v)
  }

  const emit = (docs: Record<string, unknown>[]) => {
    if (!o.signal) return
    const keys = [...new Set(docs.map(keyOf).filter((k): k is string => k !== undefined))]
    if (keys.length > 0) o.signal(keys)
  }

  type Entry = { id: string; access: string; fields: Record<string, unknown>; logged: string[] }
  const log = async (entries: Entry[], opts: { session?: ClientSession } = {}) => {
    // replaced in tasks 3 and 7: the change number comes from the collection's numbers
    if (removals && entries.length > 0) await removals.record(collection.collectionName, entries, { ...opts, n: 0 })
  }

  /**
   * The log entry of a doc leaving its access value or scope, from its projection before the write. `logged`
   * names every field kept, absent on the doc or not: a field added to membershipFields later is not in it,
   * so a reader matching on that field does not take its absence from `fields` for a null.
   */
  const logged = accessField ? [accessField, ...membershipFields] : []
  const entryOf = (doc: Doc, access: string): Entry => {
    const fields: Record<string, unknown> = {}
    for (const f of logged) if (doc[f] !== undefined) fields[f] = doc[f]
    return { id: String(doc._id), access, fields, logged }
  }

  const watched = new Set(logged)
  const reaches = (path: string) => watched.has(path.split('.', 1)[0])

  return {
    projection,

    moves(modifier) {
      if (!accessField) return false
      for (const [op, spec] of Object.entries(modifier)) {
        if (!KNOWN_OPERATORS.has(op)) return true
        if (spec === null || typeof spec !== 'object') return true
        for (const [path, value] of Object.entries(spec)) {
          if (reaches(path)) return true
          if (op === '$rename' && typeof value === 'string' && reaches(value)) return true
        }
      }
      return false
    },

    touched(docs) {
      emit(docs)
    },

    insert(doc) {
      if (typeof doc._id !== 'string') throw new SyncError('bad_request', '_id must be a string')
      return { ...doc, [updatedAt]: new Date(now()) }
    },

    update(modifier) {
      if (Array.isArray(modifier)) throw new Error('operator update required')
      const keys = Object.keys(modifier)
      if (keys.length === 0 || keys.some((k) => !k.startsWith('$'))) throw new Error('operator update required')
      const set = modifier.$set as Record<string, unknown> | undefined
      return { ...modifier, $set: { ...set, [updatedAt]: new Date(now()) } }
    },

    replace(doc) {
      if (Array.isArray(doc) || doc === null || typeof doc !== 'object' || Object.keys(doc).some((k) => k.startsWith('$'))) {
        throw new Error('replacement document required')
      }
      return { ...doc, [updatedAt]: new Date(now()) }
    },

    inserted(doc) {
      emit([doc])
    },

    async updated(before, after, opts) {
      if (!accessField) return
      // Keyed by the string form: an ObjectId `_id` differs by reference between the two reads.
      const byId = new Map(after.map((d) => [String(d._id), d]))
      const moved: Entry[] = []
      const touched: Doc[] = []
      for (const b of before) {
        const a = byId.get(String(b._id))
        touched.push(b)
        if (a) touched.push(a)
        const access = keyOf(b)
        if (access === undefined || !a) continue
        if ([accessField, ...membershipFields].some((f) => !isDeepStrictEqual(b[f], a[f]))) {
          moved.push(entryOf(b, access))
        }
      }
      await log(moved, opts)
      emit(touched)
    },

    async removed(docs, opts) {
      if (!accessField) return
      await log(
        docs.flatMap((d) => {
          const access = keyOf(d)
          return access === undefined ? [] : [entryOf(d, access)]
        }),
        opts,
      )
      emit(docs)
    },
  }
}
