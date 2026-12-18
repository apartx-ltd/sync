import type { ClientSession } from 'mongodb'
import { SyncError, type Doc } from '../protocol'
import type { TrackedTarget } from './tracked'

/**
 * The change number of one write, taken from the collection's numbers by `WriteHooks.begin`. It stays in flight
 * (readers do not move past it) until `release`, which must run whatever happens: call it in `finally`.
 */
export interface WriteTicket {
  readonly n: number
  /**
   * Takes a fresh number when a doc read for this write already carries this one or a higher one (another
   * writer overtook this one): a doc's number only grows. Docs without a number count as 0.
   */
  ahead(docs: Doc[]): Promise<void>
  /** Throws SyncError('retry') if this process may have been reaped; call right before the doc write. */
  assertAlive(): void
  /** Drops the number from the in-flight list. Idempotent. */
  release(): Promise<void>
}

/** What `insert`, `update` and `replace` stamp from a ticket: its number. */
type Stamp = Pick<WriteTicket, 'n'>

/**
 * The rules of `tracked()` as steps an application's own write layer calls around its driver calls. A write of
 * one doc goes: `begin` → read the doc by `projection` → `ticket.ahead([doc])` → when it can leave its access
 * value or scope (`moves`, a delete, a replace), `leaving([doc], ticket)` → `ticket.assertAlive()` → the write
 * filtered by `{ ...filter, _id, ...unchanged(doc) }`, with `maxTimeMS` at most the numbers' `writeTimeoutMs` →
 * nothing matched: read again and repeat from `ahead` → `ticket.release()` in `finally`. An insert goes `begin` →
 * `insert` → `assertAlive` → the driver insert → `release`.
 */
export interface WriteHooks {
  /** Fields a write must read before writing: `_id`, the number field, the access field, the membership fields. */
  readonly projection: Record<string, 1>
  /**
   * Takes a change number for one write. Never in `session`: the number is taken outside it. When `release` runs
   * while `session` is in a transaction, the number is held until the session emits `'ended'` (one listener per
   * session releases all its numbers), so readers stay before it until the transaction is over; an aborted
   * transaction releases the same way. A session that is never ended keeps its numbers in flight until the
   * reaper removes them after this process dies: ending sessions (`endSession`, `withSession`) is the caller's job.
   */
  begin(o?: { session?: ClientSession }): Promise<WriteTicket>
  /**
   * The doc to insert, with `updatedAt` and the number field stamped (a caller's values are overwritten). Throws
   * `bad_request` on a non-string `_id`.
   */
  insert(doc: Doc, t: Stamp): Doc
  /**
   * The modifier with `updatedAt` and the number field added to `$set` (and dropped from `$setOnInsert`, where
   * they would conflict). Throws on a replacement or pipeline update.
   */
  update(modifier: Record<string, unknown>, t: Stamp): Record<string, unknown>
  /** The replacement doc with `updatedAt` and the number field stamped. Throws on an operator key or an array. */
  replace(doc: Record<string, unknown>, t: Stamp): Record<string, unknown>
  /** The filter that makes the write conditional: the doc still carries the number it was read with. */
  unchanged(before: Doc): Record<string, unknown>
  /**
   * Whether the modifier can change the access field or a membership field, or holds an operator this
   * library does not know. `false` means the matched docs cannot leave their access value or scope, so
   * no departure needs logging. Always `false` without an access field.
   */
  moves(modifier: Record<string, unknown>): boolean
  /**
   * BEFORE the doc write: logs the departure of `before` (projections read for this write) under the ticket's
   * number. Pass the write's `session` so the log entry joins its transaction. A departure logged for a doc that
   * in the end did not leave is harmless: reads check the doc again.
   */
  leaving(before: Doc[], t: WriteTicket, o?: { session?: ClientSession }): Promise<void>
  /** After an update that cannot move docs: signals the access values of `docs` (projections from before the write). */
  touched(docs: Doc[]): void
  /** After an insert: signals the doc's access key. */
  inserted(doc: Doc): void
  /** After the write: signals the keys of before and after. Logs nothing. */
  updated(before: Doc[], after: Doc[]): void
  /** After a delete: signals the keys of the docs. Logs nothing. */
  removed(docs: Doc[]): void
}

const KNOWN_OPERATORS = new Set([
  '$set', '$unset', '$inc', '$mul', '$min', '$max', '$push', '$pull', '$pullAll',
  '$addToSet', '$pop', '$currentDate', '$bit', '$setOnInsert', '$rename',
])

export function writeHooks(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): WriteHooks {
  const { collection, accessField, updatedAt, membershipFields, removals, numbers, numberField, now } = target.options
  const name = collection.collectionName
  const projection: Record<string, 1> = { _id: 1, [numberField]: 1 }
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

  /**
   * The log entry of a doc leaving its access value or scope, from its projection before the write. `logged`
   * names every field kept, absent on the doc or not: a field added to membershipFields later is not in it,
   * so a reader matching on that field does not take its absence from `fields` for a null.
   */
  const logged = accessField ? [accessField, ...membershipFields] : []
  const entryOf = (doc: Doc, access: string) => {
    const fields: Record<string, unknown> = {}
    for (const f of logged) if (doc[f] !== undefined) fields[f] = doc[f]
    return { id: String(doc._id), access, fields, logged }
  }

  const watched = new Set(logged)
  const reaches = (path: string) => watched.has(path.split('.', 1)[0])

  const numberOf = (doc: Doc) => {
    const v = doc[numberField]
    return typeof v === 'number' && Number.isFinite(v) ? v : 0
  }

  // Numbers of finished transactional writes, by the session whose end releases them.
  const held = new WeakMap<ClientSession, number[]>()
  const holdUntilEnd = (session: ClientSession, n: number) => {
    const list = held.get(session)
    if (list) {
      list.push(n)
      return
    }
    held.set(session, [n])
    session.once('ended', () => {
      const ns = held.get(session) ?? []
      held.delete(session)
      for (const m of ns) numbers.release(name, m).catch(() => {})
    })
  }

  return {
    projection,

    async begin(opts = {}) {
      // Never in the caller's session: every transaction of the collection would collide on the numbers record.
      let n = await numbers.take(name)
      let released = false
      return {
        get n() {
          return n
        },
        async ahead(docs) {
          const top = docs.reduce((m, d) => Math.max(m, numberOf(d)), 0)
          if (top < n) return
          // One take past the doc's number, whatever seq is (a numbers record behind the docs included).
          const old = n
          n = await numbers.take(name, { above: top })
          await numbers.release(name, old)
        },
        assertAlive() {
          numbers.assertAlive()
        },
        async release() {
          if (released) return
          released = true
          if (opts.session?.inTransaction()) {
            holdUntilEnd(opts.session, n)
            return
          }
          await numbers.release(name, n)
        },
      }
    },

    unchanged(before) {
      const v = before[numberField]
      return { [numberField]: v === undefined ? null : v }
    },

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

    insert(doc, t) {
      if (typeof doc._id !== 'string') throw new SyncError('bad_request', '_id must be a string')
      return { ...doc, [updatedAt]: new Date(now()), [numberField]: t.n }
    },

    update(modifier, t) {
      if (Array.isArray(modifier)) throw new Error('operator update required')
      const keys = Object.keys(modifier)
      if (keys.length === 0 || keys.some((k) => !k.startsWith('$'))) throw new Error('operator update required')
      const set = modifier.$set as Record<string, unknown> | undefined
      const stamped: Record<string, unknown> = { ...modifier, $set: { ...set, [updatedAt]: new Date(now()), [numberField]: t.n } }
      // The `$set` stamp wins: the same field in `$setOnInsert` is a conflict for the server.
      const onInsert = modifier.$setOnInsert
      if (onInsert !== null && typeof onInsert === 'object' && (updatedAt in onInsert || numberField in onInsert)) {
        const { [updatedAt]: _, [numberField]: __, ...rest } = onInsert as Record<string, unknown>
        if (Object.keys(rest).length > 0) stamped.$setOnInsert = rest
        else delete stamped.$setOnInsert
      }
      return stamped
    },

    replace(doc, t) {
      if (Array.isArray(doc) || doc === null || typeof doc !== 'object' || Object.keys(doc).some((k) => k.startsWith('$'))) {
        throw new Error('replacement document required')
      }
      return { ...doc, [updatedAt]: new Date(now()), [numberField]: t.n }
    },

    async leaving(before, t, opts = {}) {
      if (!accessField || !removals) return
      const entries = before.flatMap((d) => {
        const access = keyOf(d)
        return access === undefined ? [] : [entryOf(d, access)]
      })
      if (entries.length > 0) await removals.record(name, entries, { n: t.n, ...(opts.session ? { session: opts.session } : {}) })
    },

    inserted(doc) {
      emit([doc])
    },

    updated(before, after) {
      emit([...before, ...after])
    },

    removed(docs) {
      emit(docs)
    },
  }
}
