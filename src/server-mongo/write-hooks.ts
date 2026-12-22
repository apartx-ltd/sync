import type { ClientSession } from 'mongodb'
import { SyncError, type Doc } from '../protocol'
import type { Liveness } from './numbers'
import { RETAG, TAGS, TAGS_VERSION, TagError, heldTags } from './tags'
import type { TrackedTarget } from './tracked'

/** Attempts at tagging a doc that still carries `RETAG` before `settleTags` gives up (the doc stays hidden). */
const TAG_ATTEMPTS = 20

/**
 * Rounds of stamping a late write again within its release (each stamp may land late itself, or find this process
 * not alive enough and beat first) before the repair goes to the numbers' heartbeat (`Numbers.defer`).
 */
const REPAIRS = 5

/**
 * Attempts of a queued repair (one per heartbeat) during which it keeps numbers in flight; after them the collection's
 * feed no longer waits for it, and its attempts back off (`BACKOFF_FIRST_MS` … `BACKOFF_MAX_MS`).
 *
 * @internal Exported for the simulator; may change without notice.
 */
export const HOLD_ATTEMPTS = 12

/**
 * After HOLD_ATTEMPTS, the wait (on the numbers' monotonic clock) before the next attempt: doubled after each failed
 * one, up to the cap. Each attempt logs the departures again under a fresh number, so a repair that keeps failing
 * must not do it on every heartbeat.
 */
const BACKOFF_FIRST_MS = 10_000
const BACKOFF_MAX_MS = 600_000

/** The most numbers a repair's stamp matches the docs by (see `Repair.olds`). */
const OLDS = 32

/**
 * The change number of one write, taken from the collection's numbers by `WriteHooks.begin`. It stays in flight
 * (readers do not move past it) until `release`, which must run whatever happens: call it in `finally`.
 */
export interface WriteTicket {
  readonly n: number
  /**
   * Takes a fresh number when a doc read for this write already carries this one or a higher one (another
   * writer overtook this one): a doc's number only grows. Docs without a number count as 0. The number it
   * replaces goes at once when no `assertAlive` passed under it, else as `release` lets go of one (see there).
   */
  ahead(docs: Doc[]): Promise<void>
  /**
   * Throws SyncError('retry') if this process may have been reaped since the number was taken (its beat is late,
   * or its liveness epoch moved on); call right before the doc write. `ids` are the `_id`s the write may change:
   * should the write land after this process could have been declared dead, `release` stamps them again (see
   * there). Docs passed to `leaving` count without it.
   */
  assertAlive(ids?: unknown[]): void
  /**
   * Drops the number from the in-flight list. Idempotent. When this process may have been declared dead since
   * the first `assertAlive` under the number (a pause, a write that took long to land, a transaction committed
   * late), a reader may already have read past it: the docs named to `assertAlive` and `leaving` that still carry
   * it are first stamped with a fresh number, and the departures logged under it are logged again under that
   * one. Should that not finish (a number, a log entry, a stamp or a beat failed, as in a failover), it is logged
   * at warn and tried again on every heartbeat tick while this process lives (`Numbers.defer`); a process that
   * stops first logs it at error, and the docs stay as they are until written again or reconciled.
   */
  release(): Promise<void>
}

/** What `insert`, `update` and `replace` stamp from a ticket: its number. */
type Stamp = Pick<WriteTicket, 'n'>

/**
 * The rules of `tracked()` as steps an application's own write layer calls around its driver calls. A write of
 * one doc goes: `begin` → read the doc by `projection` → `ticket.ahead([doc])` → when it can leave its tags or
 * scope (`moves(modifier, doc)`, a delete, a replace), `leaving([doc], ticket)` → `ticket.assertAlive([doc._id])` →
 * the write (`update(modifier, ticket, doc)`; when `retags(modifier, doc)`, `settleTags` after it) filtered by
 * `{ ...filter, _id, ...unchanged(doc) }`, with `maxTimeMS` at most the numbers'
 * `writeTimeoutMs` → nothing matched: read again and repeat from `ahead` → `ticket.release()` in `finally`. An insert
 * goes `begin` → `insert` → `ticket.assertAlive([stamped._id])` → the driver insert → `release`. Pass the `_id`s each write may change to
 * `assertAlive`: they are what `release` stamps again when the write landed too late.
 */
export interface WriteHooks {
  /**
   * Fields a write must read before writing: `_id`, the number field, `_tags`, `_tv`, the fields of the tag rules,
   * the membership fields.
   */
  readonly projection: Record<string, 1>
  /**
   * Takes a change number for one write. Never in `session`: the number is taken outside it. When `release` (or
   * `ahead` replacing the number) runs while `session` is in a transaction, the number is held until the session
   * emits `'ended'` (one listener per session releases all its numbers), so readers stay before it until the
   * transaction is over; an aborted transaction releases the same way. That release is asynchronous: right after
   * `endSession()` resolves the numbers may still be in flight (and the docs being stamped again, should the commit
   * have landed after this process could have been declared dead). One session reused for many transactions holds
   * the numbers of all of them until it ends, and the collection's safe mark stays before the first meanwhile:
   * devices see none of the collection's later writes. A session that is never ended keeps its numbers in flight
   * until the reaper removes them after this process dies: ending sessions (`endSession`, `withSession`) promptly
   * is the caller's job.
   */
  begin(o?: { session?: ClientSession }): Promise<WriteTicket>
  /**
   * The doc to insert, with `updatedAt`, the number field, its tags (`_tags`) and the rules version (`_tv`) stamped
   * (a caller's values are overwritten). Throws `bad_request` on a non-string `_id`, `TagError` on a value the tag
   * rules cannot read.
   */
  insert(doc: Doc, t: Stamp): Doc
  /**
   * The modifier with `updatedAt` and the number field added to `$set` (and dropped from `$setOnInsert`, where
   * they would conflict). With tag rules, the doc is hidden until `settleTags` tags it: `_tags: ['~retag']` and
   * `_tv` go to `$set` when `retags(modifier, before)`, else to `$setOnInsert` (a doc an upsert inserts). Pass
   * `before`, the doc read for the write (by `projection`); without it a doc tagged under other rules is not
   * caught. Throws on a replacement or pipeline update.
   */
  update(modifier: Record<string, unknown>, t: Stamp, before?: Doc): Record<string, unknown>
  /**
   * Whether the write hides the doc, and `settleTags` must follow it: the modifier can change a field of the tag
   * rules (or `_tags`/`_tv` themselves) or holds an operator this library does not know, or `before` (the doc read
   * for the write) was tagged under other rules than this process's (its `_tv` differs). Such a doc may carry tags
   * by fields only the other rules read, which this process cannot see change: it is tagged again under these rules
   * and carries their version, so readers under the other version refuse the collection (`stale_rules`) until
   * `retag()` runs under theirs. Always `false` without tag rules.
   */
  retags(modifier: Record<string, unknown>, before?: Doc): boolean
  /**
   * The second half of a write that hid a doc (see `update`), before `t`'s number is released: reads the doc, tags
   * it by the rules, and stamps `_tags` and `_tv` on the number read, without changing `updatedAt`. The number stays
   * when it is `t`'s; a doc another write overtook (its number is not `t`'s) moves to `t`'s number (via `ahead`,
   * under `assertAlive`), so readers that passed the other number while the doc was hidden still get it.
   * A miss (a write landed between) reads again, up to 20 times, then throws `SyncError('retry')`, the doc left
   * hidden. Answers the stamp and `n`, the final number the doc carries (`t`'s number at the stamp, a fresh one
   * when the stamp had to move the doc past an overtaking write), or `null` when the doc is gone or no longer hidden.
   */
  settleTags(id: unknown, t: WriteTicket, o?: { session?: ClientSession }): Promise<{ _tags: string[]; _tv: number; n: number } | null>
  /**
   * The tags and rules version a doc as written carries (by the rules, over the fields they read): what `insert`,
   * `replace` and `settleTags` stamp. Throws `TagError` on a value the rules cannot read. Without tag rules: no tags.
   */
  tagsOf(doc: Record<string, unknown>): { _tags: string[]; _tv: number }
  /**
   * The replacement doc stamped as `insert` stamps a doc. Throws on an operator key or an array. A replacement
   * usually has no `_id` (MongoDB keeps the stored one, or an upsert takes the filter's): pass that `_id` as `id`
   * (the doc read, or the one an upsert inserts under), so a rule on `_id` tags it. The doc's own `_id` wins; `id`
   * only tags, it is not added to the replacement.
   */
  replace(doc: Record<string, unknown>, t: Stamp, o?: { id?: unknown }): Record<string, unknown>
  /**
   * The filter that makes the write conditional: the doc still carries the number it was read with, and with tag
   * rules the rules version (`_tv`) too.
   */
  unchanged(before: Doc): Record<string, unknown>
  /**
   * Whether the modifier can change a field of the tag rules or a membership field, or holds an operator this
   * library does not know, or `before` (the doc read for the write) was tagged under other rules (see `retags`).
   * `false` means the doc cannot leave its tags or scope, so no departure needs logging. Always `false` without
   * tag rules.
   */
  moves(modifier: Record<string, unknown>, before?: Doc): boolean
  /**
   * BEFORE the doc write: logs the departure of `before` (projections read for this write) under the ticket's
   * number, with every tag each doc had. Pass the write's `session` so the log entry joins its transaction. A
   * departure logged for a doc that in the end did not leave is harmless: reads check the doc again.
   */
  leaving(before: Doc[], t: WriteTicket, o?: { session?: ClientSession }): Promise<void>
  /** After an update that cannot move docs: signals the tags of `docs` (projections from before the write). */
  touched(docs: Doc[]): void
  /** After an insert: signals the doc's tags. */
  inserted(doc: Doc): void
  /** After the write: signals the tags of before and after. Logs nothing. */
  updated(before: Doc[], after: Doc[]): void
  /** After a delete: signals the tags of the docs. Logs nothing. */
  removed(docs: Doc[]): void
}

/** `WriteHooks` with what only the package calls. */
export interface WriteHooksInternal extends WriteHooks {
  /**
   * The step of `retag()` over one batch, under `t` (begun by the caller, released by it): `docs`, read by
   * `projection` plus `_tv`, are tagged by the rules; each whose `_tags`/`_tv` differ moves past every number read (`ahead`),
   * logs a departure under the tags it loses (old − new), and is stamped `_tags`, `_tv` and `t`'s number on the number
   * it was read with (`updatedAt` stays). A doc the rules cannot tag (`TagError`) is hidden the same way (`RETAG`, the
   * current version) and counted `failed`. Docs a stamp missed are read again, up to 20 times, then `SyncError('retry')`.
   * Signals the old and the new tags of every doc it stamped. `fixed`: the docs found differing and stamped.
   */
  retagDocs(docs: Doc[], t: WriteTicket): Promise<{ fixed: number; failed: number }>
}

const KNOWN_OPERATORS = new Set([
  '$set', '$unset', '$inc', '$mul', '$min', '$max', '$push', '$pull', '$pullAll',
  '$addToSet', '$pop', '$currentDate', '$bit', '$setOnInsert', '$rename',
])

export function writeHooks(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): WriteHooks {
  const { retagDocs: _, ...hooks } = writeHooksInternal(target, o)
  return hooks
}

/** `writeHooks` with the internal steps; used inside the package only. */
export function writeHooksInternal(target: TrackedTarget, o: { signal?(keys: string[]): void } = {}): WriteHooksInternal {
  const { collection, rules, updatedAt, membershipFields, removals, numbers, numberField, now } = target.options
  const name = collection.collectionName
  const projection: Record<string, 1> = { _id: 1, [numberField]: 1 }
  for (const f of [...(rules ? [TAGS, TAGS_VERSION, ...rules.fields] : []), ...membershipFields]) projection[f] = 1

  /** The doc's tags a user may hold (a reserved `~` tag is no one's). */
  const visibleTags = (doc: Record<string, unknown> | null | undefined): string[] => heldTags(doc?.[TAGS])

  const emit = (docs: Record<string, unknown>[]) => {
    if (!o.signal) return
    const keys = [...new Set(docs.flatMap(visibleTags))]
    if (keys.length > 0) o.signal(keys)
  }

  /** The doc with its tags and the rules version stamped (a caller's values are overwritten). */
  const tagsOf = (doc: Record<string, unknown>): { _tags: string[]; _tv: number } =>
    rules ? { [TAGS]: rules.docTags(doc), [TAGS_VERSION]: rules.version } as { _tags: string[]; _tv: number } : { _tags: [], _tv: 1 }
  const tagged = <D extends Record<string, unknown>>(doc: D): D => (rules ? { ...doc, ...tagsOf(doc) } : doc)

  /**
   * The log entry of a doc leaving its tags or scope, from its projection before the write: every tag it had.
   * `logged` names every membership field kept, absent on the doc or not: a field added to membershipFields later
   * is not in it, so a reader matching on that field does not take its absence from `fields` for a null.
   */
  const logged = rules ? [...membershipFields] : []
  const entryOf = (doc: Doc) => {
    const fields: Record<string, unknown> = {}
    for (const f of logged) if (doc[f] !== undefined) fields[f] = doc[f]
    return { id: String(doc._id), tags: visibleTags(doc), fields, logged }
  }

  // A modifier naming `_tags` or `_tv` itself is retagged too: the stamp overwrites what it set.
  const ruled = new Set(rules ? [...rules.fields, TAGS, TAGS_VERSION] : [])
  const watched = new Set([...ruled, ...logged])
  /** Whether the modifier can change one of `fields` (a path reads its root; a `$rename` target counts), or holds an unknown operator. */
  const touches = (modifier: Record<string, unknown>, fields: Set<string>) => {
    const reaches = (path: string) => fields.has(path.split('.', 1)[0])
    for (const [op, spec] of Object.entries(modifier)) {
      if (!KNOWN_OPERATORS.has(op)) return true
      if (spec === null || typeof spec !== 'object') return true
      for (const [path, value] of Object.entries(spec)) {
        if (reaches(path)) return true
        if (op === '$rename' && typeof value === 'string' && reaches(value)) return true
      }
    }
    return false
  }
  /**
   * A doc read for a write that was tagged under other rules than this process's (another `_tv`, or none): its tags
   * may answer fields only the other rules read, which a write under these rules cannot see change. Such a write
   * hides it and tags it under these rules, as a write that changes a rule field does.
   */
  const stale = (before: Doc | undefined) => !!rules && before !== undefined && before[TAGS_VERSION] !== rules.version
  const retags = (modifier: Record<string, unknown>, before?: Doc) => !!rules && (touches(modifier, ruled) || stale(before))

  const numberOf = (doc: Doc) => {
    const v = doc[numberField]
    return typeof v === 'number' && Number.isFinite(v) ? v : 0
  }

  /**
   * One number of a ticket: the epoch read before it was taken, the docs written under it (by `_id`, keyed by
   * type and value), the departures logged under it, and the liveness at its first passing `assertAlive`.
   */
  type Held = { n: number; epoch: number; ids: Map<string, unknown>; entries: Entry[]; checked?: Liveness }
  type Entry = ReturnType<typeof entryOf>

  const idKey = (id: unknown) => `${typeof id}:${String(id)}`

  /** A number taken, with the epoch read before the take: a beat after it that ends the epoch is seen. */
  const takeHeld = async (o?: { above?: number }): Promise<Held> => {
    const epoch = numbers.epoch()
    const n = await numbers.take(name, o)
    return { n, epoch, ids: new Map(), entries: [] }
  }

  const message = (e: unknown) => (e instanceof Error ? e.message : String(e))

  /**
   * The docs of a late write to stamp again: the number it landed under, the numbers they may carry from it (`olds`:
   * the late one, then each fresh one whose stamp failed after it was sent, its reply lost and the stamp landed),
   * their `_id`s and its departures.
   */
  type Repair = { late: number; olds: number[]; ids: unknown[]; entries: Entry[] }

  /**
   * One attempt at a repair: a fresh number (pushed to `fresh`, for the caller to hold or release), this process
   * alive under it, the departures logged again under it, and the docs still carrying one of `olds` stamped with it.
   * Returns the fresh number with `checked` set before the stamp: whether that stamp itself may have landed late.
   * Throws as its steps do. Any fresh number is above every safe mark read before it was taken, so devices that read
   * past the late one get the docs once a stamp lands.
   */
  const restamp = async (r: Repair, fresh: Held[]): Promise<Held> => {
    const next = await takeHeld()
    fresh.push(next)
    // Alive before logging, so an attempt that retries leaves no departure under the number it abandons; again
    // after, since the log's own write may outlast the liveness window.
    numbers.assertAlive(next.epoch)
    if (removals && r.entries.length > 0) await removals.record(name, r.entries, { n: next.n })
    numbers.assertAlive(next.epoch)
    next.checked = numbers.liveness()
    if (r.ids.length === 0) return next
    // Only docs still carrying a number of this write: one a newer write changed meanwhile carries a higher one.
    const filter = { _id: { $in: r.ids }, [numberField]: { $in: [...new Set(r.olds)] } }
    try {
      await collection.updateMany(filter, { $set: { [numberField]: next.n } }, { maxTimeMS: numbers.writeTimeoutMs })
    } catch (e) {
      // The stamp may have landed with its reply lost: its number may be on the docs too. Kept: the late number and
      // the latest OLDS - 1 (a doc carries the number of the last stamp that landed; an older one stays on it only
      // if every later stamp failed before reaching it).
      r.olds.push(next.n)
      if (r.olds.length > OLDS) r.olds.splice(1, r.olds.length - OLDS)
      throw e
    }
    // Landed: every matched doc now carries this number.
    r.olds = [next.n]
    return next
  }

  /**
   * Moves into `holds` the fresh numbers worth keeping in flight while a repair waits, and returns the others, to
   * release. The oldest is kept: a newer one would let readers pass writes that finished between the two. A later
   * one joins only when it was taken under a later epoch than the last kept: the epoch moved on after that one was
   * taken, so this process may have been declared dead since and the reaper may have taken it (`assertAlive` under
   * its epoch would throw).
   */
  const keepHolds = (holds: Held[], fresh: Held[]): Held[] => {
    const rest: Held[] = []
    for (const f of fresh) {
      const last = holds.at(-1)
      if (!last || f.epoch !== last.epoch) holds.push(f)
      else rest.push(f)
    }
    return rest
  }

  /**
   * Hands a repair that could not finish over to the numbers' heartbeat: an attempt on every tick while this
   * process lives, until a stamp lands in time. `holds`, fresh numbers taken after the late write landed (see
   * `keepHolds`), stay in flight meanwhile: a device cannot read past a write that finished after the late one while
   * it waits. When no fresh number could be taken before the hand-over (its first take failed), nothing is held
   * until an attempt takes one. The holds go when the repair is done, at the numbers' `stop()`, or after
   * HOLD_ATTEMPTS attempts (a repair that keeps failing, e.g. on a validator, must not freeze the collection's
   * feed): then logged at error, and the attempts go on without holding, backing off (each logs the departures
   * again, see `BACKOFF_FIRST_MS`).
   */
  const queue = (r: Repair, why: string, holds: Held[]) => {
    const what = `${name}: the docs ${r.ids.map(String).join(', ') || '(none)'} written under number ${r.late}`
    console.warn(`@apartx/sync: ${what} may have landed after this process could be declared dead, and stamping them again did not finish (${why}); it is tried again on every heartbeat while this process lives`)
    let attempts = 0
    let holding = true
    /** Past HOLD_ATTEMPTS: the wait before the next attempt, and the monotonic time it ends. */
    let backoff = 0
    let due = 0
    numbers.defer({
      what,
      async run() {
        if (!holding && numbers.liveness().at < due) return false
        const fresh: Held[] = []
        let done = false
        let failure: unknown
        try {
          const next = await restamp(r, fresh)
          done = !numbers.lost(next.checked!)
          return done
        } catch (e) {
          failure = e
          throw e
        } finally {
          attempts++
          let drop = fresh
          if (done) drop = [...fresh, ...holds.splice(0)]
          else if (holding && attempts >= HOLD_ATTEMPTS) {
            holding = false
            drop = [...fresh, ...holds.splice(0)]
            console.error(`@apartx/sync: ${what}: stamping them again failed ${attempts} times (last: ${failure === undefined ? 'it kept landing late' : message(failure)}); the feed of "${name}" no longer waits for it, devices may pass them until a stamp lands`)
          } else if (holding) drop = keepHolds(holds, fresh)
          if (!done && !holding) {
            backoff = Math.min(backoff === 0 ? BACKOFF_FIRST_MS : backoff * 2, BACKOFF_MAX_MS)
            due = numbers.liveness().at + backoff
          }
          for (const x of drop) await numbers.release(name, x.n)
        }
      },
      async abandon() {
        for (const x of holds.splice(0)) await numbers.release(name, x.n)
      },
    })
  }

  /**
   * Lets go of a number: first, while this process may have been declared dead since the first `assertAlive` under
   * it (a reader may have read past it before its writes landed), the docs written under it that still carry it
   * are stamped with a fresh number and its departures logged again under that one; then every number goes. A
   * round that finds this process not alive enough to stamp (`assertAlive` throws `retry`, as when the late write
   * returned right after a pause, before the next heartbeat tick) waits for a beat before the next round. A stamp
   * that lands late again is repaired the same way. After REPAIRS rounds, or at once on any other failure (a take,
   * a log entry, a stamp or a beat that failed), the repair goes to the numbers' heartbeat (`Numbers.defer`), which
   * tries it again on every tick while this process lives, the oldest fresh number kept in flight meanwhile (see
   * `keepHolds`, `queue`). Never throws.
   */
  const settle = async (h: Held): Promise<void> => {
    const fresh: Held[] = []
    const holds: Held[] = []
    try {
      if (!h.checked || !numbers.lost(h.checked)) return
      const r: Repair = { late: h.n, olds: [h.n], ids: [...h.ids.values()], entries: [...h.entries] }
      let why = 'it kept landing late'
      for (let round = 0; round < REPAIRS; round++) {
        try {
          const next = await restamp(r, fresh)
          if (!numbers.lost(next.checked!)) return
          why = 'it kept landing late'
          continue
        } catch (e) {
          why = message(e)
          if (!(e instanceof SyncError && e.code === 'retry')) break
        }
        // Not alive enough to stamp yet: a beat now, then again with another fresh number.
        try {
          await numbers.beat()
        } catch (b) {
          why = `could not beat: ${message(b)}`
          break
        }
      }
      // Fresh numbers stay in flight while the repair waits (see `keepHolds`, `queue`).
      const kept: Held[] = []
      keepHolds(kept, fresh)
      queue(r, why, kept)
      holds.push(...kept)
    } catch (e) {
      console.error(`@apartx/sync: ${name}: the repair of a late write under number ${h.n} failed: ${message(e)}`)
    } finally {
      for (const x of [h, ...fresh]) if (!holds.includes(x)) await numbers.release(name, x.n)
    }
  }

  // Numbers of finished transactional writes, by the session whose end settles them.
  const held = new WeakMap<ClientSession, Held[]>()
  const holdUntilEnd = (session: ClientSession, h: Held) => {
    const list = held.get(session)
    if (list) {
      list.push(h)
      return
    }
    held.set(session, [h])
    session.once('ended', () => {
      const all = held.get(session) ?? []
      held.delete(session)
      void Promise.all(all.map(settle))
    })
  }

  /** The current number of each ticket, for `leaving`. */
  const current = new WeakMap<object, () => Held>()

  /**
   * Logs `entries` under the ticket's number; the ticket keeps them and the `_id`s of `docs` for a late landing's
   * repair (a ticket of another `writeHooks` counts by its `n` alone).
   */
  const depart = async (entries: Entry[], docs: Doc[], t: WriteTicket, session?: ClientSession) => {
    if (!removals || entries.length === 0) return
    const h = current.get(t)?.()
    const n = h?.n ?? t.n
    await removals.record(name, entries, { n, ...(session ? { session } : {}) })
    if (!h || h.n !== n) return
    h.entries.push(...entries)
    for (const d of docs) h.ids.set(idKey(d._id), d._id)
  }

  // With tag rules the rules version read is a condition too: a write decides by it whether to hide the doc.
  const unchanged = (before: Doc): Record<string, unknown> => {
    const v = before[numberField]
    const at = { [numberField]: v === undefined ? null : v }
    return rules ? { ...at, [TAGS_VERSION]: before[TAGS_VERSION] ?? null } : at
  }

  /** Whether the doc carries exactly these tags under this version. */
  const carries = (doc: Doc, stamp: { _tags: string[]; _tv: number }) => {
    const tags = doc[TAGS]
    return (
      doc[TAGS_VERSION] === stamp._tv &&
      Array.isArray(tags) &&
      tags.length === stamp._tags.length &&
      tags.every((tag, i) => tag === stamp._tags[i])
    )
  }

  return {
    projection,

    async begin(opts = {}) {
      // Never in the caller's session: every transaction of the collection would collide on the numbers record.
      let h = await takeHeld()
      let released = false
      // In a transaction the docs become visible at commit: its numbers wait for the session's end.
      const letGo = (x: Held) => (opts.session?.inTransaction() ? holdUntilEnd(opts.session, x) : settle(x))
      const ticket: WriteTicket = {
        get n() {
          return h.n
        },
        async ahead(docs) {
          const top = docs.reduce((m, d) => Math.max(m, numberOf(d)), 0)
          if (top < h.n) return
          // One take past the doc's number, whatever seq is (a numbers record behind the docs included).
          const old = h
          h = await takeHeld({ above: top })
          // Nothing written under the old number yet (no `assertAlive` passed): it goes at once, transaction or not.
          await (old.checked ? letGo(old) : settle(old))
        },
        assertAlive(ids) {
          numbers.assertAlive(h.epoch)
          h.checked ??= numbers.liveness()
          for (const id of ids ?? []) h.ids.set(idKey(id), id)
        },
        async release() {
          if (released) return
          released = true
          await letGo(h)
        },
      }
      current.set(ticket, () => h)
      return ticket
    },

    unchanged,

    moves(modifier, before) {
      return !!rules && (touches(modifier, watched) || stale(before))
    },

    retags,

    tagsOf,

    async settleTags(id, t, opts = {}) {
      if (!rules) return null
      const fields = { _id: 1, [numberField]: 1, [TAGS]: 1, ...Object.fromEntries(rules.fields.map((f) => [f, 1])) }
      const session = opts.session ? { session: opts.session } : {}
      for (let i = 0; i < TAG_ATTEMPTS; i++) {
        const doc = await collection.findOne({ _id: id }, { projection: fields, ...session })
        if (!doc || !Array.isArray(doc[TAGS]) || !doc[TAGS].includes(RETAG)) return null
        // A value no rule can read throws `TagError` here: the doc stays hidden, the number goes with the caller's `finally`.
        const stamp = tagsOf(doc)
        // A write that overtook the hiding one left its own number on the doc, and readers may be past it while the
        // doc was hidden. The doc then moves to this ticket's number (a higher one if the doc's is not below it),
        // under the liveness check: readers get it once the number goes, and a late landing is repaired with the
        // ticket's other docs. On the ticket's number already, the number and `updatedAt` stay.
        const moved = doc[numberField] !== t.n
        if (moved) {
          await t.ahead([doc as Doc])
          t.assertAlive([id])
        }
        // On the number read: a write that landed since stamps its own number, and the doc is read again.
        const r = await collection.updateOne(
          { _id: id, [numberField]: doc[numberField] ?? null, [TAGS]: RETAG },
          { $set: moved ? { ...stamp, [numberField]: t.n } : stamp },
          { maxTimeMS: numbers.writeTimeoutMs, ...session },
        )
        if (r.matchedCount === 1) return { ...stamp, n: moved ? t.n : numberOf(doc as Doc) }
      }
      throw new SyncError('retry', `${name}: the doc ${String(id)} changed under ${TAG_ATTEMPTS} attempts to tag it (number ${t.n}); it stays hidden until retag()`)
    },

    touched(docs) {
      emit(docs)
    },

    insert(doc, t) {
      if (typeof doc._id !== 'string') throw new SyncError('bad_request', '_id must be a string')
      return tagged({ ...doc, [updatedAt]: new Date(now()), [numberField]: t.n })
    },

    update(modifier, t, before) {
      if (Array.isArray(modifier)) throw new Error('operator update required')
      const keys = Object.keys(modifier)
      if (keys.length === 0 || keys.some((k) => !k.startsWith('$'))) throw new Error('operator update required')
      const set = modifier.$set as Record<string, unknown> | undefined
      // A write that can change the doc's tags, or meets a doc tagged under other rules, hides it (`RETAG`) until
      // `settleTags` tags it; an upsert hides the doc it inserts the same way. Any other update leaves the tags alone.
      const hide = rules ? { [TAGS]: [RETAG], [TAGS_VERSION]: rules.version } : {}
      const retag = retags(modifier, before)
      const stamped: Record<string, unknown> = {
        ...modifier,
        $set: { ...set, [updatedAt]: new Date(now()), [numberField]: t.n, ...(retag ? hide : {}) },
      }
      // The `$set` stamp wins: the same field in `$setOnInsert` is a conflict for the server.
      const onInsert = modifier.$setOnInsert
      // Not an object: left as given, for the server to refuse.
      if (onInsert !== undefined && (onInsert === null || typeof onInsert !== 'object')) return stamped
      const { [updatedAt]: _, [numberField]: __, [TAGS]: ___, [TAGS_VERSION]: ____, ...rest } =
        onInsert !== null && typeof onInsert === 'object' ? (onInsert as Record<string, unknown>) : {}
      const inserted = { ...rest, ...(retag ? {} : hide) }
      if (Object.keys(inserted).length > 0) stamped.$setOnInsert = inserted
      else delete stamped.$setOnInsert
      return stamped
    },

    replace(doc, t, opts = {}) {
      if (Array.isArray(doc) || doc === null || typeof doc !== 'object' || Object.keys(doc).some((k) => k.startsWith('$'))) {
        throw new Error('replacement document required')
      }
      const stamped = { ...doc, [updatedAt]: new Date(now()), [numberField]: t.n }
      if (!rules) return stamped
      return { ...stamped, ...tagsOf(opts.id === undefined ? stamped : { _id: opts.id, ...stamped }) }
    },

    async leaving(before, t, opts = {}) {
      if (!rules || !removals) return
      // A doc without tags was visible to no one: nothing to log.
      await depart(before.map(entryOf).filter((e) => e.tags.length > 0), before, t, opts.session)
    },

    async retagDocs(docs, t) {
      if (!rules) return { fixed: 0, failed: 0 }
      const fixed = new Set<string>()
      const failed = new Set<string>()
      const stamped: Record<string, unknown>[] = []
      try {
        for (let i = 0; i < TAG_ATTEMPTS; i++) {
          const plans: { doc: Doc; stamp: { _tags: string[]; _tv: number } }[] = []
          for (const doc of docs) {
            const key = idKey(doc._id)
            let stamp: { _tags: string[]; _tv: number }
            try {
              stamp = tagsOf(doc)
              failed.delete(key)
            } catch (e) {
              if (!(e instanceof TagError)) throw e
              // Hidden from everyone until its fields can be tagged; a later 'stale' pass checks it again.
              stamp = { [TAGS]: [RETAG], [TAGS_VERSION]: rules.version } as { _tags: string[]; _tv: number }
              failed.add(key)
              fixed.delete(key)
            }
            if (!carries(doc, stamp)) plans.push({ doc, stamp })
          }
          if (plans.length === 0) return { fixed: fixed.size, failed: failed.size }
          const before = plans.map((p) => p.doc)
          // Past every number read: a device that passed the doc's number gets it again under its new tags.
          await t.ahead(before)
          // Departures under the tags each doc loses, before any stamp: a reader of those tags learns it left them.
          const entries = plans.flatMap(({ doc, stamp }) => {
            const lost = visibleTags(doc).filter((tag) => !stamp._tags.includes(tag))
            return lost.length > 0 ? [{ ...entryOf(doc), tags: lost }] : []
          })
          await depart(entries, before, t)
          t.assertAlive(before.map((d) => d._id))
          for (const { doc, stamp } of plans) {
            stamped.push(doc, stamp)
            if (!failed.has(idKey(doc._id))) fixed.add(idKey(doc._id))
          }
          // On the number read: a write that landed since stamps its own number, and the doc is read again.
          const r = await collection.bulkWrite(
            plans.map(({ doc, stamp }) => ({
              updateOne: { filter: { _id: doc._id, ...unchanged(doc) }, update: { $set: { ...stamp, [numberField]: t.n } } },
            })),
            { ordered: false, maxTimeMS: numbers.writeTimeoutMs },
          )
          if (r.matchedCount === plans.length) return { fixed: fixed.size, failed: failed.size }
          const ids = before.map((d) => d._id)
          docs = (await collection.find({ _id: { $in: ids } }, { projection: { ...projection, [TAGS_VERSION]: 1 } }).toArray()) as Doc[]
          // Gone meanwhile: neither fixed nor failing.
          const found = new Set(docs.map((d) => idKey(d._id)))
          for (const id of ids) {
            if (found.has(idKey(id))) continue
            fixed.delete(idKey(id))
            failed.delete(idKey(id))
          }
        }
        throw new SyncError('retry', `${name}: docs changed under ${TAG_ATTEMPTS} attempts to retag them (number ${t.n}); run retag() again`)
      } finally {
        emit(stamped)
      }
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
