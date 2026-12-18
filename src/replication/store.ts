import Dexie from 'dexie'
import type { CollectionDef } from '../define'
import type { DigestId, Doc, StreamKey, StreamResponse } from '../protocol'
import { withTruth, type WriteDeps } from '../write/overlay'

export type StreamState = StreamKey & {
  checkpoint: unknown
  gen: number
  sweepPending: boolean
  lastPulledAt: number | null
  lastDigestAt: number | null
  /** Server-only ids seen by the last reconciliation, awaiting confirmation; absent = none. */
  suspects?: string[]
  suspectsAt?: number
  /** When each tab (by id) last started a round pulling the stream. A lease younger than the lease duration makes it live. */
  leases?: Record<string, number>
  /** A doc was deleted while the stream was not live, taking its membership along: the stream re-pulls from null when synced again. */
  dirty?: boolean
  /** Some membership of the stream may be in doubt: checked once the stream is no longer live. */
  doubts?: boolean
  /**
   * A guest pull (by a tab that does not lease the stream) drained it since its last new doubt: it is not
   * pulled as a guest again until another doubt arrives. Cleared with `doubts` and by each new doubt.
   */
  doubtsChecked?: boolean
  /** The `ackedThrough` of the page that last drained the stream: its docs include every mutation up to it. */
  acked?: number
}

/**
 * The time and the lease duration that decide which streams are live; `tabId` names the instance that
 * applies a change, whose own fresh leases need no doubt. `ackedThrough` (that response's) is recorded
 * as `ack` on every membership row it writes, and as `acked` on every stream the change drains, where
 * acked = min(the draining page's ack, its `ackCap` when it paged on from an earlier read).
 */
export type Clock = { now: number; lease: number; tabId?: string; ackedThrough?: number }

type StreamRow = StreamState & { key: string }

export function streamId(key: StreamKey): string {
  return `${key.collection}|${key.scope ?? ''}`
}

/** IndexedDB cannot index null, so membership rows store an empty string for "no scope". */
const memberScope = (key: StreamKey) => key.scope ?? ''

function emptyRow(key: StreamKey): StreamRow {
  return {
    key: streamId(key),
    collection: key.collection,
    scope: key.scope,
    checkpoint: null,
    gen: 0,
    sweepPending: false,
    lastPulledAt: null,
    lastDigestAt: null,
  }
}

async function readRow(db: Dexie, key: StreamKey): Promise<StreamRow> {
  return ((await db.table('_streams').get(streamId(key))) as StreamRow | undefined) ?? emptyRow(key)
}

export async function readStreams(db: Dexie, keys: StreamKey[]): Promise<StreamState[]> {
  const rows = (await db.table('_streams').bulkGet(keys.map(streamId))) as (StreamRow | undefined)[]
  return keys.map((key, i) => {
    const { key: _key, ...state } = rows[i] ?? emptyRow(key)
    return state
  })
}

function memberRange(db: Dexie, key: StreamKey) {
  const scope = memberScope(key)
  return db
    .table('_members')
    .where(':id')
    .between([key.collection, scope, Dexie.minKey], [key.collection, scope, Dexie.maxKey])
}

export async function memberIds(db: Dexie, key: StreamKey): Promise<string[]> {
  return (await memberRange(db, key).primaryKeys()).map((pk) => (pk as [string, string, string])[2])
}

/**
 * `ack`: the `ackedThrough` of the page that last delivered the doc to this stream. The server answers a page
 * only when no mutation of this client runs or finished during its read, so the doc version it carries holds
 * the effect of every mutation up to that ack (the server never undoes one; when the lastSeq never settles it
 * answers busy instead of a page). A mutation whose handler outlives the journal's `runTimeout` is not covered.
 */
type MemberRow = { collection: string; scope: string; id: string; gen?: number; doubt?: boolean; ack?: number }

const memberKey = (m: MemberRow): StreamKey => ({ collection: m.collection, scope: m.scope === '' ? null : m.scope })

/** A stream is live while some tab's lease on it is younger than the lease duration; a row without leases is not. */
export function isLive(state: Pick<StreamState, 'leases'>, clock: Clock): boolean {
  return Object.values(state.leases ?? {}).some((at) => clock.now - at < clock.lease)
}

/** The stream is synced by the tab applying the change itself: it will receive its own deletions. */
function ownedBy(state: Pick<StreamState, 'leases'>, clock: Clock): boolean {
  const at = clock.tabId === undefined ? undefined : state.leases?.[clock.tabId]
  return at !== undefined && clock.now - at < clock.lease
}

/**
 * Stream rows read within one transaction, written back once at its end. Rows are loaded with `load`
 * (a Dexie promise, so the transaction stays alive) and then read synchronously with `row`.
 */
class StreamRows {
  private rows = new Map<string, StreamRow>()
  constructor(private db: Dexie) {}

  load(keys: StreamKey[]): Promise<void> {
    const missing = keys.filter((key) => !this.rows.has(streamId(key)))
    return this.db
      .table('_streams')
      .bulkGet(missing.map(streamId))
      .then((found: (StreamRow | undefined)[]) => {
        missing.forEach((key, i) => this.rows.set(streamId(key), found[i] ?? emptyRow(key)))
      })
  }

  row(key: StreamKey): StreamRow {
    const row = this.rows.get(streamId(key))
    if (!row) throw new Error(`stream ${streamId(key)} not loaded`)
    return row
  }

  flush(): Promise<unknown> {
    return this.db.table('_streams').bulkPut([...this.rows.values()])
  }
}

const membersOf = (db: Dexie, collection: string, id: string) =>
  db.table('_members').where('[collection+id]').equals([collection, id]).toArray() as Promise<MemberRow[]>

/** Deletes a doc with all its memberships, every one of a stream that is not live; those streams turn dirty. */
async function evict(db: Dexie, rows: StreamRows, collection: string, id: string, members: MemberRow[]): Promise<void> {
  await db.table('_members').bulkDelete(members.map((m) => [m.collection, m.scope, m.id]))
  await rows.load(members.map(memberKey))
  for (const m of members) rows.row(memberKey(m)).dirty = true
  await db.table(collection).delete(id)
}

/**
 * Removes one membership. The doc goes when no membership remains, or when all remaining ones belong to
 * streams no tab syncs (no live lease): those go along and their streams turn dirty. When a live stream
 * still holds the doc, it stays; each remaining membership is put in doubt, to be checked once its stream
 * is no longer live, except those of streams this tab syncs itself (they receive their own deletions).
 * The dropped membership's `ack` carries over to the remaining ones: the held version never goes back to a
 * lower number (rule 7), so it still holds every effect up to that ack. Every path that removes one
 * membership of a doc that stays (a response's deletion, a reset's sweep, reconcile's ghosts) goes through here.
 */
async function dropMember(db: Dexie, rows: StreamRows, key: StreamKey, id: string, clock: Clock): Promise<void> {
  const pk = [key.collection, memberScope(key), id]
  const dropped = (await db.table('_members').get(pk)) as MemberRow | undefined
  await db.table('_members').delete(pk)
  let others = await membersOf(db, key.collection, id)
  if (others.length === 0) {
    await db.table(key.collection).delete(id)
    return
  }
  const ack = dropped?.ack ?? 0
  const lifted = others.filter((m) => (m.ack ?? 0) < ack).map((m) => ({ ...m, ack }))
  if (lifted.length > 0) {
    await db.table('_members').bulkPut(lifted)
    others = others.map((m) => lifted.find((l) => l.scope === m.scope) ?? m)
  }
  await rows.load(others.map(memberKey))
  const owners = others.map((m) => rows.row(memberKey(m)))
  if (!owners.some((row) => isLive(row, clock))) {
    await evict(db, rows, key.collection, id, others)
    return
  }
  const doubted = others.filter((_, i) => !ownedBy(owners[i], clock))
  await db.table('_members').bulkPut(doubted.map((m) => ({ ...m, doubt: true })))
  for (const m of doubted) {
    const row = rows.row(memberKey(m))
    row.doubts = true
    delete row.doubtsChecked
  }
}

export async function dropMembers(
  db: Dexie,
  key: StreamKey,
  ids: string[],
  clock: Clock,
  deps?: WriteDeps,
): Promise<void> {
  await withTruth(db, deps, [key.collection, '_members', '_streams'], async () => {
    const rows = new StreamRows(db)
    for (const id of ids) await dropMember(db, rows, key, id, clock)
    await rows.flush()
  }, truthOptions(db, clock))
}

async function sweep(db: Dexie, rows: StreamRows, key: StreamKey, gen: number, clock: Clock): Promise<void> {
  const stale = await memberRange(db, key).filter((m) => (m.gen ?? 0) < gen).toArray()
  for (const member of stale) await dropMember(db, rows, key, member.id, clock)
}

async function updateRow(db: Dexie, key: StreamKey, patch: (row: StreamRow) => void): Promise<void> {
  await db.transaction('rw', '_streams', async () => {
    const row = await readRow(db, key)
    patch(row)
    await db.table('_streams').put(row)
  })
}

/**
 * Pulls the stream again from null; docs not delivered again are swept when it completes. `acked` stays:
 * every finished mutation up to it is in server truth, which is all the reset stream can deliver.
 */
function resetRow(row: StreamRow): void {
  row.checkpoint = null
  row.gen += 1
  row.sweepPending = true
  clearSuspects(row)
}

/**
 * How far sent mutations may leave the queue: as far as every live, clean stream has drained (a stream
 * never drained counts as 0), since each holds every effect up to its `acked`; with no such stream,
 * `fallback`. Further, a confirmed edit to a doc a lagging stream holds would show its pre-mutation version
 * until that stream is pulled.
 */
export async function ackedLimit(db: Dexie, clock: Clock, fallback: number): Promise<number> {
  const rows = ((await db.table('_streams').toArray()) as StreamRow[]).filter((row) => isLive(row, clock) && !row.dirty)
  if (rows.length === 0) return fallback
  return Math.min(...rows.map((row) => row.acked ?? 0))
}

/**
 * The `seq` every live, clean stream has drained past (a stream never drained counts as 0); with no
 * live stream, the limit the last round dropped with (`_meta` `acked`). A sent mutation up
 * to it left no doc on the server that no stream delivered.
 */
export async function liveAcked(db: Dexie, clock: Clock): Promise<number> {
  const rows = ((await db.table('_streams').toArray()) as StreamRow[]).filter((row) => isLive(row, clock) && !row.dirty)
  if (rows.length > 0) return Math.min(...rows.map((row) => row.acked ?? 0))
  return ((await db.table('_meta').get('acked'))?.value as number | undefined) ?? 0
}

const truthOptions = (db: Dexie, clock: Clock) => ({ limit: () => liveAcked(db, clock) })

export function markReset(db: Dexie, key: StreamKey): Promise<void> {
  return updateRow(db, key, resetRow)
}

/**
 * Stamps this tab's lease on streams it is about to pull, dropping lapsed leases. A dirty stream among
 * them is reset first: docs it held were deleted while no tab synced it.
 */
export async function claimStreams(db: Dexie, keys: StreamKey[], tabId: string, clock: Clock): Promise<void> {
  await db.transaction('rw', '_streams', async () => {
    const found = (await db.table('_streams').bulkGet(keys.map(streamId))) as (StreamRow | undefined)[]
    const rows = keys.map((key, i) => found[i] ?? emptyRow(key))
    for (const row of rows) {
      const leases = Object.entries(row.leases ?? {}).filter(([, at]) => clock.now - at < clock.lease)
      row.leases = { ...Object.fromEntries(leases), [tabId]: clock.now }
      if (!row.dirty) continue
      resetRow(row)
      delete row.dirty
    }
    await db.table('_streams').bulkPut(rows)
  })
}

/** Drops this tab's lease from the given streams, or from every stream when `keys` is omitted. */
export async function releaseLeases(db: Dexie, tabId: string, keys?: StreamKey[]): Promise<void> {
  await db.transaction('rw', '_streams', async () => {
    const table = db.table('_streams')
    const rows = (keys ? await table.bulkGet(keys.map(streamId)) : await table.toArray()) as (StreamRow | undefined)[]
    const held = rows.filter((row): row is StreamRow => !!row?.leases && tabId in row.leases)
    for (const row of held) delete row.leases![tabId]
    await table.bulkPut(held)
  })
}

/**
 * Settles doubted memberships of streams that are no longer live: a doc no live stream holds goes with
 * its memberships (their streams turn dirty); otherwise the doubt is lifted. Reads only stream rows when
 * no lapsed stream has doubts.
 */
export async function sweepLapsed(db: Dexie, clock: Clock, deps?: WriteDeps): Promise<void> {
  const tables = new Set(db.tables.map((t) => t.name))
  const all = (await db.table('_streams').toArray()) as StreamRow[]
  const lapsed = all.filter((row) => row.doubts && !isLive(row, clock) && tables.has(row.collection))
  if (lapsed.length === 0) return
  await withTruth(db, deps, [...new Set(lapsed.map((row) => row.collection)), '_members', '_streams'], async () => {
    const rows = new StreamRows(db)
    await rows.load(lapsed)
    for (const key of lapsed) {
      const row = rows.row(key)
      if (!row.doubts || isLive(row, clock)) continue
      const doubted = (await memberRange(db, row).filter((m) => !!m.doubt).toArray()) as MemberRow[]
      for (const m of doubted) await settle(db, rows, m, clock)
      delete row.doubts
      delete row.doubtsChecked
    }
    await rows.flush()
  }, truthOptions(db, clock))
}

/**
 * Streams to pull as a guest: doubted, not checked since the last doubt, live (another tab leases them),
 * clean, not in `exclude` and of a known table (one of `collections` when given: a table may outlive its
 * definition); the one pulled longest ago first, at most `max`.
 */
export async function doubtedStreams(
  db: Dexie,
  clock: Clock,
  exclude: StreamKey[],
  max: number,
  collections?: string[],
): Promise<StreamKey[]> {
  const tables = new Set(collections ?? db.tables.map((t) => t.name))
  const skip = new Set(exclude.map(streamId))
  const all = (await db.table('_streams').toArray()) as StreamRow[]
  return all
    .filter((row) => row.doubts && !row.doubtsChecked && !row.dirty && isLive(row, clock) && !skip.has(row.key) && tables.has(row.collection))
    .sort((a, b) => (a.lastPulledAt ?? -1) - (b.lastPulledAt ?? -1))
    .slice(0, max)
    .map((row) => ({ collection: row.collection, scope: row.scope }))
}

/** Records that a guest pull drained these streams: their current doubts were checked. */
export async function markDoubtsChecked(db: Dexie, keys: StreamKey[]): Promise<void> {
  await db.transaction('rw', '_streams', async () => {
    const rows = (await db.table('_streams').bulkGet(keys.map(streamId))) as (StreamRow | undefined)[]
    const doubted = rows.filter((row): row is StreamRow => !!row?.doubts)
    for (const row of doubted) row.doubtsChecked = true
    await db.table('_streams').bulkPut(doubted)
  })
}

async function settle(db: Dexie, rows: StreamRows, doubted: MemberRow, clock: Clock): Promise<void> {
  const members = await membersOf(db, doubted.collection, doubted.id)
  // Already evicted with another doubted membership of the same doc.
  if (!members.some((m) => m.scope === doubted.scope)) return
  await rows.load(members.map(memberKey))
  const owners = members.map((m) => rows.row(memberKey(m)))
  if (owners.some((row) => isLive(row, clock))) {
    const { doubt: _doubt, ...cleared } = doubted
    await db.table('_members').put(cleared)
    return
  }
  await evict(db, rows, doubted.collection, doubted.id, members)
}

function clearSuspects(row: StreamRow): void {
  delete row.suspects
  delete row.suspectsAt
}

/** Records a clean reconciliation: the digest time moves on and pending suspects are dropped. */
export function touchDigest(db: Dexie, key: StreamKey, at: number): Promise<void> {
  return updateRow(db, key, (row) => {
    row.lastDigestAt = at
    clearSuspects(row)
  })
}

/** Records server-only ids to confirm on a later reconciliation before resetting the stream. */
export function markSuspects(db: Dexie, key: StreamKey, ids: string[], at: number): Promise<void> {
  return updateRow(db, key, (row) => {
    row.lastDigestAt = at
    row.suspects = ids
    row.suspectsAt = at
  })
}

const warned = new Set<string>()

function warnArrayIndexedFields(def: CollectionDef | undefined, doc: Doc): void {
  for (const spec of def?.indexes ?? []) {
    for (const field of Object.keys(spec)) {
      if (!Array.isArray(doc[field])) continue
      const id = `${def!.name}.${field}`
      if (warned.has(id)) continue
      warned.add(id)
      console.warn(`@apartx/sync: field "${field}" of collection "${def!.name}" is indexed but holds an array; indexed fields must be scalar`)
    }
  }
}

/** A change number: finite, numeric. A doc or row without one applies and is compared as before numbers. */
const numberOf = (doc: Doc | undefined | null): number | undefined => {
  const n = doc?._n
  return typeof n === 'number' && Number.isFinite(n) ? n : undefined
}

/**
 * Whether `doc` is an older version than `than` (rules 7 and 14: a row never goes back): both carry a change
 * number and the doc's is lower. A doc of an equal or higher number, or one side without a number, replaces.
 */
function older(doc: Doc, than: Doc): boolean {
  const n = numberOf(doc)
  const m = numberOf(than)
  return n !== undefined && m !== undefined && n < m
}

/**
 * The stream's members as reconciliation digests them: each id with the change number of its server version
 * (the `_base` copy when a queued mutation edited the row, else the row), a plain id when that has none.
 */
export async function memberDigestIds(db: Dexie, key: StreamKey): Promise<DigestId[]> {
  const tables = db.tables.some((t) => t.name === key.collection) ? [key.collection, '_members', '_base'] : ['_members', '_base']
  return db.transaction('r', tables, async () => {
    const ids = await memberIds(db, key)
    if (!tables.includes(key.collection)) return ids
    const rows = (await db.table(key.collection).bulkGet(ids)) as (Doc | undefined)[]
    const base = (await db.table('_base').bulkGet(ids.map((id) => [key.collection, id]))) as ({ doc: Doc | null } | undefined)[]
    return ids.map((id, i) => {
      const n = numberOf(base[i] ? base[i]!.doc : rows[i])
      return n === undefined ? id : { id, n }
    })
  })
}

export async function applyResponse(
  db: Dexie,
  entries: { key: StreamKey; response: StreamResponse; gen: number }[],
  defs: CollectionDef[],
  clock: Clock,
  deps?: WriteDeps,
): Promise<void> {
  const known = new Set(defs.map((d) => d.name))
  const candidates = entries.filter(({ key, response }) => {
    if (response.error) return false
    if (known.has(key.collection)) return true
    console.warn(`@apartx/sync: skipping response for unknown collection "${key.collection}"`)
    return false
  })
  if (candidates.length === 0) return
  const tables = [...new Set(candidates.map((e) => e.key.collection)), '_streams', '_members']

  await withTruth(db, deps, tables, async () => {
    const rows = new StreamRows(db)
    await rows.load(candidates.map((e) => e.key))
    const storedGen = new Map<string, number>()
    const active: typeof candidates = []
    for (const entry of candidates) {
      const id = streamId(entry.key)
      const row = rows.row(entry.key)
      if (!storedGen.has(id)) storedGen.set(id, row.gen)
      // A round that read the stream before a reset was marked is stale: the next round pulls from null.
      if (entry.gen !== storedGen.get(id)) continue
      active.push(entry)
      if (!entry.response.reset) continue
      // `acked` stays, as in `resetRow`: what the server delivers from now on still holds those effects.
      row.gen += 1
      row.sweepPending = true
    }

    const upserted = new Map<string, Set<string>>()
    for (const { key, response } of active) {
      const row = rows.row(key)
      const seen = upserted.get(row.key) ?? new Set<string>()
      upserted.set(row.key, seen)
      const def = defs.find((d) => d.name === key.collection)
      const docs = new Map<string, Doc>()
      for (const change of response.changes) {
        if (!('doc' in change)) continue
        if (change.id !== change.doc._id) {
          console.warn(`@apartx/sync: skipping change with mismatched ids "${change.id}" and "${change.doc._id}" in "${key.collection}"`)
          continue
        }
        warnArrayIndexedFields(def, change.doc)
        const earlier = docs.get(change.doc._id)
        if (!earlier || !older(change.doc, earlier)) docs.set(change.doc._id, change.doc)
        seen.add(change.doc._id)
      }
      const stored = (await db.table(key.collection).bulkGet([...docs.keys()])) as (Doc | undefined)[]
      await db.table(key.collection).bulkPut([...docs.values()].filter((d, i) => !stored[i] || !older(d, stored[i]!)))
      // A fresh membership row, whether the row was replaced or not: an upsert by the stream lifts any doubt on it.
      // Its ack never goes down while both versions carry numbers: the held row is then the newer one (rule 7) and
      // still holds every effect the earlier ack proved, so a late page read before a mutation cannot lower it.
      const scope = memberScope(key)
      const ids = [...docs.keys()]
      const held = (await db.table('_members').bulkGet(ids.map((id) => [key.collection, scope, id]))) as (MemberRow | undefined)[]
      await db.table('_members').bulkPut(
        ids.map((id, i) => {
          const numbered = numberOf(stored[i]) !== undefined && numberOf(docs.get(id)) !== undefined
          const kept = numbered ? held[i]?.ack : undefined
          const ack = kept === undefined ? clock.ackedThrough : Math.max(kept, clock.ackedThrough ?? kept)
          return { collection: key.collection, scope, id, gen: row.gen, ...(ack === undefined ? {} : { ack }) }
        }),
      )
    }

    for (const { key, response } of active) {
      const seen = upserted.get(streamId(key))!
      for (const change of response.changes) {
        if ('doc' in change || seen.has(change.id)) continue
        await dropMember(db, rows, key, change.id, clock)
      }
    }

    for (const { key, response } of active) {
      const row = rows.row(key)
      row.checkpoint = response.checkpoint
      if (response.hasMore) continue
      // A pull completed from null holds exactly the server's set: it is a fresh digest baseline.
      if (row.lastPulledAt === null || row.sweepPending) {
        row.lastDigestAt = Date.now()
        clearSuspects(row)
      }
      row.lastPulledAt = Date.now()
      if (clock.ackedThrough !== undefined) row.acked = Math.min(clock.ackedThrough, response.ackCap ?? Infinity)
      if (!row.sweepPending) continue
      await sweep(db, rows, key, row.gen, clock)
      row.sweepPending = false
    }
    await rows.flush()
  }, truthOptions(db, clock))
}
