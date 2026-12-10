import Dexie from 'dexie'
import type { CollectionDef } from '../define'
import type { Doc, StreamKey, StreamResponse } from '../protocol'

export type StreamState = StreamKey & {
  checkpoint: unknown
  gen: number
  sweepPending: boolean
  lastPulledAt: number | null
  lastDigestAt: number | null
  /** Server-only ids seen by the last reconciliation, awaiting confirmation; absent = none. */
  suspects?: string[]
  suspectsAt?: number
  /** No tab had the stream active when it was last dropped from a scope list; its memberships hold no doc. */
  dormant?: boolean
}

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

type MemberRow = { collection: string; scope: string; id: string; gen?: number }

/**
 * Removes one membership and deletes the document when no active stream holds it any more. Memberships of
 * dormant streams do not keep a document: nothing would ever deliver its deletion. They go with it.
 */
async function dropMember(db: Dexie, key: StreamKey, id: string): Promise<void> {
  await db.table('_members').delete([key.collection, memberScope(key), id])
  const others = (await db.table('_members').where('[collection+id]').equals([key.collection, id]).toArray()) as MemberRow[]
  if (others.length > 0) {
    const rows = (await db.table('_streams').bulkGet(others.map((m) => `${m.collection}|${m.scope}`))) as (StreamRow | undefined)[]
    if (rows.some((row) => !row?.dormant)) return
    await db.table('_members').bulkDelete(others.map((m) => [m.collection, m.scope, m.id]))
  }
  await db.table(key.collection).delete(id)
}

export async function dropMembers(db: Dexie, key: StreamKey, ids: string[]): Promise<void> {
  await db.transaction('rw', [key.collection, '_members', '_streams'], async () => {
    for (const id of ids) await dropMember(db, key, id)
  })
}

async function sweep(db: Dexie, key: StreamKey, gen: number): Promise<void> {
  const stale = await memberRange(db, key).filter((m) => (m.gen ?? 0) < gen).toArray()
  for (const member of stale) await dropMember(db, key, member.id)
}

async function updateRow(db: Dexie, key: StreamKey, patch: (row: StreamRow) => void): Promise<void> {
  await db.transaction('rw', '_streams', async () => {
    const row = await readRow(db, key)
    patch(row)
    await db.table('_streams').put(row)
  })
}

export function markReset(db: Dexie, key: StreamKey): Promise<void> {
  return updateRow(db, key, (row) => {
    row.checkpoint = null
    row.gen += 1
    row.sweepPending = true
    clearSuspects(row)
  })
}

/** Marks streams no longer active in this tab as dormant; a stream never pulled has no row and stays so. */
export async function markDormant(db: Dexie, keys: StreamKey[]): Promise<void> {
  await db.transaction('rw', '_streams', async () => {
    const rows = (await db.table('_streams').bulkGet(keys.map(streamId))) as (StreamRow | undefined)[]
    const found = rows.filter((row): row is StreamRow => !!row)
    for (const row of found) row.dormant = true
    await db.table('_streams').bulkPut(found)
  })
}

/**
 * Reactivates dormant streams among `keys`: each is reset (pulled again from null), since documents it held
 * may have been deleted while it was dormant.
 */
export async function wakeStreams(db: Dexie, keys: StreamKey[]): Promise<void> {
  await db.transaction('rw', '_streams', async () => {
    const rows = (await db.table('_streams').bulkGet(keys.map(streamId))) as (StreamRow | undefined)[]
    const dormant = rows.filter((row): row is StreamRow => !!row?.dormant)
    for (const row of dormant) {
      row.checkpoint = null
      row.gen += 1
      row.sweepPending = true
      clearSuspects(row)
      delete row.dormant
    }
    await db.table('_streams').bulkPut(dormant)
  })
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

export async function applyResponse(
  db: Dexie,
  entries: { key: StreamKey; response: StreamResponse; gen: number }[],
  defs: CollectionDef[],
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

  await db.transaction('rw', tables, async () => {
    const rows = new Map<string, StreamRow>()
    const storedGen = new Map<string, number>()
    const active: typeof candidates = []
    for (const entry of candidates) {
      const id = streamId(entry.key)
      const row = rows.get(id) ?? (await readRow(db, entry.key))
      if (!rows.has(id)) storedGen.set(id, row.gen)
      rows.set(id, row)
      // A round that read the stream before a reset was marked is stale: the next round pulls from null.
      if (entry.gen !== storedGen.get(id)) continue
      active.push(entry)
      // A stream pulled here is active in some tab: its memberships count again.
      if (row.dormant) {
        delete row.dormant
        await db.table('_streams').put(row)
      }
      if (!entry.response.reset) continue
      row.gen += 1
      row.sweepPending = true
    }

    const upserted = new Map<string, Set<string>>()
    for (const { key, response } of active) {
      const row = rows.get(streamId(key))!
      const seen = upserted.get(row.key) ?? new Set<string>()
      upserted.set(row.key, seen)
      const def = defs.find((d) => d.name === key.collection)
      const docs: Doc[] = []
      for (const change of response.changes) {
        if (!('doc' in change)) continue
        if (change.id !== change.doc._id) {
          console.warn(`@apartx/sync: skipping change with mismatched ids "${change.id}" and "${change.doc._id}" in "${key.collection}"`)
          continue
        }
        warnArrayIndexedFields(def, change.doc)
        docs.push(change.doc)
        seen.add(change.doc._id)
      }
      await db.table(key.collection).bulkPut(docs)
      await db.table('_members').bulkPut(
        docs.map((d) => ({ collection: key.collection, scope: memberScope(key), id: d._id, gen: row.gen })),
      )
    }

    for (const { key, response } of active) {
      const seen = upserted.get(streamId(key))!
      for (const change of response.changes) {
        if ('doc' in change || seen.has(change.id)) continue
        await dropMember(db, key, change.id)
      }
    }

    for (const { key, response } of active) {
      const row = rows.get(streamId(key))!
      row.checkpoint = response.checkpoint
      if (response.hasMore) continue
      // A pull completed from null holds exactly the server's set: it is a fresh digest baseline.
      if (row.lastPulledAt === null || row.sweepPending) {
        row.lastDigestAt = Date.now()
        clearSuspects(row)
      }
      row.lastPulledAt = Date.now()
      if (!row.sweepPending) continue
      await sweep(db, key, row.gen)
      row.sweepPending = false
    }
    for (const row of rows.values()) await db.table('_streams').put(row)
  })
}
