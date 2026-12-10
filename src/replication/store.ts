import Dexie from 'dexie'
import type { CollectionDef } from '../define'
import type { Doc, StreamKey, StreamResponse } from '../protocol'

export type StreamState = StreamKey & {
  checkpoint: unknown
  gen: number
  sweepPending: boolean
  lastPulledAt: number | null
  lastDigestAt: number | null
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
  return Promise.all(keys.map(async (key) => {
    const { key: _key, ...state } = await readRow(db, key)
    return state
  }))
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

/** Removes one membership and deletes the document when no stream holds it any more. */
async function dropMember(db: Dexie, key: StreamKey, id: string): Promise<void> {
  await db.table('_members').delete([key.collection, memberScope(key), id])
  const others = await db.table('_members').where('[collection+id]').equals([key.collection, id]).count()
  if (others === 0) await db.table(key.collection).delete(id)
}

export async function dropMembers(db: Dexie, key: StreamKey, ids: string[]): Promise<void> {
  await db.transaction('rw', [key.collection, '_members'], async () => {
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
  })
}

export function touchDigest(db: Dexie, key: StreamKey, at: number): Promise<void> {
  return updateRow(db, key, (row) => {
    row.lastDigestAt = at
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
  entries: { key: StreamKey; response: StreamResponse }[],
  defs: CollectionDef[],
): Promise<void> {
  const known = new Set(db.tables.map((t) => t.name))
  const active = entries.filter(({ key, response }) => {
    if (response.error) return false
    if (known.has(key.collection)) return true
    console.warn(`@apartx/sync: skipping response for unknown collection "${key.collection}"`)
    return false
  })
  if (active.length === 0) return
  const tables = [...new Set(active.map((e) => e.key.collection)), '_streams', '_members']

  await db.transaction('rw', tables, async () => {
    const rows = new Map<string, StreamRow>()
    for (const { key, response } of active) {
      const row = rows.get(streamId(key)) ?? (await readRow(db, key))
      if (response.reset) {
        row.gen += 1
        row.sweepPending = true
      }
      rows.set(row.key, row)
    }

    const upserted = new Map<string, Set<string>>()
    for (const { key, response } of active) {
      const row = rows.get(streamId(key))!
      const seen = upserted.get(row.key) ?? new Set<string>()
      upserted.set(row.key, seen)
      const def = defs.find((d) => d.name === key.collection)
      for (const change of response.changes) {
        if (!('doc' in change)) continue
        warnArrayIndexedFields(def, change.doc)
        await db.table(key.collection).put(change.doc)
        await db.table('_members').put({ collection: key.collection, scope: memberScope(key), id: change.doc._id, gen: row.gen })
        seen.add(change.doc._id)
      }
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
      row.lastPulledAt = Date.now()
      if (!row.sweepPending) continue
      await sweep(db, key, row.gen)
      row.sweepPending = false
    }
    for (const row of rows.values()) await db.table('_streams').put(row)
  })
}
