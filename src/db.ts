import Dexie, { type Transaction } from 'dexie'
import type { CollectionDef, IndexSpec } from './define'
import { withLock } from './lock'

const SERVICE_STORES: Record<string, string> = {
  _meta: 'key',
  _streams: 'key',
  _members: '[collection+scope+id], [collection+id]',
  _outbox: 'seq',
  _rejected: 'seq',
  _base: '[collection+id], collection',
}

export function dexieIndex(spec: IndexSpec): string {
  const fields = Object.keys(spec)
  if (fields.length === 1) return fields[0]
  return `[${fields.join('+')}]`
}

export function storesFor(defs: CollectionDef[]): Record<string, string> {
  const stores: Record<string, string> = { ...SERVICE_STORES }
  for (const def of defs) stores[def.name] = ['_id', ...(def.indexes ?? []).map(dexieIndex)].join(', ')
  return stores
}

/** Primary key first, then indexes sorted, so equal schemas compare equal regardless of order. */
function canonical(schema: string): string {
  const [primKey, ...indexes] = schema.split(',').map((s) => s.trim()).filter(Boolean)
  return [primKey, ...indexes.sort()].join(', ')
}

async function readCurrent(name: string): Promise<{ verno: number; stores: Record<string, string> }> {
  const db = new Dexie(name)
  await db.open()
  const stores: Record<string, string> = {}
  for (const table of db.tables) {
    stores[table.name] = [table.schema.primKey.src, ...table.schema.indexes.map((i) => i.src)].join(', ')
  }
  const verno = db.verno
  db.close()
  return { verno, stores }
}

/**
 * Drops a collection's docs, memberships and base versions. Its stream rows stay, reset with a new `gen`, so a round
 * another tab started before the clear is recognised as stale and skipped.
 */
async function clearCollection(tx: Transaction, collection: string, dropped = false): Promise<void> {
  await tx
    .table('_members')
    .where('[collection+id]')
    .between([collection, Dexie.minKey], [collection, Dexie.maxKey])
    .delete()
  await tx.table('_base').where('collection').equals(collection).delete()
  const streams = tx.table('_streams').where('key').startsWith(`${collection}|`)
  if (dropped) {
    await streams.delete()
    return
  }
  await tx.table(collection).clear()
  await streams.modify((row) => {
    row.checkpoint = null
    row.gen = (row.gen ?? 0) + 1
    row.sweepPending = false
    row.lastPulledAt = null
    row.lastDigestAt = null
    delete row.suspects
    delete row.suspectsAt
    delete row.leases
    delete row.dirty
    delete row.doubts
    delete row.acked
  })
}

export interface OpenOptions {
  /** Our upgrade waits for another connection (usually another tab) to close. */
  onBlocked?(): void
  /** Another connection upgraded the schema; this one is closed and will not reopen. */
  onStale?(): void
}

/** A connection to `name` that closes for good when another connection upgrades the schema. */
function connection(name: string, options: OpenOptions): Dexie {
  const db = new Dexie(name)
  db.on('versionchange', () => {
    db.close({ disableAutoOpen: true })
    options.onStale?.()
    return false
  })
  db.on('blocked', () => options.onBlocked?.())
  return db
}

/**
 * A reader's connection to a database whose schema and collection versions another connection (a worker)
 * already settled: opened as it is, at its current version, with no upgrade, no lock and no write.
 */
export async function openExisting(name: string, options: OpenOptions = {}): Promise<Dexie> {
  const db = connection(name, options)
  try {
    // Relies on the worker answering `ready` only after its open committed: Dexie's no-version open of a
    // database that does not exist yet deletes it again.
    await db.open()
    return db
  } catch (error) {
    db.close()
    throw error
  }
}

export async function openDatabase(name: string, defs: CollectionDef[], options: OpenOptions = {}): Promise<Dexie> {
  const db = connection(name, options)
  try {
    await openWithSchema(db, name, defs)
    // Under the round lock: a clear must not land in the middle of another tab's round.
    await withLock(`apartx-sync:${name}:round`, () => checkVersions(db, defs))
    return db
  } catch (error) {
    db.close()
    throw error
  }
}

async function openWithSchema(db: Dexie, name: string, defs: CollectionDef[]): Promise<void> {
  const desired = storesFor(defs)

  if (!(await Dexie.exists(name))) {
    db.version(1).stores(desired)
    await db.open()
    return
  }

  const current = await readCurrent(name)
  const changed = Object.keys(desired).filter(
    (t) => t in current.stores && canonical(current.stores[t]) !== canonical(desired[t]),
  )
  const added = Object.keys(desired).filter((t) => !(t in current.stores))
  const dropped = Object.keys(current.stores).filter((t) => !(t in desired))

  if (changed.length === 0 && added.length === 0 && dropped.length === 0) {
    db.version(current.verno).stores(desired)
    await db.open()
    return
  }

  const next: Record<string, string | null> = { ...desired }
  for (const t of dropped) next[t] = null
  db.version(current.verno).stores(current.stores)
  db.version(current.verno + 1)
    .stores(next)
    .upgrade(async (tx) => {
      for (const t of changed) await clearCollection(tx, t)
      for (const t of dropped) await clearCollection(tx, t, true)
    })
  await db.open()
}

/** Clears every collection whose `version` differs from the one stored in `_meta`. */
async function checkVersions(db: Dexie, defs: CollectionDef[]): Promise<void> {
  await db.transaction('rw', db.tables, async (tx) => {
    for (const def of defs) {
      const key = `v:${def.name}`
      const version = def.version ?? 1
      const stored = await tx.table('_meta').get(key)
      if (stored?.value === version) continue
      await clearCollection(tx, def.name)
      await tx.table('_meta').put({ key, value: version })
    }
  })
}

/** A v4 UUID; `crypto.randomUUID` exists only in secure contexts, so it falls back to `getRandomValues`. */
export function randomId(): string {
  if (typeof crypto.randomUUID === 'function') return crypto.randomUUID()
  const b = crypto.getRandomValues(new Uint8Array(16))
  b[6] = (b[6] & 0x0f) | 0x40
  b[8] = (b[8] & 0x3f) | 0x80
  const hex = [...b].map((x) => x.toString(16).padStart(2, '0')).join('')
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

/** A random id stable for the lifetime of the database. */
export async function clientId(db: Dexie): Promise<string> {
  return db.transaction('rw', '_meta', async (tx) => {
    const stored = await tx.table('_meta').get('clientId')
    if (stored) return stored.value as string
    const id = randomId()
    await tx.table('_meta').put({ key: 'clientId', value: id })
    return id
  })
}
