import type Dexie from 'dexie'
import type { CollectionDef, MutationDef } from '../define'
import { SyncError, type Doc, type Reason } from '../protocol'
import type { QueryEngine } from '../query/engine'
import { createTx } from './tx'

export type OutboxRow = {
  seq: number
  name: string
  args: unknown
  at: number
  sent?: true
  online?: true
  cancel?: true
  attempts?: number
}
export type RejectedRow = OutboxRow & { reason: Reason; rejectedAt: number }

export type WriteDeps = {
  db: Dexie
  defs: CollectionDef[]
  engine: QueryEngine
  mutations: Record<string, MutationDef<any>>
  now(): number
}

/**
 * Queues a mutation and returns its `seq`. Unless the mutation is online-only, its `apply` runs at once
 * against the local tables, saving the server version of every doc it touches in `_base`. One `rw`
 * transaction: if `apply` throws, nothing is written.
 */
export async function enqueue(
  deps: WriteDeps,
  name: string,
  args: unknown,
  flags: { online?: true } = {},
): Promise<number> {
  const def = Object.hasOwn(deps.mutations, name) ? deps.mutations[name] : undefined
  if (!def) throw new SyncError('bad_request', `Unknown mutation "${name}"`)
  let stored: unknown
  try {
    stored = structuredClone(args)
  } catch (error) {
    throw new SyncError('bad_request', `Arguments of "${name}" cannot be stored: ${(error as Error).message}`)
  }
  const online = flags.online === true || def.online === true
  const { db } = deps

  return db.transaction('rw', db.tables, async () => {
    const last: OutboxRow | undefined = await db.table('_outbox').toCollection().last()
    const meta = await db.table('_meta').get('lastSeq')
    const seq = Math.max(last?.seq ?? 0, (meta?.value as number | undefined) ?? 0) + 1
    await db.table('_meta').put({ key: 'lastSeq', value: seq })

    if (def.apply && !online) {
      const { tx, flush } = createTx(db, deps.defs, deps.engine)
      await def.apply(tx, structuredClone(stored))
      await flush()
    }

    const row: OutboxRow = { seq, name, args: stored, at: deps.now() }
    if (online) row.online = true
    await db.table('_outbox').add(row)
    return seq
  })
}

/** Whether the write path is in use: any mutation, or any collection with CRUD writes. */
export function hasWrites(deps: Pick<WriteDeps, 'defs' | 'mutations'>): boolean {
  return Object.keys(deps.mutations).length > 0 || deps.defs.some((def) => def.writes === 'crud')
}

export type RebaseOptions = {
  /**
   * Sent mutations up to this `seq` are executed by the server: their rows leave the queue. A function
   * is called inside the rebase transaction, so what it reads is consistent with the drop.
   */
  ackedThrough?: number | (() => Promise<number>)
  /** Further `seq`s to take off the queue. */
  drop?: number[]
}

/** Seqs whose failed replay was already reported, per write instance. */
const warnedReplays = new WeakMap<WriteDeps, Set<number>>()

/**
 * Runs a write of server data so the tables stay "server truth with every queued mutation replayed":
 * in one `rw` transaction over all tables it restores the server versions saved in `_base`, runs `fn`,
 * takes acknowledged rows off the queue and replays the remaining ones in `seq` order. Without write
 * deps (or with no writes defined) it is a plain `rw` transaction on `tables`.
 */
export async function withTruth<T>(
  db: Dexie,
  deps: WriteDeps | undefined,
  tables: string[],
  fn: () => Promise<T>,
  o: RebaseOptions = {},
): Promise<T> {
  if (!deps || !hasWrites(deps)) return db.transaction('rw', tables, fn)
  return db.transaction('rw', db.tables, async () => {
    await restoreTruth(db)
    const result = await fn()
    await replay(deps, o)
    return result
  })
}

/** Restores the server version of every doc a queued mutation touched and forgets the saved versions. */
async function restoreTruth(db: Dexie): Promise<void> {
  const base = db.table('_base')
  const known = new Set(db.tables.map((t) => t.name))
  const rows = (await base.toArray()) as { collection: string; id: string; doc: Doc | null }[]
  for (const { collection, id, doc } of rows) {
    if (!known.has(collection)) continue
    if (doc) await db.table(collection).put(doc)
    else await db.table(collection).delete(id)
  }
  await base.clear()
}

/** Drops acknowledged rows, then applies the rest of the queue in `seq` order over the current tables. */
async function replay(deps: WriteDeps, o: RebaseOptions): Promise<void> {
  const outbox = deps.db.table('_outbox')
  const drop = new Set(o.drop ?? [])
  const acked = typeof o.ackedThrough === 'function' ? await o.ackedThrough() : (o.ackedThrough ?? 0)
  const rows = (await outbox.toArray()) as OutboxRow[]
  const gone = new Set(rows.filter((row) => drop.has(row.seq) || (row.sent === true && row.seq <= acked)).map((row) => row.seq))
  if (gone.size > 0) await outbox.bulkDelete([...gone])

  // `_outbox` is keyed by seq, so `toArray` is already in seq order.
  for (const row of rows) {
    if (gone.has(row.seq) || row.online || row.cancel) continue
    const def = Object.hasOwn(deps.mutations, row.name) ? deps.mutations[row.name] : undefined
    if (!def?.apply) continue
    const { tx, flush } = createTx(deps.db, deps.defs, deps.engine)
    try {
      await def.apply(tx, structuredClone(row.args))
    } catch (error) {
      warnReplay(deps, row, error)
      continue
    }
    await flush()
  }
}

function warnReplay(deps: WriteDeps, row: OutboxRow, error: unknown): void {
  let warned = warnedReplays.get(deps)
  if (!warned) warnedReplays.set(deps, (warned = new Set()))
  if (warned.has(row.seq)) return
  warned.add(row.seq)
  const message = error instanceof Error ? error.message : String(error)
  console.warn(`@apartx/sync: mutation ${row.name} #${row.seq} could not be applied locally: ${message}`)
}

/** Rebuilds the tables from server truth and the queue, dropping acknowledged rows. */
export async function rebase(deps: WriteDeps, o: RebaseOptions = {}): Promise<void> {
  if (!hasWrites(deps)) return
  await withTruth(deps.db, deps, [], async () => {}, o)
}
