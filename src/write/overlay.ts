import type Dexie from 'dexie'
import type { CollectionDef } from '../define'
import { SyncError, type Doc, type Reason } from '../protocol'
import { ApplierGone, type Applier } from './applier'
import { createTxBuffer } from './tx'

export type OutboxRow = {
  seq: number
  name: string
  args: unknown
  at: number
  sent?: true
  online?: true
  cancel?: true
  attempts?: number
  /** Online rows: the instance (tab) that queued the row and waits for its outcome. */
  tab?: string
  /** Online rows: how the row ended, kept until its owner has told the caller. */
  outcome?: OnlineOutcome
  /** Online rows: the owner has told the caller; the row goes once its cancel is answered. */
  settled?: true
}

/**
 * How an online row ended: run (with the server's `result` when it sent one, or `tooLarge` when the
 * result was not stored), rejected for good, unknown (the push stopped at it; a cancel follows), or not
 * sent because the network went away before its turn.
 */
export type OnlineOutcome = { ok: true; result?: unknown; tooLarge?: true } | { rejected: Reason } | { unknown: true } | { offline: true }
export type RejectedRow = OutboxRow & { reason: Reason; rejectedAt: number }

export type WriteDeps = { db: Dexie; defs: CollectionDef[]; applier: Applier; now(): number }

/**
 * Queues a mutation and returns its `seq`. Unless the mutation is online-only, its `apply` runs at once
 * against the local tables, saving the server version of every doc it touches in `_base`. One `rw`
 * transaction: if `apply` throws, nothing is written. `flags.applied` receives what `apply` resolved with,
 * after the transaction committed.
 */
export async function enqueue(
  deps: WriteDeps,
  name: string,
  args: unknown,
  flags: { online?: true; tab?: string; applied?(value: unknown): void } = {},
): Promise<number> {
  const def = deps.applier.describe(name)
  if (!def) throw new SyncError('bad_request', `Unknown mutation "${name}"`)
  let stored: unknown
  try {
    stored = structuredClone(args)
  } catch (error) {
    throw new SyncError('bad_request', `Arguments of "${name}" cannot be stored: ${(error as Error).message}`)
  }
  const online = flags.online === true || def.online
  const { db } = deps
  let applied: unknown

  const seq = await db.transaction('rw', db.tables, async () => {
    const last: OutboxRow | undefined = await db.table('_outbox').toCollection().last()
    const meta = await db.table('_meta').get('lastSeq')
    const seq = Math.max(last?.seq ?? 0, (meta?.value as number | undefined) ?? 0) + 1
    await db.table('_meta').put({ key: 'lastSeq', value: seq })

    if (def.apply && !online) {
      const { ops, flush } = createTxBuffer(db, deps.defs)
      // The value `apply` resolves with (CRUD mutations return one), handed out only once the row is queued.
      const value = await deps.applier.run(name, structuredClone(stored), ops)
      await flush()
      applied = value
    }

    const row: OutboxRow = { seq, name, args: stored, at: deps.now() }
    if (online) row.online = true
    if (online && flags.tab !== undefined) row.tab = flags.tab
    await db.table('_outbox').add(row)
    return seq
  })
  flags.applied?.(applied)
  return seq
}

/**
 * Whether the write path is in use: any mutation (`mutations` keyed by name), or any collection with
 * CRUD writes. An instance without writes passes no `WriteDeps` to the write path.
 */
export function hasWrites(o: { defs: CollectionDef[]; mutations: Record<string, unknown> }): boolean {
  return Object.keys(o.mutations).length > 0 || o.defs.some((def) => def.writes === 'crud')
}

export type RebaseOptions = {
  /**
   * Sent mutations up to this `seq` are executed by the server: their rows leave the queue. A function
   * is called inside the rebase transaction, so what it reads is consistent with the drop.
   */
  ackedThrough?: number | (() => Promise<number>)
  /** Further `seq`s to take off the queue. */
  drop?: number[]
  /**
   * The `seq` up to which a doc no stream holds counts as caught up with a sent mutation: the lowest
   * `acked` of the live streams (see `liveAcked` in the store). Called inside the transaction, only when
   * needed. Without it, the `_meta` value `acked` (the limit the last round dropped with) is used.
   */
  limit?: () => Promise<number>
}

/** Seqs whose failed replay was already reported, per write instance. */
const warnedReplays = new WeakMap<WriteDeps, Set<number>>()

/**
 * Runs a write of server data so the tables stay "server truth with every queued mutation replayed":
 * in one `rw` transaction over all tables it restores the server versions saved in `_base`, runs `fn`,
 * takes acknowledged rows off the queue and replays the remaining ones in `seq` order. Without write
 * deps (an instance with no writes defined passes none) it is a plain `rw` transaction on `tables`.
 */
export async function withTruth<T>(
  db: Dexie,
  deps: WriteDeps | undefined,
  tables: string[],
  fn: () => Promise<T>,
  o: RebaseOptions = {},
): Promise<T> {
  if (!deps) return db.transaction('rw', tables, fn)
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

  const caughtUp = caughtUpCheck(deps.db, o)
  // `_outbox` is keyed by seq, so `toArray` is already in seq order.
  for (const row of rows) {
    if (gone.has(row.seq) || row.online || row.cancel) continue
    if (!deps.applier.describe(row.name)?.apply) continue
    const { ops, flush } = createTxBuffer(deps.db, deps.defs)
    try {
      await deps.applier.run(row.name, structuredClone(row.args), ops)
    } catch (error) {
      // No answer from the thread running `apply`: server data must not be committed without this replay.
      if (error instanceof ApplierGone) throw error
      // A sent mutation may fail over server truth that already holds its effect (a delivered insert): expected.
      if (!row.sent) warnReplay(deps, row, error)
      continue
    }
    // A sent mutation still queued is not replayed onto docs whose server version already holds its effect.
    await flush(row.sent ? async (collection, id) => !(await caughtUp(row.seq, collection, id)) : undefined)
  }
}

/**
 * Whether the server version of a doc already contains the effect of the sent mutation `seq`: some
 * membership of the doc was delivered on a page whose ack covers it (`ack`), or some stream holding the
 * doc drained since the server acknowledged it (a later delivery by any stream is newer still). A doc
 * no stream holds is caught up once every live stream has drained since then (`o.limit`): had the
 * mutation left it on the server, a stream would have delivered it.
 * Dexie reads only, results cached for one replay.
 */
function caughtUpCheck(db: Dexie, o: RebaseOptions): (seq: number, collection: string, id: string) => Promise<boolean> {
  const acked = new Map<string, number | undefined>()
  let limit: number | undefined
  return async (seq, collection, id) => {
    const members = (await db.table('_members').where('[collection+id]').equals([collection, id]).toArray()) as {
      scope: string
      ack?: number
    }[]
    if (members.length > 0) {
      if (members.some((m) => (m.ack ?? 0) >= seq)) return true
      for (const { scope } of members) {
        // The stream row key, as `streamId` in the store builds it (membership rows store '' for no scope).
        const key = `${collection}|${scope}`
        if (!acked.has(key)) acked.set(key, (await db.table('_streams').get(key))?.acked)
        if ((acked.get(key) ?? 0) >= seq) return true
      }
      return false
    }
    limit ??= o.limit ? await o.limit() : (((await db.table('_meta').get('acked'))?.value as number | undefined) ?? 0)
    return seq <= limit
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
  await withTruth(deps.db, deps, [], async () => {}, o)
}
