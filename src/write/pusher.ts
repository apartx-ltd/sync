import type Dexie from 'dexie'
import { isHeld, withLock } from '../lock'
import { SyncError, SyncRejected, type PushResponse, type Reason, type Transport } from '../protocol'
import { timed } from '../replication/reconcile'
import { withTruth, type OnlineOutcome, type OutboxRow, type RejectedRow, type WriteDeps } from './overlay'

export type PushContext = {
  write: WriteDeps
  transport: Transport
  clientId: string
  /** A push request that takes longer than this (ms) counts as a network failure. */
  requestTimeout: number
  /** Server errors a row may get before it is rejected as `server_error`. */
  attempts: number
  isClosed(): boolean
}

export type PushResult = {
  sent: number
  /** Why sending stopped with rows left; unset when the queue was emptied. */
  blocked?: 'network' | 'unauthorized' | 'retry'
  /** The error that stopped it. */
  error?: unknown
}

/**
 * A failure of the request itself rather than an answer of the server. `busy` counts too: the server is
 * still running this very row (its earlier request timed out here), which says nothing against the row.
 */
function isNetwork(error: unknown): boolean {
  if (!(error instanceof SyncError)) return true
  if (error.code === 'offline' || error.code === 'busy') return true
  return error.code === 'internal' && error.message === 'request timed out'
}

/** Moves a row to `_rejected` and takes its local effect off the tables, in one transaction. */
async function reject(write: WriteDeps, seq: number, reason: Reason): Promise<void> {
  const { db } = write
  await withTruth(
    db,
    write,
    ['_outbox', '_rejected'],
    async () => {
      const row: OutboxRow | undefined = await db.table('_outbox').get(seq)
      if (!row) return
      const rejected: RejectedRow = { ...row, reason, rejectedAt: write.now() }
      delete rejected.sent
      await db.table('_rejected').put(rejected)
    },
    { drop: [seq] },
  )
}

/** The lock an instance holds for its lifetime; an online row's owner is alive while it is held. */
export function tabLock(dbName: string, tab: string): string {
  return `apartx-sync:${dbName}:tab:${tab}`
}

/** Whether a row still waits for the server: unsent and either without an outcome or with a cancel to send. */
export function isUnsent(row: OutboxRow): boolean {
  return !row.sent && (row.cancel === true || row.outcome === undefined)
}

/**
 * Online rows whose owner is gone (its tab lock is free) have nobody to tell: an unsent one without an
 * outcome is cancelled; one with an outcome is deleted, or, while its cancel is still to be sent, marked
 * settled so it goes once the cancel is answered. Settled rows without a cancel to send are deleted.
 */
export async function claimOrphans(db: Dexie): Promise<void> {
  const rows = (await db.table('_outbox').filter((r: OutboxRow) => r.online === true).toArray()) as OutboxRow[]
  const orphans = new Set<number>()
  for (const row of rows) {
    if (row.settled && !row.cancel) orphans.add(row.seq)
    else if (row.tab === undefined || !(await isHeld(tabLock(db.name, row.tab)))) orphans.add(row.seq)
  }
  if (orphans.size === 0) return
  await db
    .table('_outbox')
    .where('seq')
    .anyOf([...orphans])
    .modify((row: OutboxRow, ref: { value?: OutboxRow }) => {
      if (row.settled && !row.cancel) return void delete ref.value
      if (row.sent) return
      if (row.outcome === undefined) {
        row.cancel = true
        row.outcome = { unknown: true }
      }
      if (row.cancel) row.settled = true
      else delete ref.value
    })
}

/** Writes the outcome of an online row; a stop makes it a cancel. */
function record(write: WriteDeps, row: OutboxRow, outcome: OnlineOutcome, patch: Partial<OutboxRow> = {}): Promise<unknown> {
  return write.db.table('_outbox').update(row.seq, { ...patch, outcome })
}

/** A cancel was answered: the row goes if its owner already settled it; otherwise only the cancel goes. */
function cancelDone(write: WriteDeps, seq: number): Promise<unknown> {
  return write.db
    .table('_outbox')
    .where('seq')
    .equals(seq)
    .modify((row: OutboxRow, ref: { value?: OutboxRow }) => {
      if (row.settled) delete ref.value
      else delete row.cancel
    })
}

/**
 * Sends the queue head by head, in `seq` order, under a lock shared by all tabs on the database, until it
 * is empty or a row cannot go now. The head is read again before every request: another tab may have
 * sent it. Rejected rows move to `_rejected` with their local effect removed; a row that gets `attempts`
 * server errors is rejected as `server_error`. Network failures and `unauthorized` leave the row as it is.
 *
 * Online rows never reach `_rejected` and are never settled here: their end is written onto the row as
 * `outcome` for the owning instance to read, whichever tab sent them. An online row goes with
 * `online: true`; the `result` or `tooLarge` of its answer is kept in the outcome. A stop at an online head makes it a
 * cancel with an unknown outcome; a `network` or `unauthorized` stop marks the online rows behind it
 * `offline` (they were never sent). A cancel row goes with `cancel: true`, is retried without a limit and
 * loses its cancel on any answer. Orphaned online rows are claimed first (see `claimOrphans`).
 */
export async function pushQueue(ctx: PushContext): Promise<PushResult> {
  const { write, transport } = ctx
  const { db } = write
  if (!transport.push) throw new SyncError('bad_request', 'the transport cannot push')
  const push = transport.push.bind(transport)
  return withLock(`apartx-sync:${db.name}:push`, async () => {
    let sent = 0
    if (ctx.isClosed()) return { sent }
    await claimOrphans(db)
    for (;;) {
      if (ctx.isClosed()) return { sent }
      const row: OutboxRow | undefined = await db.table('_outbox').filter(isUnsent).first()
      if (!row) return { sent }
      if (ctx.isClosed()) return { sent }
      let answer: PushResponse
      try {
        answer = await timed(
          push({
            clientId: ctx.clientId,
            seq: row.seq,
            name: row.name,
            args: row.args,
            ...(row.cancel ? { cancel: true as const } : row.online ? { online: true as const } : {}),
          }),
          ctx.requestTimeout,
        )
      } catch (error) {
        if (ctx.isClosed()) return { sent }
        const waiting = row.online === true && !row.cancel
        if (error instanceof SyncRejected) {
          if (row.cancel) await cancelDone(write, row.seq)
          else if (waiting) await record(write, row, { rejected: error.reason })
          else await reject(write, row.seq, error.reason)
          continue
        }
        const network = isNetwork(error)
        const unauthorized = !network && (error as SyncError).code === 'unauthorized'
        const attempts = network || unauthorized ? row.attempts : (row.attempts ?? 0) + 1
        if (waiting) await record(write, row, { unknown: true }, attempts === undefined ? { cancel: true } : { cancel: true, attempts })
        if (network || unauthorized) {
          await markOffline(write, row.seq)
          return { sent, blocked: network ? 'network' : 'unauthorized', error }
        }
        if (!waiting && !row.cancel && attempts! >= ctx.attempts) {
          await reject(write, row.seq, { code: 'server_error', message: (error as SyncError).message })
          continue
        }
        if (!waiting) await db.table('_outbox').update(row.seq, { attempts })
        return { sent, blocked: 'retry', error }
      }
      if (ctx.isClosed()) return { sent }
      if (row.cancel) {
        await cancelDone(write, row.seq)
        continue
      }
      if ('cancelled' in answer) {
        const reason = { code: 'cancelled', message: 'cancelled by server' }
        if (row.online) await record(write, row, { rejected: reason })
        else await reject(write, row.seq, reason)
        continue
      }
      if (row.online) {
        await record(write, row, answer.tooLarge ? { ok: true, tooLarge: true } : 'result' in answer ? { ok: true, result: answer.result } : { ok: true })
        sent++
        continue
      }
      // Rebased in the same transaction: a doc a stream already delivered with this row's effect must not
      // keep the replay of it (the row may have run earlier, its answer lost).
      await withTruth(db, write, ['_outbox'], () => db.table('_outbox').update(row.seq, { sent: true }))
      sent++
    }
  })
}

/** Online rows behind a stopped head were never sent: they end as `offline`. */
async function markOffline(write: WriteDeps, head: number): Promise<void> {
  await write.db
    .table('_outbox')
    .where('seq')
    .above(head)
    .modify((row: OutboxRow) => {
      if (row.online && !row.sent && !row.cancel && row.outcome === undefined) row.outcome = { offline: true }
    })
}
