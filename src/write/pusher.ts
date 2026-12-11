import { withLock } from '../lock'
import { SyncError, SyncRejected, type PushResponse, type Reason, type Transport } from '../protocol'
import { timed } from '../replication/reconcile'
import { withTruth, type OutboxRow, type RejectedRow, type WriteDeps } from './overlay'

export type PushContext = {
  write: WriteDeps
  transport: Transport
  clientId: string
  /** A push request that takes longer than this (ms) counts as a network failure. */
  requestTimeout: number
  /** Server errors a row may get before it is rejected as `server_error`. */
  attempts: number
  isClosed(): boolean
  /** Receives the outcome of an online row that is not a cancel. */
  settled?(seq: number, outcome: RowOutcome): void
}

/**
 * How an online row ended: run by the server, rejected for good, or unknown (the push stopped at it,
 * so the row became a cancel).
 */
export type RowOutcome = { ok: true } | { rejected: SyncRejected } | { unknown: unknown }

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

/** Takes a row off the queue. Online and cancel rows have no local effect; any other is rebased away. */
async function drop(write: WriteDeps, row: OutboxRow): Promise<void> {
  const { db } = write
  if (row.online || row.cancel) return db.table('_outbox').delete(row.seq)
  await withTruth(db, write, ['_outbox'], async () => {}, { drop: [row.seq] })
}

/**
 * Sends the queue head by head, in `seq` order, under a lock shared by all tabs on the database, until it
 * is empty or a row cannot go now. The head is read again before every request: another tab may have
 * sent it. Rejected rows move to `_rejected` with their local effect removed; a row that gets `attempts`
 * server errors is rejected as `server_error`. Network failures and `unauthorized` leave the row as it is.
 *
 * Online rows never reach `_rejected`: a rejection deletes the row, and any stop at an online head marks
 * it `cancel` (its outcome is unknown); each end goes to `settled`. A cancel row goes with `cancel: true`
 * and is deleted on any answer: a cancellation, the earlier outcome or a rejection. A cancel row that
 * keeps failing on the server is deleted at the attempt limit.
 */
export async function pushQueue(ctx: PushContext): Promise<PushResult> {
  const { write, transport } = ctx
  const { db } = write
  if (!transport.push) throw new SyncError('bad_request', 'the transport cannot push')
  const push = transport.push.bind(transport)
  return withLock(`apartx-sync:${db.name}:push`, async () => {
    let sent = 0
    for (;;) {
      if (ctx.isClosed()) return { sent }
      const row: OutboxRow | undefined = await db.table('_outbox').filter((r: OutboxRow) => !r.sent).first()
      if (!row) return { sent }
      if (ctx.isClosed()) return { sent }
      let answer: PushResponse
      try {
        answer = await timed(
          push({ clientId: ctx.clientId, seq: row.seq, name: row.name, args: row.args, ...(row.cancel ? { cancel: true as const } : {}) }),
          ctx.requestTimeout,
        )
      } catch (error) {
        if (ctx.isClosed()) return { sent }
        const waiting = row.online === true && !row.cancel
        if (error instanceof SyncRejected) {
          if (row.online || row.cancel) await drop(write, row)
          else await reject(write, row.seq, error.reason)
          if (waiting) ctx.settled?.(row.seq, { rejected: error })
          continue
        }
        const network = isNetwork(error)
        const unauthorized = !network && (error as SyncError).code === 'unauthorized'
        const attempts = network || unauthorized ? row.attempts : (row.attempts ?? 0) + 1
        if (waiting) {
          await db.table('_outbox').update(row.seq, attempts === undefined ? { cancel: true } : { cancel: true, attempts })
          ctx.settled?.(row.seq, { unknown: error })
        }
        if (network) return { sent, blocked: 'network', error }
        if (unauthorized) return { sent, blocked: 'unauthorized', error }
        if (!waiting && attempts! >= ctx.attempts) {
          if (row.cancel) await drop(write, row)
          else await reject(write, row.seq, { code: 'server_error', message: (error as SyncError).message })
          continue
        }
        if (!waiting) await db.table('_outbox').update(row.seq, { attempts })
        return { sent, blocked: 'retry', error }
      }
      if (ctx.isClosed()) return { sent }
      if (row.cancel || 'cancelled' in answer) {
        await drop(write, row)
        continue
      }
      await db.table('_outbox').update(row.seq, { sent: true })
      sent++
      if (row.online) ctx.settled?.(row.seq, { ok: true })
    }
  })
}
