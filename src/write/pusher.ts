import { withLock } from '../lock'
import { SyncError, SyncRejected, type Reason, type Transport } from '../protocol'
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

/**
 * Sends the queue head by head, in `seq` order, under a lock shared by all tabs on the database, until it
 * is empty or a row cannot go now. The head is read again before every request: another tab may have
 * sent it. Rejected rows move to `_rejected` with their local effect removed; a row that gets `attempts`
 * server errors is rejected as `server_error`. Network failures and `unauthorized` leave the row as it is.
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
      try {
        await timed(
          push({ clientId: ctx.clientId, seq: row.seq, name: row.name, args: row.args, ...(row.cancel ? { cancel: true as const } : {}) }),
          ctx.requestTimeout,
        )
      } catch (error) {
        if (ctx.isClosed()) return { sent }
        if (error instanceof SyncRejected) {
          await reject(write, row.seq, error.reason)
          continue
        }
        if (isNetwork(error)) return { sent, blocked: 'network', error }
        const { code, message } = error as SyncError
        if (code === 'unauthorized') return { sent, blocked: 'unauthorized', error }
        const attempts = (row.attempts ?? 0) + 1
        if (attempts >= ctx.attempts) {
          await reject(write, row.seq, { code: 'server_error', message })
          continue
        }
        await db.table('_outbox').update(row.seq, { attempts })
        return { sent, blocked: 'retry', error }
      }
      if (ctx.isClosed()) return { sent }
      await db.table('_outbox').update(row.seq, { sent: true })
      sent++
    }
  })
}
