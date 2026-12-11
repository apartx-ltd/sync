import type Dexie from 'dexie'
import type { CollectionDef, MutationDef } from '../define'
import { SyncError, type Reason } from '../protocol'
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
