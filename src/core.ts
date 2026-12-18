import { liveQuery } from 'dexie'
import type Dexie from 'dexie'
import { clientId as readClientId, openDatabase, randomId } from './db'
import type { CollectionDef } from './define'
import { PROTOCOL, SyncError, type ClientTransport, type StreamKey, type Transport } from './protocol'
import { reconcileQuietly } from './replication/reconcile'
import { runRound } from './replication/round'
import { createScheduler } from './replication/scheduler'
import { readStreams, releaseLeases } from './replication/store'
import { holdLock, withLock } from './lock'
import type { StatusValue } from './status'
import type { Applier } from './write/applier'
import { enqueue, rebase, type OnlineOutcome, type OutboxRow, type RejectedRow, type WriteDeps } from './write/overlay'
import { claimOrphans, isUnsent, pushQueue, tabLock, type PushResult } from './write/pusher'

/** The copyable part of the options. */
export type CoreConfig = {
  name: string
  /** name, indexes, scope marker, writes, version: data only. */
  defs: CollectionDef[]
  writes: boolean
  pollInterval: number
  pullLimit: number
  maxStreamsPerRequest: number
  reconcileAfter: number
  requestTimeout: number
  scopeLease: number
  pushAttempts: number
  autoStart: boolean
  /** The app's own version string, sent with every request (`SyncOptions.app`). */
  app?: string
}

export type CoreDeps = { transport: Transport; applier: Applier; now(): number }

export type CoreEvents = {
  status(patch: Partial<StatusValue>): void
  /** The schema changed in another tab: the core closed itself. */
  stale(): void
}

/** Everything that writes to the database or talks to the network. Every argument and answer is copyable. */
export interface Core {
  ready(): Promise<void>
  /** Queues a mutation and kicks the scheduler. `applied` is what `apply` resolved with. */
  mutate(name: string, args: unknown): Promise<{ seq: number; applied?: unknown }>
  /** Queues an online mutation, sends the queue, resolves with how it ended. */
  mutateOnline(name: string, args: unknown): Promise<{ seq: number; outcome: OnlineOutcome }>
  push(): Promise<void>
  pull(): Promise<void>
  resync(collection: string): Promise<void>
  setScopes(collection: string, scopes: string[]): Promise<void>
  discardRejected(seq: number): Promise<void>
  retryRejected(seq: number): Promise<number>
  /**
   * A transport signal: one round soon (signals in a row become one). `now`: the tab came back to the
   * screen: one round at once, as the scheduler does for visibility in one thread.
   */
  kick(now?: boolean): void
  start(): void
  stop(): void
  close(): Promise<void>
}

export const STALE_MESSAGE = 'database schema changed in another tab; reload'

/** The data part of collection defs: what the database, the replication and the write path read. */
export function defsData(defs: CollectionDef[]): CollectionDef[] {
  return defs.map((def) => {
    const data: CollectionDef = { name: def.name }
    if (def.indexes) data.indexes = def.indexes.map((spec) => ({ ...spec }))
    if (def.scope) data.scope = true
    if (def.writes !== undefined) data.writes = def.writes
    if (def.version !== undefined) data.version = def.version
    return data
  })
}

/** `navigator.onLine` where the platform has it; otherwise assume online. */
export function initiallyOnline(): boolean {
  const online = (globalThis as { navigator?: { onLine?: unknown } }).navigator?.onLine
  return typeof online === 'boolean' ? online : true
}

export function errorValue(error: unknown): { code: string; message: string } {
  if (error instanceof SyncError) return { code: error.code, message: error.message }
  if (error instanceof Error) return { code: 'internal', message: error.message }
  return { code: 'internal', message: String(error) }
}

/** Live queries over one database, stopped together. */
export function liveQueries(database: Promise<Dexie>, isClosed: () => boolean) {
  // A database that failed to open is reported by `ready`; here it only means no live query ever starts.
  database.catch(() => {})
  const subscriptions = new Set<{ unsubscribe(): void }>()
  return {
    /** Runs `run` with the result of `query` now and after every change of the tables it reads. */
    live<T>(query: (db: Dexie) => Promise<T>, run: (value: T) => void): () => void {
      let subscription: { unsubscribe(): void } | undefined
      let stopped = false
      database.then(
        (db) => {
          if (stopped || isClosed()) return
          subscription = liveQuery(() => query(db)).subscribe({
            next: run,
            error(error: unknown) {
              if (isClosed()) return
              const message = error instanceof Error ? error.message : String(error)
              console.warn(`@apartx/sync: a live query of the queue failed: ${message}`)
            },
          })
          subscriptions.add(subscription)
        },
        () => {},
      )
      return () => {
        stopped = true
        if (!subscription) return
        subscription.unsubscribe()
        subscriptions.delete(subscription)
      }
    },
    unsubscribeAll(): void {
      for (const subscription of subscriptions) subscription.unsubscribe()
      subscriptions.clear()
    },
  }
}

/** What an online mutation's caller in the core gets. */
type Waiter = { resolve(value: { seq: number; outcome: OnlineOutcome }): void; reject(error: unknown): void }

const databases = new WeakMap<Core, Promise<Dexie>>()

/** The database handle of an in-thread core, shared with the facade. */
export function coreDatabase(core: Core): Promise<Dexie> | undefined {
  return databases.get(core)
}

/** Opens the database and runs replication and the write path. Returns synchronously. */
export function createCore(config: CoreConfig, deps: CoreDeps, events: CoreEvents): Core {
  const { defs, writes, pollInterval, pullLimit, maxStreamsPerRequest, requestTimeout, scopeLease, pushAttempts } = config
  const { now } = deps
  const tabId = randomId()
  // Held for this instance's lifetime: while it is held, the outcomes of its online rows are kept for it.
  const releaseTab = writes ? holdLock(tabLock(config.name, tabId)) : () => {}
  let online = initiallyOnline()
  const activeScopes = new Map<string, string[]>()
  let closed = false
  let closedError = new SyncError('closed', 'sync is closed')
  /** The server answered `upgrade_required`: nothing syncs until the page reloads (a new instance). */
  let upgradeError: SyncError | undefined
  /** Whether the instance may not talk to the server: closed, or told to upgrade. */
  const halted = () => closed || upgradeError !== undefined
  /**
   * Every request carries the handshake (protocol version and app version) from here and from nowhere else.
   * `upgrade_required` stops the instance's rounds and pushes for good; the queue, the local data and the
   * local queries stay as they are.
   */
  const transport: ClientTransport = {
    pull: (req) => deps.transport.pull(hello(req)).catch(upgrading),
  }
  if (deps.transport.push) transport.push = (req) => deps.transport.push!(hello(req)).catch(upgrading)
  if (deps.transport.digest) transport.digest = (req) => deps.transport.digest!(hello(req)).catch(upgrading)
  function hello<R extends object>(req: R): R & { v: number; app?: string } {
    return config.app === undefined ? { ...req, v: PROTOCOL } : { ...req, v: PROTOCOL, app: config.app }
  }
  function upgrading(error: unknown): never {
    if (error instanceof SyncError && error.code === 'upgrade_required' && !upgradeError) {
      upgradeError = error
      stop()
      for (const waiter of waiters.values()) waiter.reject(error)
      waiters.clear()
      events.status({ syncing: false, upgrade: true, error: errorValue(error) })
    }
    throw error
  }
  /** Callers of online mutations waiting for their outcome, by `seq`. */
  const waiters = new Map<number, Waiter>()

  /**
   * Rejects every waiting online mutation and gives up the tab lock: the rows stay, and the next push
   * or open (in any tab) cancels or deletes them.
   */
  function abandonWaiters(): void {
    for (const waiter of waiters.values()) waiter.reject(closedError)
    waiters.clear()
    releaseTab()
  }

  const database: Promise<Dexie> = openDatabase(config.name, defs, {
    onStale() {
      closed = true
      closedError = new SyncError('closed', STALE_MESSAGE)
      abandonWaiters()
      stop()
      unsubscribeSignal?.()
      queries.unsubscribeAll()
      events.stale()
      events.status({ syncing: false, error: { code: 'closed', message: STALE_MESSAGE } })
    },
  })
  // One write instance for every caller: replay warnings are deduplicated per instance.
  const opened: Promise<WriteDeps> = database.then(async (db) => {
    const write: WriteDeps = { db, defs, applier: deps.applier, now }
    // Online mutations of a closed or reloaded instance have nobody waiting: cancel or delete them.
    if (writes) await claimOrphans(db)
    // A collection cleared by a version change lost the local effects of the queue: replay them.
    if (writes && (await db.table('_outbox').count()) > 0) await rebase(write)
    return write
  })
  const ready = opened.then(() => {})
  ready.catch((error) => events.status({ error: errorValue(error) }))
  const id = database.then(readClientId)
  id.catch(() => {})

  const queries = liveQueries(
    opened.then((write) => write.db),
    () => closed,
  )

  if (writes) {
    // Another tab may send this instance's online rows: their outcomes arrive through the table.
    queries.live(
      (db) => db.table('_outbox').filter((row: OutboxRow) => row.tab === tabId && row.outcome !== undefined && !row.settled).toArray(),
      (rows) => {
        if (closed || rows.length === 0) return
        opened.then((write) => settleRows(write.db, rows)).catch(() => {})
      },
    )
    queries.live(
      (db) => db.table('_outbox').filter(isUnsent).count(),
      (pending) => {
        if (!closed) events.status({ pending })
      },
    )
  }

  function activeKeys(): StreamKey[] {
    return defs.flatMap((def): StreamKey[] => {
      if (!def.scope) return [{ collection: def.name, scope: null }]
      return (activeScopes.get(def.name) ?? []).map((scope) => ({ collection: def.name, scope }))
    })
  }

  // Scopes dropped from the active list give up this tab's lease under the round lock, before the next round.
  let releasing: Promise<void> = Promise.resolve()

  function release(collection: string, scopes: string[]): void {
    const keys = scopes.map((scope) => ({ collection, scope }))
    releasing = releasing.then(async () => {
      try {
        const db = await database
        await withLock(`apartx-sync:${db.name}:round`, async () => {
          if (!closed) await releaseLeases(db, tabId, keys)
        })
      } catch (error) {
        if (closed) return
        const message = error instanceof Error ? error.message : String(error)
        console.warn(`@apartx/sync: could not release scopes of "${collection}": ${message}`)
      }
    })
  }

  async function round(): Promise<void> {
    if (halted()) return
    try {
      const write = await opened
      const { db } = write
      const clientId = await id
      await releasing
      if (closed) return
      events.status({ syncing: true })
      const { errors, reset, more } = await runRound(
        {
          db,
          write: writes ? write : undefined,
          defs,
          transport,
          clientId,
          tabId,
          scopeLease,
          now,
          limit: pullLimit,
          maxStreamsPerRequest,
          isClosed: halted,
          reconcileAfter: config.reconcileAfter,
          requestTimeout,
        },
        activeKeys(),
      )
      if (closed) return
      if (upgradeError) throw upgradeError
      // A stream reset by reconciliation is pulled again at once rather than at the next poll.
      // So is a backlog too big for one round: the next round continues it.
      if (reset || more) scheduler.kick()
      const first = errors[0]
      if (first) {
        events.status({ syncing: false, error: { code: first.code, message: first.message } })
        return
      }
      // Not synced yet while a backlog remains: `lastSyncedAt` waits for the round that drains it.
      events.status(more ? { syncing: false, error: null } : { syncing: false, lastSyncedAt: Date.now(), error: null })
    } catch (error) {
      // A round cut short by close() ends quietly; its writes were already stopped.
      if (closed) return
      // A mutation of this client runs on the server: the round ends early, without an error, and runs again
      // once this instance's push settles, or shortly when the push is another instance's.
      if (error instanceof SyncError && error.code === 'busy') {
        events.status({ syncing: false })
        afterBusy()
        return
      }
      events.status({ syncing: false, error: errorValue(error) })
      throw error
    }
  }

  let sending = 0
  let busyWaiting = false
  let busyTimer: ReturnType<typeof setTimeout> | undefined

  function afterBusy(): void {
    busyWaiting = true
    if (sending > 0 || busyTimer) return
    busyTimer = setTimeout(() => {
      busyTimer = undefined
      retryAfterBusy()
    }, 1000)
  }

  function retryAfterBusy(): void {
    if (!busyWaiting || closed) return
    busyWaiting = false
    clearTimeout(busyTimer)
    busyTimer = undefined
    scheduler.kick()
  }

  /** Sends the queue; a stop short of empty comes back as `blocked` with its error. */
  async function sendQueue(): Promise<PushResult> {
    if (!writes || halted()) return { sent: 0 }
    const write = await opened
    const clientId = await id
    if (halted()) return { sent: 0 }
    sending++
    try {
      return await pushQueue({
        write,
        transport,
        clientId,
        requestTimeout,
        attempts: pushAttempts,
        isClosed: halted,
      })
    } finally {
      // Whichever tab sent them, the outcomes of this instance's online rows are on the rows by now.
      await settleWaiting(write.db).catch(() => {})
      sending--
      if (sending === 0) retryAfterBusy()
    }
  }

  /**
   * Tells the callers of this instance's online rows that have an outcome, then lets the rows go: deleted,
   * or marked settled while a cancel is still to be sent (the pusher deletes them once it is answered).
   */
  async function settleRows(db: Dexie, rows: OutboxRow[]): Promise<void> {
    for (const row of rows) {
      if (row.tab !== tabId || row.outcome === undefined || row.settled) continue
      const waiter = waiters.get(row.seq)
      waiters.delete(row.seq)
      waiter?.resolve({ seq: row.seq, outcome: row.outcome })
      await db
        .table('_outbox')
        .where('seq')
        .equals(row.seq)
        .modify((r: OutboxRow, ref: { value?: OutboxRow }) => {
          if (r.cancel) r.settled = true
          else delete ref.value
        })
    }
  }

  /** Settles the waiting online mutations from their rows; a row that is gone has an unknown outcome. */
  async function settleWaiting(db: Dexie): Promise<void> {
    if (waiters.size === 0) return
    const seqs = [...waiters.keys()]
    const rows = (await db.table('_outbox').where('seq').anyOf(seqs).toArray()) as OutboxRow[]
    await settleRows(db, rows)
    const present = new Set(rows.map((row) => row.seq))
    for (const seq of seqs) {
      const waiter = waiters.get(seq)
      if (!waiter || present.has(seq)) continue
      waiters.delete(seq)
      waiter.resolve({ seq, outcome: { unknown: true } })
    }
  }

  /** The queue first, then the read round, which runs even when the queue is stuck. */
  async function cycle(): Promise<void> {
    let stuck: { error: unknown } | undefined
    try {
      const result = await sendQueue()
      if (result.blocked) stuck = { error: result.error }
    } catch (error) {
      stuck = { error }
    }
    if (closed) return
    if (upgradeError) throw upgradeError
    await round()
    if (closed || !stuck) return
    events.status({ error: errorValue(stuck.error) })
    throw stuck.error
  }

  let current: Promise<void> | null = null
  let queued: Promise<void> | null = null

  function startRound(): Promise<void> {
    const run = cycle().finally(() => {
      if (current === run) current = null
    })
    current = run
    return run
  }

  function pull(): Promise<void> {
    if (closed) return Promise.reject(closedError)
    if (upgradeError) return Promise.reject(upgradeError)
    if (queued) return queued
    if (!current) return startRound()
    // One more round after the running one, so key-set changes made meanwhile are not lost.
    const next = current.catch(() => {}).then(() => {
      queued = null
      return startRound()
    })
    queued = next
    return next
  }

  const scheduler = createScheduler({
    run: pull,
    pollInterval,
    onOnline(value) {
      online = value
      events.status({ online: value })
    },
  })

  // Server signals: several in a row become one round.
  let signalTimer: ReturnType<typeof setTimeout> | undefined
  function kick(): void {
    if (signalTimer) return
    signalTimer = setTimeout(() => {
      signalTimer = undefined
      scheduler.kick()
    }, 300)
  }
  const unsubscribeSignal = deps.transport.onSignal?.(kick)

  function stop(): void {
    scheduler.stop()
    clearTimeout(busyTimer)
    busyTimer = undefined
    clearTimeout(signalTimer)
    signalTimer = undefined
  }

  if (config.autoStart) {
    ready.then(
      () => {
        if (!halted()) scheduler.start()
      },
      () => {},
    )
  }

  /**
   * Reconciles every active, already pulled stream of `collection` under the round lock, resetting at
   * once a stream that misses server ids, then runs a round. A failed reconciliation only warns; a
   * failed round rejects.
   */
  async function resync(collection: string): Promise<void> {
    if (closed) throw closedError
    const write = await opened
    const { db } = write
    await withLock(`apartx-sync:${db.name}:round`, async () => {
      const keys = activeKeys().filter((k) => k.collection === collection)
      for (const state of await readStreams(db, keys)) {
        if (closed) return
        if (state.lastPulledAt === null) continue
        await reconcileQuietly(
          { db, transport, requestTimeout, now, scopeLease, tabId, write: writes ? write : undefined },
          { collection: state.collection, scope: state.scope },
          'immediate',
        )
      }
    })
    await pull()
  }

  /** The open write instance; rejects once closed. */
  async function writeDeps(): Promise<WriteDeps> {
    if (closed) throw closedError
    return opened
  }

  async function mutate(name: string, args: unknown): Promise<{ seq: number; applied?: unknown }> {
    let applied: unknown
    const seq = await enqueue(await writeDeps(), name, args, { applied: (value) => (applied = value) })
    scheduler.kick()
    return applied === undefined ? { seq } : { seq, applied }
  }

  /** Queues an online mutation and sends the queue at once; resolves with its outcome. */
  async function mutateOnline(name: string, args: unknown): Promise<{ seq: number; outcome: OnlineOutcome }> {
    if (closed) throw closedError
    if (upgradeError) throw upgradeError
    if (!online) throw new SyncError('offline', `"${name}" needs the network`)
    const write = await writeDeps()
    const seq = await enqueue(write, name, args, { online: true, tab: tabId })
    if (closed) throw closedError
    // Registered in the same microtask run as the commit: no push can have answered for the row yet.
    const outcome = new Promise<{ seq: number; outcome: OnlineOutcome }>((resolve, reject) => waiters.set(seq, { resolve, reject }))
    sendQueue().then(
      () => {
        if (!waiters.has(seq)) scheduler.kick()
      },
      async () => {
        // The push failed outside a request: the row becomes a cancel and its caller learns nothing more.
        if (!waiters.has(seq)) return
        await write.db
          .table('_outbox')
          .where('seq')
          .equals(seq)
          .modify((row: OutboxRow) => {
            if (row.sent || row.outcome !== undefined) return
            row.cancel = true
            row.outcome = { unknown: true }
          })
          .catch(() => {})
        await settleWaiting(write.db).catch(() => {})
      },
    )
    return outcome
  }

  async function push(): Promise<void> {
    if (closed) throw closedError
    if (upgradeError) throw upgradeError
    try {
      const result = await sendQueue()
      if (result.blocked && !closed) throw result.error
    } catch (error) {
      if (closed) return
      throw error
    }
  }

  const core: Core = {
    ready: () => ready,
    mutate,
    mutateOnline,
    push,
    pull,
    resync,
    async setScopes(collection, list) {
      const previous = activeScopes.get(collection) ?? []
      const next = [...new Set(list)]
      activeScopes.set(collection, next)
      const removed = previous.filter((s) => !next.includes(s))
      if (!closed && removed.length > 0) release(collection, removed)
      if (closed || next.every((s) => previous.includes(s))) return
      scheduler.kick()
    },
    async discardRejected(seq) {
      await (await writeDeps()).db.table('_rejected').delete(seq)
    },
    async retryRejected(seq) {
      const write = await writeDeps()
      const { db } = write
      // One transaction: the row leaves the rejected list only if it is queued again.
      const next = await db.transaction('rw', db.tables, async () => {
        const row: RejectedRow | undefined = await db.table('_rejected').get(seq)
        if (!row) throw new SyncError('bad_request', `No rejected mutation #${seq}`)
        await db.table('_rejected').delete(seq)
        return enqueue(write, row.name, row.args, row.online ? { online: true } : {})
      })
      scheduler.kick()
      return next
    },
    kick(now) {
      if (closed) return
      if (now) scheduler.kick()
      else kick()
    },
    start() {
      if (!halted()) scheduler.start()
    },
    stop,
    async close() {
      stop()
      unsubscribeSignal?.()
      queries.unsubscribeAll()
      closed = true
      abandonWaiters()
      events.status({ syncing: false })
      let db: Dexie
      try {
        db = await database
      } catch {
        return // The database never opened; nothing to close.
      }
      // Best effort: the scopes of this tab stop pinning docs at once rather than when the leases lapse.
      await releaseLeases(db, tabId).catch(() => {})
      db.close()
    },
  }
  databases.set(core, database)
  return core
}
