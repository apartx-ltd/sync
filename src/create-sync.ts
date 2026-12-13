import { liveQuery } from 'dexie'
import type Dexie from 'dexie'
import { clientId as readClientId, openDatabase, randomId } from './db'
import { crudMutations } from './crud'
import type { CollectionDef, MutationDef, ResultOf } from './define'
import { SyncError, SyncRejected, type Doc, type StreamKey, type Transport } from './protocol'
import { Collection, type ReactivityHooks } from './query/collection'
import type { QueryEngine } from './query/engine'
import { reconcileQuietly } from './replication/reconcile'
import { runRound } from './replication/round'
import { BACKOFF_CAP, createScheduler } from './replication/scheduler'
import { readStreams, releaseLeases } from './replication/store'
import { holdLock, withLock } from './lock'
import { createStatus, type Status } from './status'
import { localApplier } from './write/applier'
import { enqueue, hasWrites, rebase, type OnlineOutcome, type OutboxRow, type RejectedRow, type WriteDeps } from './write/overlay'
import { claimOrphans, isUnsent, pushQueue, tabLock, type PushResult } from './write/pusher'

type Mutations = Record<string, MutationDef<any, any>>

export interface SyncOptions<C extends Record<string, CollectionDef<any>>, M extends Mutations = {}> {
  name: string
  collections: C
  transport: Transport
  engine: QueryEngine
  reactivity?: ReactivityHooks
  /** Default 60_000. */
  pollInterval?: number
  /** Default 200. */
  pullLimit?: number
  /** Default 100. */
  maxStreamsPerRequest?: number
  /** Default 86_400_000. */
  reconcileAfter?: number
  /** Every pull and digest request fails with `internal` after this many ms. Default 60_000. */
  requestTimeout?: number
  /**
   * How long a scope stays live after a tab last synced it (ms): while live, its docs are kept even when
   * another scope reports them gone. Must exceed both `pollInterval` and the retry backoff cap (300_000).
   * Default 900_000 (15 minutes).
   */
  scopeLease?: number
  /** The clock for scope leases. Default `Date.now`. */
  now?(): number
  /** Default true. */
  autoStart?: boolean
  /** Mutations by the key `mutate` calls them with; they need a transport with `push`. */
  mutations?: M
  /** Server errors a queued mutation may get before it is rejected as `server_error`. Default 5. */
  pushAttempts?: number
}

type DocOf<D> = D extends CollectionDef<infer T extends Doc> ? T : never
/** The arguments of a mutation. */
export type ArgsOf<D> = D extends MutationDef<infer A, any> ? A : never

/** What an online mutation's caller gets. */
type Waiter = { resolve(value: { seq: number; result: unknown }): void; reject(error: unknown): void }

export interface Sync<C extends Record<string, CollectionDef<any>>, M extends Mutations = {}> {
  collections: { [K in keyof C]: Collection<DocOf<C[K]>> }
  scopes(collection: keyof C & string): { set(scopes: string[]): void; get(): string[] }
  /** A new random id (a v4 UUID) for `insertAsync`. */
  id(): string
  /**
   * Queues a mutation, applies its local effect at once and resolves with its `seq`. An online mutation
   * (`online: true`) has no local effect and is never queued offline: it is sent at once, after the
   * mutations queued before it, and resolves with `{ seq, result }` once the server ran it, `result`
   * being what the server handler resolved with (`undefined` when it sent none). It rejects with
   * `offline` when offline at call time, with the server's `SyncRejected`, with `outcome_unknown` when
   * the push stopped at it (it is then cancelled on the server, or answered with its earlier outcome),
   * with `result_too_large` when the server ran it but did not store the result (longer than
   * `limits.result` or not encodable), or with `closed`.
   */
  mutate: {
    [K in keyof M]: M[K] extends { online: true }
      ? (args: ArgsOf<M[K]>) => Promise<{ seq: number; result: ResultOf<M[K]> }>
      : M[K] extends { online?: undefined }
        ? (args: ArgsOf<M[K]>) => Promise<number>
        : // `online?: true`, as on a def typed `MutationDef`: either answer is possible.
          (args: ArgsOf<M[K]>) => Promise<number | { seq: number; result: unknown }>
  }
  /** Sends the queue until it is empty or a row cannot go now; rejects with the error that stopped it. */
  push(): Promise<void>
  outbox: { list(): Promise<OutboxRow[]>; subscribe(run: (rows: OutboxRow[]) => void): () => void }
  rejected: {
    list(): Promise<RejectedRow[]>
    subscribe(run: (rows: RejectedRow[]) => void): () => void
    /** Forgets a rejected mutation. */
    discard(seq: number): Promise<void>
    /** Queues a rejected mutation again under a new `seq`, which it resolves with. */
    retry(seq: number): Promise<number>
  }
  /** Whether a queued mutation has changed this doc locally. */
  pending(collection: keyof C & string, id: string): Promise<boolean>
  /**
   * Sends the queue, then runs one round now (after the current one, if any); rejects when the transport
   * fails or the queue is stuck. The round runs even when the queue is stuck. While a mutation of this
   * client runs on the server the round ends early and resolves; a running scheduler runs it again once
   * that push settles (with `autoStart: false` or after `stop()`, call `pull()` again).
   */
  pull(): Promise<void>
  resync(collection: keyof C & string): Promise<void>
  status: Status
  start(): void
  stop(): void
  close(): Promise<void>
  ready: Promise<void>
}

const STALE_MESSAGE = 'database schema changed in another tab; reload'

function errorValue(error: unknown): { code: string; message: string } {
  if (error instanceof SyncError) return { code: error.code, message: error.message }
  if (error instanceof Error) return { code: 'internal', message: error.message }
  return { code: 'internal', message: String(error) }
}

function positive(name: string, value: number | undefined, fallback: number, integer = true): number {
  if (value === undefined) return fallback
  if (value > 0 && (integer ? Number.isInteger(value) : Number.isFinite(value))) return value
  throw new SyncError('bad_request', `${name} must be a positive ${integer ? 'integer' : 'number'}`)
}

/** `navigator.onLine` where the platform has it; otherwise assume online. */
function initiallyOnline(): boolean {
  const online = (globalThis as { navigator?: { onLine?: unknown } }).navigator?.onLine
  return typeof online === 'boolean' ? online : true
}

/** Ties the local database, the collections and the transport together. Returns synchronously. */
export function createSync<C extends Record<string, CollectionDef<any>>, M extends Mutations = {}>(
  options: SyncOptions<C, M>,
): Sync<C, M> {
  const defs = Object.values(options.collections) as CollectionDef[]
  const mutationDefs: Mutations = options.mutations ?? {}
  /** The mutations by their name on the wire. */
  const byName: Mutations = {}
  // The CRUD mutations of `writes: 'crud'` collections share the map; `defineMutation` keeps their names free.
  for (const def of [...Object.values(mutationDefs), ...Object.values(crudMutations(defs))]) {
    if (Object.hasOwn(byName, def.name)) throw new SyncError('bad_request', `Duplicate mutation name "${def.name}"`)
    byName[def.name] = def
  }
  const writes = hasWrites({ defs, mutations: byName })
  if (writes && !options.transport.push) {
    throw new SyncError('bad_request', 'mutations need a transport with push')
  }
  const pushAttempts = positive('pushAttempts', options.pushAttempts, 5)
  const pullLimit = positive('pullLimit', options.pullLimit, 200)
  const maxStreamsPerRequest = positive('maxStreamsPerRequest', options.maxStreamsPerRequest, 100)
  const requestTimeout = positive('requestTimeout', options.requestTimeout, 60_000, false)
  const pollInterval = options.pollInterval ?? 60_000
  const scopeLease = positive('scopeLease', options.scopeLease, 900_000, false)
  const leaseFloor = Math.max(pollInterval, BACKOFF_CAP)
  if (scopeLease <= leaseFloor) {
    throw new SyncError(
      'bad_request',
      `scopeLease (${scopeLease} ms) must be greater than ${leaseFloor} ms, the larger of pollInterval (${pollInterval} ms) and the retry backoff cap (${BACKOFF_CAP} ms): set scopeLease`,
    )
  }
  const now = options.now ?? Date.now
  const tabId = randomId()
  // Held for this instance's lifetime: while it is held, the outcomes of its online rows are kept for it.
  const releaseTab = writes ? holdLock(tabLock(options.name, tabId)) : () => {}
  const status = createStatus(initiallyOnline())
  const activeScopes = new Map<string, string[]>()
  let closed = false
  let closedError = new SyncError('closed', 'sync is closed')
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

  const database: Promise<Dexie> = openDatabase(options.name, defs, {
    onStale() {
      closed = true
      closedError = new SyncError('closed', STALE_MESSAGE)
      abandonWaiters()
      stop()
      unsubscribeSignal?.()
      unsubscribeAll()
      status.set({ syncing: false, error: { code: 'closed', message: STALE_MESSAGE } })
    },
  })
  // One write instance for every caller: replay warnings are deduplicated per instance.
  const opened: Promise<WriteDeps> = database.then(async (db) => {
    const write: WriteDeps = { db, defs, applier: localApplier(byName, defs, options.engine), now }
    // Online mutations of a closed or reloaded instance have nobody waiting: cancel or delete them.
    if (writes) await claimOrphans(db)
    // A collection cleared by a version change lost the local effects of the queue: replay them.
    if (writes && (await db.table('_outbox').count()) > 0) await rebase(write)
    return write
  })
  const ready = opened.then(() => {})
  ready.catch((error) => status.set({ error: errorValue(error) }))
  const id = database.then(readClientId)
  id.catch(() => {})

  const subscriptions = new Set<{ unsubscribe(): void }>()

  function unsubscribeAll(): void {
    for (const subscription of subscriptions) subscription.unsubscribe()
    subscriptions.clear()
  }

  /** Runs `run` with the result of `query` now and after every change of the tables it reads. */
  function live<T>(query: (db: Dexie) => Promise<T>, run: (value: T) => void): () => void {
    let subscription: { unsubscribe(): void } | undefined
    let stopped = false
    opened.then(
      (write) => {
        if (stopped || closed) return
        subscription = liveQuery(() => query(write.db)).subscribe({
          next: run,
          error(error: unknown) {
            if (closed) return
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
  }

  if (writes) {
    // Another tab may send this instance's online rows: their outcomes arrive through the table.
    live(
      (db) => db.table('_outbox').filter((row: OutboxRow) => row.tab === tabId && row.outcome !== undefined && !row.settled).toArray(),
      (rows) => {
        if (closed || rows.length === 0) return
        opened.then((write) => settleRows(write.db, rows)).catch(() => {})
      },
    )
    live(
      (db) => db.table('_outbox').filter(isUnsent).count(),
      (pending) => {
        if (!closed) status.set({ pending })
      },
    )
  }

  const collections = {} as Sync<C>['collections']
  for (const name of Object.keys(options.collections) as (keyof C)[]) {
    collections[name] = new Collection({
      def: options.collections[name],
      db: () => database,
      engine: options.engine,
      hooks: options.reactivity,
      crud: async (op, args) => {
        let value: unknown
        await queue(`${String(name)}/${op}`, args, (v) => (value = v))
        return value
      },
    }) as Sync<C>['collections'][typeof name]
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
    if (closed) return
    try {
      const write = await opened
      const { db } = write
      const clientId = await id
      await releasing
      if (closed) return
      status.set({ syncing: true })
      const { errors, reset, more } = await runRound(
        {
          db,
          write: writes ? write : undefined,
          defs,
          transport: options.transport,
          clientId,
          tabId,
          scopeLease,
          now,
          limit: pullLimit,
          maxStreamsPerRequest,
          isClosed: () => closed,
          reconcileAfter: options.reconcileAfter ?? 86_400_000,
          requestTimeout,
        },
        activeKeys(),
      )
      if (closed) return
      // A stream reset by reconciliation is pulled again at once rather than at the next poll.
      // So is a backlog too big for one round: the next round continues it.
      if (reset || more) scheduler.kick()
      const first = errors[0]
      if (first) {
        status.set({ syncing: false, error: { code: first.code, message: first.message } })
        return
      }
      // Not synced yet while a backlog remains: `lastSyncedAt` waits for the round that drains it.
      status.set(more ? { syncing: false, error: null } : { syncing: false, lastSyncedAt: Date.now(), error: null })
    } catch (error) {
      // A round cut short by close() ends quietly; its writes were already stopped.
      if (closed) return
      // A mutation of this client runs on the server: the round ends early, without an error, and runs again
      // once this instance's push settles, or shortly when the push is another instance's.
      if (error instanceof SyncError && error.code === 'busy') {
        status.set({ syncing: false })
        afterBusy()
        return
      }
      status.set({ syncing: false, error: errorValue(error) })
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
    if (!writes || closed) return { sent: 0 }
    const write = await opened
    const clientId = await id
    if (closed) return { sent: 0 }
    sending++
    try {
      return await pushQueue({
        write,
        transport: options.transport,
        clientId,
        requestTimeout,
        attempts: pushAttempts,
        isClosed: () => closed,
      })
    } finally {
      // Whichever tab sent them, the outcomes of this instance's online rows are on the rows by now.
      await settleWaiting(write.db).catch(() => {})
      sending--
      if (sending === 0) retryAfterBusy()
    }
  }

  /** The error or value an online mutation's caller gets for its outcome. */
  function tell(waiter: Waiter, seq: number, outcome: OnlineOutcome): void {
    if ('ok' in outcome && outcome.tooLarge) {
      return waiter.reject(
        new SyncError('result_too_large', `the result of mutation #${seq} was not stored: too large or not encodable; the mutation ran`),
      )
    }
    if ('ok' in outcome) return waiter.resolve({ seq, result: outcome.result })
    if ('rejected' in outcome) return waiter.reject(new SyncRejected(outcome.rejected))
    if ('offline' in outcome) return waiter.reject(new SyncError('offline', `mutation #${seq} was not sent: the network went away`))
    waiter.reject(new SyncError('outcome_unknown', `the outcome of mutation #${seq} is unknown; it is being cancelled`))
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
      if (waiter) tell(waiter, row.seq, row.outcome)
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
      tell(waiter, seq, { unknown: true })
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
    await round()
    if (closed || !stuck) return
    status.set({ error: errorValue(stuck.error) })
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
    onOnline: (online) => status.set({ online }),
  })

  // Server signals: several in a row become one round.
  let signalTimer: ReturnType<typeof setTimeout> | undefined
  const unsubscribeSignal = options.transport.onSignal?.(() => {
    if (signalTimer) return
    signalTimer = setTimeout(() => {
      signalTimer = undefined
      scheduler.kick()
    }, 300)
  })

  function stop(): void {
    scheduler.stop()
    clearTimeout(busyTimer)
    busyTimer = undefined
    clearTimeout(signalTimer)
    signalTimer = undefined
  }

  if (options.autoStart !== false) {
    ready.then(
      () => {
        if (!closed) scheduler.start()
      },
      () => {},
    )
  }

  function defOf(collection: string): CollectionDef {
    const def = Object.hasOwn(options.collections, collection) ? options.collections[collection] : undefined
    if (!def) throw new SyncError('unknown_collection', `unknown collection: ${collection}`)
    return def
  }

  /**
   * Reconciles every active, already pulled stream of `collection` under the round lock, resetting at
   * once a stream that misses server ids, then runs a round. A failed reconciliation only warns; a
   * failed round rejects.
   */
  async function resync(collection: keyof C & string): Promise<void> {
    defOf(collection)
    if (closed) throw closedError
    const write = await opened
    const { db } = write
    await withLock(`apartx-sync:${db.name}:round`, async () => {
      const keys = activeKeys().filter((k) => k.collection === collection)
      for (const state of await readStreams(db, keys)) {
        if (closed) return
        if (state.lastPulledAt === null) continue
        await reconcileQuietly(
          { db, transport: options.transport, requestTimeout, now, scopeLease, tabId, write: writes ? write : undefined },
          { collection: state.collection, scope: state.scope },
          'immediate',
        )
      }
    })
    await pull()
  }

  function scopes(collection: keyof C & string) {
    const def = defOf(collection)
    return {
      get(): string[] {
        return [...(activeScopes.get(collection) ?? [])]
      },
      set(list: string[]): void {
        if (!def.scope) throw new SyncError('bad_request', `collection "${collection}" has no scopes`)
        if (list.some((s) => typeof s !== 'string' || s === '')) throw new SyncError('bad_request', 'a scope must be a non-empty string')
        const previous = activeScopes.get(collection) ?? []
        const next = [...new Set(list)]
        activeScopes.set(collection, next)
        const removed = previous.filter((s) => !next.includes(s))
        if (!closed && removed.length > 0) release(collection, removed)
        if (closed || next.every((s) => previous.includes(s))) return
        scheduler.kick()
      },
    }
  }

  /** The open write instance; rejects once closed. */
  async function writeDeps(): Promise<WriteDeps> {
    if (closed) throw closedError
    return opened
  }

  async function queue(name: string, args: unknown, applied?: (value: unknown) => void): Promise<number> {
    const seq = await enqueue(await writeDeps(), name, args, applied ? { applied } : {})
    scheduler.kick()
    return seq
  }

  /** Queues an online mutation and sends the queue at once; resolves or rejects with its outcome. */
  async function online(name: string, args: unknown): Promise<{ seq: number; result: unknown }> {
    if (closed) throw closedError
    if (!status.current.online) throw new SyncError('offline', `"${name}" needs the network`)
    const write = await writeDeps()
    const seq = await enqueue(write, name, args, { online: true, tab: tabId })
    if (closed) throw closedError
    // Registered in the same microtask run as the commit: no push can have answered for the row yet.
    const outcome = new Promise<{ seq: number; result: unknown }>((resolve, reject) => waiters.set(seq, { resolve, reject }))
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

  const known: Record<string, (args: unknown) => Promise<unknown>> = {}
  for (const [key, def] of Object.entries(mutationDefs)) {
    known[key] = def.online ? (args) => online(def.name, args) : (args) => queue(def.name, args)
  }
  // A key that is not a mutation (a JavaScript caller's typo) fails like a bad request, not as "not a function".
  const mutate = new Proxy(known, {
    get(target, key) {
      if (typeof key !== 'string') return undefined
      if (Object.hasOwn(target, key)) return target[key]
      if (key === 'then') return undefined
      return () => Promise.reject(new SyncError('bad_request', `Unknown mutation "${key}"`))
    },
  }) as unknown as Sync<C, M>['mutate']

  async function push(): Promise<void> {
    if (closed) throw closedError
    try {
      const result = await sendQueue()
      if (result.blocked && !closed) throw result.error
    } catch (error) {
      if (closed) return
      throw error
    }
  }

  const outbox: Sync<C, M>['outbox'] = {
    list: async () => (await writeDeps()).db.table('_outbox').toArray(),
    subscribe: (run) => live((db) => db.table('_outbox').toArray(), run),
  }

  const rejected: Sync<C, M>['rejected'] = {
    list: async () => (await writeDeps()).db.table('_rejected').toArray(),
    subscribe: (run) => live((db) => db.table('_rejected').toArray(), run),
    async discard(seq) {
      await (await writeDeps()).db.table('_rejected').delete(seq)
    },
    async retry(seq) {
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
  }

  async function pending(collection: keyof C & string, id: string): Promise<boolean> {
    defOf(collection)
    const { db } = await writeDeps()
    return (await db.table('_base').get([collection, id])) !== undefined
  }

  return {
    collections,
    scopes,
    id: randomId,
    mutate,
    push,
    outbox,
    rejected,
    pending,
    pull,
    resync,
    status,
    start: () => scheduler.start(),
    stop,
    async close() {
      stop()
      unsubscribeSignal?.()
      unsubscribeAll()
      closed = true
      abandonWaiters()
      status.set({ syncing: false })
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
    ready,
  }
}
