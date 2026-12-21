import type Dexie from 'dexie'
import { openExisting, randomId } from './db'
import { coreDatabase, createCore, defsData, errorValue, initiallyOnline, liveQueries, STALE_MESSAGE, type Core, type CoreConfig, type CoreEvents } from './core'
import { crudMutations } from './crud'
import type { CollectionDef, MutationDef, ResultOf } from './define'
import { SyncError, SyncRejected, type Doc, type Transport } from './protocol'
import { Collection, type ReactivityHooks } from './query/collection'
import type { QueryEngine } from './query/engine'
import { BACKOFF_CAP } from './replication/scheduler'
import { createStatus, type Status } from './status'
import { localApplier } from './write/applier'
import { hasWrites, type OnlineOutcome, type OutboxRow, type RejectedRow } from './write/overlay'
import { portOf } from './worker/port'
import { remoteCore } from './worker/remote-core'

type Mutations = Record<string, MutationDef<any, any>>

/** A `Worker`, or anything that talks like one. */
export type WorkerLike = Parameters<typeof portOf>[0]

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
  /** The clock for scope leases. Default `Date.now`. Not with `worker` (`bad_request`): a function cannot cross to it. */
  now?(): number
  /** Default true. */
  autoStart?: boolean
  /**
   * The app's own version, sent with every request; the server's `minApp` may refuse it with `upgrade_required`
   * (then `status.upgrade` turns true and syncing stops until the page reloads).
   */
  app?: string
  /** Mutations by the key `mutate` calls them with; they need a transport with `push`. */
  mutations?: M
  /** Server errors a queued mutation may get before it is rejected as `server_error`. Default 5. */
  pushAttempts?: number
  /** A worker running `dist/worker.js` (or its URL): the sync runs there. Unset: everything runs in this thread. */
  worker?: string | WorkerLike
  /** How long the worker waits for this thread to answer inside a transaction (ms). Default 5000. */
  applyTimeout?: number
}

type DocOf<D> = D extends CollectionDef<infer T extends Doc> ? T : never
/** The arguments of a mutation. */
export type ArgsOf<D> = D extends MutationDef<infer A, any> ? A : never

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

function positive(name: string, value: number | undefined, fallback: number, integer = true): number {
  if (value === undefined) return fallback
  if (value > 0 && (integer ? Number.isInteger(value) : Number.isFinite(value))) return value
  throw new SyncError('bad_request', `${name} must be a positive ${integer ? 'integer' : 'number'}`)
}

/** The value an online mutation's caller gets for its outcome, or the error it rejects with. */
function tell(seq: number, outcome: OnlineOutcome): { seq: number; result: unknown } {
  if ('ok' in outcome && outcome.tooLarge) {
    throw new SyncError('result_too_large', `the result of mutation #${seq} was not stored: too large or not encodable; the mutation ran`)
  }
  if ('ok' in outcome) return { seq, result: outcome.result }
  if ('rejected' in outcome) throw new SyncRejected(outcome.rejected)
  if ('offline' in outcome) throw new SyncError('offline', `mutation #${seq} was not sent: the network went away`)
  throw new SyncError('outcome_unknown', `the outcome of mutation #${seq} is unknown; it is being cancelled`)
}

/** The worker has no document: this thread tells it when the tab comes back to the screen. Returns the unsubscriber. */
function forwardVisible(core: Core): () => void {
  type Doc = { visibilityState?: string; addEventListener(t: string, cb: () => void): void; removeEventListener(t: string, cb: () => void): void }
  const doc = (globalThis as { document?: Doc }).document
  if (!doc) return () => {}
  const visible = () => {
    if (doc.visibilityState === 'visible') core.kick(true)
  }
  doc.addEventListener('visibilitychange', visible)
  return () => doc.removeEventListener('visibilitychange', visible)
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
  const status = createStatus(initiallyOnline())
  /** This facade's copy of the active scopes, for `scopes().get()`. */
  const activeScopes = new Map<string, string[]>()
  let closed = false
  let closedError = new SyncError('closed', 'sync is closed')

  const config: CoreConfig = {
    name: options.name,
    defs: defsData(defs),
    writes,
    pollInterval,
    pullLimit,
    maxStreamsPerRequest,
    reconcileAfter: options.reconcileAfter ?? 86_400_000,
    requestTimeout,
    scopeLease,
    pushAttempts,
    autoStart: options.autoStart !== false,
  }
  if (options.app !== undefined) config.app = options.app
  const events: CoreEvents = {
    status: (patch) => status.set(patch),
    stale() {
      closed = true
      closedError = new SyncError('closed', STALE_MESSAGE)
      queries.unsubscribeAll()
    },
  }
  let core: Core
  let database: Promise<Dexie>
  let ready: Promise<void>
  /** Worker mode: stops forwarding the tab's return to the screen. */
  let unlistenVisible = () => {}
  if (options.worker === undefined) {
    core = createCore(config, { transport: options.transport, applier: localApplier(byName, defs, options.engine), now }, events)
    database = coreDatabase(core)!
    ready = core.ready()
  } else {
    if (options.now) throw new SyncError('bad_request', 'now cannot cross to a worker; omit it')
    const applyTimeout = options.applyTimeout ?? 5000
    // The rule of httpTransport's timeout: a longer delay makes setTimeout fire at once.
    if (!Number.isFinite(applyTimeout) || applyTimeout <= 0 || applyTimeout > 2_147_483_647) {
      throw new SyncError('bad_request', 'applyTimeout must be a positive number of at most 2147483647 ms')
    }
    const target = typeof options.worker === 'string' ? new Worker(options.worker) : options.worker
    core = remoteCore(portOf(target), config, { transport: options.transport, mutations: byName, engine: options.engine, applyTimeout }, events)
    // The worker settled the schema and the collection versions before answering: this connection only reads,
    // so it opens the database as it is, without the round lock another tab's round may hold.
    database = core.ready().then(() =>
      openExisting(options.name, { onStale: () => events.stale() }).catch((error: unknown) => {
        // As in one thread a database that failed to open leaves the status in error; the worker stops syncing.
        events.status({ error: errorValue(error) })
        void core.close()
        throw error
      }),
    )
    ready = database.then(() => {})
    ready.catch(() => {})
    unlistenVisible = forwardVisible(core)
  }
  /** The database once the core is ready (orphans claimed, the queue rebased). */
  const opened = ready.then(() => database)
  opened.catch(() => {})
  const queries = liveQueries(opened, () => closed)

  const collections = {} as Sync<C>['collections']
  for (const name of Object.keys(options.collections) as (keyof C)[]) {
    collections[name] = new Collection({
      def: options.collections[name],
      db: () => database,
      engine: options.engine,
      hooks: options.reactivity,
      crud: async (op, args) => (await core.mutate(`${String(name)}/${op}`, args)).applied,
    }) as Sync<C>['collections'][typeof name]
  }

  function defOf(collection: string): CollectionDef {
    const def = Object.hasOwn(options.collections, collection) ? options.collections[collection] : undefined
    if (!def) throw new SyncError('unknown_collection', `unknown collection: ${collection}`)
    return def
  }

  async function resync(collection: keyof C & string): Promise<void> {
    defOf(collection)
    return core.resync(collection)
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
        const next = [...new Set(list)]
        activeScopes.set(collection, next)
        core.setScopes(collection, next).catch((error: unknown) => {
          // In one thread this never fails; a worker's port can.
          if (closed) return
          console.warn(`@apartx/sync: could not set the scopes of "${collection}": ${error instanceof Error ? error.message : String(error)}`)
        })
      },
    }
  }

  /** The open database; rejects once closed. */
  async function db(): Promise<Dexie> {
    if (closed) throw closedError
    return opened
  }

  const known: Record<string, (args: unknown) => Promise<unknown>> = {}
  for (const [key, def] of Object.entries(mutationDefs)) {
    known[key] = def.online
      ? async (args) => {
          const { seq, outcome } = await core.mutateOnline(def.name, args)
          return tell(seq, outcome)
        }
      : async (args) => (await core.mutate(def.name, args)).seq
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

  const outbox: Sync<C, M>['outbox'] = {
    list: async () => (await db()).table('_outbox').toArray(),
    subscribe: (run) => queries.live((db) => db.table('_outbox').toArray(), run),
  }

  const rejected: Sync<C, M>['rejected'] = {
    list: async () => (await db()).table('_rejected').toArray(),
    subscribe: (run) => queries.live((db) => db.table('_rejected').toArray(), run),
    discard: (seq) => core.discardRejected(seq),
    retry: (seq) => core.retryRejected(seq),
  }

  async function pending(collection: keyof C & string, id: string): Promise<boolean> {
    defOf(collection)
    return (await (await db()).table('_base').get([collection, id])) !== undefined
  }

  return {
    collections,
    scopes,
    id: randomId,
    mutate,
    push: () => core.push(),
    outbox,
    rejected,
    pending,
    pull: () => core.pull(),
    resync,
    status,
    start: () => core.start(),
    stop: () => core.stop(),
    async close() {
      queries.unsubscribeAll()
      closed = true
      unlistenVisible()
      await core.close()
      // Worker mode: this thread's own read connection (in one thread the core closed the shared one).
      if (options.worker !== undefined) await database.then((db) => db.close(), () => {})
    },
    ready,
  }
}
