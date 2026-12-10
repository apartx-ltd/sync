import type Dexie from 'dexie'
import { clientId as readClientId, openDatabase, randomId } from './db'
import type { CollectionDef } from './define'
import { SyncError, type Doc, type StreamKey, type Transport } from './protocol'
import { Collection, type ReactivityHooks } from './query/collection'
import type { QueryEngine } from './query/engine'
import { reconcileQuietly } from './replication/reconcile'
import { runRound } from './replication/round'
import { BACKOFF_CAP, createScheduler } from './replication/scheduler'
import { readStreams, releaseLeases } from './replication/store'
import { withLock } from './lock'
import { createStatus, type Status } from './status'

export interface SyncOptions<C extends Record<string, CollectionDef<any>>> {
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
}

type DocOf<D> = D extends CollectionDef<infer T extends Doc> ? T : never

export interface Sync<C extends Record<string, CollectionDef<any>>> {
  collections: { [K in keyof C]: Collection<DocOf<C[K]>> }
  scopes(collection: keyof C & string): { set(scopes: string[]): void; get(): string[] }
  /** Runs one round now (after the current one, if any); rejects when the transport fails. */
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
export function createSync<C extends Record<string, CollectionDef<any>>>(options: SyncOptions<C>): Sync<C> {
  const defs = Object.values(options.collections) as CollectionDef[]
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
  const status = createStatus(initiallyOnline())
  const activeScopes = new Map<string, string[]>()
  let closed = false
  let closedError = new SyncError('closed', 'sync is closed')

  const database: Promise<Dexie> = openDatabase(options.name, defs, {
    onStale() {
      closed = true
      closedError = new SyncError('closed', STALE_MESSAGE)
      stop()
      unsubscribeSignal?.()
      status.set({ syncing: false, error: { code: 'closed', message: STALE_MESSAGE } })
    },
  })
  const ready = database.then(() => {})
  ready.catch((error) => status.set({ error: errorValue(error) }))
  const id = database.then(readClientId)
  id.catch(() => {})

  const collections = {} as Sync<C>['collections']
  for (const name of Object.keys(options.collections) as (keyof C)[]) {
    collections[name] = new Collection({
      def: options.collections[name],
      db: () => database,
      engine: options.engine,
      hooks: options.reactivity,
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
      const db = await database
      const clientId = await id
      await releasing
      if (closed) return
      status.set({ syncing: true })
      const { errors, reset, more } = await runRound(
        {
          db,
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
      status.set({ syncing: false, error: errorValue(error) })
      throw error
    }
  }

  let current: Promise<void> | null = null
  let queued: Promise<void> | null = null

  function startRound(): Promise<void> {
    const run = round().finally(() => {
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
    const db = await database
    await withLock(`apartx-sync:${db.name}:round`, async () => {
      const keys = activeKeys().filter((k) => k.collection === collection)
      for (const state of await readStreams(db, keys)) {
        if (closed) return
        if (state.lastPulledAt === null) continue
        await reconcileQuietly({ db, transport: options.transport, requestTimeout, now, scopeLease, tabId }, { collection: state.collection, scope: state.scope }, 'immediate')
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

  return {
    collections,
    scopes,
    pull,
    resync,
    status,
    start: () => scheduler.start(),
    stop,
    async close() {
      stop()
      unsubscribeSignal?.()
      closed = true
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
