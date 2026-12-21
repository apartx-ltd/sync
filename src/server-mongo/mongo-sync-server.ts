import type { Collection, Db, Document, Filter } from 'mongodb'
import type { Doc } from '../protocol'
import {
  createSyncServer,
  fetchHandler,
  type FetchHandlerOptions,
  type MutationHandler,
  type Source,
  type SyncServer,
  type SyncServerOptions,
} from '../server/index'
import { mongoJournal, type MongoJournalOptions } from './mongo-journal'
import { mongoSource, retagThrough, type MongoSource, type MongoSourceOptions } from './mongo-source'
import { mongoNumbers, type MongoNumbersOptions, type Numbers } from './numbers'
import { mongoRemovals } from './removals'
import type { AccessRule, TagFunction } from './tags'
import { tracked, type Tracked } from './tracked'
import { writeHooksInternal, type WriteHooks } from './write-hooks'

export interface MongoSyncServerOptions<Ctx> {
  db: Db
  identify(ctx: Ctx): string | null | Promise<string | null>
  limits?: SyncServerOptions<Ctx>['limits']
  classify?: SyncServerOptions<Ctx>['classify']
  onError?: SyncServerOptions<Ctx>['onError']
  signal?: SyncServerOptions<Ctx>['signal']
  minApp?: SyncServerOptions<Ctx>['minApp']
  /** The mutation journal; its collection defaults to `'sync-journal'`. */
  journal?: MongoJournalOptions & { collectionName?: string }
  /** The removal log; its collection defaults to `'sync-removals'`, `ttlDays` to 30. */
  removals?: { ttlDays?: number; collectionName?: string }
  /**
   * The change numbers shared by every published collection (see `mongoNumbers`); their `now` defaults to the
   * server's.
   */
  numbers?: MongoNumbersOptions
  /** The clock of the journal, the removal log, the numbers' stored dates and every source. Default `Date.now`. */
  now?(): number
}

/** How one collection is synced; see `mongoSource` for the options passed through unchanged. */
export interface PublishRules<Ctx extends object, T extends Doc> {
  /** The field rules of tag mode; see `MongoSourceOptions.access`. */
  access?: AccessRule<Ctx>[]
  /** Tags a field rule cannot express; see `MongoSourceOptions.tags`. */
  tags?: TagFunction<Ctx>
  /** The version of the tag rules; see `MongoSourceOptions.rulesVersion`. */
  rulesVersion?: number
  /**
   * A non-empty field name: a scope string selects the docs whose field equals it, and the field joins
   * `membershipFields`.
   * A function maps a scope string to a filter (throw `SyncError('invalid_scope')` for an unknown one).
   */
  scope?: string | ((scope: string) => Filter<Document>)
  fields?: Document
  /** Enables the built-in CRUD mutations `<name>/insert|update|remove`; becomes the source's `writes.allow`. */
  allow?(ctx: Ctx, op: 'insert' | 'update' | 'remove', doc: Document): boolean | Promise<boolean>
  /** The MongoDB collection name; default the definition's name. */
  collection?: string
  filter?: MongoSourceOptions<Ctx, T>['filter']
  accessVersion?: MongoSourceOptions<Ctx, T>['accessVersion']
  snapshotIndex?: Document
  indexKeys?: Document
  membershipFields?: string[]
  removedAt?: string
  updatedAt?: string
  enrich?: MongoSourceOptions<Ctx, T>['enrich']
}

/** The tracked writes of a published collection, plus what they are built from. */
export interface Published<Ctx extends object, T extends Doc> extends Tracked {
  source: MongoSource<Ctx, T>
  /** The rules of `tracked()` for an application's own write layer; they signal like the tracked writes. */
  hooks: WriteHooks
  /** The raw driver collection: writes through it are not tracked. */
  collection: Collection<any>
  /** Stamps change numbers on the docs that have none; see `MongoSource.backfill`. */
  backfill: MongoSource<Ctx, T>['backfill']
  /** Tags the docs again by the rules and signals the tags it changes; see `MongoSource.retag`. */
  retag: MongoSource<Ctx, T>['retag']
  /** The caller's tags by the rules (sorted, unique); none for a collection in filter mode. */
  userTags(ctx: Ctx): Promise<string[]>
}

export interface MongoSyncServer<Ctx extends object> {
  /** Registers a collection; throws on a repeated name and after the first request. */
  publish<T extends Doc>(def: { name: string; scope?: boolean }, rules: PublishRules<Ctx, T>): Published<Ctx, T>
  /**
   * Registers mutation handlers by name; throws on a repeated name and after the first request. A method named
   * like a built-in CRUD mutation of a published collection (`<name>/insert`, `<name>/update`, `<name>/remove`)
   * overrides it.
   */
  methods(map: Record<string, MutationHandler<Ctx>>): void
  /**
   * Creates the indexes of every published source, of the removal log, of the journal and of the change numbers;
   * throws when the server is not a replica set (see `MongoSource.ensureIndexes`).
   */
  ensureIndexes(): Promise<void>
  /**
   * Starts the heartbeat of the change numbers and the reaper of dead processes' numbers; idempotent. Not
   * needed before use: the first request (`pull`, `push`, `digest`, a `handler` call) or tracked write starts
   * them. After `stop()` only this starts them again.
   */
  start(): void
  /**
   * Stops the heartbeat and the reaper and makes a last attempt at this process's failed releases; numbers of
   * other processes are left to their owners and the reaper. Writes after it throw until `start()`. Call it on
   * shutdown; a process that never calls it has its numbers reaped once it is declared dead.
   */
  stop(): Promise<void>
  handler(options: FetchHandlerOptions<Ctx>): (request: Request) => Promise<Response>
  pull: SyncServer<Ctx>['pull']
  push: SyncServer<Ctx>['push']
  digest: SyncServer<Ctx>['digest']
  changed: SyncServer<Ctx>['changed']
  accessChanged: SyncServer<Ctx>['accessChanged']
}

/**
 * A sync server over one MongoDB database: sources, tracked writes, the removal log and the journal wired
 * together. Collections and methods are registered first; the server is built at the first `pull`, `push` or
 * `digest`, after which `publish` and `methods` throw. One set of change numbers serves every collection; its
 * heartbeat starts with the first request or tracked write (or `start()`), and `stop()` ends it on shutdown.
 */
export function mongoSyncServer<Ctx extends object>(options: MongoSyncServerOptions<Ctx>): MongoSyncServer<Ctx> {
  const { db, now } = options
  const removals = mongoRemovals(db, { ...options.removals, now })
  // One set of change numbers for every published collection, started by the first request or write unless
  // `start()` or `stop()` came first.
  const own = mongoNumbers(db, { ...(now ? { now } : {}), ...options.numbers })
  let lifecycle: 'new' | 'started' | 'stopped' = 'new'
  const startFirst = () => {
    if (lifecycle !== 'new') return
    lifecycle = 'started'
    own.start()
  }
  const numbers: Numbers = {
    ...own,
    take(collection, o) {
      startFirst()
      return own.take(collection, o)
    },
  }
  const { collectionName: journalName, ...journalOptions } = options.journal ?? {}
  const journalCollection = db.collection(journalName ?? 'sync-journal')
  const journal = mongoJournal(journalCollection, { now, ...journalOptions })
  const sources: Record<string, MongoSource<Ctx, any>> = {}
  const mutations: Record<string, MutationHandler<Ctx>> = {}
  let core: SyncServer<Ctx> | undefined

  const signal = (collection: string, keys?: string[]) => options.signal?.(keys ? { collection, keys } : { collection })

  const built = (): SyncServer<Ctx> => {
    core ??= createSyncServer<Ctx>({
      identify: options.identify,
      sources: sources as Record<string, Source<Ctx>>,
      mutations,
      journal,
      signal: options.signal,
      limits: options.limits,
      classify: options.classify,
      onError: options.onError,
      minApp: options.minApp,
    })
    return core
  }

  const open = (what: string) => {
    if (core) throw new Error(`mongoSyncServer: ${what}() after the first request`)
  }

  const server: MongoSyncServer<Ctx> = {
    publish<T extends Doc>(def: { name: string; scope?: boolean }, rules: PublishRules<Ctx, T>): Published<Ctx, T> {
      open('publish')
      const { name } = def
      if (Object.hasOwn(sources, name)) throw new Error(`publish(${name}): the collection is already published`)
      if (def.scope === true && rules.scope === undefined && typeof rules.filter !== 'function') {
        throw new Error(`publish(${name}): the collection has scopes, give rules.scope`)
      }
      const { scope, allow, collection: collectionName, membershipFields, ...passed } = rules
      if (rules.access !== undefined && !Array.isArray(rules.access)) {
        throw new Error(`publish(${name}): access is a list of rules since 0.10, e.g. access: [{ field, values }]`)
      }
      if (scope === '') throw new Error(`publish(${name}): scope must be a non-empty field name`)
      const scopeFilter =
        typeof scope === 'string' ? (s: string) => ({ [scope]: s }) : (scope as ((s: string) => Filter<Document>) | undefined)
      // The removal log matches a scope on the membership values it keeps: a scope field is always one of them.
      const scopeMembers = typeof scope === 'string' ? [scope] : []
      const collection = db.collection(collectionName ?? name)
      const source = mongoSource<Ctx, T>({
        ...passed,
        collection,
        ...(scopeFilter ? { scope: scopeFilter } : {}),
        ...(membershipFields || scopeMembers.length > 0 ? { membershipFields: [...new Set([...(membershipFields ?? []), ...scopeMembers])] } : {}),
        ...(allow ? { writes: { allow } } : {}),
        removals,
        numbers,
        ...(now ? { now } : {}),
      })
      sources[name] = source
      const o = { signal: (keys: string[]) => signal(name, keys) }
      const hooks = writeHooksInternal(source, o)
      const { retagDocs: _, ...publicHooks } = hooks
      return {
        ...tracked(source, o),
        source,
        hooks: publicHooks,
        collection,
        backfill: (b) => source.backfill(b),
        retag: (r) => retagThrough(source, hooks, r),
        userTags: async (ctx) => (source.rules ? source.rules.userTags(ctx) : []),
      }
    },

    methods(map) {
      open('methods')
      for (const name of Object.keys(map)) {
        if (Object.hasOwn(mutations, name)) throw new Error(`methods: ${name} is already defined`)
      }
      Object.assign(mutations, map)
    },

    async ensureIndexes() {
      for (const source of Object.values(sources)) await source.ensureIndexes()
      await removals.ensureIndexes()
      await journalCollection.createIndexes(journal.requiredIndexes())
      await own.ensureIndexes()
    },

    start() {
      lifecycle = 'started'
      own.start()
    },

    async stop() {
      lifecycle = 'stopped'
      await own.stop()
    },

    handler(handlerOptions) {
      return fetchHandler(server, handlerOptions)
    },

    pull: (ctx, req) => (startFirst(), built().pull(ctx, req)),
    push: (ctx, req) => (startFirst(), built().push(ctx, req)),
    digest: (ctx, req) => (startFirst(), built().digest(ctx, req)),
    changed: (collection, keys) => (core ? core.changed(collection, keys) : signal(collection, keys)),
    accessChanged(users) {
      const unique = [...new Set(users)]
      if (unique.length > 0) options.signal?.({ users: unique })
    },
  }
  return server
}
