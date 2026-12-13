import { MongoInternals } from 'meteor/mongo'
import type { Db } from 'mongodb'
import { mongoSyncServer } from '@apartx/sync/server-mongo'
import type { MongoSyncServer, MongoSyncServerOptions, Published } from '@apartx/sync/server-mongo'

export type Ctx = object
export type SignalEvent = { collection: string; keys?: string[] }
export interface SignalBus {
  publish(event: SignalEvent): void
  subscribe(listener: (event: SignalEvent) => void): () => void
}

export interface SyncConfig {
  /** Builds the context of a user for pull, push and digest; default `{ userId }`. Null refuses the user. */
  context?(userId: string): Ctx | null | Promise<Ctx | null>
  /** Turns the `/sync` method family off. */
  methods?: false
  /** An external signal bus (e.g. Redis); default an in-process one. */
  signal?: SignalBus
  limits?: MongoSyncServerOptions<Ctx>['limits']
  classify?: MongoSyncServerOptions<Ctx>['classify']
  onError?: MongoSyncServerOptions<Ctx>['onError']
  journal?: MongoSyncServerOptions<Ctx>['journal']
  removals?: MongoSyncServerOptions<Ctx>['removals']
}

let config: SyncConfig = {}
let instance: MongoSyncServer<Ctx> | undefined
const registry = new Map<string, Published<Ctx, any>>()
const accessValues = new Map<string, (ctx: Ctx) => string[] | Promise<string[]>>()
const listeners = new Set<(event: SignalEvent) => void>()
const users = new WeakMap<object, string>()

const localBus: SignalBus = {
  publish(event) {
    for (const listener of [...listeners]) listener(event)
  },
  subscribe(listener) {
    listeners.add(listener)
    return () => {
      listeners.delete(listener)
    }
  },
}

/** The signal bus: the configured one, else the in-process one. */
export const bus = (): SignalBus => config.signal ?? localBus

export const currentConfig = (): SyncConfig => config

export function configure(next: SyncConfig): void {
  if (instance) throw new Error('Sync.configure() after Sync.server was created: configure first')
  config = { ...config, ...next }
}

/** The userId a context was built for by `contextFor`. */
export const userOf = (ctx: Ctx): string | undefined => users.get(ctx)

export async function contextFor(userId: string | null): Promise<Ctx | null> {
  if (!userId) return null
  const ctx = config.context ? await config.context(userId) : { userId }
  if (typeof ctx !== 'object' || ctx === null) return null
  users.set(ctx, userId)
  return ctx
}

export function server(): MongoSyncServer<Ctx> {
  instance ??= mongoSyncServer<Ctx>({
    db: MongoInternals.defaultRemoteCollectionDriver().mongo.db as unknown as Db,
    identify: (ctx) => userOf(ctx) ?? null,
    signal: (event) => bus().publish(event),
    limits: config.limits,
    classify: config.classify,
    onError: config.onError,
    journal: config.journal,
    removals: config.removals,
  })
  return instance
}

/** The published collections by name, for the transport and the signal. */
export const published = (): ReadonlyMap<string, Published<Ctx, any>> => registry

/** The access values of a user per published collection; absent for a source in filter mode. */
export const accessOf = (name: string): ((ctx: Ctx) => string[] | Promise<string[]>) | undefined => accessValues.get(name)

export const register = (name: string, p: Published<Ctx, any>, access?: (ctx: Ctx) => string[] | Promise<string[]>): void => {
  registry.set(name, p)
  if (access) accessValues.set(name, access)
}

/** @internal Tests only: drops the server, the config, the registry and the bus listeners. */
export function reset(): void {
  config = {}
  instance = undefined
  registry.clear()
  accessValues.clear()
  listeners.clear()
}
