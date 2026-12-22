import { Meteor } from 'meteor/meteor'
import { MongoInternals } from 'meteor/mongo'
import type { Db } from 'mongodb'
import { mongoSyncServer } from '@apartx/sync/server-mongo'
import type { MongoSyncServer, MongoSyncServerOptions, Published } from '@apartx/sync/server-mongo'

export type Ctx = object
/**
 * Docs of a collection changed (`keys`: the tags they had or have, none: any), or the access of these users changed
 * (`Sync.accessChanged`). A bus across processes carries both.
 */
export type SignalEvent = { collection: string; keys?: string[] } | { users: string[] }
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
  /** The change numbers (heartbeat, death timeout, collection names); see `mongoNumbers`. */
  numbers?: MongoSyncServerOptions<Ctx>['numbers']
}

let config: SyncConfig = {}
let instance: MongoSyncServer<Ctx> | undefined
const registry = new Map<string, Published<Ctx, any>>()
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
    numbers: config.numbers,
  })
  return instance
}

/** The published collections by name, for the transport and the signal. */
export const published = (): ReadonlyMap<string, Published<Ctx, any>> => registry

export const register = (name: string, p: Published<Ctx, any>): void => {
  registry.set(name, p)
}

/**
 * The access of these users changed: each live signal subscription of one of them reads its tags again (from a
 * context built anew) and wakes on every collection. Goes through the signal bus, so subscriptions of other
 * processes hear it too; a user without a subscription is a no-op.
 */
export function accessChanged(userIds: string[]): void {
  server().accessChanged(userIds)
}

/**
 * Stops the change numbers' heartbeat of this process's sync server, if one was created, and makes a last attempt
 * at its failed releases; tracked writes throw after it. Meteor has no shutdown hook, so the app calls it from its
 * own (e.g. a SIGTERM handler); without it the numbers this process holds are reaped once it is declared dead.
 */
export async function stop(): Promise<void> {
  await instance?.stop()
}

// The heartbeat starts with the server process. A server created after startup starts it at its first request or
// tracked write.
Meteor.startup(() => instance?.start())

/** @internal Tests only: stops and drops the server, drops the config, the registry and the bus listeners. */
export function reset(): void {
  void instance?.stop()
  config = {}
  instance = undefined
  registry.clear()
  listeners.clear()
}
