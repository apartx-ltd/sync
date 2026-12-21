import type { MutationHandler } from '@apartx/sync/server'
import { Collection } from './server/collection'
import { accessChanged, bus, configure, contextFor, reset, server, stop } from './server/state'
import './server/transport'
import './server/signal'
import type { Ctx } from './server/state'

export type { SyncCollectionDef, SyncCollectionOptions } from './server/collection'
export type { Ctx, SignalBus, SignalEvent, SyncConfig } from './server/state'

export const Sync = {
  Collection,
  configure,
  /** The sync server of this process, created on first use. */
  get server() {
    return server()
  },
  /**
   * The context of a user, built as the transport methods build it (applies `Sync.configure({ context })`). A
   * custom transport must pass such a context to `Sync.server`; null when there is no user or `context` refuses.
   */
  contextFor: (userId: string | null): Promise<Ctx | null> => contextFor(userId),
  methods: (map: Record<string, MutationHandler<Ctx>>): void => server().methods(map),
  ensureIndexes: (): Promise<void> => server().ensureIndexes(),
  /**
   * The access of these users changed (what their tags are made of, e.g. a team membership): their signal
   * subscriptions read their tags again and wake on every collection, so their clients pull. Call it after the
   * change is written; an empty list or a user without a subscription is a no-op.
   */
  accessChanged: (userIds: string[]): void => accessChanged(userIds),
  /**
   * Stops the change numbers' heartbeat; call it on shutdown (Meteor has no hook for that). The heartbeat starts at
   * server startup, or with the first request or tracked write of a server created later.
   */
  stop: (): Promise<void> => stop(),
  /** @internal Tests only: drops the server, the config, the registry and the bus listeners. */
  _reset: reset,
  /** @internal Tests only: the signal bus. */
  _bus: bus,
}
