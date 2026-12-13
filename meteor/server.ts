import type { MutationHandler } from '@apartx/sync/server'
import { Collection } from './server/collection'
import { bus, configure, reset, server } from './server/state'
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
  methods: (map: Record<string, MutationHandler<Ctx>>): void => server().methods(map),
  ensureIndexes: (): Promise<void> => server().ensureIndexes(),
  /** Tests only: drops the server, the config, the registry and the bus listeners. */
  _reset: reset,
  /** Tests only: the signal bus. */
  _bus: bus,
}
