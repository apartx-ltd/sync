import type { CollectionDef, MutationDef } from '../../src/define'
import { createSync as realCreateSync, type Sync, type SyncOptions } from '../../src/create-sync'
import { inProcessWorker } from './in-process-worker'

export type { Sync, SyncOptions } from '../../src/create-sync'

/** Whether this run puts every client in worker mode (`SYNC_WORKER=1`, `npm run test:worker`). */
export const workerMode = process.env.SYNC_WORKER === '1'

/**
 * `createSync` as the tests call it: with `SYNC_WORKER=1` every client runs its core in an in-process worker.
 * A test's `now` goes to that worker's core (a real worker cannot take one: `now` with `worker` is refused).
 */
export function createSync<C extends Record<string, CollectionDef<any>>, M extends Record<string, MutationDef<any, any>> = {}>(
  options: SyncOptions<C, M>,
): Sync<C, M> {
  if (!workerMode || options.worker !== undefined) return realCreateSync(options)
  const { now, ...rest } = options
  return realCreateSync({ ...rest, worker: inProcessWorker({ now }) })
}
