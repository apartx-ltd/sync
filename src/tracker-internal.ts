import type { Doc } from './protocol'

/** Last docs of swept late queries, per computation. Kept off the `/tracker` entry: tests read it. */
export const retiredByComputation = new WeakMap<object, Map<string, Doc[]>>()

/** For tests: how many swept late queries a computation keeps the last docs of. */
export function retainedQueries(computation: object): number {
  return retiredByComputation.get(computation)?.size ?? 0
}
