import { SyncError, type Doc } from './protocol'
import type { Selector, SortSpec } from './query/engine'

/** A Mongo-style index spec: `{ a: 1 }` or a compound `{ a: 1, b: 1 }`. */
export type IndexSpec = Record<string, 1>

export interface CollectionDef<T extends Doc = Doc> {
  name: string
  indexes?: IndexSpec[]
  /** Marks a collection whose streams are split by scope. */
  scope?: true
  /** Bump to drop the local copy and refetch everything. Defaults to 1. */
  version?: number
  /**
   * `'crud'` gives the collection `insertAsync`, `updateAsync` and `removeAsync`, queued as the mutations
   * `<name>/insert`, `<name>/update` and `<name>/remove`. Default `'none'`.
   */
  writes?: 'none' | 'crud'
}

export function defineCollection<T extends Doc>(def: CollectionDef<T>): CollectionDef<T> {
  if (!def.name || def.name.startsWith('_') || /[|,+[\]\s]/.test(def.name)) {
    throw new SyncError('bad_request', `Invalid collection name: "${def.name}"`)
  }
  for (const spec of def.indexes ?? []) {
    const fields = Object.keys(spec)
    if (fields.length === 0) throw new SyncError('bad_request', `Empty index in collection "${def.name}"`)
    for (const field of fields) {
      if (field === '_id') throw new SyncError('bad_request', `Index on _id in collection "${def.name}"`)
      if (spec[field] !== 1 || /[,+[\]\s]/.test(field)) {
        throw new SyncError('bad_request', `Invalid index field "${field}" in collection "${def.name}"`)
      }
    }
  }
  if (def.version !== undefined && (!Number.isInteger(def.version) || def.version < 1)) {
    throw new SyncError('bad_request', `Invalid version in collection "${def.name}"`)
  }
  if (def.writes !== undefined && def.writes !== 'none' && def.writes !== 'crud') {
    throw new SyncError('bad_request', `Invalid writes in collection "${def.name}"`)
  }
  return def
}

export interface TxCollection<T extends Doc = Doc> {
  findOneAsync(selectorOrId: Selector | string): Promise<T | undefined>
  find(selector?: Selector, options?: { sort?: SortSpec; limit?: number; skip?: number }): { fetchAsync(): Promise<T[]> }
  insertAsync(doc: T): Promise<string>
  updateAsync(id: string, modifier: Record<string, unknown>): Promise<number>
  removeAsync(id: string): Promise<number>
}

export type MutationTx = Record<string, TxCollection>

/** `R`: what the server handler of an online mutation resolves with; only typing, never checked. */
export interface MutationDef<A = unknown, R = void> {
  /** Non-empty, no whitespace; `a/b/c` is fine. Names ending in /insert, /update, /remove are reserved for CRUD. */
  name: string
  /** Optimistic local effect, replayed over server truth while the mutation is queued. */
  apply?(tx: MutationTx, args: A): Promise<void>
  online?: true
}

/** An online mutation; `__result` only carries the type of its result. */
export type OnlineMutationDef<A, R> = MutationDef<A, R> & { online: true; readonly __result?: R }

/** The result an online mutation resolves with; `never` for a queued one. */
export type ResultOf<D> = D extends OnlineMutationDef<any, infer R> ? R : never

/** A queued mutation: `online` is known to be absent. */
export type QueuedMutationDef<A> = MutationDef<A> & { online?: undefined }

export function defineMutation<A, R = void>(def: MutationDef<A, R> & { online: true }): OnlineMutationDef<A, R>
export function defineMutation<A>(def: QueuedMutationDef<A>): QueuedMutationDef<A>
/** A def whose `online` is not known at compile time stays undetermined: `mutate` resolves with a union. */
export function defineMutation<A>(def: MutationDef<A>): MutationDef<A>
export function defineMutation<A>(def: MutationDef<A>): MutationDef<A> {
  if (!def.name || /\s/.test(def.name)) {
    throw new SyncError('bad_request', `Invalid mutation name: "${def.name}"`)
  }
  if (/\/(insert|update|remove)$/.test(def.name)) {
    throw new SyncError('bad_request', `Mutation name "${def.name}" is reserved for CRUD`)
  }
  return def
}
