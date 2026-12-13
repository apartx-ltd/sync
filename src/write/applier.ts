import type { CollectionDef, MutationDef } from '../define'
import { SyncError } from '../protocol'
import type { QueryEngine } from '../query/engine'
import { txFrom, type TxOps } from './tx'

/** Runs mutations' `apply` for the write path, which itself holds neither app functions nor the query engine. */
export interface Applier {
  /** What the write path needs to know about a mutation; `undefined` for an unknown name. */
  describe(name: string): { apply: boolean; online: boolean } | undefined
  /** Runs the mutation's `apply` over `ops`; resolves with what it resolved with. Inside an open rw transaction. */
  run(name: string, args: unknown, ops: TxOps): Promise<unknown>
}

/**
 * Thrown by an applier that lost the thread running `apply` mid-transaction (it stopped answering): the
 * transaction must roll back as a whole, so a replay rethrows it instead of skipping the mutation.
 */
export class ApplierGone extends SyncError {
  constructor() {
    super('internal', 'the page did not answer inside a transaction')
  }
}

/** The mutation registered under the wire name `name` (own keys only), or `undefined`. */
export function mutationOf(mutations: Record<string, MutationDef<any>>, name: string): MutationDef<any> | undefined {
  return Object.hasOwn(mutations, name) ? mutations[name] : undefined
}

/** Mutation `name`, which has an `apply`; `bad_request` when it is unknown or has none. */
export function applicable(mutations: Record<string, MutationDef<any>>, name: string): MutationDef<any> & Required<Pick<MutationDef<any>, 'apply'>> {
  const def = mutationOf(mutations, name)
  if (!def?.apply) throw new SyncError('bad_request', `Mutation "${name}" has no local apply`)
  return def as MutationDef<any> & Required<Pick<MutationDef<any>, 'apply'>>
}

/** The applier in the same thread: the mutations by their wire name, `apply` over `txFrom(ops)`. */
export function localApplier(mutations: Record<string, MutationDef<any>>, defs: CollectionDef[], engine: QueryEngine): Applier {
  const collections = defs.map((def) => def.name)
  return {
    describe(name) {
      const def = mutationOf(mutations, name)
      return def && { apply: Boolean(def.apply), online: def.online === true }
    },
    async run(name, args, ops) {
      // The value `apply` resolves with (CRUD mutations return one).
      return applicable(mutations, name).apply(txFrom(ops, collections, engine), args)
    },
  }
}
