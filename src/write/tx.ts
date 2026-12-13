import type Dexie from 'dexie'
import type { CollectionDef, MutationTx, TxCollection } from '../define'
import { SyncError, type Doc } from '../protocol'
import type { QueryEngine, Selector, SortSpec } from '../query/engine'

export type Touched = { collection: string; id: string }

/** A copy of a doc to store; an uncloneable doc fails with `bad_request`. */
export function storable<T>(value: T): T {
  try {
    return structuredClone(value)
  } catch (error) {
    throw new SyncError('bad_request', `Document cannot be stored: ${(error as Error).message}`)
  }
}

/** Decides whether `flush` writes a buffered doc; may only await Dexie reads. */
export type Keep = (collection: string, id: string) => boolean | Promise<boolean>

/** The primitive reads and writes of one mutation inside the open rw transaction. Docs are clones. */
export interface TxOps {
  get(collection: string, id: string): Promise<Doc | undefined>
  /** Every doc of the collection as the mutation sees it: the table with the buffered writes applied. */
  all(collection: string): Promise<Doc[]>
  /**
   * Optional: the docs of `all` that `match` accepts, in the same order, without holding the others in
   * memory. Without it `txFrom` filters `all`.
   */
  select?(collection: string, match: (doc: Doc) => boolean): Promise<Doc[]>
  /** Buffers a write; `doc` must be storable and carry the string `_id` it is written under. */
  put(collection: string, doc: Doc): Promise<void>
  remove(collection: string, id: string): Promise<void>
}

/**
 * The buffer of one mutation: `ops` read the table plus the writes buffered so far, and buffer writes
 * until `flush`, which writes only the docs `keep` accepts (all without it), saving the server version
 * of each in `_base` once. Must be created and flushed inside an open `rw` Dexie transaction that covers
 * every table. Unknown collection → `unknown_collection`.
 */
export function createTxBuffer(db: Dexie, defs: CollectionDef[]): { ops: TxOps; flush(keep?: Keep): Promise<Touched[]> } {
  const known = new Set(defs.map((def) => def.name))
  /** collection → id → buffered doc, `null` for a removal. */
  const buffer = new Map<string, Map<string, Doc | null>>()
  const touched: Touched[] = []

  function buffered(collection: string): Map<string, Doc | null> {
    if (!known.has(collection)) throw new SyncError('unknown_collection', `unknown collection: ${collection}`)
    let docs = buffer.get(collection)
    if (!docs) buffer.set(collection, (docs = new Map()))
    return docs
  }

  function write(collection: string, id: string, doc: Doc | null): void {
    const docs = buffered(collection)
    if (!docs.has(id)) touched.push({ collection, id })
    docs.set(id, doc)
  }

  /** The table with the buffered writes applied, only the docs `match` accepts: a filter cursor, not the whole table. */
  async function select(collection: string, match: (doc: Doc) => boolean): Promise<Doc[]> {
    const docs = buffered(collection)
    // Rows read from IndexedDB are fresh copies; buffered docs are cloned and come last.
    const result: Doc[] = await db
      .table(collection)
      .filter((doc: Doc) => !docs.has(doc._id) && match(doc))
      .toArray()
    for (const doc of docs.values()) if (doc && match(doc)) result.push(structuredClone(doc))
    return result
  }

  const ops: TxOps = {
    async get(collection, id) {
      const docs = buffered(collection)
      const doc: Doc | undefined = docs.has(id) ? (docs.get(id) ?? undefined) : await db.table(collection).get(id)
      return doc && structuredClone(doc)
    },
    all: (collection) => select(collection, () => true),
    select: (collection, match) => select(collection, match),
    async put(collection, doc) {
      buffered(collection)
      if (typeof doc?._id !== 'string' || doc._id === '') {
        throw new SyncError('bad_request', `A write to "${collection}" needs a string _id`)
      }
      write(collection, doc._id, storable(doc))
    },
    async remove(collection, id) {
      write(collection, id, null)
    },
  }

  async function flush(keep?: Keep): Promise<Touched[]> {
    const flushed: Touched[] = []
    for (const { collection, id } of touched) {
      if (keep && !(await keep(collection, id))) continue
      flushed.push({ collection, id })
      const table = db.table(collection)
      const base = db.table('_base')
      if (!(await base.get([collection, id]))) {
        await base.put({ collection, id, doc: (await table.get(id)) ?? null })
      }
      const doc = buffer.get(collection)?.get(id) ?? null
      if (doc) await table.put(doc)
      else await table.delete(id)
    }
    return flushed
  }

  return { ops, flush }
}

/** The `tx` a mutation's `apply` gets, over `ops`: selectors, sort, skip, limit and modifiers by `engine`. */
export function txFrom(ops: TxOps, collections: string[], engine: QueryEngine): MutationTx {
  async function select(
    collection: string,
    selector: Selector,
    options: { sort?: SortSpec; limit?: number; skip?: number },
  ): Promise<Doc[]> {
    const match = engine.matcher(selector)
    let result = ops.select ? await ops.select(collection, match) : (await ops.all(collection)).filter(match)
    if (options.sort) result = result.sort(engine.sorter(options.sort))
    const skip = options.skip ?? 0
    return result.slice(skip, options.limit === undefined ? undefined : skip + options.limit)
  }

  function collectionTx(collection: string): TxCollection {
    return {
      async findOneAsync(selectorOrId) {
        if (typeof selectorOrId === 'string') return ops.get(collection, selectorOrId)
        return (await select(collection, selectorOrId ?? {}, { limit: 1 }))[0]
      },
      find(selector = {}, options = {}) {
        return { fetchAsync: () => select(collection, selector, options) }
      },
      async insertAsync(doc) {
        if (typeof doc?._id !== 'string' || doc._id === '') {
          throw new SyncError('bad_request', `Insert into "${collection}" needs a string _id`)
        }
        if (await ops.get(collection, doc._id)) {
          throw new SyncError('bad_request', `Duplicate _id "${doc._id}" in "${collection}"`)
        }
        await ops.put(collection, doc)
        return doc._id
      },
      async updateAsync(id, modifier) {
        const doc = await ops.get(collection, id)
        if (!doc) return 0
        const next = engine.modify(doc, modifier)
        if (next._id !== id) throw new SyncError('bad_request', `An update may not change _id in "${collection}"`)
        await ops.put(collection, next)
        return 1
      },
      async removeAsync(id) {
        if (!(await ops.get(collection, id))) return 0
        await ops.remove(collection, id)
        return 1
      },
    }
  }

  const tx: MutationTx = Object.create(null)
  for (const name of collections) tx[name] = collectionTx(name)
  return tx
}
