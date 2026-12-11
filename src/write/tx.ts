import type Dexie from 'dexie'
import type { CollectionDef, MutationTx, TxCollection } from '../define'
import { SyncError, type Doc } from '../protocol'
import type { QueryEngine, Selector, SortSpec } from '../query/engine'

export type Touched = { collection: string; id: string }

function clone<T>(value: T): T {
  try {
    return structuredClone(value)
  } catch (error) {
    throw new SyncError('bad_request', `Document cannot be stored: ${(error as Error).message}`)
  }
}

/** Decides whether `flush` writes a buffered doc; may only await Dexie reads. */
export type Keep = (collection: string, id: string) => boolean | Promise<boolean>

/**
 * A mutation's view of the local tables: reads see the table plus the writes buffered so far, writes
 * stay in the buffer until `flush`, which writes only the docs `keep` accepts (all without it). Must be
 * created and flushed inside an open `rw` Dexie transaction that covers every table.
 */
export function createTx(
  db: Dexie,
  defs: CollectionDef[],
  engine: QueryEngine,
): { tx: MutationTx; flush(keep?: Keep): Promise<Touched[]> } {
  /** collection → id → buffered doc, `null` for a removal. */
  const buffer = new Map<string, Map<string, Doc | null>>()
  const touched: Touched[] = []

  function buffered(collection: string): Map<string, Doc | null> {
    let docs = buffer.get(collection)
    if (!docs) buffer.set(collection, (docs = new Map()))
    return docs
  }

  function write(collection: string, id: string, doc: Doc | null): void {
    const docs = buffered(collection)
    if (!docs.has(id)) touched.push({ collection, id })
    docs.set(id, doc)
  }

  /** The current doc, not cloned. */
  async function current(collection: string, id: string): Promise<Doc | undefined> {
    const docs = buffered(collection)
    if (docs.has(id)) return docs.get(id) ?? undefined
    return db.table(collection).get(id)
  }

  async function select(
    collection: string,
    selector: Selector,
    options: { sort?: SortSpec; limit?: number; skip?: number },
  ): Promise<Doc[]> {
    const matches = engine.matcher(selector)
    const docs = buffered(collection)
    const fromTable: Doc[] = await db
      .table(collection)
      .filter((doc: Doc) => !docs.has(doc._id) && matches(doc))
      .toArray()
    for (const doc of docs.values()) if (doc && matches(doc)) fromTable.push(doc)
    let result = fromTable
    if (options.sort) result = result.sort(engine.sorter(options.sort))
    const skip = options.skip ?? 0
    result = result.slice(skip, options.limit === undefined ? undefined : skip + options.limit)
    return result.map((doc) => structuredClone(doc))
  }

  function collectionTx(collection: string): TxCollection {
    return {
      async findOneAsync(selectorOrId) {
        if (typeof selectorOrId === 'string') {
          const doc = await current(collection, selectorOrId)
          return doc && structuredClone(doc)
        }
        return (await select(collection, selectorOrId ?? {}, { limit: 1 }))[0]
      },
      find(selector = {}, options = {}) {
        return { fetchAsync: () => select(collection, selector, options) }
      },
      async insertAsync(doc) {
        if (typeof doc?._id !== 'string' || doc._id === '') {
          throw new SyncError('bad_request', `Insert into "${collection}" needs a string _id`)
        }
        if (await current(collection, doc._id)) {
          throw new SyncError('bad_request', `Duplicate _id "${doc._id}" in "${collection}"`)
        }
        write(collection, doc._id, clone(doc))
        return doc._id
      },
      async updateAsync(id, modifier) {
        const doc = await current(collection, id)
        if (!doc) return 0
        const next = engine.modify(doc, modifier)
        if (next._id !== id) throw new SyncError('bad_request', `An update may not change _id in "${collection}"`)
        write(collection, id, clone(next))
        return 1
      },
      async removeAsync(id) {
        if (!(await current(collection, id))) return 0
        write(collection, id, null)
        return 1
      },
    }
  }

  const tx: MutationTx = Object.create(null)
  for (const def of defs) tx[def.name] = collectionTx(def.name)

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

  return { tx, flush }
}
