import type { Collection } from 'mongodb'

const WRITES = [
  'insertOne',
  'insertMany',
  'updateOne',
  'updateMany',
  'replaceOne',
  'deleteOne',
  'deleteMany',
  'findOneAndUpdate',
  'findOneAndDelete',
  'findOneAndReplace',
  'bulkWrite',
  'drop',
  'rename',
]
// Synchronous in the driver, so they throw; the others reject.
const BULK_OPS = ['initializeOrderedBulkOp', 'initializeUnorderedBulkOp']

export const unpublishedError = (name: string) =>
  new Error(`Sync.Collection(${name}): publish() it on this server before writing`)

/** The driver collection of a collection not published yet: reads pass through, every write is refused. */
export function unpublished(collection: Collection<any>, name: string): Collection<any> {
  const writes: Record<string, (...args: any[]) => unknown> = {}
  for (const method of WRITES) writes[method] = () => Promise.reject(unpublishedError(name))
  for (const method of BULK_OPS) {
    writes[method] = () => {
      throw unpublishedError(name)
    }
  }
  // One bound function per method, so `c.find === c.find` as on the collection itself.
  const bound = new Map<PropertyKey, { fn: Function; bound: Function }>()
  return new Proxy(collection, {
    get(c, key) {
      if (typeof key === 'string' && Object.hasOwn(writes, key)) return writes[key]
      const v = Reflect.get(c, key, c)
      if (typeof v !== 'function') return v
      const hit = bound.get(key)
      if (hit && hit.fn === v) return hit.bound
      const b = v.bind(c)
      bound.set(key, { fn: v, bound: b })
      return b
    },
  })
}
