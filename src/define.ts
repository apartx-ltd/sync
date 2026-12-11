import { SyncError, type Doc } from './protocol'

/** A Mongo-style index spec: `{ a: 1 }` or a compound `{ a: 1, b: 1 }`. */
export type IndexSpec = Record<string, 1>

export interface CollectionDef<T extends Doc = Doc> {
  name: string
  indexes?: IndexSpec[]
  /** Marks a collection whose streams are split by scope. */
  scope?: true
  /** Bump to drop the local copy and refetch everything. Defaults to 1. */
  version?: number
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
  if (def.writes === 'crud') {
    throw new SyncError('not_available', 'writes: "crud" is not available until the write path lands')
  }
  return def
}
