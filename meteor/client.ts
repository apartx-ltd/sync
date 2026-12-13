import { Mongo } from 'meteor/mongo'

export interface SyncCollectionOptions {
  scope?: boolean
  indexes?: Record<string, 1 | -1>[]
  writes?: unknown
  version?: unknown
  [option: string]: unknown
}

export interface SyncCollectionDef {
  name: string
  scope?: SyncCollectionOptions['scope']
  indexes?: SyncCollectionOptions['indexes']
  writes?: SyncCollectionOptions['writes']
  version?: SyncCollectionOptions['version']
}

export class Collection<T extends { _id?: string } = any> extends Mongo.Collection<T> {
  readonly def: SyncCollectionDef

  constructor(name: string, options: SyncCollectionOptions = {}) {
    const { scope, indexes, writes, version, ...mongoOptions } = options
    super(name, { defineMutationMethods: false, ...mongoOptions } as any)
    this.def = { name, scope, indexes, writes, version }
  }
}

export const Sync = { Collection }
