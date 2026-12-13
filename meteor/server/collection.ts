import { Mongo, MongoInternals } from 'meteor/mongo'
import { trackedCollection } from '@apartx/sync/server-mongo'
import type { PublishRules, Published, WriteHooks } from '@apartx/sync/server-mongo'
import type { Collection as DriverCollection } from 'mongodb'
import { register, server } from './state'
import type { Ctx } from './state'
import { unpublished, unpublishedError } from './unpublished'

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

// The driver collection as the installed @types/meteor sees it (its own copy of the driver's types).
type MeteorRaw = ReturnType<Mongo.Collection<any>['rawCollection']>

// Private members of Mongo.Collection that the package relies on.
interface MeteorCollectionInternals {
  _name: string
  _driver: unknown
}

export class Collection<T extends { _id?: string } = any> extends Mongo.Collection<T> {
  readonly def: SyncCollectionDef
  #published: Published<Ctx, any> | undefined
  #tracked: DriverCollection<any> | undefined
  #unpublished: DriverCollection<any> | undefined

  constructor(name: string, options: SyncCollectionOptions = {}) {
    const { scope, indexes, writes, version, ...mongoOptions } = options
    super(name, { defineMutationMethods: false, ...mongoOptions } as any)
    this.def = { name, scope, indexes, writes, version }
  }

  /** Registers the collection with the sync server of this process; returns the collection. */
  publish(rules: Omit<PublishRules<Ctx, any>, 'collection'>): this {
    const name = this.#name()
    if (this.#published) throw new Error(`Sync.Collection(${name}): already published`)
    if ((this as unknown as MeteorCollectionInternals)._driver !== MongoInternals.defaultRemoteCollectionDriver()) {
      throw new Error(`Sync.Collection(${name}): publish() needs a collection of the local database`)
    }
    const published = server().publish({ name, scope: this.def.scope }, rules)
    this.#published = published
    register(name, published)
    return this
  }

  get published(): Published<Ctx, any> | undefined {
    return this.#published
  }

  /** The write rules of the published collection, for an application's own write layer. */
  get hooks(): WriteHooks {
    if (!this.#published) throw unpublishedError(this.#name())
    return this.#published.hooks
  }

  /** The driver collection; its writes are not tracked. */
  untracked(): MeteorRaw {
    return super.rawCollection()
  }

  /** The driver collection with tracked writes once published; before that its writes are refused. */
  rawCollection(): MeteorRaw {
    const published = this.#published
    if (!published) {
      return (this.#unpublished ??= unpublished(this.untracked() as unknown as DriverCollection<any>, this.#name())) as unknown as MeteorRaw
    }
    const name = this.#name()
    return (this.#tracked ??= trackedCollection(published.source, {
      signal: (keys) => server().changed(name, keys),
    })) as unknown as MeteorRaw
  }

  #name(): string {
    return (this as unknown as MeteorCollectionInternals)._name
  }
}
