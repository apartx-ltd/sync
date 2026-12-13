import { Mongo, MongoInternals } from 'meteor/mongo'
import { trackedCollection } from '@apartx/sync/server-mongo'
import type { PublishRules, Published, WriteHooks } from '@apartx/sync/server-mongo'
import { SyncError } from '@apartx/sync/server'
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
  _makeNewID(): string
}

interface MeteorCollectionStatics {
  /** Meteor's selector normalization: an id becomes `{ _id }`, a falsy selector one that matches nothing. */
  _rewriteSelector(selector: unknown): Record<string, any>
}

type Doc = Record<string, any> & { _id: string }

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

  /** Stamps `updatedAt` and signals the doc's access value; the `_id` must be a string (Meteor's when absent). */
  override async insertAsync(doc: any, options?: any): Promise<string> {
    const hooks = this.hooks
    const stamped = hooks.insert({ ...doc, _id: doc?._id ?? this.#internals()._makeNewID() })
    const id = await (super.insertAsync as any)(stamped, options)
    hooks.inserted(stamped)
    return id
  }

  /**
   * Updates or replaces one doc, stamping `updatedAt`, logging moves out of an access value or scope and
   * signalling; with `upsert`, an inserted doc gets a string `_id` (the selector's, the inserted doc's, or Meteor's).
   * Returns what `Mongo.Collection#updateAsync` returns. `upsertAsync` is the native one, which calls this.
   */
  override async updateAsync(selector: any, modifier: any, options: any = {}): Promise<any> {
    const hooks = this.hooks
    if (options.multi) throw new Error('not implemented')
    const sel = (Mongo.Collection as unknown as MeteorCollectionStatics)._rewriteSelector(selector)
    const replacement = !Object.keys(modifier ?? {}).some((k) => k.startsWith('$'))
    const stamped = replacement ? hooks.replace(modifier) : hooks.update(modifier)
    const [before] = await this.#project(sel)
    if (!before) {
      if (!options.upsert) return options._returnObject ? { numberAffected: 0 } : 0
      return this.#upsertInsert(sel, stamped, replacement, options)
    }
    const { upsert: _, ...rest } = options
    const result = await (super.updateAsync as any)({ $and: [sel, { _id: before._id }] }, stamped, rest)
    if (!(typeof result === 'number' ? result : result?.numberAffected)) return result
    if (replacement || hooks.moves(modifier)) {
      await hooks.updated([before], await this.#project({ _id: before._id }))
      return result
    }
    hooks.touched([before])
    return result
  }

  // No doc matched the read before the write: insert under a string `_id`, then signal what the write did.
  async #upsertInsert(sel: Record<string, any>, stamped: Record<string, any>, replacement: boolean, options: any): Promise<any> {
    const hooks = this.hooks
    const doc = replacement ? { ...stamped } : this.#withoutStampOnInsert(stamped)
    const own = replacement ? doc._id : doc.$setOnInsert?._id
    if (typeof sel._id !== 'string' && typeof own !== 'string') {
      if (sel._id !== undefined || own !== undefined) throw new SyncError('bad_request', 'upsert needs a string _id')
      const id = typeof options.insertedId === 'string' ? options.insertedId : this.#internals()._makeNewID()
      if (replacement) doc._id = id
      else doc.$setOnInsert = { ...doc.$setOnInsert, _id: id }
    }
    const result = await (super.updateAsync as any)(sel, doc, { ...options, _returnObject: true })
    if (result.insertedId !== undefined) {
      const [inserted] = await this.#project({ _id: result.insertedId })
      if (inserted) hooks.inserted(inserted)
    } else if (result.numberAffected) {
      // The doc appeared between the read and the write, and the write updated it.
      hooks.touched(await this.#project(sel))
    }
    return options._returnObject ? result : result.numberAffected
  }

  // `updatedAt` must not also sit in `$setOnInsert` (a conflict for the driver); the `$set` stamp wins.
  #withoutStampOnInsert(stamped: Record<string, any>): Record<string, any> {
    const field = this.#published!.source.options.updatedAt
    const onInsert = stamped.$setOnInsert as Record<string, unknown> | undefined
    if (!onInsert || !(field in onInsert)) return { ...stamped }
    const { [field]: _, ...rest } = onInsert
    return { ...stamped, $setOnInsert: rest }
  }

  // The tracking projection of the first doc matching a Meteor selector, read through this collection's `find`.
  #project(selector: Record<string, any>): Promise<Doc[]> {
    return this.find(selector, { fields: this.hooks.projection, limit: 1, transform: null } as any).fetchAsync() as Promise<Doc[]>
  }

  #internals(): MeteorCollectionInternals {
    return this as unknown as MeteorCollectionInternals
  }

  #name(): string {
    return (this as unknown as MeteorCollectionInternals)._name
  }
}
