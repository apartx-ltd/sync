import { isDeepStrictEqual } from 'node:util'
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

/** Docs per write of `updateAsync` with `multi` and of `removeAsync`. */
const BATCH = 1000

// The writes `collection.direct` of matb33:collection-hooks offers.
const DIRECT_WRITES = ['insertAsync', 'updateAsync', 'removeAsync', 'upsertAsync']

const count = (result: any): number => (typeof result === 'number' ? result : (result?.numberAffected ?? 0))

const sameValue = (a: unknown, b: unknown) => (a instanceof Date && b instanceof Date ? a.getTime() === b.getTime() : a === b)

export class Collection<T extends { _id?: string } = any> extends Mongo.Collection<T> {
  readonly def: SyncCollectionDef
  #published: Published<Ctx, any> | undefined
  #tracked: DriverCollection<any> | undefined
  #unpublished: DriverCollection<any> | undefined

  constructor(name: string, options: SyncCollectionOptions = {}) {
    const { scope, indexes, writes, version, ...mongoOptions } = options
    super(name, { defineMutationMethods: false, ...mongoOptions } as any)
    this.def = { name, scope, indexes, writes, version }
    this.#withCollectionHooks()
  }

  /**
   * matb33:collection-hooks extends each collection from the `Mongo.Collection` constructor it wraps. This class
   * extends whichever constructor was there when the package loaded, often Meteor's own, so the instance is
   * extended here when it was not. Either way `direct` writes go through this class's tracked writes, not the
   * untracked ones of `Mongo.Collection.prototype` that collection-hooks binds them to.
   */
  #withCollectionHooks(): void {
    const CollectionHooks = (globalThis as any).Package?.['matb33:collection-hooks']?.CollectionHooks
    if (!CollectionHooks) return
    const self = this as any
    if (!self.direct) CollectionHooks.extendCollectionInstance(this, Collection)
    for (const method of DIRECT_WRITES) {
      if (typeof self.direct[method] !== 'function') continue
      self.direct[method] = (...args: unknown[]) => CollectionHooks.directOp(() => (Collection.prototype as any)[method].apply(this, args))
    }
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
  override async updateAsync(selector: any, modifier: any, options?: any): Promise<any> {
    const hooks = this.hooks
    const opts = options ?? {}
    const sel = (Mongo.Collection as unknown as MeteorCollectionStatics)._rewriteSelector(selector)
    const replacement = !Object.keys(modifier ?? {}).some((k) => k.startsWith('$'))
    if (opts.multi) return this.#updateMulti(sel, modifier, replacement, opts)
    const stamped = replacement ? hooks.replace(modifier) : this.#withoutStampOnInsert(hooks.update(modifier))
    const moves = replacement || hooks.moves(modifier)
    const { upsert: _, ...rest } = opts
    // Up to 5 attempts while other writers keep changing the tracked fields of the doc.
    for (let attempt = 0; attempt < 5; attempt++) {
      const [before] = await this.#project(sel)
      if (!before) {
        if (!opts.upsert) return opts._returnObject ? { numberAffected: 0 } : 0
        return this.#upsertInsert(sel, stamped, replacement, opts)
      }
      // A write that can move the doc only applies while its tracked fields still hold the values read, so
      // the move is logged from the access value and scope the doc really leaves.
      const guard = moves ? this.#guard(before) : { _id: before._id }
      const result = await (super.updateAsync as any)({ $and: [sel, guard] }, stamped, rest)
      if (!(typeof result === 'number' ? result : result?.numberAffected)) {
        if (moves) continue
        return result
      }
      if (moves) {
        await hooks.updated([before], await this.#project({ _id: before._id }))
        return result
      }
      hooks.touched([before])
      return result
    }
    throw new Error(`Sync.Collection(${this.#name()}): the doc kept changing during the write`)
  }

  /**
   * Removes the docs matching the selector in batches of BATCH, logging each removed doc with the access value and
   * scope it had and signalling. Returns the count removed.
   */
  override async removeAsync(selector: any, options?: any): Promise<number> {
    const hooks = this.hooks
    const sel = (Mongo.Collection as unknown as MeteorCollectionStatics)._rewriteSelector(selector)
    const tracked = Object.keys(hooks.projection)
    let total = 0
    // Batches in a row that removed nothing because other writers kept changing their docs.
    let stalled = 0
    for (;;) {
      const docs = await this.#read(sel, hooks.projection, BATCH)
      if (docs.length === 0) return total
      // Only a doc still holding the tracked values read is removed, so its log entry is the one it really leaves;
      // a doc changed meanwhile is read again by the next batch.
      const removed = count(await (super.removeAsync as any)({ $and: [sel, { $or: docs.map((d) => this.#guard(d)) }] }, options))
      total += removed
      let alive = new Map<string, Doc>()
      if (removed < docs.length) {
        alive = new Map((await this.#read({ _id: { $in: docs.map((d) => d._id) } }, hooks.projection)).map((d) => [String(d._id), d]))
      }
      const gone = docs.filter((d) => !alive.has(String(d._id)))
      if (gone.length > 0) await hooks.removed(gone)
      if (gone.length > 0) {
        stalled = 0
        continue
      }
      // Nothing went: unless the docs changed meanwhile, nothing will (a collection-hooks veto), so the run ends.
      const changed = docs.some((d) => tracked.some((f) => !isDeepStrictEqual(alive.get(String(d._id))?.[f], d[f])))
      if (!changed) return total
      if (++stalled === 5) throw new Error(`Sync.Collection(${this.#name()}): the docs kept changing during the removal`)
    }
  }

  /** Not tracked: dropping logs no removal, so clients would keep the docs. */
  override async dropCollectionAsync(): Promise<void> {
    throw new Error(`Sync.Collection(${this.#name()}): dropCollectionAsync is not tracked; use untracked().drop()`)
  }

  /**
   * `multi`: reads the projections of all matching docs once, then writes them in batches of BATCH. A batch that
   * cannot move its docs is written by `_id` and signalled from the projections; one that can is guarded per doc,
   * as a single moving write is, and the docs other writers changed meanwhile are retried.
   */
  async #updateMulti(sel: Record<string, any>, modifier: any, replacement: boolean, opts: any): Promise<any> {
    if (opts.upsert) throw new Error('updateAsync: multi with upsert is not supported')
    // Meteor itself would replace one doc and report success.
    if (replacement) throw new Error('updateAsync: multi with a replacement document is not supported')
    const hooks = this.hooks
    const stamped = hooks.update(modifier)
    const moves = hooks.moves(modifier)
    const { _returnObject, ...write } = opts
    const before = await this.#read(sel, moves ? { ...hooks.projection, [this.#stampField()]: 1 as const } : hooks.projection)
    let total = 0
    for (let i = 0; i < before.length; i += BATCH) {
      const batch = before.slice(i, i + BATCH)
      if (moves) {
        total += await this.#updateMoving(sel, batch, stamped, write)
        continue
      }
      total += count(await (super.updateAsync as any)({ _id: { $in: batch.map((d) => d._id) } }, stamped, write))
      hooks.touched(batch)
    }
    return _returnObject ? { numberAffected: total } : total
  }

  /**
   * One batch of a multi update that can move docs; `batch` holds the tracking projections and `updatedAt`.
   * Each doc is written only while its tracked fields hold the values read, so a move is logged from the access
   * value and scope the doc really leaves. Returns the count written.
   */
  async #updateMoving(sel: Record<string, any>, batch: Doc[], stamped: Record<string, any>, write: any): Promise<number> {
    const hooks = this.hooks
    const field = this.#stampField()
    const stamp = stamped.$set[field]
    const fields = { ...hooks.projection, [field]: 1 as const }
    const tracked = Object.keys(hooks.projection)
    let pending = batch
    let total = 0
    for (let attempt = 0; attempt < 5; attempt++) {
      const written = count(await (super.updateAsync as any)({ $or: pending.map((d) => this.#guard(d)) }, stamped, write))
      total += written
      const after = await this.#read({ _id: { $in: pending.map((d) => d._id) } }, fields)
      if (written === pending.length) {
        await hooks.updated(pending, after)
        return total
      }
      // Only a doc proven unwritten is retried: its `updatedAt` is still the one read, not this write's stamp.
      // Every other doc counts as written and is logged and signalled: a needless signal is harmless, while a
      // second write would apply an `$inc` twice.
      const byId = new Map(after.map((d) => [String(d._id), d]))
      const unwritten = new Map<string, Doc>()
      for (const b of pending) {
        const a = byId.get(String(b._id))
        if (a && sameValue(a[field], b[field]) && !sameValue(a[field], stamp)) unwritten.set(String(b._id), b)
      }
      const done = pending.filter((b) => !unwritten.has(String(b._id)))
      if (done.length > 0) await hooks.updated(done, after.filter((a) => !unwritten.has(String(a._id))))
      if (unwritten.size === 0) return total
      // Read again under the selector: a doc that left it is dropped, and so is one whose tracked fields still hold
      // the guarded values (something other than a move refused it, such as a collection-hooks veto).
      const ids = [...unwritten.values()].map((d) => d._id)
      const fresh = await this.#read({ $and: [sel, { _id: { $in: ids } }] }, fields)
      pending = fresh.filter((f) => tracked.some((k) => !isDeepStrictEqual(f[k], unwritten.get(String(f._id))![k])))
      if (pending.length === 0) return total
    }
    throw new Error(`Sync.Collection(${this.#name()}): the doc kept changing during the write`)
  }

  // Matches the doc only while its `_id` and tracked fields hold the values of `before`.
  #guard(before: Doc): Record<string, unknown> {
    const guard: Record<string, unknown> = {}
    for (const f of Object.keys(this.hooks.projection)) guard[f] = before[f] === undefined ? { $exists: false } : before[f]
    return guard
  }

  // No doc matched the read before the write: insert under a string `_id`, then signal what the write did.
  async #upsertInsert(sel: Record<string, any>, stamped: Record<string, any>, replacement: boolean, options: any): Promise<any> {
    const hooks = this.hooks
    const doc = { ...stamped }
    const fromSelector = typeof sel._id === 'string' ? sel._id : typeof sel._id?.$eq === 'string' ? sel._id.$eq : undefined
    const own = replacement ? doc._id : doc.$setOnInsert?._id
    let id = fromSelector ?? (typeof own === 'string' ? own : undefined)
    if (id === undefined) {
      if (sel._id !== undefined || own !== undefined) throw new SyncError('bad_request', 'upsert needs a string _id')
      id = typeof options.insertedId === 'string' ? options.insertedId : this.#internals()._makeNewID()
    }
    // The insert attempt is pinned to `id`, so it never updates a doc of the selector that appeared meanwhile;
    // the `_id` it carries in the filter is the inserted doc's (Mongo and Meteor both take it from there).
    let filter = sel
    if (fromSelector === undefined) {
      filter = { $and: [sel, { _id: id }] }
      if (replacement) delete doc._id
      else if (own === id) {
        const { _id: _, ...onInsert } = doc.$setOnInsert
        if (Object.keys(onInsert).length > 0) doc.$setOnInsert = onInsert
        else delete doc.$setOnInsert
      }
    }
    const result = await (super.updateAsync as any)(filter, doc, { ...options, _returnObject: true })
    if (result.insertedId !== undefined) {
      const [inserted] = await this.#project({ _id: result.insertedId })
      if (inserted) hooks.inserted(inserted)
    } else if (result.numberAffected) {
      // Only when the caller gave the `_id` and a doc with it appeared between the read and the write: the write
      // updated it. A move this write made to that doc is not logged (it is signalled from after the write).
      hooks.touched(await this.#project({ _id: id }))
    }
    return options._returnObject ? result : result.numberAffected
  }

  // `updatedAt` must not also sit in `$setOnInsert` (a conflict for the driver); the `$set` stamp wins.
  #withoutStampOnInsert(stamped: Record<string, any>): Record<string, any> {
    const field = this.#stampField()
    const onInsert = stamped.$setOnInsert as Record<string, unknown> | undefined
    if (!onInsert || !(field in onInsert)) return { ...stamped }
    const { [field]: _, ...rest } = onInsert
    return { ...stamped, $setOnInsert: rest }
  }

  // The tracking projection of the first doc matching a Meteor selector, read through this collection's `find`.
  #project(selector: Record<string, any>): Promise<Doc[]> {
    return this.#read(selector, this.hooks.projection, 1)
  }

  // Docs matching a Meteor selector with the given fields, read through this collection's `find`.
  #read(selector: Record<string, any>, fields: Record<string, 1>, limit?: number): Promise<Doc[]> {
    return this.find(selector, { fields, limit, transform: null } as any).fetchAsync() as Promise<Doc[]>
  }

  // The field the published collection stamps on each write.
  #stampField(): string {
    return this.#published!.source.options.updatedAt
  }

  #internals(): MeteorCollectionInternals {
    return this as unknown as MeteorCollectionInternals
  }

  #name(): string {
    return (this as unknown as MeteorCollectionInternals)._name
  }
}
