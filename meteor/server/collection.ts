import { isDeepStrictEqual } from 'node:util'
import { Meteor } from 'meteor/meteor'
import { Mongo, MongoInternals } from 'meteor/mongo'
import { settleAll, trackedCollection } from '@apartx/sync/server-mongo'
import type { PublishRules, Published, WriteHooks, WriteTicket } from '@apartx/sync/server-mongo'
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

/** Doc writes of a multi update running side by side, as `tracked().updateMany` runs them. */
const WIDTH = 16

/** Writes of one doc before giving up with `retry` while other writers keep changing it. */
const ATTEMPTS = 20

/** A stamp for checking a doc or modifier before taking a change number; the result is discarded. */
const PROBE = { n: 0 }

const DUPLICATE_KEY = 11000

/** An upsert's insert found a doc of the selector that appeared since the read: write it as an update. */
const AGAIN = Symbol('again')

// The driver writes Meteor's write methods call, by the position of their options argument; each gets the time
// bound of the change numbers.
const DRIVER_WRITES: Record<string, number> = { insertOne: 1, deleteMany: 1, updateOne: 2, updateMany: 2, replaceOne: 2 }

// Meteor's driver-level writes of a collection (`Mongo.Collection#_collection`).
const METEOR_WRITES = ['insertAsync', 'updateAsync', 'removeAsync'] as const

/**
 * The driver collection with `maxTimeMS: capMs` in the options of each write of DRIVER_WRITES. Meteor passes no
 * time limit of its own (it drops the caller's), so the bound is the cap itself.
 */
function timed<C extends object>(collection: C, capMs: number): C {
  return new Proxy(collection, {
    get(target, key) {
      const value = Reflect.get(target, key)
      if (typeof value !== 'function') return value
      const at = typeof key === 'string' && Object.hasOwn(DRIVER_WRITES, key) ? DRIVER_WRITES[key] : undefined
      if (at === undefined) return value.bind(target)
      return (...args: unknown[]) => {
        args[at] = { ...(args[at] as object | undefined), maxTimeMS: capMs }
        return value.apply(target, args)
      }
    },
  })
}

// The writes `collection.direct` of matb33:collection-hooks offers.
const DIRECT_WRITES = ['insertAsync', 'updateAsync', 'removeAsync', 'upsertAsync']

// The writes whose collection-hooks run around the tracked write (`upsertAsync` collection-hooks wraps on the
// instance itself, around the native one, which calls `updateAsync`).
const HOOKED_WRITES = ['insert', 'update', 'remove']

const count = (result: any): number => (typeof result === 'number' ? result : (result?.numberAffected ?? 0))

// The CollectionHooks object of matb33:collection-hooks, when the app has the package.
const collectionHooks = (): any => (globalThis as any).Package?.['matb33:collection-hooks']?.CollectionHooks

/**
 * matb33:collection-hooks wraps the driver-level writes under `Mongo.Collection`'s, so its hooks would run
 * inside the tracked write: a `before.update` that changes the modifier would move docs the write took for
 * non-moving. Here its hooks run around the tracked writes instead, and the tracked writes run in its direct
 * mode, which bypasses the inner wrappers (and `before.find` hooks on the tracking reads). `direct` writes go
 * through the tracked writes, not the untracked ones of `Mongo.Collection.prototype`. The tracked writes are the
 * instance's prototype's, so a subclass's overrides are honoured. Idempotent: it runs after every extension of
 * collection-hooks (which rebinds `direct`).
 */
function withCollectionHooks(collection: Collection): void {
  const CollectionHooks = collectionHooks()
  const self = collection as any
  if (!CollectionHooks || !self.direct) return
  const proto = Object.getPrototypeOf(collection)
  for (const method of DIRECT_WRITES) {
    if (typeof self.direct[method] !== 'function') continue
    self.direct[method] = (...args: unknown[]) => CollectionHooks.directOp(() => proto[method].apply(collection, args))
  }
  const transform = (doc: unknown) => (d: unknown) => (typeof self._transform === 'function' ? self._transform(d || doc) : d || doc)
  for (const method of HOOKED_WRITES) {
    const tracked = proto[`${method}Async`]
    self[`${method}Async`] = (...args: unknown[]) => {
      if (CollectionHooks.directEnv.get() === true) return tracked.apply(collection, args)
      const hooks = self._hooks?.[method] ?? {}
      return CollectionHooks.getWrapper(method).call(collection, CollectionHooks.getUserId(), tracked, collection, hooks, transform, args, false)
    }
  }
}

export class Collection<T extends { _id?: string } = any> extends Mongo.Collection<T> {
  readonly def: SyncCollectionDef
  #published: Published<Ctx, any> | undefined
  #tracked: DriverCollection<any> | undefined
  #unpublished: DriverCollection<any> | undefined
  // The CollectionHooks object of matb33:collection-hooks, when the app has the package.
  #collectionHooks: any

  constructor(name: string, options: SyncCollectionOptions = {}) {
    const { scope, indexes, writes, version, ...mongoOptions } = options
    super(name, { defineMutationMethods: false, ...mongoOptions } as any)
    this.def = { name, scope, indexes, writes, version }
    this.#collectionHooks = collectionHooks()
    // collection-hooks extended the instance inside `super` when its lai:collection-extensions extension ran first
    // (the usual case); otherwise the package's own extension (registered below) binds it once it has.
    if ((this as any).direct) withCollectionHooks(this)
  }

  // Runs a tracked write in collection-hooks' direct mode, so the hooks it wraps below this class stay out of it.
  #direct<R>(write: () => Promise<R>): Promise<R> {
    return this.#collectionHooks ? this.#collectionHooks.directOp(write) : write()
  }

  /** Registers the collection with the sync server of this process; returns the collection. */
  publish(rules: Omit<PublishRules<Ctx, any>, 'collection'>): this {
    const name = this.#name()
    if (this.#published) throw new Error(`Sync.Collection(${name}): already published`)
    if ((this as unknown as MeteorCollectionInternals)._driver !== MongoInternals.defaultRemoteCollectionDriver()) {
      throw new Error(`Sync.Collection(${name}): publish() needs a collection of the local database`)
    }
    // allow/deny and insecure write through `_collection`, around the tracked writes.
    if ((this as any)._prefix || (Meteor as any).server?.method_handlers?.[`/${name}/insertAsync`]) {
      throw new Error(`Sync.Collection(${name}): publish() needs defineMutationMethods: false`)
    }
    const published = server().publish({ name, scope: this.def.scope }, rules)
    this.#published = published
    this.#boundWrites(published.source.options.numbers.writeTimeoutMs)
    register(name, published)
    return this
  }

  /**
   * Rebinds Meteor's driver-level writes of this collection (`_collection`) to a view of the connection whose
   * driver writes carry `maxTimeMS: capMs`: a doc write must end before its change number can be reaped, and
   * Meteor drops a caller's time limit. Everything else of the write (session, write fence, refresh) runs as
   * Meteor runs it. collection-hooks' wrappers of these methods go with them; the tracked writes bypass those in
   * direct mode anyway and run the hooks around themselves (see `withCollectionHooks`).
   */
  #boundWrites(capMs: number): void {
    const mongo = MongoInternals.defaultRemoteCollectionDriver().mongo as unknown as Record<string, any>
    const connection = Object.create(mongo, {
      rawCollection: { value: (collectionName: string) => timed(mongo.rawCollection(collectionName), capMs) },
    })
    const driver = (this as unknown as { _collection: Record<string, unknown> })._collection
    const name = this.#name()
    for (const method of METEOR_WRITES) driver[method] = mongo[method].bind(connection, name)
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
  override insertAsync(doc: any, options?: any): Promise<string> {
    return this.#direct(() => this.#insert(doc, options))
  }

  async #insert(doc: any, options?: any): Promise<string> {
    const hooks = this.hooks
    const withId = { ...doc, _id: doc?._id ?? this.#internals()._makeNewID() }
    hooks.insert(withId, PROBE)
    const ticket = await hooks.begin()
    try {
      const stamped = hooks.insert(withId, ticket)
      ticket.assertAlive([stamped._id])
      const id = await (super.insertAsync as any)(stamped, options)
      hooks.inserted(stamped)
      return id
    } finally {
      await ticket.release()
    }
  }

  /**
   * Updates or replaces one doc, stamping `updatedAt` and the change number, logging a possible move out of an
   * access value or scope before the write and signalling; with `upsert`, an inserted doc gets a string `_id` (the
   * selector's, the inserted doc's, or Meteor's). Returns what `Mongo.Collection#updateAsync` returns. `upsertAsync`
   * is the native one, which calls this.
   */
  override updateAsync(selector: any, modifier: any, options?: any): Promise<any> {
    return this.#direct(() => this.#update(selector, modifier, options))
  }

  async #update(selector: any, modifier: any, options?: any): Promise<any> {
    const hooks = this.hooks
    const opts = options ?? {}
    const sel = (Mongo.Collection as unknown as MeteorCollectionStatics)._rewriteSelector(selector)
    const replacement = !Object.keys(modifier ?? {}).some((k) => k.startsWith('$'))
    if (opts.multi) return this.#updateMulti(sel, modifier, replacement, opts)
    // A replacement is tagged under the `_id` of the doc it replaces (a rule on `_id` included); an update decides by
    // the doc read whether it hides it (a doc tagged under other rules is tagged anew).
    const stamp = (t: { n: number }, before?: Doc, id?: string) =>
      replacement ? hooks.replace(modifier, t, { id: before?._id ?? id }) : hooks.update(modifier, t, before)
    stamp(PROBE)
    const { upsert: _, ...rest } = opts
    const ticket = await hooks.begin()
    try {
      for (let attempt = 0; attempt < ATTEMPTS; attempt++) {
        const [before] = await this.#project(sel)
        if (!before) {
          if (!opts.upsert) return opts._returnObject ? { numberAffected: 0 } : 0
          const inserted = await this.#upsertInsert(sel, modifier, (id) => stamp(ticket, undefined, id), replacement, opts, ticket)
          // A doc of the selector appeared since the read: it is written as an update, from a read of it.
          if (inserted === AGAIN) continue
          return inserted
        }
        const moves = replacement || hooks.moves(modifier, before)
        await ticket.ahead([before])
        if (moves) await hooks.leaving([before], ticket)
        ticket.assertAlive([before._id])
        // Applies only while the doc holds the number and tracked fields read (its rules version included);
        // otherwise (changed, or gone from the selector) it reads again.
        const result = await (super.updateAsync as any)({ $and: [sel, this.#guard(before)] }, stamp(ticket, before), rest)
        if (!count(result)) continue
        if (moves) {
          // A write that can change the doc's tags, or met a doc tagged under other rules, hid it: it is tagged
          // before the number goes. Should that fail, the doc stays hidden and the tags it left are signalled (its
          // departure is in the log already).
          if (!replacement && hooks.retags(modifier, before)) {
            try {
              await hooks.settleTags(before._id, ticket)
            } catch (e) {
              hooks.removed([before])
              throw e
            }
          }
          const after = await this.#after(before)
          if (after) hooks.updated([before], [after])
          return result
        }
        hooks.touched([before])
        return result
      }
      throw new SyncError('retry', `Sync.Collection(${this.#name()}): the doc kept changing during the write`)
    } finally {
      await ticket.release()
    }
  }

  /**
   * Removes the docs matching the selector in batches of BATCH, each under one change number: logs every doc of
   * the batch with the access value and scope it had, then removes those still holding the values read, and
   * signals. Returns the count removed.
   */
  override removeAsync(selector: any, options?: any): Promise<number> {
    return this.#direct(() => this.#remove(selector, options))
  }

  async #remove(selector: any, options?: any): Promise<number> {
    const hooks = this.hooks
    const sel = (Mongo.Collection as unknown as MeteorCollectionStatics)._rewriteSelector(selector)
    const tracked = Object.keys(hooks.projection)
    let total = 0
    // Batches in a row that removed nothing while other writers kept changing their docs.
    let stalled = 0
    for (;;) {
      const docs = await this.#read(sel, hooks.projection, BATCH)
      if (docs.length === 0) return total
      const ids = docs.map((d) => d._id)
      const ticket = await hooks.begin()
      let removed: number
      try {
        await ticket.ahead(docs)
        // Logged before the removal; an entry for a doc that then stays is harmless (a read checks the doc again).
        await hooks.leaving(docs, ticket)
        ticket.assertAlive(ids)
        // Only a doc still holding the number and tracked values read is removed, so its log entry is the one it
        // really leaves; a doc changed meanwhile is read again by the next batch.
        removed = count(await (super.removeAsync as any)({ $and: [sel, { $or: docs.map((d) => this.#guard(d)) }] }, options))
      } finally {
        await ticket.release()
      }
      total += removed
      let alive = new Set<string>()
      if (removed < docs.length) {
        try {
          alive = new Set((await this.#read({ _id: { $in: ids } }, { _id: 1 })).map((d) => String(d._id)))
        } catch (e) {
          // Some docs went and which is unknown: signal them all.
          if (removed > 0) hooks.removed(docs)
          throw e
        }
      }
      const gone = docs.filter((d) => !alive.has(String(d._id)))
      if (gone.length > 0) {
        hooks.removed(gone)
        stalled = 0
        continue
      }
      // Nothing went. Docs that left the selector are out of the way: the next batch reads the rest. Docs still
      // matching with the values read could not be removed and never will be, so the run ends.
      const matching = await this.#read({ $and: [sel, { _id: { $in: ids } }] }, hooks.projection)
      const read = new Map(docs.map((d) => [String(d._id), d]))
      const unchanged = matching.filter((m) => tracked.every((f) => isDeepStrictEqual(m[f], read.get(String(m._id))![f])))
      if (unchanged.length > 0) return total
      if (matching.length > 0 && ++stalled === 5) throw new Error(`Sync.Collection(${this.#name()}): the docs kept changing during the removal`)
    }
  }

  /** Not tracked: dropping logs no removal, so clients would keep the docs. */
  override async dropCollectionAsync(): Promise<void> {
    throw new Error(`Sync.Collection(${this.#name()}): dropCollectionAsync is not tracked; use untracked().drop()`)
  }

  /**
   * `multi`: reads the projections of all matching docs once (a doc still matching after its write must not come
   * round again), then updates them in batches of BATCH, each under one change number (see #updateBatch). Docs that
   * start matching meanwhile are not chased.
   */
  async #updateMulti(sel: Record<string, any>, modifier: any, replacement: boolean, opts: any): Promise<any> {
    if (opts.upsert) throw new Error('updateAsync: multi with upsert is not supported')
    // Meteor itself would replace one doc and report success.
    if (replacement) throw new Error('updateAsync: multi with a replacement document is not supported')
    const hooks = this.hooks
    hooks.update(modifier, PROBE)
    const { _returnObject, multi: _, ...one } = opts
    const before = await this.#read(sel, hooks.projection)
    let total = 0
    for (let i = 0; i < before.length; i += BATCH) total += await this.#updateBatch(sel, before.slice(i, i + BATCH), modifier, one)
    return _returnObject ? { numberAffected: total } : total
  }

  /**
   * One batch of a multi update under one change number. Each pass: `ahead` over the docs, the departure of every
   * doc logged that the modifier can move or that was tagged under other rules, then every doc written on its own
   * guard (the number and tracked fields read), side by side. The docs whose guard missed are read again under the
   * selector and written in another pass, so a non-idempotent modifier applies once per doc; a doc that left the
   * selector is dropped. ATTEMPTS passes, then `retry`. Signals each pass's docs; returns the count written.
   */
  async #updateBatch(sel: Record<string, any>, read: Doc[], modifier: any, write: any): Promise<number> {
    const hooks = this.hooks
    const ticket = await hooks.begin()
    let total = 0
    try {
      let docs = read
      for (let pass = 0; docs.length > 0; pass++) {
        if (pass === ATTEMPTS) throw new SyncError('retry', `Sync.Collection(${this.#name()}): the doc kept changing during the write`)
        await ticket.ahead(docs)
        const moving = docs.filter((d) => hooks.moves(modifier, d))
        if (moving.length > 0) await hooks.leaving(moving, ticket)
        ticket.assertAlive()
        // WIDTH writes side by side; every started write settles before the number is released, a failed one
        // included. Liveness is checked right before each write, so a pause mid-pass starts no write under a
        // reaped number. Each doc's modifier hides it when it was tagged under other rules.
        const results = await settleAll(docs, WIDTH, (d) => {
          ticket.assertAlive([d._id])
          return (super.updateAsync as any)({ $and: [sel, this.#guard(d)] }, hooks.update(modifier, ticket, d), write)
        })
        const written = docs.filter((_, k) => results[k]?.status === 'fulfilled' && count((results[k] as PromiseFulfilledResult<unknown>).value) > 0)
        total += written.length
        let failure = results.find((r): r is PromiseRejectedResult => r?.status === 'rejected')
        // Docs written hidden are tagged before the number goes: each one, a failed doc stays hidden and its error
        // is thrown after the others are tagged and signalled.
        for (const d of written) {
          if (!hooks.retags(modifier, d)) continue
          try {
            await hooks.settleTags(d._id, ticket)
          } catch (e) {
            failure ??= { status: 'rejected', reason: e }
          }
        }
        if (written.length > 0) await this.#signalWritten(written, written.some((d) => hooks.moves(modifier, d)))
        if (failure) throw failure.reason
        const missed = docs.filter((_, k) => !count((results[k] as PromiseFulfilledResult<unknown>).value))
        if (missed.length === 0) break
        docs = await this.#read({ $and: [sel, { _id: { $in: missed.map((d) => d._id) } }] }, hooks.projection)
      }
      return total
    } finally {
      await ticket.release()
    }
  }

  /**
   * Signals the docs a multi update wrote: from the projections before when it cannot move them, else from those
   * before and after (read by `_id`). When that read fails, the docs are signalled from before and the error
   * rethrown; a doc gone meanwhile is signalled from before (its departure is in the log already).
   */
  async #signalWritten(before: Doc[], moves: boolean): Promise<void> {
    const hooks = this.hooks
    if (!moves) return hooks.touched(before)
    let after: Doc[]
    try {
      after = await this.#read({ _id: { $in: before.map((d) => d._id) } }, hooks.projection)
    } catch (e) {
      hooks.removed(before)
      throw e
    }
    hooks.updated(before, after)
  }

  /**
   * The projection of a doc a moving write changed, read by `_id`. When that read fails or finds the doc gone
   * (removed meanwhile), `before` is signalled as removed (its departure is in the log already) before the error
   * is rethrown or undefined returned.
   */
  async #after(before: Doc): Promise<Doc | undefined> {
    let after: Doc | undefined
    try {
      ;[after] = await this.#project({ _id: before._id })
    } catch (e) {
      this.hooks.removed([before])
      throw e
    }
    if (!after) this.hooks.removed([before])
    return after
  }

  // Matches the doc only while its `_id`, change number and tracked fields hold the values of `before`.
  #guard(before: Doc): Record<string, unknown> {
    const guard: Record<string, unknown> = {}
    for (const f of Object.keys(this.hooks.projection)) guard[f] = before[f] === undefined ? { $exists: false } : before[f]
    return guard
  }

  /**
   * No doc matched the read before the write: inserts under a string `_id` and signals the inserted doc. The write
   * only inserts (its filter also asks for a negative change number, which no doc carries), so it never updates a
   * doc it did not read. A duplicate key on a doc the selector now matches answers AGAIN, and the caller writes that
   * doc as an update (`ahead`, its departure logged); any other duplicate key is the caller's error. `stamp` stamps
   * the modifier under the `_id` the doc is inserted with (a replacement is tagged under it).
   */
  async #upsertInsert(
    sel: Record<string, any>,
    modifier: any,
    stamp: (id: string) => Record<string, any>,
    replacement: boolean,
    options: any,
    ticket: WriteTicket,
  ): Promise<any> {
    const hooks = this.hooks
    const fromSelector = typeof sel._id === 'string' ? sel._id : typeof sel._id?.$eq === 'string' ? sel._id.$eq : undefined
    const own = replacement ? modifier._id : modifier.$setOnInsert?._id
    let id = fromSelector ?? (typeof own === 'string' ? own : undefined)
    if (id === undefined) {
      if (sel._id !== undefined || own !== undefined) throw new SyncError('bad_request', 'upsert needs a string _id')
      id = typeof options.insertedId === 'string' ? (options.insertedId as string) : this.#internals()._makeNewID()
    }
    const doc = { ...stamp(id as string) }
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
    const absent = { [this.#published!.source.options.numberField]: { $lt: 0 } }
    ticket.assertAlive([id])
    let result: any
    try {
      result = await (super.updateAsync as any)({ $and: [filter, absent] }, doc, { ...options, _returnObject: true })
    } catch (e) {
      if ((e as { code?: unknown }).code !== DUPLICATE_KEY) throw e
      if ((await this.#read(sel, { _id: 1 }, 1)).length === 0) throw e
      return AGAIN
    }
    // An update inserts the doc hidden: it is tagged before the number goes.
    if (!replacement) await hooks.settleTags(result.insertedId ?? id, ticket)
    const [inserted] = await this.#project({ _id: result.insertedId ?? id })
    if (inserted) hooks.inserted(inserted)
    return options._returnObject ? result : result.numberAffected
  }

  // The tracking projection of the first doc matching a Meteor selector, read through this collection's `find`.
  #project(selector: Record<string, any>): Promise<Doc[]> {
    return this.#read(selector, this.hooks.projection, 1)
  }

  // Docs matching a Meteor selector with the given fields, read through this collection's `find`.
  #read(selector: Record<string, any>, fields: Record<string, 1>, limit?: number): Promise<Doc[]> {
    return this.find(selector, { fields, limit, transform: null } as any).fetchAsync() as Promise<Doc[]>
  }

  #internals(): MeteorCollectionInternals {
    return this as unknown as MeteorCollectionInternals
  }

  #name(): string {
    return (this as unknown as MeteorCollectionInternals)._name
  }
}

// collection-hooks extends each new collection from a lai:collection-extensions extension. The extensions run
// in registration order, all but the first after the constructor returned; this package loads after
// collection-hooks (weak dependency), so its extension runs after collection-hooks' and binds the instance again
// whenever collection-hooks extended it late (another extension registered before it).
if (collectionHooks()) {
  ;(globalThis as any).Package?.['lai:collection-extensions']?.CollectionExtensions?.addExtension((collection: unknown) => {
    if (collection instanceof Collection) withCollectionHooks(collection)
  })
}
