import Dexie, { liveQuery, type Collection as DexieCollection, type Table } from 'dexie'
import { checkModifier, isPlainObject, type CrudOp } from '../crud'
import type { CollectionDef } from '../define'
import { SyncError, type Doc } from '../protocol'
import type { FieldsSpec, QueryEngine, Selector, SortSpec } from './engine'
import { plan, type KeyRange } from './planner'

export interface FindOptions {
  sort?: SortSpec
  limit?: number
  skip?: number
  fields?: FieldsSpec
}

export interface ReactivityHooks {
  /**
   * Called synchronously by every async read before it touches the database. May return a callback
   * that receives the docs the read resolved with (`null` when the read failed), so the adapter can tell
   * whether its own subscription saw the same data.
   */
  depend(cursor: Cursor<any>): void | ((docs: Doc[] | null) => void)
  snapshot?<T>(cursor: Cursor<T & Doc>): { docs: T[]; ready: boolean }
}

export interface CollectionDeps<T extends Doc> {
  def: CollectionDef<T>
  db: () => Promise<Dexie>
  engine: QueryEngine
  hooks?: ReactivityHooks
  /** Queues the CRUD mutation `<collection>/<op>` and resolves with what its local effect returned. */
  crud?(op: CrudOp, args: unknown): Promise<unknown>
}

/** Deterministic JSON: object keys sorted, dates by time value, undefined dropped. */
function stable(value: unknown): string {
  if (value instanceof Date) return `{"$date":${value.getTime()}}`
  if (value instanceof RegExp) return `{"$regex":${JSON.stringify(value.source)},"$options":${JSON.stringify(value.flags)}}`
  if (Array.isArray(value)) return `[${value.map((v) => (v === undefined ? 'null' : stable(v))).join(',')}]`
  if (typeof value === 'object' && value !== null) {
    const proto = Object.getPrototypeOf(value)
    if (proto !== Object.prototype && proto !== null) {
      throw new SyncError('bad_request', 'Selector values must be plain objects, arrays, dates or regular expressions')
    }
    const entries = Object.keys(value)
      .sort()
      .filter((k) => (value as Record<string, unknown>)[k] !== undefined)
      .map((k) => `${JSON.stringify(k)}:${stable((value as Record<string, unknown>)[k])}`)
    return `{${entries.join(',')}}`
  }
  return JSON.stringify(value) ?? 'null'
}

function orderedKey(spec: object | undefined): string {
  if (!spec) return 'null'
  return `[${Object.entries(spec).map(([k, v]) => `[${JSON.stringify(k)},${stable(v)}]`).join(',')}]`
}

function select(table: Table, index: string, range: KeyRange): DexieCollection {
  const where = table.where(index)
  if (range.type === 'equals') return where.equals(range.value as never)
  if (range.type === 'anyOf') return where.anyOf(range.values as never[])
  return where.between(
    (range.lower ?? Dexie.minKey) as never,
    (range.upper ?? Dexie.maxKey) as never,
    !range.lowerOpen,
    !range.upperOpen,
  )
}

export class Cursor<T extends Doc> {
  readonly key: string

  constructor(
    private readonly deps: CollectionDeps<T>,
    private readonly selector: Selector,
    private readonly options: FindOptions,
  ) {
    this.key = [
      JSON.stringify(deps.def.name),
      stable(selector),
      orderedKey(options.sort),
      options.skip ?? 0,
      options.limit ?? 'null',
      orderedKey(options.fields),
    ].join('|')
  }

  private async execute(dexie?: Dexie): Promise<T[]> {
    const { def, db, engine } = this.deps
    const { sort, skip = 0, limit, fields } = this.options
    const table = (dexie ?? (await db())).table(def.name)
    const p = plan(this.selector, sort, def.indexes ?? [])
    const matches = engine.matcher(this.selector)
    let source: DexieCollection =
      p.index && p.keyRange ? select(table, p.index, p.keyRange) : table.toCollection()
    source = source.filter(matches)

    let docs: Doc[]
    if (!sort || p.sortCovered) {
      if (p.reverse) source = source.reverse()
      if (skip > 0) source = source.offset(skip)
      if (limit !== undefined) source = source.limit(limit)
      docs = await source.toArray()
    } else {
      docs = (await source.toArray()).sort(engine.sorter(sort))
      docs = docs.slice(skip, limit === undefined ? undefined : skip + limit)
    }
    if (fields) docs = docs.map(engine.projector(fields))
    return docs as T[]
  }

  private snapshot(): { docs: T[]; ready: boolean } {
    const snapshot = this.deps.hooks?.snapshot
    if (!snapshot) throw new SyncError('reactive_context_required')
    return snapshot.call(this.deps.hooks, this as Cursor<T>) as { docs: T[]; ready: boolean }
  }

  /** `depend` runs before the first await, so a Tracker computation sees it. */
  private async read(): Promise<T[]> {
    const seen = this.deps.hooks?.depend(this)
    try {
      const docs = await this.execute()
      if (seen) seen(docs)
      return docs
    } catch (error) {
      if (seen) seen(null)
      throw error
    }
  }

  fetchAsync(): Promise<T[]> {
    return this.read()
  }

  async countAsync(): Promise<number> {
    return (await this.read()).length
  }

  async forEachAsync(fn: (doc: T, i: number) => void | Promise<void>): Promise<void> {
    const docs = await this.read()
    for (let i = 0; i < docs.length; i++) await fn(docs[i], i)
  }

  async mapAsync<U>(fn: (doc: T, i: number) => U | Promise<U>): Promise<U[]> {
    const docs = await this.read()
    const out: U[] = []
    for (let i = 0; i < docs.length; i++) out.push(await fn(docs[i], i))
    return out
  }

  /**
   * `cb` runs after every change of the result, starting with the current result. Query errors go to
   * `onError`, or to `console.error` when none is given.
   */
  observe(cb: (docs: T[]) => void, onError?: (error: unknown) => void): { stop(): void } {
    const fail = onError ?? ((error: unknown) => console.error('@apartx/sync: observed query failed', error))
    let stopped = false
    let unsubscribe: (() => void) | undefined
    // The database is resolved before liveQuery starts so Dexie can track every read of the query.
    this.deps.db().then(
      (dexie) => {
        if (stopped) return
        const subscription = liveQuery(() => this.execute(dexie)).subscribe({ next: cb, error: fail })
        unsubscribe = () => subscription.unsubscribe()
      },
      (error: unknown) => {
        if (!stopped) fail(error)
      },
    )
    return {
      stop() {
        stopped = true
        unsubscribe?.()
      },
    }
  }

  /** Svelte store contract: `run([])` immediately, then every result. Returns the unsubscriber. */
  subscribe(run: (docs: T[]) => void): () => void {
    run([])
    const handle = this.observe(run)
    return () => handle.stop()
  }

  fetch(): T[] {
    return this.snapshot().docs
  }

  count(): number {
    return this.snapshot().docs.length
  }

  map<U>(fn: (doc: T, i: number) => U): U[] {
    return this.snapshot().docs.map(fn)
  }

  forEach(fn: (doc: T, i: number) => void): void {
    this.snapshot().docs.forEach(fn)
  }

  ready(): boolean {
    return this.snapshot().ready
  }
}

export class Collection<T extends Doc> {
  readonly name: string

  constructor(private readonly deps: CollectionDeps<T>) {
    this.name = deps.def.name
  }

  find(selector: Selector = {}, options: FindOptions = {}): Cursor<T> {
    return new Cursor(this.deps, selector, options)
  }

  private one(selectorOrId: Selector | string | undefined, options: FindOptions | undefined): Cursor<T> {
    const selector = typeof selectorOrId === 'string' ? { _id: selectorOrId } : (selectorOrId ?? {})
    return this.find(selector, { ...options, limit: 1 })
  }

  async findOneAsync(selectorOrId?: Selector | string, options?: FindOptions): Promise<T | undefined> {
    return (await this.one(selectorOrId, options).fetchAsync())[0]
  }

  findOne(selectorOrId?: Selector | string, options?: FindOptions): T | undefined {
    return this.one(selectorOrId, options).fetch()[0]
  }

  /** The queueing function of a CRUD collection; throws `not_available` for any other. */
  private crud(): (op: CrudOp, args: unknown) => Promise<unknown> {
    const { crud, def } = this.deps
    if (def.writes !== 'crud' || !crud) throw new SyncError('not_available', `collection "${this.name}" has no CRUD writes`)
    return crud
  }

  /**
   * Inserts `doc` locally and queues it as `<collection>/insert`; resolves with its `_id` once queued.
   * `_id` is required: `sync.id()` makes one.
   */
  async insertAsync(doc: T): Promise<string> {
    const crud = this.crud()
    if (!isPlainObject(doc) || typeof doc._id !== 'string' || doc._id === '') {
      throw new SyncError('bad_request', `Insert into "${this.name}" needs a document with a string _id`)
    }
    return (await crud('insert', { doc })) as string
  }

  /**
   * Applies `modifier` to the doc `id` locally and queues it as `<collection>/update`; resolves with the
   * number of local docs it changed (0 or 1) once queued. Allowed operators: `$set`, `$unset`, `$inc`,
   * `$push`, `$pull`, `$addToSet`; `_id` cannot change. Like an untrusted client, it takes a string id only.
   */
  async updateAsync(id: string, modifier: Record<string, unknown>): Promise<number> {
    const crud = this.crud()
    if (typeof id !== 'string' || id === '') throw new SyncError('bad_request', `Update of "${this.name}" takes a string id`)
    const problem = checkModifier(modifier, [])
    if (problem) throw new SyncError('bad_request', `Update of "${this.name}": ${problem.message}`)
    return (await crud('update', { id, modifier })) as number
  }

  /** Removes the doc `id` locally and queues it as `<collection>/remove`; resolves with the local count once queued. */
  async removeAsync(id: string): Promise<number> {
    const crud = this.crud()
    if (typeof id !== 'string' || id === '') throw new SyncError('bad_request', `Remove from "${this.name}" takes a string id`)
    return (await crud('remove', { id })) as number
  }
}
