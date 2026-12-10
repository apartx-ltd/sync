import { describe, expect, it, vi } from 'vitest'
import type { Document } from 'mongodb'
import { mongoSource, type MongoSourceOptions } from '../src/server-mongo/mongo-source'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tracked } from '../src/server-mongo/tracked'
import { createSyncServer } from '../src/server/index'
import { createSync } from '../src/create-sync'
import { defineCollection } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { SyncError, type Change, type StreamResponse } from '../src/protocol'
import { describeSourceContract, type TestDoc } from './support/source-contract'
import { inProcessTransport } from './support/in-process-transport'
import { useMongo } from './support/mongo'

type Ctx = { user: string; groups?: string[] }
type Note = { _id: string; owner: string; scope: string; n: number } & Record<string, unknown>

const freshDb = useMongo()
const START = Date.UTC(2026, 0, 1)
const LAG = 10_000
const DAY = 86400_000

const throwInvalidScope = (): never => {
  throw new SyncError('invalid_scope')
}
const scopeFilter = (s: string) => ((s === 's1' || s === 's2') ? { scope: s } : throwInvalidScope())

function setup(over: Partial<MongoSourceOptions<Ctx, Note>> = {}) {
  const db = freshDb()
  const clock = { now: START }
  const collection = db.collection('notes')
  const removals = mongoRemovals(db, { now: () => clock.now })
  const source = mongoSource<Ctx, Note>({
    collection,
    accessField: 'owner',
    access: (ctx) => ctx.groups ?? [ctx.user],
    scope: scopeFilter,
    membershipFields: ['scope'],
    removals,
    now: () => clock.now,
    ...over,
  })
  const w = tracked(source)
  const put = async (doc: Note) => {
    const { _id, ...rest } = doc
    if (await collection.findOne({ _id: _id as any })) return void (await w.updateOne({ _id: _id as any }, { $set: rest }))
    await w.insertOne(doc)
  }
  const settle = () => {
    clock.now += LAG + 1
  }
  return { db, clock, collection, removals, source, w, put, settle }
}

const note = (_id: string, n = 0, scope = 's1', owner = 'u1'): Note => ({ _id, owner, scope, n })
const ids = (changes: Change[]) => changes.map((c) => c.id)
const live = (changes: Change[]) => changes.flatMap((c) => ('doc' in c ? [c.id] : []))
const deleted = (changes: Change[]) => changes.flatMap((c) => ('deleted' in c ? [c.id] : []))

describeSourceContract('mongo', async () => {
  const { source, put, w, settle } = setup()
  return {
    source,
    put: (doc: TestDoc) => put(doc),
    remove: async (id) => void (await w.deleteOne({ _id: id as any })),
    settle: async () => settle(),
  }
})

describe('mongoSource', () => {
  const ctx: Ctx = { user: 'u1' }
  const pull = (source: ReturnType<typeof setup>['source'], checkpoint: unknown, scope: string | null = 's1', c = ctx, limit = 100) =>
    source.pull(c, { scope, checkpoint, limit })

  it('a doc updated inside the lag window is delivered immediately and once more on the next pull, then never again', async () => {
    const { source, put, clock } = setup()
    await put(note('d1'))
    clock.now += 1000
    const first = await pull(source, null)
    expect(live(first.changes)).toEqual(['d1'])
    clock.now += LAG
    const second = await pull(source, first.checkpoint)
    expect(live(second.changes)).toEqual(['d1'])
    const third = await pull(source, second.checkpoint)
    expect(third.changes).toEqual([])
    clock.now += LAG
    expect((await pull(source, third.checkpoint)).changes).toEqual([])
  })

  it('a write committed late with an older updatedAt is not skipped', async () => {
    const { source, put, settle, clock, collection } = setup()
    await put(note('d1'))
    settle()
    const first = await pull(source, null)
    expect(live(first.changes)).toEqual(['d1'])
    await collection.insertOne({ ...note('late'), updatedAt: new Date(clock.now - 1000) } as Document)
    settle()
    const next = await pull(source, first.checkpoint)
    expect(live(next.changes)).toEqual(['late'])
  })

  it('resets when the access list changes, in both directions', async () => {
    const { source, put, settle } = setup()
    await put(note('d1'))
    settle()
    const one = await pull(source, null, 's1', { user: 'u1', groups: ['u1'] })
    const reset = { changes: [], checkpoint: null, hasMore: true, reset: true }
    expect(await pull(source, one.checkpoint, 's1', { user: 'u1', groups: ['u1', 'u2'] })).toEqual(reset)
    const two = await pull(source, null, 's1', { user: 'u1', groups: ['u2', 'u1'] })
    expect((await pull(source, two.checkpoint, 's1', { user: 'u1', groups: ['u1', 'u2'] })).reset).toBeUndefined()
    expect(await pull(source, two.checkpoint, 's1', { user: 'u1', groups: ['u1'] })).toEqual(reset)
  })

  it('the reset age follows the removal log TTL', async () => {
    const db = freshDb()
    const clock = { now: START }
    const collection = db.collection('notes')
    const source = mongoSource<Ctx, Note>({
      collection,
      accessField: 'owner',
      access: (c) => [c.user],
      scope: scopeFilter,
      removals: mongoRemovals(db, { ttlDays: 10, now: () => clock.now }),
      now: () => clock.now,
    })
    await tracked(source).insertOne(note('d1'))
    clock.now += LAG + 1
    const first = await pull(source, null)
    clock.now += 9 * DAY - LAG - 1
    expect((await pull(source, first.checkpoint)).reset).toBeUndefined()
    clock.now += LAG + 2
    expect((await pull(source, first.checkpoint)).reset).toBe(true)
  })

  it('resets when the removal position is older than 29 days', async () => {
    const { source, put, settle, clock } = setup()
    await put(note('d1'))
    settle()
    const first = await pull(source, null)
    clock.now += 28 * DAY
    const fresh = await pull(source, first.checkpoint)
    expect(fresh.reset).toBeUndefined()
    clock.now += 28 * DAY
    expect((await pull(source, fresh.checkpoint)).reset).toBeUndefined()
    clock.now += 29 * DAY + 1
    expect((await pull(source, fresh.checkpoint)).reset).toBe(true)
  })

  it('initial pull skips soft-removed docs; a later soft removal arrives as deleted', async () => {
    const { source, put, settle, w } = setup({ removedAt: 'removedAt' })
    await put(note('a'))
    await put({ ...note('b'), removedAt: new Date(START) })
    settle()
    const first = await pull(source, null)
    expect(live(first.changes)).toEqual(['a'])
    expect(deleted(first.changes)).toEqual([])
    await w.updateOne({ _id: 'a' as any }, { $set: { removedAt: new Date() } })
    settle()
    const next = await pull(source, first.checkpoint)
    // b sorts after the initial checkpoint, so it is re-read once and sent as a (redundant) delete
    expect(deleted(next.changes).sort()).toEqual(['a', 'b'])
    expect(live(next.changes)).toEqual([])
    const visible: string[] = []
    for await (const id of source.ids(ctx, { scope: 's1' })) visible.push(id)
    expect(visible).toEqual([])
  })

  it('enrich receives the whole page once and its extra fields reach the client', async () => {
    const enrich = vi.fn((docs: Note[], _ctx: Ctx) => docs.map((d) => ({ ...d, label: `#${d.n}` })))
    const { source, put, settle } = setup({ enrich })
    await put(note('a', 1))
    await put(note('b', 2))
    await put(note('c', 3))
    settle()
    const res = await pull(source, null)
    expect(enrich).toHaveBeenCalledTimes(1)
    expect(enrich.mock.calls[0][0].map((d) => d._id)).toEqual(['a', 'b', 'c'])
    expect(enrich.mock.calls[0][1]).toBe(ctx)
    expect(res.changes.map((c) => 'doc' in c && c.doc.label)).toEqual(['#1', '#2', '#3'])
    expect((await pull(source, res.checkpoint)).changes).toEqual([])
    expect(enrich).toHaveBeenCalledTimes(1)
  })

  it('throws when enrich returns a different length or ids', async () => {
    for (const enrich of [(d: Note[]) => d.slice(1), (d: Note[]) => [...d].reverse()]) {
      const { source, put, settle } = setup({ enrich })
      await put(note('a'))
      await put(note('b'))
      settle()
      const err = await pull(source, null).catch((e: unknown) => e)
      expect(err).toBeInstanceOf(Error)
      expect(err).not.toBeInstanceOf(SyncError)
      const onError = vi.fn()
      const server = createSyncServer<Ctx>({ identify: (c) => c.user, sources: { notes: source }, onError })
      const res = await server.pull(ctx, { clientId: 'c', limit: 10, streams: [{ collection: 'notes', scope: 's1', checkpoint: null }] })
      expect(res.streams[0].error).toEqual({ code: 'internal', message: 'internal error' })
      expect(onError).toHaveBeenCalledTimes(1)
    }
  })

  it('applies fields projection but keeps _id', async () => {
    const inclusion = setup({ fields: { _id: 0, n: 1 } })
    await inclusion.put({ ...note('a', 7), secret: 's' })
    inclusion.settle()
    const res = await pull(inclusion.source, null)
    expect(res.changes).toEqual([{ id: 'a', doc: { _id: 'a', n: 7 } }])
    expect((await pull(inclusion.source, res.checkpoint)).changes).toEqual([])

    const exclusion = setup({ fields: { secret: 0, updatedAt: 0 } })
    await exclusion.put({ ...note('a', 7), secret: 's' })
    exclusion.settle()
    const ex = await pull(exclusion.source, null)
    expect(ex.changes).toEqual([{ id: 'a', doc: { _id: 'a', owner: 'u1', scope: 's1', n: 7 } }])
    expect((await pull(exclusion.source, ex.checkpoint)).changes).toEqual([])
  })

  it('calls access() once per request across several streams, again on the next request with the same ctx', async () => {
    const access = vi.fn((c: Ctx) => [c.user])
    const { source, put, settle } = setup({ access })
    await put(note('a', 0, 's1'))
    await put(note('b', 0, 's2'))
    settle()
    const server = createSyncServer<Ctx>({ identify: (c) => c.user, sources: { notes: source } })
    const c = { user: 'u1' }
    const res = await server.pull(c, {
      clientId: 'c',
      limit: 10,
      streams: [
        { collection: 'notes', scope: 's1', checkpoint: null },
        { collection: 'notes', scope: 's2', checkpoint: null },
      ],
    })
    expect(res.streams.map((s) => ids(s.changes))).toEqual([['a'], ['b']])
    expect(access).toHaveBeenCalledTimes(1)
    await server.pull(c, { clientId: 'c', limit: 10, streams: [{ collection: 'notes', scope: 's1', checkpoint: null }] })
    expect(access).toHaveBeenCalledTimes(2)
    await server.digest(c, { collection: 'notes', scope: 's1', want: 'total' })
    expect(access).toHaveBeenCalledTimes(3)
    await source.pull(c, { scope: 's1', checkpoint: null, limit: 10 })
    await source.pull(c, { scope: 's1', checkpoint: null, limit: 10 })
    expect(access).toHaveBeenCalledTimes(5) // no memo: no caching
  })

  it('rejects a scoped pull when no scope function is configured', async () => {
    const { source, put, settle } = setup({ scope: undefined })
    await put(note('a'))
    settle()
    await expect(pull(source, null, 's1')).rejects.toMatchObject({ code: 'invalid_scope' })
    expect(ids((await pull(source, null, null)).changes)).toEqual(['a'])
  })

  it('answers a malformed checkpoint with a reset', async () => {
    const { source, put, settle } = setup()
    await put(note('a'))
    settle()
    const { checkpoint } = await pull(source, null)
    const good = checkpoint as { t: number; id: string; r: { at: number; id: string }; a: string }
    const bad: unknown[] = [
      42,
      'x',
      [],
      { ...good, t: 'x' },
      { ...good, t: Infinity },
      { ...good, id: 1 },
      { ...good, a: null },
      { ...good, r: 5 },
      { ...good, r: { at: NaN, id: good.r.id } },
      { ...good, r: { at: good.r.at, id: 'zz' } },
      { ...good, r: { at: good.r.at, id: 'FFFFFFFFFFFFFFFFFFFFFFFF' } },
    ]
    const reset = { changes: [], checkpoint: null, hasMore: true, reset: true }
    for (const cp of bad) expect(await pull(source, cp)).toEqual(reset)
    expect((await pull(source, good)).changes).toEqual([])
  })

  it('filter-function mode with accessVersion works and emits no removal events', async () => {
    const filter = vi.fn((c: Ctx, scope: string | null) => ({ owner: c.user, scope }))
    const { source, put, settle, w, db } = setup({
      accessField: undefined,
      access: undefined,
      scope: undefined,
      filter,
      accessVersion: () => 'v1',
    })
    await put(note('a'))
    await put(note('b'))
    await put(note('x', 0, 's1', 'u2'))
    settle()
    const first = await pull(source, null)
    expect(ids(first.changes)).toEqual(['a', 'b'])
    expect(filter).toHaveBeenCalledWith(ctx, 's1')
    await w.deleteOne({ _id: 'a' as any })
    await w.updateOne({ _id: 'b' as any }, { $set: { scope: 's2' } })
    settle()
    const next = await pull(source, first.checkpoint)
    expect(next.changes).toEqual([])
    expect(await db.collection('sync-removals').countDocuments()).toBe(0)
    expect((next.checkpoint as { a: string }).a).toBe('v1')
  })

  it('validates the access options at creation', () => {
    const collection = freshDb().collection('notes')
    expect(() => mongoSource<Ctx, Note>({ collection })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ collection, accessField: 'owner' })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ collection, filter: { a: 1 }, accessVersion: () => 'v' })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ collection, filter: () => ({}) })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ collection, accessField: 'owner', access: () => [], filter: () => ({}), accessVersion: () => 'v', removals: undefined })).not.toThrow()
    expect(() => mongoSource<Ctx, Note>({ collection, filter: () => ({}), accessVersion: () => 'v', access: () => [] })).toThrow(Error)
  })

  it('requiredIndexes() reflects accessField and updatedAt', () => {
    const collection = freshDb().collection('notes')
    expect(mongoSource<Ctx, Note>({ collection, accessField: 'owner', access: () => [] }).requiredIndexes()).toEqual([
      { owner: 1, updatedAt: 1, _id: 1 },
    ])
    expect(
      mongoSource<Ctx, Note>({ collection, filter: () => ({}), accessVersion: () => 'v', updatedAt: 'mtime' }).requiredIndexes(),
    ).toEqual([{ mtime: 1, _id: 1 }])
    const keyed = mongoSource<Ctx, Note>({ collection, filter: () => ({}), accessVersion: () => 'v', indexKeys: { team: 1, kind: 1 } })
    expect(Object.entries(keyed.requiredIndexes()[0])).toEqual([['team', 1], ['kind', 1], ['updatedAt', 1], ['_id', 1]])
    const both = mongoSource<Ctx, Note>({ collection, accessField: 'owner', access: () => [], indexKeys: { team: 1 } })
    expect(Object.entries(both.requiredIndexes()[0])).toEqual([['team', 1], ['owner', 1], ['updatedAt', 1], ['_id', 1]])
  })

  it('more removal events than one read keeps hasMore true until drained', async () => {
    const { source, put, settle, w } = setup()
    for (let i = 0; i < 1001; i++) await put(note(`d${String(i).padStart(4, '0')}`))
    settle()
    let res: StreamResponse = await pull(source, null, 's1', ctx, 2000)
    expect(res.changes).toHaveLength(1001)
    await w.deleteMany({ owner: 'u1' })
    settle()
    res = await pull(source, res.checkpoint, 's1', ctx, 2000)
    expect(deleted(res.changes)).toHaveLength(1000)
    expect(res.hasMore).toBe(true)
    res = await pull(source, res.checkpoint, 's1', ctx, 2000)
    expect(deleted(res.changes)).toEqual(['d1000'])
    expect(res.hasMore).toBe(false)
  })

  it('the incremental query walks the index in order: no blocking SORT stage', async () => {
    const { source, collection } = setup()
    for (const ix of source.requiredIndexes()) await collection.createIndex(ix)
    const docs = ['u1', 'u2', 'u3'].flatMap((owner) =>
      Array.from({ length: 50 }, (_, i) => ({ ...note(`${owner}-${i}`, i, i % 2 ? 's1' : 's2', owner), updatedAt: new Date(START + i) })),
    )
    await collection.insertMany(docs as Document[])
    const filters: Document[] = []
    const spy = new Proxy(collection, {
      get(c, key) {
        if (key !== 'find') return Reflect.get(c, key)
        return (filter: Document, opts?: Document) => {
          filters.push(filter)
          return c.find(filter, opts)
        }
      },
    })
    const s2 = mongoSource<Ctx, Note>({ collection: spy, accessField: 'owner', access: (c) => c.groups!, scope: scopeFilter, now: () => START + 100 * LAG })
    const c3 = { user: 'u1', groups: ['u1', 'u2', 'u3'] }
    // The planner's choice depends on the limit: the old `$or` form sorted in memory at limit 501, not at 5.
    const first = await s2.pull(c3, { scope: 's1', checkpoint: null, limit: 10 })
    await s2.pull(c3, { scope: 's1', checkpoint: first.checkpoint, limit: 500 })
    const plan = (await collection.find(filters[1]).sort({ updatedAt: 1, _id: 1 }).limit(501).explain()) as Document
    const stages: string[] = []
    const walk = (n: unknown): void => {
      if (Array.isArray(n)) return n.forEach(walk)
      if (!n || typeof n !== 'object') return
      const rec = n as Record<string, unknown>
      if (typeof rec.stage === 'string') stages.push(rec.stage)
      Object.values(rec).forEach(walk)
    }
    walk(plan.queryPlanner.winningPlan)
    expect(stages).toContain('IXSCAN')
    expect(stages).not.toContain('SORT')
  })

  it('never moves the checkpoint past the horizon, even when a page inside the lag window is full', async () => {
    const { source, put, clock, collection } = setup()
    await put(note('a'))
    await put(note('b'))
    await put(note('c'))
    const stampedAt = clock.now
    clock.now += 1000
    const first = await pull(source, null, 's1', ctx, 2)
    expect(ids(first.changes)).toEqual(['a', 'b'])
    expect(first.hasMore).toBe(false)
    expect((first.checkpoint as { t: number }).t).toBe(clock.now - LAG)
    await collection.insertOne({ ...note('late'), updatedAt: new Date(stampedAt - 500) } as Document)
    clock.now += LAG
    const seen: string[] = []
    let cp = first.checkpoint
    for (let i = 0; i < 5; i++) {
      const res = await pull(source, cp, 's1', ctx, 2)
      seen.push(...live(res.changes))
      cp = res.checkpoint
      if (!res.hasMore) break
    }
    expect(seen.sort()).toEqual(['a', 'b', 'c', 'late'])
  })

  it('throws a plain Error naming the doc when updatedAt is not a Date; ids() is unaffected', async () => {
    const { source, collection } = setup()
    await collection.insertOne({ ...note('old'), updatedAt: '2020-01-01' } as Document)
    const err = await pull(source, null).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(Error)
    expect(err).not.toBeInstanceOf(SyncError)
    expect((err as Error).message).toMatch(/notes\/old: updatedAt must be a Date/)
    const visible: string[] = []
    for await (const id of source.ids(ctx, { scope: 's1' })) visible.push(id)
    expect(visible).toEqual(['old'])
  })

  it('throws a plain Error for a non-string _id', async () => {
    const { source, collection } = setup()
    await collection.insertOne({ owner: 'u1', scope: 's1', n: 0, updatedAt: new Date(START) })
    const err = await pull(source, null).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(Error)
    expect(err).not.toBeInstanceOf(SyncError)
    expect((err as Error).message).toMatch(/_id must be a string/)
  })

  it('does not reset when the access list only differs by duplicates', async () => {
    const { source, put, settle } = setup()
    await put(note('a'))
    settle()
    const one = await pull(source, null, 's1', { user: 'u1', groups: ['u1', 'u1'] })
    expect((await pull(source, one.checkpoint, 's1', { user: 'u1', groups: ['u1'] })).reset).toBeUndefined()
  })

  it('rejects fields with operators or non-number values at creation', () => {
    const collection = freshDb().collection('notes')
    const base = { collection, accessField: 'owner', access: () => [] }
    expect(() => mongoSource<Ctx, Note>({ ...base, fields: { tags: { $slice: 2 } } })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ ...base, fields: { list: { $elemMatch: { a: 1 } } } })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ ...base, fields: { n: true } })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ ...base, fields: { n: 1 } })).not.toThrow()
  })

  it('resets on checkpoint times outside the Date range', async () => {
    const { source, put, settle } = setup()
    await put(note('a'))
    settle()
    const good = (await pull(source, null)).checkpoint as { t: number; r: { at: number; id: string } }
    expect((await pull(source, { ...good, t: 8.64e15 + 1 })).reset).toBe(true)
    expect((await pull(source, { ...good, r: { ...good.r, at: -8.64e15 - 1 } })).reset).toBe(true)
  })

  it('filter mode advances the removal position, so an active client is never reset by age', async () => {
    const { source, put, settle, clock } = setup({
      accessField: undefined,
      access: undefined,
      scope: undefined,
      filter: (c: Ctx, scope: string | null) => ({ owner: c.user, scope }),
      accessVersion: () => 'v1',
    })
    await put(note('a'))
    settle()
    let res = await pull(source, null)
    for (let i = 0; i < 3; i++) {
      const before = (res.checkpoint as { r: { at: number } }).r.at
      clock.now += 20 * DAY
      res = await pull(source, res.checkpoint)
      expect(res.reset).toBeUndefined()
      expect((res.checkpoint as { r: { at: number } }).r.at).toBeGreaterThan(before)
    }
  })

  it('removedAt left out by fields still drives soft removal', async () => {
    const { source, put, settle, w } = setup({ removedAt: 'removedAt', fields: { n: 1 } })
    await put(note('a', 3))
    settle()
    const first = await pull(source, null)
    expect(first.changes).toEqual([{ id: 'a', doc: { _id: 'a', n: 3 } }])
    await w.updateOne({ _id: 'a' as any }, { $set: { removedAt: new Date() } })
    settle()
    expect((await pull(source, first.checkpoint)).changes).toEqual([{ id: 'a', deleted: true }])
  })

  it('end to end: createSync + createSyncServer + mongoSource reflects inserts, updates, scope moves and deletes', async () => {
    const { source, put, settle, w } = setup()
    const server = createSyncServer<Ctx>({ identify: (c) => c.user, sources: { notes: source } })
    const sync = createSync({
      name: `mongo-e2e-${Math.random().toString(36).slice(2)}`,
      collections: { notes: defineCollection<Note>({ name: 'notes', scope: true }) },
      transport: inProcessTransport(server, ctx),
      engine: mingoEngine(),
      autoStart: false,
    })
    const local = async () =>
      (await sync.collections.notes.find().fetchAsync()).map((d) => [d._id, d.scope, d.n]).sort()

    await put(note('a', 1, 's1'))
    await put(note('b', 1, 's1'))
    await put(note('c', 1, 's2'))
    await put(note('x', 1, 's1', 'u2'))
    settle()
    sync.scopes('notes').set(['s1'])
    await sync.pull()
    expect(await local()).toEqual([['a', 's1', 1], ['b', 's1', 1]])

    await put(note('a', 5, 's1'))
    settle()
    await sync.pull()
    expect(await local()).toEqual([['a', 's1', 5], ['b', 's1', 1]])

    await put(note('b', 1, 's2'))
    settle()
    await sync.pull()
    expect(await local()).toEqual([['a', 's1', 5]])

    await w.deleteOne({ _id: 'a' as any })
    settle()
    await sync.pull()
    expect(await local()).toEqual([])

    sync.scopes('notes').set(['s1', 's2'])
    await sync.pull()
    expect(await local()).toEqual([['b', 's2', 1], ['c', 's2', 1]])
    await sync.close()
  })
})
