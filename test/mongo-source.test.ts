import { describe, expect, it, vi } from 'vitest'
import { ObjectId, type Document } from 'mongodb'
import { mongoSource, type MongoSourceOptions } from '../src/server-mongo/mongo-source'
import { steppableNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { compareIds } from '../src/server-mongo/merge'
import { tracked } from '../src/server-mongo/tracked'
import { createSyncServer } from './support/server'
import { createSync } from './support/create-sync'
import { defineCollection } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { SyncError, type Change, type StreamResponse } from '../src/protocol'
import { describeSourceContract, type TestDoc } from './support/source-contract'
import { inProcessTransport } from './support/in-process-transport'
import { useMongo } from './support/mongo'
import { explained } from './support/explained'

type Ctx = { user: string; groups?: string[]; also?: string[] }
type Note = { _id: string; owner: string; scope: string; n: number } & Record<string, unknown>

const freshDb = useMongo()
const START = Date.UTC(2026, 0, 1)
const DAY = 86400_000

const throwInvalidScope = (): never => {
  throw new SyncError('invalid_scope')
}
const scopeFilter = (s: string) => ((s === 's1' || s === 's2') ? { scope: s } : throwInvalidScope())

async function setup(over: Partial<MongoSourceOptions<Ctx, Note>> = {}) {
  const db = freshDb()
  const clock = { now: START }
  const collection = db.collection('notes')
  const removals = mongoRemovals(db, { now: () => clock.now })
  await removals.ensureIndexes()
  const source = mongoSource<Ctx, Note>({
    collection,
    access: [{ field: 'owner', values: (ctx) => ctx.groups ?? [ctx.user] }],
    scope: scopeFilter,
    membershipFields: ['scope'],
    removals,
    numbers: steppableNumbers(db),
    now: () => clock.now,
    ...over,
  })
  for (const key of source.requiredIndexes()) await collection.createIndex(key)
  const w = tracked(source)
  const put = async (doc: Note) => {
    const { _id, ...rest } = doc
    if (await collection.findOne({ _id: _id as any })) return void (await w.updateOne({ _id: _id as any }, { $set: rest }))
    await w.insertOne(doc)
  }
  // Every tracked write has finished when it returns: settling only moves the wall clock on.
  const settle = () => {
    clock.now += 1000
  }
  return { db, clock, collection, removals, source, w, put, settle }
}

const note = (_id: string, n = 0, scope = 's1', owner = 'u1'): Note => ({ _id, owner, scope, n })
const ids = (changes: Change[]) => changes.map((c) => c.id)
const live = (changes: Change[]) => changes.flatMap((c) => ('doc' in c ? [c.id] : []))
const deleted = (changes: Change[]) => changes.flatMap((c) => ('deleted' in c ? [c.id] : []))

for (const [name, over] of [
  ['mongo', {}],
  ['mongo with snapshotIndex', { snapshotIndex: { scope: 1, n: 1 } }],
] as const) {
  describeSourceContract(name, async () => {
    const { source, put, w, settle } = await setup(over)
    return {
      source,
      put: (doc: TestDoc) => put(doc),
      remove: async (id) => void (await w.deleteOne({ _id: id as any })),
      settle: async () => settle(),
    }
  })
}

const ctx: Ctx = { user: 'u1' }
const pull = (source: Awaited<ReturnType<typeof setup>>['source'], checkpoint: unknown, scope: string | null = 's1', c = ctx, limit = 100) =>
  source.pull(c, { scope, checkpoint, limit })

describe('mongoSource', () => {

  it('a finished write is delivered once, then never again', async () => {
    const { source, put } = await setup()
    await put(note('d1'))
    const first = await pull(source, null)
    expect(live(first.changes)).toEqual(['d1'])
    const second = await pull(source, first.checkpoint)
    expect(second.changes).toEqual([])
    expect((await pull(source, second.checkpoint)).changes).toEqual([])
    await put(note('d1', 1))
    const third = await pull(source, second.checkpoint)
    expect(live(third.changes)).toEqual(['d1'])
    expect((await pull(source, third.checkpoint)).changes).toEqual([])
  })

  it('resets when the access list changes, in both directions', async () => {
    const { source, put, settle } = await setup()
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
      access: [{ field: 'owner', values: (c) => [c.user] }],
      scope: scopeFilter,
      membershipFields: ['scope'],
      removals: mongoRemovals(db, { ttlDays: 10, now: () => clock.now }),
      numbers: steppableNumbers(db),
      now: () => clock.now,
    })
    await source.options.removals!.ensureIndexes()
    for (const key of source.requiredIndexes()) await collection.createIndex(key)
    await tracked(source).insertOne(note('d1'))
    const first = await pull(source, null)
    clock.now += 9 * DAY
    expect((await pull(source, first.checkpoint)).reset).toBeUndefined()
    clock.now += 1
    expect((await pull(source, first.checkpoint)).reset).toBe(true)
  })

  it('resets when the removal position is older than 29 days', async () => {
    const { source, put, settle, clock } = await setup()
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
    const { source, put, settle, w } = await setup({ removedAt: 'removedAt' })
    await put(note('a'))
    await put({ ...note('b'), removedAt: new Date(START) })
    settle()
    const first = await pull(source, null)
    expect(live(first.changes)).toEqual(['a'])
    expect(deleted(first.changes)).toEqual([])
    await w.updateOne({ _id: 'a' as any }, { $set: { removedAt: new Date() } })
    settle()
    const next = await pull(source, first.checkpoint)
    // the incremental phase starts at the snapshot's t0, after b's last write: b is not re-read
    expect(deleted(next.changes)).toEqual(['a'])
    expect(live(next.changes)).toEqual([])
    const visible: unknown[] = []
    for await (const id of source.ids(ctx, { scope: 's1' })) visible.push(id)
    expect(visible).toEqual([])
  })

  it('enrich receives the whole page once and its extra fields reach the client', async () => {
    const enrich = vi.fn((docs: Note[], _ctx: Ctx) => docs.map((d) => ({ ...d, label: `#${d.n}` })))
    const { source, put, settle } = await setup({ enrich })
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
      const { source, put, settle } = await setup({ enrich })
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
    const inclusion = await setup({ fields: { _id: 0, n: 1 } })
    await inclusion.put({ ...note('a', 7), secret: 's' })
    inclusion.settle()
    const res = await pull(inclusion.source, null)
    // `_n` reaches the device whatever the projection: rows apply by it and reconciliation compares it.
    expect(res.changes).toEqual([{ id: 'a', doc: { _id: 'a', n: 7, _n: expect.any(Number) } }])
    expect((await pull(inclusion.source, res.checkpoint)).changes).toEqual([])

    const exclusion = await setup({ fields: { secret: 0, updatedAt: 0 } })
    await exclusion.put({ ...note('a', 7), secret: 's' })
    exclusion.settle()
    const ex = await pull(exclusion.source, null)
    expect(ex.changes).toEqual([{ id: 'a', doc: { _id: 'a', owner: 'u1', scope: 's1', n: 7, _n: expect.any(Number) } }])
    expect((await pull(exclusion.source, ex.checkpoint)).changes).toEqual([])
  })

  it('a number kept in another field reaches the device as _n, and ids() lists it', async () => {
    const { source, put, settle, collection } = await setup({ numberField: 'ver', fields: { ver: 0 } })
    await put(note('a', 1))
    await put(note('a', 2))
    settle()
    const stored = (await collection.findOne({ _id: 'a' as any }))!
    expect(stored.ver).toBeTypeOf('number')
    expect(stored._n).toBeUndefined()
    const res = await pull(source, null)
    expect(res.changes).toEqual([{ id: 'a', doc: { _id: 'a', owner: 'u1', scope: 's1', n: 2, updatedAt: expect.any(Date), _n: stored.ver } }])
    const listed: unknown[] = []
    for await (const item of source.ids({ user: 'u1' }, { scope: 's1' })) listed.push(item)
    expect(listed).toEqual([{ id: 'a', n: stored.ver }])
  })

  it('calls access() once per request across several streams, again on the next request with the same ctx', async () => {
    const access = vi.fn((c: Ctx) => [c.user])
    const { source, put, settle } = await setup({ access: [{ field: 'owner', values: access }] })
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
    const { source, put, settle } = await setup({ scope: undefined })
    await put(note('a'))
    settle()
    await expect(pull(source, null, 's1')).rejects.toMatchObject({ code: 'invalid_scope' })
    expect(ids((await pull(source, null, null)).changes)).toEqual(['a'])
  })

  it('answers a malformed checkpoint with a reset', async () => {
    const { source, put, settle } = await setup()
    await put(note('a'))
    settle()
    const { checkpoint } = await pull(source, null)
    const good = checkpoint as { n: number; id: string | null; r: { n: number; id: string }; a: string; ts: number }
    const bad: unknown[] = [
      42,
      'x',
      [],
      { ...good, n: 'x' },
      { ...good, n: -1 },
      { ...good, n: 1.5 },
      { ...good, n: Infinity },
      { ...good, id: 1 },
      { ...good, a: null },
      { ...good, ts: 'x' },
      { ...good, ts: undefined },
      { ...good, t: good.ts },
      { ...good, r: 5 },
      { ...good, r: { n: NaN, id: good.r.id } },
      { ...good, r: { at: good.ts, id: good.r.id } },
      { ...good, r: { n: good.r.n, id: 'zz' } },
      { ...good, r: { n: good.r.n, id: 'FFFFFFFFFFFFFFFFFFFFFFFF' } },
      { ...good, v: { n: 'x', id: 'a' } },
      { ...good, v: { n: 1, id: null } },
      { ...good, vr: { n: 1, id: 'zz' } },
      { ...good, c: { t: 'x', i: 1 } },
    ]
    const reset = { changes: [], checkpoint: null, hasMore: true, reset: true }
    for (const cp of bad) expect(await pull(source, cp)).toEqual(reset)
    expect((await pull(source, good)).changes).toEqual([])
  })

  it('filter-function mode with accessVersion works and emits no removal events', async () => {
    const filter = vi.fn((c: Ctx, scope: string | null) => ({ owner: c.user, scope }))
    const { source, put, settle, w, db } = await setup({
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
    const numbers = steppableNumbers(collection.db)
    const access = [{ field: 'owner', values: () => [] }]
    expect(() => mongoSource<Ctx, Note>({ collection, numbers })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ collection, numbers, access: [] })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ collection, numbers, filter: { a: 1 }, accessVersion: () => 'v' })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ collection, numbers, filter: () => ({}) })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ collection, numbers, access, filter: { kind: 'a' } })).not.toThrow()
    // tag rules and a filter function together
    expect(() => mongoSource<Ctx, Note>({ collection, numbers, access, filter: () => ({}), accessVersion: () => 'v' })).toThrow(/filter function/)
    const tags = { of: () => ['public'], fields: [], values: () => ['public'] }
    expect(() => mongoSource<Ctx, Note>({ collection, numbers, tags, filter: () => ({}), accessVersion: () => 'v' })).toThrow(/filter function/)
    expect(() => mongoSource<Ctx, Note>({ collection, numbers, tags })).not.toThrow()
    // the 0.9 form of access
    const old = { field: 'owner', values: () => [] } as unknown as typeof access
    expect(() => mongoSource<Ctx, Note>({ collection, numbers, access: old })).toThrow('access is a list of rules since 0.10')
  })

  it('requiredIndexes() reflects the tags and the number field, never updatedAt', () => {
    const collection = freshDb().collection('notes')
    const numbers = steppableNumbers(collection.db)
    const access = [{ field: 'owner', values: () => [] }]
    expect(mongoSource<Ctx, Note>({ collection, numbers, access }).requiredIndexes()).toEqual([
      { _tags: 1, _n: 1, _id: 1 },
      { _tags: 1, _id: 1 },
      { _tv: 1, _id: 1 },
    ])
    expect(
      mongoSource<Ctx, Note>({ collection, numbers, filter: () => ({}), accessVersion: () => 'v', updatedAt: 'mtime' }).requiredIndexes(),
    ).toEqual([{ _n: 1, _id: 1 }])
    expect(
      mongoSource<Ctx, Note>({ collection, numbers, filter: () => ({}), accessVersion: () => 'v', numberField: 'ver' }).requiredIndexes(),
    ).toEqual([{ ver: 1, _id: 1 }])
    const keyed = mongoSource<Ctx, Note>({ collection, numbers, filter: () => ({}), accessVersion: () => 'v', indexKeys: { team: 1, kind: 1 } })
    expect(Object.entries(keyed.requiredIndexes()[0])).toEqual([['team', 1], ['kind', 1], ['_n', 1], ['_id', 1]])
    const both = mongoSource<Ctx, Note>({ collection, numbers, access, indexKeys: { team: 1 } })
    expect(Object.entries(both.requiredIndexes()[0])).toEqual([['team', 1], ['_tags', 1], ['_n', 1], ['_id', 1]])
  })

  it('requiredIndexes() lists the snapshot index and the rules version index next to the incremental one', () => {
    const collection = freshDb().collection('notes')
    const numbers = steppableNumbers(collection.db)
    const base = { collection, numbers, access: [{ field: 'owner', values: () => [] }] }
    const dayed = mongoSource<Ctx, Note>({ ...base, snapshotIndex: { day: 1, kind: 1 } }).requiredIndexes()
    expect(dayed.map((ix) => Object.entries(ix))).toEqual([
      [['_tags', 1], ['_n', 1], ['_id', 1]],
      [['_tags', 1], ['day', 1], ['kind', 1], ['_id', 1]],
      [['_tv', 1], ['_id', 1]],
    ])
  })

  it('rejects a snapshotIndex naming the updatedAt, number or removedAt field, _tags or _tv', () => {
    const collection = freshDb().collection('notes')
    const numbers = steppableNumbers(collection.db)
    const base = { collection, numbers, access: [{ field: 'owner', values: () => [] }] }
    expect(() => mongoSource<Ctx, Note>({ ...base, snapshotIndex: { _tags: 1 } })).toThrow(/snapshotIndex/)
    expect(() => mongoSource<Ctx, Note>({ ...base, snapshotIndex: { _tv: 1 } })).toThrow(/snapshotIndex/)
    expect(() => mongoSource<Ctx, Note>({ ...base, snapshotIndex: { updatedAt: 1 } })).toThrow(/snapshotIndex/)
    expect(() => mongoSource<Ctx, Note>({ ...base, snapshotIndex: { _n: 1 } })).toThrow(/snapshotIndex/)
    expect(() => mongoSource<Ctx, Note>({ ...base, numberField: 'ver', snapshotIndex: { ver: 1 } })).toThrow(/snapshotIndex/)
    expect(() => mongoSource<Ctx, Note>({ ...base, updatedAt: 'mtime', snapshotIndex: { mtime: 1 } })).toThrow(/snapshotIndex/)
    expect(() => mongoSource<Ctx, Note>({ ...base, updatedAt: 'mtime', snapshotIndex: { updatedAt: 1 } })).not.toThrow()
    expect(() => mongoSource<Ctx, Note>({ ...base, removedAt: 'gone', snapshotIndex: { gone: 1 } })).toThrow(/snapshotIndex/)
  })

  it('validates snapshotIndex at creation', () => {
    const collection = freshDb().collection('notes')
    const numbers = steppableNumbers(collection.db)
    const base = { collection, numbers, access: [{ field: 'owner', values: () => [] }] }
    for (const snapshotIndex of [{ day: -1 }, { day: '1' }, { day: true }, { _id: 1 }, { _tags: 1 }, { 'a.b': 1 }, { $x: 1 }, [1]]) {
      expect(() => mongoSource<Ctx, Note>({ ...base, snapshotIndex: snapshotIndex as Document })).toThrow(/snapshotIndex/)
    }
    expect(() => mongoSource<Ctx, Note>({ collection, numbers, filter: () => ({}), accessVersion: () => 'v', snapshotIndex: { day: 1 } })).toThrow(
      /snapshotIndex/,
    )
    expect(() => mongoSource<Ctx, Note>({ ...base, snapshotIndex: { day: 1, kind: 1 } })).not.toThrow()
  })

  it('more removal events than one read keeps hasMore true until drained', async () => {
    const { source, settle, w } = await setup()
    await w.insertMany(Array.from({ length: 1001 }, (_, i) => note(`d${String(i).padStart(4, '0')}`)))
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
  }, 30_000)

  it('a removal log read cut by the limit keeps the age of the checkpoint: the unread events may expire', async () => {
    const { source, w, clock } = await setup()
    await w.insertMany(Array.from({ length: 1001 }, (_, i) => note(`d${String(i).padStart(4, '0')}`)))
    let res: StreamResponse = await pull(source, null, 's1', ctx, 2000)
    res = await pull(source, res.checkpoint, 's1', ctx, 2000)
    expect(res.hasMore).toBe(false)
    const read = (res.checkpoint as { ts: number }).ts
    await w.deleteMany({ owner: 'u1' })
    clock.now += 20 * DAY
    const cut = await pull(source, res.checkpoint, 's1', ctx, 2000)
    expect(deleted(cut.changes)).toHaveLength(1000)
    expect(cut.hasMore).toBe(true)
    expect((cut.checkpoint as { ts: number }).ts).toBe(read)
    clock.now = read + 29 * DAY + 1
    expect((await pull(source, cut.checkpoint, 's1', ctx, 2000)).reset).toBe(true)
  }, 30_000)

  it('the incremental query walks the index in order: no blocking SORT stage', async () => {
    const { source, collection } = await setup()
    for (const ix of source.requiredIndexes()) await collection.createIndex(ix)
    const docs = ['u1', 'u2', 'u3'].flatMap((owner) =>
      Array.from({ length: 50 }, (_, i) => ({ ...note(`${owner}-${i}`, i, i % 2 ? 's1' : 's2', owner), _n: i + 1, _tags: [`owner:${owner}`], _tv: 1 })),
    )
    await collection.insertMany(docs as Document[])
    const cursors: any[] = []
    const spy = new Proxy(collection, {
      get(c, key) {
        if (key !== 'find') return Reflect.get(c, key)
        return (filter: Document, opts?: Document) => {
          const cursor = c.find(filter, opts)
          cursors.push(cursor)
          return cursor
        }
      },
    })
    const s2 = mongoSource<Ctx, Note>({
      collection: spy,
      numbers: steppableNumbers(spy.db),
      access: [{ field: 'owner', values: (c) => c.groups! }],
      scope: scopeFilter,
      now: () => START,
    })
    const c3 = { user: 'u1', groups: ['u1', 'u2', 'u3'] }
    // Drain the snapshot phase, then pull incrementally from a position inside the data.
    let cp: unknown = null
    while (!(cp && typeof cp === 'object' && 'id' in cp)) cp = (await s2.pull(c3, { scope: 's1', checkpoint: cp, limit: 10 })).checkpoint
    // The planner's choice depends on the limit: the old `$or` form sorted in memory at limit 501, not at 5.
    const res = await s2.pull(c3, { scope: 's1', checkpoint: { ...(cp as object), n: 4, id: 'u1-3' }, limit: 500 })
    // s1 holds the odd i; from number 4 on, the doc at the cursor (u1-3) skipped: 3 * 24 - 1
    expect(res.changes).toHaveLength(71)
    // explain exactly what the source ran: filter, hint, sort and limit
    const plan = (await cursors.at(-1).clone().explain()) as Document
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

  it('a full page above the safe mark pages on from the volatile keyset; the page that ends the stream drops it', async () => {
    const { source, put } = await setup()
    // A write in flight from before the snapshot: the incremental phase re-reads every doc above it.
    const held = await source.options.numbers.take('notes')
    await put(note('a'))
    await put(note('b'))
    await put(note('c'))
    const snap1 = await pull(source, null, 's1', ctx, 2)
    const snap2 = await pull(source, snap1.checkpoint, 's1', ctx, 2)
    expect([...ids(snap1.changes), ...ids(snap2.changes)]).toEqual(['a', 'b', 'c'])
    expect(snap2.checkpoint).toMatchObject({ n: held - 1, id: null })
    const first = await pull(source, snap2.checkpoint, 's1', ctx, 2)
    expect(ids(first.changes)).toEqual(['a', 'b'])
    expect(first.hasMore).toBe(true)
    expect(first.checkpoint).toMatchObject({ n: held - 1, id: null, v: { n: held + 2, id: 'b' } })
    const second = await pull(source, first.checkpoint, 's1', ctx, 2)
    expect(ids(second.changes)).toEqual(['c'])
    expect(second.hasMore).toBe(false)
    expect(second.checkpoint).toMatchObject({ n: held - 1, id: null })
    expect(second.checkpoint).not.toHaveProperty('v')
    expect(second.checkpoint).not.toHaveProperty('vr')
  })

  it('caps the ack of pages read from the volatile keyset at the ack read before the page that set it', async () => {
    const { source, put } = await setup()
    await source.options.numbers.take('notes') // in flight: every write below is above the safe mark
    await put(note('a'))
    await put(note('b'))
    await put(note('c'))
    let cp: unknown = null
    for (let i = 0; i < 5; i++) {
      const res = await source.pull(ctx, { scope: 's1', checkpoint: cp, limit: 2, ackedThrough: 1 })
      cp = res.checkpoint
      if ((cp as { s?: unknown }).s === undefined) break
    }
    // Incremental phase: the first page sets `v` and records the ack it was read under.
    const first = await source.pull(ctx, { scope: 's1', checkpoint: cp, limit: 2, ackedThrough: 3 })
    expect(first.hasMore).toBe(true)
    expect(first.checkpoint).toMatchObject({ v: { id: 'b' }, va: 3 })
    expect(first).not.toHaveProperty('ackCap')
    // A later page, read under a higher ack, answers the earlier one as its cap and drops the volatile part.
    const second = await source.pull(ctx, { scope: 's1', checkpoint: first.checkpoint, limit: 2, ackedThrough: 7 })
    expect(second.hasMore).toBe(false)
    expect(second.ackCap).toBe(3)
    expect(second.checkpoint).not.toHaveProperty('va')
    // A forged `va` is not a number: the checkpoint is invalid.
    const forged = await source.pull(ctx, { scope: 's1', checkpoint: { ...(first.checkpoint as object), va: 'x' }, limit: 2 })
    expect(forged.reset).toBe(true)
  })

  it('updatedAt orders nothing: a doc whose updatedAt is not a Date is delivered by the load and by its next write', async () => {
    const { source, collection, w } = await setup()
    await collection.insertOne({ ...note('old'), updatedAt: '2020-01-01', _n: 0, _tags: ['owner:u1'], _tv: 1 } as Document)
    const first = await pull(source, null)
    expect(live(first.changes)).toEqual(['old'])
    await w.updateOne({ _id: 'old' as any }, { $set: { n: 2 } })
    await collection.updateOne({ _id: 'old' as any }, { $set: { updatedAt: 'never' } })
    const next = await pull(source, first.checkpoint)
    expect(next.changes).toEqual([{ id: 'old', doc: expect.objectContaining({ n: 2, updatedAt: 'never' }) }])
  })

  it('throws a plain Error for a non-string _id', async () => {
    const { source, collection } = await setup()
    await collection.insertOne({ owner: 'u1', scope: 's1', n: 0, updatedAt: new Date(START), _n: 0, _tags: ['owner:u1'], _tv: 1 })
    const err = await pull(source, null).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(Error)
    expect(err).not.toBeInstanceOf(SyncError)
    expect((err as Error).message).toMatch(/_id must be a string/)
  })

  it('does not reset when the access list only differs by duplicates', async () => {
    const { source, put, settle } = await setup()
    await put(note('a'))
    settle()
    const one = await pull(source, null, 's1', { user: 'u1', groups: ['u1', 'u1'] })
    expect((await pull(source, one.checkpoint, 's1', { user: 'u1', groups: ['u1'] })).reset).toBeUndefined()
  })

  it('rejects fields with operators or non-number values at creation', () => {
    const collection = freshDb().collection('notes')
    const numbers = steppableNumbers(collection.db)
    const base = { collection, numbers, access: [{ field: 'owner', values: () => [] }] }
    expect(() => mongoSource<Ctx, Note>({ ...base, fields: { tags: { $slice: 2 } } })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ ...base, fields: { list: { $elemMatch: { a: 1 } } } })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ ...base, fields: { n: true } })).toThrow(Error)
    expect(() => mongoSource<Ctx, Note>({ ...base, fields: { n: 1 } })).not.toThrow()
  })

  it('resets on checkpoint times outside the Date range and numbers that are not safe integers', async () => {
    const { source, put, settle } = await setup()
    await put(note('a'))
    settle()
    const good = (await pull(source, null)).checkpoint as { ts: number; r: { n: number; id: string } }
    expect((await pull(source, { ...good, ts: 8.64e15 + 1 })).reset).toBe(true)
    expect((await pull(source, { ...good, ts: -8.64e15 - 1 })).reset).toBe(true)
    expect((await pull(source, { ...good, n: 2 ** 53 })).reset).toBe(true)
    expect((await pull(source, { ...good, r: { ...good.r, n: 2 ** 53 } })).reset).toBe(true)
    expect((await pull(source, good)).reset).toBeUndefined()
  })

  it('filter mode advances the removal position, so an active client is never reset by age', async () => {
    const { source, put, settle, clock } = await setup({
      access: undefined,
      scope: undefined,
      filter: (c: Ctx, scope: string | null) => ({ owner: c.user, scope }),
      accessVersion: () => 'v1',
    })
    await put(note('a'))
    settle()
    let res = await pull(source, null)
    for (let i = 0; i < 3; i++) {
      const before = (res.checkpoint as { ts: number }).ts
      clock.now += 20 * DAY
      res = await pull(source, res.checkpoint)
      expect(res.reset).toBeUndefined()
      expect((res.checkpoint as { ts: number }).ts).toBeGreaterThan(before)
    }
  })

  it('removedAt left out by fields still drives soft removal', async () => {
    const { source, put, settle, w } = await setup({ removedAt: 'removedAt', fields: { n: 1 } })
    await put(note('a', 3))
    settle()
    const first = await pull(source, null)
    expect(first.changes).toEqual([{ id: 'a', doc: { _id: 'a', n: 3, _n: expect.any(Number) } }])
    await w.updateOne({ _id: 'a' as any }, { $set: { removedAt: new Date() } })
    settle()
    expect((await pull(source, first.checkpoint)).changes).toEqual([{ id: 'a', deleted: true }])
  })

  it('end to end: createSync + createSyncServer + mongoSource reflects inserts, updates, scope moves and deletes', async () => {
    const { source, put, settle, w } = await setup()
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

describe('mongoSource snapshot phase', () => {
  const D = (d: number) => new Date(Date.UTC(2026, 0, d))
  const JAN = { day: { $gte: D(1), $lt: D(32) } }
  const isIncremental = (cp: unknown) => !!cp && typeof cp === 'object' && 'id' in cp

  async function seeded(docs: Document[], over: Partial<MongoSourceOptions<Ctx, Note>> = {}) {
    const db = freshDb()
    const collection = db.collection('notes')
    const m = explained(collection)
    const source = mongoSource<Ctx, Note>({
      collection: m.proxy,
      numbers: steppableNumbers(db),
      access: [{ field: 'owner', values: (c) => c.groups ?? [c.user] }],
      scope: (s) => (s === 'jan' ? JAN : throwInvalidScope()),
      now: () => START + DAY,
      ...over,
    })
    for (const key of source.requiredIndexes()) await collection.createIndex(key)
    // Tagged as a tracked write tags them; numbered 0, as by `backfill()`.
    const stamp = (d: Document) => ({ updatedAt: new Date(START), _n: 0, ...d, _tags: source.rules!.docTags(d), _tv: source.rules!.version })
    if (docs.length > 0) await collection.insertMany(docs.map(stamp))
    return { source, m, collection }
  }

  /** Pulls the snapshot phase to its end; returns the delivered ids in order and the incremental checkpoint. */
  async function load(
    s: { source: Awaited<ReturnType<typeof seeded>>['source']; m: ReturnType<typeof explained> },
    c: Ctx,
    scope: string | null,
    limit: number,
    o: { json?: boolean; from?: unknown } = {},
  ) {
    const seen: string[] = []
    let cp: unknown = o.from ?? null
    for (let i = 0; i < 10_000; i++) {
      s.m.begin()
      const res = await s.source.pull(c, { scope, checkpoint: cp, limit })
      expect(res.hasMore).toBe(true)
      expect(res.changes.length).toBeLessThanOrEqual(limit)
      seen.push(...live(res.changes))
      cp = o.json ? JSON.parse(JSON.stringify(res.checkpoint)) : res.checkpoint
      if (isIncremental(cp)) return { seen, cp }
    }
    throw new Error('snapshot did not finish')
  }

  function expectBounded(m: ReturnType<typeof explained>, inScope: number, limit: number, keyAllowance = 110) {
    expect(m.pages.length).toBeGreaterThan(0)
    for (const p of m.pages) {
      expect(p.docs).toBeLessThanOrEqual(limit + 10)
      expect(p.keys).toBeLessThanOrEqual(limit + keyAllowance)
      expect(p.stages).toContain('IXSCAN')
      expect(p.stages.filter((s) => s.includes('SORT'))).toEqual([])
    }
    const total = m.pages.reduce((n, p) => n + p.docs, 0)
    expect(total).toBeLessThanOrEqual(inScope + 10 * m.pages.length)
  }

  const pad = (i: number) => String(i).padStart(5, '0')
  const exactlyOnce = (seen: string[], expected: string[]) => {
    expect(new Set(seen).size).toBe(seen.length)
    expect([...seen].sort()).toEqual([...expected].sort())
  }

  it('one access value, 2 000 docs, default snapshotIndex: every page reads about one page of docs', async () => {
    const docs = Array.from({ length: 2000 }, (_, i) => ({ _id: `z${pad(i)}`, owner: 'u1' }))
    const s = await seeded(docs)
    const { seen } = await load(s, { user: 'u1' }, null, 200)
    exactlyOnce(seen, docs.map((d) => d._id))
    expect(seen).toEqual(docs.map((d) => d._id))
    expectBounded(s.m, 2000, 200)
    expect(s.m.pages.reduce((n, p) => n + p.docs, 0)).toBeLessThanOrEqual(2300)
  })

  it('one access value, scope on day with history before and after it: bounds stay tight to the end', async () => {
    const docs: Document[] = []
    for (let i = 0; i < 5000; i++) docs.push({ _id: `b${pad(i)}`, owner: 'u1', day: new Date(Date.UTC(2025, 0, 1 + (i % 300))) })
    for (let i = 0; i < 2000; i++) docs.push({ _id: `m${pad(i)}`, owner: 'u1', day: D(1 + (i % 28)) })
    for (let i = 0; i < 5000; i++) docs.push({ _id: `a${pad(i)}`, owner: 'u1', day: new Date(Date.UTC(2027, 0, 1 + (i % 300))) })
    const s = await seeded(docs, { snapshotIndex: { day: 1 } })
    const { seen } = await load(s, { user: 'u1' }, 'jan', 200)
    exactlyOnce(seen, docs.filter((d) => String(d._id).startsWith('m')).map((d) => String(d._id)))
    expectBounded(s.m, 2000, 200)
  })

  it('one access value, 1 500 docs on a single day of the scope: ties cost nothing extra', async () => {
    const docs: Document[] = []
    for (let i = 0; i < 5000; i++) docs.push({ _id: `b${pad(i)}`, owner: 'u1', day: new Date(Date.UTC(2025, 0, 1 + (i % 300))) })
    for (let i = 0; i < 1500; i++) docs.push({ _id: `m${pad(i)}`, owner: 'u1', day: D(7) })
    for (let i = 0; i < 5000; i++) docs.push({ _id: `a${pad(i)}`, owner: 'u1', day: new Date(Date.UTC(2027, 0, 1 + (i % 300))) })
    const s = await seeded(docs, { snapshotIndex: { day: 1 } })
    const { seen } = await load(s, { user: 'u1' }, 'jan', 200)
    exactlyOnce(seen, docs.filter((d) => String(d._id).startsWith('m')).map((d) => String(d._id)))
    expectBounded(s.m, 1500, 200)
  })

  it('300 access values, 500 docs in the scope among 5 000 outside it: exactly the 500, no sort', async () => {
    const owners = Array.from({ length: 300 }, (_, i) => `o${pad(i)}`)
    const docs: Document[] = []
    for (let i = 0; i < 5000; i++) docs.push({ _id: `x${pad(i)}`, owner: owners[i % 300], day: new Date(Date.UTC(2025, 0, 1 + (i % 28))) })
    for (let i = 0; i < 500; i++) docs.push({ _id: `y${pad(i)}`, owner: owners[i % 300], day: D(1 + (i % 28)) })
    const s = await seeded(docs, { snapshotIndex: { day: 1 } })
    const { seen } = await load(s, { user: 'x', groups: owners }, 'jan', 200)
    exactlyOnce(seen, docs.filter((d) => String(d._id).startsWith('y')).map((d) => String(d._id)))
    expectBounded(s.m, 500, 200, 310)
  })

  it('300 access values, default snapshotIndex, no scope: everything once, in index order, no sort', async () => {
    const owners = Array.from({ length: 300 }, (_, i) => `o${pad(i)}`)
    const docs = Array.from({ length: 900 }, (_, i) => ({ _id: `d${pad(i)}`, owner: owners[i % 300] }))
    const s = await seeded(docs)
    const { seen } = await load(s, { user: 'x', groups: owners }, null, 200)
    const order = [...docs].sort((p, q) => (p.owner === q.owner ? (p._id < q._id ? -1 : 1) : p.owner < q.owner ? -1 : 1))
    expect(seen).toEqual(order.map((d) => d._id))
    expectBounded(s.m, 900, 200, 310)
  })

  it('two snapshot fields with ties on the first and on both page exactly at limits 1, 2 and 3', async () => {
    const docs: Document[] = []
    let n = 0
    for (const a of [1, 2, 3]) for (const b of ['x', 'y']) for (let i = 0; i < 4; i++) docs.push({ _id: `d${pad(n++)}`, owner: 'u1', a, b })
    for (let i = 0; i < 5; i++) docs.push({ _id: `e${i}`, owner: 'u2', a: 1, b: 'x' })
    docs.push({ _id: 'z', owner: 'u3', a: 1, b: 'x' })
    for (const limit of [1, 2, 3]) {
      const s = await seeded(docs, { snapshotIndex: { a: 1, b: 1 } })
      const { seen } = await load(s, { user: 'x', groups: ['u1', 'u2'] }, null, limit)
      const expected = docs.filter((d) => d.owner !== 'u3').map((d) => String(d._id))
      expect(seen).toEqual(expected)
      expectBounded(s.m, expected.length, limit)
    }
  })

  it('a Date snapshot field survives a JSON round trip of the checkpoint', async () => {
    const docs: Document[] = []
    for (const d of [3, 4, 5]) for (let i = 0; i < 5; i++) docs.push({ _id: `d${d}-${i}`, owner: 'u1', day: D(d) })
    const s = await seeded(docs, { snapshotIndex: { day: 1 } })
    const first = await s.source.pull({ user: 'u1' }, { scope: 'jan', checkpoint: null, limit: 2 })
    expect((first.checkpoint as { s: unknown[] }).s).toEqual(['owner:u1', { $date: D(3).getTime() }, 'd3-1'])
    const { seen } = await load(s, { user: 'u1' }, 'jan', 2, { json: true })
    expect(seen).toEqual(docs.map((d) => d._id))
  })

  it('a snapshot field holding numbers, strings and Dates is read in index order, nothing skipped', async () => {
    const order = ['n1', 'n2', 'n3', 'sa', 'sb', 'sc', 'd1', 'd2', 'd3']
    const value: Record<string, unknown> = { n1: 1, n2: 2, n3: 3, sa: 'a', sb: 'b', sc: 'c', d1: D(1), d2: D(2), d3: D(3) }
    const shuffled = ['sb', 'd2', 'n3', 'sa', 'd1', 'n1', 'sc', 'd3', 'n2']
    const s = await seeded(shuffled.map((id) => ({ _id: id, owner: 'u1', day: value[id] })), { snapshotIndex: { day: 1 } })
    const { seen } = await load(s, { user: 'u1' }, null, 2)
    expect(seen).toEqual(order)
  })

  it('mixed types in the second snapshot field under one value of the first', async () => {
    const docs: Document[] = [
      { _id: 'a1', owner: 'u1', day: 1, slot: 1 },
      { _id: 'a2', owner: 'u1', day: 1, slot: 2 },
      { _id: 'a3', owner: 'u1', day: 1, slot: 'x' },
      { _id: 'a4', owner: 'u1', day: 1, slot: 'y' },
      { _id: 'a5', owner: 'u1', day: 1, slot: D(1) },
      { _id: 'a6', owner: 'u1', day: 1, slot: D(2) },
      { _id: 'b1', owner: 'u1', day: 2, slot: 1 },
      { _id: 'b2', owner: 'u1', day: 2, slot: 'x' },
      { _id: 'c1', owner: 'u2', day: 1, slot: D(1) },
    ]
    for (const limit of [1, 2, 3]) {
      const s = await seeded([...docs].reverse(), { snapshotIndex: { day: 1, slot: 1 } })
      const { seen } = await load(s, { user: 'x', groups: ['u1', 'u2'] }, null, limit)
      expect(seen).toEqual(docs.map((d) => d._id))
    }
  })

  it.each([
    ['true', true],
    ['null', null],
    ['missing', undefined],
  ])('a %s snapshot field past the cursor fails the pull, naming the doc and the field', async (_name, v) => {
    const docs: Document[] = [
      ...[1, 2, 3].map((n) => ({ _id: `d${n}`, owner: 'u1', day: n })),
      { _id: 'e1', owner: 'u2', day: 5 },
      { _id: 'bad', owner: 'u2', ...(v === undefined ? {} : { day: v }) },
    ]
    const s = await seeded(docs, { snapshotIndex: { day: 1 } })
    const pullAll = () => load(s, { user: 'x', groups: ['u1', 'u2'] }, null, 1)
    await expect(pullAll()).rejects.toThrow(/notes\/bad.*snapshot field day/)
  })

  it('the later-types step keeps tight index bounds', async () => {
    const docs: Document[] = []
    for (let i = 0; i < 5000; i++) docs.push({ _id: `a${pad(i)}`, owner: 'a', day: i % 2 ? i : D(1 + (i % 28)) })
    docs.push({ _id: 'm1', owner: 'm', day: 1 }, { _id: 'm2', owner: 'm', day: 2 })
    for (let i = 0; i < 10; i++) docs.push({ _id: `md${i}`, owner: 'm', day: D(1 + i) })
    for (let i = 0; i < 5000; i++) docs.push({ _id: `z${pad(i)}`, owner: 'z', day: i % 2 ? `s${i}` : D(1 + (i % 28)) })
    const s = await seeded(docs, { snapshotIndex: { day: 1 } })
    const limit = 2
    const { seen } = await load(s, { user: 'm' }, null, limit)
    expect(seen).toEqual(docs.filter((d) => d.owner === 'm').map((d) => d._id))
    const page = s.m.pages[1]
    expect(page.keys).toBeLessThanOrEqual(limit + 1 + page.finds)
    expect(page.docs).toBeLessThanOrEqual(limit + 1)
    expect(page.stages.filter((x) => x.includes('SORT'))).toEqual([])
  })

  it('a snapshot field that is missing, null or of an unsupported type fails the pull; mixed scalar types do not', async () => {
    const good = [{ _id: 'a', owner: 'u1', n: 1 }, { _id: 'b', owner: 'u1', n: 2 }]
    const bad: unknown[] = [undefined, null, new ObjectId(), true, { x: 1 }]
    // an array never gets in: `_tags` is the index's array already (MongoDB: cannot index parallel arrays)
    await expect(seeded([{ _id: 'c', owner: 'u1', n: [1, 2] }], { snapshotIndex: { n: 1 } })).rejects.toThrow(/parallel arrays/)
    for (const v of bad) {
      const s = await seeded([...good, { _id: 'c', owner: 'u1', ...(v === undefined ? {} : { n: v }) }], { snapshotIndex: { n: 1 } })
      const err = await s.source.pull({ user: 'u1' }, { scope: null, checkpoint: null, limit: 10 }).catch((e: unknown) => e)
      expect(err).toBeInstanceOf(Error)
      expect(err).not.toBeInstanceOf(SyncError)
      expect((err as Error).message).toMatch(/notes\/c: snapshot field n/)
    }
    // a string among numbers, also on a page after a cursor, is delivered in index order
    const mixed = await seeded(
      [{ _id: 'a', owner: 'u1', n: 1 }, { _id: 'b', owner: 'u2', n: 2 }, { _id: 'c', owner: 'u2', n: 'x' }],
      { snapshotIndex: { n: 1 } },
    )
    const c = { user: 'x', groups: ['u1', 'u2'] }
    const first = await mixed.source.pull(c, { scope: null, checkpoint: null, limit: 1 })
    expect(ids(first.changes)).toEqual(['a'])
    const rest = await mixed.source.pull(c, { scope: null, checkpoint: first.checkpoint, limit: 10 })
    expect(ids(rest.changes)).toEqual(['b', 'c'])
    // a missing value right after a cursor is a configuration error, not a reset
    const gap = await seeded([{ _id: 'a', owner: 'u1', n: 1 }, { _id: 'b', owner: 'u2' }], { snapshotIndex: { n: 1 } })
    const page1 = await gap.source.pull(c, { scope: null, checkpoint: null, limit: 1 })
    await expect(gap.source.pull(c, { scope: null, checkpoint: page1.checkpoint, limit: 1 })).rejects.toThrow(/notes\/b: snapshot field n/)
  })

  it('a checkpoint whose type no doc holds any more goes on without a reset', async () => {
    const docs = [...[1, 2, 3].map((n) => ({ _id: `d${n}`, owner: 'u1', n })), { _id: 'e1', owner: 'u2', n: 4 }]
    const s = await seeded(docs, { snapshotIndex: { n: 1 } })
    const c = { user: 'x', groups: ['u1', 'u2'] }
    const first = await s.source.pull(c, { scope: null, checkpoint: null, limit: 1 })
    expect(ids(first.changes)).toEqual(['d1'])
    // a migration turns the field into a Date while a client holds the old numeric cursor
    await s.collection.updateMany({}, [{ $set: { n: { $toDate: { $toLong: { $multiply: ['$n', 1000] } } } } }])
    const next = await s.source.pull(c, { scope: null, checkpoint: first.checkpoint, limit: 1 })
    expect(next.reset).toBeUndefined()
    const { seen } = await load(s, c, null, 1, { from: first.checkpoint })
    expect(new Set(seen)).toEqual(new Set(['d1', 'd2', 'd3', 'e1']))
  })

  it('fails clearly when the snapshot index does not exist', async () => {
    const collection = freshDb().collection('notes')
    const numbers = steppableNumbers(collection.db)
    await collection.insertOne({ _id: 'a', owner: 'u1', n: 1, updatedAt: new Date(START), _n: 0, _tags: ['owner:u1'], _tv: 1 } as Document)
    const source = mongoSource<Ctx, Note>({ collection, numbers, access: [{ field: 'owner', values: (c) => [c.user] }], snapshotIndex: { n: 1 } })
    // Each index missing alone: the version index, then the snapshot index.
    const [inc, snap, version] = source.requiredIndexes()
    await collection.createIndex(inc)
    const snapName = await collection.createIndex(snap)
    await expect(source.pull({ user: 'u1' }, { scope: null, checkpoint: null, limit: 10 })).rejects.toThrow(/\{"_tv":1,"_id":1\}.*requiredIndexes/)
    await expect(source.ids({ user: 'u1' }, { scope: null })[Symbol.asyncIterator]().next()).rejects.toThrow(/\{"_tv":1,"_id":1\}.*requiredIndexes/)
    await collection.dropIndex(snapName)
    await collection.createIndex(version)
    await expect(source.pull({ user: 'u1' }, { scope: null, checkpoint: null, limit: 10 })).rejects.toThrow(/requiredIndexes/)
  })

  it('a tampered snapshot checkpoint is answered with a reset and no query', async () => {
    const docs = [1, 2, 3].map((n) => ({ _id: `d${n}`, owner: 'u1', n, day: D(n) }))
    const s = await seeded(docs, { snapshotIndex: { n: 1, day: 1 } })
    const first = await s.source.pull({ user: 'u1' }, { scope: null, checkpoint: null, limit: 1 })
    const cp = first.checkpoint as { s: unknown[]; t: number; r: { at: number; id: string }; a: string }
    expect(cp.s).toEqual(['owner:u1', 1, { $date: D(1).getTime() }, 'd1'])
    const withS = (i: number, v: unknown) => ({ ...cp, s: cp.s.map((x, j) => (j === i ? v : x)) })
    const bad: unknown[] = [
      { ...cp, s: 'x' },
      { ...cp, s: [] },
      { ...cp, s: cp.s.slice(0, 3) },
      { ...cp, s: [...cp.s, 'extra'] },
      { ...cp, id: 'd1' },
      { ...cp, t: 'x' },
      { ...cp, r: { at: cp.r.at, id: 'zz' } },
      { ...cp, a: 5 },
      { ...cp, extra: 1 },
      withS(0, { $ne: 1 }),
      withS(0, 'u2'),
      withS(0, 7),
      withS(1, { $ne: 1 }),
      withS(1, { $gt: 0 }),
      withS(1, Infinity),
      withS(1, true),
      withS(1, null),
      withS(1, [1]),
      withS(2, { $date: 'x' }),
      withS(2, { $date: D(1).getTime(), x: 1 }),
      withS(2, { $date: 8.64e15 + 1 }),
      withS(3, 5),
      withS(3, { $gt: '' }),
    ]
    const reset = { changes: [], checkpoint: null, hasMore: true, reset: true }
    const before = s.m.finds()
    for (const b of bad) expect(await s.source.pull({ user: 'u1' }, { scope: null, checkpoint: b, limit: 1 })).toEqual(reset)
    expect(s.m.finds()).toBe(before)
    expect(ids((await s.source.pull({ user: 'u1' }, { scope: null, checkpoint: cp, limit: 1 })).changes)).toEqual(['d2'])
  })

  it('resets when the access list changes mid-snapshot, and when the removal position is too old', async () => {
    const { source, put, settle, clock } = await setup({ snapshotIndex: { n: 1 } })
    for (const n of [1, 2, 3]) await put(note(`d${n}`, n))
    settle()
    const first = await source.pull({ user: 'u1', groups: ['u1'] }, { scope: 's1', checkpoint: null, limit: 1 })
    expect('s' in (first.checkpoint as object)).toBe(true)
    const reset = { changes: [], checkpoint: null, hasMore: true, reset: true }
    expect(await source.pull({ user: 'u1', groups: ['u1', 'u2'] }, { scope: 's1', checkpoint: first.checkpoint, limit: 1 })).toEqual(reset)
    clock.now += 29 * DAY + 1
    expect(await source.pull({ user: 'u1', groups: ['u1'] }, { scope: 's1', checkpoint: first.checkpoint, limit: 1 })).toEqual(reset)
  })

  it('writes during the snapshot are right on the client once the stream drains', async () => {
    const { source, put, settle, clock, w } = await setup({ snapshotIndex: { n: 1 } })
    for (const [i, id] of ['a', 'b', 'c', 'd', 'e', 'f'].entries()) await put(note(id, i + 1))
    settle()
    const client = new Map<string, Note>()
    const apply = (changes: Change[]) => {
      for (const c of changes) {
        if ('deleted' in c) client.delete(c.id)
        if ('doc' in c) client.set(c.id, c.doc as Note)
      }
    }
    const page1 = await pull(source, null, 's1', ctx, 2)
    apply(page1.changes)
    expect(ids(page1.changes)).toEqual(['a', 'b'])
    clock.now += 1
    await put(note('g', 0)) // inserted behind the cursor
    await put(note('e', 0)) // moves behind the cursor before the snapshot reaches it
    await w.deleteOne({ _id: 'a' as any }) // already sent
    let cp = page1.checkpoint
    const drain = async () => {
      for (let i = 0; i < 50; i++) {
        const res = await pull(source, cp, 's1', ctx, 2)
        apply(res.changes)
        cp = res.checkpoint
        if (!res.hasMore) return
      }
      throw new Error('did not drain')
    }
    await drain()
    settle()
    await drain()
    expect([...client.keys()].sort()).toEqual(['b', 'c', 'd', 'e', 'f', 'g'])
    expect(client.get('e')!.n).toBe(0)
    expect(client.get('g')!.n).toBe(0)
  })

  it('the incremental phase starts at t0: a doc changed before the snapshot is not re-sent, one changed during it is', async () => {
    const { source, put, settle, clock } = await setup()
    for (const id of ['a', 'b', 'c']) await put(note(id))
    settle()
    const snapshot: string[] = []
    let res = await pull(source, null, 's1', ctx, 1)
    snapshot.push(...live(res.changes))
    clock.now += 1
    await put(note('c', 9))
    while (!isIncremental(res.checkpoint)) {
      res = await pull(source, res.checkpoint, 's1', ctx, 1)
      snapshot.push(...live(res.changes))
    }
    expect(snapshot).toEqual(['a', 'b', 'c'])
    settle()
    const incremental: Change[] = []
    for (let i = 0; i < 10; i++) {
      res = await pull(source, res.checkpoint, 's1', ctx, 1)
      incremental.push(...res.changes)
      if (!res.hasMore) break
    }
    expect(incremental).toEqual([{ id: 'c', doc: expect.objectContaining({ n: 9 }) }])
  })

  // 300 tracked writes each take about 3 s alone: past the default 5 s under the load of the whole suite.
  describe('a long access list in the incremental phase', { timeout: 30_000 }, () => {
    const owners = Array.from({ length: 450 }, (_, i) => `o${pad(i)}`)

    /**
     * 450 owners with 4 docs each, ids spread across owners; then 300 docs of 300 owners are edited through
     * `tracked()` in an order that interleaves the chunks of the access list, three edits at once. A number
     * taken first stays in flight, so the edits are all above the safe mark and the incremental phase reads them.
     */
    async function edited() {
      const clock = { now: START + DAY }
      const docs = owners.flatMap((owner, o) =>
        [0, 1, 2, 3].map((k) => ({ _id: `n${pad(((o * 4 + k) * 7919) % 1800)}`, owner, n: 0 })),
      )
      const s = await seeded(docs, { now: () => clock.now })
      await s.source.options.numbers.take('notes')
      const w = tracked(s.source)
      // Three edits per clock tick, of three different docs, written at once.
      for (let i = 0; i < 300; i += 3) {
        clock.now += 1
        await Promise.all([i, i + 1, i + 2].map((j) => w.updateOne({ _id: docs[((j * 101) % 300) * 4]._id as any }, { $set: { n: j + 1 } })))
      }
      return { ...s, clock, docs }
    }

    /** Pages the incremental phase from `cp` to its end; the ids of every page and its checkpoint. */
    async function drain(s: Awaited<ReturnType<typeof edited>>, groups: string[], cp: unknown, limit: number) {
      const pages: { ids: string[]; checkpoint: unknown }[] = []
      for (let i = 0; i < 1000; i++) {
        const res = await s.source.pull({ user: 'x', groups }, { scope: null, checkpoint: cp, limit })
        expect(res.changes.length).toBeLessThanOrEqual(limit)
        pages.push({ ids: ids(res.changes), checkpoint: res.checkpoint })
        cp = res.checkpoint
        if (!res.hasMore) return pages
      }
      throw new Error('did not drain')
    }

    const sorted = async (s: Awaited<ReturnType<typeof edited>>, groups: string[], cp: unknown) =>
      (
        await s.collection
          .find({ owner: { $in: groups }, _n: { $gt: (cp as { n: number }).n } })
          .sort({ _n: 1, _id: 1 })
          .toArray()
      ).map((d) => String(d._id))

    it('the incremental phase stays sort-free with 450 access values', async () => {
      const s = await edited()
      const { cp } = await load(s, { user: 'x', groups: owners }, null, 500)
      s.m.begin()
      const res = await s.source.pull({ user: 'x', groups: owners }, { scope: null, checkpoint: cp, limit: 50 })
      expect(res.changes).toHaveLength(50)
      const page = s.m.pages.at(-1)!
      expect(page.stages.filter((st) => st === 'SORT')).toEqual([]) // SORT_MERGE is fine
      expect(page.finds).toBe(6) // 450 / ACCESS_CHUNK, and the rules version check
      expect(page.docs).toBeLessThanOrEqual(5 * 51)
    })

    it('pages of a long access list equal one sorted read', async () => {
      const s = await edited()
      const { cp } = await load(s, { user: 'x', groups: owners }, null, 500)
      const pages = await drain(s, owners, cp, 7)
      const seen = pages.flatMap((p) => p.ids)
      const expected = await sorted(s, owners, cp)
      expect(expected).toHaveLength(300)
      expect(seen).toEqual(expected)
    })

    it.each([0, 100, 101])('an access list of %i values, one of them twice, pages like the deduplicated list', async (n) => {
      const s = await edited()
      // every third owner, so the list holds edited and untouched owners
      const list = owners.filter((_, i) => i % 3 === 0).concat(owners.filter((_, i) => i % 3 !== 0)).slice(0, n)
      // the repeat goes last, past the chunk boundary at 100: chunked as is, it would read its docs twice
      const twice = n > 0 ? [...list, list[0]] : []
      // no tags, no first load: the first pull ends the stream
      const cp = n === 0 ? (await s.source.pull({ user: 'x', groups: list }, { scope: null, checkpoint: null, limit: 500 })).checkpoint : (await load(s, { user: 'x', groups: list }, null, 500)).cp
      const plain = await drain(s, list, cp, 7)
      const doubled = await drain(s, twice, cp, 7)
      expect(doubled).toEqual(plain)
      expect(plain.flatMap((p) => p.ids)).toEqual(await sorted(s, list, cp))
    })

    it('ids of one number in two chunks merge in MongoDB order (UTF-8 bytes), not JavaScript order', async () => {
      // JavaScript puts U+1F600 (surrogates D83D DE00) before U+E000; UTF-8 puts U+E000 (EE..) before it (F0..)
      expect('\u{1F600}' < '').toBe(true)
      const s = await seeded([])
      const groups = owners.slice(0, 101)
      const { cp } = await load(s, { user: 'x', groups }, null, 10)
      // One write of two docs, one owner in each chunk of the access list.
      const numbers = s.source.options.numbers
      const number = await numbers.take('notes')
      await s.collection.insertMany([
        { _id: '\u{1F600}', owner: groups[0], n: 0, _n: number, _tags: [`owner:${groups[0]}`], _tv: 1 },
        { _id: '', owner: groups[100], n: 0, _n: number, _tags: [`owner:${groups[100]}`], _tv: 1 },
      ] as any[])
      await numbers.release('notes', number)
      const mongoOrder = (await s.collection.find({}).sort({ _n: 1, _id: 1 }).toArray()).map((d) => String(d._id))
      expect(mongoOrder).toEqual(['', '\u{1F600}'])
      const seen: string[] = []
      let checkpoint: unknown = cp
      for (let i = 0; i < 10; i++) {
        const res = await s.source.pull({ user: 'x', groups }, { scope: null, checkpoint, limit: 1 })
        seen.push(...ids(res.changes))
        checkpoint = res.checkpoint
        if (!res.hasMore) break
      }
      expect(seen).toEqual(mongoOrder)
    })
  })
})

describe('mongoSource by tags', () => {
  const reset = { changes: [], checkpoint: null, hasMore: true, reset: true }
  const idOf = (item: string | { id: string }) => (typeof item === 'string' ? item : item.id)
  // `kind: 'public'` tags a doc `public`; `ctx.also` are tags of the caller besides the owner rule's.
  const publicTags = { of: (d: Record<string, unknown>) => (d.kind === 'public' ? ['public'] : []), fields: ['kind'], values: (c: Ctx) => c.also ?? [] }

  /** Pulls a stream to its end; the ids of every page. */
  async function drain(source: Awaited<ReturnType<typeof setup>>['source'], c: Ctx, cp: unknown, limit: number, scope: string | null = 's1') {
    const pages: string[][] = []
    for (let i = 0; i < 10_000; i++) {
      const res = await source.pull(c, { scope, checkpoint: cp, limit })
      expect(res.reset).toBeUndefined()
      pages.push(ids(res.changes))
      cp = res.checkpoint
      if (!res.hasMore) return { pages, cp }
    }
    throw new Error('did not drain')
  }

  it('a doc is visible by any of its tags, and goes out without _tags and _tv whatever fields says', async () => {
    for (const fields of [undefined, { secret: 0 }, { n: 1, _tags: 1, _tv: 1 }]) {
      const { source, put, settle, collection } = await setup({ tags: publicTags, ...(fields ? { fields } : {}) })
      await put({ ...note('a'), kind: 'public', secret: 's' })
      await put(note('b'))
      settle()
      expect(await collection.findOne({ _id: 'a' as any })).toMatchObject({ _tags: ['owner:u1', 'public'], _tv: 1 })
      const own = await drain(source, { user: 'u1' }, null, 10)
      expect(own.pages.flat().sort()).toEqual(['a', 'b'])
      const res = await pull(source, null, 's1', { user: 'u2', also: ['public'] })
      expect(ids(res.changes)).toEqual(['a'])
      for (const c of res.changes) expect('doc' in c && Object.keys(c.doc).filter((k) => k === '_tags' || k === '_tv')).toEqual([])
      expect((await drain(source, { user: 'u2' }, null, 10)).pages.flat()).toEqual([])
      const listed: string[] = []
      for await (const item of source.ids({ user: 'u2', also: ['public'] }, { scope: 's1' })) listed.push(idOf(item))
      expect(listed).toEqual(['a'])
    }
  })

  it('a doc an upsert inserted, and one an update moved to another owner, are tagged: the version check passes and each reaches its owner', async () => {
    const { source, collection, settle } = await setup()
    const w = tracked(source)
    await w.updateOne({ _id: 'a' as any }, { $set: { owner: 'u1', scope: 's1', title: 'A' } }, { upsert: true })
    await w.insertOne(note('b'))
    await w.updateOne({ _id: 'b' as any }, { $set: { owner: 'u2' } })
    settle()
    expect(await collection.countDocuments({ _tags: '~retag' })).toBe(0)
    expect((await drain(source, { user: 'u1' }, null, 10)).pages.flat()).toEqual(['a'])
    expect((await drain(source, { user: 'u2' }, null, 10)).pages.flat()).toEqual(['b'])
  })

  it('an update moving a doc to another owner: the old owner gets a delete from its checkpoint, the new one the doc', async () => {
    const { source, collection, put, settle, db } = await setup()
    await put(note('a'))
    settle()
    const u1 = await drain(source, { user: 'u1' }, null, 10)
    const u2 = await drain(source, { user: 'u2' }, null, 10)
    expect([u1.pages.flat(), u2.pages.flat()]).toEqual([['a'], []])
    await tracked(source).updateOne({ _id: 'a' as any }, { $set: { owner: 'u2' } })
    settle()
    expect(await collection.findOne({ _id: 'a' as any })).toMatchObject({ owner: 'u2', _tags: ['owner:u2'] })
    expect((await db.collection('sync-removals').find({}).toArray()).map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u1']]])
    const old = await pull(source, u1.cp, 's1', { user: 'u1' })
    expect([deleted(old.changes), live(old.changes)]).toEqual([['a'], []])
    const now = await pull(source, u2.cp, 's1', { user: 'u2' })
    expect([deleted(now.changes), live(now.changes)]).toEqual([[], ['a']])
  })

  it('death in the middle: a tagging that never lands leaves the doc hidden; the old owner gets a delete, no one the doc', async () => {
    const { source, collection, put, settle } = await setup()
    await put(note('a'))
    settle()
    const u1 = await drain(source, { user: 'u1' }, null, 10)
    const u2 = await drain(source, { user: 'u2' }, null, 10)
    // Every stamp of the tagging misses.
    const failing = new Proxy(collection, {
      get(c, key) {
        if (key === 'updateOne') return async () => ({ acknowledged: true, matchedCount: 0, modifiedCount: 0, upsertedCount: 0, upsertedId: null })
        const v = Reflect.get(c, key)
        return typeof v === 'function' ? v.bind(c) : v
      },
    })
    const w = tracked({ options: { ...source.options, collection: failing } })
    await expect(w.updateOne({ _id: 'a' as any }, { $set: { owner: 'u2' } })).rejects.toMatchObject({ code: 'retry' })
    settle()
    expect(await collection.findOne({ _id: 'a' as any })).toMatchObject({ owner: 'u2', _tags: ['~retag'] })
    const old = await pull(source, u1.cp, 's1', { user: 'u1' })
    expect([deleted(old.changes), live(old.changes)]).toEqual([['a'], []])
    expect((await pull(source, u2.cp, 's1', { user: 'u2' })).changes).toEqual([])
    for (const user of ['u1', 'u2']) expect((await drain(source, { user }, null, 10)).pages.flat()).toEqual([])
  })

  it('a caller without tags gets an empty page that ends the stream, no error', async () => {
    const { source, put, settle } = await setup({ snapshotIndex: { n: 1 } })
    await put(note('a'))
    settle()
    const none = { user: 'x', groups: [] }
    const first = await pull(source, null, 's1', none)
    expect(first).toMatchObject({ changes: [], hasMore: false })
    expect(first.error).toBeUndefined()
    expect(first.checkpoint).not.toBeNull()
    expect(await pull(source, first.checkpoint, 's1', none)).toMatchObject({ changes: [], hasMore: false })
    const listed: unknown[] = []
    for await (const item of source.ids(none, { scope: 's1' })) listed.push(item)
    expect(listed).toEqual([])
  })

  it('the first load reads one tag at a time in sorted tag order; s[0] is the tag; a doc under two of them comes twice', async () => {
    const { source, w } = await setup({ snapshotIndex: { n: 1 } })
    await w.insertMany([
      { ...note('x1', 1), owner: 'b' },
      { ...note('y1', 2), owner: 'a' },
      { ...note('y2', 3), owner: 'a' },
      { ...note('z1', 0), owner: ['a', 'b'] },
    ] as Note[])
    const c = { user: 'x', groups: ['b', 'a'] }
    const first = await pull(source, null, 's1', c, 1)
    expect(ids(first.changes)).toEqual(['z1'])
    expect((first.checkpoint as { s: unknown[] }).s).toEqual(['owner:a', 0, 'z1'])
    const { pages } = await drain(source, c, first.checkpoint, 1)
    // owner:a in snapshot order (n, _id), then owner:b; the incremental phase sends nothing more
    expect([...ids(first.changes), ...pages.flat()]).toEqual(['z1', 'y1', 'y2', 'z1', 'x1'])
    // a position under a tag the caller no longer holds (the fingerprint unchanged) is reset
    const forged = { ...(first.checkpoint as object), s: ['owner:c', 0, 'z1'] }
    expect(await pull(source, forged, 's1', c, 1)).toEqual(reset)
  })

  it('250 tags: the first load sends every doc, at most once per tag; the incremental phase once per page and in all', async () => {
    const owners = Array.from({ length: 250 }, (_, i) => `o${String(i).padStart(3, '0')}`)
    const { source, w } = await setup()
    // Each doc under two owners: one in the first chunk of 100, the other 125 further (another chunk).
    const docs = Array.from({ length: 300 }, (_, i) => ({ ...note(`d${String(i).padStart(3, '0')}`), owner: [owners[i % 125], owners[(i % 125) + 125]] }))
    await w.insertMany(docs as unknown as Note[])
    const c = { user: 'x', groups: owners }
    const load = await drain(source, c, null, 40)
    const loaded = load.pages.flat()
    expect([...new Set(loaded)].sort()).toEqual(docs.map((d) => d._id))
    for (const id of new Set(loaded)) expect(loaded.filter((x) => x === id).length).toBeLessThanOrEqual(2)
    await w.updateMany({}, { $set: { n: 7 } })
    const inc = await drain(source, c, load.cp, 7)
    for (const page of inc.pages) expect(new Set(page).size).toBe(page.length)
    expect(inc.pages.flat()).toEqual(docs.map((d) => d._id))
  }, 30_000)

  it('resets when the caller tags change, and when rulesVersion changes', async () => {
    const s = await setup({ tags: publicTags })
    await s.put(note('a'))
    s.settle()
    const one = await drain(s.source, { user: 'u1' }, null, 10)
    expect((await pull(s.source, one.cp, 's1', { user: 'u1' })).reset).toBeUndefined()
    expect(await pull(s.source, one.cp, 's1', { user: 'u1', also: ['public'] })).toEqual(reset)
    // the same docs tagged under version 2 and read by a source of version 2
    await s.collection.updateMany({}, { $set: { _tv: 2 } })
    const v2 = mongoSource<Ctx, Note>({
      collection: s.collection,
      access: [{ field: 'owner', values: (c) => [c.user] }],
      tags: publicTags,
      rulesVersion: 2,
      scope: scopeFilter,
      membershipFields: ['scope'],
      removals: s.removals,
      numbers: s.source.options.numbers,
      now: () => s.clock.now,
    })
    expect(await v2.pull({ user: 'u1' }, { scope: 's1', checkpoint: one.cp, limit: 10 })).toEqual(reset)
    expect(ids((await v2.pull({ user: 'u1' }, { scope: 's1', checkpoint: null, limit: 10 })).changes)).toEqual(['a'])
  })

  it.each([
    ['_tv: 1', { _tv: 1 }],
    ['_tv: 3', { _tv: 3 }],
    ['no _tv', {}],
  ])('a doc tagged under other rules (%s) stops the collection with stale_rules, pull and ids() alike', async (_name, tv) => {
    const { source, collection, put, settle } = await setup({ rulesVersion: 2 })
    await put(note('a'))
    settle()
    expect(await collection.findOne({ _id: 'a' as any })).toMatchObject({ _tv: 2 })
    await collection.insertOne({ ...note('old'), updatedAt: new Date(START), _n: 0, _tags: ['owner:u1'], ...tv } as Document)
    const server = createSyncServer<Ctx>({ identify: (c) => c.user, sources: { notes: source } })
    const res = await server.pull(ctx, { clientId: 'c', limit: 10, streams: [{ collection: 'notes', scope: 's1', checkpoint: null }] })
    expect(res.streams[0].error).toEqual({ code: 'stale_rules', message: expect.stringMatching(/notes.*retag\(\)/) })
    const err = await (async () => {
      for await (const _ of source.ids(ctx, { scope: 's1' })) void _
    })().catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err).toMatchObject({ code: 'stale_rules', message: expect.stringMatching(/notes.*retag\(\)/) })
    await expect(server.digest(ctx, { collection: 'notes', scope: 's1', want: 'total' })).rejects.toMatchObject({ code: 'stale_rules' })
  })

  it('a doc written under other rules after the request checked the version is refused by the read that meets it', async () => {
    const { source, collection, put, settle } = await setup()
    await put(note('a', 0, 's1'))
    await put(note('b', 0, 's2'))
    settle()
    // One server request: its first stream read checks the version (the collection is clean) and the check holds
    // for the request.
    const memo = {}
    expect(ids((await source.pull(ctx, { scope: 's1', checkpoint: null, limit: 10, memo })).changes)).toEqual(['a'])
    // A process of another release writes meanwhile, tagged by its rules: the caller's tag on a doc it may not see.
    await collection.insertOne({ ...note('old', 0, 's2', 'u2'), updatedAt: new Date(START), _n: 0, _tags: ['owner:u1'], _tv: 7 } as Document)
    await expect(source.pull(ctx, { scope: 's2', checkpoint: null, limit: 10, memo })).rejects.toMatchObject({ code: 'stale_rules' })
    const listed = (async () => {
      for await (const _ of source.ids(ctx, { scope: 's2', memo })) void _
    })()
    await expect(listed).rejects.toMatchObject({ code: 'stale_rules' })
  })

  it('checks the rules version once per server request', async () => {
    const { source, collection, put, settle } = await setup()
    await put(note('a', 0, 's1'))
    await put(note('b', 0, 's2'))
    settle()
    const finds: Document[] = []
    const spy = new Proxy(collection, {
      get(c, key) {
        if (key !== 'find') return Reflect.get(c, key)
        return (filter: Document, opts?: Document) => {
          finds.push(filter)
          return c.find(filter, opts)
        }
      },
    })
    const spied = mongoSource<Ctx, Note>({
      collection: spy,
      access: [{ field: 'owner', values: (c) => [c.user] }],
      scope: scopeFilter,
      membershipFields: ['scope'],
      removals: source.options.removals,
      numbers: source.options.numbers,
      now: source.options.now,
    })
    const server = createSyncServer<Ctx>({ identify: (c) => c.user, sources: { notes: spied } })
    const streams = ['s1', 's2'].map((scope) => ({ collection: 'notes', scope, checkpoint: null }))
    await server.pull(ctx, { clientId: 'c', limit: 10, streams })
    const checks = () => finds.filter((f) => '_tv' in f).length
    expect(checks()).toBe(1)
    await server.pull(ctx, { clientId: 'c', limit: 10, streams })
    expect(checks()).toBe(2)
  })

  it('a doc carrying ~retag reaches no one and fails nothing', async () => {
    const { source, collection, put, settle } = await setup({ tags: { ...publicTags, values: () => ['~retag', 'public'] } })
    await put(note('a'))
    await collection.insertOne({ ...note('hidden'), updatedAt: new Date(START), _n: 0, _tags: ['~retag'], _tv: 1 } as Document)
    settle()
    for (const c of [{ user: 'u1' }, { user: 'u2' }]) {
      const { pages } = await drain(source, c, null, 10)
      expect(pages.flat()).toEqual(c.user === 'u1' ? ['a'] : [])
      const listed: string[] = []
      for await (const item of source.ids(c, { scope: 's1' })) listed.push(idOf(item))
      expect(listed).toEqual(c.user === 'u1' ? ['a'] : [])
    }
  })
})

describe('compareIds', () => {
  it('orders by UTF-8 bytes, as MongoDB does', () => {
    expect(compareIds('', '\u{1F600}')).toBeLessThan(0)
    expect(compareIds('\u{1F600}', '')).toBeGreaterThan(0)
    expect(compareIds('', '\u{1F600}')).toBeLessThan(0)
    expect(compareIds('a', 'a')).toBe(0)
    expect(compareIds('a', 'b')).toBeLessThan(0)
  })
})

describe('mongoSource removal log narrowed to the scope', () => {
  const months: Record<string, [string, string]> = { mar: ['2026-03', '2026-04'], dec: ['2026-12', '2027-01'] }
  const monthScope = (s: string) => {
    const range = months[s]
    if (!range) throw new SyncError('invalid_scope')
    return { day: { $gte: range[0], $lt: range[1] } }
  }
  const dayNote = (_id: string, day: string, extra: Record<string, unknown> = {}) =>
    ({ _id, owner: 'u1', day, n: 0, ...extra }) as unknown as Note

  /** Both month streams loaded and drained, then `edit`, then one more pull of each: what each received. */
  async function twoMonths(
    edit: (s: Awaited<ReturnType<typeof setup>>) => Promise<void>,
    over: Partial<MongoSourceOptions<Ctx, Note>> = {},
    docs: Note[] = [dayNote('m', '2026-03-05'), dayNote('d', '2026-12-05')],
  ) {
    const s = await setup({ scope: monthScope, membershipFields: ['day'], ...over })
    for (const d of docs) await s.put(d)
    s.settle()
    const cps: Record<string, unknown> = {}
    for (const scope of ['mar', 'dec']) cps[scope] = (await pull(s.source, null, scope)).checkpoint
    await edit(s)
    s.settle()
    const out: Record<string, Change[]> = {}
    for (const scope of ['mar', 'dec']) out[scope] = (await pull(s.source, cps[scope], scope)).changes
    return out
  }

  it('a removal reaches only the stream of the scope the doc was in', async () => {
    const got = await twoMonths(async ({ w }) => void (await w.deleteOne({ _id: 'm' as any })))
    expect(got.mar).toEqual([{ id: 'm', deleted: true }])
    expect(got.dec).toEqual([])
  })

  it('a move from December to March: December gets deleted, March the doc and no deleted', async () => {
    const got = await twoMonths(async ({ w }) => void (await w.updateOne({ _id: 'd' as any }, { $set: { day: '2026-03-20' } })))
    expect(got.dec).toEqual([{ id: 'd', deleted: true }])
    expect(live(got.mar)).toEqual(['d'])
    expect(deleted(got.mar)).toEqual([])
  })

  it('a static filter narrows the log too: a removed doc it never matched reaches nobody', async () => {
    const got = await twoMonths(
      async ({ w }) => void (await w.deleteOne({ _id: 'p' as any })),
      { filter: { kind: 'public' }, membershipFields: ['day', 'kind'] },
      [dayNote('m', '2026-03-05', { kind: 'public' }), dayNote('p', '2026-03-06', { kind: 'private' })],
    )
    expect(got).toEqual({ mar: [], dec: [] })
  })

  it('a static filter reading a field outside membershipFields fails at creation, naming the field', () => {
    const db = freshDb()
    const removals = mongoRemovals(db)
    const base = { collection: db.collection('notes'), numbers: steppableNumbers(db), access: [{ field: 'owner', values: () => ['u1'] }], membershipFields: ['day'] }
    expect(() => mongoSource<Ctx, Note>({ ...base, removals, filter: { kind: 'public' } })).toThrow(
      'notes: scope or filter reads kind, add it to membershipFields',
    )
    // without a removal log nothing is narrowed: no requirement
    expect(() => mongoSource<Ctx, Note>({ ...base, filter: { kind: 'public' } })).not.toThrow()
  })

  it('a pull without the required indexes fails, pointing at requiredIndexes() and keeping the server error', async () => {
    const db = freshDb()
    const source = mongoSource<Ctx, Note>({ collection: db.collection('notes'), numbers: steppableNumbers(db), access: [{ field: 'owner', values: () => ['u1'] }] })
    // on a collection that does not exist yet any hint passes
    await db.collection('notes').insertOne({ ...note('a'), updatedAt: new Date(START), _n: 0, _tags: ['owner:u1'], _tv: 1 } as any)
    const err = await source.pull(ctx, { scope: null, checkpoint: null, limit: 10 }).catch((e: unknown) => e)
    expect((err as Error).message).toMatch(/^notes: index .* is missing, create requiredIndexes\(\)$/)
    expect((err as Error).cause).toMatchObject({ name: 'MongoServerError', code: 2 })
  })

  it('a dotted membershipFields entry fails at creation, naming it', () => {
    const db = freshDb()
    const base = { collection: db.collection('notes'), numbers: steppableNumbers(db), access: [{ field: 'owner', values: () => ['u1'] }] }
    expect(() => mongoSource<Ctx, Note>({ ...base, membershipFields: ['day', 'place.city'] })).toThrow(
      'mongoSource: membershipFields entry place.city must be a top-level field',
    )
    expect(() => mongoSource<Ctx, Note>({ ...base, membershipFields: ['day', 'place'] })).not.toThrow()
  })

  it('a scope reading a field outside membershipFields fails the pull, naming the field', async () => {
    const { source } = await setup({ scope: (s) => ({ kind: s }), membershipFields: ['day'] })
    const err = await pull(source, null, 'public').catch((e: unknown) => e)
    expect(err).toBeInstanceOf(Error)
    expect(err).not.toBeInstanceOf(SyncError)
    expect((err as Error).message).toBe('notes: scope or filter reads kind, add it to membershipFields')
  })

  it('an event of the old format, without fields, reaches every scope', async () => {
    const got = await twoMonths(async ({ db, clock, source }) => {
      const n = await source.options.numbers.take('notes')
      await db.collection('sync-removals').insertOne({ collection: 'notes', id: 'm', tags: ['owner:u1'], n, at: new Date(clock.now) })
      await db.collection('notes').deleteOne({ _id: 'm' as any })
      await source.options.numbers.release('notes', n)
    })
    expect(got.mar).toEqual([{ id: 'm', deleted: true }])
    expect(got.dec).toEqual([{ id: 'm', deleted: true }])
  })

  /** Streams of `scopes` loaded and drained, then `edit`, then one more pull of each: the deleted ids each received. */
  async function streams(
    scopes: Record<string, Document>,
    docs: Note[],
    edit: (s: Awaited<ReturnType<typeof setup>>) => Promise<void>,
    membershipFields: string[],
  ) {
    const s = await setup({ scope: (name) => scopes[name] ?? throwInvalidScope(), membershipFields })
    for (const d of docs) await s.put(d)
    s.settle()
    const cps: Record<string, unknown> = {}
    for (const name of Object.keys(scopes)) cps[name] = (await pull(s.source, null, name)).checkpoint
    await edit(s)
    s.settle()
    const out: Record<string, string[]> = {}
    for (const name of Object.keys(scopes)) out[name] = deleted((await pull(s.source, cps[name], name)).changes)
    return out
  }
  const doc = (d: Record<string, unknown>) => ({ owner: 'u1', n: 0, ...d }) as unknown as Note

  it('a doc without the field is removed: a scope { f: null } gets the deleted, a scope { f: x } does not', async () => {
    const got = await streams(
      { none: { f: null }, x: { f: 'x' } },
      [doc({ _id: 'a' }), doc({ _id: 'b', f: 'x' })],
      async ({ w }) => void (await w.deleteOne({ _id: 'a' as any })),
      ['f'],
    )
    expect(got).toEqual({ none: ['a'], x: [] })
  })

  it('a scope on a dotted path matches the logged value of its root field', async () => {
    const got = await streams(
      { x: { 'place.city': 'x' } },
      [doc({ _id: 'a', place: { city: 'x' } }), doc({ _id: 'b', place: { city: 'y' } })],
      async ({ w }) => {
        await w.deleteOne({ _id: 'a' as any })
        await w.deleteOne({ _id: 'b' as any })
      },
      ['place'],
    )
    expect(got).toEqual({ x: ['a'] })
  })

  it('an event logged before a field joined membershipFields reaches a scope on that field; one logged after is narrowed', async () => {
    const scopes: Record<string, Document> = { pub: { kind: 'public' }, priv: { kind: 'private' } }
    const s = await setup({ scope: (name) => scopes[name] ?? throwInvalidScope(), membershipFields: ['kind'] })
    for (const id of ['a', 'b']) await s.put(doc({ _id: id, kind: 'public' }))
    s.settle()
    const cps: Record<string, unknown> = {}
    for (const name of Object.keys(scopes)) cps[name] = (await pull(s.source, null, name)).checkpoint
    // `a` is removed by a writer configured before `kind` was added to membershipFields
    await tracked({ options: { ...s.source.options, membershipFields: [] } }).deleteOne({ _id: 'a' as any })
    await s.w.deleteOne({ _id: 'b' as any })
    const events = await s.db
      .collection('sync-removals')
      .find({}, { projection: { _id: 0, id: 1, tags: 1, fields: 1, logged: 1 } })
      .sort({ id: 1 })
      .toArray()
    expect(events).toEqual([
      { id: 'a', tags: ['owner:u1'], fields: {}, logged: [] },
      { id: 'b', tags: ['owner:u1'], fields: { kind: 'public' }, logged: ['kind'] },
    ])
    s.settle()
    const got: Record<string, string[]> = {}
    for (const name of Object.keys(scopes)) got[name] = deleted((await pull(s.source, cps[name], name)).changes)
    expect(got).toEqual({ pub: ['a', 'b'], priv: ['a'] })
  })

  it('a scope filter with $expr does not narrow the log: the removal reaches both streams', async () => {
    const got = await twoMonths(async ({ w }) => void (await w.deleteOne({ _id: 'm' as any })), {
      scope: (s) => ({ $and: [monthScope(s), { $expr: { $eq: ['$owner', 'u1'] } }] }),
    })
    expect(got.mar).toEqual([{ id: 'm', deleted: true }])
    expect(got.dec).toEqual([{ id: 'm', deleted: true }])
  })
})
