import { describe, expect, it } from 'vitest'
import { steppableNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { TagError, tagRules } from '../src/server-mongo/tags'
import { tracked, type TrackedTarget } from '../src/server-mongo/tracked'
import { writeHooks } from '../src/server-mongo/write-hooks'
import { useMongoReplSet } from './support/mongo'

const freshDb = useMongoReplSet()
/** The tags a tracked write gives a doc of `owner`. */
const tagsOf = (owner: string) => ({ _tags: [`owner:${owner}`], _tv: 1 })

function setup() {
  const db = freshDb()
  const removals = mongoRemovals(db, { now: () => 1_000 })
  const numbers = steppableNumbers(db)
  const calls = { find: 0 }
  const real = db.collection('notes')
  const collection = new Proxy(real, {
    get(c, key) {
      if (key === 'find') calls.find++
      const v = Reflect.get(c, key)
      return typeof v === 'function' ? v.bind(c) : v
    },
  })
  const target: TrackedTarget = {
    options: { collection, rules: tagRules({ access: [{ field: 'owner', values: () => [] }] }), updatedAt: 'updatedAt', membershipFields: ['scope'], removals, numbers, numberField: '_n', now: () => 5_000 },
  }
  const signals: string[][] = []
  const t = tracked(target, { signal: (k) => signals.push([...k].sort()) })
  const events = () => db.collection('sync-removals').find({}).toArray()
  /** Inserts docs past tracking, tagged as a tracked write would tag them. */
  const put = (...docs: Record<string, any>[]) => real.insertMany(docs.map((d) => ({ ...d, ...tagsOf(d.owner) })))
  return { t, real, put, calls, signals, events, target }
}

describe('tracked replacement', () => {
  it('replaceOne stamps updatedAt and keeps the _id', async () => {
    const { t, real, put } = setup()
    await put({ _id: 'a', owner: 'u1', title: 'old', extra: 1 })
    expect(await t.replaceOne({ _id: 'a' as any }, { owner: 'u1', title: 'new' })).toBe(1)
    expect(await real.findOne({ _id: 'a' as any })).toEqual({
      _id: 'a', owner: 'u1', title: 'new', updatedAt: new Date(5_000), _n: expect.any(Number), ...tagsOf('u1'),
    })
  })

  it('replaceOne without a move reads nothing more and logs nothing', async () => {
    const { t, put, calls, signals, events } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a' })
    calls.find = 0
    await t.replaceOne({ _id: 'a' as any }, { owner: 'u1', scope: 'a', title: 'x' })
    expect(calls.find).toBe(0)
    expect(await events()).toEqual([])
    expect(signals).toEqual([['owner:u1']])
  })

  it('replaceOne that changes the field of a rule logs the old tags, tags the doc anew and signals both', async () => {
    const { t, real, put, signals, events } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a' })
    await t.replaceOne({ _id: 'a' as any }, { owner: 'u2', scope: 'a' })
    const ev = await events()
    expect(ev).toHaveLength(1)
    expect(ev[0]).toMatchObject({ id: 'a', tags: ['owner:u1'] })
    expect(await real.findOne({ _id: 'a' as any })).toMatchObject(tagsOf('u2'))
    expect(signals.flat().sort()).toEqual(['owner:u1', 'owner:u2'])
  })

  it('replaceOne that drops the scope field logs the move', async () => {
    const { t, put, events } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a' })
    await t.replaceOne({ _id: 'a' as any }, { owner: 'u1' })
    expect(await events()).toHaveLength(1)
  })

  it("a replacement without an _id keeps the tag of an _id rule and logs no departure; an upsert replace inserts with it", async () => {
    const { real, target, signals, events } = setup()
    const rules = tagRules({ access: [{ field: '_id', values: () => [] }] })
    const t = tracked({ options: { ...target.options, rules } }, { signal: (k) => signals.push([...k].sort()) })
    await t.insertOne({ _id: 'u1', name: 'a' })
    expect(await real.findOne({ _id: 'u1' as any })).toMatchObject({ _tags: ['_id:u1'] })
    expect(await t.replaceOne({ _id: 'u1' as any }, { name: 'b' })).toBe(1)
    expect(await real.findOne({ _id: 'u1' as any })).toMatchObject({ name: 'b', _tags: ['_id:u1'], _tv: 1 })
    expect(await events()).toEqual([])
    expect(await t.replaceOne({ _id: 'u2' as any }, { name: 'c' }, { upsert: true })).toBe(1)
    expect(await real.findOne({ _id: 'u2' as any })).toMatchObject({ name: 'c', _tags: ['_id:u2'], _tv: 1 })
    // The bare replacement form of updateOne goes the same way.
    expect(await t.updateOne({ _id: 'u3' as any }, { name: 'd' } as any, { upsert: true })).toBe(1)
    expect(await real.findOne({ _id: 'u3' as any })).toMatchObject({ _tags: ['_id:u3'] })
    expect(await events()).toEqual([])
    expect(signals).toEqual([['_id:u1'], ['_id:u1'], ['_id:u2'], ['_id:u3']])
  })

  it('replaceOne cannot set the tags itself: the rules tag the doc', async () => {
    const { t, real, put } = setup()
    await put({ _id: 'a', owner: 'u1' })
    await t.replaceOne({ _id: 'a' as any }, { owner: 'u1', _tags: ['owner:u9'], _tv: 7 })
    expect(await real.findOne({ _id: 'a' as any })).toMatchObject(tagsOf('u1'))
  })

  it('updateOne with a document without operators replaces', async () => {
    const { t, real, put, events } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a', gone: 1 })
    expect(await t.updateOne({ _id: 'a' as any }, { owner: 'u2', scope: 'a' } as any)).toBe(1)
    expect(await real.findOne({ _id: 'a' as any })).toEqual({
      _id: 'a', owner: 'u2', scope: 'a', updatedAt: new Date(5_000), _n: expect.any(Number), ...tagsOf('u2'),
    })
    expect(await events()).toHaveLength(1)
  })

  it('replaceOne returns 0 and writes nothing when no doc matches', async () => {
    const { t, real, signals } = setup()
    expect(await t.replaceOne({ _id: 'nope' as any }, { owner: 'u1' })).toBe(0)
    expect(await real.countDocuments()).toBe(0)
    expect(signals).toEqual([])
  })

  it('replace throws on a doc with an operator key', () => {
    const { target } = setup()
    const hooks = writeHooks(target)
    expect(() => hooks.replace({ $set: {} }, { n: 1 })).toThrow('replacement document required')
    expect(() => hooks.replace([] as any, { n: 1 })).toThrow('replacement document required')
    expect(() => hooks.update({ title: 'x' }, { n: 1 })).toThrow('operator update required')
  })
})

function spied(real: any) {
  const calls: Record<string, number> = {}
  const collection = new Proxy(real, {
    get(c, key) {
      if (typeof key === 'string') calls[key] = (calls[key] ?? 0) + 1
      const v = Reflect.get(c, key)
      return typeof v === 'function' ? v.bind(c) : v
    },
  })
  const driverCalls = () => Object.entries(calls).filter(([k]) => k !== 'collectionName').reduce((n, [, v]) => n + v, 0)
  const reads = () => (calls.find ?? 0) + (calls.findOne ?? 0)
  const reset = () => {
    for (const k of Object.keys(calls)) delete calls[k]
  }
  return { collection, calls, driverCalls, reads, reset }
}

function setupSpied() {
  const base = setup()
  const spy = spied(base.real)
  const t = tracked({ options: { ...base.target.options, collection: spy.collection } }, { signal: (k) => base.signals.push([...k].sort()) })
  return { ...base, t, spy }
}

describe('tracked upsert', () => {
  it("upsert inserts with a stamped updatedAt, tags the doc and signals its tags, and logs nothing", async () => {
    const { t, real, signals, events } = setup()
    expect(await t.updateOne({ _id: 'n1' as any }, { $set: { owner: 'u1', scope: 'a', title: 't' } }, { upsert: true })).toBe(1)
    expect(await real.findOne({ _id: 'n1' as any })).toEqual({
      _id: 'n1', owner: 'u1', scope: 'a', title: 't', updatedAt: new Date(5_000), _n: expect.any(Number), ...tagsOf('u1'),
    })
    expect(signals).toEqual([['owner:u1']])
    expect(await events()).toEqual([])
  })

  it('upsert on an existing doc behaves as updateOne', async () => {
    const { t, real, put, signals, events } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a' })
    expect(await t.updateOne({ _id: 'a' as any }, { $set: { owner: 'u2' } }, { upsert: true })).toBe(1)
    expect(await real.countDocuments()).toBe(1)
    expect(await real.findOne({ _id: 'a' as any })).toEqual({ _id: 'a', owner: 'u2', scope: 'a', updatedAt: new Date(5_000), _n: expect.any(Number), ...tagsOf('u2') })
    expect((await events())[0]).toMatchObject({ id: 'a', tags: ['owner:u1'] })
    expect(signals.flat().sort()).toEqual(['owner:u1', 'owner:u2'])
  })

  it('upsert takes the _id from $setOnInsert', async () => {
    const { t, real, signals } = setup()
    expect(await t.updateOne({ owner: 'u3', title: 'x' }, { $set: { scope: 'a' }, $setOnInsert: { _id: 'n2', updatedAt: new Date(1) } } as any, { upsert: true })).toBe(1)
    expect(await real.findOne({ _id: 'n2' as any })).toEqual({
      _id: 'n2', owner: 'u3', title: 'x', scope: 'a', updatedAt: new Date(5_000), _n: expect.any(Number), ...tagsOf('u3'),
    })
    expect(signals).toEqual([['owner:u3']])
  })

  it('upsert without a string _id throws before any driver call', async () => {
    const { t, real, spy } = setupSpied()
    spy.reset()
    await expect(t.updateOne({ owner: 'u1' }, { $set: { title: 'x' } }, { upsert: true })).rejects.toMatchObject({
      code: 'bad_request',
      message: 'upsert needs a string _id in the filter or in $setOnInsert',
    })
    await expect(t.findOneAndUpdate({ owner: 'u1' }, { $set: { title: 'x' } }, { upsert: true })).rejects.toMatchObject({ code: 'bad_request' })
    expect(spy.driverCalls()).toBe(0)
    expect(await real.countDocuments()).toBe(0)
  })

  it('updateMany with upsert throws before any driver call', async () => {
    const { t, spy } = setupSpied()
    spy.reset()
    await expect(t.updateMany({ _id: 'a' as any }, { $set: { title: 'x' } }, { upsert: true } as any)).rejects.toThrow('updateMany: upsert is not supported')
    expect(spy.driverCalls()).toBe(0)
  })

  it("replaceOne with upsert inserts the doc tagged and signals its tags", async () => {
    const { t, real, signals } = setup()
    expect(await t.replaceOne({ _id: 'r1' as any }, { owner: 'u1', title: 't' }, { upsert: true })).toBe(1)
    expect(await real.findOne({ _id: 'r1' as any })).toEqual({
      _id: 'r1', owner: 'u1', title: 't', updatedAt: new Date(5_000), _n: expect.any(Number), ...tagsOf('u1'),
    })
    expect(signals).toEqual([['owner:u1']])
    expect(await t.updateOne({ owner: 'u2' }, { _id: 'r2', owner: 'u2' } as any, { upsert: true })).toBe(1)
    expect(await real.findOne({ _id: 'r2' as any })).toMatchObject({ owner: 'u2', ...tagsOf('u2') })
    expect(signals).toEqual([['owner:u1'], ['owner:u2']])
  })

  it('replaceOne with upsert without a string _id throws before any driver call', async () => {
    const { t, spy } = setupSpied()
    spy.reset()
    await expect(t.replaceOne({ owner: 'u1' }, { owner: 'u1' }, { upsert: true })).rejects.toMatchObject({ code: 'bad_request' })
    expect(spy.driverCalls()).toBe(0)
  })
})

describe('tracked findOneAndUpdate / findOneAndDelete / insertMany', () => {
  it('findOneAndUpdate returns the doc before by default and the doc after on request', async () => {
    const { t, put } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a', title: 'old' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { title: 'mid' } })).toEqual({ _id: 'a', owner: 'u1', scope: 'a', title: 'old', ...tagsOf('u1') })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { title: 'new' } }, { returnDocument: 'after' })).toEqual({
      _id: 'a', owner: 'u1', scope: 'a', title: 'new', updatedAt: new Date(5_000), _n: expect.any(Number), ...tagsOf('u1'),
    })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { owner: 'u2' } }, { returnDocument: 'after' })).toMatchObject({ owner: 'u2' })
  })

  it("findOneAndUpdate honours the caller's projection", async () => {
    const { t, put } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a', title: 'old', body: 'b' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { owner: 'u2' } }, { projection: { title: 1 } })).toEqual({ _id: 'a', title: 'old' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { owner: 'u3' } }, { projection: { title: 1, _id: 0 }, returnDocument: 'after' })).toEqual({ title: 'old' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { title: 'x' } }, { projection: { owner: 0, body: 0, _tags: 0, _tv: 0 } })).toEqual({
      _id: 'a', scope: 'a', title: 'old', updatedAt: new Date(5_000), _n: expect.any(Number),
    })
  })

  it('findOneAndUpdate rejects a projection reaching inside a tracked field before any driver call', async () => {
    const { t, spy } = setupSpied()
    spy.reset()
    await expect(t.findOneAndUpdate({ _id: 'a' as any }, { $set: { title: 'x' } }, { projection: { 'scope.x': 1 } })).rejects.toThrow(
      'the projection must not reach inside the tracked field scope',
    )
    expect(spy.driverCalls()).toBe(0)
  })

  it('findOneAndUpdate that moves the doc logs the move', async () => {
    const { t, put, signals, events } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { scope: 'b' } }, { returnDocument: 'after' })).toEqual({
      _id: 'a', owner: 'u1', scope: 'b', updatedAt: new Date(5_000), _n: expect.any(Number), ...tagsOf('u1'),
    })
    const ev = await events()
    expect(ev).toHaveLength(1)
    expect(ev[0]).toMatchObject({ id: 'a', tags: ['owner:u1'], fields: { scope: 'a' } })
    expect(signals.flat()).toContain('owner:u1')
  })

  it('findOneAndUpdate reads once: the doc before the write; the write answers the doc after; tagging reads once more', async () => {
    const { t, put, spy } = setupSpied()
    await put({ _id: 'a', owner: 'u1', scope: 'a', title: 't' })
    for (const opts of [{}, { returnDocument: 'after' as const }, { projection: { title: 1 } }, { projection: { title: 1 }, returnDocument: 'after' as const }]) {
      for (const [u, reads] of [[{ $set: { title: 'x' } }, 1], [{ $set: { owner: 'u2' } }, 2], [{ $set: { owner: 'u1' } }, 2]] as const) {
        spy.reset()
        await t.findOneAndUpdate({ _id: 'a' as any }, u, opts)
        expect(spy.reads()).toBe(reads)
      }
    }
    spy.reset()
    await t.findOneAndUpdate({ _id: 'b' as any }, { $set: { owner: 'u5' } }, { upsert: true, returnDocument: 'after' })
    expect(spy.reads()).toBe(2)
    spy.reset()
    await t.findOneAndUpdate({ _id: 'c' as any }, { $set: { owner: 'u6' } }, { upsert: true })
    expect(spy.reads()).toBe(2)
  })

  it('an update that changes the field of a rule tags the doc anew and logs its departure under the old tags', async () => {
    const { t, real, put, signals, events } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a', title: 't' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { owner: 'u2' } }, { returnDocument: 'after' })).toMatchObject(tagsOf('u2'))
    expect(await real.findOne({ _id: 'a' as any })).toMatchObject({ owner: 'u2', ...tagsOf('u2') })
    expect((await events()).map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u1']]])
    expect(signals).toEqual([['owner:u1', 'owner:u2']])
    await t.updateOne({ _id: 'a' as any }, { $set: { owner: 'u3' } })
    await t.updateMany({ _id: 'a' as any }, { $set: { owner: 'u4' } })
    expect(await real.findOne({ _id: 'a' as any })).toMatchObject(tagsOf('u4'))
    expect((await events()).map((e) => e.tags)).toEqual([['owner:u1'], ['owner:u2'], ['owner:u3']])
  })

  it('an update that leaves the rules alone writes once and keeps the tags', async () => {
    const { t, real, put, spy } = setupSpied()
    await put({ _id: 'a', owner: 'u1', title: 't' })
    spy.reset()
    await t.updateOne({ _id: 'a' as any }, { $set: { title: 'x' } })
    expect(spy.calls.findOneAndUpdate).toBe(1)
    expect(spy.calls.updateOne).toBeUndefined()
    expect(await real.findOne({ _id: 'a' as any })).toMatchObject(tagsOf('u1'))
  })

  it('findOneAndUpdate with upsert inserts and signals the new tags; the doc it answers carries them, not the hiding one', async () => {
    const { t, real, signals } = setup()
    expect(await t.findOneAndUpdate({ _id: 'n' as any }, { $set: { owner: 'u7' } }, { upsert: true })).toBeNull()
    expect(await t.findOneAndUpdate({ _id: 'm' as any }, { $set: { owner: 'u8' } }, { upsert: true, returnDocument: 'after', projection: { owner: 1 } })).toEqual({ _id: 'm', owner: 'u8' })
    expect(await t.findOneAndUpdate({ _id: 'k' as any }, { $set: { owner: 'u9' } }, { upsert: true, returnDocument: 'after', projection: { _tags: 1 } })).toEqual({ _id: 'k', _tags: ['owner:u9'] })
    expect(await real.countDocuments()).toBe(3)
    expect(signals).toEqual([['owner:u7'], ['owner:u8'], ['owner:u9']])
  })

  it("findOneAndUpdate with upsert and 'after' that does not move tags the doc it inserts and signals its tags", async () => {
    const { t, real, signals, spy } = setupSpied()
    spy.reset()
    expect(await t.findOneAndUpdate({ _id: 'p' as any, owner: 'u9' }, { $set: { title: 't' } }, { upsert: true, returnDocument: 'after', projection: { title: 1 } })).toEqual({
      _id: 'p',
      title: 't',
    })
    expect(spy.reads()).toBe(2) // the read that finds no doc, then the one that tags the doc inserted (hidden)
    expect(await real.findOne({ _id: 'p' as any })).toEqual({ _id: 'p', owner: 'u9', title: 't', updatedAt: new Date(5_000), _n: expect.any(Number), ...tagsOf('u9') })
    expect(signals).toEqual([['owner:u9']])
  })

  it('findOneAndUpdate with upsert reads nothing after the insert without tag rules', async () => {
    const { real, target } = setup()
    const spy = spied(real)
    const t = tracked({ options: { ...target.options, rules: null, membershipFields: [], collection: spy.collection } })
    spy.reset()
    expect(await t.findOneAndUpdate({ _id: 'q' as any }, { $set: { title: 't' } }, { upsert: true })).toBeNull()
    expect(spy.reads()).toBe(1)
    expect(await t.findOneAndUpdate({ _id: 'r' as any }, { $set: { title: 't' } }, { upsert: true, returnDocument: 'after' })).toEqual({
      _id: 'r',
      title: 't',
      updatedAt: new Date(5_000), _n: expect.any(Number),
    })
    expect(spy.reads()).toBe(2)
    expect(await real.countDocuments()).toBe(2)
  })

  it('a projection of only a truthy _id is inclusion: tracking fields are still read and stripped', async () => {
    const { t, put, signals, events } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a', title: 't' }, { _id: 'b', owner: 'u3', scope: 'a', title: 't' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { scope: 'b' } }, { projection: { _id: 1 } })).toEqual({ _id: 'a' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { title: 'y' } }, { projection: { _id: true }, returnDocument: 'after' })).toEqual({ _id: 'a' })
    expect(await t.findOneAndDelete({ _id: 'b' as any }, { projection: { _id: 1 } })).toEqual({ _id: 'b' })
    expect((await events()).map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u1']], ['b', ['owner:u3']]])
    expect(signals).toEqual([['owner:u1'], ['owner:u1'], ['owner:u3']])
  })

  it('an expression in the projection is inclusion: tracking fields are still read and stripped', async () => {
    const { t, put, signals } = setup()
    await put({ _id: 'a', owner: 'u1', scope: 'a', title: 't' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { title: 'x' } }, { projection: { label: { $concat: ['$title', '!'] } } })).toEqual({
      _id: 'a',
      label: 't!',
    })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { title: 'z' } }, { projection: { tags: { $slice: 1 } } })).toEqual({
      _id: 'a', owner: 'u1', scope: 'a', title: 'x', updatedAt: new Date(5_000), _n: expect.any(Number), ...tagsOf('u1'),
    })
    expect(signals).toEqual([['owner:u1'], ['owner:u1']])
  })

  it('findOneAndUpdate returns null and signals nothing when no doc matches', async () => {
    const { t, real, signals, events } = setup()
    expect(await t.findOneAndUpdate({ _id: 'nope' as any }, { $set: { title: 'x' } })).toBeNull()
    expect(await t.findOneAndUpdate({ _id: 'nope' as any }, { $set: { owner: 'x' } }, { returnDocument: 'after' })).toBeNull()
    expect(await real.countDocuments()).toBe(0)
    expect(signals).toEqual([])
    expect(await events()).toEqual([])
  })

  it('findOneAndDelete returns the whole doc and logs its removal', async () => {
    const { t, real, put, signals, events, spy } = setupSpied()
    await put({ _id: 'a', owner: 'u1', scope: 'a', title: 't', body: 'b' }, { _id: 'b', owner: 'u2', scope: 'b', title: 't2' })
    spy.reset()
    expect(await t.findOneAndDelete({ _id: 'a' as any })).toEqual({ _id: 'a', owner: 'u1', scope: 'a', title: 't', body: 'b', ...tagsOf('u1') })
    expect(spy.reads()).toBe(1) // the doc before the delete, which is what it answers
    expect(await t.findOneAndDelete({ _id: 'b' as any }, { projection: { title: 1, _id: 0 } })).toEqual({ title: 't2' })
    expect(await t.findOneAndDelete({ _id: 'nope' as any })).toBeNull()
    expect(await real.countDocuments()).toBe(0)
    const ev = await events()
    expect(ev.map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u1']], ['b', ['owner:u2']]])
    expect(signals).toEqual([['owner:u1'], ['owner:u2']])
  })

  it('insertMany stamps and tags every doc and signals each tag once', async () => {
    const { t, real, signals } = setup()
    await t.insertMany([
      { _id: 'a', owner: 'u1', updatedAt: new Date(1) },
      { _id: 'b', owner: 'u2' },
      { _id: 'c', owner: 'u1' },
    ])
    const docs = await real.find({}).sort({ _id: 1 }).toArray()
    expect(docs.map((d) => d.updatedAt)).toEqual([new Date(5_000), new Date(5_000), new Date(5_000)])
    expect(docs.map((d) => d._tags)).toEqual([['owner:u1'], ['owner:u2'], ['owner:u1']])
    expect(signals).toEqual([['owner:u1', 'owner:u2']])
  })

  it('insertMany rejects a non-string _id before inserting anything', async () => {
    const { t, real } = setup()
    await expect(t.insertMany([{ _id: 'a', owner: 'u1' }, { _id: 1, owner: 'u1' }])).rejects.toMatchObject({ code: 'bad_request' })
    expect(await real.countDocuments()).toBe(0)
  })
})

describe('tracked tags: unreadable values and late settles', () => {
  const bad = { x: 1 }

  it('insertOne and replaceOne with a value the rules cannot read throw TagError and write nothing', async () => {
    const { t, real, put, signals, events } = setup()
    await expect(t.insertOne({ _id: 'a', owner: bad })).rejects.toBeInstanceOf(TagError)
    expect(await real.countDocuments()).toBe(0)
    await put({ _id: 'b', owner: 'u1' })
    const stored = await real.findOne({ _id: 'b' as any })
    await expect(t.replaceOne({ _id: 'b' as any }, { owner: bad })).rejects.toBeInstanceOf(TagError)
    expect(await real.findOne({ _id: 'b' as any })).toEqual(stored)
    expect(signals).toEqual([])
    expect(await events()).toEqual([])
  })

  it('insertMany counts the tags of the whole batch before its first write', async () => {
    const { t, real, signals } = setup()
    await expect(t.insertMany([{ _id: 'a', owner: 'u1' }, { _id: 'b', owner: 'u1' }, { _id: 'c', owner: bad }], { batch: 1 })).rejects.toBeInstanceOf(TagError)
    expect(await real.countDocuments()).toBe(0)
    expect(signals).toEqual([])
  })

  it('an update that leaves an unreadable value in a rule field throws TagError, leaves the doc hidden and releases the number', async () => {
    const { t, real, put, signals, events, target } = setup()
    await put({ _id: 'a', owner: 'u1' })
    await expect(t.updateOne({ _id: 'a' as any }, { $set: { owner: bad } })).rejects.toBeInstanceOf(TagError)
    const doc = await real.findOne({ _id: 'a' as any })
    expect(doc).toMatchObject({ owner: bad, _tags: ['~retag'] })
    // Its departure from the tags it had was logged before the write: readers of `owner:u1` get a delete.
    expect((await events()).map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u1']]])
    // The doc left the tags it had: they are signalled; the reserved tag is no one's.
    expect(signals).toEqual([['owner:u1']])
    expect(await target.options.numbers.safe('notes')).toBeGreaterThanOrEqual(doc!._n)
    // The same through findOneAndUpdate and updateMany.
    await expect(t.findOneAndUpdate({ _id: 'a' as any }, { $set: { owner: bad } })).rejects.toBeInstanceOf(TagError)
    await expect(t.updateMany({ _id: 'a' as any }, { $set: { owner: bad } })).rejects.toBeInstanceOf(TagError)
  })

  it('updateMany tags and signals every doc it wrote, then throws the first TagError', async () => {
    const { real, put, signals, target } = setup()
    await put({ _id: 'a', owner: 'u1', title: 'x' }, { _id: 'b', owner: 'u2', title: 'x' }, { _id: 'c', owner: 'u3', title: 'x' })
    // One modifier cannot give one doc an unreadable value: break it through a second field the rules read.
    const rules = tagRules({ access: [{ field: 'owner', values: () => [] }, { field: 'team', values: () => [] }] })
    const many = tracked({ options: { ...target.options, rules } }, { signal: (k) => signals.push([...k].sort()) })
    await real.updateOne({ _id: 'b' as any }, { $set: { team: bad } })
    signals.length = 0
    await expect(many.updateMany({}, { $set: { title: 'y', owner: 'u9' } })).rejects.toBeInstanceOf(TagError)
    const docs = await real.find({}).sort({ _id: 1 }).toArray()
    expect(docs.map((d) => d._tags)).toEqual([['owner:u9'], ['~retag'], ['owner:u9']])
    // The failed doc left `owner:u2` (it is hidden now): its readers are signalled too.
    expect(signals.flat()).toEqual(expect.arrayContaining(['owner:u1', 'owner:u2', 'owner:u3', 'owner:u9']))
  })

  /** A collection whose first `updateOne` (the settle's stamp) is preceded by `before`: another writer got there first. */
  function interfering(before: (real: any) => Promise<unknown>) {
    const base = setup()
    let done = false
    const collection = new Proxy(base.real, {
      get(c, key) {
        const v = Reflect.get(c, key)
        if (key === 'updateOne') {
          return async (...args: any[]) => {
            if (!done) {
              done = true
              await before(base.real)
            }
            return (v as any).apply(c, args)
          }
        }
        return typeof v === 'function' ? v.bind(c) : v
      },
    })
    const t = tracked({ options: { ...base.target.options, collection } }, { signal: (k) => base.signals.push([...k].sort()) })
    return { ...base, t }
  }

  it("findOneAndUpdate 'after' never answers a reserved tag when another writer settled the doc first", async () => {
    const { t, real, put, signals } = interfering((r) => r.updateOne({ _id: 'a' }, { $set: { _tags: ['owner:u2'], _tv: 1 } }))
    await put({ _id: 'a', owner: 'u1' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { owner: 'u2' } }, { returnDocument: 'after', projection: { _tags: 1 } })).toEqual({
      _id: 'a',
      _tags: ['owner:u2'],
    })
    expect(await real.findOne({ _id: 'a' as any })).toMatchObject(tagsOf('u2'))
    expect(signals).toEqual([['owner:u1', 'owner:u2']])
  })

  it('a doc settled by another writer or removed meanwhile is answered without the reserved tag', async () => {
    const { t, put } = interfering((r) => r.deleteOne({ _id: 'a' }))
    await put({ _id: 'a', owner: 'u1' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { owner: 'u2' } }, { returnDocument: 'after', projection: { _tags: 1 } })).toEqual({ _id: 'a', _tags: [] })
  })

  // The doc `hooks.updated` gets is signalled by its tags only: its number is not observable there.
  it('a doc moved to the number of the settle is answered under that number', async () => {
    const { t, real, put } = interfering((r) => r.updateOne({ _id: 'a' }, { $set: { _n: 1_000_000 } }))
    await put({ _id: 'a', owner: 'u1' })
    const after = await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { owner: 'u2' } }, { returnDocument: 'after', projection: { _n: 1, _tags: 1 } })
    const stored = await real.findOne({ _id: 'a' as any })
    expect(stored!._n).toBeGreaterThan(1_000_000)
    expect(after).toEqual({ _id: 'a', _n: stored!._n, _tags: ['owner:u2'] })
  })

  it('overtake: a numbered write landing between the hiding write and the tagging is kept, the doc is tagged by its fields, none stays hidden', async () => {
    let numbers!: TrackedTarget['options']['numbers']
    let seen: unknown
    let overtaker = 0
    // Writer B, through the raw driver with a number of its own, right before the tagging's first stamp.
    const { t, real, put, events, signals, target } = interfering(async (r) => {
      const n = await numbers.take('notes')
      try {
        seen = (await r.findOne({ _id: 'a' }))?._tags
        await r.updateOne({ _id: 'a' }, { $set: { title: 'B', _n: n } })
        overtaker = n
      } finally {
        await numbers.release('notes', n)
      }
    })
    numbers = target.options.numbers
    await put({ _id: 'a', owner: 'u1', title: 'A' })
    expect(await t.updateOne({ _id: 'a' as any }, { $set: { owner: 'u2' } })).toBe(1)
    expect(seen).toEqual(['~retag'])
    const stored = await real.findOne({ _id: 'a' as any })
    expect(stored).toMatchObject({ owner: 'u2', title: 'B', ...tagsOf('u2') })
    // Moved past B's number: readers that passed it while the doc was hidden still get the doc.
    expect(stored!._n).toBeGreaterThan(overtaker)
    expect(await real.countDocuments({ _tags: '~retag' })).toBe(0)
    expect((await events()).map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u1']]])
    expect(signals).toEqual([['owner:u1', 'owner:u2']])
  })

  it('death in the middle: a tagging that never lands rejects with retry, the doc stays hidden, its departure is logged and its number released', async () => {
    const base = setup()
    // Every stamp of the tagging misses, as if a writer always got there first.
    const collection = new Proxy(base.real, {
      get(c, key) {
        if (key === 'updateOne') return async () => ({ acknowledged: true, matchedCount: 0, modifiedCount: 0, upsertedCount: 0, upsertedId: null })
        const v = Reflect.get(c, key)
        return typeof v === 'function' ? v.bind(c) : v
      },
    })
    const t = tracked({ options: { ...base.target.options, collection } }, { signal: (k) => base.signals.push([...k].sort()) })
    await base.put({ _id: 'a', owner: 'u1', title: 'A' })
    await expect(t.updateOne({ _id: 'a' as any }, { $set: { owner: 'u2' } })).rejects.toMatchObject({ code: 'retry' })
    const doc = await base.real.findOne({ _id: 'a' as any })
    expect(doc).toMatchObject({ owner: 'u2', _tags: ['~retag'] })
    expect((await base.events()).map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u1']]])
    expect(base.signals.flat()).toEqual(['owner:u1'])
    expect(await base.target.options.numbers.safe('notes')).toBeGreaterThanOrEqual(doc!._n)
  })
})

describe('hide then tag on every update path', () => {
  it('$push to a rule array: the tags are recomputed from the array as written', async () => {
    const { real, target, signals, events } = setup()
    const rules = tagRules({ access: [{ field: 'participants', values: () => [] }] })
    const t = tracked({ options: { ...target.options, rules } }, { signal: (k) => signals.push([...k].sort()) })
    await real.insertOne({ _id: 'a', participants: ['u1', 'u2'], _tags: ['participants:u1', 'participants:u2'], _tv: 1 } as any)
    expect(await t.updateOne({ _id: 'a' as any }, { $push: { participants: 'u3' } } as any)).toBe(1)
    expect(await real.findOne({ _id: 'a' as any })).toMatchObject({
      participants: ['u1', 'u2', 'u3'],
      _tags: ['participants:u1', 'participants:u2', 'participants:u3'],
      _tv: 1,
    })
    expect((await events()).map((e) => e.tags)).toEqual([['participants:u1', 'participants:u2']])
    expect(signals).toEqual([['participants:u1', 'participants:u2', 'participants:u3']])
  })

  it("findOneAndUpdate 'after' with _tags in the projection answers the final tags of an existing doc", async () => {
    const { t, put } = setup()
    await put({ _id: 'a', owner: 'u1', title: 't' })
    expect(await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { owner: 'u2' } }, { returnDocument: 'after', projection: { _tags: 1, owner: 1 } })).toEqual({
      _id: 'a',
      owner: 'u2',
      _tags: ['owner:u2'],
    })
  })

  it('updateMany over three docs touching the rules: each is tagged, each departure logged', async () => {
    const { t, real, put, signals, events } = setup()
    await put({ _id: 'a', owner: 'u1' }, { _id: 'b', owner: 'u2' }, { _id: 'c', owner: 'u3' })
    expect(await t.updateMany({}, { $set: { owner: 'u9' } })).toBe(3)
    expect((await real.find({}).sort({ _id: 1 }).toArray()).map((d) => [d._id, d._tags])).toEqual([
      ['a', ['owner:u9']],
      ['b', ['owner:u9']],
      ['c', ['owner:u9']],
    ])
    expect((await events()).map((e) => [e.id, e.tags]).sort()).toEqual([['a', ['owner:u1']], ['b', ['owner:u2']], ['c', ['owner:u3']]])
    expect(signals.flat().sort()).toEqual(['owner:u1', 'owner:u2', 'owner:u3', 'owner:u9'])
  })

  it('bulkWrite: only the update touching the rules hides and tags its doc; both land', async () => {
    const { t, real, put, spy, events } = setupSpied()
    await put({ _id: 'a', owner: 'u1', title: 't' }, { _id: 'b', owner: 'u1', title: 't' })
    spy.reset()
    const r = await t.bulkWrite([
      { updateOne: { filter: { _id: 'a' }, update: { $set: { owner: 'u2' } } } },
      { updateOne: { filter: { _id: 'b' }, update: { $set: { title: 'x' } } } },
    ])
    expect(r).toMatchObject({ matchedCount: 2, modifiedCount: 2 })
    // One stamp of the tagging: for `a` alone.
    expect(spy.calls.updateOne).toBe(1)
    expect((await real.find({}).sort({ _id: 1 }).toArray()).map((d) => [d.owner, d.title, d._tags])).toEqual([
      ['u2', 't', ['owner:u2']],
      ['u1', 'x', ['owner:u1']],
    ])
    expect((await events()).map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u1']]])
  })

  it('a write over a doc tagged under other rules hides it and tags it under these, on every update path', async () => {
    const { t, real, signals, events } = setup()
    // Tagged under rules version 2, by a tag these rules (version 1) do not give.
    const other = (id: string) => ({ _id: id, owner: 'u1', title: 't', _tags: ['owner:u1', 'team:t1'], _tv: 2 })
    await real.insertMany(['a', 'b', 'c', 'd', 'e'].map(other) as any[])
    await real.insertOne({ _id: 'f', owner: 'u1', title: 't', ...tagsOf('u1') } as any)
    await t.updateOne({ _id: 'a' as any }, { $set: { title: 'x' } })
    expect(await t.findOneAndUpdate({ _id: 'b' as any }, { $set: { title: 'x' } }, { returnDocument: 'after', projection: { _tags: 1, _tv: 1 } })).toEqual({ _id: 'b', ...tagsOf('u1') })
    await t.bulkWrite([{ updateOne: { filter: { _id: 'c' }, update: { $set: { title: 'x' } } } }])
    await t.replaceOne({ _id: 'd' as any }, { owner: 'u1', title: 'x' })
    // One batch: `e` (other rules) and `f` (these rules) side by side.
    expect(await t.updateMany({ _id: { $in: ['e', 'f'] } } as any, { $set: { title: 'x' } })).toBe(2)
    for (const d of await real.find({}).toArray()) expect([d._id, d.title, d._tags, d._tv]).toEqual([d._id, 'x', ['owner:u1'], 1])
    // A departure with every tag it had for each doc read under other rules; none for `f`.
    expect((await events()).map((e) => [e.id, e.tags]).sort()).toEqual(['a', 'b', 'c', 'd', 'e'].map((id) => [id, ['owner:u1', 'team:t1']]))
    expect(new Set(signals.flat())).toEqual(new Set(['owner:u1', 'team:t1']))
  })

  it('a rules version that changes between the read and the write makes the write miss and read again', async () => {
    const { real, target } = setup()
    await real.insertOne({ _id: 'a', owner: 'u1', title: 't', _n: 5, ...tagsOf('u1') } as any)
    let raced = false
    // Right before the write, the doc is tagged under other rules without a new number.
    const collection = new Proxy(real, {
      get(c, key) {
        const v = Reflect.get(c, key)
        if (key === 'findOneAndUpdate') {
          return async (...args: any[]) => {
            if (!raced) {
              raced = true
              await real.updateOne({ _id: 'a' as any }, { $set: { _tags: ['owner:u1', 'team:t1'], _tv: 2 } })
            }
            return (v as any).apply(c, args)
          }
        }
        return typeof v === 'function' ? v.bind(c) : v
      },
    })
    const t = tracked({ options: { ...target.options, collection } })
    expect(await t.updateOne({ _id: 'a' as any }, { $set: { title: 'x' } })).toBe(1)
    expect(raced).toBe(true)
    expect(await real.findOne({ _id: 'a' as any })).toMatchObject({ title: 'x', ...tagsOf('u1') })
  })

  it("an insert through tracked() overwrites the caller's _tags and _tv", async () => {
    const { t, real } = setup()
    await t.insertOne({ _id: 'a', owner: 'u1', _tags: ['owner:u9', '~retag'], _tv: 7 })
    await t.insertMany([{ _id: 'b', owner: 'u2', _tags: ['public'], _tv: 0 }])
    expect((await real.find({}).sort({ _id: 1 }).toArray()).map((d) => [d._tags, d._tv])).toEqual([
      [['owner:u1'], 1],
      [['owner:u2'], 1],
    ])
  })
})

describe('tracked deleteOne options', () => {
  it('deleteOne ignores includeResultMetadata: the count and the removal log stay right', async () => {
    const { t, put, events } = setup()
    await put({ _id: 'a', owner: 'u1' })
    const opts = { includeResultMetadata: true } as any
    expect(await t.deleteOne({ _id: 'nope' as any }, opts)).toBe(0)
    expect(await t.deleteOne({ _id: 'a' as any }, opts)).toBe(1)
    expect(await events()).toEqual([expect.objectContaining({ id: 'a', tags: ['owner:u1'] })])
  })
})
