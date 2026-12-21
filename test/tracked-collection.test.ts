import { Collection } from 'mongodb'
import { describe, expect, it } from 'vitest'
import type { Change } from '../src/protocol'
import { steppableNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tagRules } from '../src/server-mongo/tags'
import { mongoSource } from '../src/server-mongo/mongo-source'
import { tracked, type TrackedTarget } from '../src/server-mongo/tracked'
import { trackedCollection } from '../src/server-mongo/tracked-collection'
import { useMongo } from './support/mongo'

const freshDb = useMongo()

function setup() {
  const db = freshDb()
  const removals = mongoRemovals(db, { now: () => 1_000 })
  const real = db.collection('notes')
  const target: TrackedTarget = {
    options: {
      collection: real,
      rules: tagRules({ access: [{ field: 'owner', values: () => [] }] }),
      updatedAt: 'updatedAt',
      membershipFields: ['scope'],
      removals,
      numbers: steppableNumbers(db),
      numberField: '_n',
      now: () => 5_000,
    },
  }
  const signals: string[][] = []
  const signal = (k: string[]) => signals.push([...k].sort())
  const t = tracked(target, { signal })
  const c = trackedCollection(target, { signal })
  const events = () => db.collection('sync-removals').find({}).toArray()
  return { db, t, c, real, signals, events }
}

/** The tags a tracked write gives a doc of `u1`. */
const U1 = { _tags: ['owner:u1'], _tv: 1 }
const zero = { insertedCount: 0, matchedCount: 0, modifiedCount: 0, deletedCount: 0, upsertedCount: 0 }

describe('Tracked.bulkWrite', () => {
  it('bulkWrite runs the operations in order with the tracked rules', async () => {
    const { t, real, events, signals } = setup()
    await real.insertMany([
      { _id: 'a' as any, owner: 'u1', scope: 's1', ...U1 },
      { _id: 'b' as any, owner: 'u1', scope: 's1', ...U1 },
    ])
    const res = await t.bulkWrite([
      { insertOne: { document: { _id: 'c', owner: 'u2', scope: 's1' } } },
      { updateOne: { filter: { _id: 'a' }, update: { $set: { scope: 's2' } } } },
      { deleteOne: { filter: { _id: 'b' } } },
    ])
    expect(res).toEqual({ ...zero, insertedCount: 1, matchedCount: 1, modifiedCount: 1, deletedCount: 1 })
    expect(await real.find({}, { sort: { _id: 1 } }).toArray()).toEqual([
      { _id: 'a', owner: 'u1', scope: 's2', updatedAt: new Date(5_000), _n: expect.any(Number), ...U1 },
      { _id: 'c', owner: 'u2', scope: 's1', updatedAt: new Date(5_000), _n: expect.any(Number), _tags: ['owner:u2'], _tv: 1 },
    ])
    const ev = await events()
    expect(ev).toHaveLength(2)
    // One event for the scope move of `a`, one for the removal of `b`, both under the tags the docs had.
    expect(ev.map((e) => [e.id, e.tags]).sort()).toEqual([['a', ['owner:u1']], ['b', ['owner:u1']]])
    expect(signals.flat()).toContain('owner:u2')
  })

  it('bulkWrite refuses an unknown operation before running any', async () => {
    const { t, real } = setup()
    await expect(
      t.bulkWrite([{ insertOne: { document: { _id: 'a', owner: 'u1' } } }, { upsertMany: { filter: {} } } as any]),
    ).rejects.toThrow('bulkWrite: unsupported operation upsertMany')
    await expect(t.bulkWrite([{ updateMany: { filter: {}, update: { $set: { x: 1 } }, upsert: true } }])).rejects.toThrow(
      'updateMany: upsert is not supported',
    )
    await expect(t.bulkWrite([{ insertOne: { document: { _id: 'a' } }, deleteOne: { filter: {} } } as any])).rejects.toThrow(
      'bulkWrite: unsupported operation insertOne,deleteOne',
    )
    expect(await real.countDocuments()).toBe(0)
  })

  it('bulkWrite refuses an upsert without a string _id before running any', async () => {
    const { t, real } = setup()
    const insert = { insertOne: { document: { _id: 'a', owner: 'u1' } } }
    for (const bad of [
      { updateOne: { filter: { owner: 'u1' }, update: { $set: { n: 1 } }, upsert: true } },
      { updateOne: { filter: { owner: 'u1' }, update: { owner: 'u1' }, upsert: true } },
      { replaceOne: { filter: { owner: 'u1' }, replacement: { owner: 'u1' }, upsert: true } },
    ]) {
      await expect(t.bulkWrite([insert, bad])).rejects.toMatchObject({ code: 'bad_request' })
    }
    expect(await real.countDocuments()).toBe(0)
  })

  it('bulkWrite checks every insert, replacement and modifier before running any', async () => {
    const { t, real } = setup()
    const insert = { insertOne: { document: { _id: 'a', owner: 'u1' } } }
    for (const [bad, error] of [
      [{ insertOne: { document: { _id: 1, owner: 'u1' } } }, { code: 'bad_request' }],
      [{ insertOne: { document: { owner: 'u1' } } }, { code: 'bad_request' }],
      [{ replaceOne: { filter: { _id: 'a' }, replacement: { $set: { n: 1 } } } }, { message: 'replacement document required' }],
      [{ updateOne: { filter: { _id: 'a' }, update: { $set: { n: 1 }, n: 2 } } }, { message: 'operator update required' }],
      [{ updateMany: { filter: {}, update: { n: 2 } } }, { message: 'operator update required' }],
    ] as const) {
      await expect(t.bulkWrite([insert, bad as any])).rejects.toMatchObject(error)
    }
    expect(await real.countDocuments()).toBe(0)
  })

  it('bulkWrite stops at the first failure and keeps what ran', async () => {
    const { t, real } = setup()
    await real.insertOne({ _id: 'dup' as any, owner: 'u1' })
    await expect(
      t.bulkWrite([
        { insertOne: { document: { _id: 'a', owner: 'u1' } } },
        { insertOne: { document: { _id: 'dup', owner: 'u1' } } },
        { insertOne: { document: { _id: 'b', owner: 'u1' } } },
      ]),
    ).rejects.toThrow(/duplicate key/)
    expect((await real.find({}, { sort: { _id: 1 } }).toArray()).map((d) => d._id)).toEqual(['a', 'dup'])
  })

  it('bulkWrite counts upserts, replaces, updateMany and deleteMany as the driver does', async () => {
    const { t, real } = setup()
    await real.insertMany([
      { _id: 'a' as any, owner: 'u1', n: 1 },
      { _id: 'b' as any, owner: 'u1', n: 1 },
    ])
    const res = await t.bulkWrite([
      { updateOne: { filter: { _id: 'new' }, update: { $set: { owner: 'u1', n: 0 } }, upsert: true } },
      { replaceOne: { filter: { _id: 'a' }, replacement: { owner: 'u1', n: 9 } } },
      { updateMany: { filter: { n: 1 }, update: { $inc: { n: 1 } } } },
      { deleteMany: { filter: { n: { $gte: 2 } } } },
    ])
    expect(res).toEqual({ ...zero, matchedCount: 2, modifiedCount: 2, deletedCount: 2, upsertedCount: 1 })
    expect((await real.find({}, { sort: { _id: 1 } }).toArray()).map((d) => d._id)).toEqual(['new'])
  })
})

describe('trackedCollection', () => {
  it("writes answer in the driver's shapes", async () => {
    const { c, real } = setup()
    expect(await c.insertOne({ _id: 'a', owner: 'u1', n: 1 })).toEqual({ acknowledged: true, insertedId: 'a' })
    expect(await c.insertMany([{ _id: 'b', owner: 'u1', n: 1 }, { _id: 'c', owner: 'u1', n: 1 }])).toEqual({
      acknowledged: true,
      insertedCount: 2,
      insertedIds: { 0: 'b', 1: 'c' },
    })
    const updated = { acknowledged: true, matchedCount: 1, modifiedCount: 1, upsertedCount: 0, upsertedId: null }
    expect(await c.updateOne({ _id: 'a' }, { $set: { n: 2 } })).toEqual(updated)
    expect(await c.replaceOne({ _id: 'a' }, { owner: 'u1', n: 3 })).toEqual(updated)
    expect(await c.updateOne({ _id: 'nope' }, { $set: { n: 2 } })).toEqual({ ...updated, matchedCount: 0, modifiedCount: 0 })
    expect(await c.updateMany({ n: 1 }, { $set: { n: 4 } })).toEqual({ ...updated, matchedCount: 2, modifiedCount: 2 })
    expect(await c.findOneAndUpdate({ _id: 'a' }, { $set: { n: 5 } }, { returnDocument: 'after', projection: { n: 1 } })).toEqual({
      _id: 'a',
      n: 5,
    })
    expect(await c.findOneAndUpdate({ _id: 'nope' }, { $set: { n: 5 } })).toBeNull()
    expect(await c.findOneAndDelete({ _id: 'c' })).toEqual({ _id: 'c', owner: 'u1', n: 4, updatedAt: new Date(5_000), _n: expect.any(Number), ...U1 })
    expect(await c.findOneAndDelete({ _id: 'c' })).toBeNull()
    expect(await c.deleteOne({ _id: 'b' })).toEqual({ acknowledged: true, deletedCount: 1 })
    expect(await c.deleteMany({ owner: 'u1' })).toEqual({ acknowledged: true, deletedCount: 1 })
    expect(await c.bulkWrite([{ insertOne: { document: { _id: 'd', owner: 'u1' } } }])).toEqual({
      ...zero,
      insertedCount: 1,
      insertedIds: { 0: 'd' },
      upsertedIds: {},
    })
    expect(await real.findOne({ _id: 'd' as any })).toEqual({ _id: 'd', owner: 'u1', updatedAt: new Date(5_000), _n: expect.any(Number), ...U1 })
  })

  it('updateMany and deleteMany count the docs they wrote when another writer got to some first', async () => {
    const { db, real } = setup()
    let between: (() => Promise<unknown>) | undefined
    // Runs `between` once, after the next read of the filter and before the writes.
    const racing = new Proxy(real, {
      get(col, key) {
        if (key !== 'find') return Reflect.get(col, key)
        return (...args: any[]) => {
          const cursor = (col.find as any)(...args)
          const run = between
          between = undefined
          if (!run) return cursor
          const toArray = cursor.toArray.bind(cursor)
          cursor.toArray = async () => {
            const docs = await toArray()
            await run()
            return docs
          }
          return cursor
        }
      },
    })
    const c = trackedCollection({
      options: { collection: racing, rules: tagRules({ access: [{ field: 'owner', values: () => [] }] }), updatedAt: 'updatedAt', membershipFields: ['scope'], numbers: steppableNumbers(db), numberField: '_n', now: () => 5_000 },
    })
    await real.insertMany(['a', 'b', 'c'].map((id) => ({ _id: id as any, owner: 'u1', n: 0 })))
    // b leaves the filter, c is changed but still matches: b is dropped, c written once on a second pass.
    between = async () => {
      await real.updateOne({ _id: 'b' as any }, { $set: { owner: 'u2' } })
      await real.updateOne({ _id: 'c' as any }, { $set: { _n: 99, n: 10 } })
    }
    expect(await c.updateMany({ owner: 'u1' }, { $inc: { n: 1 } })).toMatchObject({ matchedCount: 2, modifiedCount: 2 })
    expect((await real.find().sort({ _id: 1 }).toArray()).map((d) => d.n)).toEqual([1, 0, 11])
    expect(await c.deleteMany({ owner: { $in: ['u1', 'u2'] } })).toEqual({ acknowledged: true, deletedCount: 3 })
  })

  it('an upserting updateOne reports upsertedId and upsertedCount', async () => {
    const { c, real, signals } = setup()
    expect(await c.updateOne({ _id: 'n1' }, { $set: { owner: 'u1' } }, { upsert: true })).toEqual({
      acknowledged: true,
      matchedCount: 0,
      modifiedCount: 0,
      upsertedCount: 1,
      upsertedId: 'n1',
    })
    expect(await c.replaceOne({ _id: 'n2' }, { owner: 'u2' }, { upsert: true })).toMatchObject({ upsertedCount: 1, upsertedId: 'n2' })
    expect(await real.countDocuments()).toBe(2)
    // The replacement tags the doc it inserts; an update does not compute tags yet.
    expect(signals.flat().sort()).toEqual(['owner:u2'])
  })

  it('reads pass straight through', async () => {
    const { c, real } = setup()
    await real.insertMany([
      { _id: 'a' as any, owner: 'u1', n: 1 },
      { _id: 'b' as any, owner: 'u2', n: 2 },
    ])
    expect((await c.find({}, { sort: { _id: 1 } }).toArray()).map((d) => d._id)).toEqual(['a', 'b'])
    expect(await c.findOne({ _id: 'b' })).toEqual({ _id: 'b', owner: 'u2', n: 2 })
    expect(await c.countDocuments({ owner: 'u1' })).toBe(1)
    expect(await c.aggregate([{ $group: { _id: null, sum: { $sum: '$n' } } }]).toArray()).toEqual([{ _id: null, sum: 3 }])
    expect(await c.distinct('owner')).toEqual(['u1', 'u2'])
    expect(c.collectionName).toBe('notes')
    expect(c.dbName).toBe(real.dbName)
    await c.createIndex({ owner: 1 })
    expect((await c.indexes()).map((i) => i.name)).toContain('owner_1')
  })

  it('untracked write methods throw and name the way out', async () => {
    const { c, real } = setup()
    await real.insertOne({ _id: 'a' as any, owner: 'u1' })
    for (const name of ['initializeOrderedBulkOp', 'initializeUnorderedBulkOp'] as const) {
      expect(() => (c as any)[name]()).toThrow(`${name} is not tracked: use bulkWrite or the untracked collection`)
    }
    // Async in the driver: they reject rather than throw.
    for (const name of ['findOneAndReplace', 'drop', 'rename'] as const) {
      const p = (c as any)[name]()
      expect(p).toBeInstanceOf(Promise)
      await expect(p).rejects.toThrow(`${name} is not tracked: use bulkWrite or the untracked collection`)
    }
    expect(await real.countDocuments()).toBe(1)
  })

  it('bulkWrite reports insertedIds and upsertedIds by op index', async () => {
    const { c, real } = setup()
    await real.insertOne({ _id: 'old' as any, owner: 'u1', n: 1 })
    expect(
      await c.bulkWrite([
        { insertOne: { document: { _id: 'a', owner: 'u1' } } },
        { updateOne: { filter: { _id: 'up' }, update: { $set: { owner: 'u1' } }, upsert: true } },
        { updateOne: { filter: { _id: 'old' }, update: { $set: { n: 2 } } } },
        { replaceOne: { filter: { _id: 'rep' }, replacement: { owner: 'u1' }, upsert: true } },
      ]),
    ).toEqual({
      ...zero,
      insertedCount: 1,
      matchedCount: 1,
      modifiedCount: 1,
      upsertedCount: 2,
      insertedIds: { 0: 'a' },
      upsertedIds: { 1: 'up', 3: 'rep' },
    })
  })

  it('a write through it reaches a pulling client as a change', async () => {
    const db = freshDb()
    const clock = { now: Date.UTC(2026, 0, 1) }
    const collection = db.collection('notes')
    const removals = mongoRemovals(db, { now: () => clock.now })
    const source = mongoSource<{ user: string }, any>({
      collection,
      access: [{ field: 'owner', values: (ctx: { user: string }) => [ctx.user] }],
      membershipFields: [],
      removals,
      numbers: steppableNumbers(db),
      now: () => clock.now,
    })
    for (const key of source.requiredIndexes()) await collection.createIndex(key)
    const c = trackedCollection(source)
    await c.insertOne({ _id: 'd1', owner: 'u1', n: 1 })
    clock.now += 20_000
    const first = await source.pull({ user: 'u1' }, { scope: null, checkpoint: null, limit: 10 })
    clock.now += 20_000
    const quiet = await source.pull({ user: 'u1' }, { scope: null, checkpoint: first.checkpoint, limit: 10 })
    expect(quiet.changes).toEqual([])
    await c.updateOne({ _id: 'd1' }, { $set: { n: 2 } })
    const next = await source.pull({ user: 'u1' }, { scope: null, checkpoint: quiet.checkpoint, limit: 10 })
    const docs = next.changes.flatMap((ch: Change) => ('doc' in ch ? [ch.doc] : []))
    expect(docs).toEqual([expect.objectContaining({ _id: 'd1', n: 2 })])
  })

  it('is an instance of Collection and returns the same bound function per method', () => {
    const { c, real } = setup()
    expect(c).toBeInstanceOf(Collection)
    expect(c.find).toBe(c.find)
    expect(c.createIndex).toBe(c.createIndex)
    expect(c.insertOne).toBe(c.insertOne)
    expect(c.collectionName).toBe(real.collectionName)
  })

  it('raw and explain are refused on every write before any driver call', async () => {
    const { c, real } = setup()
    await real.insertOne({ _id: 'a' as any, owner: 'u1' })
    const calls: [string, (o: any) => Promise<unknown>][] = [
      ['insertOne', (o) => c.insertOne({ _id: 'b', owner: 'u1' }, o)],
      ['insertMany', (o) => c.insertMany([{ _id: 'b', owner: 'u1' }], o)],
      ['updateOne', (o) => c.updateOne({ _id: 'a' }, { $set: { x: 1 } }, o)],
      ['updateOne (replacement)', (o) => c.updateOne({ _id: 'a' }, { x: 1 } as any, o)],
      ['replaceOne', (o) => c.replaceOne({ _id: 'a' }, { x: 1 }, o)],
      ['updateMany', (o) => c.updateMany({}, { $set: { x: 1 } }, o)],
      ['findOneAndUpdate', (o) => c.findOneAndUpdate({ _id: 'a' }, { $set: { x: 1 } }, o)],
      ['findOneAndDelete', (o) => c.findOneAndDelete({ _id: 'a' }, o)],
      ['deleteOne', (o) => c.deleteOne({ _id: 'a' }, o)],
      ['deleteMany', (o) => c.deleteMany({}, o)],
      ['bulkWrite', (o) => c.bulkWrite([{ deleteOne: { filter: { _id: 'a' } } }], o)],
      ['bulkWrite op', (o) => c.bulkWrite([{ deleteOne: { filter: { _id: 'a' }, ...o } } as any])],
    ]
    for (const [name, call] of calls) {
      await expect(call({ raw: true }), name).rejects.toThrow('raw is not supported')
      await expect(call({ explain: 'queryPlanner' }), name).rejects.toThrow('explain is not supported')
    }
    expect(await real.find({}).toArray()).toEqual([{ _id: 'a', owner: 'u1' }])
    // The driver explains on `explain: false` too, so it is refused; a falsy `raw` is not a request.
    await expect(c.deleteOne({ _id: 'a' }, { explain: false } as any)).rejects.toThrow('explain is not supported')
    expect((await c.deleteOne({ _id: 'a' }, { raw: false, explain: null } as any)).deletedCount).toBe(1)
  })
})
