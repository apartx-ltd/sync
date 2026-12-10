import { describe, expect, it } from 'vitest'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tracked, type TrackedTarget } from '../src/server-mongo/tracked'
import { useMongo } from './support/mongo'

const freshDb = useMongo()

function setup(over: Partial<TrackedTarget['options']> = {}, t = { now: 1_000 }) {
  const db = freshDb()
  const removals = mongoRemovals(db, { now: () => t.now })
  const collection = db.collection('notes')
  const target: TrackedTarget = {
    options: {
      collection,
      accessField: 'scope',
      updatedAt: 'updatedAt',
      membershipFields: ['archived'],
      removals,
      now: () => t.now,
      ...over,
    },
  }
  return { db, removals, collection, target, t }
}

describe('mongoRemovals', () => {
  it('record + read returns ids for matching access after the given time, oldest first', async () => {
    const t = { now: 1_000 }
    const { removals } = setup({}, t)
    await removals.record('notes', [{ id: 'a', access: 'p1' }])
    t.now = 2_000
    await removals.record('notes', [{ id: 'b', access: 'p1' }, { id: 'a', access: 'p1' }])
    expect(await removals.read('notes', ['p1'], 0, 10)).toEqual({ ids: ['a', 'b'], next: 2_000, more: false })
    expect(await removals.read('notes', ['p1'], 1_000, 10)).toEqual({ ids: ['b', 'a'], next: 2_000, more: false })
    expect(await removals.read('notes', ['p1'], 2_000, 10)).toEqual({ ids: [], next: 2_000, more: false })
  })

  it('read never returns events of another access value or collection', async () => {
    const { removals } = setup()
    await removals.record('notes', [{ id: 'a', access: 'p1' }, { id: 'b', access: 'p2' }])
    await removals.record('tasks', [{ id: 'c', access: 'p1' }])
    expect((await removals.read('notes', ['p1'], 0, 10)).ids).toEqual(['a'])
    expect((await removals.read('notes', ['p1', 'p2'], 0, 10)).ids.sort()).toEqual(['a', 'b'])
    expect((await removals.read('notes', [], 0, 10)).ids).toEqual([])
  })

  it('a capped read steps next back by 1ms so same-timestamp events are not lost', async () => {
    const t = { now: 1_000 }
    const { removals } = setup({}, t)
    await removals.record('notes', [{ id: 'a', access: 'p' }])
    t.now = 2_000
    await removals.record('notes', [{ id: 'b', access: 'p' }, { id: 'c', access: 'p' }])
    const first = await removals.read('notes', ['p'], 0, 2)
    expect(first.more).toBe(true)
    expect(first.next).toBe(1_999)
    const second = await removals.read('notes', ['p'], first.next, 10)
    expect(second.ids.sort()).toEqual(['b', 'c'])
    expect(second.more).toBe(false)
    // exactly `limit` events is not capped
    expect((await removals.read('notes', ['p'], 0, 3)).more).toBe(false)
  })

  it('ensureIndexes creates the lookup index and the TTL index', async () => {
    const { db, removals } = setup()
    await removals.ensureIndexes()
    const idx = await db.collection('sync-removals').indexes()
    expect(idx.find((i) => i.name === 'collection_1_access_1_at_1')).toBeTruthy()
    expect(idx.find((i) => i.name === 'at_1')?.expireAfterSeconds).toBe(30 * 86400)
  })
})

describe('tracked', () => {
  const log = (db: ReturnType<typeof freshDb>) => db.collection('sync-removals').find().toArray()

  it('deleteMany logs every removed doc with its access value', async () => {
    const { db, collection, target } = setup()
    await collection.insertMany([
      { _id: 'a' as any, scope: 'p1' },
      { _id: 'b' as any, scope: 'p2' },
      { _id: 'c' as any, scope: 'p3' },
    ])
    const w = tracked(target)
    expect(await w.deleteMany({ scope: { $in: ['p1', 'p2'] } })).toBe(2)
    expect(await collection.countDocuments()).toBe(1)
    const entries = (await log(db)).map((d) => [d.id, d.access, d.collection]).sort()
    expect(entries).toEqual([['a', 'p1', 'notes'], ['b', 'p2', 'notes']])
    expect(await w.deleteOne({ _id: 'c' as any })).toBe(1)
    expect(await w.deleteOne({ _id: 'zzz' as any })).toBe(0)
    expect(await log(db)).toHaveLength(3)
  })

  it('updateOne bumps updatedAt and logs only when access or a membership field changed', async () => {
    const t = { now: 5_000 }
    const { db, collection, target } = setup({}, t)
    await collection.insertOne({ _id: 'a' as any, scope: 'p1', title: 'x', archived: false })
    const w = tracked(target)
    expect(await w.updateOne({ _id: 'a' as any }, { $set: { title: 'y' } })).toBe(1)
    expect((await collection.findOne({ _id: 'a' as any }))?.updatedAt).toEqual(new Date(5_000))
    expect(await log(db)).toHaveLength(0)

    t.now = 6_000
    await w.updateOne({ _id: 'a' as any }, { $set: { scope: 'p2' } })
    expect((await collection.findOne({ _id: 'a' as any }))?.updatedAt).toEqual(new Date(6_000))
    const entries = await log(db)
    expect(entries).toHaveLength(1)
    expect(entries[0]).toMatchObject({ id: 'a', access: 'p1', collection: 'notes' })

    await w.updateOne({ _id: 'a' as any }, { $set: { archived: true } })
    expect((await log(db)).map((d) => d.access)).toEqual(['p1', 'p2'])
    expect(await w.updateOne({ _id: 'nope' as any }, { $set: { title: 'z' } })).toBe(0)
  })

  it('updateMany handles a mix of changed and unchanged docs', async () => {
    const { db, collection, target } = setup()
    await collection.insertMany([
      { _id: 'a' as any, scope: 'p1', kind: 'k', archived: false },
      { _id: 'b' as any, scope: 'p2', kind: 'k', archived: true },
      { _id: 'c' as any, scope: 'p1', kind: 'other', archived: false },
    ])
    const w = tracked(target)
    expect(await w.updateMany({ kind: 'k' }, { $set: { archived: true } })).toBe(2)
    const entries = await log(db)
    expect(entries.map((d) => [d.id, d.access])).toEqual([['a', 'p1']])
    expect((await collection.findOne({ _id: 'c' as any }))?.updatedAt).toBeUndefined()
    expect((await collection.findOne({ _id: 'b' as any }))?.updatedAt).toBeInstanceOf(Date)
  })

  it('rejects pipeline and replacement updates', async () => {
    const { collection, target } = setup()
    await collection.insertOne({ _id: 'a' as any, scope: 'p1' })
    const w = tracked(target)
    await expect(w.updateOne({}, [{ $set: { a: 1 } }] as any)).rejects.toThrow('operator update required')
    await expect(w.updateMany({}, { scope: 'p2' } as any)).rejects.toThrow('operator update required')
  })

  it('signals the affected access keys once per call', async () => {
    const { collection, target } = setup()
    await collection.insertMany([
      { _id: 'a' as any, scope: 'p1' },
      { _id: 'b' as any, scope: 'p1' },
      { _id: 'c' as any, scope: 'p2' },
    ])
    const calls: string[][] = []
    const w = tracked(target, { signal: (k) => calls.push([...k].sort()) })
    await w.updateMany({}, { $set: { scope: 'p3' } })
    expect(calls).toEqual([['p1', 'p2', 'p3']])
    await w.insertOne({ _id: 'd' as any, scope: 'p4' })
    await w.deleteMany({ scope: 'p3' })
    expect(calls).toEqual([['p1', 'p2', 'p3'], ['p4'], ['p3']])
    await w.updateOne({ _id: 'nope' as any }, { $set: { x: 1 } })
    await w.deleteMany({ _id: 'nope' as any })
    expect(calls).toHaveLength(3)
  })

  it('stamps updatedAt but writes no log without removals or accessField', async () => {
    const a = setup({ removals: undefined })
    await a.collection.insertOne({ _id: 'a' as any, scope: 'p1' })
    await tracked(a.target).updateOne({}, { $set: { scope: 'p2' } })
    await tracked(a.target).deleteOne({})
    expect(await a.db.collection('sync-removals').countDocuments()).toBe(0)

    const b = setup({ accessField: undefined })
    await tracked(b.target).insertOne({ _id: 'a' as any, scope: 'p1' })
    await tracked(b.target).updateMany({}, { $set: { scope: 'p2' } })
    expect((await b.collection.findOne({}))?.updatedAt).toBeInstanceOf(Date)
    await tracked(b.target).deleteMany({})
    expect(await b.db.collection('sync-removals').countDocuments()).toBe(0)
  })
})
