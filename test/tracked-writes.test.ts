import { describe, expect, it } from 'vitest'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tracked, type TrackedTarget } from '../src/server-mongo/tracked'
import { writeHooks } from '../src/server-mongo/write-hooks'
import { useMongo } from './support/mongo'

const freshDb = useMongo()

function setup() {
  const db = freshDb()
  const removals = mongoRemovals(db, { now: () => 1_000 })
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
    options: { collection, accessField: 'owner', updatedAt: 'updatedAt', membershipFields: ['scope'], removals, now: () => 5_000 },
  }
  const signals: string[][] = []
  const t = tracked(target, { signal: (k) => signals.push([...k].sort()) })
  const events = () => db.collection('sync-removals').find({}).toArray()
  return { t, real, calls, signals, events, target }
}

describe('tracked replacement', () => {
  it('replaceOne stamps updatedAt and keeps the _id', async () => {
    const { t, real } = setup()
    await real.insertOne({ _id: 'a' as any, owner: 'u1', title: 'old', extra: 1 })
    expect(await t.replaceOne({ _id: 'a' as any }, { owner: 'u1', title: 'new' })).toBe(1)
    expect(await real.findOne({ _id: 'a' as any })).toEqual({ _id: 'a', owner: 'u1', title: 'new', updatedAt: new Date(5_000) })
  })

  it('replaceOne without a move reads nothing more and logs nothing', async () => {
    const { t, real, calls, signals, events } = setup()
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 'a' })
    calls.find = 0
    await t.replaceOne({ _id: 'a' as any }, { owner: 'u1', scope: 'a', title: 'x' })
    expect(calls.find).toBe(0)
    expect(await events()).toEqual([])
    expect(signals).toEqual([['u1']])
  })

  it('replaceOne that changes the access field logs the old value and signals both keys', async () => {
    const { t, real, signals, events } = setup()
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 'a' })
    await t.replaceOne({ _id: 'a' as any }, { owner: 'u2', scope: 'a' })
    const ev = await events()
    expect(ev).toHaveLength(1)
    expect(ev[0]).toMatchObject({ id: 'a', access: 'u1' })
    expect(signals.flat().sort()).toEqual(['u1', 'u2'])
  })

  it('replaceOne that drops the scope field logs the move', async () => {
    const { t, real, events } = setup()
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 'a' })
    await t.replaceOne({ _id: 'a' as any }, { owner: 'u1' })
    expect(await events()).toHaveLength(1)
  })

  it('updateOne with a document without operators replaces', async () => {
    const { t, real, events } = setup()
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 'a', gone: 1 })
    expect(await t.updateOne({ _id: 'a' as any }, { owner: 'u2', scope: 'a' } as any)).toBe(1)
    expect(await real.findOne({ _id: 'a' as any })).toEqual({ _id: 'a', owner: 'u2', scope: 'a', updatedAt: new Date(5_000) })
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
    expect(() => hooks.replace({ $set: {} })).toThrow('replacement document required')
    expect(() => hooks.replace([] as any)).toThrow('replacement document required')
    expect(() => hooks.update({ title: 'x' })).toThrow('operator update required')
  })
})
