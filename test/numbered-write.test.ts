import { describe, expect, it } from 'vitest'
import type { Collection, Db } from 'mongodb'
import { mongoNumbers, type Numbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tracked, type TrackedTarget } from '../src/server-mongo/tracked'
import { useMongoReplSet } from './support/mongo'

const freshDb = useMongoReplSet()

type Hooks = Partial<Record<string, (args: unknown[], call: () => Promise<unknown>) => Promise<unknown>>>

/** The collection with some driver methods wrapped: `hooks[name](args, call)` decides what the call does. */
function intercepted(real: Collection<any>, hooks: Hooks): Collection<any> {
  return new Proxy(real, {
    get(c, key) {
      const v = Reflect.get(c, key)
      if (typeof v !== 'function') return v
      const hook = typeof key === 'string' ? hooks[key] : undefined
      if (!hook) return v.bind(c)
      return (...args: unknown[]) => hook(args, () => v.apply(c, args))
    },
  })
}

/** A promise that resolves once `count` callers wait on it. */
function barrier(count: number) {
  let open!: () => void
  const opened = new Promise<void>((r) => (open = r))
  let waiting = 0
  return () => {
    if (++waiting >= count) open()
    return opened
  }
}

async function setup(o: { numbers?(db: Db, base: Numbers): Numbers; collection?(real: Collection<any>): Collection<any> } = {}) {
  const db = freshDb()
  const real = db.collection('notes')
  await db.createCollection('notes')
  const removals = mongoRemovals(db, { now: () => 1_000 })
  await removals.ensureIndexes()
  const base = mongoNumbers(db)
  const numbers = o.numbers ? o.numbers(db, base) : base
  const target = (collection: Collection<any> = real, n: Numbers = numbers): TrackedTarget => ({
    options: { collection, accessField: 'owner', updatedAt: 'updatedAt', membershipFields: ['scope'], removals, numbers: n, numberField: '_n', now: () => 5_000 },
  })
  const t = tracked(target(o.collection ? o.collection(real) : real))
  const events = () => db.collection('sync-removals').find({}).sort({ _id: 1 }).toArray()
  const doc = (id: string) => real.findOne({ _id: id as any })
  const record = () => db.collection<{ _id: string; seq: number; pending: { n: number }[] }>('sync-numbers').findOne({ _id: 'notes' })
  return { db, real, t, target, base, numbers, events, doc, record }
}

describe('single-document writes take a number', () => {
  it('every write stamps a number higher than the doc had', async () => {
    const { t, doc } = await setup()
    const seen: number[] = []
    const n = async () => seen.push((await doc('a'))!._n)
    await t.insertOne({ _id: 'a', owner: 'u1', scope: 's1', count: 0 })
    await n()
    await t.updateOne({ _id: 'a' as any }, { $inc: { count: 1 } })
    await n()
    await t.updateOne({ _id: 'a' as any }, { $set: { scope: 's2' } })
    await n()
    await t.findOneAndUpdate({ _id: 'a' as any }, { $set: { title: 'x' } })
    await n()
    await t.replaceOne({ _id: 'a' as any }, { owner: 'u1', scope: 's2', count: 9 })
    await n()
    expect(seen.every((v) => Number.isInteger(v) && v > 0)).toBe(true)
    for (let i = 1; i < seen.length; i++) expect(seen[i]).toBeGreaterThan(seen[i - 1])
    expect(await doc('a')).toMatchObject({ count: 9, updatedAt: new Date(5_000) })
  })

  it('an overtaken writer takes a fresh number', async () => {
    let gate!: () => void
    const held = new Promise<void>((r) => (gate = r))
    let firstTaken: number | undefined
    let tookFirst!: () => void
    const taken = new Promise<void>((r) => (tookFirst = r))
    const { t: writerB, target, real, doc } = await setup()
    await writerB.insertOne({ _id: 'a', owner: 'u1', scope: 's1', count: 0 })
    // Writer A: the same numbers, held right after its first take until B has written.
    const numbersA: Numbers = {
      ...target().options.numbers,
      async take(c) {
        const n = await target().options.numbers.take(c)
        if (firstTaken === undefined) {
          firstTaken = n
          tookFirst()
          await held
        }
        return n
      },
    }
    const writerA = tracked(target(real, numbersA))
    const a = writerA.updateOne({ _id: 'a' as any }, { $inc: { count: 1 } })
    await taken
    await writerB.updateOne({ _id: 'a' as any }, { $inc: { count: 10 } })
    const nB = (await doc('a'))!._n
    expect(nB).toBeGreaterThan(firstTaken!)
    gate()
    await a
    const final = await doc('a')
    expect(final!.count).toBe(11)
    expect(final!._n).toBeGreaterThan(nB)
  })

  it('a doc whose _n is above seq is written with a higher number in one re-take', async () => {
    let takes = 0
    const { t, real, doc } = await setup({
      numbers: (_, base) => ({
        ...base,
        take: (c, o) => {
          takes++
          return base.take(c, o)
        },
      }),
    })
    // A doc carrying a number far past the numbers record (restored, copied, or the record reset).
    await real.insertOne({ _id: 'a' as any, owner: 'u1', count: 0, _n: 1_000_000 })
    await t.updateOne({ _id: 'a' as any }, { $inc: { count: 1 } })
    const after = await doc('a')
    expect(after!.count).toBe(1)
    expect(after!._n).toBeGreaterThan(1_000_000)
    expect(takes).toBe(2)
  })

  it('the departure trace is in the log before the doc changes', async () => {
    const boom = new Error('write failed')
    const { t, real, events, doc, record } = await setup({
      collection: (c) =>
        intercepted(c, {
          findOneAndDelete: () => Promise.reject(boom),
          findOneAndUpdate: () => Promise.reject(boom),
        }),
    })
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0 })
    await expect(t.deleteOne({ _id: 'a' as any })).rejects.toBe(boom)
    expect(await doc('a')).toMatchObject({ owner: 'u1', scope: 's1' })
    const ev = await events()
    expect(ev).toHaveLength(1)
    expect(ev[0]).toMatchObject({ id: 'a', access: 'u1', fields: { owner: 'u1', scope: 's1' } })
    const rec = await record()
    expect(ev[0].n).toBe(rec!.seq)
    expect(rec!.pending).toEqual([])
    await expect(t.updateOne({ _id: 'a' as any }, { $set: { scope: 's2' } })).rejects.toBe(boom)
    expect(await events()).toHaveLength(2)
    expect(await doc('a')).toMatchObject({ scope: 's1' })
  })

  it('a write that loses the race re-reads and applies once', async () => {
    const wait = barrier(2)
    let reads = 0
    const { t, real, doc } = await setup({
      collection: (c) =>
        intercepted(c, {
          async findOne(_, call) {
            const r = await call()
            if (++reads <= 2) await wait()
            return r
          },
        }),
    })
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', count: 0, _n: 0 })
    await Promise.all([t.updateOne({ _id: 'a' as any }, { $inc: { count: 1 } }), t.updateOne({ _id: 'a' as any }, { $inc: { count: 1 } })])
    expect((await doc('a'))!.count).toBe(2)
    expect(reads).toBe(3)
  })

  it('gives up with retry after 20 attempts when the doc keeps changing', async () => {
    let writes = 0
    const { t, doc, record } = await setup({
      collection: (c) =>
        intercepted(c, {
          async findOneAndUpdate() {
            writes++
            return null
          },
        }),
    })
    await t.insertOne({ _id: 'a', owner: 'u1', count: 0 })
    await expect(t.updateOne({ _id: 'a' as any }, { $inc: { count: 1 } })).rejects.toMatchObject({ code: 'retry' })
    expect(writes).toBe(20)
    expect((await doc('a'))!.count).toBe(0)
    expect((await record())!.pending).toEqual([])
  })

  it('a reaped process does not complete its write', async () => {
    const clock = { mono: 0 }
    const { t, doc, real } = await setup({
      numbers: (db) => mongoNumbers(db, { deadAfterMs: 1_000, monotonic: () => clock.mono }),
      collection: (c) =>
        intercepted(c, {
          async findOne(_, call) {
            const r = await call()
            clock.mono += 600 // the process froze between its read and its write
            return r
          },
        }),
    })
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', count: 0, _n: 0 })
    await expect(t.updateOne({ _id: 'a' as any }, { $inc: { count: 1 } })).rejects.toMatchObject({ code: 'retry' })
    await expect(t.deleteOne({ _id: 'a' as any })).rejects.toMatchObject({ code: 'retry' })
    expect(await doc('a')).toMatchObject({ count: 0, _n: 0 })
  })

  it('bounds the doc write in time by the numbers', async () => {
    const seen: unknown[] = []
    const { t, numbers } = await setup({
      collection: (c) =>
        intercepted(c, {
          findOneAndUpdate(args, call) {
            seen.push((args[2] as { maxTimeMS?: number }).maxTimeMS)
            return call()
          },
        }),
    })
    expect(numbers.writeTimeoutMs).toBe(7_500)
    await t.insertOne({ _id: 'a', owner: 'u1' })
    await t.updateOne({ _id: 'a' as any }, { $set: { title: 'x' } })
    await t.updateOne({ _id: 'a' as any }, { $set: { title: 'y' } }, { maxTimeMS: 100 })
    await t.updateOne({ _id: 'a' as any }, { $set: { title: 'z' } }, { maxTimeMS: 60_000 })
    expect(seen).toEqual([7_500, 100, 7_500])
  })

  it('upsert: an insert and an update both leave a number not lower than before', async () => {
    const { t, doc } = await setup()
    expect(await t.updateOne({ _id: 'a' as any }, { $set: { owner: 'u1' }, $inc: { count: 1 } }, { upsert: true })).toBe(1)
    const first = (await doc('a'))!._n
    expect(first).toBeGreaterThan(0)
    expect(await t.updateOne({ _id: 'a' as any }, { $set: { owner: 'u1' }, $inc: { count: 1 } }, { upsert: true })).toBe(1)
    const second = await doc('a')
    expect(second!.count).toBe(2)
    expect(second!._n).toBeGreaterThan(first)
    expect(await t.replaceOne({ _id: 'b' as any }, { owner: 'u1' }, { upsert: true })).toBe(1)
    const b = (await doc('b'))!._n
    expect(b).toBeGreaterThan(second!._n)
    expect(await t.findOneAndUpdate({ _id: 'b' as any }, { $set: { title: 't' } }, { upsert: true, returnDocument: 'after' })).toMatchObject({ title: 't' })
    expect((await doc('b'))!._n).toBeGreaterThan(b)
  })

  it('upsert: two inserting the same _id at once both apply, the loser as an update', async () => {
    const wait = barrier(2)
    let reads = 0
    const { t, doc } = await setup({
      collection: (c) =>
        intercepted(c, {
          async findOne(_, call) {
            const r = await call()
            if (++reads <= 2) await wait()
            return r
          },
        }),
    })
    const up = () => t.updateOne({ _id: 'a' as any }, { $set: { owner: 'u1' }, $inc: { count: 1 } }, { upsert: true })
    expect(await Promise.all([up(), up()])).toEqual([1, 1])
    expect((await doc('a'))!.count).toBe(2)
  })

  it('upsert: a duplicate key on a doc the filter does not match is rethrown', async () => {
    const { t, real } = await setup()
    await real.insertOne({ _id: 'a' as any, owner: 'u1', _n: 0 })
    await expect(t.updateOne({ _id: 'a' as any, owner: 'u2' }, { $set: { title: 'x' } }, { upsert: true })).rejects.toMatchObject({ code: 11000 })
  })

  it('an upsert that moves a doc out of scope logs the trace first', async () => {
    const boom = new Error('write failed')
    const { t, real, events, doc } = await setup({
      collection: (c) => intercepted(c, { findOneAndUpdate: () => Promise.reject(boom) }),
    })
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0 })
    await expect(t.updateOne({ _id: 'a' as any }, { $set: { scope: 's2' } }, { upsert: true })).rejects.toBe(boom)
    expect(await events()).toEqual([expect.objectContaining({ id: 'a', access: 'u1', fields: { owner: 'u1', scope: 's1' } })])
    expect(await doc('a')).toMatchObject({ scope: 's1', _n: 0 })
  })

  it('the number is released when the write throws', async () => {
    const boom = new Error('write failed')
    const { t, real, record } = await setup({
      collection: (c) => intercepted(c, { findOneAndUpdate: () => Promise.reject(boom), findOneAndReplace: () => Promise.reject(boom) }),
    })
    await real.insertOne({ _id: 'a' as any, owner: 'u1', _n: 0 })
    await expect(t.insertOne({ _id: 'a', owner: 'u1' })).rejects.toMatchObject({ code: 11000 })
    await expect(t.updateOne({ _id: 'a' as any }, { $set: { title: 'x' } })).rejects.toBe(boom)
    await expect(t.replaceOne({ _id: 'a' as any }, { owner: 'u1' })).rejects.toBe(boom)
    await expect(t.findOneAndUpdate({ _id: 'a' as any }, { $set: { title: 'x' } })).rejects.toBe(boom)
    const rec = await record()
    expect(rec!.seq).toBe(4)
    expect(rec!.pending).toEqual([])
  })

  it('stamps the configured number field', async () => {
    const { target, real } = await setup()
    const t = tracked({ options: { ...target().options, numberField: 'v' } })
    await t.insertOne({ _id: 'a', owner: 'u1' })
    await t.updateOne({ _id: 'a' as any }, { $set: { title: 'x' } })
    const d = await real.findOne({ _id: 'a' as any })
    expect(d!.v).toBeGreaterThan(1)
    expect(d!._n).toBeUndefined()
  })
})
