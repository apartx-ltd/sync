import { describe, expect, it } from 'vitest'
import type { Collection, Db } from 'mongodb'
import { steppableNumbers, type Numbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tagRules } from '../src/server-mongo/tags'

/** The tags a tracked write gives a doc of `u1`. */
const U1 = { _tags: ['owner:u1'], _tv: 1 }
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
  const base = steppableNumbers(db)
  const numbers = o.numbers ? o.numbers(db, base) : base
  const target = (collection: Collection<any> = real, n: Numbers = numbers): TrackedTarget => ({
    options: { collection, rules: tagRules({ access: [{ field: 'owner', values: () => [] }] }), updatedAt: 'updatedAt', membershipFields: ['scope'], removals, numbers: n, numberField: '_n', now: () => 5_000 },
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
    await real.insertOne({ _id: 'a' as any, owner: 'u1', count: 0, _n: 1_000_000, ...U1 })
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
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0, ...U1 })
    await expect(t.deleteOne({ _id: 'a' as any })).rejects.toBe(boom)
    expect(await doc('a')).toMatchObject({ owner: 'u1', scope: 's1' })
    const ev = await events()
    expect(ev).toHaveLength(1)
    expect(ev[0]).toMatchObject({ id: 'a', tags: ['owner:u1'], fields: { scope: 's1' } })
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
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', count: 0, _n: 0, ...U1 })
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
      // A quarter of deadAfterMs is the real maxTimeMS of the take and the write: kept well above a loaded machine's.
      numbers: (db) => steppableNumbers(db, { deadAfterMs: 30_000, heartbeatMs: 150_000, monotonic: () => clock.mono }),
      collection: (c) =>
        intercepted(c, {
          async findOne(_, call) {
            const r = await call()
            clock.mono += 18_000 // the process froze between its read and its write
            return r
          },
        }),
    })
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', count: 0, _n: 0, ...U1 })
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
    await real.insertOne({ _id: 'a' as any, owner: 'u1', _n: 0, ...U1 })
    await expect(t.updateOne({ _id: 'a' as any, owner: 'u2' }, { $set: { title: 'x' } }, { upsert: true })).rejects.toMatchObject({ code: 11000 })
  })

  it('an upsert that moves a doc out of scope logs the trace first', async () => {
    const boom = new Error('write failed')
    const { t, real, events, doc } = await setup({
      collection: (c) => intercepted(c, { findOneAndUpdate: () => Promise.reject(boom) }),
    })
    await real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0, ...U1 })
    await expect(t.updateOne({ _id: 'a' as any }, { $set: { scope: 's2' } }, { upsert: true })).rejects.toBe(boom)
    expect(await events()).toEqual([expect.objectContaining({ id: 'a', tags: ['owner:u1'], fields: { scope: 's1' } })])
    expect(await doc('a')).toMatchObject({ scope: 's1', _n: 0 })
  })

  it('the number is released when the write throws', async () => {
    const boom = new Error('write failed')
    const { t, real, record } = await setup({
      collection: (c) => intercepted(c, { findOneAndUpdate: () => Promise.reject(boom), findOneAndReplace: () => Promise.reject(boom) }),
    })
    await real.insertOne({ _id: 'a' as any, owner: 'u1', _n: 0, ...U1 })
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

describe('writes of many documents', () => {
  const seed = (real: Collection<any>, count: number, extra: Record<string, unknown> = {}) =>
    real.insertMany(Array.from({ length: count }, (_, i) => ({ _id: `d${String(i).padStart(4, '0')}`, owner: 'u1', scope: 's1', a: 0, b: 0, _n: 0, ...U1, ...extra })))

  /** Calls `between` once, after the first `find(...).toArray()` resolves and before its result is handed back. */
  const afterFirstRead = (between: () => Promise<unknown>) => {
    let first = true
    return (c: Collection<any>) =>
      intercepted(c, {
        find(args, call) {
          const cursor = (call as unknown as () => any)()
          if (!first) return cursor
          first = false
          const toArray = cursor.toArray.bind(cursor)
          cursor.toArray = async () => {
            const docs = await toArray()
            await between()
            return docs
          }
          return cursor
        },
      })
  }

  it('updateMany applies a non-idempotent modifier exactly once per doc under a concurrent writer', async () => {
    const singles: Promise<unknown>[] = []
    const seen = new Map<string, number>()
    let single!: ReturnType<typeof tracked>
    let real!: Collection<any>
    const pick = () => `d${String(Math.floor(Math.random() * 1000)).padStart(4, '0')}`
    const write = async (id: string) => {
      await single.updateOne({ _id: id as any }, { $inc: { b: 1 } })
      const d = await real.findOne({ _id: id as any })
      seen.set(id, Math.max(seen.get(id) ?? 0, d!._n))
    }
    const s = await setup({
      collection: afterFirstRead(async () => {
        // Half land between the batch read and its write, half run alongside the write.
        await Promise.all(Array.from({ length: 25 }, () => write(pick())))
        for (let i = 0; i < 25; i++) singles.push(write(pick()))
      }),
    })
    real = s.real
    single = tracked(s.target())
    await seed(real, 1000)
    expect(await s.t.updateMany({}, { $inc: { a: 1 } })).toBe(1000)
    await Promise.all(singles)
    const docs = await real.find().toArray()
    expect(docs.filter((d) => d.a !== 1)).toEqual([])
    expect(docs.reduce((sum, d) => sum + d.b, 0)).toBe(50)
    // No doc carries a number lower than one a single writer gave it.
    for (const d of docs) if (seen.has(d._id)) expect(d._n, d._id).toBeGreaterThanOrEqual(seen.get(d._id)!)
    expect((await s.record())!.pending).toEqual([])
  }, 60_000)

  it('a batch shares one number', async () => {
    const { t, real } = await setup()
    await seed(real, 5)
    expect(await t.updateMany({}, { $inc: { a: 1 } }, { batch: 2 })).toBe(5)
    const numbers = (await real.find().sort({ _id: 1 }).toArray()).map((d) => d._n)
    expect(numbers[0]).toBe(numbers[1])
    expect(numbers[2]).toBe(numbers[3])
    expect(new Set(numbers).size).toBe(3)
    expect(numbers[2]).toBeGreaterThan(numbers[0])
    expect(numbers[4]).toBeGreaterThan(numbers[2])
  })

  it('deleteMany logs every trace before any doc of the batch is deleted', async () => {
    const snapshots: { events: string[]; docs: string[] }[] = []
    let s!: Awaited<ReturnType<typeof setup>>
    let mover!: ReturnType<typeof tracked>
    const look = async () => {
      snapshots.push({
        events: (await s.events()).map((e) => `${e.id}:${e.fields.scope}`),
        docs: (await s.real.find().sort({ _id: 1 }).toArray()).map((d) => String(d._id)),
      })
    }
    const deletes = async (_: unknown[], call: () => Promise<unknown>) => {
      await look()
      if (snapshots.length === 1) await mover.updateOne({ _id: 'd0001' as any }, { $set: { scope: 's2' } })
      return call()
    }
    s = await setup({
      collection: (c) => intercepted(c, { deleteMany: deletes, deleteOne: deletes, bulkWrite: deletes, findOneAndDelete: deletes }),
    })
    mover = tracked(s.target())
    await seed(s.real, 5)
    expect(await s.t.deleteMany({ owner: 'u1' }, { batch: 3 })).toBe(5)
    expect(await s.real.countDocuments()).toBe(0)
    // Before the first batch is written: its three traces, all five docs still there.
    expect(snapshots[0].events.slice(0, 3).sort()).toEqual(['d0000:s1', 'd0001:s1', 'd0002:s1'])
    expect(snapshots[0].docs).toHaveLength(5)
    // d0001 moved to s2 by a later writer before the batch was written: deleted only after its s2 trace.
    const d1 = (await s.events()).filter((e) => e.id === 'd0001').map((e) => e.fields.scope)
    expect(d1).toEqual(['s1', 's1', 's2'])
    const traceS2 = (await s.events()).find((e) => e.id === 'd0001' && e.fields.scope === 's2')!
    const moved = (await s.events()).filter((e) => e.id === 'd0001' && e.fields.scope === 's1').map((e) => e.n)
    expect(traceS2.n).toBeGreaterThan(Math.max(...moved))
    for (const snap of snapshots) {
      for (const id of ['d0003', 'd0004']) if (!snap.docs.includes(id)) expect(snap.events.some((e) => e.startsWith(id))).toBe(true)
    }
    expect((await s.record())!.pending).toEqual([])
  })

  it('insertMany stamps one number on the batch', async () => {
    const { t, real, record } = await setup()
    await t.insertMany([1, 2, 3].map((i) => ({ _id: `i${i}`, owner: 'u1' })))
    const numbers = (await real.find().toArray()).map((d) => d._n)
    expect(new Set(numbers).size).toBe(1)
    expect(numbers[0]).toBeGreaterThan(0)
    expect((await record())!.seq).toBe(numbers[0])
  })

  it('bulkWrite: mixed ops, each doc ends with a number not lower than before', async () => {
    const { t, real } = await setup()
    await seed(real, 6)
    // A doc carrying a number far past the numbers record.
    await real.updateOne({ _id: 'd0002' as any }, { $set: { _n: 1_000_000 } })
    const before = new Map((await real.find().toArray()).map((d) => [d._id, d._n]))
    const res = await t.bulkWrite([
      { insertOne: { document: { _id: 'new', owner: 'u1' } } },
      { updateOne: { filter: { _id: 'd0000' }, update: { $inc: { a: 1 } } } },
      { updateMany: { filter: { _id: { $in: ['d0001', 'd0002'] } }, update: { $inc: { a: 1 } } } },
      { replaceOne: { filter: { _id: 'd0003' }, replacement: { owner: 'u1', a: 7 } } },
      { deleteOne: { filter: { _id: 'd0004' } } },
      { deleteMany: { filter: { _id: 'd0005' } } },
    ])
    expect(res).toEqual({ insertedCount: 1, matchedCount: 4, modifiedCount: 4, deletedCount: 2, upsertedCount: 0 })
    const after = await real.find().toArray()
    expect(after.map((d) => d._id).sort()).toEqual(['d0000', 'd0001', 'd0002', 'd0003', 'new'])
    for (const d of after) {
      const id = String(d._id)
      expect(Number.isInteger(d._n), id).toBe(true)
      if (before.has(d._id)) expect(d._n, id).toBeGreaterThan(before.get(d._id)!)
    }
    expect((await real.findOne({ _id: 'd0002' as any }))!._n).toBeGreaterThan(1_000_000)
  })

  it('updateMany drops a doc that no longer matches when read again', async () => {
    let s!: Awaited<ReturnType<typeof setup>>
    s = await setup({
      collection: afterFirstRead(() => tracked(s.target()).updateOne({ _id: 'd0001' as any }, { $set: { owner: 'u2' } })),
    })
    await seed(s.real, 3)
    expect(await s.t.updateMany({ owner: 'u1' }, { $inc: { a: 1 } })).toBe(2)
    expect((await s.doc('d0001'))!.a).toBe(0)
    expect((await s.doc('d0000'))!.a).toBe(1)
  })

  it('updateMany gives up with retry after 20 passes; the docs written stay, the number is released', async () => {
    let passes = 0
    const { t, real, record } = await setup({
      collection: (c) =>
        intercepted(c, {
          async findOneAndUpdate(args, call) {
            // d0001 never matches: another writer always got there first.
            if (JSON.stringify(args[0]).includes('d0001')) {
              passes++
              return null
            }
            return call()
          },
        }),
    })
    await seed(real, 3)
    await expect(t.updateMany({}, { $inc: { a: 1 } })).rejects.toMatchObject({ code: 'retry' })
    expect(passes).toBe(20)
    expect((await real.find().sort({ _id: 1 }).toArray()).map((d) => d.a)).toEqual([1, 0, 1])
    expect((await record())!.pending).toEqual([])
  })

  it('a pause mid-pass past the reap limit starts no further doc write of the batch', async () => {
    const clock = { mono: 0 }
    let writes = 0
    const { t, real, record } = await setup({
      // A quarter of deadAfterMs is the real maxTimeMS of the take and the writes: kept well above a loaded machine's.
      numbers: (db) => steppableNumbers(db, { deadAfterMs: 30_000, heartbeatMs: 150_000, monotonic: () => clock.mono }),
      collection: (c) =>
        intercepted(c, {
          findOneAndUpdate(_, call) {
            // The process freezes once the first doc write has started.
            if (++writes === 1) clock.mono += 18_000
            return call()
          },
        }),
    })
    await seed(real, 40)
    await expect(t.updateMany({}, { $inc: { a: 1 } })).rejects.toMatchObject({ code: 'retry' })
    expect(writes).toBe(1)
    expect(await real.countDocuments({ a: 1 })).toBe(1)
    expect((await record())!.pending).toEqual([])
  })

  it('a failing doc write rejects once every write of the pass has settled', async () => {
    const boom = new Error('write failed')
    let inFlight = 0
    const { t, real, record } = await setup({
      collection: (c) =>
        intercepted(c, {
          async findOneAndUpdate(args, call) {
            if (JSON.stringify(args[0]).includes('d0000')) throw boom
            inFlight++
            try {
              await new Promise((r) => setTimeout(r, 20))
              return await call()
            } finally {
              inFlight--
            }
          },
        }),
    })
    await seed(real, 5)
    await expect(t.updateMany({}, { $inc: { a: 1 } })).rejects.toBe(boom)
    expect(inFlight).toBe(0)
    expect((await record())!.pending).toEqual([])
    expect((await real.findOne({ _id: 'd0000' as any }))!.a).toBe(0)
  })
})
