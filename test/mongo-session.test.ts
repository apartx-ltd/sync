import type { ClientSession, Collection, Document } from 'mongodb'
import { describe, expect, it, vi } from 'vitest'
import { steppableNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals, type Removals } from '../src/server-mongo/removals'
import { tagRules } from '../src/server-mongo/tags'
import { tracked, type TrackedTarget } from '../src/server-mongo/tracked'
import { useMongoReplSet } from './support/mongo'

const freshDb = useMongoReplSet()
/** The tags a tracked write gives a doc of `u1`. */
const U1 = { _tags: ['owner:u1'], _tv: 1 }

// Where each driver method takes its options.
const OPTIONS_AT: Record<string, number> = {
  insertOne: 1,
  insertMany: 1,
  find: 1,
  findOne: 1,
  findOneAndDelete: 1,
  deleteMany: 1,
  deleteOne: 1,
  updateMany: 2,
  updateOne: 2,
  findOneAndUpdate: 2,
  findOneAndReplace: 2,
  bulkWrite: 1,
}

async function setup() {
  const db = freshDb()
  // A transaction cannot create a collection on every server version: create both up front.
  await db.createCollection('notes')
  await db.createCollection('sync-removals')
  const real = db.collection('notes')
  const calls: { method: string; options: Document | undefined }[] = []
  const collection = new Proxy(real, {
    get(c, key) {
      const v = Reflect.get(c, key)
      if (typeof v !== 'function' || typeof key !== 'string') return v
      return (...args: unknown[]) => {
        if (key in OPTIONS_AT) calls.push({ method: key, options: args[OPTIONS_AT[key]] as Document | undefined })
        return v.apply(c, args)
      }
    },
  }) as Collection<any>
  const records: { session: ClientSession | undefined }[] = []
  const base = mongoRemovals(db, { now: () => 1_000 })
  const removals: Removals = {
    ...base,
    ttlDays: base.ttlDays,
    record: (name, entries, o) => {
      records.push({ session: o?.session })
      return base.record(name, entries, o)
    },
  }
  const numbers = steppableNumbers(db)
  const target: TrackedTarget = {
    options: {
      collection,
      rules: tagRules({ access: [{ field: 'owner', values: () => [] }] }),
      updatedAt: 'updatedAt',
      membershipFields: ['scope'],
      removals,
      numbers,
      numberField: '_n',
      now: () => 5_000,
    },
  }
  const signals: string[][] = []
  const t = tracked(target, { signal: (k) => signals.push([...k].sort()) })
  const events = () => db.collection('sync-removals').find({}).toArray()
  const session = db.client.startSession()
  return { db, numbers, t, real, calls, records, events, signals, session }
}

describe('tracked writes in a session', () => {
  it('an aborted transaction leaves neither the delete nor its removal event', async () => {
    const { t, real, events, session } = await setup()
    await real.insertOne({ _id: 'n1' as any, owner: 'u1', scope: 'a', ...U1 })
    try {
      await expect(
        session.withTransaction(async () => {
          expect(await t.deleteOne({ _id: 'n1' as any }, { session })).toBe(1)
          throw new Error('abort')
        }),
      ).rejects.toThrow('abort')
    } finally {
      await session.endSession()
    }
    expect(await real.findOne({ _id: 'n1' as any })).not.toBeNull()
    expect(await events()).toEqual([])
  })

  it('a committed transaction keeps both', async () => {
    const { t, real, events, session } = await setup()
    await real.insertOne({ _id: 'n1' as any, owner: 'u1', scope: 'a', ...U1 })
    try {
      await session.withTransaction(async () => {
        expect(await t.deleteOne({ _id: 'n1' as any }, { session })).toBe(1)
      })
    } finally {
      await session.endSession()
    }
    expect(await real.findOne({ _id: 'n1' as any })).toBeNull()
    expect(await events()).toHaveLength(1)
  })

  it('an aborted transaction leaves no scope-move event', async () => {
    const { t, real, events, session } = await setup()
    await real.insertOne({ _id: 'n1' as any, owner: 'u1', scope: 'a', ...U1 })
    try {
      await expect(
        session.withTransaction(async () => {
          expect(await t.updateOne({ _id: 'n1' as any }, { $set: { scope: 'b' } }, { session })).toBe(1)
          throw new Error('abort')
        }),
      ).rejects.toThrow('abort')
    } finally {
      await session.endSession()
    }
    expect(await real.findOne({ _id: 'n1' as any })).toMatchObject({ scope: 'a' })
    expect(await events()).toEqual([])
  })

  it('every driver call of deleteMany carries the session', async () => {
    const { t, real, calls, records, session } = await setup()
    await real.insertMany([1, 2, 3, 4, 5].map((i) => ({ _id: `n${i}` as any, owner: 'u1', scope: 'a', ...U1 })))
    try {
      expect(await t.deleteMany({ owner: 'u1' }, { session, batch: 2 })).toBe(5)
    } finally {
      await session.endSession()
    }
    // The cursor, three bulk deletes, the final read.
    expect(calls.map((c) => c.method)).toEqual(['find', 'bulkWrite', 'bulkWrite', 'bulkWrite', 'find'])
    for (const c of calls) expect(c.options?.session, c.method).toBe(session)
    expect(records.length).toBe(3)
    for (const r of records) expect(r.session).toBe(session)
    // `batch` is the library's own option: the driver never sees it.
    for (const c of calls) expect(c.options && 'batch' in c.options, c.method).toBe(false)
  })

  it('every driver call of every tracked op carries the session', async () => {
    const { t, real, calls, records, session } = await setup()
    await real.insertMany([1, 2, 3].map((i) => ({ _id: `n${i}` as any, owner: 'u1', scope: 'a', ...U1 })))
    try {
      await t.insertOne({ _id: 'i1', owner: 'u1' }, { session })
      await t.insertMany([{ _id: 'i2', owner: 'u1' }], { session })
      await t.updateOne({ _id: 'n1' as any }, { $set: { scope: 'b' } }, { session })
      await t.updateOne({ _id: 'n1' as any }, { $set: { title: 'x' } }, { session })
      await t.updateOne({ _id: 'up1' as any }, { $set: { owner: 'u1' } }, { session, upsert: true })
      await t.replaceOne({ _id: 'n1' as any }, { owner: 'u2', scope: 'b' }, { session })
      await t.replaceOne({ _id: 'up2' as any }, { owner: 'u2' }, { session, upsert: true })
      await t.updateMany({ owner: 'u1' }, { $set: { scope: 'c' } }, { session, batch: 1 })
      await t.findOneAndUpdate({ _id: 'n2' as any }, { $set: { scope: 'd' } }, { session, returnDocument: 'after' })
      await t.findOneAndUpdate({ _id: 'n2' as any }, { $set: { t: 1 } }, { session, returnDocument: 'after', projection: { t: 1 } })
      await t.findOneAndUpdate({ _id: 'up3' as any }, { $set: { owner: 'u3' } }, { session, upsert: true })
      await t.findOneAndDelete({ _id: 'n3' as any }, { session })
      await t.deleteOne({ _id: 'n2' as any }, { session })
    } finally {
      await session.endSession()
    }
    expect(new Set(calls.map((c) => c.method))).toEqual(
      // `updateOne`: the tags stamped on a doc the write hid.
      new Set(['insertOne', 'insertMany', 'find', 'findOne', 'findOneAndUpdate', 'findOneAndReplace', 'findOneAndDelete', 'updateOne']),
    )
    for (const c of calls) expect(c.options?.session, c.method).toBe(session)
    expect(records.length).toBeGreaterThan(0)
    for (const r of records) expect(r.session).toBe(session)
  })

  it('findOneAndUpdate and findOneAndDelete refuse includeResultMetadata', async () => {
    const { t, real } = await setup()
    await real.insertOne({ _id: 'n1' as any, owner: 'u1' })
    // @ts-expect-error the result metadata would hide the doc tracking reads
    await expect(t.findOneAndUpdate({ _id: 'n1' as any }, { $set: { a: 1 } }, { includeResultMetadata: true })).rejects.toThrow(
      'includeResultMetadata',
    )
    // @ts-expect-error see above
    await expect(t.findOneAndDelete({ _id: 'n1' as any }, { includeResultMetadata: true })).rejects.toThrow('includeResultMetadata')
    expect(await real.findOne({ _id: 'n1' as any })).toEqual({ _id: 'n1', owner: 'u1' })
  })

  it('insertMany passes ordered through and signals the docs inserted before a duplicate key', async () => {
    const { t, real, signals } = await setup()
    await real.insertOne({ _id: 'dup' as any, owner: 'u0' })
    await expect(
      t.insertMany(
        [
          { _id: 'a', owner: 'u1' },
          { _id: 'dup', owner: 'u2' },
          { _id: 'b', owner: 'u3' },
        ],
        { ordered: false },
      ),
    ).rejects.toThrow()
    // Unordered: the doc after the duplicate is inserted too, and both inserted docs are signalled.
    expect((await real.find({}).toArray()).map((d) => d._id).sort()).toEqual(['a', 'b', 'dup'])
    expect(signals.flat().sort()).toEqual(['owner:u1', 'owner:u3'])
  })

  it('an ordered insertMany signals only the docs before the duplicate', async () => {
    const { t, real, signals } = await setup()
    await real.insertOne({ _id: 'dup' as any, owner: 'u0' })
    await expect(
      t.insertMany([
        { _id: 'a', owner: 'u1' },
        { _id: 'dup', owner: 'u2' },
        { _id: 'b', owner: 'u3' },
      ]),
    ).rejects.toThrow()
    expect((await real.find({}).toArray()).map((d) => d._id).sort()).toEqual(['a', 'dup'])
    expect(signals.flat()).toEqual(['owner:u1'])
  })

  it('deleteMany applies the caller collation to the docs it selects', async () => {
    const { t, real, events } = await setup()
    await real.insertMany([
      { _id: 'n1' as any, owner: 'u1', tag: 'Red', ...U1 },
      { _id: 'n2' as any, owner: 'u1', tag: 'red', ...U1 },
      { _id: 'n3' as any, owner: 'u1', tag: 'blue', ...U1 },
    ])
    expect(await t.deleteMany({ tag: 'red' }, { collation: { locale: 'en', strength: 2 } })).toBe(2)
    expect((await real.find({}).toArray()).map((d) => d._id)).toEqual(['n3'])
    expect((await events()).map((e) => e.id).sort()).toEqual(['n1', 'n2'])
  })

  it('a number taken inside a transaction stays in flight until the session ends', async () => {
    const { t, real, numbers, session } = await setup()
    session.startTransaction()
    await t.insertOne({ _id: 'a', owner: 'u1' }, { session })
    await session.commitTransaction()
    const n = (await real.findOne({ _id: 'a' as any }))!._n as number
    expect(await numbers.safe('notes')).toBeLessThan(n)
    await session.endSession()
    // The release on `ended` runs in the background.
    await vi.waitFor(async () => expect(await numbers.safe('notes')).toBe(n))
  })

  it('an aborted transaction leaves no doc, no trace, and releases its number', async () => {
    const { t, real, numbers, events, session } = await setup()
    await real.insertOne({ _id: 'n1' as any, owner: 'u1', scope: 'a', ...U1 })
    session.startTransaction()
    await t.deleteOne({ _id: 'n1' as any }, { session })
    await t.insertOne({ _id: 'a', owner: 'u1' }, { session })
    await session.abortTransaction()
    // Not yet released: a number taken and released after it does not move `safe` past it.
    const later = await numbers.take('notes')
    await numbers.release('notes', later)
    expect(await numbers.safe('notes')).toBeLessThan(later - 1)
    await session.endSession()
    expect(await real.findOne({ _id: 'a' as any })).toBeNull()
    expect(await real.findOne({ _id: 'n1' as any })).not.toBeNull()
    expect(await events()).toEqual([])
    const probe = await numbers.take('notes')
    await numbers.release('notes', probe)
    await vi.waitFor(async () => expect(await numbers.safe('notes')).toBe(probe))
  })

  it('a number re-taken inside a transaction releases the superseded one at once', async () => {
    const { t, real, numbers, session } = await setup()
    await real.insertOne({ _id: 'n1' as any, owner: 'u1', _n: 50 })
    session.startTransaction()
    await t.updateOne({ _id: 'n1' as any }, { $set: { title: 'x' } }, { session })
    await session.commitTransaction()
    const n = (await real.findOne({ _id: 'n1' as any }))!._n as number
    expect(n).toBeGreaterThan(50)
    // Only the final number is held: the superseded one was released at once.
    expect(await numbers.safe('notes')).toBe(n - 1)
    await session.endSession()
    // The release on `ended` runs in the background.
    await vi.waitFor(async () => expect(await numbers.safe('notes')).toBe(n))
  })

  it('two transactions on one collection do not conflict on the service record', async () => {
    const { t, real, numbers, db } = await setup()
    const s1 = db.client.startSession()
    const s2 = db.client.startSession()
    s1.startTransaction()
    s2.startTransaction()
    await Promise.all([t.insertOne({ _id: 'a', owner: 'u1' }, { session: s1 }), t.insertOne({ _id: 'b', owner: 'u1' }, { session: s2 })])
    await Promise.all([s1.commitTransaction(), s2.commitTransaction()])
    await s1.endSession()
    await s2.endSession()
    expect((await real.find({}).toArray()).map((d) => d._id).sort()).toEqual(['a', 'b'])
    const top = Math.max(...(await real.find({}).toArray()).map((d) => d._n))
    await vi.waitFor(async () => expect(await numbers.safe('notes')).toBe(top))
  })
})
