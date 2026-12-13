import { describe, expect, it } from 'vitest'
import type Dexie from 'dexie'
import { defineCollection, type MutationTx } from '../src/define'
import { openDatabase } from '../src/db'
import { mingoEngine } from '../src/engine-mingo'
import { createTxBuffer, txFrom } from '../src/write/tx'

let counter = 0
const dbName = () => `tx-test-${++counter}-${Math.random().toString(36).slice(2)}`
const defs = [defineCollection({ name: 'notes' }), defineCollection({ name: 'tasks' })]
const engine = mingoEngine()

async function setup(docs: Record<string, unknown>[] = []): Promise<Dexie> {
  const db = await openDatabase(dbName(), defs)
  await db.table('notes').bulkPut(docs)
  return db
}

/** Runs `fn` with a fresh tx inside one rw transaction, then flushes when asked. */
async function inTx<R>(db: Dexie, fn: (tx: MutationTx) => Promise<R>, flush = true) {
  return db.transaction('rw', db.tables, async () => {
    const created = createTxBuffer(db, defs)
    const result = await fn(txFrom(created.ops, defs.map((d) => d.name), engine))
    const touched = flush ? await created.flush() : []
    return { result, touched }
  })
}

describe('createTxBuffer + txFrom', () => {
  it('a selector read goes through the filter cursor of select, never all; ops without select fall back to all, same result', async () => {
    const db = await setup([{ _id: 'a', n: 1 }, { _id: 'b', n: 2 }, { _id: 'c', n: 3 }])
    await db.transaction('rw', db.tables, async () => {
      const { ops } = createTxBuffer(db, defs)
      await ops.put('notes', { _id: 'd', n: 4 })
      await ops.remove('notes', 'c')
      let allCalls = 0
      const streaming = txFrom({ ...ops, all: (c) => (allCalls++, ops.all(c)) }, ['notes'], engine)
      const fallback = txFrom({ ...ops, select: undefined }, ['notes'], engine)
      const fromSelect = await streaming.notes.find({ n: { $gte: 2 } }).fetchAsync()
      expect(allCalls).toBe(0)
      expect(fromSelect).toEqual([{ _id: 'b', n: 2 }, { _id: 'd', n: 4 }])
      expect(await fallback.notes.find({ n: { $gte: 2 } }).fetchAsync()).toEqual(fromSelect)
    })
    db.close()
  })

  it('exposes one collection per def and nothing else', async () => {
    const db = await setup()
    await inTx(db, async (tx) => {
      expect(tx.notes).toBeDefined()
      expect(tx.tasks).toBeDefined()
      expect(tx.unknown).toBeUndefined()
    })
    db.close()
  })

  it('an insert is visible to findOneAsync and find before flush, and not in the table', async () => {
    const db = await setup([{ _id: 'a', n: 1 }])
    const { result } = await inTx(
      db,
      async (tx) => {
        expect(await tx.notes.insertAsync({ _id: 'b', n: 2 })).toBe('b')
        const one = await tx.notes.findOneAsync('b')
        const bySelector = await tx.notes.findOneAsync({ n: 2 })
        const all = await tx.notes.find({}, { sort: { n: 1 } }).fetchAsync()
        const inTable = await db.table('notes').get('b')
        return { one, bySelector, all, inTable }
      },
      false,
    )
    expect(result.one).toEqual({ _id: 'b', n: 2 })
    expect(result.bySelector).toEqual({ _id: 'b', n: 2 })
    expect(result.all).toEqual([{ _id: 'a', n: 1 }, { _id: 'b', n: 2 }])
    expect(result.inTable).toBeUndefined()
    expect(await db.table('notes').count()).toBe(1)
    expect(await db.table('_base').count()).toBe(0)
    db.close()
  })

  it('insert without _id or with an existing _id is bad_request', async () => {
    const db = await setup([{ _id: 'a', n: 1 }])
    await inTx(db, async (tx) => {
      await expect(tx.notes.insertAsync({ n: 1 } as never)).rejects.toMatchObject({ code: 'bad_request' })
      await expect(tx.notes.insertAsync({ _id: 'a', n: 9 })).rejects.toMatchObject({ code: 'bad_request' })
      await tx.notes.insertAsync({ _id: 'b', n: 2 })
      await expect(tx.notes.insertAsync({ _id: 'b', n: 9 })).rejects.toMatchObject({ code: 'bad_request' })
      expect(await tx.notes.findOneAsync('b')).toEqual({ _id: 'b', n: 2 })
      expect(await tx.notes.findOneAsync('a')).toEqual({ _id: 'a', n: 1 })
    })
    db.close()
  })

  it('a removed doc can be inserted again', async () => {
    const db = await setup([{ _id: 'a', n: 1 }])
    await inTx(db, async (tx) => {
      await tx.notes.removeAsync('a')
      await tx.notes.insertAsync({ _id: 'a', n: 5 })
    })
    expect(await db.table('notes').get('a')).toEqual({ _id: 'a', n: 5 })
    db.close()
  })

  it('updateAsync of a missing doc returns 0; of an existing one applies the modifier and returns 1', async () => {
    const db = await setup([{ _id: 'a', n: 1 }])
    const { result } = await inTx(db, async (tx) => ({
      missing: await tx.notes.updateAsync('zz', { $set: { n: 2 } }),
      hit: await tx.notes.updateAsync('a', { $inc: { n: 2 } }),
      seen: await tx.notes.findOneAsync('a'),
    }))
    expect(result).toEqual({ missing: 0, hit: 1, seen: { _id: 'a', n: 3 } })
    expect(await db.table('notes').get('zz')).toBeUndefined()
    expect(await db.table('notes').get('a')).toEqual({ _id: 'a', n: 3 })
    db.close()
  })

  it('updateAsync that changes _id is bad_request', async () => {
    const db = await setup([{ _id: 'a', n: 1 }])
    await inTx(db, async (tx) => {
      await expect(tx.notes.updateAsync('a', { $set: { _id: 'b' } })).rejects.toMatchObject({ code: 'bad_request' })
      expect(await tx.notes.findOneAsync('a')).toEqual({ _id: 'a', n: 1 })
    })
    db.close()
  })

  it('removeAsync hides the doc from find and findOneAsync; a missing doc returns 0', async () => {
    const db = await setup([{ _id: 'a', n: 1 }, { _id: 'b', n: 2 }])
    const { result } = await inTx(
      db,
      async (tx) => ({
        missing: await tx.notes.removeAsync('zz'),
        hit: await tx.notes.removeAsync('a'),
        again: await tx.notes.removeAsync('a'),
        all: await tx.notes.find().fetchAsync(),
        one: await tx.notes.findOneAsync('a'),
      }),
      false,
    )
    expect(result).toEqual({ missing: 0, hit: 1, again: 0, all: [{ _id: 'b', n: 2 }], one: undefined })
    expect(await db.table('notes').count()).toBe(2)
    db.close()
  })

  it('find with sort, skip and limit takes the buffer into account', async () => {
    const db = await setup([
      { _id: 'a', n: 1 },
      { _id: 'b', n: 2 },
      { _id: 'c', n: 3 },
    ])
    const { result } = await inTx(
      db,
      async (tx) => {
        await tx.notes.insertAsync({ _id: 'd', n: 0 })
        await tx.notes.updateAsync('c', { $set: { n: -1 } })
        await tx.notes.removeAsync('a')
        return {
          top2: await tx.notes.find({}, { sort: { n: 1 }, limit: 2 }).fetchAsync(),
          desc: await tx.notes.find({ n: { $gte: 0 } }, { sort: { n: -1 }, skip: 1 }).fetchAsync(),
        }
      },
      false,
    )
    expect(result.top2).toEqual([{ _id: 'c', n: -1 }, { _id: 'd', n: 0 }])
    expect(result.desc).toEqual([{ _id: 'd', n: 0 }])
    db.close()
  })

  it('reads are deep copies: mutating a result does not change buffered state', async () => {
    const db = await setup([{ _id: 'a', n: { v: 1 } }])
    await inTx(db, async (tx) => {
      const doc = { _id: 'b', n: { v: 2 } }
      await tx.notes.insertAsync(doc)
      doc.n.v = 99
      const read = (await tx.notes.findOneAsync('b'))!
      ;(read.n as { v: number }).v = 100
      const [first] = await tx.notes.find({ _id: 'b' }).fetchAsync()
      ;(first.n as { v: number }).v = 101
      expect(await tx.notes.findOneAsync('b')).toEqual({ _id: 'b', n: { v: 2 } })
    })
    expect(await db.table('notes').get('b')).toEqual({ _id: 'b', n: { v: 2 } })
    db.close()
  })

  it('flush writes tables, _base once per doc with the server version, and returns touched pairs in order', async () => {
    const db = await setup([{ _id: 'a', n: 1 }, { _id: 'b', n: 2 }])
    const first = await inTx(db, async (tx) => {
      await tx.notes.updateAsync('b', { $set: { n: 20 } })
      await tx.tasks.insertAsync({ _id: 't', title: 'x' })
      await tx.notes.removeAsync('a')
      await tx.notes.updateAsync('b', { $set: { n: 21 } })
      await tx.notes.updateAsync('zz', { $set: { n: 0 } })
    })
    expect(first.touched).toEqual([
      { collection: 'notes', id: 'b' },
      { collection: 'tasks', id: 't' },
      { collection: 'notes', id: 'a' },
    ])
    expect(await db.table('notes').toArray()).toEqual([{ _id: 'b', n: 21 }])
    expect(await db.table('tasks').toArray()).toEqual([{ _id: 't', title: 'x' }])
    expect(await db.table('_base').get(['notes', 'b'])).toEqual({ collection: 'notes', id: 'b', doc: { _id: 'b', n: 2 } })
    expect(await db.table('_base').get(['notes', 'a'])).toEqual({ collection: 'notes', id: 'a', doc: { _id: 'a', n: 1 } })
    expect(await db.table('_base').get(['tasks', 't'])).toEqual({ collection: 'tasks', id: 't', doc: null })
    expect(await db.table('_base').count()).toBe(3)

    // A second edit of the same doc keeps the first base.
    await inTx(db, async (tx) => {
      await tx.notes.updateAsync('b', { $set: { n: 22 } })
      await tx.tasks.updateAsync('t', { $set: { title: 'y' } })
    })
    expect(await db.table('notes').get('b')).toEqual({ _id: 'b', n: 22 })
    expect(await db.table('_base').get(['notes', 'b'])).toEqual({ collection: 'notes', id: 'b', doc: { _id: 'b', n: 2 } })
    expect(await db.table('_base').get(['tasks', 't'])).toEqual({ collection: 'tasks', id: 't', doc: null })
    db.close()
  })

  it('without flush nothing is written', async () => {
    const db = await setup([{ _id: 'a', n: 1 }])
    await inTx(
      db,
      async (tx) => {
        await tx.notes.insertAsync({ _id: 'b' })
        await tx.notes.removeAsync('a')
      },
      false,
    )
    expect(await db.table('notes').toArray()).toEqual([{ _id: 'a', n: 1 }])
    expect(await db.table('_base').count()).toBe(0)
    db.close()
  })
})
