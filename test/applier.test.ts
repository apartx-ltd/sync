import { describe, expect, it } from 'vitest'
import type Dexie from 'dexie'
import { defineCollection, defineMutation, type MutationTx } from '../src/define'
import { openDatabase } from '../src/db'
import { mingoEngine } from '../src/engine-mingo'
import { localApplier } from '../src/write/applier'
import { createTxBuffer, txFrom, type TxOps } from '../src/write/tx'

let counter = 0
const dbName = () => `applier-test-${++counter}-${Math.random().toString(36).slice(2)}`
const defs = [defineCollection({ name: 'notes' }), defineCollection({ name: 'tasks' })]
const engine = mingoEngine()

async function setup(docs: Record<string, unknown>[] = []): Promise<Dexie> {
  const db = await openDatabase(dbName(), defs)
  await db.table('notes').bulkPut(docs)
  return db
}

/** Runs `fn` with fresh ops and the tx over them inside one rw transaction, without flushing. */
async function inTx<R>(db: Dexie, fn: (tx: MutationTx, ops: TxOps) => Promise<R>): Promise<R> {
  return db.transaction('rw', db.tables, async () => {
    const { ops } = createTxBuffer(db, defs)
    return fn(txFrom(ops, defs.map((d) => d.name), engine), ops)
  })
}

describe('txFrom over createTxBuffer', () => {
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

  it('updateAsync of a missing doc returns 0', async () => {
    const db = await setup([{ _id: 'a', n: 1 }])
    const missing = await inTx(db, (tx) => tx.notes.updateAsync('zz', { $set: { n: 2 } }))
    expect(missing).toBe(0)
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

  it('find with sort, skip and limit sees the writes of the same transaction and not the removed docs', async () => {
    const db = await setup([
      { _id: 'a', n: 1 },
      { _id: 'b', n: 2 },
      { _id: 'c', n: 3 },
    ])
    const result = await inTx(db, async (tx) => {
      await tx.notes.insertAsync({ _id: 'd', n: 0 })
      await tx.notes.updateAsync('c', { $set: { n: -1 } })
      await tx.notes.removeAsync('a')
      return {
        top2: await tx.notes.find({}, { sort: { n: 1 }, limit: 2 }).fetchAsync(),
        desc: await tx.notes.find({ n: { $gte: 0 } }, { sort: { n: -1 }, skip: 1 }).fetchAsync(),
      }
    })
    expect(result.top2).toEqual([{ _id: 'c', n: -1 }, { _id: 'd', n: 0 }])
    expect(result.desc).toEqual([{ _id: 'd', n: 0 }])
    db.close()
  })
})

describe('TxOps', () => {
  it('put of a doc without a string _id or with an uncloneable value is bad_request', async () => {
    const db = await setup()
    await inTx(db, async (_tx, ops) => {
      await expect(ops.put('notes', { n: 1 } as never)).rejects.toMatchObject({ code: 'bad_request' })
      await expect(ops.put('notes', { _id: '' })).rejects.toMatchObject({ code: 'bad_request' })
      await expect(ops.put('notes', { _id: 7 } as never)).rejects.toMatchObject({ code: 'bad_request' })
      await expect(ops.put('notes', { _id: 'a', f: () => 1 })).rejects.toMatchObject({ code: 'bad_request' })
    })
    db.close()
  })

  it('an unknown collection is unknown_collection', async () => {
    const db = await setup()
    await inTx(db, async (_tx, ops) => {
      await expect(ops.get('nope', 'a')).rejects.toMatchObject({ code: 'unknown_collection' })
      await expect(ops.all('nope')).rejects.toMatchObject({ code: 'unknown_collection' })
      await expect(ops.put('nope', { _id: 'a' })).rejects.toMatchObject({ code: 'unknown_collection' })
      await expect(ops.remove('nope', 'a')).rejects.toMatchObject({ code: 'unknown_collection' })
    })
    db.close()
  })

  it('get and all return clones with the buffered writes applied', async () => {
    const db = await setup([{ _id: 'a', n: { v: 1 } }, { _id: 'b', n: { v: 2 } }])
    await inTx(db, async (_tx, ops) => {
      await ops.put('notes', { _id: 'c', n: { v: 3 } })
      await ops.remove('notes', 'a')
      const c = (await ops.get('notes', 'c'))!
      ;(c.n as { v: number }).v = 99
      expect(await ops.get('notes', 'c')).toEqual({ _id: 'c', n: { v: 3 } })
      expect(await ops.get('notes', 'a')).toBeUndefined()
      const all = await ops.all('notes')
      expect(all).toEqual([{ _id: 'b', n: { v: 2 } }, { _id: 'c', n: { v: 3 } }])
      ;(all[1].n as { v: number }).v = 100
      expect(await ops.get('notes', 'c')).toEqual({ _id: 'c', n: { v: 3 } })
    })
    db.close()
  })
})

describe('localApplier', () => {
  const mutations = {
    'notes/add': defineMutation<{ _id: string }>({
      name: 'notes/add',
      async apply(tx, args) {
        await tx.notes.insertAsync({ _id: args._id })
      },
    }),
    'notes/server-only': defineMutation({ name: 'notes/server-only' }),
    'notes/pay': defineMutation({ name: 'notes/pay', online: true }),
  }
  const applier = localApplier(mutations, defs, engine)

  it('describes known mutations and returns undefined for an unknown name', () => {
    expect(applier.describe('nope')).toBeUndefined()
    expect(applier.describe('toString')).toBeUndefined()
    expect(applier.describe('notes/add')).toEqual({ apply: true, online: false })
    expect(applier.describe('notes/server-only')).toEqual({ apply: false, online: false })
    expect(applier.describe('notes/pay')).toEqual({ apply: false, online: true })
  })

  it('runs apply over the ops', async () => {
    const db = await setup()
    await db.transaction('rw', db.tables, async () => {
      const { ops, flush } = createTxBuffer(db, defs)
      await applier.run('notes/add', { _id: 'x' }, ops)
      expect(await flush()).toEqual([{ collection: 'notes', id: 'x' }])
    })
    expect(await db.table('notes').toArray()).toEqual([{ _id: 'x' }])
    db.close()
  })
})
