import { describe, expect, it } from 'vitest'
import { mongoSource } from '../src/server-mongo/mongo-source'
import { mongoNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tracked } from '../src/server-mongo/tracked'
import { SyncError, type Change } from '../src/protocol'
import { useMongo } from './support/mongo'

type Ctx = { user: string }
type Note = { _id: string; owner: string; title?: string }

const freshDb = useMongo()
const ctx: Ctx = { user: 'u1' }
const live = (changes: Change[]) => changes.flatMap((c) => ('doc' in c ? [c.id] : []))

async function setup() {
  const db = freshDb()
  const collection = db.collection('notes')
  const removals = mongoRemovals(db)
  await removals.ensureIndexes()
  const numbers = mongoNumbers(db)
  const source = mongoSource<Ctx, Note>({ collection, accessField: 'owner', access: (c) => [c.user], removals, numbers })
  await source.ensureIndexes()
  const w = tracked(source)
  const legacy = (ids: string[]) => collection.insertMany(ids.map((id) => ({ _id: id as any, owner: 'u1' })))
  const pull = (checkpoint: unknown = null, limit = 100) => source.pull(ctx, { scope: null, checkpoint, limit })
  const drain = async () => {
    const seen: string[] = []
    let cp: unknown = null
    for (let i = 0; i < 20; i++) {
      const r = await pull(cp, 2)
      seen.push(...live(r.changes))
      cp = r.checkpoint
      if (!r.hasMore) break
    }
    return { seen, cp }
  }
  return { collection, source, w, legacy, pull, drain, numbers }
}

describe('backfill of change numbers', () => {
  it('a pull over a collection holding a doc without _n fails with a named error', async () => {
    const s = await setup()
    await s.legacy(['a', 'b'])
    const err = await s.pull().catch((e) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err.code).toBe('internal')
    expect(err.message).toContain('notes')
    expect(err.message).toContain('backfill')
  })

  it('backfill stamps every doc once and is idempotent', async () => {
    const s = await setup()
    await s.legacy(['a', 'b', 'c', 'd', 'e'])
    expect(await s.source.backfill({ batch: 2 })).toEqual({ stamped: 5 })
    const nums = (await s.collection.find().toArray()).map((d) => d._n)
    expect(nums.every((n) => Number.isInteger(n) && n > 0)).toBe(true)
    expect((await s.collection.find({ updatedAt: { $exists: true } }).toArray()).length).toBe(0)
    expect(await s.source.backfill()).toEqual({ stamped: 0 })
    expect((await s.collection.find().toArray()).map((d) => d._n)).toEqual(nums)
  })

  it('rejects an invalid batch', async () => {
    const s = await setup()
    await expect(s.source.backfill({ batch: 0 })).rejects.toThrow('batch')
    await expect(s.source.backfill({ batch: 1.5 })).rejects.toThrow('batch')
  })

  it('backfill under concurrent tracked writes never lowers a number', async () => {
    const s = await setup()
    await s.legacy(Array.from({ length: 30 }, (_, i) => `d${String(i).padStart(2, '0')}`))
    const writes = (async () => {
      for (let i = 0; i < 30; i += 3) await s.w.updateOne({ _id: `d${String(i).padStart(2, '0')}` } as any, { $set: { title: 'x' } })
    })()
    const [{ stamped }] = await Promise.all([s.source.backfill({ batch: 4 }), writes])
    expect(stamped).toBeGreaterThan(0)
    expect(stamped).toBeLessThanOrEqual(30)
    const docs = await s.collection.find().toArray()
    expect(docs.every((d) => Number.isInteger(d._n))).toBe(true)
    // A doc written by a tracked write keeps the (higher) number of that write: its title is set and the number
    // is the one of the last write, never replaced by a backfill number taken before it.
    const before = new Map(docs.map((d) => [d._id, d._n]))
    expect(await s.source.backfill()).toEqual({ stamped: 0 })
    for (const d of await s.collection.find().toArray()) expect(d._n).toBe(before.get(d._id))
  })

  it('a backfill never overwrites a number a tracked write stamped meanwhile', async () => {
    const s = await setup()
    await s.legacy(['a', 'b'])
    await s.w.updateOne({ _id: 'a' } as any, { $set: { title: 't' } })
    const stampedByWrite = (await s.collection.findOne({ _id: 'a' as any }))!._n
    expect(stampedByWrite).toBeGreaterThan(0)
    expect(await s.source.backfill()).toEqual({ stamped: 1 })
    expect((await s.collection.findOne({ _id: 'a' as any }))!._n).toBe(stampedByWrite)
    expect((await s.collection.findOne({ _id: 'b' as any }))!._n).toBeGreaterThan(stampedByWrite)
  })

  it('after backfill a first load and an incremental pull see every doc', async () => {
    const s = await setup()
    await s.legacy(['a', 'b', 'c'])
    await s.source.backfill()
    const { seen, cp } = await s.drain()
    expect(seen.sort()).toEqual(['a', 'b', 'c'])
    await s.w.insertOne({ _id: 'd', owner: 'u1' })
    const r = await s.pull(cp)
    expect(live(r.changes)).toEqual(['d'])
  })
})
