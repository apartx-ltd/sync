import { afterEach, describe, expect, it } from 'vitest'
import { SyncError, type Change } from '../src/protocol'
import { mongoSource } from '../src/server-mongo/mongo-source'
import { mongoSyncServer } from '../src/server-mongo/mongo-sync-server'
import { steppableNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tracked } from '../src/server-mongo/tracked'
import { useMongo } from './support/mongo'

type Ctx = { user: string; teams?: string[] }
type Note = { _id: string; owner: string; team?: string; title?: string }

const freshDb = useMongo()
const live = (changes: Change[]) => changes.flatMap((c) => ('doc' in c ? [c.id] : []))
const deleted = (changes: Change[]) => changes.flatMap((c) => ('deleted' in c ? [c.id] : []))

async function setup(o: { rulesVersion?: number; team?: boolean } = {}) {
  const db = freshDb()
  const collection = db.collection('notes')
  const removals = mongoRemovals(db)
  await removals.ensureIndexes()
  const numbers = steppableNumbers(db)
  const source = mongoSource<Ctx, Note>({
    collection,
    access: [
      { field: 'owner', values: (c) => [c.user] },
      ...(o.team ? [{ field: 'team', values: (c: Ctx) => c.teams ?? [] }] : []),
    ],
    rulesVersion: o.rulesVersion,
    removals,
    numbers,
  })
  await source.ensureIndexes()
  const w = tracked(source)
  const pull = (user: string, checkpoint: unknown = null, limit = 100) => source.pull({ user }, { scope: null, checkpoint, limit })
  /** Every page of `user`'s stream from `cp`: the live ids, the deleted ids and the checkpoint it ends at. */
  const drain = async (user: string, cp: unknown = null) => {
    const seen: string[] = []
    const gone: string[] = []
    for (let i = 0; i < 100; i++) {
      const r = await pull(user, cp, 50)
      seen.push(...live(r.changes))
      gone.push(...deleted(r.changes))
      cp = r.checkpoint
      if (!r.hasMore) break
    }
    return { seen, gone, cp }
  }
  const doc = (id: string) => collection.findOne({ _id: id as any })
  return { db, collection, source, w, pull, drain, doc, numbers }
}

// Thousands of docs and racing writers: slow under a loaded full run.
describe('retag()', { timeout: 30_000 }, () => {
  it('fills the tags of every doc tagged under an older rules version, in batches; the stream opens; a repeat finds nothing', async () => {
    const s = await setup({ rulesVersion: 2, team: true })
    const docs = Array.from({ length: 2500 }, (_, i) => ({
      _id: `d${String(i).padStart(4, '0')}`,
      owner: 'u1',
      team: i % 2 === 0 ? 't1' : 't2',
      _tags: ['owner:u1'],
      _tv: 1,
      _n: 1 + i,
    }))
    await s.collection.insertMany(docs as any[])
    await expect(s.pull('u1')).rejects.toMatchObject({ code: 'stale_rules' })
    expect(await s.source.retag()).toEqual({ checked: 2500, fixed: 2500, failed: 0 })
    const a = await s.doc('d0000')
    expect(a).toMatchObject({ _tags: ['owner:u1', 'team:t1'], _tv: 2 })
    expect(a!._n).toBeGreaterThan(2500)
    expect(a!.updatedAt).toBeUndefined()
    expect((await s.drain('u1')).seen).toHaveLength(2500)
    const r = await s.source.pull({ user: 'x', teams: ['t2'] }, { scope: null, checkpoint: null, limit: 3000 })
    expect(live(r.changes)).toHaveLength(1250)
    expect(await s.source.retag()).toEqual({ checked: 0, fixed: 0, failed: 0 })
  })

  it("'stale' fixes a doc left hidden by a writer that died between hiding and tagging", async () => {
    const s = await setup()
    await s.w.insertOne({ _id: 'a', owner: 'u1' })
    await s.collection.updateOne({ _id: 'a' as any }, { $set: { owner: 'u2', _tags: ['~retag'] } })
    const before = (await s.doc('a'))!._n
    expect(await s.source.retag()).toEqual({ checked: 1, fixed: 1, failed: 0 })
    const a = await s.doc('a')
    expect(a).toMatchObject({ _tags: ['owner:u2'], _tv: 1 })
    expect(a!._n).toBeGreaterThan(before)
    expect((await s.drain('u2')).seen).toEqual(['a'])
    expect(await s.source.retag()).toEqual({ checked: 0, fixed: 0, failed: 0 })
  })

  it("tags spoiled past the framework under the same version are fixed only by 'all'; the number grows and a device past it gets the doc", async () => {
    const s = await setup()
    await s.w.insertMany([{ _id: 'a', owner: 'u1' }, { _id: 'b', owner: 'u1' }])
    const { seen, cp } = await s.drain('u1')
    expect(seen.sort()).toEqual(['a', 'b'])
    await s.collection.updateOne({ _id: 'a' as any }, { $set: { _tags: [] } })
    const before = (await s.doc('a'))!._n
    expect(await s.source.retag()).toEqual({ checked: 0, fixed: 0, failed: 0 })
    expect(await s.source.retag({ docs: 'all', batch: 1 })).toEqual({ checked: 2, fixed: 1, failed: 0 })
    const a = await s.doc('a')
    expect(a).toMatchObject({ _tags: ['owner:u1'], _tv: 1 })
    expect(a!._n).toBeGreaterThan(before)
    expect((await s.drain('u1', cp)).seen).toEqual(['a'])
  })

  it('a doc that loses a tag in the fix comes as deleted to the holder of that tag', async () => {
    const s = await setup()
    await s.w.insertOne({ _id: 'a', owner: 'u1' })
    await s.collection.updateOne({ _id: 'a' as any }, { $set: { _tags: ['owner:u1', 'owner:u2'] } })
    const { seen, cp } = await s.drain('u2')
    expect(seen).toEqual(['a'])
    expect(await s.source.retag({ docs: 'all' })).toEqual({ checked: 1, fixed: 1, failed: 0 })
    const ev = await s.db.collection('sync-removals').find({}).toArray()
    expect(ev.map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u2']]])
    const after = await s.drain('u2', cp)
    expect(after.gone).toEqual(['a'])
    expect(after.seen).toEqual([])
  })

  it('a doc whose rule fields cannot be tagged is counted failed and stays hidden under the current version until fixed', async () => {
    const s = await setup({ rulesVersion: 2 })
    await s.collection.insertMany([
      { _id: 'a', owner: 'u1', _tags: ['owner:u1'], _tv: 1, _n: 1 },
      { _id: 'b', owner: { bad: true }, _tags: ['owner:u1'], _tv: 1, _n: 2 },
    ] as any[])
    await expect(s.pull('u1')).rejects.toMatchObject({ code: 'stale_rules' })
    expect(await s.source.retag()).toEqual({ checked: 2, fixed: 1, failed: 1 })
    expect(await s.doc('b')).toMatchObject({ _tags: ['~retag'], _tv: 2 })
    // Hidden from its former tag: its holder gets the departure.
    expect((await s.db.collection('sync-removals').find({}).toArray()).map((e) => [e.id, e.tags])).toEqual([['b', ['owner:u1']]])
    expect((await s.drain('u1')).seen).toEqual(['a'])
    expect(await s.source.retag()).toEqual({ checked: 1, fixed: 0, failed: 1 })
    await s.collection.updateOne({ _id: 'b' as any }, { $set: { owner: 'u1' } })
    expect(await s.source.retag()).toEqual({ checked: 1, fixed: 1, failed: 0 })
    expect(await s.doc('b')).toMatchObject({ _tags: ['owner:u1'], _tv: 2 })
  })

  it('tracked writes during retag() are neither lost nor rolled back; numbers only grow', async () => {
    const s = await setup({ rulesVersion: 2 })
    const ids = Array.from({ length: 60 }, (_, i) => `d${String(i).padStart(2, '0')}`)
    await s.collection.insertMany(ids.map((id, i) => ({ _id: id, owner: 'u1', _tags: ['owner:u1'], _tv: 1, _n: 1 + i })) as any[])
    const last = new Map<string, number>()
    const writes = (async () => {
      for (let round = 0; round < 3; round++) {
        for (let i = round; i < ids.length; i += 5) {
          await s.w.updateOne({ _id: ids[i] } as any, { $set: { title: `r${round}`, owner: round === 2 ? 'u2' : 'u1' } })
          last.set(ids[i], (await s.doc(ids[i]))!._n)
        }
      }
    })()
    const [r] = await Promise.all([s.source.retag({ batch: 7 }), writes])
    expect(r.checked).toBeLessThanOrEqual(60)
    expect(r.failed).toBe(0)
    for (const id of ids) {
      const d = (await s.doc(id))!
      expect(d._tags).toEqual([`owner:${d.owner}`])
      expect(d._tv).toBe(2)
      if (last.has(id)) expect(d._n).toBeGreaterThanOrEqual(last.get(id)!)
    }
    for (let i = 2; i < ids.length; i += 5) expect(await s.doc(ids[i])).toMatchObject({ title: 'r2', owner: 'u2' })
    expect(await s.source.retag({ docs: 'all' })).toEqual({ checked: 60, fixed: 0, failed: 0 })
  })

  it("a retag racing a writer's tagging of a hidden doc: retag stamps it from the doc as it is, the writer's tagging steps back", async () => {
    const s = await setup()
    await s.w.insertOne({ _id: 'a', owner: 'u1', title: 'A' })
    let raced: unknown
    let done = false
    // The writer's first `updateOne` is the tagging's stamp: retag() runs right before it, the doc hidden.
    const collection = new Proxy(s.collection, {
      get(c, key) {
        const v = Reflect.get(c, key)
        if (key === 'updateOne') {
          return async (...args: any[]) => {
            if (!done) {
              done = true
              raced = await s.source.retag()
            }
            return (v as any).apply(c, args)
          }
        }
        return typeof v === 'function' ? v.bind(c) : v
      },
    })
    const writer = tracked({ options: { ...s.source.options, collection } })
    expect(await writer.updateOne({ _id: 'a' as any }, { $set: { owner: 'u2' } })).toBe(1)
    expect(raced).toEqual({ checked: 1, fixed: 1, failed: 0 })
    const a = await s.doc('a')
    expect(a).toMatchObject({ owner: 'u2', _tags: ['owner:u2'], _tv: 1 })
    expect(await s.collection.countDocuments({ _tags: '~retag' })).toBe(0)
    expect((await s.drain('u2')).seen).toEqual(['a'])
  })

  /** A source over the collection whose `bulkWrite` (retag's stamp) runs `before` first, each time `when` says. */
  function interfering(s: Awaited<ReturnType<typeof setup>>, before: () => Promise<unknown>, when: (call: number) => boolean) {
    let calls = 0
    const collection = new Proxy(s.collection, {
      get(c, key) {
        const v = Reflect.get(c, key)
        if (key === 'bulkWrite') {
          return async (...args: any[]) => {
            if (when(calls++)) await before()
            return (v as any).apply(c, args)
          }
        }
        return typeof v === 'function' ? v.bind(c) : v
      },
    })
    return mongoSource<Ctx, Note>({ ...s.source.options, collection, access: [{ field: 'owner', values: (c) => [c.user] }], rulesVersion: 2 })
  }

  it('a stamp missed because a tracked write landed first is read again: the write is kept, its number not lowered', async () => {
    const s = await setup({ rulesVersion: 2 })
    await s.collection.insertMany([
      { _id: 'a', owner: 'u1', _tags: ['owner:u1'], _tv: 1, _n: 1 },
      { _id: 'b', owner: 'u1', _tags: ['owner:u1'], _tv: 1, _n: 2 },
    ] as any[])
    let written = 0
    const source = interfering(s, async () => {
      await s.w.updateOne({ _id: 'b' } as any, { $set: { owner: 'u2', title: 'W' } })
      written = (await s.doc('b'))!._n
    }, (call) => call === 0)
    expect(await source.retag()).toEqual({ checked: 2, fixed: 2, failed: 0 })
    expect(await s.doc('a')).toMatchObject({ _tags: ['owner:u1'], _tv: 2 })
    const b = await s.doc('b')
    expect(b).toMatchObject({ owner: 'u2', title: 'W', _tags: ['owner:u2'], _tv: 2 })
    expect(b!._n).toBe(written)
  })

  it('stamps that keep missing give up with retry; the number goes', async () => {
    const s = await setup({ rulesVersion: 2 })
    await s.collection.insertOne({ _id: 'a', owner: 'u1', _tags: ['owner:u1'], _tv: 1, _n: 1 } as any)
    let k = 0
    const source = interfering(s, () => s.collection.updateOne({ _id: 'a' as any }, { $set: { _n: 1_000 + ++k } }), () => true)
    await expect(source.retag()).rejects.toMatchObject({ code: 'retry' })
    expect(await s.doc('a')).toMatchObject({ _tv: 1 })
    expect(await s.numbers.safe('notes')).toBeGreaterThanOrEqual(1_000)
  })

  it("each half of 'stale' reads through its index: a missing one fails naming requiredIndexes()", async () => {
    const s = await setup({ rulesVersion: 2 })
    await s.collection.insertOne({ _id: 'a', owner: 'u1', _tags: ['owner:u1'], _tv: 1, _n: 1 } as any)
    await s.collection.dropIndex('_tv_1__id_1')
    await expect(s.source.retag()).rejects.toThrow('requiredIndexes()')
  })

  it("'stale' after a rules bump walks each stale version through { _tv, _id } with an _id bound and no sort stage", async () => {
    const s = await setup({ rulesVersion: 3 })
    const docs = Array.from({ length: 50 }, (_, i) => ({
      _id: `d${String(i).padStart(2, '0')}`,
      owner: 'u1',
      _tags: ['owner:u1'],
      _n: 1 + i,
      // Two older versions and a doc never tagged.
      ...(i % 10 === 0 ? {} : { _tv: i % 2 ? 1 : 2 }),
    }))
    await s.collection.insertMany(docs as any[])
    const cursors: any[] = []
    const collection = new Proxy(s.collection, {
      get(c, key) {
        const v = Reflect.get(c, key)
        if (key === 'find') {
          return (...args: any[]) => {
            const cursor = (v as any).apply(c, args)
            if (args[0]?.$and?.some((part: any) => '_tv' in part)) cursors.push(cursor)
            return cursor
          }
        }
        return typeof v === 'function' ? v.bind(c) : v
      },
    })
    const source = mongoSource<Ctx, Note>({ ...s.source.options, collection, access: [{ field: 'owner', values: (c) => [c.user] }], rulesVersion: 3 })
    expect(await source.retag({ batch: 7 })).toEqual({ checked: 50, fixed: 50, failed: 0 })
    // Every batch after the first of a version carries the `_id` bound.
    expect(cursors.length).toBeGreaterThan(7)
    const stages = (plan: any): any[] => [plan, ...(plan.inputStage ? stages(plan.inputStage) : []), ...(plan.inputStages ?? []).flatMap(stages)]
    let bounded = 0
    for (const cursor of cursors) {
      const plan = (await cursor.explain('queryPlanner')).queryPlanner.winningPlan
      const all = stages(plan.queryPlan ?? plan)
      expect(all.map((x) => x.stage)).not.toContain('SORT')
      const scans = all.filter((x) => x.stage === 'IXSCAN')
      expect(scans.length).toBeGreaterThan(0)
      for (const scan of scans) expect(scan.keyPattern).toEqual({ _tv: 1, _id: 1 })
      if (scans.every((scan) => scan.indexBounds._id.every((b: string) => b !== '[MinKey, MaxKey]'))) bounded++
    }
    expect(bounded).toBeGreaterThan(0)
  })

  it('rejects an invalid batch or mode', async () => {
    const s = await setup()
    await expect(s.source.retag({ batch: 0 })).rejects.toThrow('batch')
    await expect(s.source.retag({ docs: 'some' as any })).rejects.toThrow('docs')
  })

  it('a source with a filter function has no tags to fill', async () => {
    const db = freshDb()
    const source = mongoSource<Ctx, Note>({
      collection: db.collection('notes'),
      filter: (c) => ({ owner: c.user }),
      accessVersion: () => '1',
      numbers: steppableNumbers(db),
    })
    await expect(source.retag()).rejects.toThrow('tag rules')
  })

  it('a plain update by a process on older rules, of a field only the newer rules read, never leaves the doc visible by its old tag', async () => {
    // v2 adds the rule field `team`; retag() runs under v2.
    const s = await setup({ rulesVersion: 2, team: true })
    await s.collection.insertOne({ _id: 'a', owner: 'u1', team: 't1', _tags: ['owner:u1'], _tv: 1, _n: 1 } as any)
    expect(await s.source.retag()).toEqual({ checked: 1, fixed: 1, failed: 0 })
    expect(await s.doc('a')).toMatchObject({ _tags: ['owner:u1', 'team:t1'], _tv: 2 })
    const t1 = { user: 'x', teams: ['t1'] }
    const t2 = { user: 'y', teams: ['t2'] }
    const read = (ctx: Ctx, checkpoint: unknown = null) => s.source.pull(ctx, { scope: null, checkpoint, limit: 100 })
    const first = await read(t1)
    expect(live(first.changes)).toEqual(['a'])
    // A process still on v1 (no `team` rule) sets `team`: under its rules nothing it reads moves.
    const v1 = mongoSource<Ctx, Note>({ ...s.source.options, access: [{ field: 'owner', values: (c) => [c.user] }], rulesVersion: 1 })
    expect(await tracked(v1).updateOne({ _id: 'a' } as any, { $set: { team: 't2' } })).toBe(1)
    // Tagged anew under v1, its departure logged with every tag it had under v2.
    expect(await s.doc('a')).toMatchObject({ team: 't2', _tags: ['owner:u1'], _tv: 1 })
    expect((await s.db.collection('sync-removals').find({}).toArray()).map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u1', 'team:t1']]])
    // No reader under v2 sees it by team:t1: every read refuses until retag() runs under v2.
    await expect(read(t1, first.checkpoint)).rejects.toMatchObject({ code: 'stale_rules' })
    await expect(read(t1)).rejects.toMatchObject({ code: 'stale_rules' })
    await expect(read(t2)).rejects.toMatchObject({ code: 'stale_rules' })
    expect(await s.source.retag()).toEqual({ checked: 1, fixed: 1, failed: 0 })
    expect(await s.doc('a')).toMatchObject({ _tags: ['owner:u1', 'team:t2'], _tv: 2 })
    const after = await read(t1, first.checkpoint)
    expect(deleted(after.changes)).toEqual(['a'])
    expect(live(after.changes)).toEqual([])
    expect(live((await read(t2)).changes)).toEqual(['a'])
  })

  it('stale_rules is a SyncError that names retag()', async () => {
    const s = await setup({ rulesVersion: 2 })
    await s.collection.insertOne({ _id: 'a', owner: 'u1', _tags: ['owner:u1'], _tv: 1, _n: 1 } as any)
    const err = await s.pull('u1').catch((e) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err.message).toContain('retag()')
  })
})

describe('Published.retag', () => {
  const running: { stop(): Promise<void> }[] = []
  afterEach(async () => {
    await Promise.all(running.splice(0).map((x) => x.stop()))
  })

  it('signals the old and the new tags of each fixed doc, never a reserved one', async () => {
    const db = freshDb()
    const signals: { collection: string; keys?: string[] }[] = []
    const sync = mongoSyncServer<Ctx>({ db, identify: (c) => c.user, signal: (x) => void ('collection' in x && signals.push(x)), onError: () => {} })
    running.push(sync)
    const Notes = sync.publish<Note>({ name: 'notes' }, { access: [{ field: 'owner', values: (c) => [c.user] }] })
    await sync.ensureIndexes()
    await Notes.insertMany([{ _id: 'a', owner: 'u1' }, { _id: 'b', owner: 'u3' }])
    await Notes.collection.updateOne({ _id: 'a' }, { $set: { _tags: ['owner:u2'] } })
    await Notes.collection.updateOne({ _id: 'b' }, { $set: { _tags: ['~retag'] } })
    signals.length = 0
    expect(await Notes.retag({ docs: 'all' })).toEqual({ checked: 2, fixed: 2, failed: 0 })
    expect(signals.every((x) => x.collection === 'notes')).toBe(true)
    expect([...new Set(signals.flatMap((x) => x.keys ?? []))].sort()).toEqual(['owner:u1', 'owner:u2', 'owner:u3'])
  })
})
