import { describe, expect, it, vi } from 'vitest'
import { defineCollection } from '../src/define'
import { openDatabase } from '../src/db'
import { mingoEngine } from '../src/engine-mingo'
import { Collection, type ReactivityHooks } from '../src/query/collection'
import { SyncError } from '../src/protocol'

let counter = 0
const T = (s: string) => new Date(`2026-01-0${s}T00:00:00Z`)
const docs = [
  { _id: 'a', projectId: 'p1', n: 1, at: T('1'), flag: true },
  { _id: 'b', projectId: 'p1', n: 3, at: T('2'), flag: false },
  { _id: 'c', projectId: 'p2', n: null, at: T('3') },
  { _id: 'd', projectId: 'p2', at: T('4') },
  { _id: 'e', projectId: 'p1', n: 2, at: T('5') },
  { _id: 'f', projectId: 'p3', n: 5, at: T('6') },
  { _id: 'g', projectId: 'p1', n: 4, at: T('7') },
]
const ids = (list: { _id: string }[]) => list.map((d) => d._id)

async function setup(hooks?: ReactivityHooks) {
  const def = defineCollection({ name: 'notes', indexes: [{ projectId: 1 }, { n: 1 }, { at: 1 }] })
  const db = await openDatabase(`coll-${++counter}-${Math.random().toString(36).slice(2)}`, [def])
  await db.table('notes').bulkPut(docs)
  const deps = { def, db: async () => db, engine: mingoEngine(), hooks }
  return { db, deps, notes: new Collection<any>(deps) }
}

describe('Collection', () => {
  it('finds by indexed and non-indexed fields with identical results', async () => {
    const { notes } = await setup()
    expect(ids(await notes.find({ projectId: 'p1' }).fetchAsync()).sort()).toEqual(['a', 'b', 'e', 'g'])
    expect(ids(await notes.find({ n: { $gte: 2 } }).fetchAsync()).sort()).toEqual(['b', 'e', 'f', 'g'])
    expect(ids(await notes.find({ flag: { $in: [true, false] } }).fetchAsync()).sort()).toEqual(['a', 'b'])
    expect(ids(await notes.find({ _id: { $in: ['a', 'f', 'zz'] } }).fetchAsync()).sort()).toEqual(['a', 'f'])
  })

  it('returns docs whose indexed field is null, boolean or missing', async () => {
    const { notes } = await setup()
    expect(ids(await notes.find({ n: null }).fetchAsync()).sort()).toEqual(['c', 'd'])
    expect(ids(await notes.find({ flag: true }).fetchAsync())).toEqual(['a'])
    expect((await notes.find({}, { sort: { n: 1 } }).fetchAsync()).length).toBe(docs.length)
  })

  it('sort + skip + limit agree between covered and uncovered paths', async () => {
    const { notes } = await setup()
    const sel = { n: { $gte: 1 } }
    for (const dir of [1, -1] as const) {
      const covered = await notes.find(sel, { sort: { n: dir }, skip: 1, limit: 3 }).fetchAsync()
      const all = (await notes.find({ n: { $exists: true, $ne: null } }, { sort: { n: dir } }).fetchAsync()).slice(1, 4)
      expect(ids(covered)).toEqual(ids(all))
    }
    const uncovered = await notes.find({ projectId: 'p1' }, { sort: { n: -1 }, skip: 1, limit: 2 }).fetchAsync()
    expect(ids(uncovered)).toEqual(['b', 'e'])
  })

  it('applies fields projection', async () => {
    const { notes } = await setup()
    const [doc] = await notes.find({ _id: 'a' }, { fields: { n: 1 } }).fetchAsync()
    expect(doc).toEqual({ _id: 'a', n: 1 })
  })

  it('findOneAsync accepts an id string and a selector; undefined when nothing matches', async () => {
    const { notes } = await setup()
    expect((await notes.findOneAsync('b'))?._id).toBe('b')
    expect((await notes.findOneAsync({ projectId: 'p3' }))?._id).toBe('f')
    expect(await notes.findOneAsync('nope')).toBeUndefined()
    expect(await notes.findOneAsync({ n: 99 })).toBeUndefined()
  })

  it('countAsync respects skip and limit', async () => {
    const { notes } = await setup()
    expect(await notes.find({ projectId: 'p1' }).countAsync()).toBe(4)
    expect(await notes.find({ projectId: 'p1' }, { skip: 1, limit: 2 }).countAsync()).toBe(2)
    expect(await notes.find({ projectId: 'p1' }, { skip: 3, limit: 5 }).countAsync()).toBe(1)
  })

  it('observe fires on a matching change and not after stop()', async () => {
    const { db, notes } = await setup()
    const seen: number[] = []
    const handle = notes.find({ projectId: 'p1' }).observe((d: any[]) => seen.push(d.length))
    await vi.waitFor(() => expect(seen.at(-1)).toBe(4))
    await db.table('notes').put({ _id: 'h', projectId: 'p1', n: 9 })
    await vi.waitFor(() => expect(seen.at(-1)).toBe(5))
    handle.stop()
    const count = seen.length
    await db.table('notes').put({ _id: 'i', projectId: 'p1', n: 10 })
    await new Promise((r) => setTimeout(r, 50))
    expect(seen.length).toBe(count)
  })

  it('observe reports query errors to onError, or console.error without one', async () => {
    const { deps } = await setup()
    const ghost = new Collection<any>({ ...deps, def: defineCollection({ name: 'ghost' }) })
    const onError = vi.fn()
    ghost.find({}).observe(() => {}, onError)
    await vi.waitFor(() => expect(onError).toHaveBeenCalled())
    const spy = vi.spyOn(console, 'error').mockImplementation(() => {})
    const handle = ghost.find({}).observe(() => {})
    await vi.waitFor(() => expect(spy).toHaveBeenCalled())
    handle.stop()
    spy.mockRestore()
  })

  it('observe routes a rejecting db() to the error path', async () => {
    const { deps } = await setup()
    const broken = new Collection<any>({ ...deps, db: () => Promise.reject(new Error('no db')) })
    const onError = vi.fn()
    broken.find({}).observe(() => {}, onError)
    await vi.waitFor(() => expect(onError).toHaveBeenCalledWith(expect.objectContaining({ message: 'no db' })))
    const spy = vi.spyOn(console, 'error').mockImplementation(() => {})
    broken.find({}).subscribe(() => {})
    await vi.waitFor(() => expect(spy).toHaveBeenCalled())
    spy.mockRestore()
  })

  it('stop() before the db resolves never delivers and leaves no subscription', async () => {
    const { db, deps } = await setup()
    let release!: () => void
    const gate = new Promise<void>((r) => (release = r))
    const late = new Collection<any>({ ...deps, db: async () => (await gate, db) })
    const cb = vi.fn()
    late.find({}).observe(cb).stop()
    release()
    await new Promise((r) => setTimeout(r, 20))
    await db.table('notes').put({ _id: 'z', projectId: 'p9' })
    await new Promise((r) => setTimeout(r, 20))
    expect(cb).not.toHaveBeenCalled()
  })

  it('subscribe calls run([]) synchronously, then with data', async () => {
    const { notes } = await setup()
    const calls: number[] = []
    const off = notes.find({ projectId: 'p1' }).subscribe((d: any[]) => calls.push(d.length))
    expect(calls).toEqual([0])
    await vi.waitFor(() => expect(calls.at(-1)).toBe(4))
    off()
  })

  it('sync methods throw reactive_context_required without snapshot hooks', async () => {
    const { notes } = await setup()
    const cursor = notes.find({})
    for (const call of [() => cursor.fetch(), () => cursor.count(), () => cursor.ready(), () => notes.findOne('a')]) {
      expect(call).toThrow(SyncError)
      try {
        call()
      } catch (e) {
        expect((e as SyncError).code).toBe('reactive_context_required')
      }
    }
  })

  it('sync methods read from the snapshot hook', async () => {
    const hooks: ReactivityHooks = {
      depend() {},
      snapshot: () => ({ docs: [{ _id: 'x' }] as any, ready: true }),
    }
    const { notes } = await setup(hooks)
    expect(notes.find({}).fetch()).toEqual([{ _id: 'x' }])
    expect(notes.findOne('x')).toEqual({ _id: 'x' })
    expect(notes.find({}).ready()).toBe(true)
  })

  it('every async method calls hooks.depend synchronously', async () => {
    const { deps } = await setup()
    const depend = vi.fn()
    const c = new Collection<any>({ ...deps, hooks: { depend } })
    const calls: (() => Promise<unknown>)[] = [
      () => c.find({}).fetchAsync(),
      () => c.find({}).countAsync(),
      () => c.find({}).forEachAsync(() => {}),
      () => c.find({}).mapAsync((d) => d),
      () => c.findOneAsync('a'),
    ]
    for (const call of calls) {
      depend.mockClear()
      const p = call()
      expect(depend).toHaveBeenCalledTimes(1)
      await p
    }
  })

  it('cursor.key distinguishes regexes and object-valued options, rejects class instances', async () => {
    const { notes } = await setup()
    expect(notes.find({ title: /a/ }).key).not.toBe(notes.find({ title: /b/ }).key)
    expect(notes.find({ title: /a/i }).key).not.toBe(notes.find({ title: /a/ }).key)
    expect(notes.find({ title: /a/ }).key).toBe(notes.find({ title: /a/ }).key)
    expect(notes.find({}, { fields: { a: 1 } }).key).not.toBe(notes.find({}, { fields: { b: 1 } }).key)
    expect(() => notes.find({ x: new (class Foo {})() })).toThrow(SyncError)
  })

  it('cursor.key ignores key order and distinguishes dates and options', async () => {
    const { notes, deps } = await setup()
    const k = (sel: Record<string, unknown>, opts = {}) => notes.find(sel, opts).key
    expect(k({ a: 1, b: 2 })).toBe(k({ b: 2, a: 1 }))
    expect(k({ at: T('1') })).toBe(k({ at: T('1') }))
    expect(k({ at: T('1') })).not.toBe(k({ at: T('2') }))
    expect(k({})).not.toBe(k({}, { limit: 1 }))
    expect(k({}, { skip: 1 })).not.toBe(k({}, { skip: 2 }))
    expect(k({}, { sort: { a: 1 } })).not.toBe(k({}, { sort: { a: -1 } }))
    expect(k({}, { fields: { a: 1 } })).not.toBe(k({}))
    const other = new Collection<any>({ ...deps, def: defineCollection({ name: 'tasks' }) })
    expect(other.find({}).key).not.toBe(k({}))
  })
})
