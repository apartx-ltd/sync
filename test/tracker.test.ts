import { afterEach, describe, expect, it, vi } from 'vitest'
import type Dexie from 'dexie'
import { defineCollection } from '../src/define'
import { openDatabase } from '../src/db'
import { mingoEngine } from '../src/engine-mingo'
import { Collection, Cursor } from '../src/query/collection'
import type { QueryEngine } from '../src/query/engine'
import { SyncError } from '../src/protocol'
import { trackerReactivity } from '../src/tracker'
import { retainedQueries } from '../src/tracker-internal'
import { createSync } from './support/create-sync'
import { createSyncServer } from '../src/server/index'
import { memorySource } from '../src/server/memory-source'
import { inProcessTransport } from './support/in-process-transport'
import { FakeTracker, type Computation } from './support/fake-tracker'

let counter = 0
const tick = () => new Promise((resolve) => setTimeout(resolve, 20))

/** Counts observe subscriptions made through any cursor: `created` in total, `live` not yet stopped. */
function trackObserves() {
  const original = Cursor.prototype.observe
  const stats = { created: 0, live: 0 }
  vi.spyOn(Cursor.prototype, 'observe').mockImplementation(function (this: Cursor<any>, cb, onError) {
    const handle = original.call(this, cb, onError)
    stats.created++
    stats.live++
    let stopped = false
    return {
      stop() {
        if (!stopped) stats.live--
        stopped = true
        handle.stop()
      },
    }
  })
  return stats
}

async function setup(options: { db?: (db: Dexie) => () => Promise<Dexie>; engine?: QueryEngine } = {}) {
  const Tracker = new FakeTracker()
  const def = defineCollection({ name: 'notes', indexes: [{ projectId: 1 }] })
  const db = await openDatabase(`tracker-${++counter}-${Math.random().toString(36).slice(2)}`, [def])
  await db.table('notes').bulkPut([
    { _id: 'a', projectId: 'p1', text: 'one' },
    { _id: 'b', projectId: 'p1', text: 'two' },
  ])
  const notes = new Collection<any>({
    def,
    db: options.db ? options.db(db) : async () => db,
    engine: options.engine ?? mingoEngine(),
    hooks: trackerReactivity(Tracker),
  })
  let next = 0
  const addNote = (projectId = 'p1') => db.table('notes').put({ _id: `n${++next}`, projectId, text: 'new' })
  return { Tracker, db, notes, addNote }
}

const computations: Computation[] = []
function autorun(Tracker: FakeTracker, fn: (c: Computation) => unknown): Computation {
  const c = Tracker.autorun(fn)
  computations.push(c)
  return c
}

afterEach(() => {
  for (const c of computations.splice(0)) c.stop()
  vi.restoreAllMocks()
})

describe('trackerReactivity', () => {
  it('async read before the first await is reactive without withComputation', async () => {
    const { Tracker, notes, addNote } = await setup()
    const runs: number[] = []
    const c = autorun(Tracker, async () => {
      runs.push((await notes.find({}).fetchAsync()).length)
    })
    await c.firstRunPromise
    expect(runs).toEqual([2])
    await tick()
    expect(runs).toEqual([2])
    await addNote()
    await vi.waitFor(() => expect(runs).toEqual([2, 3]))
  })

  it('the first run of an async read gets real data, not an empty array', async () => {
    const { Tracker, notes } = await setup()
    const seen: unknown[] = []
    const c = autorun(Tracker, async () => {
      seen.push(await notes.findOneAsync('a'))
      seen.push(await Tracker.withComputation(c, () => notes.find({ projectId: 'p1' }).countAsync()))
    })
    await c.firstRunPromise
    expect(seen).toEqual([{ _id: 'a', projectId: 'p1', text: 'one' }, 2])
    await tick()
    expect(seen).toHaveLength(2)
  })

  it('a read after await is reactive only through withComputation', async () => {
    const stats = trackObserves()
    const { Tracker, notes, addNote } = await setup()
    const plain: number[] = []
    const wrapped: number[] = []
    const a = autorun(Tracker, async () => {
      await Promise.resolve()
      plain.push((await notes.find({}).fetchAsync()).length)
    })
    const b = autorun(Tracker, async (c) => {
      await Promise.resolve()
      wrapped.push((await Tracker.withComputation(c, () => notes.find({}).fetchAsync())).length)
    })
    await Promise.all([a.firstRunPromise, b.firstRunPromise])
    await addNote()
    await vi.waitFor(() => expect(wrapped).toEqual([2, 3]))
    await tick()
    expect(plain).toEqual([2])
    // The first read was already late, so the rerun's flush kept its subscription.
    expect(stats).toEqual({ created: 1, live: 1 })
  })

  it('sync fetch() returns [] with ready() false, then reruns with data and ready() true', async () => {
    const { Tracker, notes, addNote } = await setup()
    const runs: [number, boolean][] = []
    autorun(Tracker, () => {
      const cursor = notes.find({ projectId: 'p1' })
      runs.push([cursor.fetch().length, cursor.ready()])
    })
    expect(runs).toEqual([[0, false]])
    await vi.waitFor(() => expect(runs).toEqual([[0, false], [2, true]]))
    await addNote()
    await vi.waitFor(() => expect(runs).toEqual([[0, false], [2, true], [3, true]]))
  })

  it('sync findOne() reruns when the doc changes', async () => {
    const { Tracker, db, notes } = await setup()
    const texts: (string | undefined)[] = []
    autorun(Tracker, () => {
      texts.push(notes.findOne('a')?.text)
    })
    await vi.waitFor(() => expect(texts).toEqual([undefined, 'one']))
    await db.table('notes').update('a', { text: 'uno' })
    await vi.waitFor(() => expect(texts).toEqual([undefined, 'one', 'uno']))
    await db.table('notes').delete('a')
    await vi.waitFor(() => expect(texts).toEqual([undefined, 'one', 'uno', undefined]))
  })

  it('does not rerun on the first data when the snapshot was never given empty', async () => {
    const { Tracker, notes } = await setup()
    const runs: number[] = []
    const c = autorun(Tracker, async () => {
      runs.push((await notes.find({}).fetchAsync()).length)
      if (runs.length === 1) await tick()
      runs.push(Tracker.withComputation(c, () => notes.find({}).count()))
    })
    await c.firstRunPromise
    await tick()
    expect(runs).toEqual([2, 2])
  })

  it('reuses the subscription across reruns of the same query', async () => {
    const stats = trackObserves()
    const { Tracker, notes, addNote } = await setup()
    const runs: number[] = []
    autorun(Tracker, () => {
      runs.push(notes.find({ projectId: 'p1' }).count())
    })
    await vi.waitFor(() => expect(runs).toEqual([0, 2]))
    await addNote()
    await vi.waitFor(() => expect(runs).toEqual([0, 2, 3]))
    await addNote()
    await vi.waitFor(() => expect(runs).toEqual([0, 2, 3, 4]))
    expect(stats).toEqual({ created: 1, live: 1 })
  })

  it('drops the subscription when a rerun stops asking for the query', async () => {
    const stats = trackObserves()
    const { Tracker, notes, addNote } = await setup()
    const toggle = new Tracker.Dependency()
    let projectId = 'p1'
    const runs: string[] = []
    autorun(Tracker, () => {
      toggle.depend()
      runs.push(`${projectId}:${notes.find({ projectId }).count()}`)
    })
    await vi.waitFor(() => expect(runs).toEqual(['p1:0', 'p1:2']))
    projectId = 'p2'
    toggle.changed()
    // p2 starts not ready and reruns once its (empty) first result arrives.
    await vi.waitFor(() => expect(runs).toEqual(['p1:0', 'p1:2', 'p2:0', 'p2:0']))
    await tick()
    expect(stats).toEqual({ created: 2, live: 1 })
    // The dropped p1 query no longer reruns the computation.
    await addNote('p1')
    await tick()
    expect(runs).toHaveLength(4)
    await addNote('p2')
    await vi.waitFor(() => expect(runs).toEqual(['p1:0', 'p1:2', 'p2:0', 'p2:0', 'p2:1']))
  })

  it('stop() unsubscribes and later changes cause no rerun', async () => {
    const stats = trackObserves()
    const { Tracker, notes, addNote } = await setup()
    const runs: number[] = []
    const c = autorun(Tracker, async () => {
      runs.push((await notes.find({}).fetchAsync()).length)
      runs.push(Tracker.withComputation(c, () => notes.find({ projectId: 'p1' }).count()))
    })
    await c.firstRunPromise
    await vi.waitFor(() => expect(runs).toEqual([2, 0, 2, 2]))
    expect(stats.live).toBe(2)
    c.stop()
    expect(stats.live).toBe(0)
    await addNote()
    await tick()
    expect(runs).toEqual([2, 0, 2, 2])
  })

  it('overlapping async runs: invalidated mid-run, the computation still ends with one live subscription', async () => {
    const stats = trackObserves()
    const { Tracker, notes, addNote } = await setup()
    const gates: (() => void)[] = []
    const runs: number[] = []
    const c = autorun(Tracker, async (comp) => {
      const docs = await notes.find({}).fetchAsync()
      await new Promise<void>((resolve) => gates.push(resolve))
      // The late read of an older run lands while a newer run is in flight.
      await Tracker.withComputation(comp, () => notes.find({}).fetchAsync())
      runs.push(docs.length)
    })
    await vi.waitFor(() => expect(gates).toHaveLength(1))
    await addNote()
    await vi.waitFor(() => expect(gates).toHaveLength(2))
    gates[0]()
    gates[1]()
    await vi.waitFor(() => expect([...runs].sort()).toEqual([2, 3]))
    await c.firstRunPromise
    await tick()
    expect(stats).toEqual({ created: 1, live: 1 })
    await addNote()
    await vi.waitFor(() => expect(gates).toHaveLength(3))
    gates[2]()
    await vi.waitFor(() => expect(runs).toEqual([2, 3, 4]))
    expect(stats).toEqual({ created: 1, live: 1 })
  })

  it('reads of a run still in flight after stop() subscribe to nothing', async () => {
    const stats = trackObserves()
    const { Tracker, notes } = await setup()
    let gate!: () => void
    const seen: unknown[] = []
    const c = autorun(Tracker, async (comp) => {
      await notes.find({}).fetchAsync()
      await new Promise<void>((resolve) => (gate = resolve))
      seen.push((await Tracker.withComputation(comp, () => notes.find({ projectId: 'p1' }).fetchAsync())).length)
      seen.push(Tracker.withComputation(comp, () => notes.find({ projectId: 'p1' }).ready()))
    })
    await vi.waitFor(() => expect(gate).toBeDefined())
    c.stop()
    expect(stats.live).toBe(0)
    gate()
    await vi.waitFor(() => expect(seen).toEqual([2, false]))
    await tick()
    expect(stats.live).toBe(0)
  })

  it('a late query is dropped even when the following runs read nothing', async () => {
    const stats = trackObserves()
    const { Tracker, notes } = await setup()
    const toggle = new Tracker.Dependency()
    let on = true
    autorun(Tracker, async (comp) => {
      toggle.depend()
      if (!on) return
      await notes.find({}).fetchAsync()
      await Tracker.withComputation(comp, () => notes.find({ projectId: 'p1' }).fetchAsync())
    })
    await vi.waitFor(() => expect(stats.live).toBe(2))
    on = false
    toggle.changed()
    await tick()
    toggle.changed()
    await tick()
    expect(stats.live).toBe(0)
  })

  it('a late sync read does not flicker when its run sleeps through invalidations', async () => {
    const stats = trackObserves()
    const { Tracker, notes } = await setup()
    const ext = new Tracker.Dependency()
    const gates: (() => void)[] = []
    const runs: number[] = []
    autorun(Tracker, async (comp) => {
      ext.depend()
      await notes.find({ projectId: 'p2' }).fetchAsync()
      await new Promise<void>((resolve) => gates.push(resolve))
      runs.push(Tracker.withComputation(comp, () => notes.find({ projectId: 'p1' }).count()))
    })
    const open = async (i: number) => {
      await vi.waitFor(() => expect(gates.length).toBeGreaterThan(i))
      gates[i]()
      await tick()
    }
    await open(0)
    await open(1)
    expect(runs).toEqual([0, 2])
    ext.changed() // run 2 waits at its gate
    await vi.waitFor(() => expect(gates).toHaveLength(3))
    ext.changed() // runs 3 and 4 start while run 2 has not read yet
    await vi.waitFor(() => expect(gates).toHaveLength(4))
    ext.changed()
    await vi.waitFor(() => expect(gates).toHaveLength(5))
    for (let i = 2; i < gates.length; i++) await open(i)
    await tick()
    expect(runs.length).toBeGreaterThanOrEqual(5)
    expect(runs.slice(1).every((n) => n === 2)).toBe(true)
    expect(stats.live).toBeLessThanOrEqual(2)
  })

  it('keeps the last docs of at most 32 swept late queries, and none after stop()', async () => {
    const { Tracker, db, notes } = await setup()
    await db.table('notes').bulkPut(Array.from({ length: 33 }, (_, i) => ({ _id: `q${i}`, projectId: 'p9' })))
    const ext = new Tracker.Dependency()
    let reading = true
    let found = 0
    const c = autorun(Tracker, async (comp) => {
      ext.depend()
      await Promise.resolve()
      if (!reading) return
      found = Tracker.withComputation(comp, () =>
        Array.from({ length: 33 }, (_, i) => notes.findOne(`q${i}`)).filter(Boolean).length,
      )
    })
    await vi.waitFor(() => expect(found).toBe(33))
    await tick()
    reading = false
    ext.changed()
    await tick()
    ext.changed()
    await tick()
    expect(retainedQueries(c)).toBe(32)
    c.stop()
    expect(retainedQueries(c)).toBe(0)
  })

  it('a failed subscription is replaced on the next read and stays reactive', async () => {
    let failNext = false
    const base = mingoEngine()
    const engine: QueryEngine = {
      ...base,
      matcher(selector) {
        const matches = base.matcher(selector)
        return (doc) => {
          if (failNext) {
            failNext = false
            throw new Error('boom')
          }
          return matches(doc)
        }
      },
    }
    const stats = trackObserves()
    const { Tracker, notes, addNote } = await setup({ engine })
    const runs: number[] = []
    const c = autorun(Tracker, async () => {
      runs.push((await notes.find({}).fetchAsync()).length)
    })
    await c.firstRunPromise
    await tick()
    failNext = true
    await addNote()
    await vi.waitFor(() => expect(runs).toEqual([2, 3]))
    await tick()
    expect(stats).toEqual({ created: 2, live: 1 })
    await addNote()
    await vi.waitFor(() => expect(runs).toEqual([2, 3, 4]))
    await tick()
    expect(runs).toEqual([2, 3, 4])
  })

  it('works end to end through createSync: pulled data reruns the computation', async () => {
    type Task = { _id: string; owner: string; title: string }
    const tasks = memorySource<{ user: string }, Task>({ visible: (ctx, _scope, doc) => doc.owner === ctx.user })
    const server = createSyncServer<{ user: string }>({ identify: (ctx) => ctx.user, sources: { tasks } })
    const Tracker = new FakeTracker()
    const sync = createSync({
      name: `tracker-sync-${++counter}-${Math.random().toString(36).slice(2)}`,
      collections: { tasks: defineCollection<Task>({ name: 'tasks' }) },
      transport: inProcessTransport(server, { user: 'u1' }),
      engine: mingoEngine(),
      reactivity: trackerReactivity(Tracker),
      autoStart: false,
    })
    const titles: string[][] = []
    const c = autorun(Tracker, async () => {
      titles.push((await sync.collections.tasks.find({}, { sort: { title: 1 } }).fetchAsync()).map((t) => t.title))
    })
    await c.firstRunPromise
    tasks.put({ _id: 't1', owner: 'u1', title: 'write docs' })
    tasks.put({ _id: 't2', owner: 'u2', title: 'hidden' })
    await sync.pull()
    await vi.waitFor(() => expect(titles).toEqual([[], ['write docs']]))
    c.stop()
    await sync.close()
  })

  it('a failed async read reruns once the subscription has data', async () => {
    let release!: () => void
    let holdNext: Promise<void> | null = null
    let failNext = false
    const base = mingoEngine()
    const engine: QueryEngine = {
      ...base,
      matcher(selector) {
        const matches = base.matcher(selector)
        return (doc) => {
          if (failNext) {
            failNext = false
            throw new Error('boom')
          }
          return matches(doc)
        }
      },
    }
    const { Tracker, notes } = await setup({
      engine,
      db: (db) => () => {
        const hold = holdNext
        holdNext = null
        return hold ? hold.then(() => db) : Promise.resolve(db)
      },
    })
    holdNext = new Promise<void>((resolve) => (release = resolve))
    failNext = true
    const runs: (number | string)[] = []
    const c = autorun(Tracker, async () => {
      try {
        runs.push((await notes.find({}).fetchAsync()).length)
      } catch (error) {
        runs.push((error as Error).message)
      }
    })
    await c.firstRunPromise
    expect(runs).toEqual(['boom'])
    release()
    await vi.waitFor(() => expect(runs).toEqual(['boom', 2]))
  })

  it('outside a computation async reads subscribe to nothing and sync reads throw', async () => {
    const stats = trackObserves()
    const { notes } = await setup()
    expect(await notes.find({}).fetchAsync()).toHaveLength(2)
    expect(await notes.findOneAsync('a')).toBeDefined()
    expect(stats.created).toBe(0)
    for (const read of [() => notes.find({}).fetch(), () => notes.findOne('a'), () => notes.find({}).ready()]) {
      expect(read).toThrow(SyncError)
      expect(read).toThrow('reactive_context_required')
    }
  })

  it('a write between the async read and the first observe delivery still reruns', async () => {
    let release!: () => void
    let holdNext: Promise<void> | null = null
    const { Tracker, notes, addNote } = await setup({
      // The observe subscription asks for the database first (from depend), the read second.
      db: (db) => () => {
        const hold = holdNext
        holdNext = null
        return hold ? hold.then(() => db) : Promise.resolve(db)
      },
    })
    holdNext = new Promise<void>((resolve) => (release = resolve))
    const runs: number[] = []
    const c = autorun(Tracker, async () => {
      runs.push((await notes.find({}).fetchAsync()).length)
    })
    await c.firstRunPromise
    expect(runs).toEqual([2])
    await addNote()
    release()
    await vi.waitFor(() => expect(runs).toEqual([2, 3]))
    await tick()
    expect(runs).toEqual([2, 3])
  })

  it('an observe error reruns the computation: async reads reject, sync reads keep the last docs', async () => {
    let boom = false
    const base = mingoEngine()
    const engine: QueryEngine = {
      ...base,
      matcher(selector) {
        const matches = base.matcher(selector)
        return (doc) => {
          if (boom) throw new Error('boom')
          return matches(doc)
        }
      },
    }
    const { Tracker, notes, addNote } = await setup({ engine })
    const asyncRuns: (number | string)[] = []
    const syncRuns: number[] = []
    const a = autorun(Tracker, async () => {
      try {
        asyncRuns.push((await notes.find({}).fetchAsync()).length)
      } catch (error) {
        asyncRuns.push((error as Error).message)
      }
    })
    autorun(Tracker, () => {
      syncRuns.push(notes.find({ projectId: 'p1' }).count())
    })
    await a.firstRunPromise
    await vi.waitFor(() => expect(syncRuns).toEqual([0, 2]))
    vi.spyOn(console, 'error').mockImplementation(() => {})
    boom = true
    await addNote()
    await vi.waitFor(() => expect(asyncRuns).toEqual([2, 'boom']))
    await vi.waitFor(() => expect(syncRuns).toEqual([0, 2, 2]))
    expect(console.error).not.toHaveBeenCalled()
  })
})
