import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from 'vitest'
import type { Collection, Db } from 'mongodb'
import { mongoNumbers, steppableNumbers, type Numbers, type SteppableNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tagRules } from '../src/server-mongo/tags'
import { mongoSource } from '../src/server-mongo/mongo-source'
import { tracked, type TrackedTarget } from '../src/server-mongo/tracked'
import type { Doc } from '../src/protocol'
import { useMongo } from './support/mongo'

const freshDb = useMongo()
/** The tags a tracked write gives a doc of `u1`. */
const U1 = { _tags: ['owner:u1'], _tv: 1 }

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

/**
 * The clocks are stepped, so this is only a scale; but a quarter of it is the real `maxTimeMS` of every take and doc
 * write, which a loaded machine must stay well within. Under 20 s: the 10 s steps of the backoff tests still lose
 * the writer's liveness (half of it).
 */
const DEAD = 16_000
/** The default heartbeat is 5 s against a 30 s deadAfterMs; at this scale a reaper's step of DEAD + 1 must not be blind time (over 2 × heartbeatMs). */
const TIMING = { deadAfterMs: DEAD, heartbeatMs: 5 * DEAD }

/** `db` whose `sync-processes` collection (the heartbeat's) has `updateOne` decided by `beat(args, call)`. */
function beatsVia(db: Db, beat: (args: unknown[], call: () => Promise<unknown>) => Promise<unknown>): Db {
  return new Proxy(db, {
    get(d, key) {
      if (key !== 'collection') {
        const v = Reflect.get(d, key)
        return typeof v === 'function' ? v.bind(d) : v
      }
      return (name: string) => {
        const c = d.collection(name)
        return name === 'sync-processes' ? intercepted(c, { updateOne: beat }) : c
      }
    },
  })
}

/**
 * A writer process and a reaper process on one database, each on its own monotonic clock. `stall()` is the writer
 * process pausing past the liveness window: the reaper (which saw its beat before) removes its numbers and its
 * process record; then, on resume, the writer's heartbeat fires before anything else it awaited — or, with
 * `{ tick: false }`, what it awaited returns first and its heartbeat has not fired yet. `beat` decides the writer's
 * heartbeat writes.
 */
async function setup(
  o: {
    collection?(real: Collection<any>, s: { stall(x?: { tick?: boolean }): Promise<void> }): Collection<any>
    beat?(args: unknown[], call: () => Promise<unknown>): Promise<unknown>
    /** The writer's numbers as the write hooks see them (the heartbeat still ticks the real ones). */
    numbers?(writer: SteppableNumbers): Numbers
  } = {},
) {
  const db = freshDb()
  const real = db.collection('notes')
  await db.createCollection('notes')
  const removals = mongoRemovals(db, { now: () => 1_000 })
  await removals.ensureIndexes()
  const clock = { writer: 0, reaper: 0 }
  const writer = steppableNumbers(o.beat ? beatsVia(db, o.beat) : db, { ...TIMING, monotonic: () => clock.writer })
  const reaper = steppableNumbers(db, { ...TIMING, monotonic: () => clock.reaper })
  const stall = async (x: { tick?: boolean } = {}) => {
    // The reaper's first pass saw the writer's beat; past the window on its own clock, the next removes it.
    await reaper.tick()
    clock.reaper += DEAD + 1
    clock.writer += DEAD + 1
    await reaper.tick()
    // The writer resumes: its heartbeat timer fires first, and its beat lands.
    if (x.tick !== false) await writer.tick()
  }
  const target = (collection: Collection<any> = real): TrackedTarget => ({
    options: { collection, rules: tagRules({ access: [{ field: 'owner', values: () => [] }] }), updatedAt: 'updatedAt', membershipFields: ['scope'], removals, numbers: o.numbers ? o.numbers(writer) : writer, numberField: '_n', now: () => 5_000 },
  })
  const t = tracked(target(o.collection ? o.collection(real, { stall }) : real))
  const doc = (id: string) => real.findOne({ _id: id as any })
  const record = () => db.collection<{ _id: string; seq: number; pending: { n: number }[] }>('sync-numbers').findOne({ _id: 'notes' })
  const events = () => db.collection<{ id: string; n: number }>('sync-removals').find({}).sort({ n: 1 }).toArray()
  return { db, real, t, target, writer, reaper, clock, stall, doc, record, events, removals }
}

/** The safe mark as a reader would see it now. */
const safeOf = (numbers: SteppableNumbers) => numbers.safe('notes')

describe('liveness of a writer that was reaped and resumed', () => {
  it('a hidden doc another write overtook while its writer was reaped reaches its new owner once tagged', async () => {
    let s!: Awaited<ReturnType<typeof setup>>
    let reader!: { pull(): Promise<string[]> }
    let overtakenAt: number | undefined
    s = await setup({
      collection: (c, { stall }) =>
        intercepted(c, {
          async findOneAndUpdate(args, call) {
            const r = await call()
            if (overtakenAt !== undefined) return r
            // A's write landed, the doc hidden under its number N; A pauses past the window and is reaped.
            await stall({ tick: false })
            // B, another process, overtakes with an update that leaves the rules alone: the doc takes B's number M,
            // still hidden, and M goes.
            const other = tracked({ options: { ...s.target(s.real).options, numbers: s.reaper } })
            await other.updateOne({ _id: 'a' as any }, { $set: { title: 'b' } })
            overtakenAt = (await s.doc('a'))!._n
            expect((await s.doc('a'))!._tags).toEqual(['~retag'])
            // A reader of the new owner drains past M meanwhile and sees nothing.
            expect(await reader.pull()).toEqual([])
            expect(await safeOf(s.reaper)).toBeGreaterThanOrEqual(overtakenAt!)
            // A resumes: its heartbeat fires.
            await s.writer.tick()
            return r
          },
        }),
    })
    const source = mongoSource<{ user: string }, Doc>({
      collection: s.real,
      access: [{ field: 'owner', values: (c) => [c.user] }],
      membershipFields: ['scope'],
      removals: s.removals,
      numbers: s.reaper,
    })
    for (const key of source.requiredIndexes()) await s.real.createIndex(key)
    let cp: unknown = null
    reader = {
      async pull() {
        const seen: string[] = []
        for (let i = 0; i < 20; i++) {
          const r = await source.pull({ user: 'u2' }, { scope: null, checkpoint: cp, limit: 100 })
          for (const c of r.changes) if ('doc' in c) seen.push(c.id)
          cp = r.checkpoint
          if (!r.hasMore) break
        }
        return seen
      },
    }
    await s.real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0, ...U1 })
    expect(await reader.pull()).toEqual([])
    // A moves the doc to u2: hidden, then tagged.
    await s.t.updateOne({ _id: 'a' as any }, { $set: { owner: 'u2' } })
    const after = (await s.doc('a'))!
    expect(after).toMatchObject({ owner: 'u2', title: 'b', _tags: ['owner:u2'] })
    // Moved off the number the reader passed while the doc was hidden.
    expect(after._n).toBeGreaterThan(overtakenAt!)
    expect((await s.record())!.pending).toEqual([])
    expect(await reader.pull()).toEqual(['a'])
  })

  it('a ticket taken before the reap does not write after the resumed heartbeat (the gap)', async () => {
    let s!: Awaited<ReturnType<typeof setup>>
    s = await setup({
      collection: (c, { stall }) =>
        intercepted(c, {
          async findOne(_, call) {
            const r = await call()
            await stall() // between the take and the doc write
            return r
          },
        }),
    })
    await s.real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', count: 0, _n: 0, ...U1 })
    await expect(s.t.updateOne({ _id: 'a' as any }, { $inc: { count: 1 } })).rejects.toMatchObject({ code: 'retry' })
    expect(await s.doc('a')).toMatchObject({ count: 0, _n: 0 })
    // The next write, under a number taken after the resume, goes through.
    const plain = tracked(s.target())
    await plain.updateOne({ _id: 'a' as any }, { $inc: { count: 1 } })
    expect(await s.doc('a')).toMatchObject({ count: 1 })
  })

  it("a beat that re-creates its own process record (the reaper removed it) ends the ticket's epoch, without a gap", async () => {
    const db = freshDb()
    const clock = { reaper: 0 }
    const writer = steppableNumbers(db, { ...TIMING, monotonic: () => 0 })
    const reaper = steppableNumbers(db, { ...TIMING, monotonic: () => clock.reaper })
    const epoch = writer.epoch()
    await writer.take('notes')
    const taken = writer.epoch()
    expect(taken).toBeGreaterThanOrEqual(epoch)
    await reaper.tick()
    clock.reaper += DEAD + 1
    await reaper.tick()
    expect(await db.collection('sync-processes').countDocuments({ _id: { $ne: 'x' } as any })).toBe(1) // the reaper's own
    await writer.tick()
    expect(writer.epoch()).toBeGreaterThan(taken)
    expect(() => writer.assertAlive(taken)).toThrowError(expect.objectContaining({ code: 'retry' }))
    expect(() => writer.assertAlive(writer.epoch())).not.toThrow()
  })

  it('a doc write that lands after the reap is stamped again under a fresh number, its departure logged again', async () => {
    let s!: Awaited<ReturnType<typeof setup>>
    let old: number | undefined
    s = await setup({
      collection: (c, { stall }) =>
        intercepted(c, {
          async findOneAndUpdate(args, call) {
            old ??= ((args[1] as { $set: { _n: number } }).$set._n)
            await stall() // past assertAlive: the write is on its way, and lands after the reap
            return call()
          },
        }),
    })
    await s.real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0, ...U1 })
    await s.t.updateOne({ _id: 'a' as any }, { $set: { scope: 's2' } })
    expect(old).toBeGreaterThan(0)
    const after = (await s.doc('a'))!
    expect(after.scope).toBe('s2')
    expect(after._n).toBeGreaterThan(old!)
    // A reader past the reaped number still sees the doc and its departure from s1.
    const events = await s.events()
    expect(events.some((e) => e.id === 'a' && e.n === after._n)).toBe(true)
    expect((await s.record())!.pending).toEqual([])
    expect(await safeOf(s.writer)).toBeGreaterThanOrEqual(after._n)
  })

  it('a late write that returns before the next heartbeat tick is still stamped again', async () => {
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
    try {
      let s!: Awaited<ReturnType<typeof setup>>
      let old: number | undefined
      s = await setup({
        collection: (c, { stall }) =>
          intercepted(c, {
            async findOneAndUpdate(args, call) {
              old ??= ((args[1] as { $set: { _n: number } }).$set._n)
              await stall({ tick: false }) // the write lands after the reap, and returns before the writer beats
              return call()
            },
          }),
      })
      await s.real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0, ...U1 })
      await s.t.updateOne({ _id: 'a' as any }, { $set: { scope: 's2' } })
      const after = (await s.doc('a'))!
      expect(after.scope).toBe('s2')
      expect(after._n).toBeGreaterThan(old!)
      expect((await s.events()).some((e) => e.id === 'a' && e.n === after._n)).toBe(true)
      expect((await s.record())!.pending).toEqual([])
      expect(await safeOf(s.reaper)).toBeGreaterThanOrEqual(after._n)
      expect(errors).not.toHaveBeenCalled()
    } finally {
      errors.mockRestore()
    }
  })

  it('a repair round that retries logs no departure under the number it abandons', async () => {
    let s!: Awaited<ReturnType<typeof setup>>
    let old: number | undefined
    s = await setup({
      collection: (c, { stall }) =>
        intercepted(c, {
          async findOneAndUpdate(args, call) {
            old ??= ((args[1] as { $set: { _n: number } }).$set._n)
            await stall({ tick: false }) // writers first: the first repair round finds itself not alive and retries
            return call()
          },
        }),
    })
    await s.real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0, ...U1 })
    await s.t.updateOne({ _id: 'a' as any }, { $set: { scope: 's2' } })
    const after = (await s.doc('a'))!
    expect(after._n).toBeGreaterThan(old!)
    const ns = (await s.events()).filter((e) => e.id === 'a').map((e) => e.n)
    // The departure from s1: once under the original number, once under the fresh one, under no other.
    expect(ns).toEqual([old, after._n])
  })

  describe('a repair that cannot finish at once is kept and tried again on every tick', () => {
    const network = (what: string) => Object.assign(new Error(what), { name: 'MongoNetworkError' })

    /**
     * The late-landing write of doc `a` (moved from s1 to s2), the writer resuming writers first; `after()` runs
     * once the write landed (to break what the repair needs next). Resolves once the write returned, with the number
     * it landed under and the safe mark a reader reads right then.
     */
    async function lateWrite(o: { after?(): void; tick?: boolean } & Parameters<typeof setup>[0] = {}) {
      let s!: Awaited<ReturnType<typeof setup>>
      let old: number | undefined
      s = await setup({
        ...o,
        collection: (c, x) =>
          intercepted(o.collection ? o.collection(c, x) : c, {
            async findOneAndUpdate(args, call) {
              old ??= (args[1] as { $set: { _n: number } }).$set._n
              await x.stall({ tick: o.tick ?? false })
              const r = await call()
              o.after?.()
              return r
            },
          }),
      })
      await s.real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0, ...U1 })
      await s.t.updateOne({ _id: 'a' as any }, { $set: { scope: 's2' } })
      return { s, old: old!, read: await safeOf(s.reaper) }
    }

    /** The end state: `a` above what the reader read, its departure logged once under its number, nothing in flight. */
    async function repaired(s: Awaited<ReturnType<typeof setup>>, old: number, read: number) {
      const after = (await s.doc('a'))!
      expect(after.scope).toBe('s2')
      expect(after._n).toBeGreaterThan(old)
      expect(after._n).toBeGreaterThan(read)
      expect((await s.events()).filter((e) => e.id === 'a' && e.n === after._n)).toHaveLength(1)
      expect((await s.record())!.pending).toEqual([])
      expect(await safeOf(s.reaper)).toBeGreaterThanOrEqual(after._n)
    }

    let log: { warn: MockInstance<typeof console.warn>; error: MockInstance<typeof console.error> }
    beforeEach(() => {
      log = { warn: vi.spyOn(console, 'warn').mockImplementation(() => {}), error: vi.spyOn(console, 'error').mockImplementation(() => {}) }
    })
    afterEach(() => {
      log.warn.mockRestore()
      log.error.mockRestore()
    })

    it('a beat that fails during the repair: the repair is queued, and the next tick stamps the docs', async () => {
      let down = false
      const { s, old, read } = await lateWrite({
        beat: (_, call) => {
          if (!down) return call()
          down = false
          return Promise.reject(network('processes unreachable'))
        },
        after: () => (down = true),
      })
      // The beat failed: the docs are still under the old number, below what the reader read.
      expect((await s.doc('a'))!._n).toBe(old)
      expect(read).toBeGreaterThanOrEqual(old)
      expect(log.warn).toHaveBeenCalledTimes(1)
      expect(String(log.warn.mock.calls[0][0])).toMatch(/processes unreachable/)
      expect(log.error).not.toHaveBeenCalled()
      // While it waits, a fresh number taken after the late write landed stays in flight: no write that finishes
      // meanwhile is read past.
      const [hold] = (await s.record())!.pending
      expect(hold.n).toBeGreaterThan(old)
      expect(read).toBe(hold.n - 1)
      await s.writer.tick()
      await repaired(s, old, read)
      // Done: a later tick changes nothing.
      const n = (await s.doc('a'))!._n
      await s.writer.tick()
      expect((await s.doc('a'))!._n).toBe(n)
      expect(log.warn).toHaveBeenCalledTimes(1)
      expect(log.error).not.toHaveBeenCalled()
    })

    it('a take that fails during the repair: the repair is queued, and the next tick stamps the docs', async () => {
      let failTake = false
      const { s, old, read } = await lateWrite({
        tick: true,
        numbers: (w) => ({
          ...w,
          take(collection, o) {
            if (!failTake) return w.take(collection, o)
            failTake = false
            return Promise.reject(network('connection reset'))
          },
        }),
        after: () => (failTake = true),
      })
      expect((await s.doc('a'))!._n).toBe(old)
      expect(log.warn).toHaveBeenCalledTimes(1)
      await s.writer.tick()
      await repaired(s, old, read)
      expect(log.error).not.toHaveBeenCalled()
    })

    it('a restamp that fails during the repair: the repair is queued, and the next tick stamps the docs', async () => {
      let failStamp = false
      const { s, old, read } = await lateWrite({
        tick: true,
        collection: (c) =>
          intercepted(c, {
            async updateMany(_, call) {
              if (!failStamp) return call()
              failStamp = false
              throw network('connection reset')
            },
          }),
        after: () => (failStamp = true),
      })
      expect((await s.doc('a'))!._n).toBe(old)
      expect(log.warn).toHaveBeenCalledTimes(1)
      await s.writer.tick()
      await repaired(s, old, read)
      expect(log.error).not.toHaveBeenCalled()
    })

    it('a restamp that lands but whose reply is lost: the queued repair stamps the docs again', async () => {
      let failStamp = false
      const { s, old, read } = await lateWrite({
        tick: true,
        collection: (c) =>
          intercepted(c, {
            async updateMany(_, call) {
              if (!failStamp) return call()
              failStamp = false
              await call()
              throw network('connection reset')
            },
          }),
        after: () => (failStamp = true),
      })
      const between = (await s.doc('a'))!._n
      expect(between).toBeGreaterThan(old)
      await s.writer.tick()
      await repaired(s, old, read)
      expect((await s.doc('a'))!._n).toBeGreaterThan(between)
      expect(log.warn).toHaveBeenCalledTimes(1)
    })

    /** The late write, its repair's stamps failing before they land until `stamps.ok`. */
    async function stampsFailing() {
      const stamps = { failing: false, ok: false, tries: 0 }
      const late = await lateWrite({
        tick: true,
        collection: (c) =>
          intercepted(c, {
            async updateMany(_, call) {
              if (!stamps.failing || stamps.ok) return call()
              stamps.tries++
              throw network('connection reset')
            },
          }),
        after: () => (stamps.failing = true),
      })
      return { ...late, stamps }
    }

    it('a queued repair keeps its oldest number in flight: a write that finished between two failed attempts is not read past', async () => {
      const { s, old, read, stamps } = await stampsFailing()
      const [first] = (await s.record())!.pending
      // Another write finishes while the repair waits.
      await tracked(s.target()).insertOne({ _id: 'b', owner: 'u1', scope: 's1' })
      const m = (await s.doc('b'))!._n
      expect(m).toBeGreaterThan(first.n)
      await s.writer.tick() // the attempt takes a number past m, and its stamp fails again
      expect((await s.record())!.pending.map((p) => p.n)).toEqual([first.n])
      expect(await safeOf(s.reaper)).toBeLessThan(m)
      stamps.ok = true
      await s.writer.tick()
      await repaired(s, old, read)
      expect(log.error).not.toHaveBeenCalled()
    })

    it('a repair that keeps failing stops holding the feed after a bounded number of attempts, and goes on', async () => {
      const { s, old, read, stamps } = await stampsFailing()
      for (let i = 1; i < 12; i++) await s.writer.tick()
      expect((await s.record())!.pending).toHaveLength(1)
      expect(log.error).not.toHaveBeenCalled()
      await s.writer.tick()
      expect((await s.record())!.pending).toEqual([])
      expect(log.error).toHaveBeenCalledTimes(1)
      expect(String(log.error.mock.calls[0][0])).toMatch(/no longer waits/)
      expect((await s.doc('a'))!._n).toBe(old)
      // Still tried, without holding (backing off, see below): done once a stamp lands.
      s.clock.writer += 10_000
      await s.writer.tick()
      expect((await s.record())!.pending).toEqual([])
      stamps.ok = true
      s.clock.writer += 20_000
      await s.writer.tick()
      await repaired(s, old, read)
      expect(log.error).toHaveBeenCalledTimes(1)
    })

    it('past the bound, a repair that keeps failing backs off: the interval doubles up to 10 minutes, so the removal log stops growing on every beat', async () => {
      const { s, old, read, stamps } = await stampsFailing()
      for (let i = 0; i < 12; i++) await s.writer.tick()
      const tries = stamps.tries
      const departures = async () => (await s.events()).filter((e) => e.id === 'a').length
      const logged = await departures()
      // Beats at the same moment: no attempt, nothing logged again.
      for (let i = 0; i < 3; i++) await s.writer.tick()
      expect(stamps.tries).toBe(tries)
      expect(await departures()).toBe(logged)
      // The waits: 10 s, 20 s, 40 s … each attempt comes once its wait is over, not before.
      let wait = 10_000
      for (let k = 1; k <= 8; k++) {
        s.clock.writer += wait - 1
        await s.writer.tick()
        expect(stamps.tries).toBe(tries + k - 1)
        s.clock.writer += 1
        await s.writer.tick()
        expect(stamps.tries).toBe(tries + k)
        wait = Math.min(wait * 2, 600_000)
      }
      expect(wait).toBe(600_000) // the cap is reached
      s.clock.writer += 600_000 - 1
      await s.writer.tick()
      expect(stamps.tries).toBe(tries + 8)
      stamps.ok = true
      s.clock.writer += 1
      await s.writer.tick()
      await repaired(s, old, read)
    })

    it('stop() with a repair still queued logs one error, and leaves no number in flight', async () => {
      let down = false
      const { s, old } = await lateWrite({
        beat: (_, call) => (down ? Promise.reject(network('processes unreachable')) : call()),
        after: () => (down = true),
      })
      expect(log.warn).toHaveBeenCalledTimes(1)
      await s.writer.tick().catch(() => {}) // the beat fails again: the repair stays queued
      await s.writer.stop()
      expect(log.error).toHaveBeenCalledTimes(1)
      expect(String(log.error.mock.calls[0][0])).toMatch(/reconcil/)
      expect((await s.doc('a'))!._n).toBe(old)
      expect((await s.record())!.pending).toEqual([])
    })
  })

  it('liveness counts from when a beat was sent, not from when it was acknowledged', async () => {
    const db = freshDb()
    const clock = { mono: 0 }
    const writer = steppableNumbers(
      beatsVia(db, async (_, call) => {
        const r = await call()
        clock.mono += DEAD / 2 - 100 // a slow acknowledgement
        return r
      }),
      { ...TIMING, monotonic: () => clock.mono },
    )
    await writer.tick() // sent at 0, acknowledged at DEAD/2 - 100
    clock.mono = DEAD / 2 + 1
    expect(() => writer.assertAlive()).toThrowError(expect.objectContaining({ code: 'retry' }))
  })

  it('a write that lands in time is not stamped again', async () => {
    const s = await setup()
    await s.t.insertOne({ _id: 'a', owner: 'u1', scope: 's1' })
    const n = (await s.doc('a'))!._n
    expect((await s.record())!.seq).toBe(n)
  })

  it('a transaction committed after the reap: its docs are stamped again when the session ends', async () => {
    const s = await setup()
    await s.real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0, ...U1 })
    const session = s.db.client.startSession()
    let old: number
    try {
      session.startTransaction()
      await s.t.updateOne({ _id: 'a' as any }, { $set: { scope: 's2' } }, { session })
      old = (await s.real.findOne({ _id: 'a' as any }, { session }))!._n
      await s.stall()
      await session.commitTransaction()
    } finally {
      await session.endSession()
    }
    await vi.waitFor(async () => expect((await s.doc('a'))!._n).toBeGreaterThan(old))
    await vi.waitFor(async () => expect((await s.record())!.pending).toEqual([]))
    const after = (await s.doc('a'))!
    expect((await s.events()).some((e) => e.id === 'a' && e.n === after._n)).toBe(true)
  })

  it('a transaction ended in time keeps its numbers', async () => {
    const s = await setup()
    await s.real.insertOne({ _id: 'a' as any, owner: 'u1', scope: 's1', _n: 0, ...U1 })
    const session = s.db.client.startSession()
    try {
      await session.withTransaction(() => s.t.updateOne({ _id: 'a' as any }, { $set: { title: 'x' } }, { session }))
    } finally {
      await session.endSession()
    }
    await vi.waitFor(async () => expect((await s.record())!.pending).toEqual([]))
    expect((await s.doc('a'))!._n).toBe((await s.record())!.seq)
  })

  it('backfill bounds its writes and stamps again a batch that landed after the reap', async () => {
    const db = freshDb()
    const clock = { writer: 0, reaper: 0 }
    const writer = steppableNumbers(db, { ...TIMING, monotonic: () => clock.writer })
    const reaper = steppableNumbers(db, { ...TIMING, monotonic: () => clock.reaper })
    const raw = db.collection('notes')
    await raw.insertMany([{ _id: 'a' as any, owner: 'u1' }, { _id: 'b' as any, owner: 'u1' }])
    const limits: unknown[] = []
    let old: number | undefined
    const collection = intercepted(raw, {
      async updateMany(args, call) {
        const set = (args[1] as { $set?: Record<string, unknown> }).$set
        if (!set || !('_n' in set) || old !== undefined) return call()
        old = set._n as number
        limits.push((args[2] as { maxTimeMS?: number }).maxTimeMS)
        await reaper.tick()
        clock.reaper += DEAD + 1
        clock.writer += DEAD + 1
        await reaper.tick()
        await writer.tick()
        return call()
      },
    })
    const source = mongoSource<{ user: string }, Doc>({ collection, access: [{ field: 'owner', values: (c) => [c.user] }], numbers: writer })
    expect(await source.backfill()).toEqual({ stamped: 2 })
    expect(limits).toEqual([writer.writeTimeoutMs])
    for (const d of await raw.find().toArray()) expect(d._n).toBeGreaterThan(old!)
  })
})

describe('the reaper', () => {
  it("does not count its own blind time: after a pass older than 2 × heartbeatMs, every process's clock starts again", async () => {
    const db = freshDb()
    const clock = { mono: 0 }
    const victim = steppableNumbers(db, TIMING)
    await victim.take('notes')
    const reaper = steppableNumbers(db, { ...TIMING, heartbeatMs: DEAD / 10, monotonic: () => clock.mono })
    await reaper.tick()
    // The reaper itself was blind (stalled, or the database unreachable) past the window.
    clock.mono += DEAD + 1
    await reaper.tick()
    const pending = async () => (await db.collection<{ pending: unknown[] }>('sync-numbers').findOne({ _id: 'notes' as any }))!.pending
    expect(await pending()).toHaveLength(1)
    // Seen again, the victim's beat stays still for the window: reaped.
    for (let i = 0; i < 11; i++) {
      clock.mono += DEAD / 10
      await reaper.tick()
    }
    expect(await pending()).toEqual([])
  })
})

describe('start and stop', () => {
  it('start() during a pending stop() leaves one heartbeat, which the next stop() ends', async () => {
    const d = freshDb()
    let beats = 0
    let block: Promise<void> | null = null
    const wrapped = {
      collection: (name: string) => {
        const c = d.collection(name)
        if (name !== 'sync-processes') return c
        const updateOne = c.updateOne.bind(c)
        c.updateOne = (async (...args: Parameters<typeof updateOne>) => {
          beats++
          if (block) await block
          return updateOne(...args)
        }) as never
        return c
      },
      createCollection: d.createCollection.bind(d),
    } as unknown as Db
    const numbers = mongoNumbers(wrapped, { heartbeatMs: 20 })
    let unblock!: () => void
    block = new Promise((r) => (unblock = r))
    numbers.start()
    await vi.waitFor(() => expect(beats).toBe(1))
    const stopping = numbers.stop()
    block = null
    numbers.start()
    unblock()
    await stopping
    await new Promise((r) => setTimeout(r, 100))
    await numbers.stop()
    const after = beats
    await new Promise((r) => setTimeout(r, 150))
    expect(beats).toBe(after)
  })
})

describe('writes of many documents', () => {
  it('insertMany takes one number per batch', async () => {
    const { t, real } = await setup()
    await t.insertMany([1, 2, 3, 4, 5].map((i) => ({ _id: `i${i}`, owner: 'u1' })), { batch: 2 })
    const numbers = (await real.find().sort({ _id: 1 }).toArray()).map((d) => d._n)
    expect(numbers[0]).toBe(numbers[1])
    expect(numbers[2]).toBe(numbers[3])
    expect(new Set(numbers).size).toBe(3)
    expect(numbers[4]).toBeGreaterThan(numbers[2])
  })
})

describe('a custom number field', () => {
  it("a CRUD write never stores a client's _n", async () => {
    const db = freshDb()
    const raw = db.collection('notes')
    await db.createCollection('notes')
    const source = mongoSource<{ user: string }, Doc>({
      collection: raw,
      access: [{ field: 'owner', values: (c) => [c.user] }],
      numbers: steppableNumbers(db),
      numberField: 'seq',
      writes: { allow: () => true },
    })
    expect(source.write!.protectedFields).toEqual(expect.arrayContaining(['seq', '_n']))
    await source.write!.insert({ user: 'u1' }, { _id: 'a', owner: 'u1', _n: 999 } as Doc)
    const stored = (await raw.findOne({ _id: 'a' as any }))!
    expect(stored._n).toBeUndefined()
    expect(stored.seq).toBeGreaterThan(0)
  })
})

describe('a lost numbers record', () => {
  it('the first number taken is above every number the docs of the collection carry', async () => {
    const db = freshDb()
    const raw = db.collection('notes')
    await raw.insertMany([
      { _id: 'a' as any, owner: 'u1', _n: 500 },
      { _id: 'b' as any, owner: 'u1', _n: 40 },
      { _id: 'c' as any, owner: 'u1', _n: 'junk' },
    ])
    const numbers = steppableNumbers(db)
    const source = mongoSource<{ user: string }, Doc>({ collection: raw, access: [{ field: 'owner', values: (c) => [c.user] }], numbers })
    await tracked(source).insertOne({ _id: 'd', owner: 'u1' })
    expect((await raw.findOne({ _id: 'd' as any }))!._n).toBe(501)
  })

  it('ensureIndexes creates the record from the docs; an existing record is left alone', async () => {
    const db = freshDb()
    const raw = db.collection('notes')
    await raw.insertOne({ _id: 'a' as any, owner: 'u1', _n: 77 })
    const numbers = steppableNumbers(db)
    mongoSource<{ user: string }, Doc>({ collection: raw, access: [{ field: 'owner', values: (c) => [c.user] }], numbers })
    await numbers.ensureIndexes()
    expect(await numbers.safe('notes')).toBe(77)
    await raw.updateOne({ _id: 'a' as any }, { $set: { _n: 1_000 } })
    const again = steppableNumbers(db)
    mongoSource<{ user: string }, Doc>({ collection: raw, access: [{ field: 'owner', values: (c) => [c.user] }], numbers: again })
    await again.ensureIndexes()
    expect(await again.safe('notes')).toBe(77)
  })
})
