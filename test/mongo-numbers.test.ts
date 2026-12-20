import { describe, expect, it, vi } from 'vitest'
import { mongoNumbers, steppableNumbers } from '../src/server-mongo/numbers'
import type { Db } from 'mongodb'
import { useMongo } from './support/mongo'

const db = useMongo()

describe('mongoNumbers', () => {
  it('take gives distinct increasing numbers under 50 concurrent calls', async () => {
    const d = db()
    const numbers = steppableNumbers(d)
    const got = await Promise.all(Array.from({ length: 50 }, () => numbers.take('c')))
    expect([...got].sort((a, b) => a - b)).toEqual(Array.from({ length: 50 }, (_, i) => i + 1))
    const rec = await d.collection<{ _id: string; seq: number; pending: { n: number; by: string }[] }>('sync-numbers').findOne({ _id: 'c' })
    expect(rec?.seq).toBe(50)
    expect(rec?.pending.map((p) => p.n).sort((a, b) => a - b)).toEqual(got.slice().sort((a, b) => a - b))
  })

  it('safe is seq with nothing in flight, min(pending) - 1 otherwise', async () => {
    const numbers = steppableNumbers(db())
    expect(await numbers.safe('c')).toBe(0)
    const [a, b, c] = [await numbers.take('c'), await numbers.take('c'), await numbers.take('c')]
    expect([a, b, c]).toEqual([1, 2, 3])
    expect(await numbers.safe('c')).toBe(0)
    await numbers.release('c', 2)
    expect(await numbers.safe('c')).toBe(0)
    await numbers.release('c', 1)
    expect(await numbers.safe('c')).toBe(2)
    await numbers.release('c', 3)
    expect(await numbers.safe('c')).toBe(3)
  })

  it('take with above jumps seq past the floor in one step', async () => {
    const d = db()
    const numbers = steppableNumbers(d)
    expect(await numbers.take('c')).toBe(1)
    expect(await numbers.take('c', { above: 1_000 })).toBe(1_001)
    // a floor below seq changes nothing
    expect(await numbers.take('c', { above: 5 })).toBe(1_002)
    // on a collection with no record yet
    expect(await numbers.take('fresh', { above: 41 })).toBe(42)
    const got = await Promise.all(Array.from({ length: 20 }, (_, i) => numbers.take('c', { above: i % 2 ? 2_000 : 0 })))
    expect(new Set(got).size).toBe(20)
    expect(Math.min(...got)).toBeGreaterThan(1_002)
    expect(got.filter((n) => n > 2_000).length).toBeGreaterThanOrEqual(10)
    const rec = await d.collection<{ _id: string; seq: number; pending: { n: number }[] }>('sync-numbers').findOne({ _id: 'c' })
    expect(rec?.seq).toBe(Math.max(...got))
    expect(rec?.pending).toHaveLength(23)
  })

  it('release is idempotent', async () => {
    const numbers = steppableNumbers(db())
    const n = await numbers.take('c')
    await numbers.release('c', n)
    await numbers.release('c', n)
    await numbers.release('c', 99)
    expect(await numbers.safe('c')).toBe(1)
  })

  it("a process whose beat stops is reaped after deadAfterMs of the reaper's own clock", async () => {
    const d = db()
    // A quarter of it is the real maxTimeMS of the take; a step of deadAfterMs + 1 is no blind time (2 × heartbeatMs).
    const deadAfterMs = 30_000
    const heartbeatMs = 5 * deadAfterMs
    const clock = { mono: 0, wall: 1_000_000 }
    const first = steppableNumbers(d, { deadAfterMs, heartbeatMs, monotonic: () => 0, now: () => 1_000_000 })
    const second = steppableNumbers(d, { deadAfterMs, heartbeatMs, monotonic: () => clock.mono, now: () => clock.wall })
    const n = await first.take('c')
    expect(await second.safe('c')).toBe(n - 1)
    await second.tick() // first sight of the other process
    // the wall clock jumps a day, the monotonic one does not: nothing to reap
    clock.wall += 86_400_000
    await second.tick()
    expect(await second.safe('c')).toBe(n - 1)
    clock.mono += deadAfterMs + 1
    await second.tick()
    expect(await second.safe('c')).toBe(n)
    const rec = await d.collection<{ _id: string; pending: unknown[] }>('sync-numbers').findOne({ _id: 'c' })
    expect(rec?.pending).toEqual([])
    // the dead process's record is gone, the reaper's own stays
    expect(await d.collection('sync-processes').countDocuments()).toBe(1)
  })

  it('a live process is not reaped while its beat advances', async () => {
    const d = db()
    const clock = { a: 0, b: 0 }
    // A quarter of deadAfterMs is the real maxTimeMS of the take: kept well above a loaded machine's.
    const timing = { deadAfterMs: 30_000, heartbeatMs: 150_000 }
    const a = steppableNumbers(d, { ...timing, monotonic: () => clock.a })
    const b = steppableNumbers(d, { ...timing, monotonic: () => clock.b })
    const n = await a.take('c')
    for (let i = 0; i < 5; i++) {
      clock.a += 18_000
      clock.b += 18_000
      await a.tick()
      await b.tick()
    }
    expect(await b.safe('c')).toBe(n - 1)
  })

  it('a number whose owner has no process record is reaped after deadAfterMs; one whose owner beats in time is kept', async () => {
    const d = db()
    const clock = { mono: 0 }
    const reaper = steppableNumbers(d, { deadAfterMs: 1000, monotonic: () => clock.mono })
    const live = steppableNumbers(d, { deadAfterMs: 1000, monotonic: () => 0 })
    const orphans = d.collection<{ _id: string; seq: number; pending: { n: number; by: string }[] }>('sync-numbers')
    await orphans.insertOne({ _id: 'c', seq: 2, pending: [{ n: 1, by: 'ghost' }] })
    await reaper.tick()
    clock.mono += 600
    await reaper.tick()
    // the owner of number 2 comes into being (its record is created by a beat) before the deadline
    await orphans.updateOne({ _id: 'c' }, { $push: { pending: { n: 2, by: 'late' } } })
    await d.collection<{ _id: string; beat: number }>('sync-processes').insertOne({ _id: 'late', beat: 1 })
    await live.tick()
    clock.mono += 600
    await reaper.tick()
    expect((await orphans.findOne({ _id: 'c' }))?.pending).toEqual([{ n: 2, by: 'late' }])
    expect(await reaper.safe('c')).toBe(1)
  })

  it('a failing beat is reported and the reaper still runs', async () => {
    const d = db()
    const clock = { mono: 0 }
    const col = d.collection<{ _id: string; seq: number; pending: { n: number; by: string }[] }>('sync-numbers')
    await col.insertOne({ _id: 'c', seq: 1, pending: [{ n: 1, by: 'ghost' }] })
    // a handle on the same database whose heartbeat writes fail
    const broken = {
      collection: (name: string) => {
        const c = d.collection(name)
        if (name === 'sync-processes') c.updateOne = (() => Promise.reject(new Error('beat down'))) as never
        return c
      },
    } as unknown as Db
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const numbers = mongoNumbers(broken, { deadAfterMs: 1000, heartbeatMs: 10, monotonic: () => clock.mono })
    try {
      numbers.start()
      await vi.waitFor(() => expect(warn).toHaveBeenCalled())
      expect(String(warn.mock.calls[0]?.[0])).toContain('beat down')
      // The clock moves at about real speed: each reaper pass comes well within 2 × heartbeatMs of the last one.
      const ticking = setInterval(() => (clock.mono += 2), 2)
      try {
        await vi.waitFor(async () => expect((await col.findOne({ _id: 'c' }))?.pending).toEqual([]), { timeout: 15_000 })
      } finally {
        clearInterval(ticking)
      }
    } finally {
      await numbers.stop()
      warn.mockRestore()
    }
  })

  it('assertAlive throws retry once the last successful beat is older than deadAfterMs / 2', async () => {
    const clock = { mono: 0 }
    const numbers = steppableNumbers(db(), { deadAfterMs: 1000, monotonic: () => clock.mono })
    await numbers.tick()
    clock.mono += 499
    expect(() => numbers.assertAlive()).not.toThrow()
    clock.mono += 2
    expect(() => numbers.assertAlive()).toThrowError(expect.objectContaining({ name: 'SyncError', code: 'retry' }))
    await numbers.tick()
    expect(() => numbers.assertAlive()).not.toThrow()
  })

  it("take is not part of the caller's transaction", async () => {
    const d = db()
    await d.createCollection('docs')
    const numbers = steppableNumbers(d)
    const client = d.client
    const session = client.startSession()
    try {
      session.startTransaction()
      await d.collection('docs').insertOne({ a: 1 }, { session })
      const n = await numbers.take('docs')
      expect(n).toBe(1)
      // the take is visible at once, outside the open transaction
      expect(await numbers.safe('docs')).toBe(0)
      expect(await d.collection<{ _id: string }>('sync-numbers').countDocuments({ _id: 'docs' })).toBe(1)
      await session.abortTransaction()
    } finally {
      await session.endSession()
    }
  })

  it('a release whose write fails is reported, does not throw, and is retried on the next tick', async () => {
    const d = db()
    let fail = false
    const flaky = new Proxy(d, {
      get(t, key) {
        const v = Reflect.get(t, key)
        if (key !== 'collection') return typeof v === 'function' ? v.bind(t) : v
        return (name: string) => {
          const c = t.collection(name)
          return new Proxy(c, {
            get(cc, k) {
              const f = Reflect.get(cc, k)
              if (typeof f !== 'function') return f
              if (k === 'updateOne' && name === 'sync-numbers') {
                return (...args: unknown[]) => (fail ? Promise.reject(new Error('step-down')) : (f as any).apply(cc, args))
              }
              return f.bind(cc)
            },
          })
        }
      },
    }) as Db
    const numbers = steppableNumbers(flaky)
    const n = await numbers.take('c')
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    try {
      fail = true
      await expect(numbers.release('c', n)).resolves.toBeUndefined()
      expect(warn).toHaveBeenCalledTimes(1)
      expect(warn.mock.calls[0][0]).toContain('@apartx/sync:')
      expect(await numbers.safe('c')).toBe(n - 1)
      fail = false
      await numbers.tick()
      expect(await numbers.safe('c')).toBe(n)
      expect(warn).toHaveBeenCalledTimes(1)
    } finally {
      warn.mockRestore()
    }
  })

  describe('a take whose reply is lost (it committed, the driver threw)', () => {
    /** `d` whose numbers record's `findOneAndUpdate` commits and then throws while `lost`, and `updateOne` fails while `down`. */
    function lossy(d: Db) {
      const state = { lost: false, down: false }
      const handle = new Proxy(d, {
        get(t, key) {
          const v = Reflect.get(t, key)
          if (key !== 'collection') return typeof v === 'function' ? v.bind(t) : v
          return (name: string) => {
            const c = t.collection(name)
            if (name !== 'sync-numbers') return c
            return new Proxy(c, {
              get(cc, k) {
                const f = Reflect.get(cc, k)
                if (typeof f !== 'function') return f
                if (k === 'findOneAndUpdate') {
                  return async (...args: unknown[]) => {
                    const r = await (f as any).apply(cc, args)
                    if (!state.lost) return r
                    state.lost = false
                    throw Object.assign(new Error('connection reset'), { name: 'MongoNetworkError' })
                  }
                }
                if (k === 'updateOne') {
                  return (...args: unknown[]) => (state.down ? Promise.reject(new Error('step-down')) : (f as any).apply(cc, args))
                }
                return f.bind(cc)
              },
            })
          }
        },
      }) as Db
      return { handle, state }
    }

    it('its number leaves the in-flight list at once', async () => {
      const d = db()
      const { handle, state } = lossy(d)
      const numbers = steppableNumbers(handle)
      const kept = await numbers.take('c')
      await numbers.release('c', kept)
      state.lost = true
      await expect(numbers.take('c')).rejects.toThrow('connection reset')
      const rec = await d.collection<{ _id: string; seq: number; pending: unknown[] }>('sync-numbers').findOne({ _id: 'c' })
      expect(rec?.seq).toBe(2)
      expect(rec?.pending).toEqual([])
      expect(await numbers.safe('c')).toBe(2)
    })

    it('when the cleanup fails too, the next tick removes it; a live number of the process stays', async () => {
      const d = db()
      const { handle, state } = lossy(d)
      const numbers = steppableNumbers(handle)
      const live = await numbers.take('c')
      state.lost = true
      state.down = true
      const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
      try {
        await expect(numbers.take('c')).rejects.toThrow('connection reset')
        expect(await numbers.safe('c')).toBe(live - 1)
        state.down = false
        await numbers.tick()
        const rec = await d.collection<{ _id: string; seq: number; pending: { n: number }[] }>('sync-numbers').findOne({ _id: 'c' })
        expect(rec?.pending.map((p) => p.n)).toEqual([live])
        await numbers.release('c', live)
        expect(await numbers.safe('c')).toBe(2)
      } finally {
        warn.mockRestore()
      }
    })
  })

  it('a take whose update commits after its first cleanup ran is removed on a later tick', async () => {
    const d = db()
    let commit: (() => Promise<unknown>) | undefined
    let late = false
    const handle = new Proxy(d, {
      get(t, key) {
        const v = Reflect.get(t, key)
        if (key !== 'collection') return typeof v === 'function' ? v.bind(t) : v
        return (name: string) => {
          const c = t.collection(name)
          if (name !== 'sync-numbers') return c
          return new Proxy(c, {
            get(cc, k) {
              const f = Reflect.get(cc, k)
              if (typeof f !== 'function') return f
              if (k !== 'findOneAndUpdate') return f.bind(cc)
              return async (...args: unknown[]) => {
                if (!late) return (f as any).apply(cc, args)
                late = false
                // The server still runs it: it commits after the driver gave up.
                commit = () => (f as any).apply(cc, args)
                throw Object.assign(new Error('socket timeout'), { name: 'MongoNetworkError' })
              }
            },
          })
        }
      },
    }) as Db
    const numbers = steppableNumbers(handle)
    expect(await numbers.take('c')).toBe(1)
    await numbers.release('c', 1)
    late = true
    await expect(numbers.take('c')).rejects.toThrow('socket timeout')
    await commit!()
    expect(await numbers.safe('c')).toBe(1)
    await numbers.tick()
    expect(await numbers.safe('c')).toBe(2)
  })

  it('a lost take is cleaned until its time limit ran out, however many ticks come first', async () => {
    const d = db()
    let commit: (() => Promise<unknown>) | undefined
    let late = false
    const handle = new Proxy(d, {
      get(t, key) {
        const v = Reflect.get(t, key)
        if (key !== 'collection') return typeof v === 'function' ? v.bind(t) : v
        return (name: string) => {
          const c = t.collection(name)
          if (name !== 'sync-numbers') return c
          return new Proxy(c, {
            get(cc, k) {
              const f = Reflect.get(cc, k)
              if (typeof f !== 'function') return f
              if (k !== 'findOneAndUpdate') return f.bind(cc)
              return async (...args: unknown[]) => {
                if (!late) return (f as any).apply(cc, args)
                late = false
                commit = () => (f as any).apply(cc, args)
                throw Object.assign(new Error('socket timeout'), { name: 'MongoNetworkError' })
              }
            },
          })
        }
      },
    }) as Db
    const clock = { mono: 0 }
    // Beats far more often than the take's time limit (a quarter of deadAfterMs): many ticks fit in it.
    const numbers = steppableNumbers(handle, { heartbeatMs: 100, deadAfterMs: 30_000, monotonic: () => clock.mono })
    expect(await numbers.take('c')).toBe(1)
    await numbers.release('c', 1)
    late = true
    await expect(numbers.take('c')).rejects.toThrow('socket timeout')
    for (let i = 0; i < 5; i++) {
      clock.mono += 100
      await numbers.tick()
    }
    // The server may still run the take: it commits just before its time limit.
    clock.mono = numbers.writeTimeoutMs - 1
    await commit!()
    expect(await numbers.safe('c')).toBe(1)
    clock.mono = numbers.writeTimeoutMs + 1
    await numbers.tick()
    expect(await numbers.safe('c')).toBe(2)
  })

  it('a repair deferred after stop() is abandoned and logged at once, never run', async () => {
    const numbers = steppableNumbers(db())
    await numbers.stop()
    const error = vi.spyOn(console, 'error').mockImplementation(() => {})
    try {
      const job = { what: 'notes: the docs a', run: vi.fn(async () => true), abandon: vi.fn(async () => {}) }
      numbers.defer(job)
      expect(job.abandon).toHaveBeenCalledTimes(1)
      expect(error).toHaveBeenCalledTimes(1)
      expect(String(error.mock.calls[0][0])).toMatch(/notes: the docs a.*reconciliation/)
      await numbers.tick()
      expect(job.run).not.toHaveBeenCalled()
    } finally {
      error.mockRestore()
    }
  })

  it('a slow repair does not hold back the heartbeat: the beats go on while it runs, and stop() waits for it', async () => {
    const d = db()
    const numbers = mongoNumbers(d, { heartbeatMs: 10 })
    const beat = async () => ((await d.collection<{ _id: string; beat: number }>('sync-processes').findOne({}))?.beat ?? 0)
    let release!: () => void
    const gate = new Promise<void>((r) => (release = r))
    let runs = 0
    let ended = false
    numbers.start()
    try {
      numbers.defer({
        what: 'notes: the docs a',
        run: async () => {
          runs++
          await gate
          ended = true
          return true
        },
      })
      await vi.waitFor(() => expect(runs).toBe(1))
      const at = await beat()
      // The job is still running: the beats go on (and it is not started a second time).
      await vi.waitFor(async () => expect(await beat()).toBeGreaterThan(at + 3), { timeout: 3000 })
      expect(runs).toBe(1)
      const stopping = numbers.stop()
      release()
      await stopping
      expect(ended).toBe(true)
    } finally {
      release()
      await numbers.stop()
    }
  })

  it('take on an instance that was never started throws; after start() it gives numbers', async () => {
    const numbers = mongoNumbers(db())
    await expect(numbers.take('c')).rejects.toThrowError(
      '@apartx/sync: change numbers are not started — call start() (mongoSyncServer starts them on the first request)',
    )
    numbers.start()
    try {
      expect(await numbers.take('c')).toBe(1)
    } finally {
      await numbers.stop()
    }
    await expect(numbers.take('c')).rejects.toThrowError('change numbers are not started')
  })

  it('steppableNumbers takes without start(): a test steps it with tick()', async () => {
    const numbers = steppableNumbers(db())
    expect(await numbers.take('c')).toBe(1)
  })
})
