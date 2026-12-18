import { describe, expect, it } from 'vitest'
import { mongoNumbers, steppableNumbers } from '../src/server-mongo/numbers'
import { useMongo } from './support/mongo'

const db = useMongo()

describe('mongoNumbers', () => {
  it('take gives distinct increasing numbers under 50 concurrent calls', async () => {
    const d = db()
    const numbers = mongoNumbers(d)
    const got = await Promise.all(Array.from({ length: 50 }, () => numbers.take('c')))
    expect([...got].sort((a, b) => a - b)).toEqual(Array.from({ length: 50 }, (_, i) => i + 1))
    const rec = await d.collection<{ _id: string; seq: number; pending: { n: number; by: string }[] }>('sync-numbers').findOne({ _id: 'c' })
    expect(rec?.seq).toBe(50)
    expect(rec?.pending.map((p) => p.n).sort((a, b) => a - b)).toEqual(got.slice().sort((a, b) => a - b))
  })

  it('safe is seq with nothing in flight, min(pending) - 1 otherwise', async () => {
    const numbers = mongoNumbers(db())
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

  it('release is idempotent', async () => {
    const numbers = mongoNumbers(db())
    const n = await numbers.take('c')
    await numbers.release('c', n)
    await numbers.release('c', n)
    await numbers.release('c', 99)
    expect(await numbers.safe('c')).toBe(1)
  })

  it("a process whose beat stops is reaped after deadAfterMs of the reaper's own clock", async () => {
    const d = db()
    const deadAfterMs = 1000
    const clock = { mono: 0, wall: 1_000_000 }
    const first = mongoNumbers(d, { deadAfterMs, monotonic: () => 0, now: () => 1_000_000 })
    const second = steppableNumbers(d, { deadAfterMs, monotonic: () => clock.mono, now: () => clock.wall })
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
    const a = steppableNumbers(d, { deadAfterMs: 1000, monotonic: () => clock.a })
    const b = steppableNumbers(d, { deadAfterMs: 1000, monotonic: () => clock.b })
    const n = await a.take('c')
    for (let i = 0; i < 5; i++) {
      clock.a += 600
      clock.b += 600
      await a.tick()
      await b.tick()
    }
    expect(await b.safe('c')).toBe(n - 1)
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
    const numbers = mongoNumbers(d)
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
})
