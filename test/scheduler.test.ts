import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createScheduler } from '../src/replication/scheduler'
import { createSync } from './support/create-sync'
import { defineCollection } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { createSyncServer } from '../src/server/index'
import { memorySource } from '../src/server/memory-source'
import { inProcessTransport } from './support/in-process-transport'

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
})
afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

// Lets real async work (IndexedDB) finish while setTimeout stays fake.
const flush = async (): Promise<void> => {
  const next = (globalThis as unknown as { setImmediate(cb: () => void): void }).setImmediate
  for (let i = 0; i < 20; i++) await new Promise<void>((r) => next(r))
}

describe('createScheduler', () => {
  it('runs immediately on start and again after pollInterval', async () => {
    const run = vi.fn(async () => {})
    const s = createScheduler({ run, pollInterval: 1000 })
    s.start()
    expect(run).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(999)
    expect(run).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(run).toHaveBeenCalledTimes(2)
    s.stop()
  })

  it('backs off 5s, 10s, 20s … capped at 300s and resets after a success', async () => {
    let fail = true
    const run = vi.fn(async () => {
      if (fail) throw new Error('x')
    })
    const s = createScheduler({ run, pollInterval: 1000 })
    s.start()
    await vi.advanceTimersByTimeAsync(0)
    let calls = 1
    for (const delay of [5000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000]) {
      await vi.advanceTimersByTimeAsync(delay - 1)
      expect(run).toHaveBeenCalledTimes(calls)
      await vi.advanceTimersByTimeAsync(1)
      expect(run).toHaveBeenCalledTimes(++calls)
    }
    fail = false
    await vi.advanceTimersByTimeAsync(300_000) // the round after this one succeeds
    expect(run).toHaveBeenCalledTimes(++calls)
    await vi.advanceTimersByTimeAsync(1000)
    expect(run).toHaveBeenCalledTimes(++calls) // back to pollInterval
    s.stop()
  })

  it('coalesces kicks during a running round into one follow-up', async () => {
    let release!: () => void
    const run = vi.fn(() => new Promise<void>((resolve) => (release = resolve)))
    const s = createScheduler({ run, pollInterval: 1000 })
    s.start()
    s.kick()
    s.kick()
    s.kick()
    expect(run).toHaveBeenCalledTimes(1)
    release()
    await vi.advanceTimersByTimeAsync(0)
    expect(run).toHaveBeenCalledTimes(2)
    release()
    await vi.advanceTimersByTimeAsync(0)
    expect(run).toHaveBeenCalledTimes(2)
    s.stop()
  })

  it('kick() while waiting runs now and re-arms the timer', async () => {
    const run = vi.fn(async () => {})
    const s = createScheduler({ run, pollInterval: 1000 })
    s.start()
    await vi.advanceTimersByTimeAsync(600)
    s.kick()
    expect(run).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(999)
    expect(run).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(run).toHaveBeenCalledTimes(3)
    s.stop()
  })

  it('stop() cancels the pending timer and listeners; nothing runs afterwards', async () => {
    const listeners = new Map<string, () => void>()
    const target = {
      addEventListener: (t: string, cb: () => void) => listeners.set(t, cb),
      removeEventListener: (t: string) => listeners.delete(t),
      visibilityState: 'visible',
    }
    vi.stubGlobal('window', target)
    vi.stubGlobal('document', target)
    const online: boolean[] = []
    const run = vi.fn(async () => {})
    const s = createScheduler({ run, pollInterval: 1000, onOnline: (v) => online.push(v) })
    s.start()
    await vi.advanceTimersByTimeAsync(0)
    listeners.get('offline')!()
    listeners.get('online')!()
    await vi.advanceTimersByTimeAsync(0)
    listeners.get('visibilitychange')!()
    expect(online).toEqual([false, true])
    expect(run).toHaveBeenCalledTimes(3)
    s.stop()
    expect(listeners.size).toBe(0)
    await vi.advanceTimersByTimeAsync(10_000)
    s.kick()
    expect(run).toHaveBeenCalledTimes(3)
  })

  it('does not start a round for a hidden page', async () => {
    const listeners = new Map<string, () => void>()
    const target = {
      addEventListener: (t: string, cb: () => void) => listeners.set(t, cb),
      removeEventListener: (t: string) => listeners.delete(t),
      visibilityState: 'hidden',
    }
    vi.stubGlobal('window', target)
    vi.stubGlobal('document', target)
    const run = vi.fn(async () => {})
    const s = createScheduler({ run, pollInterval: 1000 })
    s.start()
    await vi.advanceTimersByTimeAsync(0)
    listeners.get('visibilitychange')!()
    expect(run).toHaveBeenCalledTimes(1)
    s.stop()
  })

  it('without a window (a worker) hears online/offline on the global scope and has no visibility', async () => {
    const listeners = new Map<string, () => void>()
    vi.stubGlobal('window', undefined)
    vi.stubGlobal('document', undefined)
    vi.stubGlobal('addEventListener', (t: string, cb: () => void) => listeners.set(t, cb))
    vi.stubGlobal('removeEventListener', (t: string) => listeners.delete(t))
    const online: boolean[] = []
    const run = vi.fn(async () => {})
    const s = createScheduler({ run, pollInterval: 1000, onOnline: (v) => online.push(v) })
    s.start()
    await vi.advanceTimersByTimeAsync(0)
    expect([...listeners.keys()].sort()).toEqual(['offline', 'online'])
    listeners.get('offline')!()
    listeners.get('online')!()
    expect(online).toEqual([false, true])
    expect(run).toHaveBeenCalledTimes(2)
    s.stop()
    expect(listeners.size).toBe(0)
  })
})

type Task = { _id: string; owner: string; scope: null; n: number }
const collections = { tasks: defineCollection<Task>({ name: 'tasks' }) }

function setup() {
  const tasks = memorySource<{ user: string }, Task>({ visible: (ctx, _s, doc) => doc.owner === ctx.user })
  const server = createSyncServer<{ user: string }>({ identify: (c) => c.user, sources: { tasks } })
  const transport = inProcessTransport(server, { user: 'u1' })
  const sync = createSync({
    name: `sched-${Math.random().toString(36).slice(2)}`,
    collections,
    transport,
    engine: mingoEngine(),
    pollInterval: 60_000,
  })
  return { tasks, transport, sync }
}

describe('createSync scheduling', () => {
  it('three signals within 300ms cause one extra round', async () => {
    const { transport, sync } = setup()
    await sync.ready
    await vi.advanceTimersByTimeAsync(50)
    await flush()
    expect(transport.calls.length).toBe(1)
    transport.signal()
    await vi.advanceTimersByTimeAsync(100)
    transport.signal()
    await vi.advanceTimersByTimeAsync(100)
    transport.signal()
    await vi.advanceTimersByTimeAsync(99)
    expect(transport.calls.length).toBe(1)
    await vi.advanceTimersByTimeAsync(1)
    await flush()
    expect(transport.calls.length).toBe(2)
    await vi.advanceTimersByTimeAsync(1000)
    expect(transport.calls.length).toBe(2)
    await sync.close()
  })

  it('a failing round is retried by the scheduler and status.error clears on success', async () => {
    const { transport, sync } = setup()
    transport.failAt(1)
    await sync.ready
    await flush()
    expect(sync.status.current.error).toMatchObject({ message: 'network' })
    expect(transport.calls.length).toBe(1)
    await vi.advanceTimersByTimeAsync(4999)
    expect(transport.calls.length).toBe(1)
    await vi.advanceTimersByTimeAsync(1)
    await flush()
    expect(sync.status.current.error).toBeNull()
    expect(transport.calls.length).toBe(2)
    await sync.close()
  })
})
