import { describe, expect, it, vi } from 'vitest'
import Dexie from 'dexie'
import { withLock } from '../src/lock'
import { defineCollection } from '../src/define'
import { createSync } from '../src/create-sync'
import { mingoEngine } from '../src/engine-mingo'
import { SyncError, type Transport } from '../src/protocol'
import { createSyncServer } from '../src/server/index'
import { memorySource } from '../src/server/memory-source'
import { inProcessTransport } from './support/in-process-transport'
import type { StatusValue } from '../src/status'

type Note = { _id: string; owner: string; scope: string | null; n: number }
type Ctx = { user: string }

let counter = 0
const uniqueName = () => `create-sync-${++counter}-${Math.random().toString(36).slice(2)}`
const collections = {
  notes: defineCollection<Note>({ name: 'notes', scope: true, indexes: [{ n: 1 }] }),
  tasks: defineCollection<Note>({ name: 'tasks' }),
}

function setup() {
  const notes = memorySource<Ctx, Note>({
    visible: (ctx, scope, doc) => doc.owner === ctx.user && doc.scope === scope,
  })
  const tasks = memorySource<Ctx, Note>({ visible: (ctx, _scope, doc) => doc.owner === ctx.user })
  const server = createSyncServer<Ctx>({ identify: (ctx) => ctx.user, sources: { notes, tasks } })
  const transport = inProcessTransport(server, { user: 'u1' })
  const make = (name = uniqueName(), t: Transport = transport) =>
    createSync({ name, collections, transport: t, engine: mingoEngine(), autoStart: false })
  return { notes, tasks, transport, make }
}

const ids = (docs: { _id: string }[]) => docs.map((d) => d._id).sort()

describe('createSync', () => {
  it('syncs an unscoped collection on pull() and serves it through find()', async () => {
    const { tasks, transport, make } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    tasks.put({ _id: 't2', owner: 'u2', scope: null, n: 2 })
    const sync = make()
    expect(await sync.collections.tasks.find().fetchAsync()).toEqual([])
    await sync.pull()
    expect(transport.calls[0].streams).toEqual([{ collection: 'tasks', scope: null, checkpoint: null }])
    expect(await sync.collections.tasks.find().fetchAsync()).toEqual([{ _id: 't1', owner: 'u1', scope: null, n: 1 }])
    await sync.close()
  })

  it('pulls only active scopes; adding a scope pulls it; removing one keeps its data', async () => {
    const { notes, transport, make } = setup()
    notes.put({ _id: 'a', owner: 'u1', scope: 's1', n: 1 })
    notes.put({ _id: 'b', owner: 'u1', scope: 's2', n: 2 })
    const sync = make()
    expect(() => sync.scopes('tasks').set(['x'])).toThrow(SyncError)
    expect(sync.scopes('notes').get()).toEqual([])

    sync.scopes('notes').set(['s1'])
    await sync.pull()
    expect(ids(await sync.collections.notes.find().fetchAsync())).toEqual(['a'])
    expect(transport.calls.every((c) => c.streams.every((s) => s.scope !== 's2'))).toBe(true)

    const before = transport.calls.length
    sync.scopes('notes').set(['s1', 's2'])
    expect(sync.scopes('notes').get()).toEqual(['s1', 's2'])
    expect(transport.calls.length).toBe(before) // not started: setting scopes does not pull
    await sync.pull()
    expect(ids(await sync.collections.notes.find().fetchAsync())).toEqual(['a', 'b'])

    sync.scopes('notes').set(['s1'])
    const after = transport.calls.length
    await sync.pull()
    expect(transport.calls.slice(after).flatMap((c) => c.streams.map((s) => s.scope))).not.toContain('s2')
    expect(ids(await sync.collections.notes.find().fetchAsync())).toEqual(['a', 'b'])
    await sync.close()
  })

  it('reflects a server-side update and removal after the next pull()', async () => {
    const { tasks, make } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    tasks.put({ _id: 't2', owner: 'u1', scope: null, n: 2 })
    const sync = make()
    await sync.pull()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 10 })
    tasks.remove('t2')
    await sync.pull()
    expect(await sync.collections.tasks.find().fetchAsync()).toEqual([{ _id: 't1', owner: 'u1', scope: null, n: 10 }])
    await sync.close()
  })

  it('status goes syncing → idle with lastSyncedAt; a failing transport sets status.error and rejects pull()', async () => {
    const { tasks, transport, make } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    const sync = make()
    const seen: StatusValue[] = []
    const unsubscribe = sync.status.subscribe((v) => seen.push(v))
    expect(sync.status.current).toEqual({ online: true, syncing: false, lastSyncedAt: null, error: null })
    await sync.pull()
    expect(seen.some((v) => v.syncing)).toBe(true)
    expect(sync.status.current.syncing).toBe(false)
    expect(sync.status.current.lastSyncedAt).toBeTypeOf('number')
    expect(sync.status.current.error).toBeNull()

    transport.failAlways(true)
    await expect(sync.pull()).rejects.toThrow('network')
    expect(sync.status.current).toMatchObject({ syncing: false, error: { message: 'network' } })

    transport.failAlways(false)
    await sync.pull()
    expect(sync.status.current.error).toBeNull()

    unsubscribe()
    const count = seen.length
    await sync.pull()
    expect(seen.length).toBe(count)
    await sync.close()
  })

  it('a second pull() during a round waits for it and runs one more round', async () => {
    const { tasks, transport, make } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    const sync = make()
    await sync.ready
    const first = sync.pull()
    const second = sync.pull()
    const third = sync.pull()
    await Promise.all([first, second, third])
    expect(transport.calls.length).toBe(2)
    expect(transport.calls[1].streams[0].checkpoint).not.toBeNull()
    await sync.close()
  })

  it('close() during a round resolves, leaves no unhandled rejection, and later pull() rejects with closed', async () => {
    const { tasks, make } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    let release!: () => void
    const gate = new Promise<void>((resolve) => (release = resolve))
    const slow: Transport = {
      async pull(req) {
        await gate
        return { ackedThrough: 0, streams: req.streams.map(() => ({ changes: [{ id: 'x', doc: { _id: 'x' } }], checkpoint: 1, hasMore: false })) }
      },
    }
    const name = uniqueName()
    const sync = make(name, slow)
    const pending = sync.pull()
    await expect.poll(() => sync.status.current.syncing).toBe(true)
    await sync.close()
    release()
    await expect(pending).resolves.toBeUndefined()
    await expect(sync.pull()).rejects.toMatchObject({ code: 'closed' })

    const reader = make(name)
    expect(await reader.collections.tasks.find().fetchAsync()).toEqual([])
    await reader.close()
  })

  it('a second createSync on the same name sees the data without pulling', async () => {
    const { tasks, transport, make } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    const name = uniqueName()
    const first = make(name)
    await first.pull()
    const calls = transport.calls.length
    const second = make(name)
    expect(ids(await second.collections.tasks.find().fetchAsync())).toEqual(['t1'])
    expect(transport.calls.length).toBe(calls)
    await first.close()
    await second.close()
  })

  it('closes itself when another tab changes the schema', async () => {
    const { tasks, transport, make } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    const name = uniqueName()
    const old = make(name)
    await old.ready
    const upgraded = createSync({
      name,
      collections: { ...collections, tasks: defineCollection<Note>({ name: 'tasks', indexes: [{ n: 1 }] }) },
      transport,
      engine: mingoEngine(),
      autoStart: false,
    })
    await upgraded.ready
    expect(old.status.current.error).toEqual({ code: 'closed', message: 'database schema changed in another tab; reload' })
    await expect(old.pull()).rejects.toMatchObject({ code: 'closed' })
    await upgraded.pull()
    expect(ids(await upgraded.collections.tasks.find().fetchAsync())).toEqual(['t1'])
    await old.close()
    await upgraded.close()
  })

  it('lastSyncedAt is not set by a round with per-stream errors', async () => {
    const { tasks } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    const partial: Transport = {
      async pull(req) {
        return {
          ackedThrough: 0,
          streams: req.streams.map(() => ({ error: { code: 'forbidden', message: 'nope' } }) as never),
        }
      },
    }
    const sync = setup().make(uniqueName(), partial)
    await sync.pull()
    expect(sync.status.current.lastSyncedAt).toBeNull()
    expect(sync.status.current.error).toMatchObject({ code: 'forbidden' })
    await sync.close()
  })

  it('a scope added while a round is in flight is requested by the queued round', async () => {
    const { notes, transport, make } = setup()
    notes.put({ _id: 'a', owner: 'u1', scope: 's1', n: 1 })
    notes.put({ _id: 'b', owner: 'u1', scope: 's2', n: 2 })
    let release!: () => void
    const gate = new Promise<void>((resolve) => (release = resolve))
    let first = true
    const gated: Transport = {
      async pull(req) {
        if (first) {
          first = false
          await gate
        }
        return transport.pull(req)
      },
    }
    const sync = make(uniqueName(), gated)
    sync.scopes('notes').set(['s1'])
    const running = sync.pull()
    await expect.poll(() => sync.status.current.syncing).toBe(true)
    sync.scopes('notes').set(['s1', 's2'])
    const queued = sync.pull()
    release()
    await Promise.all([running, queued])
    expect(transport.calls.at(-1)!.streams.map((s) => s.scope)).toContain('s2')
    expect(ids(await sync.collections.notes.find().fetchAsync())).toEqual(['a', 'b'])
    await sync.close()
  })

  it('a doc moved from an inactive scope into an active one and then deleted leaves no ghost', async () => {
    const { notes, make } = setup()
    notes.put({ _id: 'x', owner: 'u1', scope: 'march', n: 1 })
    notes.put({ _id: 'y', owner: 'u1', scope: 'march', n: 2 })
    const sync = make()
    sync.scopes('notes').set(['march'])
    await sync.pull()
    sync.scopes('notes').set(['december'])
    notes.put({ _id: 'x', owner: 'u1', scope: 'december', n: 1 })
    await sync.pull()
    expect(ids(await sync.collections.notes.find({}).fetchAsync())).toEqual(['x', 'y'])
    notes.remove('x')
    await sync.pull()
    // y, held only by the inactive scope, stays.
    expect(ids(await sync.collections.notes.find({}).fetchAsync())).toEqual(['y'])
    await sync.close()
  })

  it('reactivating an inactive scope pulls it again from scratch', async () => {
    const { notes, transport, make } = setup()
    notes.put({ _id: 'x', owner: 'u1', scope: 'march', n: 1 })
    const sync = make()
    sync.scopes('notes').set(['march'])
    await sync.pull()
    sync.scopes('notes').set(['december'])
    await sync.pull()
    sync.scopes('notes').set(['march', 'december'])
    const before = transport.calls.length
    await sync.pull()
    const march = transport.calls.slice(before).flatMap((c) => c.streams).find((s) => s.scope === 'march')
    expect(march?.checkpoint).toBeNull()
    expect(ids(await sync.collections.notes.find({}).fetchAsync())).toEqual(['x'])
    await sync.pull()
    expect(transport.calls.at(-1)!.streams.find((s) => s.scope === 'march')?.checkpoint).not.toBeNull()
    await sync.close()
  })

  it('a transport that never answers times out the round and releases the lock', async () => {
    const { tasks, transport } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    const name = uniqueName()
    const hung: Transport = { pull: () => new Promise(() => {}) }
    const stuck = createSync({ name, collections, transport: hung, engine: mingoEngine(), autoStart: false, requestTimeout: 50 })
    await expect(stuck.pull()).rejects.toMatchObject({ name: 'SyncError', code: 'internal', message: 'request timed out' })
    expect(stuck.status.current.error).toEqual({ code: 'internal', message: 'request timed out' })
    const other = createSync({ name, collections, transport, engine: mingoEngine(), autoStart: false })
    await other.pull()
    expect(ids(await other.collections.tasks.find().fetchAsync())).toEqual(['t1'])
    await stuck.close()
    await other.close()
  })

  it('a digest that never answers times out without failing resync', async () => {
    const { tasks, transport } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const hung: Transport = { pull: (req) => transport.pull(req), digest: () => new Promise(() => {}) }
    const sync = createSync({ name: uniqueName(), collections, transport: hung, engine: mingoEngine(), autoStart: false, requestTimeout: 50 })
    await sync.pull()
    await sync.resync('tasks')
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('request timed out'))
    warn.mockRestore()
    await sync.close()
  })

  it('stops its scheduler and signal listener when another tab changes the schema', async () => {
    const { transport, make } = setup()
    const window = { addEventListener: vi.fn(), removeEventListener: vi.fn() }
    vi.stubGlobal('window', window)
    try {
      const unsubscribe = vi.fn()
      const watched: Transport = { pull: (req) => transport.pull(req), onSignal: () => unsubscribe }
      const name = uniqueName()
      const old = make(name, watched)
      await old.ready
      old.start()
      expect(window.addEventListener).toHaveBeenCalled()
      const upgraded = createSync({
        name,
        collections: { ...collections, tasks: defineCollection<Note>({ name: 'tasks', indexes: [{ n: 1 }] }) },
        transport,
        engine: mingoEngine(),
        autoStart: false,
      })
      await upgraded.ready
      expect(old.status.current.error).toMatchObject({ code: 'closed' })
      expect(unsubscribe).toHaveBeenCalled()
      expect(window.removeEventListener).toHaveBeenCalledTimes(window.addEventListener.mock.calls.length)
      await old.close()
      await upgraded.close()
    } finally {
      vi.unstubAllGlobals()
    }
  })

  it('a database that fails to open sets status.error', async () => {
    const spy = vi.spyOn(Dexie.prototype, 'transaction').mockImplementationOnce(() => Promise.reject(new Error('open failed')) as never)
    try {
      const sync = setup().make()
      await expect(sync.ready).rejects.toThrow('open failed')
      expect(sync.status.current.error).toEqual({ code: 'internal', message: 'open failed' })
      await sync.close()
    } finally {
      spy.mockRestore()
    }
  })

  it('takes the initial online status from navigator.onLine', async () => {
    vi.stubGlobal('navigator', { onLine: false })
    try {
      const sync = setup().make()
      expect(sync.status.current.online).toBe(false)
      await sync.close()
    } finally {
      vi.unstubAllGlobals()
    }
  })

  it('rejects an empty scope and non-positive limits with bad_request', async () => {
    const { transport } = setup()
    const sync = setup().make()
    expect(() => sync.scopes('notes').set(['a', ''])).toThrowError(expect.objectContaining({ code: 'bad_request' }))
    expect(sync.scopes('notes').get()).toEqual([])
    await sync.close()
    const base = { name: uniqueName(), collections, transport, engine: mingoEngine(), autoStart: false }
    for (const bad of [{ pullLimit: 0 }, { pullLimit: 1.5 }, { maxStreamsPerRequest: -1 }, { requestTimeout: 0 }]) {
      expect(() => createSync({ ...base, ...bad })).toThrowError(expect.objectContaining({ name: 'SyncError', code: 'bad_request' }))
    }
  })

  it('resync rejects once closed', async () => {
    const sync = setup().make()
    await sync.close()
    await expect(sync.resync('tasks')).rejects.toMatchObject({ code: 'closed' })
  })

  it('start() runs rounds, setting scopes kicks while started, stop() halts them', async () => {
    const { notes, transport, make } = setup()
    notes.put({ _id: 'a', owner: 'u1', scope: 's1', n: 1 })
    const sync = make()
    await sync.ready
    sync.start()
    await expect.poll(() => transport.calls.length).toBe(1)
    sync.scopes('notes').set(['s1'])
    await expect.poll(async () => ids(await sync.collections.notes.find().fetchAsync())).toEqual(['a'])
    sync.stop()
    const calls = transport.calls.length
    sync.scopes('notes').set(['s1', 's2'])
    transport.signal()
    await new Promise((r) => setTimeout(r, 400))
    expect(transport.calls.length).toBe(calls)
    await sync.close()
  })
})

describe('withLock', () => {
  it('uses navigator.locks when present', async () => {
    const request = vi.fn(async (_name: string, fn: () => Promise<unknown>) => fn())
    vi.stubGlobal('navigator', { locks: { request } })
    try {
      expect(await withLock('lock-name', async () => 42)).toBe(42)
      expect(request).toHaveBeenCalledWith('lock-name', expect.any(Function))
    } finally {
      vi.unstubAllGlobals()
    }
  })
})
