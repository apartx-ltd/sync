import { describe, expect, it, vi } from 'vitest'
import Dexie from 'dexie'
import { withLock } from '../src/lock'
import { defineCollection } from '../src/define'
import { createSync } from './support/create-sync'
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
  // A doc's `scope` may list several scopes, comma-separated: it is visible in each of them.
  const notes = memorySource<Ctx, Note>({
    visible: (ctx, scope, doc) => doc.owner === ctx.user && !!scope && (doc.scope ?? '').split(',').includes(scope),
  })
  const tasks = memorySource<Ctx, Note>({ visible: (ctx, _scope, doc) => doc.owner === ctx.user })
  const server = createSyncServer<Ctx>({ identify: (ctx) => ctx.user, sources: { notes, tasks } })
  const transport = inProcessTransport(server, { user: 'u1' })
  const make = (name = uniqueName(), t: Transport = transport) =>
    createSync({ name, collections, transport: t, engine: mingoEngine(), autoStart: false })
  // Several instances (tabs, sessions) on one database, sharing a clock for their leases.
  const clock = { now: Date.UTC(2026, 0, 1) }
  const tab = (name: string) =>
    createSync({ name, collections, transport, engine: mingoEngine(), autoStart: false, now: () => clock.now })
  return { notes, tasks, transport, make, clock, tab }
}

const ids = (docs: { _id: string }[]) => docs.map((d) => d._id).sort()
const LEASE = 15 * 60_000

type Row = { leases?: Record<string, number>; dirty?: boolean; gen: number; checkpoint: unknown }

/** The stream rows of a database, read through a separate connection. */
async function streamRows(name: string): Promise<Record<string, Row>> {
  const db = new Dexie(name)
  await db.open()
  const rows = await db.table('_streams').toArray()
  db.close()
  return Object.fromEntries(rows.map((r) => [r.key, r]))
}

const checkpointOf = (call: { streams: { scope: string | null; checkpoint: unknown }[] } | undefined, scope: string) =>
  call?.streams.find((s) => s.scope === scope)?.checkpoint

describe('createSync', () => {
  it('local queries still answer after upgrade_required', async () => {
    const tasks = memorySource<Ctx, Note>({ visible: (ctx, _scope, doc) => doc.owner === ctx.user })
    let allowed = true
    const server = createSyncServer<Ctx>({ identify: (ctx) => ctx.user, sources: { tasks }, minApp: () => allowed })
    const transport = inProcessTransport(server, { user: 'u1' })
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    const sync = createSync({ name: uniqueName(), collections, transport, engine: mingoEngine(), autoStart: false, app: '1.0.0' })
    await sync.pull()
    expect(sync.status.current.upgrade).toBe(false)
    allowed = false
    tasks.put({ _id: 't2', owner: 'u1', scope: null, n: 2 })
    await expect(sync.pull()).rejects.toMatchObject({ code: 'upgrade_required' })
    expect(sync.status.current).toMatchObject({ upgrade: true, syncing: false, error: { code: 'upgrade_required' } })
    // What was synced before is still read.
    expect(ids(await sync.collections.tasks.find().fetchAsync())).toEqual(['t1'])
    expect(await sync.collections.tasks.findOneAsync({ _id: 't1' })).toMatchObject({ n: 1 })
    await sync.close()
  })

  it('syncs an unscoped collection on pull() and serves it through find()', async () => {
    const { tasks, transport, make } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    tasks.put({ _id: 't2', owner: 'u2', scope: null, n: 2 })
    const sync = make()
    expect(await sync.collections.tasks.find().fetchAsync()).toEqual([])
    await sync.pull()
    expect(transport.calls[0].streams).toEqual([{ collection: 'tasks', scope: null, checkpoint: null }])
    expect(await sync.collections.tasks.find().fetchAsync()).toEqual([{ _id: 't1', owner: 'u1', scope: null, n: 1, _n: 1 }])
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
    expect(await sync.collections.tasks.find().fetchAsync()).toEqual([{ _id: 't1', owner: 'u1', scope: null, n: 10, _n: 3 }])
    await sync.close()
  })

  it('status goes syncing → idle with lastSyncedAt; a failing transport sets status.error and rejects pull()', async () => {
    const { tasks, transport, make } = setup()
    tasks.put({ _id: 't1', owner: 'u1', scope: null, n: 1 })
    const sync = make()
    const seen: StatusValue[] = []
    const unsubscribe = sync.status.subscribe((v) => seen.push(v))
    expect(sync.status.current).toEqual({ online: true, syncing: false, lastSyncedAt: null, error: null, pending: 0, upgrade: false })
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

  it('a backlog too big for one round is no error: the next pull() goes on and then sets lastSyncedAt', async () => {
    let n = 0
    const big: Transport = {
      async pull(req) {
        return {
          ackedThrough: 0,
          streams: req.streams.map(() => {
            n++
            return { changes: [{ id: `t${n}`, doc: { _id: `t${n}`, owner: 'u1', scope: null, n } }], checkpoint: n, hasMore: n < 1200 }
          }),
        }
      },
    }
    const sync = setup().make(uniqueName(), big)
    await sync.pull()
    expect(n).toBe(1000)
    expect(sync.status.current).toMatchObject({ syncing: false, error: null, lastSyncedAt: null })
    await sync.pull()
    expect(n).toBe(1200)
    expect(sync.status.current.lastSyncedAt).not.toBeNull()
    expect(await sync.collections.tasks.find().countAsync()).toBe(1200)
    await sync.close()
  }, 30_000)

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

  it('reactivating an inactive scope that lost a doc meanwhile pulls it again from scratch', async () => {
    const { notes, transport, make } = setup()
    notes.put({ _id: 'x', owner: 'u1', scope: 'march', n: 1 })
    notes.put({ _id: 'y', owner: 'u1', scope: 'march', n: 2 })
    const sync = make()
    sync.scopes('notes').set(['march'])
    await sync.pull()
    sync.scopes('notes').set(['december'])
    notes.put({ _id: 'x', owner: 'u1', scope: 'december', n: 1 })
    await sync.pull()
    notes.remove('x')
    await sync.pull()
    expect(ids(await sync.collections.notes.find({}).fetchAsync())).toEqual(['y'])
    sync.scopes('notes').set(['march', 'december'])
    const before = transport.calls.length
    await sync.pull()
    expect(checkpointOf(transport.calls[before], 'march')).toBeNull()
    expect(ids(await sync.collections.notes.find({}).fetchAsync())).toEqual(['y'])
    await sync.pull()
    expect(checkpointOf(transport.calls.at(-1), 'march')).not.toBeNull()
    await sync.close()
  })

  it('reactivating an inactive scope that lost nothing continues from its checkpoint', async () => {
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
    expect(checkpointOf(transport.calls[before], 'march')).not.toBeNull()
    expect(ids(await sync.collections.notes.find({}).fetchAsync())).toEqual(['x'])
    await sync.close()
  })

  it('a scope released by a closed session holds no ghost in the next session', async () => {
    const { notes, tab } = setup()
    const name = uniqueName()
    notes.put({ _id: 'x', owner: 'u1', scope: 'march', n: 1 })
    const first = tab(name)
    first.scopes('notes').set(['march'])
    await first.pull()
    await first.close()

    const second = tab(name)
    second.scopes('notes').set(['december'])
    notes.put({ _id: 'x', owner: 'u1', scope: 'december', n: 1 })
    await second.pull()
    expect(ids(await second.collections.notes.find({}).fetchAsync())).toEqual(['x'])
    notes.remove('x')
    await second.pull()
    expect(ids(await second.collections.notes.find({}).fetchAsync())).toEqual([])
    await second.close()
  })

  it('a doc deleted on the server leaves at once though an abandoned session still leases its old scope', async () => {
    const { notes, transport, tab } = setup()
    const name = uniqueName()
    notes.put({ _id: 'x', owner: 'u1', scope: 'march', n: 1 })
    const first = tab(name)
    first.scopes('notes').set(['march'])
    await first.pull() // never closed during the test: its lease on march stays until it lapses

    const second = tab(name)
    second.scopes('notes').set(['december'])
    notes.put({ _id: 'x', owner: 'u1', scope: 'december', n: 1 })
    await second.pull()
    notes.remove('x')
    const before = transport.calls.length
    await second.pull()
    // december reports x gone; march, leased by the first session, is pulled as a guest and reports it too.
    expect(ids(await second.collections.notes.find({}).fetchAsync())).toEqual([])
    expect(transport.calls.slice(before).flatMap((c) => c.streams.map((s) => s.scope))).toContain('march')
    const march = (await streamRows(name))['notes|march']
    expect(march.dirty).toBeFalsy()
    expect(Object.keys(march.leases ?? {})).toHaveLength(1) // the guest took no lease

    second.scopes('notes').set(['march', 'december'])
    const next = transport.calls.length
    await second.pull()
    expect(checkpointOf(transport.calls[next], 'march')).not.toBeNull()
    await first.close()
    await second.close()
  })

  it('a scope whose source sends no removals stops pinning docs once the abandoned lease lapses, and then re-syncs fully', async () => {
    const { notes, transport, clock } = setup()
    // march's source journals no removals: a guest pull cannot settle the doubt.
    const silent: Transport = {
      ...transport,
      pull: async (req) => {
        const response = await transport.pull(req)
        const streams = response.streams.map((s, i) =>
          req.streams[i].scope === 'march' ? { ...s, changes: s.changes.filter((c) => 'doc' in c) } : s,
        )
        return { ...response, streams }
      },
    }
    const tab = (name: string) => createSync({ name, collections, transport: silent, engine: mingoEngine(), autoStart: false, now: () => clock.now })
    const name = uniqueName()
    notes.put({ _id: 'x', owner: 'u1', scope: 'march', n: 1 })
    const first = tab(name)
    first.scopes('notes').set(['march'])
    await first.pull() // never closed during the test: its lease on march stays until it lapses

    const second = tab(name)
    second.scopes('notes').set(['december'])
    notes.put({ _id: 'x', owner: 'u1', scope: 'december', n: 1 })
    await second.pull()
    notes.remove('x')
    await second.pull()
    // march may still be shown by the first session: x is kept, in doubt, and march is checked once.
    expect(ids(await second.collections.notes.find({}).fetchAsync())).toEqual(['x'])
    const checked = transport.calls.length
    await second.pull()
    expect(transport.calls.slice(checked).flatMap((c) => c.streams.map((s) => s.scope))).not.toContain('march')
    clock.now += LEASE + 1
    await second.pull()
    expect(ids(await second.collections.notes.find({}).fetchAsync())).toEqual([])
    expect((await streamRows(name))['notes|march'].dirty).toBe(true)

    second.scopes('notes').set(['march', 'december'])
    const before = transport.calls.length
    await second.pull()
    expect(checkpointOf(transport.calls[before], 'march')).toBeNull()
    expect((await streamRows(name))['notes|march'].dirty).toBeFalsy()
    await first.close()
    await second.close()
  })

  it('a scope dropped in one tab keeps pinning docs while another tab still syncs it', async () => {
    const { notes, transport, tab } = setup()
    const name = uniqueName()
    notes.put({ _id: 'x', owner: 'u1', scope: 'march', n: 1 })
    notes.put({ _id: 'y', owner: 'u1', scope: 'march', n: 2 })
    const a = tab(name)
    const b = tab(name)
    a.scopes('notes').set(['march'])
    await a.pull()
    b.scopes('notes').set(['march', 'december'])
    await b.pull()
    const { gen } = (await streamRows(name))['notes|march']

    b.scopes('notes').set(['december'])
    notes.put({ _id: 'x', owner: 'u1', scope: 'december', n: 1 })
    await b.pull()
    notes.remove('x')
    await b.pull()
    expect(ids(await a.collections.notes.find({ scope: 'march' }).fetchAsync())).toEqual(['y'])
    // B pulls march, which A leases, as a guest: it reports x gone in the same round.
    expect(ids(await b.collections.notes.find({}).fetchAsync())).toEqual(['y'])

    const before = transport.calls.length
    await a.pull()
    expect(checkpointOf(transport.calls[before], 'march')).not.toBeNull()
    expect((await streamRows(name))['notes|march'].gen).toBe(gen)
    expect(ids(await a.collections.notes.find({}).fetchAsync())).toEqual(['y'])
    expect(ids(await a.collections.notes.find({ scope: 'march' }).fetchAsync())).toEqual(['y'])
    await a.close()
    await b.close()
  })

  it('a later upsert by the live stream clears the doubt, so the doc survives that stream lapsing', async () => {
    const { notes, transport, tab } = setup()
    const name = uniqueName()
    notes.put({ _id: 'x', owner: 'u1', scope: 'march,december', n: 1 })
    const a = tab(name)
    const b = tab(name)
    a.scopes('notes').set(['march'])
    await a.pull()
    b.scopes('notes').set(['december'])
    await b.pull()
    const { gen } = (await streamRows(name))['notes|march']

    notes.put({ _id: 'x', owner: 'u1', scope: 'march', n: 2 }) // moved out of december into march only
    await b.pull() // december drops x; march (live in A) keeps it, in doubt
    await a.pull() // march delivers x again: the doubt is gone
    await a.close()
    await b.pull()
    expect(await b.collections.notes.find({}).fetchAsync()).toEqual([{ _id: 'x', owner: 'u1', scope: 'march', n: 2, _n: 2 }])
    const march = (await streamRows(name))['notes|march']
    expect(march.dirty).toBeFalsy()
    expect(march.gen).toBe(gen)

    b.scopes('notes').set(['march', 'december'])
    const before = transport.calls.length
    await b.pull()
    expect(checkpointOf(transport.calls[before], 'march')).not.toBeNull()
    await b.close()
  })

  it('stamps the lease before the request, even when the transport rejects', async () => {
    const { transport, clock, tab } = setup()
    const name = uniqueName()
    const sync = tab(name)
    sync.scopes('notes').set(['march'])
    transport.failAlways(true)
    await expect(sync.pull()).rejects.toThrow('network')
    const rows = await streamRows(name)
    expect(Object.values(rows['notes|march'].leases ?? {})).toEqual([clock.now])
    expect(Object.values(rows['tasks|'].leases ?? {})).toEqual([clock.now])
    await sync.close()
    expect((await streamRows(name))['notes|march'].leases).toEqual({})
  })

  it('rejects a scope lease that is not positive or not longer than both the poll interval and the backoff cap', async () => {
    const { transport } = setup()
    const base = { name: uniqueName(), collections, transport, engine: mingoEngine(), autoStart: false }
    for (const bad of [{ scopeLease: 0 }, { scopeLease: -5 }, { scopeLease: 60_000 }, { scopeLease: 300_000 }, { pollInterval: 1_000, scopeLease: 500 }]) {
      expect(() => createSync({ ...base, ...bad })).toThrowError(expect.objectContaining({ name: 'SyncError', code: 'bad_request' }))
    }
    expect(() => createSync({ ...base, pollInterval: 1_200_000 })).toThrowError(
      'scopeLease (900000 ms) must be greater than 1200000 ms, the larger of pollInterval (1200000 ms) and the retry backoff cap (300000 ms): set scopeLease',
    )
    expect(() => createSync({ ...base, scopeLease: 200_000 })).toThrowError(/scopeLease \(200000 ms\) must be greater than 300000 ms.*set scopeLease/)
    await createSync({ ...base, scopeLease: 300_001 }).close()
  })

  it('a doc moved between two scopes of one tab stays when the tab then drops the scope it left', async () => {
    const { notes, transport, make } = setup()
    const name = uniqueName()
    notes.put({ _id: 'x', owner: 'u1', scope: 'march', n: 1 })
    const sync = make(name)
    sync.scopes('notes').set(['march', 'december'])
    await sync.pull()
    notes.put({ _id: 'x', owner: 'u1', scope: 'december', n: 1 })
    await sync.pull() // december upserts x, march reports it gone: december is this tab's own, no doubt
    sync.scopes('notes').set(['march'])
    await sync.pull()
    expect(ids(await sync.collections.notes.find({}).fetchAsync())).toEqual(['x'])
    expect((await streamRows(name))['notes|december'].dirty).toBeFalsy()
    sync.scopes('notes').set(['march', 'december'])
    const before = transport.calls.length
    await sync.pull()
    expect(checkpointOf(transport.calls[before], 'december')).not.toBeNull()
    await sync.close()
  })

  it('the same move seen across two rounds leaves no doubt on the scope this tab keeps', async () => {
    const { notes, transport, make } = setup()
    const name = uniqueName()
    notes.put({ _id: 'x', owner: 'u1', scope: 'march,december', n: 1 })
    const sync = make(name)
    sync.scopes('notes').set(['march', 'december'])
    await sync.pull() // round 1: both scopes hold x
    notes.put({ _id: 'x', owner: 'u1', scope: 'december', n: 2 })
    await sync.pull() // round 2: march reports x gone, december's claim dates from round 1
    sync.scopes('notes').set(['march'])
    await sync.pull()
    expect(await sync.collections.notes.find({}).fetchAsync()).toEqual([{ _id: 'x', owner: 'u1', scope: 'december', n: 2, _n: 2 }])
    expect((await streamRows(name))['notes|december'].dirty).toBeFalsy()
    sync.scopes('notes').set(['march', 'december'])
    const before = transport.calls.length
    await sync.pull()
    expect(checkpointOf(transport.calls[before], 'december')).not.toBeNull()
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

  // Worker mode: checks that the scheduler listens on this thread's `window`; in a worker it listens on the
  // worker's own global, which the in-process worker shares only by accident, and `start()` lands one message later.
  it.skipIf(process.env.SYNC_WORKER === '1')('stops its scheduler and signal listener when another tab changes the schema', async () => {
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
