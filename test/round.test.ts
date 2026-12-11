import { describe, expect, it } from 'vitest'
import type Dexie from 'dexie'
import { defineCollection } from '../src/define'
import { openDatabase } from '../src/db'
import { SyncError, type PullRequest, type PullResponse, type StreamKey, type Transport } from '../src/protocol'
import { readStreams } from '../src/replication/store'
import { runRound, type RoundContext } from '../src/replication/round'
import { createSyncServer } from '../src/server/index'
import { memorySource } from '../src/server/memory-source'
import { inProcessTransport } from './support/in-process-transport'

type Note = { _id: string; owner: string; scope: string | null; n: number }
type Ctx = { user: string }

let counter = 0
const defs = [defineCollection({ name: 'notes', scope: true }), defineCollection({ name: 'tasks' })]
const SCOPES = ['s1', 's2', 's3', 's4', 's5']

function setup(options: { limit?: number; maxStreamsPerRequest?: number } = {}) {
  const notes = memorySource<Ctx, Note>({
    visible(ctx, scope, doc) {
      if (scope === null || !SCOPES.includes(scope)) throw new SyncError('invalid_scope', `bad scope ${scope}`)
      return doc.owner === ctx.user && doc.scope === scope
    },
  })
  const tasks = memorySource<Ctx, Note>({ visible: (ctx, _scope, doc) => doc.owner === ctx.user })
  const server = createSyncServer<Ctx>({ identify: (ctx) => ctx.user, sources: { notes, tasks } })
  const transport = inProcessTransport(server, { user: 'u1' })
  let closed = false
  const make = async () => {
    const db = await openDatabase(`round-${++counter}-${Math.random().toString(36).slice(2)}`, defs)
    const ctx: RoundContext = {
      db,
      defs,
      transport,
      clientId: 'c1',
      tabId: 't1',
      now: () => Date.now(),
      scopeLease: 900_000,
      limit: options.limit ?? 2,
      maxStreamsPerRequest: options.maxStreamsPerRequest ?? 100,
      isClosed: () => closed,
    }
    return ctx
  }
  return { notes, tasks, transport, make, close: () => (closed = true) }
}

const key = (scope: string): StreamKey => ({ collection: 'notes', scope })
const ids = async (db: Dexie, name = 'notes') => (await db.table(name).toArray()).map((d) => d._id).sort()

describe('runRound', () => {
  it('pulls every active stream in one request and pages until hasMore is false', async () => {
    const { notes, transport, make } = setup({ limit: 2 })
    for (let i = 0; i < 5; i++) notes.put({ _id: `a${i}`, owner: 'u1', scope: 's1', n: i })
    notes.put({ _id: 'b0', owner: 'u1', scope: 's2', n: 0 })
    const ctx = await make()
    const keys = [key('s1'), key('s2'), key('s3')]
    const result = await runRound(ctx, keys)
    expect(result.errors).toEqual([])
    expect(transport.calls[0].streams.length).toBe(3)
    expect(transport.calls[0]).toMatchObject({ clientId: 'c1', limit: 2 })
    expect(transport.calls.map((c) => c.streams.map((s) => s.scope))).toEqual([['s1', 's2', 's3'], ['s1'], ['s1']])
    expect(await ids(ctx.db)).toEqual(['a0', 'a1', 'a2', 'a3', 'a4', 'b0'])
  })

  it('splits into several requests above maxStreamsPerRequest', async () => {
    const { notes, transport, make } = setup({ limit: 10, maxStreamsPerRequest: 2 })
    for (const s of SCOPES) notes.put({ _id: s, owner: 'u1', scope: s, n: 0 })
    const ctx = await make()
    await runRound(ctx, SCOPES.map(key))
    expect(transport.calls.map((c) => c.streams.length)).toEqual([2, 2, 1])
    expect(await ids(ctx.db)).toEqual(SCOPES)
  })

  it('keeps page 1 and its checkpoint when the transport fails on page 2; the next round resumes', async () => {
    const { notes, transport, make } = setup({ limit: 2 })
    for (let i = 0; i < 5; i++) notes.put({ _id: `a${i}`, owner: 'u1', scope: 's1', n: i })
    const ctx = await make()
    transport.failAt(2)
    await expect(runRound(ctx, [key('s1')])).rejects.toThrow('network')
    expect(await ids(ctx.db)).toEqual(['a0', 'a1'])
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(state.checkpoint).not.toBeNull()

    await runRound(ctx, [key('s1')])
    expect(transport.calls[2].streams[0].checkpoint).toEqual(state.checkpoint)
    expect(await ids(ctx.db)).toEqual(['a0', 'a1', 'a2', 'a3', 'a4'])
  })

  it('two concurrent rounds do not regress checkpoints or duplicate docs', async () => {
    const { notes, transport, make } = setup({ limit: 2 })
    for (let i = 0; i < 5; i++) notes.put({ _id: `a${i}`, owner: 'u1', scope: 's1', n: i })
    const ctx = await make()
    const keys = [key('s1')]
    await Promise.all([runRound(ctx, keys), runRound(ctx, keys)])
    expect(await ids(ctx.db)).toEqual(['a0', 'a1', 'a2', 'a3', 'a4'])
    // The second round starts after the first finished, from its final checkpoint.
    expect(transport.calls.length).toBe(4)
    const checkpoints = transport.calls.map((c) => c.streams[0].checkpoint as number | null)
    expect(checkpoints[3]).toBe(5)
    const [state] = await readStreams(ctx.db, keys)
    expect(state.checkpoint).toBe(5)
  })

  it('writes nothing after isClosed() turns true mid-round', async () => {
    const { notes, transport, make, close } = setup({ limit: 2 })
    for (let i = 0; i < 5; i++) notes.put({ _id: `a${i}`, owner: 'u1', scope: 's1', n: i })
    const ctx = await make()
    const pull = transport.pull.bind(transport)
    ctx.transport = { pull: async (req) => (close(), pull(req)) }
    expect(await runRound(ctx, [key('s1')])).toEqual({ errors: [] })
    expect(await ids(ctx.db)).toEqual([])
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(state.checkpoint).toBeNull()
    expect(transport.calls.length).toBe(1)
  })

  it('reports a per-stream error and still applies the other streams', async () => {
    const { notes, tasks, make } = setup({ limit: 10 })
    notes.put({ _id: 'a', owner: 'u1', scope: 's1', n: 0 })
    tasks.put({ _id: 't', owner: 'u1', scope: null, n: 0 })
    const ctx = await make()
    const bad = key('nope')
    const result = await runRound(ctx, [bad, key('s1'), { collection: 'tasks', scope: null }])
    expect(result.errors).toEqual([{ key: bad, code: 'invalid_scope', message: 'bad scope nope' }])
    expect(await ids(ctx.db)).toEqual(['a'])
    expect(await ids(ctx.db, 'tasks')).toEqual(['t'])
  })

  it('puts streams that received no data in the previous page first', async () => {
    const { make } = setup()
    const ctx = await make()
    const calls: PullRequest[] = []
    ctx.transport = {
      async pull(req): Promise<PullResponse> {
        calls.push(req)
        const page = calls.length
        return {
          ackedThrough: 0,
          streams: req.streams.map((s) => {
            if (page > 1) return { changes: [], checkpoint: page, hasMore: false }
            if (s.scope === 's1') return { changes: [{ id: 'x', doc: { _id: 'x' } }], checkpoint: 1, hasMore: true }
            return { changes: [], checkpoint: 1, hasMore: true }
          }),
        }
      },
    } satisfies Transport
    await runRound(ctx, [key('s1'), key('s2'), key('s3')])
    expect(calls[1].streams.map((s) => s.scope)).toEqual(['s2', 's3', 's1'])
  })

  it('gives up after 1000 requests when the server repeats the same page and checkpoint', async () => {
    const { make } = setup()
    const ctx = await make()
    let n = 0
    ctx.transport = {
      pull: async (req) => {
        n++
        return { ackedThrough: 0, streams: req.streams.map(() => ({ changes: [{ id: 'x', doc: { _id: 'x' } }], checkpoint: 1, hasMore: true })) }
      },
    }
    await expect(runRound(ctx, [key('s1')])).rejects.toMatchObject({ code: 'bad_request', message: 'pull round did not converge' })
    expect(n).toBe(1000)
  })

  it('gives up after 1000 requests in one round that brought nothing and moved no checkpoint', async () => {
    const { make } = setup()
    const ctx = await make()
    let n = 0
    ctx.transport = {
      pull: async (req) => {
        n++
        return { ackedThrough: 0, streams: req.streams.map(() => ({ changes: [], checkpoint: 7, hasMore: true })) }
      },
    }
    await expect(runRound(ctx, [key('s1')])).rejects.toMatchObject({ code: 'bad_request', message: 'pull round did not converge' })
    expect(n).toBe(1000)
  })

  it('stops quietly after 1000 requests that brought docs, keeps them and reports more', async () => {
    const { make } = setup()
    const ctx = await make()
    let n = 0
    ctx.transport = {
      pull: async (req) => ({
        ackedThrough: 0,
        streams: req.streams.map(() => {
          n++
          return { changes: [{ id: `d${n}`, doc: { _id: `d${n}` } }], checkpoint: n, hasMore: true }
        }),
      }),
    }
    const result = await runRound(ctx, [key('s1')])
    expect(result).toMatchObject({ errors: [], more: true })
    expect(n).toBe(1000)
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(state.checkpoint).toBe(1000)
  })
})
