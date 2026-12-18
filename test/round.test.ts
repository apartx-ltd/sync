import { describe, expect, it, vi } from 'vitest'
import type Dexie from 'dexie'
import { defineCollection } from '../src/define'
import { openDatabase } from '../src/db'
import { SyncError, type PullRequest, type PullResponse, type StreamKey, type Transport } from '../src/protocol'
import { claimStreams, readStreams } from '../src/replication/store'
import { runRound, type RoundContext } from '../src/replication/round'
import { createSyncServer } from './support/server'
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
      // A doc's `scope` may list several scopes, comma-separated: it is visible in each of them.
      return doc.owner === ctx.user && (doc.scope ?? '').split(',').includes(scope)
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
    const calls: Omit<PullRequest, 'v' | 'app'>[] = []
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

  describe('guest pulls of streams another tab leases', () => {
    const s1 = key('s1')
    const s2 = key('s2')
    const T = Date.UTC(2026, 0, 1)

    /** `a` (and `extra` docs) held by s1, which this tab syncs, and s2, which the tab `other` leases. */
    async function shared(options: { limit?: number; extra?: Note[] } = {}) {
      const env = setup({ limit: options.limit ?? 10 })
      env.notes.put({ _id: 'a', owner: 'u1', scope: 's1,s2', n: 1 })
      for (const d of options.extra ?? []) env.notes.put(d)
      const ctx = await env.make()
      ctx.now = () => T
      await runRound({ ...ctx, tabId: 'other' }, [s2])
      await runRound(ctx, [s1])
      /** Streams requested since the setup, or since `mark()`. */
      let mark = env.transport.calls.length
      const pulledStreams = () => env.transport.calls.slice(mark).flatMap((c) => c.streams)
      const pulledScopes = () => pulledStreams().map((s) => s.scope)
      return { ...env, ctx, pulledStreams, pulledScopes, mark: () => (mark = env.transport.calls.length) }
    }

    it('a doc gone from an own stream and from a stream another tab leases leaves in the same round', async () => {
      const { notes, ctx, pulledStreams } = await shared()
      const [{ checkpoint }] = await readStreams(ctx.db, [s2])
      notes.remove('a')
      expect(await runRound(ctx, [s1])).toEqual({ errors: [] })
      expect(await ids(ctx.db)).not.toContain('a')
      expect(pulledStreams()).toContainEqual({ collection: 'notes', scope: 's2', checkpoint })
      expect((await readStreams(ctx.db, [s2]))[0].leases).toEqual({ other: T })
    })

    it('a doc that moved into the other stream stays, its doubt lifted', async () => {
      const { notes, ctx } = await shared()
      notes.put({ _id: 'a', owner: 'u1', scope: 's2', n: 2 })
      await runRound(ctx, [s1])
      expect(await ctx.db.table('notes').get('a')).toEqual({ _id: 'a', owner: 'u1', scope: 's2', n: 2, _n: 2 })
      expect((await ctx.db.table('_members').get(['notes', 's2', 'a'])).doubt).toBeUndefined()
      expect((await readStreams(ctx.db, [s2]))[0]).toMatchObject({ doubtsChecked: true, leases: { other: T } })
    })

    it('a checked stream is not pulled again until a new doubt', async () => {
      const { notes, ctx, pulledScopes, mark } = await shared({ extra: [{ _id: 'b', owner: 'u1', scope: 's1,s2', n: 1 }] })
      notes.put({ _id: 'a', owner: 'u1', scope: 's2', n: 2 })
      await runRound(ctx, [s1])
      expect(pulledScopes()).toContain('s2')
      mark()
      await runRound(ctx, [s1])
      expect(pulledScopes()).toEqual(['s1'])
      notes.put({ _id: 'b', owner: 'u1', scope: 's2', n: 2 })
      mark()
      await runRound(ctx, [s1])
      expect(pulledScopes()).toEqual(['s1', 's2'])
    })

    it('a guest stream that answers an error leaves no round error and is tried again next round', async () => {
      const { notes, ctx, transport, pulledScopes, mark } = await shared()
      notes.remove('a')
      ctx.transport = {
        pull: async (req) => {
          const response = await transport.pull(req)
          return { ...response, streams: response.streams.map((s, i) => (req.streams[i].scope === 's2' ? { ...s, changes: [], error: { code: 'internal', message: 'boom' } } : s)) }
        },
      }
      expect(await runRound(ctx, [s1])).toEqual({ errors: [] })
      expect(pulledScopes()).toEqual(['s1', 's2'])
      expect(await ids(ctx.db)).toEqual(['a']) // still in doubt
      expect((await readStreams(ctx.db, [s2]))[0].doubtsChecked).toBeUndefined()

      // A guest pull that throws (or times out) does not reject the round either.
      ctx.transport = {
        pull: async (req) => {
          const response = await transport.pull(req)
          if (req.streams.some((s) => s.scope === 's2')) throw new Error('network')
          return response
        },
      }
      mark()
      expect(await runRound(ctx, [s1])).toEqual({ errors: [] })
      expect(pulledScopes()).toEqual(['s1', 's2'])
      expect((await readStreams(ctx.db, [s2]))[0].doubtsChecked).toBeUndefined()

      ctx.transport = transport
      mark()
      await runRound(ctx, [s1])
      expect(pulledScopes()).toEqual(['s1', 's2'])
      expect(await ids(ctx.db)).toEqual([])
    })

    it('25 doubted streams: 20 are pulled this round, 5 the next', async () => {
      const { make } = setup()
      const ctx = await make()
      ctx.now = () => T
      const guests = Array.from({ length: 25 }, (_, i) => key(`g${i}`))
      await claimStreams(ctx.db, guests, 'other', { now: T, lease: ctx.scopeLease })
      for (const [i, g] of guests.entries()) await ctx.db.table('_streams').update(`notes|${g.scope}`, { doubts: true, lastPulledAt: 100 - i, checkpoint: i })
      const calls: Omit<PullRequest, 'v' | 'app'>[] = []
      ctx.transport = {
        pull: async (req) => {
          calls.push(req)
          return { ackedThrough: 0, streams: req.streams.map((s) => ({ changes: [], checkpoint: s.checkpoint, hasMore: false })) }
        },
      }
      await runRound(ctx, [s1])
      const pulled = calls.flatMap((c) => c.streams.map((s) => s.scope)).filter((s) => s !== 's1')
      expect(pulled).toEqual(guests.slice(5).reverse().map((g) => g.scope))
      calls.length = 0
      await runRound(ctx, [s1])
      const next = calls.flatMap((c) => c.streams.map((s) => s.scope)).filter((s) => s !== 's1')
      expect(next).toEqual(guests.slice(0, 5).reverse().map((g) => g.scope))
      calls.length = 0
      await runRound(ctx, [s1])
      expect(calls.flatMap((c) => c.streams.map((s) => s.scope))).toEqual(['s1'])
    })

    it('guests have their own budget of 50 requests; a guest not drained within it goes on next round, unchecked', async () => {
      const { make } = setup()
      const ctx = await make()
      ctx.now = () => T
      await claimStreams(ctx.db, [s2], 'other', { now: T, lease: ctx.scopeLease })
      await ctx.db.table('_streams').update('notes|s2', { doubts: true, lastPulledAt: 1, checkpoint: 0 })
      let own = 0
      let guest = 0
      const guestCheckpoints: unknown[] = []
      ctx.transport = {
        pull: async (req) => ({
          ackedThrough: 0,
          streams: req.streams.map((s) => {
            if (s.scope === 's1') {
              // 990 requests of the own budget of 1000: a shared budget would leave the guest 10
              own++
              return { changes: [{ id: `o${own}`, doc: { _id: `o${own}` } }], checkpoint: own, hasMore: own % 1000 < 990 }
            }
            guest++
            guestCheckpoints.push(s.checkpoint)
            return { changes: [{ id: `g${guest}`, doc: { _id: `g${guest}` } }], checkpoint: (s.checkpoint as number) + 1, hasMore: true }
          }),
        }),
      }
      expect(await runRound(ctx, [s1])).toEqual({ errors: [] })
      expect(own).toBe(990)
      expect(guest).toBe(50)
      const [state] = await readStreams(ctx.db, [s2])
      expect(state).toMatchObject({ checkpoint: 50, doubts: true })
      expect(state.doubtsChecked).toBeUndefined()
      // The next round goes on from the stored checkpoint, with a fresh budget.
      own = 1000
      guestCheckpoints.length = 0
      await runRound(ctx, [s1])
      expect(guestCheckpoints[0]).toBe(50)
      expect(guest).toBe(100)
    })

    it('a failing guest is warned about once per stream and kind, again after it drained', async () => {
      const { notes, ctx, transport } = await shared()
      notes.remove('a')
      const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
      try {
        let mode: 'error' | 'throw' | 'ok' = 'error'
        ctx.transport = {
          pull: async (req) => {
            const guest = req.streams.some((s) => s.scope === 's2')
            if (guest && mode === 'throw') throw new Error('network')
            const response = await transport.pull(req)
            if (!guest || mode !== 'error') return response
            return { ...response, streams: response.streams.map((s) => ({ ...s, changes: [], error: { code: 'internal', message: 'boom' } })) }
          },
        }
        await runRound(ctx, [s1])
        await runRound(ctx, [s1])
        expect(warn.mock.calls).toEqual([['@apartx/sync: guest pull of "notes|s2" failed: boom']])
        mode = 'throw'
        await runRound(ctx, [s1])
        await runRound(ctx, [s1])
        expect(warn.mock.calls.slice(1)).toEqual([['@apartx/sync: guest pull of "notes|s2" failed: network']])
        // Drained once: the next failure of the stream is warned about again.
        mode = 'ok'
        notes.put({ _id: 'b', owner: 'u1', scope: 's1,s2', n: 1 })
        await runRound(ctx, [s1])
        expect(await ids(ctx.db)).toEqual(['b'])
        mode = 'error'
        notes.remove('b')
        await runRound(ctx, [s1])
        expect(warn.mock.calls.slice(2)).toEqual([['@apartx/sync: guest pull of "notes|s2" failed: boom']])
      } finally {
        warn.mockRestore()
      }
    })

    it('doubted streams of a collection without a definition take no guest slot', async () => {
      const { make } = setup()
      const ctx = await make()
      ctx.now = () => T
      ctx.defs = defs.filter((d) => d.name === 'notes') // the tasks table outlives its definition
      const orphans = Array.from({ length: 20 }, (_, i): StreamKey => ({ collection: 'tasks', scope: `o${i}` }))
      await claimStreams(ctx.db, [...orphans, s2], 'other', { now: T, lease: ctx.scopeLease })
      for (const o of orphans) await ctx.db.table('_streams').update(`tasks|${o.scope}`, { doubts: true, lastPulledAt: 1 })
      await ctx.db.table('_streams').update('notes|s2', { doubts: true, lastPulledAt: 2 })
      const calls: Omit<PullRequest, 'v' | 'app'>[] = []
      ctx.transport = {
        pull: async (req) => {
          calls.push(req)
          return { ackedThrough: 0, streams: req.streams.map((s) => ({ changes: [], checkpoint: s.checkpoint, hasMore: false })) }
        },
      }
      await runRound(ctx, [s1])
      expect(calls.flatMap((c) => c.streams.map((s) => `${s.collection}|${s.scope}`))).toEqual(['notes|s1', 'notes|s2'])
      expect((await readStreams(ctx.db, [s2]))[0].doubtsChecked).toBe(true)
    })

    it('a round closed after its guests drained writes no doubtsChecked', async () => {
      const { notes, ctx, pulledScopes, close } = await shared()
      notes.remove('a')
      // Close once the guest page of s2 is written (its membership of a goes), before it is marked checked.
      ctx.db.table('_members').hook('deleting', (pk) => {
        if ((pk as string[])[1] === 's2') close()
      })
      expect(await runRound(ctx, [s1])).toEqual({ errors: [] })
      expect(pulledScopes()).toEqual(['s1', 's2'])
      expect(await ids(ctx.db)).toEqual([]) // the guest page was applied
      expect((await readStreams(ctx.db, [s2]))[0].doubtsChecked).toBeUndefined()
    })

    it('a guest stream answered with a reset is pulled from null and swept', async () => {
      const { notes, ctx, transport, pulledStreams } = await shared({ extra: [{ _id: 'z', owner: 'u1', scope: 's2', n: 1 }] })
      expect(await ids(ctx.db)).toEqual(['a', 'z'])
      notes.put({ _id: 'a', owner: 'u1', scope: 's2', n: 2 })
      notes.removeSilently('z')
      let resetSent = false
      ctx.transport = {
        pull: async (req) => {
          const response = await transport.pull(req)
          return {
            ...response,
            streams: response.streams.map((s, i) => {
              if (req.streams[i].scope !== 's2' || resetSent) return s
              resetSent = true
              return { changes: [], checkpoint: null, hasMore: true, reset: true }
            }),
          }
        },
      }
      await runRound(ctx, [s1])
      const s2Checkpoints = pulledStreams().filter((s) => s.scope === 's2').map((s) => s.checkpoint)
      expect(s2Checkpoints).toHaveLength(2)
      expect(s2Checkpoints[0]).not.toBeNull()
      expect(s2Checkpoints[1]).toBeNull()
      expect(await ids(ctx.db)).toEqual(['a'])
      expect((await readStreams(ctx.db, [s2]))[0]).toMatchObject({ gen: 1, sweepPending: false, doubtsChecked: true, leases: { other: T } })
    })

    it('guests are skipped when the round stopped early (closed, or more: true)', async () => {
      const { notes, ctx, transport, pulledScopes, mark, close } = await shared()
      notes.remove('a')
      let n = 0
      ctx.transport = {
        pull: async (req) => ({
          ackedThrough: 0,
          streams: req.streams.map((s) => {
            if (s.scope !== 's1') return { changes: [], checkpoint: s.checkpoint, hasMore: false }
            n++
            if (n === 1) return { changes: [{ id: 'a', deleted: true }], checkpoint: 'x', hasMore: true }
            return { changes: [{ id: `d${n}`, doc: { _id: `d${n}` } }], checkpoint: n, hasMore: true }
          }),
        }),
      }
      expect(await runRound(ctx, [s1])).toMatchObject({ more: true })
      expect(n).toBe(1000)
      expect(await ids(ctx.db)).toContain('a') // in doubt, s2 not pulled
      expect((await readStreams(ctx.db, [s2]))[0].doubts).toBe(true)

      ctx.transport = { pull: async (req) => (close(), transport.pull(req)) }
      mark()
      expect(await runRound(ctx, [s1])).toEqual({ errors: [] })
      expect(pulledScopes()).toEqual(['s1'])
    })
  })
})
