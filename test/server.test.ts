import { describe, it, expect, vi } from 'vitest'
import { createSyncServer as rawServer, SyncError as ServerSyncError, type Source } from '../src/server/index'
import { memoryJournal } from '../src/server/index'
import { createSyncServer } from './support/server'
import { memorySource } from '../src/server/memory-source'
import { PROTOCOL, SyncError, type StreamResponse } from '../src/protocol'
import { digestIds } from '../src/digest'
import { inProcessTransport } from './support/in-process-transport'

type Ctx = { user: string | null }
type Note = { _id: string; n: number }

function notes(count: number) {
  const source = memorySource<Ctx, Note>({ visible: () => true })
  for (let i = 0; i < count; i++) source.put({ _id: `n${String(i).padStart(3, '0')}`, n: i })
  return source
}

const identify = (ctx: Ctx) => ctx.user
const u1: Ctx = { user: 'u1' }

describe('createSyncServer', () => {
  const stream = { collection: 'notes', scope: null, checkpoint: null }
  const pullBody = { clientId: 'c', limit: 10, streams: [stream] }
  const pushBody = { clientId: 'c', seq: 1, name: 'x', args: {} }
  const digestBody = { collection: 'notes', scope: null, want: 'total' } as const

  it('a request without v is answered upgrade_required', async () => {
    const source = notes(1)
    const spy = vi.spyOn(source, 'pull')
    const identifyAll = vi.fn(identify)
    const server = rawServer<Ctx>({ identify: identifyAll, sources: { notes: source }, mutations: { x: async () => {} }, journal: memoryJournal() })
    const old = (req: object) => req as never
    for (const v of [undefined, 1, 0, '2', NaN]) {
      await expect(server.pull(u1, old({ ...pullBody, v }))).rejects.toMatchObject({ code: 'upgrade_required' })
      await expect(server.push(u1, old({ ...pushBody, v }))).rejects.toMatchObject({ code: 'upgrade_required' })
      await expect(server.digest(u1, old({ ...digestBody, v }))).rejects.toMatchObject({ code: 'upgrade_required' })
    }
    await expect(server.pull(u1, old(pullBody))).rejects.toBeInstanceOf(SyncError)
    // No work was done for the outdated client: not even the identity check.
    expect(identifyAll).not.toHaveBeenCalled()
    expect(spy).not.toHaveBeenCalled()
    await expect(server.pull(u1, { ...pullBody, v: PROTOCOL })).resolves.toBeDefined()
  })

  it('minApp false is answered upgrade_required for pull, push and digest', async () => {
    const source = notes(1)
    const spy = vi.spyOn(source, 'pull')
    const identifyAll = vi.fn(identify)
    const minApp = vi.fn((app: string | undefined) => app !== undefined && app >= '1.2.0')
    const server = rawServer<Ctx>({ identify: identifyAll, sources: { notes: source }, mutations: { x: async () => {} }, journal: memoryJournal(), minApp })
    const hello = { v: PROTOCOL, app: '1.1.0' }
    await expect(server.pull(u1, { ...pullBody, ...hello })).rejects.toMatchObject({ code: 'upgrade_required' })
    await expect(server.push(u1, { ...pushBody, ...hello })).rejects.toMatchObject({ code: 'upgrade_required' })
    await expect(server.digest(u1, { ...digestBody, ...hello })).rejects.toMatchObject({ code: 'upgrade_required' })
    await expect(server.pull(u1, { ...pullBody, v: PROTOCOL })).rejects.toMatchObject({ code: 'upgrade_required' })
    expect(minApp.mock.calls.map(([app]) => app)).toEqual(['1.1.0', '1.1.0', '1.1.0', undefined])
    expect(identifyAll).not.toHaveBeenCalled()
    expect(spy).not.toHaveBeenCalled()
    const ok = { v: PROTOCOL, app: '1.2.0' }
    await expect(server.pull(u1, { ...pullBody, ...ok })).resolves.toBeDefined()
    await expect(server.push(u1, { ...pushBody, ...ok })).resolves.toEqual({ ok: true })
    await expect(server.digest(u1, { ...digestBody, ...ok })).resolves.toBeDefined()
    // A version newer than this server's own is accepted.
    await expect(server.pull(u1, { ...pullBody, ...ok, v: PROTOCOL + 1 })).resolves.toBeDefined()
  })

  it('re-exports SyncError from the server entry', () => {
    expect(ServerSyncError).toBe(SyncError)
  })

  it('rejects unauthorized and too many streams', async () => {
    const server = createSyncServer<Ctx>({ identify, sources: { notes: notes(1) }, limits: { streams: 2 } })
    const stream = { collection: 'notes', scope: null, checkpoint: null }
    await expect(server.pull({ user: null }, { clientId: 'c', limit: 10, streams: [stream] })).rejects.toMatchObject(
      { code: 'unauthorized' },
    )
    await expect(
      server.pull(u1, { clientId: 'c', limit: 10, streams: [stream, stream, stream] }),
    ).rejects.toMatchObject({ code: 'limit_exceeded' })
    const total = { collection: 'notes', scope: null, want: 'total' } as const
    await expect(server.digest({ user: null }, total)).rejects.toMatchObject({ code: 'unauthorized' })
  })

  it('rejects malformed requests as bad_request before any source call', async () => {
    const source = notes(1)
    const spy = vi.spyOn(source, 'pull')
    const server = createSyncServer<Ctx>({ identify, sources: { notes: source } })
    const bad = (v: unknown) => v as never
    for (const req of [{}, { streams: 'x' }, { streams: [null] }, { streams: [{ collection: 1, scope: null }] }, { streams: [{ collection: 'notes', scope: 3 }] }]) {
      await expect(server.pull(u1, bad({ clientId: 'c', limit: 10, ...req }))).rejects.toMatchObject({ code: 'bad_request' })
    }
    for (const req of [
      {},
      { collection: 'notes', scope: null },
      { collection: 'notes', scope: null, want: 'x' },
      { collection: 'notes', scope: null, want: { ids: [1] } },
      { collection: 'notes', scope: undefined, want: 'total' },
    ]) {
      await expect(server.digest(u1, bad(req))).rejects.toMatchObject({ code: 'bad_request' })
    }
    expect(spy).not.toHaveBeenCalled()
  })

  it('treats an undefined identity as unauthorized', async () => {
    const server = createSyncServer<Ctx>({
      identify: () => undefined as unknown as string | null,
      sources: { notes: notes(1) },
    })
    const stream = { collection: 'notes', scope: null, checkpoint: null }
    await expect(server.pull(u1, { clientId: 'c', limit: 10, streams: [stream] })).rejects.toMatchObject({
      code: 'unauthorized',
    })
    await expect(server.digest(u1, { collection: 'notes', scope: null, want: 'total' })).rejects.toMatchObject({
      code: 'unauthorized',
    })
  })

  it('rejects a limit that is not a positive integer before calling any source', async () => {
    const pull = vi.fn(async () => ({ changes: [], checkpoint: null, hasMore: false }))
    const server = createSyncServer<Ctx>({ identify, sources: { notes: { pull } } })
    const stream = { collection: 'notes', scope: null, checkpoint: null }
    for (const limit of [0, -1, 1.5, Number.NaN, '10' as unknown as number]) {
      await expect(server.pull(u1, { clientId: 'c', limit, streams: [stream] })).rejects.toMatchObject({
        code: 'bad_request',
      })
    }
    expect(pull).not.toHaveBeenCalled()
  })

  it('caps the per-stream limit', async () => {
    const server = createSyncServer<Ctx>({ identify, sources: { notes: notes(10) }, limits: { perStream: 3 } })
    const stream = { collection: 'notes', scope: null, checkpoint: null }
    const capped = await server.pull(u1, { clientId: 'c', limit: 100, streams: [stream] })
    expect(capped.streams[0]!.changes).toHaveLength(3)
    expect(capped.streams[0]!.hasMore).toBe(true)
    expect(capped.ackedThrough).toBe(0)
    const small = await server.pull(u1, { clientId: 'c', limit: 2, streams: [stream] })
    expect(small.streams[0]!.changes).toHaveLength(2)
  })

  it('stops handing out data past perRequest and marks the rest hasMore with the same checkpoint', async () => {
    const sources: Record<string, Source<Ctx>> = {}
    const five: Source<Ctx> = {
      pull: async () => ({
        changes: Array.from({ length: 5 }, (_, i) => ({ id: `d${i}`, deleted: true as const })),
        checkpoint: 'next',
        hasMore: false,
      }),
    }
    for (let i = 0; i < 10; i++) sources[`c${i}`] = five
    const server = createSyncServer<Ctx>({ identify, sources, limits: { perRequest: 30 } })
    const streams = Object.keys(sources).map((collection) => ({ collection, scope: null, checkpoint: `cp-${collection}` }))
    const res = await server.pull(u1, { clientId: 'c', limit: 100, streams })
    // first batch of 8 delivers 40 >= 30, so the 9th and 10th streams get nothing
    for (const s of res.streams.slice(0, 8)) expect(s.changes).toHaveLength(5)
    expect(res.streams.slice(8)).toEqual([
      { changes: [], checkpoint: 'cp-c8', hasMore: true },
      { changes: [], checkpoint: 'cp-c9', hasMore: true },
    ])
  })

  it('an unknown collection fails its own stream only', async () => {
    const server = createSyncServer<Ctx>({ identify, sources: { notes: notes(2) } })
    const res = await server.pull(u1, {
      clientId: 'c',
      limit: 10,
      streams: [
        { collection: 'nope', scope: null, checkpoint: 'cp' },
        { collection: 'notes', scope: null, checkpoint: null },
      ],
    })
    expect(res.streams[0]).toEqual({
      changes: [],
      checkpoint: 'cp',
      hasMore: false,
      error: { code: 'unknown_collection', message: 'unknown collection: nope' },
    })
    expect(res.streams[1].changes.map((c) => c.id)).toEqual(['n000', 'n001'])
    await expect(server.digest(u1, { collection: 'nope', scope: null, want: 'total' })).rejects.toMatchObject({ code: 'unknown_collection' })
    expect((await server.digest(u1, { collection: 'notes', scope: null, want: 'total' })).total.count).toBe(2)
  })

  it('passes one memo object per request to every source call', async () => {
    const memos: unknown[] = []
    const source: Source<Ctx> = {
      async pull(_ctx, req) {
        memos.push(req.memo)
        return { changes: [], checkpoint: null, hasMore: false }
      },
      async *ids(_ctx, req) {
        memos.push(req.memo)
      },
    }
    const server = createSyncServer<Ctx>({ identify, sources: { a: source, b: source } })
    const streams = [
      { collection: 'a', scope: null, checkpoint: null },
      { collection: 'b', scope: null, checkpoint: null },
    ]
    await server.pull(u1, { clientId: 'c', limit: 10, streams })
    await server.pull(u1, { clientId: 'c', limit: 10, streams })
    await server.digest(u1, { collection: 'a', scope: null, want: 'total' })
    expect(memos[0]).toBeTypeOf('object')
    expect(memos[1]).toBe(memos[0])
    expect(memos[2]).not.toBe(memos[0])
    expect(memos[3]).toBe(memos[2])
    expect(memos[4]).toBeTypeOf('object')
    expect(new Set(memos).size).toBe(3)
  })

  it('isolates a failing source to its stream', async () => {
    const broken: Source<Ctx> = {
      pull: async () => {
        throw new SyncError('invalid_scope', 'bad scope')
      },
    }
    const crashing: Source<Ctx> = {
      pull: async () => {
        throw new Error('boom')
      },
    }
    const onError = vi.fn()
    const server = createSyncServer<Ctx>({ identify, sources: { notes: notes(2), broken, crashing }, onError })
    const res = await server.pull(u1, {
      clientId: 'c',
      limit: 10,
      streams: [
        { collection: 'broken', scope: 'x', checkpoint: 7 },
        { collection: 'notes', scope: null, checkpoint: null },
        { collection: 'crashing', scope: null, checkpoint: 'k' },
      ],
    })
    expect(res.streams[0]).toEqual({
      changes: [],
      checkpoint: 7,
      hasMore: false,
      error: { code: 'invalid_scope', message: 'bad scope' },
    } satisfies StreamResponse)
    expect(res.streams[1]!.changes).toHaveLength(2)
    expect(res.streams[2]).toEqual({
      changes: [],
      checkpoint: 'k',
      hasMore: false,
      error: { code: 'internal', message: 'internal error' },
    })
    expect(onError).toHaveBeenCalledTimes(1)
    expect(onError.mock.calls[0]![0]).toMatchObject({ message: 'boom' })
    expect(onError.mock.calls[0]![1]).toEqual({ collection: 'crashing' })
  })

  it('hides a crashing ids() behind internal and reports it to console.error by default', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {})
    const crashing: Source<Ctx> = {
      pull: async () => ({ changes: [], checkpoint: null, hasMore: false }),
      ids: async function* () {
        throw new Error('db down')
      },
    }
    const server = createSyncServer<Ctx>({ identify, sources: { crashing } })
    await expect(server.digest(u1, { collection: 'crashing', scope: null, want: 'total' })).rejects.toMatchObject({
      code: 'internal',
      message: 'internal error',
    })
    expect(error).toHaveBeenCalledWith(expect.objectContaining({ message: 'db down' }))
    error.mockRestore()
  })

  it('digest returns total, buckets and ids of requested buckets only', async () => {
    const source = notes(40)
    const server = createSyncServer<Ctx>({
      identify,
      sources: { notes: source, bare: { pull: source.pull } },
    })
    // The memory source lists each id with its version, the `_n` a pull delivers: here the i-th put, i + 1.
    const all = Array.from({ length: 40 }, (_, i) => ({ id: `n${String(i).padStart(3, '0')}`, n: i + 1 }))
    const expected = digestIds(all)
    const key = { collection: 'notes', scope: null }
    expect(await server.digest(u1, { ...key, want: 'total' })).toEqual({ total: expected.total })
    expect(await server.digest(u1, { ...key, want: 'buckets' })).toEqual(expected)
    const [b1, b2] = Object.keys(expected.buckets)
    const res = await server.digest(u1, { ...key, want: { ids: [b1!, b2!] } })
    expect(res.total).toEqual(expected.total)
    expect(res.buckets).toBeUndefined()
    expect(Object.keys(res.ids!).sort()).toEqual([b1, b2].sort())
    expect(res.ids![b1!]!.length).toBe(expected.buckets[b1!]!.count)
    expect(digestIds(res.ids![b2!]!).total).toEqual(expected.buckets[b2!])
    await expect(server.digest(u1, { collection: 'bare', scope: null, want: 'total' })).rejects.toMatchObject({
      code: 'not_available',
    })
    await expect(server.digest(u1, { collection: 'nope', scope: null, want: 'total' })).rejects.toMatchObject({
      code: 'unknown_collection',
    })
  })

  it('accessChanged() signals the distinct users, nothing for an empty list or without a signal', () => {
    const signal = vi.fn()
    const server = createSyncServer<Ctx>({ identify, sources: {}, signal })
    server.accessChanged(['u1', 'u2', 'u1'])
    server.accessChanged([])
    expect(signal.mock.calls).toEqual([[{ users: ['u1', 'u2'] }]])
    expect(() => createSyncServer<Ctx>({ identify, sources: {} }).accessChanged(['u1'])).not.toThrow()
  })

  it('changed() forwards to options.signal and is a no-op without it', () => {
    const signal = vi.fn()
    createSyncServer<Ctx>({ identify, sources: {}, signal }).changed('notes', ['k1'])
    createSyncServer<Ctx>({ identify, sources: {}, signal }).changed('notes')
    expect(signal.mock.calls).toEqual([[{ collection: 'notes', keys: ['k1'] }], [{ collection: 'notes' }]])
    expect(() => createSyncServer<Ctx>({ identify, sources: {} }).changed('notes')).not.toThrow()
  })
})

describe('inProcessTransport', () => {
  it('pulls and digests through the server, fails on demand and records every call', async () => {
    const server = createSyncServer<Ctx>({ identify, sources: { notes: notes(2) } })
    const t = inProcessTransport(server, u1)
    const req = { clientId: 'c', limit: 10, streams: [{ collection: 'notes', scope: null, checkpoint: null }] }
    t.failAt(2)
    expect((await t.pull(req)).streams[0]!.changes).toHaveLength(2)
    await expect(t.pull(req)).rejects.toThrow('network')
    await t.pull(req)
    t.failAlways(true)
    await expect(t.pull(req)).rejects.toThrow('network')
    t.failAlways(false)
    await t.pull(req)
    expect(t.calls).toHaveLength(5)
    expect((await t.digest!({ collection: 'notes', scope: null, want: 'total' })).total.count).toBe(2)

    const seen: unknown[] = []
    const off = t.onSignal!((s) => seen.push(s))
    t.signal({ collection: 'notes' })
    t.signal()
    off()
    t.signal()
    expect(seen).toEqual([{ collection: 'notes' }, undefined])
  })
})
