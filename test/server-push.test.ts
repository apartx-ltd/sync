import { describe, it, expect, vi } from 'vitest'
import { memoryJournal, type Journal, type Source, type SyncServerOptions } from '../src/server/index'
import { createSyncServer, type Bare } from './support/server'
import { memorySource } from '../src/server/memory-source'
import { SyncError, SyncRejected, type PushRequest } from '../src/protocol'
import { inProcessTransport } from './support/in-process-transport'

type Ctx = { user: string | null }
type Note = { _id: string; n: number }

const identify = (ctx: Ctx) => ctx.user
const u1: Ctx = { user: 'u1' }
const u2: Ctx = { user: 'u2' }

function setup(extra: Partial<SyncServerOptions<Ctx>> = {}) {
  const calls: { ctx: Ctx; args: unknown }[] = []
  const add = vi.fn(async (ctx: Ctx, args: unknown) => {
    calls.push({ ctx, args })
  })
  const journal = memoryJournal()
  const server = createSyncServer<Ctx>({
    identify,
    sources: { notes: memorySource<Ctx, Note>({ visible: () => true }) },
    mutations: { add },
    journal,
    onError: () => {},
    ...extra,
  })
  return { server, add, calls, journal }
}

const req = (seq: number, more: Partial<PushRequest> = {}): Bare<PushRequest> => ({
  clientId: 'c1',
  seq,
  name: 'add',
  args: { title: 'a' },
  ...more,
})

const acked = async (server: ReturnType<typeof setup>['server'], ctx: Ctx = u1, clientId = 'c1') =>
  (await server.pull(ctx, { clientId, limit: 10, streams: [] })).ackedThrough

function deferred() {
  let resolve!: () => void
  const promise = new Promise<void>((r) => (resolve = r))
  return { promise, resolve }
}

describe('server.push', () => {
  it('requires a journal when mutations are given', () => {
    expect(() =>
      createSyncServer<Ctx>({ identify, sources: {}, mutations: { add: async () => {} } }),
    ).toThrow(/journal/)
  })

  it('rejects an unauthenticated caller before touching the journal', async () => {
    const { server, add, journal } = setup()
    const begin = vi.spyOn(journal, 'begin')
    await expect(server.push({ user: null }, req(1))).rejects.toMatchObject({ code: 'unauthorized' })
    expect(begin).not.toHaveBeenCalled()
    expect(add).not.toHaveBeenCalled()
  })

  it('rejects a malformed request as bad_request before touching the journal', async () => {
    const { server, add, journal } = setup()
    const begin = vi.spyOn(journal, 'begin')
    const bad = (v: unknown) => v as PushRequest
    for (const r of [
      null,
      [],
      'x',
      { seq: 1, name: 'add', args: null },
      { ...req(1), clientId: '' },
      { ...req(1), clientId: 7 },
      { ...req(1), seq: 0 },
      { ...req(1), seq: -1 },
      { ...req(1), seq: 1.5 },
      { ...req(1), seq: '1' },
      { ...req(1), seq: Number.NaN },
      { ...req(1), name: 3 },
      { clientId: 'c1', seq: 1, args: null },
    ]) {
      await expect(server.push(u1, bad(r))).rejects.toMatchObject({ code: 'bad_request' })
    }
    expect(begin).not.toHaveBeenCalled()
    expect(add).not.toHaveBeenCalled()
  })

  it('runs the handler with ctx and any JSON args and answers ok', async () => {
    const { server, calls } = setup()
    expect(await server.push(u1, req(1, { args: null }))).toEqual({ ok: true })
    expect(await server.push(u1, req(2, { args: [1, 'two'] }))).toEqual({ ok: true })
    expect(await server.push(u1, req(3, { args: 'x' }))).toEqual({ ok: true })
    expect(calls).toEqual([
      { ctx: u1, args: null },
      { ctx: u1, args: [1, 'two'] },
      { ctx: u1, args: 'x' },
    ])
  })

  it('answers a repeat of a finished seq with its outcome and never runs the handler again', async () => {
    const { server, add } = setup()
    await server.push(u1, req(1))
    expect(await server.push(u1, req(1))).toEqual({ ok: true })
    expect(add).toHaveBeenCalledTimes(1)
  })

  it('answers ok for a finished seq whose outcome was evicted', async () => {
    const { server, add } = setup({ journal: memoryJournal({ keep: 1 }) })
    await server.push(u1, req(1))
    await server.push(u1, req(2))
    expect(await server.push(u1, req(1))).toEqual({ ok: true })
    expect(add).toHaveBeenCalledTimes(2)
  })

  it('refuses a client that belongs to another owner', async () => {
    const { server, add } = setup()
    await server.push(u1, req(1))
    const err = await server.push(u2, req(2)).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err).toMatchObject({ code: 'unauthorized', message: 'client belongs to another owner' })
    expect(add).toHaveBeenCalledTimes(1)
  })

  it('answers busy while the same seq is running', async () => {
    const gate = deferred()
    const add = vi.fn(async () => gate.promise)
    const { server } = setup({ mutations: { add } })
    const first = server.push(u1, req(1))
    await vi.waitFor(() => expect(add).toHaveBeenCalledTimes(1))
    await expect(server.push(u1, req(1))).rejects.toMatchObject({ name: 'SyncError', code: 'busy' })
    gate.resolve()
    expect(await first).toEqual({ ok: true })
    expect(add).toHaveBeenCalledTimes(1)
  })

  it('passes { clientId, seq } of the push to the handler', async () => {
    const seen: unknown[] = []
    const { server } = setup({ mutations: { add: async (_ctx, _args, info) => void seen.push(info) } })
    await server.push(u1, req(3))
    expect(seen).toEqual([{ clientId: 'c1', seq: 3 }])
  })

  it('passes the same info to a repeat after a retry', async () => {
    const seen: unknown[] = []
    let first = true
    const { server } = setup({
      mutations: {
        add: async (_ctx, _args, info) => {
          seen.push(info)
          if (first) {
            first = false
            throw new Error('boom')
          }
        },
      },
    })
    await expect(server.push(u1, req(3))).rejects.toMatchObject({ code: 'retry' })
    await server.push(u1, req(3))
    expect(seen).toEqual([{ clientId: 'c1', seq: 3 }, { clientId: 'c1', seq: 3 }])
  })

  it('does not pass info of a cancel', async () => {
    const seen: unknown[] = []
    const { server } = setup({ mutations: { add: async (_ctx, _args, info) => void seen.push(info) } })
    await server.push(u1, req(3, { cancel: true }))
    expect(seen).toEqual([])
  })

  it('cancels a seq that has not run without calling the handler, and repeats the cancellation', async () => {
    const { server, add } = setup()
    expect(await server.push(u1, req(1, { cancel: true }))).toEqual({ cancelled: true })
    expect(add).not.toHaveBeenCalled()
    expect(await acked(server)).toBe(1)
    expect(await server.push(u1, req(1, { cancel: true }))).toEqual({ cancelled: true })
    expect(await server.push(u1, req(1))).toEqual({ cancelled: true })
    expect(add).not.toHaveBeenCalled()
  })

  it('a cancel of a seq that already ran answers its recorded outcome', async () => {
    const { server, add } = setup()
    await server.push(u1, req(1))
    expect(await server.push(u1, req(1, { cancel: true }))).toEqual({ ok: true })
    expect(add).toHaveBeenCalledTimes(1)
  })

  it('rejects an unknown mutation for good and records it', async () => {
    const { server, add } = setup()
    const err = await server.push(u1, req(1, { name: 'nope' })).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncRejected)
    expect((err as SyncRejected).reason).toMatchObject({ code: 'unknown_mutation' })
    expect(typeof (err as SyncRejected).reason.message).toBe('string')
    expect(await acked(server)).toBe(1)
    const again = await server.push(u1, req(1, { name: 'nope' })).catch((e: unknown) => e)
    expect((again as SyncRejected).reason).toEqual((err as SyncRejected).reason)
    expect(add).not.toHaveBeenCalled()
  })

  it('does not treat inherited properties as mutation names', async () => {
    const { server } = setup()
    const err = await server.push(u1, req(1, { name: 'toString' })).catch((e: unknown) => e)
    expect((err as SyncRejected).reason.code).toBe('unknown_mutation')
  })

  it('records a SyncRejected thrown by the handler with its reason and repeats it', async () => {
    const add = vi.fn(async () => {
      throw new SyncRejected({ code: 'too_long', message: 'title too long' })
    })
    const { server } = setup({ mutations: { add } })
    const err = await server.push(u1, req(1)).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncRejected)
    expect((err as SyncRejected).reason).toEqual({ code: 'too_long', message: 'title too long' })
    const again = await server.push(u1, req(1)).catch((e: unknown) => e)
    expect(again).toBeInstanceOf(SyncRejected)
    expect((again as SyncRejected).reason).toEqual({ code: 'too_long', message: 'title too long' })
    expect(add).toHaveBeenCalledTimes(1)
  })

  it('rejects any error classified as reject with code rejected and its message', async () => {
    const add = vi.fn(async () => {
      throw new Error('boom')
    })
    const classify = vi.fn(() => 'reject' as const)
    const { server } = setup({ mutations: { add }, classify })
    const err = await server.push(u1, req(1)).catch((e: unknown) => e)
    expect((err as SyncRejected).reason).toEqual({ code: 'rejected', message: 'boom' })
    expect(classify).toHaveBeenCalledWith(expect.objectContaining({ message: 'boom' }))
    expect(await acked(server)).toBe(1)
  })

  it('classify may turn a SyncRejected into a retry', async () => {
    const add = vi.fn(async () => {
      throw new SyncRejected({ code: 'x', message: 'x' })
    })
    const { server } = setup({ mutations: { add }, classify: () => 'retry' })
    await expect(server.push(u1, req(1))).rejects.toMatchObject({ code: 'retry' })
    expect(await acked(server)).toBe(0)
  })

  it('a throwing classify counts as a retry: the claim is released and the error reported', async () => {
    const add = vi.fn(async () => {
      throw new Error('handler')
    })
    const onError = vi.fn()
    const { server, journal } = setup({
      mutations: { add },
      onError,
      classify: () => {
        throw new Error('classify')
      },
    })
    await expect(server.push(u1, req(1))).rejects.toMatchObject({ code: 'retry' })
    expect(onError).toHaveBeenCalledTimes(2) // the classify failure and the handler error
    expect(await journal.running('c1', 'u1')).toBeUndefined()
    expect(await acked(server)).toBe(0)
  })

  it('on retry releases the claim, reports the error and runs the handler again on a repeat', async () => {
    const boom = new Error('db down')
    let fail = true
    const add = vi.fn(async () => {
      if (fail) throw boom
    })
    const onError = vi.fn()
    const { server } = setup({ mutations: { add }, onError })
    const err = await server.push(u1, req(1)).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err).toMatchObject({ code: 'retry' })
    expect(onError).toHaveBeenCalledWith(boom, {})
    expect(await acked(server)).toBe(0)
    fail = false
    expect(await server.push(u1, req(1))).toEqual({ ok: true })
    expect(add).toHaveBeenCalledTimes(2)
    expect(await acked(server)).toBe(1)
  })

  it('without a journal push is not available', async () => {
    const server = createSyncServer<Ctx>({ identify, sources: {} })
    await expect(server.push(u1, req(1))).rejects.toMatchObject({ code: 'not_available' })
  })

  it('with a journal and no mutations every name is unknown', async () => {
    const server = createSyncServer<Ctx>({ identify, sources: {}, journal: memoryJournal() })
    const err = await server.push(u1, req(1)).catch((e: unknown) => e)
    expect((err as SyncRejected).reason.code).toBe('unknown_mutation')
  })
})

describe('pull ackedThrough', () => {
  it('is 0 without a journal', async () => {
    const server = createSyncServer<Ctx>({ identify, sources: {} })
    expect((await server.pull(u1, { clientId: 'c1', limit: 10, streams: [] })).ackedThrough).toBe(0)
  })

  it('grows after an accepted and after a rejected push, and is 0 for another owner or client', async () => {
    const add = vi.fn(async (_ctx: Ctx, args: unknown) => {
      if (args === 'bad') throw new SyncRejected({ code: 'bad', message: 'bad' })
    })
    const { server } = setup({ mutations: { add } })
    expect(await acked(server)).toBe(0)
    await server.push(u1, req(1))
    expect(await acked(server)).toBe(1)
    await server.push(u1, req(2, { args: 'bad' })).catch(() => {})
    expect(await acked(server)).toBe(2)
    expect(await acked(server, u2)).toBe(0)
    expect(await acked(server, u1, 'c2')).toBe(0)
  })

  it('is read before the sources and checked after them: a finish during the query is in the ack of the re-run', async () => {
    let server!: ReturnType<typeof setup>['server']
    const source: Source<Ctx> = {
      async pull(ctx, r) {
        await server.push(ctx, req(2))
        return { changes: [], checkpoint: r.checkpoint, hasMore: false }
      },
    }
    ;({ server } = setup({ sources: { notes: source } }))
    await server.push(u1, req(1))
    const stream = { collection: 'notes', scope: null, checkpoint: null }
    const res = await server.pull(u1, { clientId: 'c1', limit: 10, streams: [stream] })
    expect(res.ackedThrough).toBe(2)
    expect(await acked(server)).toBe(2)
  })

  it('answers busy while a mutation of the client runs, also one begun while the sources are queried', async () => {
    const gate = deferred()
    const { server } = setup({ mutations: { add: () => gate.promise } })
    const running = server.push(u1, req(1))
    await new Promise((r) => setTimeout(r, 0))
    await expect(server.pull(u1, { clientId: 'c1', limit: 10, streams: [] })).rejects.toMatchObject({ code: 'busy' })
    // Another client of the same owner is not held up.
    expect((await server.pull(u1, { clientId: 'c2', limit: 10, streams: [] })).ackedThrough).toBe(0)
    gate.resolve()
    await running
    expect(await acked(server)).toBe(1)

    // A claim begun during the query, still running when the sources are done.
    const late = deferred()
    let server2!: ReturnType<typeof setup>['server']
    const source: Source<Ctx> = {
      async pull(ctx) {
        void server2.push(ctx, req(2))
        await new Promise((r) => setTimeout(r, 0))
        return { changes: [], checkpoint: 1, hasMore: false }
      },
    }
    ;({ server: server2 } = setup({ sources: { notes: source }, mutations: { add: () => late.promise } }))
    const stream = { collection: 'notes', scope: null, checkpoint: null }
    await expect(server2.pull(u1, { clientId: 'c1', limit: 10, streams: [stream] })).rejects.toMatchObject({ code: 'busy' })
    late.resolve()
  })

  it('checks the running claim before the second lastSeq: a finish landing between them is not missed', async () => {
    const inner = memoryJournal()
    const finishing = deferred()
    const finished = deferred()
    let read = false
    // The finish of seq 1 waits until the lastSeq read after the sources: it completes before that read returns.
    const journal: Journal = {
      lastSeq: async (c, o) => {
        const value = await inner.lastSeq(c, o)
        if (!read) return value
        finishing.resolve()
        await finished.promise
        return value
      },
      running: (c, o) => inner.running(c, o),
      begin: (c, o, seq) => inner.begin(c, o, seq),
      release: (c, seq) => inner.release(c, seq),
      finish: async (c, seq, outcome) => {
        await finishing.promise
        await inner.finish(c, seq, outcome)
        finished.resolve()
      },
    }
    let server!: ReturnType<typeof setup>['server']
    let wrote = false
    const source: Source<Ctx> = {
      async pull(ctx) {
        // Seq 1 begins after the first checks; its handler writes before the pages are read.
        void server.push(ctx, req(1))
        while (!wrote) await new Promise((r) => setTimeout(r, 0))
        read = true
        return { changes: [{ id: 'x', doc: { _id: 'x', n: 1 } }], checkpoint: 1, hasMore: false }
      },
    }
    ;({ server } = setup({ journal, sources: { notes: source }, mutations: { add: async () => void (wrote = true) } }))
    const stream = { collection: 'notes', scope: null, checkpoint: null }
    await expect(server.pull(u1, { clientId: 'c1', limit: 10, streams: [stream] })).rejects.toMatchObject({ code: 'busy' })
    finishing.resolve()
  })

  it('re-runs the sources when a mutation of the client finishes during their query, and acks the stable value', async () => {
    let server!: ReturnType<typeof setup>['server']
    let runs = 0
    const source: Source<Ctx> = {
      async pull(ctx) {
        // The first query is held while seq 2 finishes: its pages may or may not hold that effect.
        if (++runs === 1) await server.push(ctx, req(2))
        return { changes: [{ id: `run${runs}`, doc: { _id: `run${runs}` } }], checkpoint: runs, hasMore: false }
      },
    }
    ;({ server } = setup({ sources: { notes: source } }))
    await server.push(u1, req(1))
    const stream = { collection: 'notes', scope: null, checkpoint: null }
    const res = await server.pull(u1, { clientId: 'c1', limit: 10, streams: [stream] })
    expect(runs).toBe(2)
    expect(res.ackedThrough).toBe(2)
    expect(res.streams).toEqual([{ changes: [{ id: 'run2', doc: { _id: 'run2' } }], checkpoint: 2, hasMore: false }])
  })

  it('after three unstable re-runs answers busy: no page goes out with an ack that does not cover it', async () => {
    let server!: ReturnType<typeof setup>['server']
    let runs = 0
    const source: Source<Ctx> = {
      async pull(ctx) {
        runs++
        await server.push(ctx, req(runs + 1)) // every query sees a finish
        return { changes: [], checkpoint: runs, hasMore: false }
      },
    }
    ;({ server } = setup({ sources: { notes: source } }))
    await server.push(u1, req(1))
    const stream = (collection: string) => ({ collection, scope: null, checkpoint: null })
    await expect(server.pull(u1, { clientId: 'c1', limit: 10, streams: [stream('notes')] })).rejects.toMatchObject({ code: 'busy' })
    expect(runs).toBe(4) // the first query and three re-runs
    expect(await acked(server)).toBe(5)
  })

  it('rejects a clientId that is not a non-empty string as bad_request when a journal is configured', async () => {
    const { server, journal } = setup()
    const lastSeq = vi.spyOn(journal, 'lastSeq')
    const bad = (v: unknown) => v as never
    for (const clientId of [undefined, '', 7]) {
      const r = clientId === undefined ? { limit: 10, streams: [] } : { clientId, limit: 10, streams: [] }
      await expect(server.pull(u1, bad(r))).rejects.toMatchObject({ code: 'bad_request' })
    }
    expect(lastSeq).not.toHaveBeenCalled()
  })

  it('a journal failure in pull is not hidden as a stream error', async () => {
    const journal: Journal = { ...memoryJournal(), lastSeq: async () => Promise.reject(new Error('journal down')) }
    const pull = vi.fn(async () => ({ changes: [], checkpoint: null, hasMore: false }))
    const server = createSyncServer<Ctx>({ identify, sources: { notes: { pull } }, journal })
    const stream = { collection: 'notes', scope: null, checkpoint: null }
    await expect(server.pull(u1, { clientId: 'c1', limit: 10, streams: [stream] })).rejects.toThrow('journal down')
    expect(pull).not.toHaveBeenCalled()
  })
})

describe('inProcessTransport push and gates', () => {
  it('pushes through the server and counts push calls', async () => {
    const { server, add } = setup()
    const t = inProcessTransport(server, u1)
    expect(await t.push!(req(1))).toEqual({ ok: true })
    expect(t.pushCalls).toHaveLength(1)
    expect(add).toHaveBeenCalledTimes(1)
    expect(t.sequence).toEqual(['push'])
  })

  it('passes a rejection through as SyncRejected', async () => {
    const { server } = setup()
    const t = inProcessTransport(server, u1)
    const err = await t.push!(req(1, { name: 'nope' })).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncRejected)
  })

  it('parks every call after hold() and lists them in arrival order', async () => {
    const { server, add } = setup()
    const t = inProcessTransport(server, u1)
    t.hold()
    const pulled = t.pull({ clientId: 'c1', limit: 10, streams: [] })
    const pushed = t.push!(req(1))
    const digested = t.digest!({ collection: 'notes', scope: null, want: 'total' })
    await Promise.resolve()
    const parked = t.pending()
    expect(parked.map((p) => p.op)).toEqual(['pull', 'push', 'digest'])
    expect(parked[0]!.id).toBeLessThan(parked[1]!.id)
    expect(parked[1]!.id).toBeLessThan(parked[2]!.id)
    expect(add).not.toHaveBeenCalled()

    await t.release(parked[1]!.id, 'deliver')
    expect(await pushed).toEqual({ ok: true })
    expect(t.pending().map((p) => p.op)).toEqual(['pull', 'digest'])
    await t.release(parked[0]!.id, 'deliver')
    expect((await pulled).ackedThrough).toBe(1)
    await t.release(parked[2]!.id, 'deliver')
    expect((await digested).total.count).toBe(0)
    expect(t.pending()).toEqual([])
  })

  it('drop-request does not execute, drop-response executes, both throw network', async () => {
    const { server, add } = setup()
    const t = inProcessTransport(server, u1)
    t.hold()
    const lost = t.push!(req(1))
    const [a] = t.pending()
    await t.release(a!.id, 'drop-request')
    await expect(lost).rejects.toThrow('network')
    expect(add).not.toHaveBeenCalled()

    const unanswered = t.push!(req(1))
    const [b] = t.pending()
    await t.release(b!.id, 'drop-response')
    await expect(unanswered).rejects.toThrow('network')
    expect(add).toHaveBeenCalledTimes(1)

    const repeat = t.push!(req(1))
    const [c] = t.pending()
    expect(c!.id).toBeGreaterThan(b!.id)
    await t.release(c!.id, 'deliver')
    expect(await repeat).toEqual({ ok: true })
    expect(add).toHaveBeenCalledTimes(1)
  })

  it('delivers a server error of a released call to the caller', async () => {
    const { server } = setup()
    const t = inProcessTransport(server, { user: null })
    t.hold()
    const p = t.push!(req(1))
    await t.release(t.pending()[0]!.id, 'deliver')
    await expect(p).rejects.toMatchObject({ code: 'unauthorized' })
  })

  it('release of an unknown id throws', async () => {
    const { server } = setup()
    const t = inProcessTransport(server, u1)
    await expect(t.release(42, 'deliver')).rejects.toThrow()
  })

  describe('online result', () => {
    const withHandler = (value: () => unknown, extra: Partial<SyncServerOptions<Ctx>> = {}) => {
      const run = vi.fn(async () => value())
      const s = setup({ mutations: { run }, ...extra })
      return { ...s, run }
    }
    const r = (seq: number, more: Partial<PushRequest> = {}) => req(seq, { name: 'run', online: true, ...more })

    it('returns the handler result of an online push', async () => {
      const { server } = withHandler(() => ({ n: 1, at: new Date(5) }))
      expect(await server.push(u1, r(1))).toEqual({ ok: true, result: { n: 1, at: new Date(5) } })
    })

    it('answers a repeat of a finished online seq with the recorded result, handler not called', async () => {
      const { server, run } = withHandler(() => ({ n: 1, at: new Date(5) }))
      await server.push(u1, r(1))
      expect(await server.push(u1, r(1))).toEqual({ ok: true, result: { n: 1, at: new Date(5) } })
      expect(run).toHaveBeenCalledTimes(1)
    })

    it('keeps null and drops undefined', async () => {
      let value: unknown = null
      const { server, journal } = withHandler(() => value)
      expect(await server.push(u1, r(1))).toStrictEqual({ ok: true, result: null })
      expect(await journal.begin('c1', 'u1', 1)).toEqual({ state: 'done', outcome: { ok: true, result: 'null' } })
      value = undefined
      expect(await server.push(u1, r(2))).toStrictEqual({ ok: true })
      const done = await journal.begin('c1', 'u1', 2)
      expect(done).toEqual({ state: 'done', outcome: { ok: true } })
      expect('result' in (done as { outcome: object }).outcome).toBe(false)
    })

    it('does not store or return the result of a queued push', async () => {
      const { server, journal } = withHandler(() => ({ n: 1 }))
      expect(await server.push(u1, r(1, { online: undefined }))).toStrictEqual({ ok: true })
      expect(await journal.begin('c1', 'u1', 1)).toEqual({ state: 'done', outcome: { ok: true } })
    })

    it('records an oversized result as ok with tooLarge', async () => {
      const onError = vi.fn()
      const { server, run } = withHandler(() => ({ text: 'x'.repeat(50) }), { limits: { result: 10 }, onError })
      expect(await server.push(u1, r(1))).toEqual({ ok: true, tooLarge: true })
      expect(run).toHaveBeenCalledTimes(1)
      expect(onError).toHaveBeenCalledTimes(1)
      expect(await server.push(u1, r(1))).toEqual({ ok: true, tooLarge: true })
      expect(run).toHaveBeenCalledTimes(1)
    })

    it.each([
      ['a BigInt', () => 1n],
      ['a cyclic object', () => { const o: Record<string, unknown> = {}; o.self = o; return o }],
      ['a function', () => () => 1],
    ])('records an unencodable result (%s) as ok with tooLarge', async (_label, value) => {
      const onError = vi.fn()
      const { server, run } = withHandler(value, { onError })
      expect(await server.push(u1, r(1))).toEqual({ ok: true, tooLarge: true })
      expect(onError).toHaveBeenCalledTimes(1)
      expect(await server.push(u1, r(1))).toEqual({ ok: true, tooLarge: true })
      expect(run).toHaveBeenCalledTimes(1)
    })

    it('records tooLarge when the journal cannot store the result, and reports the error', async () => {
      const inner = memoryJournal()
      const storeError = new Error('document too large')
      const journal: Journal = {
        ...inner,
        finish: async (clientId, seq, outcome) => {
          if ('result' in outcome) throw storeError
          return inner.finish(clientId, seq, outcome)
        },
      }
      const onError = vi.fn()
      const { server, run } = withHandler(() => ({ n: 1 }), { journal, onError })
      expect(await server.push(u1, r(1))).toEqual({ ok: true, tooLarge: true })
      expect(onError).toHaveBeenCalledWith(storeError, {})
      expect(await server.push(u1, r(1))).toEqual({ ok: true, tooLarge: true })
      expect(run).toHaveBeenCalledTimes(1)
    })

    it('lets a second journal failure propagate', async () => {
      const inner = memoryJournal()
      const journal: Journal = { ...inner, finish: async () => Promise.reject(new Error('journal down')) }
      const { server } = withHandler(() => ({ n: 1 }), { journal })
      await expect(server.push(u1, r(1))).rejects.toThrow('journal down')
    })

    it('keeps a result of exactly limits.result characters', async () => {
      const { server } = withHandler(() => 'abc', { limits: { result: 5 } })
      expect(await server.push(u1, r(1))).toEqual({ ok: true, result: 'abc' })
    })

    it('rejects an online flag that is not true', async () => {
      const { server } = setup()
      await expect(server.push(u1, r(1, { online: false as unknown as true }))).rejects.toMatchObject({ code: 'bad_request' })
    })

    it('rejects limits.result that is not a positive integer', () => {
      for (const result of [0, -1, 1.5, Number.NaN]) {
        expect(() => createSyncServer<Ctx>({ identify, sources: {}, limits: { result } })).toThrow(/limits\.result/)
      }
    })
  })
})
