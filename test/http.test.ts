import { describe, expect, it, vi } from 'vitest'
import { createSync } from './support/create-sync'
import { defineCollection } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { httpTransport as realHttpTransport, type HttpTransportOptions } from '../src/http-transport'
import { helloTransport } from './support/server'
import { PROTOCOL, SyncError, SyncRejected } from '../src/protocol'
import { createSyncServer, memoryJournal } from '../src/server/index'
import { fetchHandler } from '../src/server/fetch-handler'
import { memorySource } from '../src/server/memory-source'

/** The real transport, whose requests get the current handshake when a test names none. */
const httpTransport = (options: HttpTransportOptions) => helloTransport(realHttpTransport(options))

type Note = { _id: string; owner: string; scope: string | null; at: Date }
type Ctx = { user: string }

function setup(authenticate: (r: Request) => Ctx | null | Promise<Ctx | null> = () => ({ user: 'u1' })) {
  const notes = memorySource<Ctx, Note>({ visible: (ctx, _scope, doc) => doc.owner === ctx.user })
  const onError = vi.fn()
  const server = createSyncServer<Ctx>({ identify: (c) => c.user, sources: { notes }, onError })
  const handler = fetchHandler(server, { authenticate, onError })
  const transport = httpTransport({ url: 'http://x/sync', fetch: (i, init) => handler(new Request(i, init)) })
  return { notes, server, handler, transport, onError }
}

const pullReq = (collection = 'notes') => ({
  v: PROTOCOL,
  clientId: 'c',
  limit: 10,
  streams: [{ collection, scope: null, checkpoint: null }],
})

describe('http', () => {
  it('upgrade_required reaches the transport as a SyncError, for pull, push and digest', async () => {
    const notes = memorySource<Ctx, Note>({ visible: () => true })
    const server = createSyncServer<Ctx>({
      identify: (c) => c.user,
      sources: { notes },
      mutations: { x: async () => {} },
      journal: memoryJournal(),
      minApp: (app) => app === 'new',
    })
    const handler = fetchHandler(server, { authenticate: () => ({ user: 'u1' }) })
    const raw = realHttpTransport({ url: 'http://x/sync', fetch: (i, init) => handler(new Request(i, init)) })
    await expect(raw.pull({ ...pullReq(), app: 'old' })).rejects.toMatchObject({ name: 'SyncError', code: 'upgrade_required' })
    await expect(raw.pull(pullReq())).rejects.toMatchObject({ code: 'upgrade_required' })
    await expect(raw.pull({ ...pullReq(), app: 'new' })).resolves.toBeDefined()
    await expect(raw.push!({ clientId: 'c', seq: 1, name: 'x', args: {}, v: 1 })).rejects.toMatchObject({ code: 'upgrade_required' })
    await expect(raw.digest!({ collection: 'notes', scope: null, want: 'total', v: 1 })).rejects.toMatchObject({ code: 'upgrade_required' })
    const res = await handler(new Request('http://x', { method: 'POST', body: JSON.stringify({ op: 'pull', req: { ...pullReq(), v: 1 } }) }))
    expect(res.status).toBe(426)
  })

  it('round-trips a pull with Date fields intact', async () => {
    const { notes, transport } = setup()
    const at = new Date(1_700_000_000_000)
    notes.put({ _id: 'a', owner: 'u1', scope: null, at })
    const res = await transport.pull(pullReq())
    const change = res.streams[0].changes[0] as unknown as { doc: Note }
    expect(change.doc.at).toBeInstanceOf(Date)
    expect(change.doc.at.getTime()).toBe(at.getTime())
  })

  it('round-trips a digest', async () => {
    const { notes, transport } = setup()
    notes.put({ _id: 'a', owner: 'u1', scope: null, at: new Date() })
    const res = await transport.digest!({ collection: 'notes', scope: null, want: 'total' })
    expect(res.total.count).toBe(1)
  })

  it('401 when authenticate returns null; the transport throws SyncError unauthorized', async () => {
    const { handler, transport } = setup(() => null)
    const res = await handler(new Request('http://x', { method: 'POST', body: '{}' }))
    expect(res.status).toBe(401)
    expect(res.headers.get('content-type')).toBe('application/json')
    await expect(transport.pull(pullReq())).rejects.toMatchObject({ name: 'SyncError', code: 'unauthorized' })
  })

  it('400 with the SyncError code for a digest of an unknown collection; a pull fails only that stream', async () => {
    const { transport } = setup()
    await expect(transport.digest!({ collection: 'nope', scope: null, want: 'total' })).rejects.toMatchObject({
      code: 'unknown_collection',
    })
    const res = await transport.pull(pullReq('nope'))
    expect(res.streams[0].error).toMatchObject({ code: 'unknown_collection' })
  })

  it('400 for a malformed body or unknown op', async () => {
    const { handler } = setup()
    const post = (body: string) => handler(new Request('http://x', { method: 'POST', body }))
    expect((await post('not json')).status).toBe(400)
    expect((await post('{"op":"nope","req":{}}')).status).toBe(400)
  })

  it('405 for GET; 500 with code internal and no leaked message for a thrown Error', async () => {
    const { handler, notes, onError } = setup()
    expect((await handler(new Request('http://x'))).status).toBe(405)

    vi.spyOn(notes, 'pull').mockRejectedValue(new Error('secret db password'))
    const body = JSON.stringify({ op: 'pull', req: pullReq() })
    const res = await handler(new Request('http://x', { method: 'POST', body }))
    // a source failure is isolated into the stream and hidden
    expect(await res.text()).not.toContain('secret')
    expect(onError).toHaveBeenCalled()

    const boom = setup(() => {
      throw new Error('secret auth failure')
    })
    const r = await boom.handler(new Request('http://x', { method: 'POST', body }))
    expect(r.status).toBe(500)
    const text = await r.text()
    expect(JSON.parse(text).error.code).toBe('internal')
    expect(text).not.toContain('secret')
    expect(boom.onError).toHaveBeenCalled()
  })

  it('a malformed req is 400 and not reported', async () => {
    const { handler, onError } = setup()
    const res = await handler(new Request('http://x', { method: 'POST', body: '{"op":"pull","req":{"v":2}}' }))
    expect(res.status).toBe(400)
    expect(onError).not.toHaveBeenCalled()
  })

  it('500 internal, no leak, reported to the handler spy when server.pull itself rejects', async () => {
    const { server } = setup()
    const spy = vi.fn()
    vi.spyOn(server, 'pull').mockRejectedValue(new Error('secret'))
    const handler = fetchHandler(server, { authenticate: () => ({ user: 'u1' }), onError: spy })
    const body = JSON.stringify({ op: 'pull', req: pullReq() })
    const res = await handler(new Request('http://x', { method: 'POST', body }))
    expect(res.status).toBe(500)
    const text = await res.text()
    expect(JSON.parse(text).error.code).toBe('internal')
    expect(text).not.toContain('secret')
    expect(spy).toHaveBeenCalledTimes(1)
  })

  it('405 carries Allow: POST', async () => {
    const { handler } = setup()
    expect((await handler(new Request('http://x'))).headers.get('allow')).toBe('POST')
  })

  it('never forwards the message of an internal error body', async () => {
    const res = new Response(JSON.stringify({ error: { code: 'internal', message: 'secret' } }), { status: 500 })
    const t = httpTransport({ url: 'http://x', fetch: async () => res })
    await expect(t.pull(pullReq())).rejects.toMatchObject({ code: 'internal', message: 'internal error' })
  })

  it('validates timeout at construction', () => {
    for (const timeout of [0, -1, NaN, Infinity, 2_147_483_648]) {
      expect(() => httpTransport({ url: 'http://x', timeout })).toThrow(SyncError)
    }
    expect(() => httpTransport({ url: 'http://x', timeout: 2_147_483_647 })).not.toThrow()
  })

  it('leaves no timer behind, passes the abort signal, propagates a headers() rejection', async () => {
    vi.useFakeTimers()
    try {
      let signal: AbortSignal | null | undefined
      const ok = httpTransport({
        url: 'http://x',
        fetch: async (_i, init) => {
          signal = init?.signal
          return new Response(JSON.stringify({ ackedThrough: 0, streams: [] }))
        },
      })
      await ok.pull(pullReq())
      expect(vi.getTimerCount()).toBe(0)
      expect(signal).toBeInstanceOf(AbortSignal)
      const err = new Error('no token')
      const bad = httpTransport({ url: 'http://x', headers: () => Promise.reject(err), fetch: async () => new Response('{}') })
      await expect(bad.pull(pullReq())).rejects.toBe(err)
      expect(vi.getTimerCount()).toBe(0)
    } finally {
      vi.useRealTimers()
    }
  })

  it('transport maps non-JSON and unknown-code error bodies', async () => {
    const t = (res: Response) => httpTransport({ url: 'http://x', fetch: async () => res })
    await expect(t(new Response('oops', { status: 502 })).pull(pullReq())).rejects.toMatchObject({
      code: 'bad_request',
      message: 'HTTP 502',
    })
    const odd = new Response(JSON.stringify({ error: { code: 'weird', message: 'm' } }), { status: 400 })
    await expect(t(odd).pull(pullReq())).rejects.toMatchObject({ code: 'internal' })
  })

  it('rethrows a network failure as-is', async () => {
    const err = new TypeError('fetch failed')
    const t = httpTransport({ url: 'http://x', fetch: () => Promise.reject(err) })
    await expect(t.pull(pullReq())).rejects.toBe(err)
  })

  it('times out a hung request with SyncError internal', async () => {
    const t = httpTransport({ url: 'http://x', timeout: 20, fetch: () => new Promise<Response>(() => {}) })
    const err = await t.pull(pullReq()).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err).toMatchObject({ code: 'internal', message: 'request timed out' })
  })

  describe('push', () => {
    const pushReq = { clientId: 'c', seq: 1, name: 'addNote', args: { at: new Date(7) } }

    it('round-trips ok and cancelled', async () => {
      const { server, transport } = setup()
      const spy = vi.spyOn(server, 'push').mockResolvedValueOnce({ ok: true }).mockResolvedValueOnce({ cancelled: true })
      expect(await transport.push!(pushReq)).toEqual({ ok: true })
      expect(spy.mock.calls[0][1].args).toEqual({ at: new Date(7) })
      expect(await transport.push!({ ...pushReq, cancel: true })).toEqual({ cancelled: true })
    })

    it('SyncRejected becomes 409 with a reason and back to SyncRejected', async () => {
      const { server, handler, transport } = setup()
      vi.spyOn(server, 'push').mockRejectedValue(new SyncRejected({ code: 'too_long', message: 'note too long' }))
      const res = await handler(new Request('http://x', { method: 'POST', body: JSON.stringify({ op: 'push', req: pushReq }) }))
      expect(res.status).toBe(409)
      expect(await res.json()).toEqual({
        error: { code: 'rejected', message: 'note too long' },
        reason: { code: 'too_long', message: 'note too long' },
      })
      const err = await transport.push!(pushReq).catch((e: unknown) => e)
      expect(err).toBeInstanceOf(SyncRejected)
      expect((err as SyncRejected).reason).toEqual({ code: 'too_long', message: 'note too long' })
    })

    it('retry is 503 and maps back to SyncError retry', async () => {
      const { server, handler, transport } = setup()
      vi.spyOn(server, 'push').mockRejectedValue(new SyncError('retry', 'try later'))
      const res = await handler(new Request('http://x', { method: 'POST', body: JSON.stringify({ op: 'push', req: pushReq }) }))
      expect(res.status).toBe(503)
      await expect(transport.push!(pushReq)).rejects.toMatchObject({ name: 'SyncError', code: 'retry' })
    })

    it('stale_rules is 503 (the server must retag first) and maps back to SyncError stale_rules', async () => {
      const { server, handler, transport } = setup()
      vi.spyOn(server, 'push').mockRejectedValue(new SyncError('stale_rules', 'notes: run retag()'))
      const res = await handler(new Request('http://x', { method: 'POST', body: JSON.stringify({ op: 'push', req: pushReq }) }))
      expect(res.status).toBe(503)
      expect(await res.json()).toEqual({ error: { code: 'stale_rules', message: 'notes: run retag()' } })
      await expect(transport.push!(pushReq)).rejects.toMatchObject({ name: 'SyncError', code: 'stale_rules' })
    })

    it('busy is 503 and maps back to SyncError busy', async () => {
      const { server, handler, transport } = setup()
      vi.spyOn(server, 'push').mockRejectedValue(new SyncError('busy', 'still running'))
      const res = await handler(new Request('http://x', { method: 'POST', body: JSON.stringify({ op: 'push', req: pushReq }) }))
      expect(res.status).toBe(503)
      expect(await res.json()).toEqual({ error: { code: 'busy', message: 'still running' } })
      await expect(transport.push!(pushReq)).rejects.toMatchObject({ name: 'SyncError', code: 'busy' })
    })

    it('times out with SyncError internal', async () => {
      const t = httpTransport({ url: 'http://x', timeout: 20, fetch: () => new Promise<Response>(() => {}) })
      await expect(t.push!(pushReq)).rejects.toMatchObject({ code: 'internal', message: 'request timed out' })
    })

    it('a 409 without a valid reason is SyncError internal', async () => {
      const t = (body: unknown) =>
        httpTransport({ url: 'http://x', fetch: async () => new Response(JSON.stringify(body), { status: 409 }) })
      await expect(t({ error: { code: 'rejected', message: 'm' } }).push!(pushReq)).rejects.toMatchObject({ code: 'internal' })
      await expect(t({ reason: { code: 1, message: 'm' } }).push!(pushReq)).rejects.toMatchObject({ code: 'internal' })
    })
  })

  describe('push end to end', () => {
    it('carries a push result with a Date over HTTP', async () => {
      const server = createSyncServer<Ctx>({
        identify: (c) => c.user,
        sources: {},
        journal: memoryJournal(),
        mutations: { stamp: async () => ({ at: new Date(7) }) },
        onError: () => {},
      })
      const handler = fetchHandler(server, { authenticate: () => ({ user: 'u1' }), onError: () => {} })
      const t = httpTransport({ url: 'http://x/sync', fetch: (i, init) => handler(new Request(i, init)) })
      const res = (await t.push!({ clientId: 'c', seq: 1, name: 'stamp', args: {}, online: true })) as { result: { at: Date } }
      expect(res.result.at).toBeInstanceOf(Date)
      expect(res.result.at.getTime()).toBe(7)
    })

    it('runs real mutations behind fetchHandler and httpTransport', async () => {
      const notes = memorySource<Ctx, Note>({ visible: () => true })
      const calls = { good: 0, bad: 0, flaky: 0, cancelled: 0 }
      const server = createSyncServer<Ctx>({
        identify: (c) => c.user,
        sources: { notes },
        journal: memoryJournal(),
        mutations: {
          good: async () => {
            calls.good++
          },
          bad: async () => {
            calls.bad++
            throw new SyncRejected({ code: 'nope', message: 'not allowed' })
          },
          flaky: async () => {
            calls.flaky++
            throw new Error('db down')
          },
          never: async () => {
            calls.cancelled++
          },
        },
        onError: () => {},
      })
      const handler = fetchHandler(server, { authenticate: () => ({ user: 'u1' }), onError: () => {} })
      const t = httpTransport({ url: 'http://x/sync', fetch: (i, init) => handler(new Request(i, init)) })
      const req = (seq: number, name: string, cancel?: true) => ({ clientId: 'c', seq, name, args: {}, ...(cancel && { cancel }) })

      expect(await t.push!(req(1, 'good'))).toEqual({ ok: true })
      expect(await t.push!(req(1, 'good'))).toEqual({ ok: true })
      expect(calls.good).toBe(1)

      for (let n = 0; n < 2; n++) {
        const err = await t.push!(req(2, 'bad')).catch((e: unknown) => e)
        expect(err).toBeInstanceOf(SyncRejected)
        expect((err as SyncRejected).reason).toEqual({ code: 'nope', message: 'not allowed' })
      }
      expect(calls.bad).toBe(1)

      await expect(t.push!(req(3, 'flaky'))).rejects.toMatchObject({ name: 'SyncError', code: 'retry' })
      await expect(t.push!(req(3, 'flaky'))).rejects.toMatchObject({ code: 'retry' })
      expect(calls.flaky).toBe(2)

      expect(await t.push!(req(4, 'never', true))).toEqual({ cancelled: true })
      expect(calls.cancelled).toBe(0)
    })
  })

  it('a full createSync over httpTransport syncs end to end', async () => {
    const { notes, transport } = setup()
    notes.put({ _id: 'a', owner: 'u1', scope: null, at: new Date(5) })
    const sync = createSync({
      name: `http-${Math.random().toString(36).slice(2)}`,
      collections: { notes: defineCollection<Note>({ name: 'notes' }) },
      transport,
      engine: mingoEngine(),
      autoStart: false,
    })
    await sync.pull()
    const docs = await sync.collections.notes.find().fetchAsync()
    expect(docs).toEqual([{ _id: 'a', owner: 'u1', scope: null, at: new Date(5), _n: 1 }])
    await sync.close()
  })
})
