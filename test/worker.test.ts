import Dexie from 'dexie'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { createSync } from '../src/create-sync'
import { defineCollection, defineMutation } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { httpTransport } from '../src/http-transport'
import { SyncError, SyncRejected, type Transport } from '../src/protocol'
import { withLock } from '../src/lock'
import { VERSION } from '../src/version'
import { portOf } from '../src/worker/port'
import { remoteCore } from '../src/worker/remote-core'
import { defsData, type CoreConfig, type CoreEvents } from '../src/core'
import type { StatusValue } from '../src/status'
import { createSyncServer, memoryJournal } from '../src/server/index'
import { fetchHandler } from '../src/server/fetch-handler'
import { memorySource } from '../src/server/memory-source'
import { inProcessTransport } from './support/in-process-transport'
import { inProcessWorker, isCall } from './support/in-process-worker'

type Note = { _id: string; title: string; n: number; tag?: string; fn?: unknown }
type Ctx = { user: string }

let counter = 0
const uniqueName = () => `worker-${++counter}-${Math.random().toString(36).slice(2)}`
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

/** Polls `check` until it holds or a bounded deadline passes. */
async function until(check: () => boolean | Promise<boolean>, ms = 2000): Promise<boolean> {
  const deadline = Date.now() + ms
  while (!(await check())) {
    if (Date.now() > deadline) return false
    await sleep(5)
  }
  return true
}

const notes = defineCollection<Note>({ name: 'notes' })
const boom = new Error('boom')
const mutations = {
  mix: defineMutation<{ id: string }>({
    name: 'notes/mix',
    async apply(tx, args) {
      const a = (await tx.notes.findOneAsync('a')) as Note
      const tagged = (await tx.notes.find({ tag: 'x' }, { sort: { _id: 1 } }).fetchAsync()) as Note[]
      await tx.notes.insertAsync({ _id: args.id, title: tagged.map((d) => d._id).join(','), n: a.n })
      await tx.notes.updateAsync('a', { $inc: { n: tagged.length } })
    },
  }),
  inc: defineMutation<{ id: string }>({
    name: 'notes/inc',
    async apply(tx, args) {
      await tx.notes.updateAsync(args.id, { $inc: { n: 1 } })
    },
  }),
  boom: defineMutation<{ id: string }>({
    name: 'notes/boom',
    async apply(tx, args) {
      await tx.notes.insertAsync({ _id: args.id, title: 'never', n: 0 })
      throw boom
    },
  }),
  fn: defineMutation<{ id: string }>({
    name: 'notes/fn',
    async apply(tx, args) {
      await tx.notes.insertAsync({ _id: args.id, title: 'fn', n: 0, fn: () => 1 })
    },
  }),
  pay: defineMutation<{ amount: number }, unknown>({ name: 'notes/pay', online: true }),
}

function setup() {
  const source = memorySource<Ctx, Note>({ visible: () => true })
  const docs = new Map<string, Note>()
  const put = (doc: Note) => {
    docs.set(doc._id, doc)
    source.put(doc)
  }
  const server = createSyncServer<Ctx>({
    identify: (ctx) => ctx.user,
    sources: { notes: source },
    journal: memoryJournal(),
    onError: () => {},
    mutations: {
      async 'notes/inc'(_ctx, args) {
        const doc = docs.get((args as { id: string }).id)!
        put({ ...doc, n: doc.n + 1 })
      },
      async 'notes/pay'(_ctx, args) {
        const { amount } = args as { amount: number }
        if (amount < 0) throw new SyncRejected({ code: 'declined', message: 'amount must be positive' })
        if (amount > 1000) return 'x'.repeat(500)
        return { paid: amount }
      },
    },
    limits: { result: 100 },
  })
  return { source, put, server }
}

type Made = ReturnType<typeof makeSync>
/** The database name of each sync `makeSync` made. */
const names = new WeakMap<object, string>()
const nameOf = (sync: Made) => names.get(sync)!

function makeSync(
  transport: Transport,
  o: { worker?: ReturnType<typeof inProcessWorker> | false; applyTimeout?: number; name?: string; autoStart?: boolean; pushAttempts?: number } = {},
) {
  const name = o.name ?? uniqueName()
  const sync = createSync({
    name,
    collections: { notes },
    mutations,
    transport,
    engine: mingoEngine(),
    autoStart: o.autoStart ?? false,
    ...(o.worker === false ? {} : { worker: o.worker ?? inProcessWorker() }),
    ...(o.applyTimeout ? { applyTimeout: o.applyTimeout } : {}),
    ...(o.pushAttempts ? { pushAttempts: o.pushAttempts } : {}),
  })
  names.set(sync, name)
  return sync
}

/** The rows of `tables`, read through a separate connection; `_outbox` without its timestamps. */
async function dump(name: string, tables = ['notes', '_base', '_outbox']): Promise<Record<string, unknown[]>> {
  const db = new Dexie(name)
  await db.open()
  const out: Record<string, unknown[]> = {}
  for (const table of tables) {
    const rows = (await db.table(table).toArray()) as Record<string, unknown>[]
    out[table] = table === '_outbox' ? rows.map(({ at: _at, ...row }) => row) : rows
  }
  db.close()
  return out
}

const view = async (sync: Made) => (await sync.collections.notes.find({}, { sort: { _id: 1 } }).fetchAsync()).map((d) => `${d._id}:${d.title}:${d.n}`)

/** A transport whose push fails with a network error while `down.push` is set. */
function pushGate(transport: Transport): Transport & { down: { push: boolean } } {
  const down = { push: true }
  return {
    down,
    pull: (req) => transport.pull(req),
    push: (req) => (down.push ? Promise.reject(new Error('network')) : transport.push!(req)),
  }
}

/** A `remoteCore` built directly, for the page's own bounds (`initTimeout` is not a `createSync` option). */
function bareCore(worker: ReturnType<typeof inProcessWorker>, transport: Transport, o: { applyTimeout: number; initTimeout?: number }) {
  const patches: Partial<StatusValue>[] = []
  const events: CoreEvents = { status: (patch) => patches.push(structuredClone(patch)), stale: () => {} }
  const config: CoreConfig = {
    name: uniqueName(),
    defs: defsData([notes]),
    writes: true,
    pollInterval: 60_000,
    pullLimit: 200,
    maxStreamsPerRequest: 100,
    reconcileAfter: 86_400_000,
    requestTimeout: 60_000,
    scopeLease: 900_000,
    pushAttempts: 5,
    autoStart: false,
  }
  const core = remoteCore(portOf(worker), config, { transport, mutations: {}, engine: mingoEngine(), ...o }, events)
  return { core, patches }
}

afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
})

describe('worker mode', () => {
  it('a mutation that reads by _id and by selector and writes two docs leaves the same tables as in one thread', async () => {
    const { put, server } = setup()
    put({ _id: 'a', title: 'A', n: 1, tag: 'x' })
    put({ _id: 'b', title: 'B', n: 2, tag: 'x' })
    put({ _id: 'z', title: 'Z', n: 3 })
    const names = { thread: uniqueName(), worker: uniqueName() }
    const thread = makeSync(inProcessTransport(server, { user: 'u1' }), { worker: false, name: names.thread })
    const worker = makeSync(inProcessTransport(server, { user: 'u1' }), { name: names.worker })
    for (const sync of [thread, worker]) {
      await sync.pull()
      expect(await sync.mutate.mix({ id: 'c' })).toBe(1)
    }
    expect(await view(worker)).toEqual(['a:A:3', 'b:B:2', 'c:a,b:1', 'z:Z:3'])
    expect(await dump(names.worker)).toEqual(await dump(names.thread))
    await thread.close()
    await worker.close()
  })

  it('rebase: a queued $inc lands on the new server version; the live query fires as in one thread, never without the $inc', async () => {
    /** What the live query saw over one rebase, in either mode. */
    async function observe(worker: false | undefined): Promise<string[][]> {
      const { put, server } = setup()
      put({ _id: 'a', title: 'A', n: 0 })
      const sync = makeSync(pushGate(inProcessTransport(server, { user: 'u1' })), { worker })
      await sync.pull().catch(() => {})
      await sync.mutate.inc({ id: 'a' })
      expect(await view(sync)).toEqual(['a:A:1'])
      const seen: string[][] = []
      const handle = sync.collections.notes.find({}).observe((docs) => seen.push(docs.map((d) => `${d._id}:${d.title}:${d.n}`)))
      expect(await until(() => seen.length === 1)).toBe(true)
      put({ _id: 'a', title: 'New', n: 10 })
      await sync.pull().catch(() => {})
      expect(await view(sync)).toEqual(['a:New:11'])
      // The drained round's rebase commits before pull() resolves; its emission may still be on its way.
      expect(await until(() => seen.length === 3)).toBe(true)
      handle.stop()
      await sync.close()
      return seen
    }
    // One commit for the server page, then the drained round's own rebase (src/replication/round.ts, the
    // `rebase(ctx.write, …)` after a drained round), which rewrites the same view: the same in both modes.
    const expected = [['a:A:1'], ['a:New:11'], ['a:New:11']]
    expect(await observe(false)).toEqual(expected)
    expect(await observe(undefined)).toEqual(expected)
  })

  it('apply throws on the page: mutate rejects with that very error, nothing is written', async () => {
    const { server } = setup()
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }))
    await expect(sync.mutate.boom({ id: 'q' })).rejects.toBe(boom)
    expect(await sync.outbox.list()).toEqual([])
    expect(await view(sync)).toEqual([])
    await sync.close()
  })

  it('apply writes a doc holding a function: bad_request, nothing is written', async () => {
    const { server } = setup()
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }))
    const err = await sync.mutate.fn({ id: 'f' }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err).toMatchObject({ code: 'bad_request' })
    expect((err as Error).message).toMatch(/^Document cannot be stored/)
    expect(await sync.outbox.list()).toEqual([])
    expect(await view(sync)).toEqual([])
    await sync.close()
  })

  it('the page does not answer inside a transaction: mutate rejects internal, nothing is written; the next one goes through', async () => {
    const { put, server } = setup()
    put({ _id: 'a', title: 'A', n: 0 })
    const worker = inProcessWorker()
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker, applyTimeout: 50 })
    await sync.pull()
    const before = await dump(nameOf(sync))
    worker.faults.page = (m) => (isCall(m, 'apply.op', 'get') ? 'drop' : 'deliver')
    const err = await sync.mutate.inc({ id: 'a' }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err).toMatchObject({ code: 'internal', message: 'the page did not answer inside a transaction' })
    expect(await dump(nameOf(sync))).toEqual(before)
    worker.faults.page = undefined
    expect(await sync.mutate.inc({ id: 'a' })).toBe(1)
    expect(await view(sync)).toEqual(['a:A:1'])
    await sync.close()
  })

  it('the page does not answer during a rebase: the server page is not written, status.error is set; later pull() passes', async () => {
    const { put, server } = setup()
    put({ _id: 'a', title: 'A', n: 0 })
    const worker = inProcessWorker()
    const transport = pushGate(inProcessTransport(server, { user: 'u1' }))
    const sync = makeSync(transport, { worker, applyTimeout: 50 })
    await sync.pull().catch(() => {})
    await sync.mutate.inc({ id: 'a' })
    const name = nameOf(sync)
    // Leases are renewed in a transaction of their own; the checkpoint moves only with the page.
    const checkpoints = async () => ((await dump(name, ['_streams']))._streams as { checkpoint: unknown }[]).map((s) => s.checkpoint)
    const before = await checkpoints()
    put({ _id: 'a', title: 'New', n: 10 })
    worker.faults.page = (m) => (isCall(m, 'apply.op') ? 'drop' : 'deliver')
    const lost = { code: 'internal', message: 'the page did not answer inside a transaction' }
    await expect(sync.pull()).rejects.toMatchObject(lost)
    expect(sync.status.current.error).toEqual(lost)
    expect(await checkpoints()).toEqual(before)
    expect(await view(sync)).toEqual(['a:A:1'])
    worker.faults.page = undefined
    transport.down.push = false
    await sync.pull()
    expect(await view(sync)).toEqual(['a:New:11'])
    expect(await sync.outbox.list()).toEqual([])
    expect(sync.status.current.error).toBeNull()
    await sync.close()
  })

  it("the worker's answers to apply come too late during a rebase: the page reports a lost channel, the server page is not written", async () => {
    const { put, server } = setup()
    put({ _id: 'a', title: 'A', n: 0 })
    const worker = inProcessWorker()
    const transport = pushGate(inProcessTransport(server, { user: 'u1' }))
    const sync = makeSync(transport, { worker, applyTimeout: 50 })
    await sync.pull().catch(() => {})
    await sync.mutate.inc({ id: 'a' })
    const name = nameOf(sync)
    const checkpoints = async () => ((await dump(name, ['_streams']))._streams as { checkpoint: unknown }[]).map((s) => s.checkpoint)
    const before = await checkpoints()
    put({ _id: 'a', title: 'New', n: 10 })
    // Every answer to an `apply.op` reaches the page after the page stopped waiting for it.
    const ops = new Set<number>()
    worker.faults.page = (m) => {
      if (isCall(m, 'apply.op')) ops.add(m.id)
      return 'deliver'
    }
    worker.faults.worker = (m) => (m?.t === 'ok' && ops.has(m.id) ? { delay: 150 } : 'deliver')
    await expect(sync.pull()).rejects.toMatchObject({ code: 'internal', message: 'the page did not answer inside a transaction' })
    expect(await checkpoints()).toEqual(before)
    expect(await view(sync)).toEqual(['a:A:1'])
    worker.faults.page = undefined
    worker.faults.worker = undefined
    transport.down.push = false
    await sync.pull()
    expect(await view(sync)).toEqual(['a:New:11'])
    await sync.close()
  })

  it('the port closes in the middle of a replay: the transaction rolls back, the server page is not written', async () => {
    const { put, server } = setup()
    put({ _id: 'a', title: 'A', n: 0 })
    const worker = inProcessWorker()
    const sync = makeSync(pushGate(inProcessTransport(server, { user: 'u1' })), { worker, applyTimeout: 50 })
    await sync.pull().catch(() => {})
    await sync.mutate.inc({ id: 'a' })
    const name = nameOf(sync)
    const checkpoints = async () => ((await dump(name, ['_streams']))._streams as { checkpoint: unknown }[]).map((s) => s.checkpoint)
    const before = await checkpoints()
    put({ _id: 'a', title: 'New', n: 10 })
    let dead = false
    worker.faults.page = (m) => {
      if (isCall(m, 'apply.op') && !dead) {
        dead = true
        queueMicrotask(() => worker.kill())
      }
      return 'deliver'
    }
    const pulling = sync.pull()
    pulling.catch(() => {})
    expect(await until(() => dead)).toBe(true)
    // The page learns its worker died (the Worker's `error` event): the pending pull rejects.
    await expect(pulling).rejects.toMatchObject({ code: 'closed' })
    // A read waits for the worker's open transaction to end, which it does by rolling back.
    expect(await checkpoints()).toEqual(before)
    expect((await dump(name, ['notes'])).notes).toEqual([{ _id: 'a', title: 'A', n: 1, _n: 1 }])
    await sync.close()
  })

  it('the port closes while the worker waits for apply in a replay: the transaction rolls back at once, not after applyTimeout', async () => {
    const { put, server } = setup()
    put({ _id: 'a', title: 'A', n: 0 })
    const worker = inProcessWorker()
    // Far above the bound checked below: the worker must not wait for a page it can no longer reach.
    const sync = makeSync(pushGate(inProcessTransport(server, { user: 'u1' })), { worker, applyTimeout: 10_000 })
    await sync.pull().catch(() => {})
    await sync.mutate.inc({ id: 'a' })
    const name = nameOf(sync)
    const checkpoints = async () => ((await dump(name, ['_streams']))._streams as { checkpoint: unknown }[]).map((s) => s.checkpoint)
    const before = await checkpoints()
    put({ _id: 'a', title: 'New', n: 10 })
    let dead = false
    // The worker dies as it asks the page to replay: the request is lost with it.
    worker.faults.worker = (m) => {
      if (m?.t !== 'evt' || m.event !== 'apply' || dead) return 'deliver'
      dead = true
      queueMicrotask(() => worker.kill())
      return 'drop'
    }
    const pulling = sync.pull()
    pulling.catch(() => {})
    expect(await until(() => dead)).toBe(true)
    await expect(pulling).rejects.toMatchObject({ code: 'closed' })
    // A read waits for the worker's open transaction to end: it ends by rolling back, without waiting applyTimeout.
    const started = Date.now()
    expect(await checkpoints()).toEqual(before)
    expect(Date.now() - started).toBeLessThan(2000)
    expect((await dump(name, ['notes'])).notes).toEqual([{ _id: 'a', title: 'A', n: 1, _n: 1 }])
    await sync.close()
  })

  it('a plain error of the page headers() stays a network failure: the row stays queued past pushAttempts, as in one thread', async () => {
    for (const mode of [false, undefined] as const) {
      const transport = httpTransport({
        url: 'http://x/sync',
        headers: () => {
          throw new Error('token gone')
        },
      })
      const sync = makeSync(transport, { worker: mode, pushAttempts: 2 })
      await sync.mutate.inc({ id: 'a' }).catch(() => {}) // no doc a: apply updates nothing, the row is queued
      for (let i = 0; i < 4; i++) await expect(sync.push()).rejects.toThrow('token gone')
      expect((await sync.outbox.list()).map((row) => row.name)).toEqual(['notes/inc'])
      expect(await sync.rejected.list()).toEqual([])
      await sync.close()
    }
  })

  it('now together with worker is a bad_request, before any worker is built', () => {
    const { server } = setup()
    expect(() =>
      createSync({
        name: uniqueName(),
        collections: { notes },
        mutations,
        transport: inProcessTransport(server, { user: 'u1' }),
        engine: mingoEngine(),
        now: () => 1,
        // A URL: building a Worker in Node would fail with a ReferenceError, not this.
        worker: '/no-such-worker.js',
      }),
    ).toThrowError(expect.objectContaining({ name: 'SyncError', code: 'bad_request', message: 'now cannot cross to a worker; omit it' }))
  })

  it('a transport with HTTP_DESCRIPTOR runs in the worker: the page gives headers, the request skips the page transport', async () => {
    const { put, server } = setup()
    put({ _id: 'a', title: 'A', n: 0 })
    const handler = fetchHandler(server, { authenticate: (r) => (r.headers.get('authorization') === 'u1' ? { user: 'u1' } : null), onError: () => {} })
    const steps: string[] = []
    vi.stubGlobal('fetch', (input: RequestInfo | URL, init?: RequestInit) => {
      steps.push('fetch')
      return handler(new Request(input, init))
    })
    const transport = httpTransport({
      url: 'http://x/sync',
      headers: () => {
        steps.push('headers')
        return { authorization: 'u1' }
      },
    })
    const pull = vi.spyOn(transport, 'pull')
    const sync = makeSync(transport)
    await sync.pull()
    expect(await view(sync)).toEqual(['a:A:0'])
    expect(steps.slice(0, 2)).toEqual(['headers', 'fetch'])
    expect(pull).not.toHaveBeenCalled()
    await sync.close()
  })

  it('a custom transport runs on the page: its pull is called, its signal starts a round', async () => {
    const { put, server } = setup()
    put({ _id: 'a', title: 'A', n: 0 })
    const transport = inProcessTransport(server, { user: 'u1' })
    const sync = makeSync(transport, { autoStart: true })
    expect(await until(async () => (await view(sync)).length === 1)).toBe(true)
    const calls = transport.calls.length
    expect(calls).toBeGreaterThan(0)
    put({ _id: 'b', title: 'B', n: 0 })
    transport.signal()
    expect(await until(async () => (await view(sync)).length === 2)).toBe(true)
    expect(transport.calls.length).toBeGreaterThan(calls)
    await sync.close()
  })

  it('online mutations: the value and each error reach the caller with the same classes', async () => {
    const { server } = setup()
    const transport = inProcessTransport(server, { user: 'u1' })
    const sync = makeSync(transport)
    expect(await sync.mutate.pay({ amount: 5 })).toEqual({ seq: 1, result: { paid: 5 } })

    const rejected = await sync.mutate.pay({ amount: -1 }).catch((e: unknown) => e)
    expect(rejected).toBeInstanceOf(SyncRejected)
    expect((rejected as SyncRejected).reason).toEqual({ code: 'declined', message: 'amount must be positive' })

    const large = await sync.mutate.pay({ amount: 5000 }).catch((e: unknown) => e)
    expect(large).toBeInstanceOf(SyncError)
    expect(large).toMatchObject({ code: 'result_too_large' })

    transport.hold()
    const unknown = sync.mutate.pay({ amount: 7 }).catch((e: unknown) => e)
    expect(await until(() => transport.pending().length === 1)).toBe(true)
    await transport.release(transport.pending()[0].id, 'drop-request')
    const lost = await unknown
    expect(lost).toBeInstanceOf(SyncError)
    expect(lost).toMatchObject({ code: 'outcome_unknown' })
    await sync.close()
  })

  it('online mutations: offline at call time rejects with offline', async () => {
    vi.stubGlobal('navigator', { onLine: false })
    const { server } = setup()
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }))
    await sync.ready
    const err = await sync.mutate.pay({ amount: 5 }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err).toMatchObject({ code: 'offline' })
    expect(await sync.outbox.list()).toEqual([])
    await sync.close()
  })

  it('close() closes the core and the port; calls after it reject with closed', async () => {
    const { server } = setup()
    const worker = inProcessWorker()
    const terminate = vi.spyOn(worker, 'terminate')
    // The worker answers the `close` call only once its core has closed (scheduler stopped, database closed).
    let closeCall: number | undefined
    let coreClosed = false
    worker.faults.page = (m) => {
      if (isCall(m, 'close')) closeCall = m.id
      return 'deliver'
    }
    worker.faults.worker = (m) => {
      if (m?.t === 'ok' && m.id === closeCall) coreClosed = true
      return 'deliver'
    }
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker })
    await sync.ready
    await sync.close()
    expect(closeCall).toBeDefined()
    expect(coreClosed).toBe(true)
    expect(terminate).toHaveBeenCalled()
    await expect(sync.mutate.inc({ id: 'a' })).rejects.toMatchObject({ code: 'closed' })
    await expect(sync.pull()).rejects.toMatchObject({ code: 'closed' })
    await expect(sync.push()).rejects.toMatchObject({ code: 'closed' })
  })

  it('close() while the worker never answers a pull: close resolves, the pull resolves within applyTimeout, the worker is terminated', async () => {
    const { server } = setup()
    const worker = inProcessWorker()
    const terminate = vi.spyOn(worker, 'terminate')
    worker.faults.page = (m) => (isCall(m, 'pull') ? 'drop' : 'deliver')
    // Wide margins for a loaded runner: close() must not wait out applyTimeout; the pull must wait it, and not much more.
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker, applyTimeout: 1000 })
    await sync.ready
    const pulling = sync.pull()
    const started = Date.now()
    await sync.close()
    expect(Date.now() - started).toBeLessThan(800)
    expect(terminate).not.toHaveBeenCalled() // the channel waits for the pull's answer
    await expect(pulling).resolves.toBeUndefined()
    expect(Date.now() - started).toBeGreaterThanOrEqual(990)
    expect(Date.now() - started).toBeLessThan(4000)
    expect(terminate).toHaveBeenCalled()
    await expect(sync.pull()).rejects.toMatchObject({ code: 'closed' })
  })

  it('ready resolves while another tab holds the round lock: the page opens the database without it', async () => {
    const { server } = setup()
    const name = uniqueName()
    const first = makeSync(inProcessTransport(server, { user: 'u1' }), { name })
    await first.ready
    // Another tab's round takes the lock right after the worker answered `ready`, before the page opens its connection.
    let release!: () => void
    const held = new Promise<void>((resolve) => (release = resolve))
    let readyCall: number | undefined
    let locked: Promise<void> | undefined
    const worker = inProcessWorker()
    worker.faults.page = (m) => {
      if (isCall(m, 'ready')) readyCall = m.id
      return 'deliver'
    }
    worker.faults.worker = (m) => {
      if (m?.t === 'ok' && m.id === readyCall) locked ??= withLock(`apartx-sync:${name}:round`, () => held)
      return 'deliver'
    }
    const second = makeSync(inProcessTransport(server, { user: 'u1' }), { name, worker })
    try {
      expect(await until(async () => (await Promise.race([second.ready.then(() => true), sleep(0).then(() => false)])), 2000)).toBe(true)
      expect(locked).toBeDefined()
      expect(await second.collections.notes.find({}).fetchAsync()).toEqual([])
    } finally {
      release()
      await locked
      await second.close()
      await first.close()
    }
  })

  it('close() while the worker never answers a mutate: the mutate rejects closed after applyTimeout', async () => {
    const { server } = setup()
    const worker = inProcessWorker()
    worker.faults.page = (m) => (isCall(m, 'mutate') ? 'drop' : 'deliver')
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker, applyTimeout: 200 })
    await sync.ready
    const mutating = sync.mutate.inc({ id: 'a' })
    mutating.catch(() => {})
    await sync.close()
    await expect(mutating).rejects.toMatchObject({ code: 'closed' })
  })

  it('a worker file of another version: ready rejects bad_request naming both versions, status.error is set', async () => {
    const { server } = setup()
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker: inProcessWorker({ version: '0.0.0' }) })
    const failure = await sync.ready.then(
      () => undefined,
      (e: unknown) => e as SyncError,
    )
    expect(failure).toBeInstanceOf(SyncError)
    expect(failure).toMatchObject({ code: 'bad_request' })
    expect(failure!.message).toContain('worker file version 0.0.0 does not match the library version')
    expect(failure!.message).toContain(VERSION)
    expect(failure!.message).toContain('update the copied worker file')
    expect(sync.status.current.error).toMatchObject({ code: 'bad_request' })
    await expect(sync.mutate.inc({ id: 'a' })).rejects.toMatchObject({ code: 'bad_request' })
    await sync.close()
  })

  it('a worker that dies before init: ready rejects closed, status.error is set, mutate does not hang', async () => {
    const { server } = setup()
    const worker = inProcessWorker()
    worker.kill()
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker })
    await expect(sync.ready).rejects.toMatchObject({ code: 'closed' })
    await expect(sync.mutate.inc({ id: 'a' })).rejects.toMatchObject({ code: 'closed' })
    expect(sync.status.current.error).toMatchObject({ code: 'closed' })
    await sync.close()
  })

  it('an error event of the Worker after ready: status.error carries its message, calls reject closed, the worker is terminated', async () => {
    const { server } = setup()
    const worker = inProcessWorker()
    const terminate = vi.spyOn(worker, 'terminate')
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker })
    await sync.ready
    const pending = sync.pull()
    pending.catch(() => {})
    worker.fail({ message: 'kaboom', filename: 'worker.js', lineno: 7 })
    await expect(pending).rejects.toMatchObject({ code: 'closed' })
    expect(sync.status.current.error).toEqual({ code: 'closed', message: 'kaboom (worker.js:7)' })
    expect(sync.status.current.syncing).toBe(false)
    expect(terminate).toHaveBeenCalled()
    await expect(sync.pull()).rejects.toMatchObject({ code: 'closed' })
    await expect(sync.mutate.inc({ id: 'a' })).rejects.toMatchObject({ code: 'closed' })
    await sync.close()
  })

  it('an error event of the Worker before init: ready rejects closed and status.error carries its message', async () => {
    const { server } = setup()
    const worker = inProcessWorker()
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker })
    worker.fail({ message: 'cannot load worker.js' })
    await expect(sync.ready).rejects.toMatchObject({ code: 'closed' })
    expect(sync.status.current.error).toEqual({ code: 'closed', message: 'cannot load worker.js' })
    await sync.close()
  })

  it('an uncaught error inside the worker file is logged and prevented: the core keeps running', async () => {
    const { server, put } = setup()
    put({ _id: 'a', title: 'A', n: 0 })
    // A fake worker global: `entry` registers on it the way the shipped file does on `self`.
    const scope = new EventTarget() as EventTarget & { postMessage(m: unknown): void }
    const toPage = new Set<(e: { data: unknown }) => void>()
    scope.postMessage = (m) => {
      const copy = structuredClone(m)
      queueMicrotask(() => toPage.forEach((cb) => cb({ data: copy })))
    }
    vi.stubGlobal('self', scope)
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {})
    try {
      vi.resetModules()
      await import('../src/worker/entry')
      const worker = {
        postMessage: (m: unknown) => {
          const copy = structuredClone(m)
          queueMicrotask(() => scope.dispatchEvent(Object.assign(new Event('message'), { data: copy })))
        },
        addEventListener: (type: string, cb: (e: { data: unknown }) => void) => void (type === 'message' && toPage.add(cb)),
        removeEventListener: (type: string, cb: (e: { data: unknown }) => void) => void (type === 'message' && toPage.delete(cb)),
      }
      const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker: worker as never })
      await sync.pull()
      const error = Object.assign(new Event('error', { cancelable: true }), { message: 'timer blew up', error: new Error('timer blew up') })
      scope.dispatchEvent(error)
      expect(error.defaultPrevented).toBe(true)
      const rejection = Object.assign(new Event('unhandledrejection', { cancelable: true }), { reason: new Error('nope') })
      scope.dispatchEvent(rejection)
      expect(rejection.defaultPrevented).toBe(true)
      expect(logged).toHaveBeenCalledTimes(2)
      await sync.mutate.inc({ id: 'a' })
      expect(await view(sync)).toEqual(['a:A:1'])
      expect(sync.status.current.error).toBeNull()
      await sync.close()
    } finally {
      logged.mockRestore()
      vi.unstubAllGlobals()
    }
  })

  it('a worker that never answers init: ready rejects within the init bound, status.error is set, calls reject, the worker is terminated', async () => {
    const { server } = setup()
    const worker = inProcessWorker()
    const terminate = vi.spyOn(worker, 'terminate')
    worker.faults.page = (m) => (isCall(m, 'init') ? 'drop' : 'deliver')
    const { core, patches } = bareCore(worker, inProcessTransport(server, { user: 'u1' }), { applyTimeout: 200, initTimeout: 100 })
    const pulling = core.pull()
    pulling.catch(() => {})
    const started = Date.now()
    const failure = await Promise.race([core.ready().then(() => 'resolved', (e: unknown) => e), sleep(2000).then(() => 'hung')])
    expect(failure).toBeInstanceOf(SyncError)
    expect(failure).toMatchObject({ code: 'internal', message: 'the worker did not start within 100 ms' })
    expect(Date.now() - started).toBeLessThan(1500)
    expect(patches.some((p) => p.error?.message === 'the worker did not start within 100 ms')).toBe(true)
    expect(terminate).toHaveBeenCalled()
    await expect(pulling).rejects.toMatchObject({ code: 'internal' })
    await core.close()
  })

  it('close() on a worker that never answers init resolves within about applyTimeout and terminates the worker', async () => {
    const { server } = setup()
    const worker = inProcessWorker()
    const terminate = vi.spyOn(worker, 'terminate')
    worker.faults.page = (m) => (isCall(m, 'init') ? 'drop' : 'deliver')
    const { core } = bareCore(worker, inProcessTransport(server, { user: 'u1' }), { applyTimeout: 200 })
    core.ready().catch(() => {})
    const pulling = core.pull()
    const started = Date.now()
    await core.close()
    expect(Date.now() - started).toBeLessThan(1500)
    expect(await until(() => terminate.mock.calls.length > 0, 1000)).toBe(true)
    // As in one thread, a pull cut short by close() ends quietly.
    await expect(pulling).resolves.toBeUndefined()
  })

  it('the close call is bounded by applyTimeout, not a fixed 5 s', async () => {
    const { server } = setup()
    const worker = inProcessWorker()
    const terminate = vi.spyOn(worker, 'terminate')
    worker.faults.page = (m) => (isCall(m, 'close') ? 'drop' : 'deliver')
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker, applyTimeout: 200 })
    await sync.ready
    const started = Date.now()
    await sync.close()
    expect(Date.now() - started).toBeLessThan(2000)
    expect(await until(() => terminate.mock.calls.length > 0, 1000)).toBe(true)
  })

  it('a worker file of another version is terminated', async () => {
    const { server } = setup()
    const worker = inProcessWorker({ version: '0.0.0' })
    const terminate = vi.spyOn(worker, 'terminate')
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker })
    await expect(sync.ready).rejects.toMatchObject({ code: 'bad_request' })
    expect(terminate).toHaveBeenCalled()
    await sync.close()
  })

  it("the page's own open of the database fails: ready rejects, status.error is set, the worker is closed", async () => {
    const { server } = setup()
    const worker = inProcessWorker()
    const terminate = vi.spyOn(worker, 'terminate')
    let readyCall: number | undefined
    worker.faults.page = (m) => {
      if (isCall(m, 'ready')) readyCall = m.id
      return 'deliver'
    }
    // The worker's own open is done once it answers `ready`; only the page's open fails.
    worker.faults.worker = (m) => {
      if (m?.t === 'ok' && m.id === readyCall) vi.spyOn(Dexie.prototype, 'open').mockRejectedValueOnce(new Error('page open failed'))
      return 'deliver'
    }
    const sync = makeSync(inProcessTransport(server, { user: 'u1' }), { worker })
    await expect(sync.ready).rejects.toThrow('page open failed')
    expect(sync.status.current.error).toMatchObject({ message: 'page open failed' })
    expect(await until(() => terminate.mock.calls.length > 0, 2000)).toBe(true)
    await expect(sync.pull()).rejects.toMatchObject({ code: 'closed' })
    await sync.close()
  })

  it('applyTimeout above 2147483647 ms is a bad_request, as the http timeout is', () => {
    const { server } = setup()
    expect(() => makeSync(inProcessTransport(server, { user: 'u1' }), { applyTimeout: 2_147_483_648 })).toThrow(
      new SyncError('bad_request', 'applyTimeout must be a positive number of at most 2147483647 ms'),
    )
  })

  it('portOf turns the Worker error and messageerror events into onClose', () => {
    const handlers = new Map<string, () => void>()
    const target = {
      postMessage() {},
      addEventListener: (type: string, cb: (e: { data: unknown }) => void) => void handlers.set(type, () => cb({ data: undefined })),
      removeEventListener: (type: string) => void handlers.delete(type),
    }
    const port = portOf(target)
    const closed = vi.fn()
    const off = port.onClose!(closed)
    handlers.get('error')!()
    handlers.get('messageerror')!()
    expect(closed).toHaveBeenCalledTimes(2)
    off()
    expect(handlers.size).toBe(0)
  })
})
