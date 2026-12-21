import { afterEach, describe, expect, it, vi } from 'vitest'
import { createSync } from './support/create-sync'
import { defineCollection, defineMutation } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { SyncError, SyncRejected, type Transport } from '../src/protocol'
import { memoryJournal } from '../src/server/index'
import { createSyncServer } from './support/server'
import { memorySource } from '../src/server/memory-source'
import { holdLock, isHeld } from '../src/lock'
import { inProcessTransport } from './support/in-process-transport'

type Note = { _id: string; title: string }
type Ctx = { user: string }

let counter = 0
const uniqueName = () => `online-mutation-${++counter}-${Math.random().toString(36).slice(2)}`

const notes = defineCollection<Note>({ name: 'notes' })
const mutations = {
  add: defineMutation<{ id: string; title: string }>({
    name: 'notes/add',
    async apply(tx, args) {
      await tx.notes.insertAsync({ _id: args.id, title: args.title })
    },
  }),
  pay: defineMutation<{ amount: number }>({ name: 'notes/pay', online: true }),
}

function setup() {
  const source = memorySource<Ctx, Note>({ visible: () => true })
  const added: unknown[] = []
  const paid: unknown[] = []
  const server = createSyncServer<Ctx>({
    identify: (ctx) => ctx.user,
    sources: { notes: source },
    journal: memoryJournal(),
    onError: () => {},
    mutations: {
      async 'notes/add'(_ctx, args) {
        added.push(args)
        const { id, title } = args as { id: string; title: string }
        source.put({ _id: id, title })
      },
      async 'notes/pay'(_ctx, args) {
        paid.push(args)
        if ((args as { amount: number }).amount < 0) throw new SyncRejected({ code: 'declined', message: 'amount must be positive' })
      },
    },
  })
  const transport = inProcessTransport(server, { user: 'u1' })
  const make = (name = uniqueName(), t: Transport = transport) =>
    createSync({ name, collections: { notes }, mutations, transport: t, engine: mingoEngine(), autoStart: false })
  return { server, transport, make, added, paid }
}

/** Whether `promise` has settled by now (after the pending microtasks and IndexedDB callbacks ran). */
async function settledYet(promise: Promise<unknown>): Promise<boolean> {
  let done = false
  promise.then(
    () => (done = true),
    () => (done = true),
  )
  await new Promise((r) => setTimeout(r, 20))
  return done
}

afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
})

describe('online mutations', () => {
  it('offline at call time: rejects with offline at once, nothing is queued', async () => {
    vi.stubGlobal('navigator', { onLine: false })
    const { make, transport, paid } = setup()
    const sync = make()
    await sync.ready
    const err = await sync.mutate.pay({ amount: 5 }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err).toMatchObject({ code: 'offline' })
    expect(await sync.outbox.list()).toEqual([])
    expect(transport.pushCalls).toEqual([])
    expect(paid).toEqual([])
    await sync.close()
  })

  it('success: resolves with { seq, result } once the server ran it, without a local effect', async () => {
    const { make, paid } = setup()
    const sync = make()
    expect(await sync.mutate.pay({ amount: 5 })).toEqual({ seq: 1, result: undefined })
    expect(paid).toEqual([{ amount: 5 }])
    expect(await sync.outbox.list()).toEqual([])
    expect(await sync.collections.notes.find({}).fetchAsync()).toEqual([])
    await sync.close()
  })

  it('a rejection rejects the promise with the SyncRejected and leaves no row anywhere', async () => {
    const { make } = setup()
    const sync = make()
    const err = await sync.mutate.pay({ amount: -1 }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncRejected)
    expect((err as SyncRejected).reason).toEqual({ code: 'declined', message: 'amount must be positive' })
    expect(await sync.outbox.list()).toEqual([])
    expect(await sync.rejected.list()).toEqual([])
    await sync.close()
  })

  it('drop-request: outcome_unknown; back online the server records the cancel without running it; the queue moves on', async () => {
    const { make, transport, server, paid, added } = setup()
    const sync = make()
    transport.hold()
    const paying = sync.mutate.pay({ amount: 5 })
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'drop-request')
    await expect(paying).rejects.toMatchObject({ name: 'SyncError', code: 'outcome_unknown' })
    expect(await sync.outbox.list()).toMatchObject([{ seq: 1, online: true, cancel: true }])

    const pushing = sync.push()
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'deliver')
    await pushing
    expect(transport.pushCalls.at(-1)).toMatchObject({ seq: 1, name: 'notes/pay', cancel: true })
    expect(await sync.outbox.list()).toEqual([])
    expect(paid).toEqual([])
    const { clientId } = transport.pushCalls[0]
    expect(await server.push({ user: 'u1' }, { clientId, seq: 1, name: 'notes/pay', args: { amount: 5 } })).toEqual({
      cancelled: true,
    })
    expect(paid).toEqual([])

    await sync.mutate.add({ id: 'a', title: 'A' })
    const next = sync.push()
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'deliver')
    await next
    expect(added).toEqual([{ id: 'a', title: 'A' }])
    expect(await sync.rejected.list()).toEqual([])
    await sync.close()
  })

  it('drop-response: outcome_unknown; the server ran it once and answers the cancel with ok', async () => {
    const { make, transport, paid } = setup()
    const sync = make()
    transport.hold()
    const paying = sync.mutate.pay({ amount: 5 })
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'drop-response')
    await expect(paying).rejects.toMatchObject({ code: 'outcome_unknown' })
    expect(paid).toEqual([{ amount: 5 }])

    const pushing = sync.push()
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'deliver')
    await pushing
    expect(transport.pushCalls.map((c) => [c.seq, c.cancel])).toEqual([
      [1, undefined],
      [1, true],
    ])
    expect(paid).toEqual([{ amount: 5 }])
    expect(await sync.outbox.list()).toEqual([])
    expect(await sync.rejected.list()).toEqual([])
    await sync.close()
  })

  it('waits until the queued mutations before it are sent', async () => {
    const { make, transport } = setup()
    const sync = make()
    await sync.mutate.add({ id: 'a', title: 'A' })
    await sync.mutate.add({ id: 'b', title: 'B' })
    transport.hold()
    const paying = sync.mutate.pay({ amount: 5 })
    for (const seq of [1, 2]) {
      await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
      expect(transport.pushCalls.at(-1)?.seq).toBe(seq)
      expect(await settledYet(paying)).toBe(false)
      await transport.release(transport.pending()[0].id, 'deliver')
    }
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    expect(transport.pushCalls.at(-1)?.seq).toBe(3)
    expect(await settledYet(paying)).toBe(false)
    await transport.release(transport.pending()[0].id, 'deliver')
    expect(await paying).toEqual({ seq: 3, result: undefined })
    await sync.close()
  })

  it('closed while waiting: rejects with closed; the next open cancels the row before anything else goes', async () => {
    const { make, transport, server, paid } = setup()
    const name = uniqueName()
    const first = make(name)
    transport.hold()
    const paying = first.mutate.pay({ amount: 5 })
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    const outcome = paying.catch((e: unknown) => e)
    await first.close()
    expect(await outcome).toMatchObject({ name: 'SyncError', code: 'closed' })
    // The request never got through; the closed instance writes nothing more.
    await transport.release(transport.pending()[0].id, 'drop-request')

    const fresh = inProcessTransport(server, { user: 'u1' })
    const second = make(name, fresh)
    await second.ready
    expect(await second.outbox.list()).toMatchObject([{ seq: 1, online: true, cancel: true }])
    await second.push()
    expect(fresh.pushCalls).toMatchObject([{ seq: 1, cancel: true }])
    expect(paid).toEqual([])
    expect(await second.outbox.list()).toEqual([])
    await second.close()
  })

  it('the network goes away at an earlier row: rejects with offline, the row is never sent', async () => {
    const { make, transport, paid } = setup()
    const sync = make()
    await sync.mutate.add({ id: 'a', title: 'A' })
    transport.failAlways(true)
    const err = await sync.mutate.pay({ amount: 5 }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err).toMatchObject({ code: 'offline' })
    transport.failAlways(false)
    await sync.push()
    expect(transport.pushCalls.filter((c) => c.seq === 2)).toEqual([])
    expect(paid).toEqual([])
    expect(await sync.outbox.list()).toMatchObject([{ seq: 1, sent: true }])
    await sync.close()
  })

  describe('two instances on one database', () => {
    /** B is mid-push (holding the push lock, its first request parked) when A queues an online mutation. */
    async function busyB(amount: number) {
      const { make, server, transport, paid } = setup()
      const name = uniqueName()
      const bTransport = inProcessTransport(server, { user: 'u1' })
      const a = make(name)
      const b = make(name, bTransport)
      await Promise.all([a.ready, b.ready])
      await b.mutate.add({ id: 'b', title: 'B' })
      bTransport.hold()
      const bPush = b.push()
      await vi.waitFor(() => expect(bTransport.pending()).toHaveLength(1))
      const paying = a.mutate.pay({ amount })
      const outcome = paying.catch((e: unknown) => e)
      await vi.waitFor(async () => expect((await a.outbox.list()).map((r) => r.seq)).toEqual([1, 2]))
      /** B delivers its parked request and then A's row, which it finds at the head. */
      const runB = async () => {
        await bTransport.release(bTransport.pending()[0].id, 'deliver')
        await vi.waitFor(() => expect(bTransport.pending()).toHaveLength(1))
        expect(bTransport.pushCalls.at(-1)).toMatchObject({ seq: 2, name: 'notes/pay' })
        await bTransport.release(bTransport.pending()[0].id, 'deliver')
        await bPush
      }
      return { make, name, a, b, transport, paid, paying, outcome, runB }
    }

    it('the other tab sends the online row: the owner resolves with its seq and result', async () => {
      const { a, b, transport, paid, paying, runB } = await busyB(5)
      await runB()
      expect(await paying).toEqual({ seq: 2, result: undefined })
      expect(paid).toEqual([{ amount: 5 }])
      expect(transport.pushCalls.some((c) => c.seq === 2)).toBe(false)
      await vi.waitFor(async () => expect((await a.outbox.list()).filter((r) => r.seq === 2)).toEqual([]))
      await Promise.all([a.close(), b.close()])
    })

    it('the other tab gets the rejection: the owner rejects with its reason', async () => {
      const { a, b, outcome, runB } = await busyB(-1)
      await runB()
      const err = await outcome
      expect(err).toBeInstanceOf(SyncRejected)
      expect((err as SyncRejected).reason).toEqual({ code: 'declined', message: 'amount must be positive' })
      expect(await a.rejected.list()).toEqual([])
      await Promise.all([a.close(), b.close()])
    })

    it('a third instance opening meanwhile does not cancel a row whose owner is alive', async () => {
      const { make, name, a, b, paid, paying, runB } = await busyB(5)
      const c = make(name)
      await c.ready
      expect((await c.outbox.list()).find((r) => r.seq === 2)).toMatchObject({ online: true })
      expect((await c.outbox.list()).find((r) => r.seq === 2)?.cancel).toBeUndefined()
      await runB()
      expect(await paying).toEqual({ seq: 2, result: undefined })
      expect(paid).toEqual([{ amount: 5 }])
      await Promise.all([a.close(), b.close(), c.close()])
    })
  })
})

describe('online mutation results', () => {
  const resultMutations = {
    add: defineMutation<{ id: string; title: string }>({
      name: 'notes/add',
      async apply(tx, args) {
        await tx.notes.insertAsync({ _id: args.id, title: args.title })
      },
    }),
    stamp: defineMutation<{ n: number }, { n: number; at: Date }>({ name: 'notes/stamp', online: true }),
    empty: defineMutation<{ id: string }, null>({ name: 'notes/empty', online: true }),
    none: defineMutation<{ id: string }>({ name: 'notes/none', online: true }),
    big: defineMutation<{ id: string }, string>({ name: 'notes/big', online: true }),
  }

  function setupResults() {
    const source = memorySource<Ctx, Note>({ visible: () => true })
    const server = createSyncServer<Ctx>({
      identify: (ctx) => ctx.user,
      sources: { notes: source },
      journal: memoryJournal(),
      onError: () => {},
      limits: { result: 100 },
      mutations: {
        async 'notes/add'(_ctx, args) {
          const { id, title } = args as { id: string; title: string }
          source.put({ _id: id, title })
        },
        async 'notes/stamp'(_ctx, args) {
          return { n: (args as { n: number }).n, at: new Date(5) }
        },
        async 'notes/empty'() {
          return null
        },
        async 'notes/none'() {},
        async 'notes/big'() {
          return 'x'.repeat(500)
        },
      },
    })
    const transport = inProcessTransport(server, { user: 'u1' })
    const make = (name = uniqueName(), t: Transport = transport) =>
      createSync({ name, collections: { notes }, mutations: resultMutations, transport: t, engine: mingoEngine(), autoStart: false })
    return { server, transport, make }
  }

  it('resolves an online mutation with { seq, result }', async () => {
    const { make } = setupResults()
    const sync = make()
    const answer = await sync.mutate.stamp({ n: 1 })
    expect(answer).toEqual({ seq: 1, result: { n: 1, at: new Date(5) } })
    expect(answer.result.at).toBeInstanceOf(Date)
    expect(await sync.outbox.list()).toEqual([])
    await sync.close()
  })

  it('resolves with result null and with result undefined', async () => {
    const { make } = setupResults()
    const sync = make()
    const empty = await sync.mutate.empty({ id: 'a' })
    expect(empty).toEqual({ seq: 1, result: null })
    expect(empty.result).toBeNull()
    const none = await sync.mutate.none({ id: 'a' })
    expect(none).toEqual({ seq: 2, result: undefined })
    expect(Object.hasOwn(none, 'result')).toBe(true)
    await sync.close()
  })

  it('rejects with result_too_large when the server sent tooLarge', async () => {
    const { make } = setupResults()
    const sync = make()
    const err = await sync.mutate.big({ id: 'a' }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(SyncError)
    expect(err).toMatchObject({ code: 'result_too_large' })
    expect((err as SyncError).message).toBe('the result of mutation #1 was not stored: too large or not encodable; the mutation ran')
    expect(await sync.outbox.list()).toEqual([])
    expect(await sync.rejected.list()).toEqual([])
    await sync.close()
  })

  it('delivers the result to the owning tab when another tab sent it', async () => {
    const { make, server } = setupResults()
    const name = uniqueName()
    const bTransport = inProcessTransport(server, { user: 'u1' })
    const a = make(name)
    const b = make(name, bTransport)
    await Promise.all([a.ready, b.ready])
    await b.mutate.add({ id: 'b', title: 'B' })
    bTransport.hold()
    const bPush = b.push()
    await vi.waitFor(() => expect(bTransport.pending()).toHaveLength(1))
    const stamping = a.mutate.stamp({ n: 7 })
    await vi.waitFor(async () => expect((await a.outbox.list()).map((r) => r.seq)).toEqual([1, 2]))
    await bTransport.release(bTransport.pending()[0].id, 'deliver')
    await vi.waitFor(() => expect(bTransport.pending()).toHaveLength(1))
    expect(bTransport.pushCalls.at(-1)).toMatchObject({ seq: 2, name: 'notes/stamp', online: true })
    await bTransport.release(bTransport.pending()[0].id, 'deliver')
    await bPush
    const answer = await stamping
    expect(answer).toEqual({ seq: 2, result: { n: 7, at: new Date(5) } })
    expect(answer.result.at).toBeInstanceOf(Date)
    await Promise.all([a.close(), b.close()])
  })

  it('sends online: true only for online rows', async () => {
    const { make, transport } = setupResults()
    const sync = make()
    await sync.mutate.add({ id: 'a', title: 'A' })
    await sync.mutate.stamp({ n: 1 })
    expect(transport.pushCalls).toHaveLength(2)
    expect(transport.pushCalls[0]).toMatchObject({ seq: 1, name: 'notes/add' })
    expect(Object.hasOwn(transport.pushCalls[0], 'online')).toBe(false)
    expect(transport.pushCalls[1]).toMatchObject({ seq: 2, name: 'notes/stamp', online: true })
    await sync.close()
  })

  it('still resolves a queued mutation with its seq', async () => {
    const { make } = setupResults()
    const sync = make()
    expect(await sync.mutate.add({ id: 'a', title: 'A' })).toBe(1)
    await sync.close()
  })

  it('a cancel carries no online field', async () => {
    const { make, transport } = setupResults()
    const sync = make()
    transport.hold()
    const stamping = sync.mutate.stamp({ n: 1 })
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'drop-response')
    await expect(stamping).rejects.toMatchObject({ code: 'outcome_unknown' })
    const pushing = sync.push()
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'deliver')
    await pushing
    expect(transport.pushCalls[1]).toMatchObject({ seq: 1, cancel: true })
    expect(Object.hasOwn(transport.pushCalls[1], 'online')).toBe(false)
    expect(await sync.outbox.list()).toEqual([])
    await sync.close()
  })
})

describe('holdLock', () => {
  it('holds a name in this process until released', async () => {
    const release = holdLock('hold-test')
    expect(await isHeld('hold-test')).toBe(true)
    release()
    expect(await isHeld('hold-test')).toBe(false)
  })

  it('requests the lock through navigator.locks and asks query() for names held elsewhere', async () => {
    let granted: Promise<unknown> | undefined
    const request = vi.fn((_name: string, fn: () => Promise<unknown>) => (granted = fn()))
    const query = vi.fn(async () => ({ held: [{ name: 'other-tab' }], pending: [] }))
    vi.stubGlobal('navigator', { locks: { request, query } })
    const release = holdLock('web-lock')
    await vi.waitFor(() => expect(request).toHaveBeenCalledWith('web-lock', expect.any(Function)))
    expect(await isHeld('other-tab')).toBe(true)
    expect(await isHeld('nobody')).toBe(false)
    let done = false
    void granted!.then(() => (done = true))
    await Promise.resolve()
    expect(done).toBe(false)
    release()
    await vi.waitFor(() => expect(done).toBe(true))
  })
})

describe('a pull while a mutation of the client runs', () => {
  it('ends quietly: no error, the round runs again once the push settles', async () => {
    const source = memorySource<Ctx, Note>({ visible: () => true })
    let open!: () => void
    const running = new Promise<void>((r) => (open = r))
    let started = false
    const server = createSyncServer<Ctx>({
      identify: (ctx) => ctx.user,
      sources: { notes: source },
      journal: memoryJournal(),
      onError: () => {},
      mutations: {
        async 'notes/pay'() {
          started = true
          await running
          source.put({ _id: 'paid', title: 'paid' })
        },
      },
    })
    const transport = inProcessTransport(server, { user: 'u1' })
    const sync = createSync({ name: uniqueName(), collections: { notes }, mutations, transport, engine: mingoEngine(), autoStart: false, pollInterval: 200_000 })
    sync.start()
    await vi.waitFor(() => expect(sync.status.current.lastSyncedAt).not.toBeNull())
    const before = sync.status.current.lastSyncedAt
    transport.hold()
    // A scheduled round (a server signal) sends its pull; the online mutation's push starts its handler first.
    transport.signal()
    await vi.waitFor(() => expect(transport.pending().some((c) => c.op === 'pull')).toBe(true))
    const paying = sync.mutate.pay({ amount: 7 })
    await vi.waitFor(() => expect(transport.pending().some((c) => c.op === 'push')).toBe(true))
    const release = (op: string) => transport.release(transport.pending().find((c) => c.op === op)!.id, 'deliver')
    const pushed = release('push')
    await vi.waitFor(() => expect(started).toBe(true))
    await release('pull') // answered busy
    await new Promise((r) => setTimeout(r, 20))
    expect(sync.status.current.error).toBeNull()
    expect(sync.status.current.syncing).toBe(false)
    expect(sync.status.current.lastSyncedAt).toBe(before)
    expect(await sync.collections.notes.findOneAsync('paid')).toBeUndefined()
    open()
    await pushed
    await paying
    // The round runs again after the push settles, without waiting for the poll.
    await vi.waitFor(async () => {
      for (const call of transport.pending()) await transport.release(call.id, 'deliver')
      expect(await sync.collections.notes.findOneAsync('paid')).toBeDefined()
    })
    expect(sync.status.current.error).toBeNull()
    expect(sync.status.current.lastSyncedAt).not.toBe(before)
    await sync.close()
  })

  it('a manual pull that meets it resolves', async () => {
    const source = memorySource<Ctx, Note>({ visible: () => true })
    let open!: () => void
    const running = new Promise<void>((r) => (open = r))
    const journal = memoryJournal()
    const server = createSyncServer<Ctx>({
      identify: (ctx) => ctx.user,
      sources: { notes: source },
      journal,
      onError: () => {},
      mutations: { 'notes/pay': () => running },
    })
    const transport = inProcessTransport(server, { user: 'u1' })
    const sync = createSync({ name: uniqueName(), collections: { notes }, mutations, transport, engine: mingoEngine(), autoStart: false })
    await sync.pull()
    // Another instance of this client runs a mutation (its claim is in the journal).
    const outbox = (await sync.outbox.list()) as unknown[]
    expect(outbox).toEqual([])
    const clientId = transport.calls[0].clientId
    expect(await journal.begin(clientId, 'u1', 1)).toEqual({ state: 'run' })
    await expect(sync.pull()).resolves.toBeUndefined()
    expect(sync.status.current.error).toBeNull()
    open()
    await sync.close()
  })
})
