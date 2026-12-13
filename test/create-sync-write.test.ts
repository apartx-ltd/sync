import { afterEach, describe, expect, it, vi } from 'vitest'
import { defineCollection, defineMutation } from '../src/define'
import { createSync } from './support/create-sync'
import { mingoEngine } from '../src/engine-mingo'
import { SyncError, SyncRejected, type PullResponse, type Transport } from '../src/protocol'
import { createSyncServer, memoryJournal } from '../src/server/index'
import { memorySource } from '../src/server/memory-source'
import type { OutboxRow, RejectedRow } from '../src/write/overlay'
import { inProcessTransport } from './support/in-process-transport'

type Note = { _id: string; owner: string; title: string }
type Ctx = { user: string }

let counter = 0
const uniqueName = () => `create-sync-write-${++counter}-${Math.random().toString(36).slice(2)}`

const notesV1 = defineCollection<Note>({ name: 'notes' })
const mutations = {
  add: defineMutation<{ id: string; title: string }>({
    name: 'notes/add',
    async apply(tx, args) {
      await tx.notes.insertAsync({ _id: args.id, owner: 'u1', title: args.title })
    },
  }),
  rename: defineMutation<{ id: string; title: string }>({
    name: 'notes/rename',
    async apply(tx, args) {
      await tx.notes.updateAsync(args.id, { $set: { title: args.title } })
    },
  }),
}

function setup() {
  const notes = memorySource<Ctx, Note>({ visible: (ctx, _scope, doc) => doc.owner === ctx.user })
  const handled: unknown[] = []
  const server = { reject: false }
  const syncServer = createSyncServer<Ctx>({
    identify: (ctx) => ctx.user,
    sources: { notes },
    journal: memoryJournal(),
    onError: () => {},
    mutations: {
      async 'notes/add'(ctx, args) {
        handled.push(args)
        if (server.reject) throw new SyncRejected({ code: 'invalid', message: 'not now' })
        const { id, title } = args as { id: string; title: string }
        notes.put({ _id: id, owner: ctx.user, title })
      },
      async 'notes/rename'(ctx, args) {
        handled.push(args)
        const { id, title } = args as { id: string; title: string }
        notes.put({ _id: id, owner: ctx.user, title })
      },
    },
  })
  const transport = inProcessTransport(syncServer, { user: 'u1' })
  const make = (name = uniqueName(), o: { notes?: typeof notesV1; autoStart?: boolean; transport?: Transport } = {}) =>
    createSync({
      name,
      collections: { notes: o.notes ?? notesV1 },
      mutations,
      transport: o.transport ?? transport,
      engine: mingoEngine(),
      autoStart: o.autoStart ?? false,
    })
  return { notes, handled, server, transport, make }
}

const titles = async (sync: ReturnType<ReturnType<typeof setup>['make']>) =>
  (await sync.collections.notes.find({}, { sort: { _id: 1 } }).fetchAsync()).map((d) => `${d._id}:${d.title}`)

afterEach(() => vi.restoreAllMocks())

describe('createSync write path', () => {
  it('mutate offline: the doc is on screen at once and pending; back online, pull() empties the queue', async () => {
    const { transport, make, handled } = setup()
    const sync = make()
    transport.failAlways(true)
    expect(await sync.mutate.add({ id: 'a', title: 'A' })).toBe(1)
    expect(await titles(sync)).toEqual(['a:A'])
    expect(await sync.pending('notes', 'a')).toBe(true)
    expect(await sync.pending('notes', 'b')).toBe(false)
    await vi.waitFor(() => expect(sync.status.current.pending).toBe(1))
    await expect(sync.pull()).rejects.toThrow('network')
    expect(handled).toEqual([])

    transport.failAlways(false)
    await sync.pull()
    expect(handled).toEqual([{ id: 'a', title: 'A' }])
    expect(await sync.outbox.list()).toEqual([])
    expect(await sync.pending('notes', 'a')).toBe(false)
    expect(await titles(sync)).toEqual(['a:A'])
    await vi.waitFor(() => expect(sync.status.current.pending).toBe(0))
    await sync.close()
  })

  it('pull() pushes first, then reads, also when the push is blocked', async () => {
    const { transport, make } = setup()
    const sync = make()
    await sync.mutate.add({ id: 'a', title: 'A' })
    await sync.pull()
    expect(transport.sequence).toEqual(['push', 'pull'])
    await sync.close()

    // A push that cannot get through does not stop the read; pull() still rejects with its error.
    const pullCalls = transport.calls.length
    const stuck = make(uniqueName(), {
      transport: { ...transport, pull: (req) => transport.pull(req), push: async () => { throw new Error('push down') } },
    })
    await stuck.mutate.add({ id: 'b', title: 'B' })
    await expect(stuck.pull()).rejects.toThrow('push down')
    expect(transport.calls.length).toBe(pullCalls + 1)
    await stuck.close()
  })

  it('the scheduler sends a mutation right after mutate', async () => {
    const { make, handled } = setup()
    const sync = make(uniqueName(), { autoStart: true })
    await sync.ready
    await sync.mutate.add({ id: 'a', title: 'A' })
    await vi.waitFor(() => expect(handled).toEqual([{ id: 'a', title: 'A' }]))
    await vi.waitFor(async () => expect(await sync.outbox.list()).toEqual([]))
    await sync.close()
  })

  it('outbox.subscribe and status.pending follow the queue; push() sends it', async () => {
    const { make } = setup()
    const sync = make()
    const seen: OutboxRow[][] = []
    const off = sync.outbox.subscribe((rows) => seen.push(rows))
    await sync.mutate.add({ id: 'a', title: 'A' })
    await vi.waitFor(() => expect(seen.at(-1)?.map((r) => r.seq)).toEqual([1]))
    await sync.push()
    await vi.waitFor(() => expect(seen.at(-1)?.map((r) => r.sent)).toEqual([true]))
    expect(sync.status.current.pending).toBe(0)
    off()
    await sync.close()
  })

  it('push() throws the network error', async () => {
    const { transport, make } = setup()
    const sync = make()
    await sync.mutate.add({ id: 'a', title: 'A' })
    transport.failAlways(true)
    await expect(sync.push()).rejects.toThrow('network')
    await sync.close()
  })

  it('a reopened instance with a non-empty queue shows the mutation, also after a version clear, and sends it', async () => {
    const { transport, make, handled } = setup()
    const name = uniqueName()
    const first = make(name)
    await first.mutate.add({ id: 'a', title: 'A' })
    await first.close()

    const second = make(name, { notes: defineCollection<Note>({ name: 'notes', version: 2 }) })
    await second.ready
    expect(await titles(second)).toEqual(['a:A'])
    expect(await second.pending('notes', 'a')).toBe(true)
    await vi.waitFor(() => expect(second.status.current.pending).toBe(1))
    await second.pull()
    expect(handled).toEqual([{ id: 'a', title: 'A' }])
    expect(transport.pushCalls.map((c) => c.seq)).toEqual([1])
    expect(await second.outbox.list()).toEqual([])
    await second.close()
  })

  it('a rejected mutation lands in rejected; retry queues it again with a new seq, discard drops it', async () => {
    const { make, server, handled } = setup()
    const sync = make()
    const seenRejected: RejectedRow[][] = []
    const off = sync.rejected.subscribe((rows) => seenRejected.push(rows))
    server.reject = true
    await sync.mutate.add({ id: 'a', title: 'A' })
    await sync.pull()
    expect(await titles(sync)).toEqual([])
    const [row] = await sync.rejected.list()
    expect(row).toMatchObject({ seq: 1, name: 'notes/add', reason: { code: 'invalid', message: 'not now' } })
    await vi.waitFor(() => expect(seenRejected.at(-1)?.map((r) => r.seq)).toEqual([1]))

    const seq = await sync.rejected.retry(1)
    expect(seq).toBe(2)
    expect(await sync.rejected.list()).toEqual([])
    expect(await titles(sync)).toEqual(['a:A'])
    expect((await sync.outbox.list()).map((r) => [r.seq, r.name, r.args])).toEqual([[2, 'notes/add', { id: 'a', title: 'A' }]])
    server.reject = false
    await sync.pull()
    expect(handled).toEqual([
      { id: 'a', title: 'A' },
      { id: 'a', title: 'A' },
    ])
    expect(await sync.outbox.list()).toEqual([])
    expect(await titles(sync)).toEqual(['a:A'])

    server.reject = true
    await sync.mutate.add({ id: 'b', title: 'B' })
    await sync.pull()
    expect((await sync.rejected.list()).map((r) => r.seq)).toEqual([3])
    await sync.rejected.discard(3)
    expect(await sync.rejected.list()).toEqual([])
    await expect(sync.rejected.retry(3)).rejects.toMatchObject({ code: 'bad_request' })
    off()
    await sync.close()
  })

  it('an unknown mutation is a type error and bad_request at runtime', async () => {
    const { make } = setup()
    const sync = make()
    // @ts-expect-error: no such mutation
    await expect(sync.mutate.nope({})).rejects.toMatchObject({ code: 'bad_request' })
    // @ts-expect-error: wrong args
    const wrong = () => sync.mutate.add({ id: 1 })
    expect(typeof wrong).toBe('function')
    await sync.close()
  })

  it('mutations without transport.push are refused', () => {
    const pullOnly: Transport = { pull: async () => ({ ackedThrough: 0, streams: [] }) }
    expect(() =>
      createSync({ name: uniqueName(), collections: { notes: notesV1 }, mutations, transport: pullOnly, engine: mingoEngine() }),
    ).toThrow(SyncError)
  })

  it('close() in the middle of a push leaves no unhandled rejection', async () => {
    const { transport, make } = setup()
    const unhandled = vi.fn()
    process.on('unhandledRejection', unhandled)
    try {
      const sync = make()
      await sync.mutate.add({ id: 'a', title: 'A' })
      transport.hold()
      const pulling = sync.pull()
      const pushing = sync.push()
      await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
      await sync.close()
      await transport.release(transport.pending()[0].id, 'deliver')
      await expect(pulling).resolves.toBeUndefined()
      await pushing.catch(() => {})
      await new Promise((resolve) => setTimeout(resolve, 20))
      expect(unhandled).not.toHaveBeenCalled()
    } finally {
      process.off('unhandledRejection', unhandled)
    }
  })
})

describe('createSync write path: confirmations found by the simulator', () => {
  type Counter = { _id: string; scope: string; n: number }
  const counters = defineCollection<Counter>({ name: 'counters', scope: true })
  const counterMutations = {
    bump: defineMutation<{ id: string }>({
      name: 'bump',
      async apply(tx, args) {
        await tx.counters.updateAsync(args.id, { $inc: { n: 1 } })
      },
    }),
  }

  function counterSetup() {
    const source = memorySource<Ctx, Counter>({ visible: (_ctx, scope, doc) => doc.scope === scope })
    const docs = new Map<string, Counter>()
    const put = (doc: Counter) => {
      docs.set(doc._id, doc)
      source.put(doc)
    }
    const server = createSyncServer<Ctx>({
      identify: (ctx) => ctx.user,
      sources: { counters: source },
      journal: memoryJournal(),
      onError: () => {},
      mutations: {
        async bump(_ctx, args) {
          const doc = docs.get((args as { id: string }).id)
          if (doc) put({ ...doc, n: doc.n + 1 })
        },
      },
    })
    const transport = inProcessTransport(server, { user: 'u1' })
    const sync = createSync({
      name: uniqueName(),
      collections: { counters },
      mutations: counterMutations,
      transport,
      engine: mingoEngine(),
      autoStart: false,
    })
    return { put, transport, sync }
  }

  /** Lets parked calls reach the gate. */
  const tick = () => new Promise((resolve) => setTimeout(resolve, 20))

  it('a push confirmed after its lost response rebases: a caught-up doc shows the effect once', async () => {
    const { put, transport, sync } = counterSetup()
    put({ _id: 'x', scope: 'a', n: 0 })
    sync.scopes('counters').set(['a'])
    await sync.pull()
    await sync.mutate.bump({ id: 'x' })

    // The push runs on the server, but its response is lost.
    transport.hold()
    const lost = sync.push().catch(() => {})
    await tick()
    await transport.release(transport.pending()[0].id, 'drop-response')
    await lost

    // A round drains with the server doc (n = 1) and acked = 1; the row looks unsent, so it is replayed on top.
    const round = sync.pull().catch(() => {})
    await tick()
    await transport.release(transport.pending()[0].id, 'drop-request') // the push before the round
    await tick()
    await transport.release(transport.pending()[0].id, 'deliver')
    await round
    expect((await sync.collections.counters.findOneAsync('x'))?.n).toBe(2)

    // The repeated push is answered ok: the row is sent and its doc caught up, so the effect is not replayed.
    const again = sync.push()
    await tick()
    await transport.release(transport.pending()[0].id, 'deliver')
    await again
    expect((await sync.outbox.list()).map((r) => r.sent)).toEqual([true])
    expect((await sync.collections.counters.findOneAsync('x'))?.n).toBe(1)
    await sync.close()
  })

  it('a stream reset keeps its acked: a confirmed effect is not replayed before the stream drains again', async () => {
    const { put, transport, sync } = counterSetup()
    const n = async () => (await sync.collections.counters.findOneAsync('x'))?.n
    put({ _id: 'x', scope: 'a', n: 0 })
    sync.scopes('counters').set(['a'])
    await sync.pull()
    await sync.mutate.bump({ id: 'x' })

    // As above: the push's response is lost, a round drains stream a (acked = 1), the repeated push confirms.
    transport.hold()
    const lost = sync.push().catch(() => {})
    await tick()
    await transport.release(transport.pending()[0].id, 'drop-response')
    await lost
    const round = sync.pull().catch(() => {})
    await tick()
    await transport.release(transport.pending()[0].id, 'drop-request')
    await tick()
    await transport.release(transport.pending()[0].id, 'deliver')
    await round
    const again = sync.push()
    await tick()
    await transport.release(transport.pending()[0].id, 'deliver')
    await again
    expect(await n()).toBe(1)

    // A server doc the client lacks: resync resets stream a at once; its round's pull stays parked.
    put({ _id: 'y', scope: 'a', n: 0 })
    const resync = sync.resync('counters').catch(() => {})
    for (let i = 0; i < 3; i++) {
      await tick()
      await transport.release(transport.pending()[0].id, 'deliver') // total, buckets, ids
    }
    await tick()
    expect(transport.pending().map((c) => c.op)).toEqual(['pull'])
    expect(await n()).toBe(1)

    // A rebase before stream a drains again: the first bump stays caught up, only the second is new.
    await sync.mutate.bump({ id: 'x' })
    const second = sync.push()
    await tick()
    await transport.release(transport.pending().find((c) => c.op === 'push')!.id, 'deliver')
    await second
    expect(await n()).toBe(2)

    for (const c of transport.pending()) await transport.release(c.id, 'deliver')
    await resync
    expect(await n()).toBe(2)
    await sync.close()
  })

  it('a server reset keeps acked: a confirmed effect is not replayed before the stream drains again', async () => {
    // A scripted server: one counter x in scope a; pushes apply once per seq.
    let n = 0
    const applied = new Set<number>()
    const pushModes: ('ok' | 'lost' | 'fail')[] = ['lost', 'fail', 'ok', 'ok']
    const x = () => ({ id: 'x', doc: { _id: 'x', scope: 'a', n } })
    const pulls: (() => PullResponse)[] = [
      () => ({ ackedThrough: 0, streams: [{ changes: [x()], checkpoint: 1, hasMore: false }] }),
      () => ({ ackedThrough: 1, streams: [{ changes: [x()], checkpoint: 2, hasMore: false }] }),
      // The server resets stream a; the first page of the pull from null does not drain it.
      () => ({ ackedThrough: 1, streams: [{ changes: [], checkpoint: null, hasMore: true, reset: true }] }),
    ]
    const transport: Transport = {
      async pull() {
        const next = pulls.shift()
        if (!next) throw new Error('network')
        return next()
      },
      async push(req) {
        const mode = pushModes.shift() ?? 'ok'
        if (mode === 'fail') throw new Error('network')
        if (!applied.has(req.seq)) {
          applied.add(req.seq)
          n += 1
        }
        if (mode === 'lost') throw new Error('network')
        return { ok: true }
      },
    }
    const sync = createSync({
      name: uniqueName(),
      collections: { counters },
      mutations: counterMutations,
      transport,
      engine: mingoEngine(),
      autoStart: false,
    })
    const shown = async () => (await sync.collections.counters.findOneAsync('x'))?.n
    sync.scopes('counters').set(['a'])
    await sync.pull()

    // Bump #1 runs on the server but its response is lost; a round drains stream a (acked = 1) with the row
    // unsent; the repeated push confirms it. The row stays queued and x is caught up.
    await sync.mutate.bump({ id: 'x' })
    await sync.push().catch(() => {})
    await sync.pull().catch(() => {})
    await sync.push()
    expect(await shown()).toBe(1)

    // The reset page is a rebase; the round's next page fails, so stream a does not drain again.
    await sync.pull().catch(() => {})
    expect(await shown()).toBe(1)

    // A later rebase before the drain: bump #2 is confirmed (server n = 2).
    await sync.mutate.bump({ id: 'x' })
    await sync.push()
    expect(n).toBe(2)
    expect(await shown()).toBe(2)
    await sync.close()
  })

  it('with no active scope, a round still confirms sent mutations; with none sent it sends no request', async () => {
    const { put, transport, sync } = counterSetup()
    put({ _id: 'x', scope: 'a', n: 0 })
    await sync.pull()
    expect(transport.calls).toEqual([])

    await sync.mutate.bump({ id: 'x' })
    await sync.pull()
    expect(transport.calls.map((c) => c.streams)).toEqual([[]])
    expect(await sync.outbox.list()).toEqual([])
    await sync.close()
  })
})
