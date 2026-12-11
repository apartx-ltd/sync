import { describe, expect, it, vi } from 'vitest'
import type Dexie from 'dexie'
import { defineCollection, defineMutation, type MutationDef } from '../src/define'
import { openDatabase } from '../src/db'
import { mingoEngine } from '../src/engine-mingo'
import { SyncError, SyncRejected, type PushRequest, type PushResponse, type Transport } from '../src/protocol'
import { createSyncServer, memoryJournal } from '../src/server/index'
import { memorySource } from '../src/server/memory-source'
import { enqueue, type WriteDeps } from '../src/write/overlay'
import { pushQueue } from '../src/write/pusher'
import { inProcessTransport } from './support/in-process-transport'

type Ctx = { user: string }
type Note = { _id: string; title: string }

let counter = 0
const dbName = () => `pusher-test-${++counter}-${Math.random().toString(36).slice(2)}`
const defs = [defineCollection<Note>({ name: 'notes' })]

const mutations: Record<string, MutationDef<any>> = {
  add: defineMutation<{ id: string; title: string }>({
    name: 'add',
    async apply(tx, args) {
      await tx.notes.insertAsync({ _id: args.id, title: args.title })
    },
  }),
}

function serverSetup() {
  const notes = memorySource<Ctx, Note>({ visible: () => true })
  const handled: unknown[] = []
  const server = createSyncServer<Ctx>({
    identify: (ctx) => ctx.user,
    sources: { notes },
    journal: memoryJournal(),
    onError: () => {},
    mutations: {
      async add(_ctx, args) {
        const { id, title } = args as { id: string; title: string }
        handled.push(args)
        if (title === 'bad') throw new SyncRejected({ code: 'invalid', message: 'bad title' })
        notes.put({ _id: id, title })
      },
    },
  })
  const transport = inProcessTransport(server, { user: 'u1' })
  return { notes, handled, server, transport }
}

async function setup(name = dbName()): Promise<WriteDeps> {
  const db = await openDatabase(name, defs)
  return { db, defs, engine: mingoEngine(), mutations, now: () => 1 }
}

const ctxFor = (write: WriteDeps, transport: Transport, extra: { attempts?: number; closed?: () => boolean } = {}) => ({
  write,
  transport,
  clientId: 'c1',
  requestTimeout: 1_000,
  attempts: extra.attempts ?? 5,
  isClosed: extra.closed ?? (() => false),
})

const outbox = (db: Dexie) => db.table('_outbox').toArray()
const rejected = (db: Dexie) => db.table('_rejected').toArray()
const ids = async (db: Dexie) => (await db.table('notes').toArray()).map((d) => d._id).sort()

/** A transport whose push answers from `answer`. */
function scripted(answer: (req: PushRequest) => Promise<PushResponse>): Transport & { pushCalls: PushRequest[] } {
  const pushCalls: PushRequest[] = []
  return {
    pushCalls,
    pull: async () => ({ ackedThrough: 0, streams: [] }),
    push: (req) => {
      pushCalls.push(req)
      return answer(req)
    },
  }
}

describe('pushQueue', () => {
  it('sends queued rows in seq order and marks each sent on ok', async () => {
    const write = await setup()
    const { transport, handled } = serverSetup()
    await enqueue(write, 'add', { id: 'a', title: 'A' })
    await enqueue(write, 'add', { id: 'b', title: 'B' })
    const result = await pushQueue(ctxFor(write, transport))
    expect(result).toEqual({ sent: 2 })
    expect(transport.pushCalls.map((c) => [c.clientId, c.seq, c.name])).toEqual([
      ['c1', 1, 'add'],
      ['c1', 2, 'add'],
    ])
    expect((await outbox(write.db)).map((r) => [r.seq, r.sent])).toEqual([
      [1, true],
      [2, true],
    ])
    expect(handled).toEqual([
      { id: 'a', title: 'A' },
      { id: 'b', title: 'B' },
    ])
  })

  it('a rejected middle row moves to _rejected with its reason and its local effect disappears; the rest go', async () => {
    const write = await setup()
    const { transport } = serverSetup()
    await enqueue(write, 'add', { id: 'a', title: 'A' })
    await enqueue(write, 'add', { id: 'b', title: 'bad' })
    await enqueue(write, 'add', { id: 'c', title: 'C' })
    expect(await ids(write.db)).toEqual(['a', 'b', 'c'])

    const result = await pushQueue(ctxFor(write, transport))
    expect(result).toEqual({ sent: 2 })
    expect((await outbox(write.db)).map((r) => [r.seq, r.sent])).toEqual([
      [1, true],
      [3, true],
    ])
    const [row] = await rejected(write.db)
    expect(row).toMatchObject({ seq: 2, name: 'add', args: { id: 'b', title: 'bad' }, reason: { code: 'invalid', message: 'bad title' } })
    expect(typeof row.rejectedAt).toBe('number')
    expect(await ids(write.db)).toEqual(['a', 'c'])
  })

  it('unauthorized stops with the row untouched', async () => {
    const write = await setup()
    const transport = scripted(async () => {
      throw new SyncError('unauthorized')
    })
    await enqueue(write, 'add', { id: 'a', title: 'A' })
    const result = await pushQueue(ctxFor(write, transport))
    expect(result).toMatchObject({ sent: 0, blocked: 'unauthorized' })
    expect(await outbox(write.db)).toEqual([{ seq: 1, name: 'add', args: { id: 'a', title: 'A' }, at: 1 }])
  })

  it('a server error counts an attempt and stops as retry; at the limit the row is rejected as server_error', async () => {
    const write = await setup()
    const transport = scripted(async () => {
      throw new SyncError('retry', 'try later')
    })
    await enqueue(write, 'add', { id: 'a', title: 'A' })
    await enqueue(write, 'add', { id: 'b', title: 'B' })
    const ctx = ctxFor(write, transport, { attempts: 3 })

    expect(await pushQueue(ctx)).toMatchObject({ sent: 0, blocked: 'retry' })
    expect((await outbox(write.db))[0].attempts).toBe(1)
    expect(await pushQueue(ctx)).toMatchObject({ sent: 0, blocked: 'retry' })
    expect((await outbox(write.db))[0].attempts).toBe(2)
    // The third failure reaches the limit: row 1 is rejected, row 2 gets its first attempt.
    expect(await pushQueue(ctx)).toMatchObject({ sent: 0, blocked: 'retry' })
    expect((await rejected(write.db)).map((r) => [r.seq, r.reason])).toEqual([[1, { code: 'server_error', message: 'try later' }]])
    expect((await outbox(write.db)).map((r) => [r.seq, r.attempts])).toEqual([[2, 1]])
    expect(await ids(write.db)).toEqual(['b'])
  })

  it('other SyncErrors count as server errors too', async () => {
    const write = await setup()
    const transport = scripted(async () => {
      throw new SyncError('internal', 'internal error')
    })
    await enqueue(write, 'add', { id: 'a', title: 'A' })
    expect(await pushQueue(ctxFor(write, transport, { attempts: 1 }))).toEqual({ sent: 0 })
    expect((await rejected(write.db)).map((r) => r.reason)).toEqual([{ code: 'server_error', message: 'internal error' }])
  })

  it('a network failure or a timeout stops as network without counting an attempt', async () => {
    const write = await setup()
    await enqueue(write, 'add', { id: 'a', title: 'A' })
    const network = scripted(async () => {
      throw new TypeError('fetch failed')
    })
    expect(await pushQueue(ctxFor(write, network))).toMatchObject({ sent: 0, blocked: 'network' })
    const httpTimeout = scripted(async () => {
      throw new SyncError('internal', 'request timed out')
    })
    expect(await pushQueue(ctxFor(write, httpTimeout))).toMatchObject({ sent: 0, blocked: 'network' })
    const hanging = scripted(() => new Promise<PushResponse>(() => {}))
    const ctx = { ...ctxFor(write, hanging), requestTimeout: 20 }
    expect(await pushQueue(ctx)).toMatchObject({ sent: 0, blocked: 'network' })
    expect((await outbox(write.db))[0].attempts).toBeUndefined()
  })

  it('busy (a handler slower than the timeout) stops as network without an attempt; the row goes once it finishes', async () => {
    const write = await setup()
    const notes = memorySource<Ctx, Note>({ visible: () => true })
    let finish!: () => void
    const slow = new Promise<void>((r) => (finish = r))
    let runs = 0
    const server = createSyncServer<Ctx>({
      identify: (ctx) => ctx.user,
      sources: { notes },
      journal: memoryJournal(),
      onError: () => {},
      mutations: {
        async add() {
          runs++
          await slow
        },
      },
    })
    const transport = inProcessTransport(server, { user: 'u1' })
    await enqueue(write, 'add', { id: 'a', title: 'A' })
    const ctx = { ...ctxFor(write, transport, { attempts: 2 }), requestTimeout: 20 }

    expect(await pushQueue(ctx)).toMatchObject({ sent: 0, blocked: 'network' })
    for (let n = 0; n < 3; n++) {
      const result = await pushQueue(ctx)
      expect(result).toMatchObject({ sent: 0, blocked: 'network' })
      expect(result.error).toMatchObject({ code: 'busy' })
    }
    expect((await outbox(write.db))[0].attempts).toBeUndefined()
    expect(await rejected(write.db)).toEqual([])

    finish()
    await vi.waitFor(async () => expect(await pushQueue(ctx)).toEqual({ sent: 1 }))
    expect(runs).toBe(1)
    expect(await rejected(write.db)).toEqual([])
  })

  it('drop-response: the repeat of the same seq is answered from the journal, the handler ran once', async () => {
    const write = await setup()
    const { transport, handled } = serverSetup()
    await enqueue(write, 'add', { id: 'a', title: 'A' })
    transport.hold()
    const first = pushQueue(ctxFor(write, transport))
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'drop-response')
    expect(await first).toMatchObject({ sent: 0, blocked: 'network' })

    const second = pushQueue(ctxFor(write, transport))
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'deliver')
    expect(await second).toEqual({ sent: 1 })
    expect(transport.pushCalls.map((c) => c.seq)).toEqual([1, 1])
    expect(handled).toHaveLength(1)
  })

  it('two tabs pushing at once send every seq once', async () => {
    const name = dbName()
    const tab1 = await setup(name)
    const tab2 = await setup(name)
    const { transport, handled } = serverSetup()
    await enqueue(tab1, 'add', { id: 'a', title: 'A' })
    await enqueue(tab2, 'add', { id: 'b', title: 'B' })
    await enqueue(tab1, 'add', { id: 'c', title: 'C' })
    const [r1, r2] = await Promise.all([pushQueue(ctxFor(tab1, transport)), pushQueue(ctxFor(tab2, transport))])
    expect(r1.sent + r2.sent).toBe(3)
    expect(transport.pushCalls.map((c) => c.seq)).toEqual([1, 2, 3])
    expect(handled).toHaveLength(3)
  })

  it('stops without writing once closed', async () => {
    const write = await setup()
    let closed = false
    const transport = scripted(async () => {
      closed = true
      return { ok: true }
    })
    await enqueue(write, 'add', { id: 'a', title: 'A' })
    await enqueue(write, 'add', { id: 'b', title: 'B' })
    expect(await pushQueue(ctxFor(write, transport, { closed: () => closed }))).toEqual({ sent: 0 })
    expect(transport.pushCalls).toHaveLength(1)
    expect((await outbox(write.db)).every((r) => !r.sent)).toBe(true)
  })
})
