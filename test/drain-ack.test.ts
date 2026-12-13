import { describe, expect, it } from 'vitest'
import { createSyncServer, memoryJournal, memorySource, type Journal } from '../src/server/index'
import { createSync } from './support/create-sync'
import { defineCollection } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { inProcessTransport } from './support/in-process-transport'

type Note = { _id: string; n: number }
const engine = mingoEngine()
const tick = () => new Promise((r) => setTimeout(r, 5))

describe('a stream is acknowledged by the page that drains it', () => {
  it('an effect delivered on a later page of a round shows once after the drain', async () => {
    const source = memorySource<{ user: string }, Note>({ visible: () => true, modify: (d, m) => engine.modify(d, m) as Note })
    source.put({ _id: 'a', n: 0 })
    source.put({ _id: 'x', n: 0 })
    const server = createSyncServer<{ user: string }>({ identify: (c) => c.user, sources: { notes: source }, journal: memoryJournal(), onError: () => {} })
    const transport = inProcessTransport(server, { user: 'u1' })
    const sync = createSync({
      name: `drain-ack-${Math.random().toString(36).slice(2)}`,
      collections: { notes: defineCollection<Note>({ name: 'notes', writes: 'crud' }) },
      transport,
      engine,
      autoStart: false,
      pullLimit: 1,
    })
    await sync.pull()
    transport.hold()
    // The next round has two pages: a, then x.
    source.put({ _id: 'a', n: 5 })
    source.put({ _id: 'x', n: 0 })
    const round = sync.pull().catch(() => {})
    await tick()
    await sync.collections.notes.updateAsync('x', { $inc: { n: 1 } })
    const pushed = sync.push().catch(() => {})
    await tick()
    // Waits for a parked call of `op` up to a bounded deadline: a slow machine may park it after a tick.
    const next = async (op: string) => {
      const deadline = Date.now() + 500
      let p = transport.pending().find((c) => c.op === op)
      while (!p) {
        if (Date.now() > deadline) return false
        await tick()
        p = transport.pending().find((c) => c.op === op)
      }
      await transport.release(p.id, 'deliver')
      await tick()
      return true
    }
    await next('pull') // page 1 (a), read before the update ran
    await next('push') // the update runs: x is n 1 on the server
    while ((await next('pull')) || (await next('push'))) {} // page 2 delivers x with n 1 and drains the stream
    await round
    await pushed
    expect((await sync.collections.notes.findOneAsync('x'))?.n).toBe(1)
    expect(await sync.pending('notes', 'x')).toBe(false)
    await sync.close()
  })

  it('a doc delivered on a page that does not drain carries that page ack: an acked effect shows once', async () => {
    const source = memorySource<{ user: string }, Note>({ visible: () => true, modify: (d, m) => engine.modify(d, m) as Note })
    source.put({ _id: 'x', n: 0 })
    source.put({ _id: 'y', n: 0 })
    const server = createSyncServer<{ user: string }>({ identify: (c) => c.user, sources: { notes: source }, journal: memoryJournal(), onError: () => {} })
    const transport = inProcessTransport(server, { user: 'u1' })
    const sync = createSync({
      name: `page-ack-${Math.random().toString(36).slice(2)}`,
      collections: { notes: defineCollection<Note>({ name: 'notes', writes: 'crud' }) },
      transport,
      engine,
      autoStart: false,
      pullLimit: 1,
    })
    await sync.pull()
    await sync.collections.notes.updateAsync('x', { $inc: { n: 1 } })
    await sync.push()
    expect(await sync.pending('notes', 'x')).toBe(true)
    // The next round has two pages: x (with the effect, ack 1), then y; the second one fails.
    source.put({ _id: 'y', n: 0 })
    transport.failAt(4)
    await sync.pull().catch(() => {})
    expect((await sync.collections.notes.findOneAsync('x'))?.n).toBe(1)
    await sync.close()
  })

  it('a pull while a mutation of the client wrote but is not finished applies nothing: the effect shows once', async () => {
    const source = memorySource<{ user: string }, Note>({ visible: () => true, modify: (d, m) => engine.modify(d, m) as Note })
    source.put({ _id: 'x', n: 0 })
    const inner = memoryJournal()
    let open!: () => void
    const finishing = new Promise<void>((r) => (open = r))
    let gated = true
    // The first finish waits: the handler has written, the journal does not know yet.
    const journal: Journal = {
      ...inner,
      lastSeq: (c, o) => inner.lastSeq(c, o),
      running: (c, o) => inner.running(c, o),
      begin: (c, o, seq) => inner.begin(c, o, seq),
      release: (c, seq) => inner.release(c, seq),
      finish: async (c, seq, outcome) => {
        if (gated) {
          gated = false
          await finishing
        }
        return inner.finish(c, seq, outcome)
      },
    }
    const server = createSyncServer<{ user: string }>({ identify: (c) => c.user, sources: { notes: source }, journal, onError: () => {} })
    const transport = inProcessTransport(server, { user: 'u1' })
    const realPush = transport.push.bind(transport)
    let loseNext = false
    // The push answer is lost: the request runs on, the client sees a network error.
    transport.push = async (req) => {
      if (!loseNext) return realPush(req)
      loseNext = false
      realPush(req).catch(() => {})
      await tick()
      throw new Error('network')
    }
    const sync = createSync({
      name: `finish-window-${Math.random().toString(36).slice(2)}`,
      collections: { notes: defineCollection<Note>({ name: 'notes', writes: 'crud' }) },
      transport,
      engine,
      autoStart: false,
    })
    await sync.pull()
    await sync.collections.notes.updateAsync('x', { $inc: { n: 1 } })
    loseNext = true
    await sync.pull().catch(() => {})
    expect((await sync.collections.notes.findOneAsync('x'))?.n).toBe(1)
    open()
    await tick()
    await sync.push()
    expect((await sync.collections.notes.findOneAsync('x'))?.n).toBe(1)
    await sync.pull()
    expect((await sync.collections.notes.findOneAsync('x'))?.n).toBe(1)
    await sync.close()
  })

  it('a pull whose lastSeq never settles ends quiet: sent effects are not replayed over a page that holds them', async () => {
    const source = memorySource<{ user: string }, Note>({ visible: () => true, modify: (d, m) => engine.modify(d, m) as Note })
    source.put({ _id: 'x', n: 0 })
    const inner = memoryJournal()
    let reads = -1
    // While `reads >= 0`, every lastSeq read answers the next number: 0, 1, 2, 3, 4.
    const journal: Journal = { ...inner, lastSeq: (c, o) => (reads >= 0 ? Promise.resolve(reads++) : inner.lastSeq(c, o)) }
    const server = createSyncServer<{ user: string }>({ identify: (c) => c.user, sources: { notes: source }, journal, onError: () => {} })
    const transport = inProcessTransport(server, { user: 'u1' })
    const sync = createSync({
      name: `unstable-${Math.random().toString(36).slice(2)}`,
      collections: { notes: defineCollection<Note>({ name: 'notes', writes: 'crud' }) },
      transport,
      engine,
      autoStart: false,
      pullLimit: 1,
    })
    await sync.pull()
    for (let i = 0; i < 4; i++) await sync.collections.notes.updateAsync('x', { $inc: { n: 1 } })
    await sync.push()
    expect((await sync.collections.notes.findOneAsync('x'))?.n).toBe(4)
    source.put({ _id: 'y', n: 0 })
    const realPull = transport.pull.bind(transport)
    let pulls = 0
    transport.pull = async (r) => {
      if (++pulls > 1) throw new Error('network')
      return realPull(r)
    }
    reads = 0
    await sync.pull().catch(() => {})
    reads = -1
    expect((await sync.collections.notes.findOneAsync('x'))?.n).toBe(4)
    await sync.close()
  })
})
