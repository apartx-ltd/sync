import { describe, expect, it } from 'vitest'
import { createSyncServer, memoryJournal, memorySource } from '../src/server/index'
import { createSync } from '../src/create-sync'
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
    const next = async (op: string) => {
      const p = transport.pending().find((c) => c.op === op)
      if (!p) return false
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
})
