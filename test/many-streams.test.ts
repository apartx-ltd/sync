import { afterEach, describe, expect, it } from 'vitest'
import { defineCollection } from '../src/define'
import { createSync } from './support/create-sync'
import { mingoEngine } from '../src/engine-mingo'
import type { PullResponse } from '../src/protocol'
import { createSyncServer } from '../src/server/index'
import { memorySource } from '../src/server/memory-source'
import { inProcessTransport } from './support/in-process-transport'

type Message = { _id: string; owner: string; thread: string; n: number }
type Ctx = { user: string }

const SCOPES = 300
const PER_SCOPE = 20

const collections = {
  messages: defineCollection<Message>({ name: 'messages', scope: true, indexes: [{ thread: 1 }] }),
}

function setup() {
  const messages = memorySource<Ctx, Message>({
    visible: (ctx, scope, doc) => doc.owner === ctx.user && doc.thread === scope,
  })
  const threads = Array.from({ length: SCOPES }, (_, i) => `thread-${i}`)
  for (const thread of threads) {
    for (let n = 0; n < PER_SCOPE; n++) messages.put({ _id: `${thread}-${n}`, owner: 'u1', thread, n })
  }
  // Default server limits; the client uses its default maxStreamsPerRequest (100).
  const server = createSyncServer<Ctx>({ identify: (ctx) => ctx.user, sources: { messages } })
  const transport = inProcessTransport(server, { user: 'u1' })
  const responses: PullResponse[] = []
  const pull = transport.pull.bind(transport)
  transport.pull = async (req) => {
    const response = await pull(req)
    responses.push(response)
    return response
  }
  const sync = createSync({
    name: `many-streams-${Math.random().toString(36).slice(2)}`,
    collections,
    transport,
    engine: mingoEngine(),
    autoStart: false,
  })
  sync.scopes('messages').set(threads)
  return { sync, transport, responses, messages, threads }
}

let close: (() => Promise<void>) | undefined
afterEach(async () => {
  await close?.()
  close = undefined
})

// About 1s alone, mostly fake-indexeddb writing 6000 docs; a parallel full run can be several times slower.
describe('many streams', { timeout: 30_000 }, () => {
  it('syncs 300 active scopes with 20 docs each in a bounded number of requests', async () => {
    const { sync, transport } = setup()
    close = () => sync.close()
    await sync.pull()
    expect(await sync.collections.messages.find({}).countAsync()).toBe(SCOPES * PER_SCOPE)
    expect(transport.calls.length).toBeLessThanOrEqual(12)
    expect(transport.calls.every((c) => c.streams.length <= 100)).toBe(true)
  })

  it('a second pull with nothing changed costs exactly 3 requests and applies nothing', async () => {
    const { sync, transport, responses } = setup()
    close = () => sync.close()
    await sync.pull()
    const before = transport.calls.length
    const answered = responses.length
    await sync.pull()
    expect(transport.calls.length - before).toBe(3)
    const changes = responses.slice(answered).flatMap((r) => r.streams.flatMap((s) => s.changes))
    expect(changes).toEqual([])
    expect(await sync.collections.messages.find({}).countAsync()).toBe(SCOPES * PER_SCOPE)
  })

  it('every row carries its server number, and a resync of every stream finds nothing to repair', async () => {
    const { sync, transport, messages, threads } = setup()
    close = () => sync.close()
    await sync.pull()
    // A few docs move on after the pull: the next pull brings their newer numbers.
    for (const t of [0, 150, 299]) messages.put({ _id: `thread-${t}-3`, owner: 'u1', thread: `thread-${t}`, n: 100 })
    await sync.pull()
    const rows = (await sync.collections.messages.find({}).fetchAsync()) as (Message & { _n?: number })[]
    expect(rows.every((r) => typeof r._n === 'number')).toBe(true)
    const server = new Map<string, number>()
    for (const thread of threads) {
      for (const c of (await messages.pull({ user: 'u1' }, { scope: thread, checkpoint: null, limit: 1e9 })).changes) {
        if ('doc' in c) server.set(c.id, c.doc._n as number)
      }
    }
    expect(server.size).toBe(SCOPES * PER_SCOPE)
    expect(rows.filter((r) => r._n !== server.get(r._id))).toEqual([])
    const pulls = transport.calls.length
    const digests = transport.digestCalls.length
    await sync.resync('messages')
    // One total per stream, all matching: no bucket or id request, no reset, so no page brings a doc again.
    const asked = transport.digestCalls.slice(digests)
    expect(asked.length).toBe(SCOPES)
    expect(asked.every((c) => c.want === 'total' && c.token !== undefined)).toBe(true)
    expect(transport.calls.slice(pulls).flatMap((c) => c.streams).every((s) => s.checkpoint !== null)).toBe(true)
  })
})
