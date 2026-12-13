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
  return { sync, transport, responses }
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
})
