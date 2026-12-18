import { describe, expect, it } from 'vitest'
import { mongoSource } from '../src/server-mongo/mongo-source'
import { mongoNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tracked } from '../src/server-mongo/tracked'
import { createSyncServer, memoryJournal } from '../src/server/index'
import { createSync } from './support/create-sync'
import { defineCollection } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { inProcessTransport } from './support/in-process-transport'
import { useMongo } from './support/mongo'
import type { Document } from 'mongodb'

type Ctx = { user: string }
type Note = { _id: string; owner: string; scope: string; title: string; n?: number }

const freshDb = useMongo()
const LAG = 10_000
const tick = () => new Promise((r) => setTimeout(r, 10))

/** One client of a mongoSource with the default `lagMs`; server, source, journal and removal log share one clock. */
async function setup(name: string, pullLimit?: number) {
  const db = freshDb()
  const clock = { now: Date.UTC(2026, 0, 1) }
  const now = () => clock.now
  const collection = db.collection('notes')
  const removals = mongoRemovals(db, { now })
  await removals.ensureIndexes()
  const source = mongoSource<Ctx, Note>({
    collection,
    accessField: 'owner',
    access: (ctx) => [ctx.user],
    scope: (s) => ({ scope: s }),
    membershipFields: ['scope'],
    removals,
    numbers: mongoNumbers(db),
    now,
    writes: { allow: () => true },
  })
  for (const key of source.requiredIndexes()) await collection.createIndex(key)
  const server = createSyncServer<Ctx>({
    identify: (c) => c.user,
    sources: { notes: source },
    journal: memoryJournal({ now }),
    onError: () => {},
  })
  const client = (limit = pullLimit) => {
    const sync = createSync({
      name: `${name}-${Math.random().toString(36).slice(2)}`,
      collections: { notes: defineCollection<Note>({ name: 'notes', scope: true, writes: 'crud' }) },
      transport: inProcessTransport(server, { user: 'u1' }),
      engine: mingoEngine(),
      autoStart: false,
      ...(limit ? { pullLimit: limit } : {}),
    })
    sync.scopes('notes').set(['s1'])
    return sync
  }
  return { clock, sync: client(), client, collection }
}

describe('mongoSource lag: a pull inside lagMs never acknowledges what it held back', () => {
  it('a confirmed remove stays removed when a pull inside lagMs drains the stream', async () => {
    const { clock, sync } = await setup('lag-remove')
    await sync.collections.notes.insertAsync({ _id: 'a', owner: 'u1', scope: 's1', title: 'A' })
    await sync.push()
    clock.now += 2 * LAG
    await sync.pull()
    expect((await sync.collections.notes.find().fetchAsync()).map((d) => d._id)).toEqual(['a'])

    await sync.collections.notes.removeAsync('a')
    await sync.push()
    clock.now += 100
    // The removal event is past the horizon: the stream drains without it.
    await sync.pull()
    expect(await sync.collections.notes.findOneAsync('a')).toBeUndefined()
    clock.now += LAG
    await sync.pull()
    expect(await sync.collections.notes.findOneAsync('a')).toBeUndefined()
    expect(await sync.pending('notes', 'a')).toBe(false)
    await sync.close()
  })

  it('a confirmed update stays when a full page past the horizon ends the stream before its doc', async () => {
    const { clock, sync } = await setup('lag-page', 1)
    await sync.collections.notes.insertAsync({ _id: 'x', owner: 'u1', scope: 's1', title: 'X' })
    await sync.collections.notes.insertAsync({ _id: 'y', owner: 'u1', scope: 's1', title: 'Y' })
    await sync.push()
    clock.now += 2 * LAG
    await sync.pull()
    await sync.collections.notes.updateAsync('x', { $set: { title: 'X2' } })
    await sync.collections.notes.updateAsync('y', { $set: { title: 'Y2' } })
    await sync.push()
    clock.now += 100
    // Page [x] is past the horizon, so the stream ends before y.
    await sync.pull()
    expect((await sync.collections.notes.findOneAsync('y'))?.title).toBe('Y2')
    clock.now += LAG
    await sync.pull()
    expect((await sync.collections.notes.find().fetchAsync()).map((d) => d.title).sort()).toEqual(['X2', 'Y2'])
    expect(await sync.pending('notes', 'y')).toBe(false)
    await sync.close()
  })

  it('a confirmed $inc shows once when a pull inside lagMs drains the stream', async () => {
    const { clock, sync } = await setup('lag-inc')
    await sync.collections.notes.insertAsync({ _id: 'x', owner: 'u1', scope: 's1', title: 'X', n: 0 })
    await sync.push()
    clock.now += 2 * LAG
    await sync.pull()
    await sync.collections.notes.updateAsync('x', { $inc: { n: 1 } })
    await sync.push()
    clock.now += 100
    await sync.pull()
    expect((await sync.collections.notes.findOneAsync('x'))?.n).toBe(1)
    clock.now += LAG
    await sync.pull()
    expect((await sync.collections.notes.findOneAsync('x'))?.n).toBe(1)
    await sync.close()
  })

  it('a round delivers every doc past the horizon, more than pullLimit of them', async () => {
    const { clock, sync, client } = await setup('lag-many')
    const reader = client(2)
    await reader.pull()
    clock.now += 2 * LAG
    for (const id of ['p', 'q', 'r', 's', 't']) await sync.collections.notes.insertAsync({ _id: id, owner: 'u1', scope: 's1', title: id })
    await sync.push()
    clock.now += 100
    await reader.pull()
    expect((await reader.collections.notes.find().fetchAsync()).map((d) => d._id).sort()).toEqual(['p', 'q', 'r', 's', 't'])
    await sync.close()
    await reader.close()
  })

  it('a doc committed late with an old stamp, after a page past the horizon, arrives in the next round', async () => {
    const { clock, sync, client, collection } = await setup('lag-late')
    const reader = client(1)
    await reader.pull()
    clock.now += 2 * LAG
    await sync.collections.notes.insertAsync({ _id: 'p', owner: 'u1', scope: 's1', title: 'P' })
    await sync.collections.notes.insertAsync({ _id: 'q', owner: 'u1', scope: 's1', title: 'Q' })
    await sync.push()
    clock.now += 100
    await reader.pull() // pages past the horizon, then ends at the durable position
    // Stamped before the pages above were read, committed only now (inside the lag window).
    await collection.insertOne({ _id: 'late', owner: 'u1', scope: 's1', title: 'L', updatedAt: new Date(clock.now - 200) } as Document)
    clock.now += 100
    await reader.pull()
    expect((await reader.collections.notes.find().fetchAsync()).map((d) => d._id).sort()).toEqual(['late', 'p', 'q'])
    await sync.close()
    await reader.close()
  })
})

describe('mongoSource lag: the volatile read caps the drain ack', () => {
  it('an edit stamped before the volatile keyset and finished between pages of a round stays after the drain', async () => {
    const db = freshDb()
    const clock = { now: Date.UTC(2026, 0, 1) }
    const now = () => clock.now
    const collection = db.collection('notes')
    const removals = mongoRemovals(db, { now })
    await removals.ensureIndexes()
    const source = mongoSource<Ctx, Note>({
      collection,
      accessField: 'owner',
      access: (ctx) => [ctx.user],
      scope: (s) => ({ scope: s }),
      membershipFields: ['scope'],
      removals,
      numbers: mongoNumbers(db),
      now,
      writes: { allow: () => true },
    })
    for (const key of source.requiredIndexes()) await collection.createIndex(key)
    const server = createSyncServer<Ctx>({ identify: (c) => c.user, sources: { notes: source }, journal: memoryJournal({ now }), onError: () => {} })
    const transport = inProcessTransport(server, { user: 'u1' })
    const sync = createSync({
      name: `lag-volatile-${Math.random().toString(36).slice(2)}`,
      collections: { notes: defineCollection<Note>({ name: 'notes', scope: true, writes: 'crud' }) },
      transport,
      engine: mingoEngine(),
      autoStart: false,
      pullLimit: 1,
    })
    sync.scopes('notes').set(['s1'])
    const writer = tracked(source)
    await writer.insertOne({ _id: 'x', owner: 'u1', scope: 's1', title: 'X' } as Document)
    clock.now += 20_000
    await sync.pull()
    // Another writer: p and q, stamped past the horizon of the next pulls.
    await writer.insertOne({ _id: 'p', owner: 'u1', scope: 's1', title: 'P' } as Document)
    await writer.insertOne({ _id: 'q', owner: 'u1', scope: 's1', title: 'Q' } as Document)
    clock.now += 100
    transport.hold()
    const round = sync.pull().catch(() => {})
    await tick()
    await sync.collections.notes.updateAsync('x', { $set: { title: 'X2' } })
    const pushed = sync.push().catch(() => {})
    await tick()
    const next = async (op: string) => {
      const call = transport.pending().find((c) => c.op === op)
      if (!call) return false
      await transport.release(call.id, 'deliver')
      await tick()
      return true
    }
    await next('pull') // page 1: [p], full and past the horizon: the round goes on from the volatile keyset
    // The push runs on an app server 150 ms behind (inside lagMs): x is stamped before p.
    clock.now -= 150
    await next('push')
    clock.now += 150
    while ((await next('pull')) || (await next('push'))) {}
    await round
    await pushed
    expect((await sync.collections.notes.findOneAsync('x'))?.title).toBe('X2')
    await sync.close()
  })
})
