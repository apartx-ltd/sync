import { describe, expect, it, vi } from 'vitest'
import { MongoServerError } from 'mongodb'
import { mongoSource, rejection, type MongoSourceOptions } from '../src/server-mongo/mongo-source'
import { TagError } from '../src/server-mongo/tags'
import { steppableNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { memoryJournal } from '../src/server/index'
import { createSyncServer, type Bare } from './support/server'
import { createSync } from './support/create-sync'
import { defineCollection } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { SyncError, type PushRequest } from '../src/protocol'
import { inProcessTransport } from './support/in-process-transport'
import { useMongo } from './support/mongo'

type Ctx = { user: string }
type Note = { _id: string; owner: string; scope: string; title: string; n?: number }

const freshDb = useMongo()
const START = Date.UTC(2026, 0, 1)
const LAG = 10_000

const throwInvalidScope = (): never => {
  throw new SyncError('invalid_scope')
}

async function setup(over: Partial<MongoSourceOptions<Ctx, Note>> = {}) {
  const db = freshDb()
  const clock = { now: START }
  const collection = db.collection('notes')
  const removals = mongoRemovals(db, { now: () => clock.now })
  await removals.ensureIndexes()
  const rules = { deny: new Set<string>() }
  const allow = vi.fn((_ctx: Ctx, op: string, _doc: unknown) => !rules.deny.has(op))
  const source = mongoSource<Ctx, Note>({
    collection,
    access: [{ field: 'owner', values: (ctx) => [ctx.user] }],
    scope: (s) => (s === 's1' || s === 's2' ? { scope: s } : throwInvalidScope()),
    membershipFields: ['scope'],
    removals,
    numbers: steppableNumbers(db),
    now: () => clock.now,
    writes: { allow },
    ...over,
  })
  for (const key of source.requiredIndexes()) await collection.createIndex(key)
  const signals: unknown[] = []
  const server = createSyncServer<Ctx>({
    identify: (ctx) => ctx.user,
    sources: { notes: source },
    journal: memoryJournal(),
    onError: () => {},
    signal: (s) => signals.push(s),
  })
  const settle = () => {
    clock.now += LAG + 1
  }
  const client = (user: string) =>
    createSync({
      name: `mongo-crud-${Math.random().toString(36).slice(2)}`,
      collections: { notes: defineCollection<Note>({ name: 'notes', scope: true, writes: 'crud' }) },
      transport: inProcessTransport(server, { user }),
      engine: mingoEngine(),
      autoStart: false,
    })
  return { db, clock, collection, removals, source, server, settle, client, rules, allow, signals }
}

let seq = 0
const push = (name: string, args: unknown, clientId = 'direct'): Bare<PushRequest> => ({ clientId, seq: ++seq, name, args })
const u1 = { user: 'u1' }
const u2 = { user: 'u2' }

describe('mongoSource CRUD', () => {
  it('a source without writes registers no CRUD mutations', async () => {
    const { server } = await setup({ writes: undefined })
    await expect(server.push(u1, push('notes/insert', { doc: { _id: 'a', owner: 'u1', scope: 's1', title: 'A' } }))).rejects.toMatchObject({
      reason: { code: 'unknown_mutation' },
    })
  })

  it('insert, update, remove through the client reach Mongo with updatedAt, and come back', async () => {
    const { collection, client, settle, signals, clock } = await setup()
    const sync = client('u1')
    sync.scopes('notes').set(['s1'])
    const id = sync.id()
    await sync.collections.notes.insertAsync({ _id: id, owner: 'u1', scope: 's1', title: 'A' })
    await sync.collections.notes.insertAsync({ _id: 'b', owner: 'u1', scope: 's1', title: 'B' })
    await sync.collections.notes.updateAsync(id, { $set: { title: 'A2' }, $inc: { n: 2 } })
    await sync.collections.notes.removeAsync('b')
    await sync.push()
    expect(await sync.rejected.list()).toEqual([])
    const stored = await collection.find({}).toArray()
    expect(stored).toEqual([
      { _id: id, owner: 'u1', scope: 's1', title: 'A2', n: 2, updatedAt: new Date(clock.now), _n: expect.any(Number), _tags: ['owner:u1'], _tv: 1 },
    ])
    expect(signals).toContainEqual({ collection: 'notes', keys: ['owner:u1'] })
    settle()
    await sync.pull()
    const local = await sync.collections.notes.find().fetchAsync()
    expect(local.map((d) => [d._id, d.title, d.n])).toEqual([[id, 'A2', 2]])
    await sync.close()
  })

  it('allow denies with forbidden; a repeated insert of an own id is a no-op', async () => {
    const { collection, server, rules, allow } = await setup()
    expect(await server.push(u1, push('notes/insert', { doc: { _id: 'a', owner: 'u1', scope: 's1', title: 'A' } }))).toEqual({ ok: true })
    expect(await server.push(u1, push('notes/insert', { doc: { _id: 'a', owner: 'u1', scope: 's1', title: 'X' } }))).toEqual({ ok: true })
    expect(allow).toHaveBeenCalledTimes(1)
    expect(allow.mock.calls[0][2]).toMatchObject({ _id: 'a', title: 'A' })
    rules.deny.add('update').add('remove').add('insert')
    for (const [name, args] of [
      ['notes/update', { id: 'a', modifier: { $set: { title: 'x' } } }],
      ['notes/remove', { id: 'a' }],
      ['notes/insert', { doc: { _id: 'c', owner: 'u1', scope: 's1', title: 'C' } }],
    ] as const) {
      await expect(server.push(u1, push(name, args))).rejects.toMatchObject({ reason: { code: 'forbidden' } })
    }
    expect(await collection.find({}, { projection: { title: 1 } }).toArray()).toEqual([{ _id: 'a', title: 'A' }])
  })

  it('rejects $where, $rename, a $-segment, and the access, updatedAt and removedAt fields with forbidden_field', async () => {
    const { collection, server } = await setup({ removedAt: 'removedAt' })
    await server.push(u1, push('notes/insert', { doc: { _id: 'a', owner: 'u1', scope: 's1', title: 'A' } }))
    for (const modifier of [
      { $where: 'true' },
      { $rename: { title: 't' } },
      { $set: { 'a.$b': 1 } },
      { $set: { owner: 'u2' } },
      { $set: { 'owner.x': 1 } },
      { $set: { _tags: ['owner:u1'] } },
      { $unset: { _tv: '' } },
      { $set: { '_tags.0': 'owner:u2' } },
      { $unset: { updatedAt: '' } },
      { $set: { removedAt: new Date() } },
      { $set: { _id: 'b' } },
    ]) {
      await expect(server.push(u1, push('notes/update', { id: 'a', modifier }))).rejects.toMatchObject({
        reason: { code: 'forbidden_field' },
      })
    }
    await expect(
      server.push(u1, push('notes/insert', { doc: { _id: 'c', owner: 'u1', scope: 's1', title: 'C', removedAt: new Date() } })),
    ).rejects.toMatchObject({ reason: { code: 'forbidden_field' } })
    expect(await collection.find({}, { projection: { _id: 1, owner: 1, title: 1 } }).toArray()).toEqual([
      { _id: 'a', owner: 'u1', title: 'A' },
    ])
  })

  it('an update of the access field from the client is rejected and undone locally', async () => {
    const { client } = await setup()
    const sync = client('u1')
    await sync.collections.notes.insertAsync({ _id: 'a', owner: 'u1', scope: 's1', title: 'A' })
    await sync.collections.notes.updateAsync('a', { $set: { owner: 'u2' } })
    await sync.push()
    expect((await sync.rejected.list()).map((r) => [r.name, r.reason.code])).toEqual([['notes/update', 'forbidden_field']])
    expect((await sync.collections.notes.findOneAsync('a'))?.owner).toBe('u1')
    await sync.close()
  })

  it('update and remove of a foreign or a missing id answer ok alike; the foreign doc is untouched', async () => {
    const { collection, server, allow } = await setup()
    await server.push(u2, push('notes/insert', { doc: { _id: 'theirs', owner: 'u2', scope: 's1', title: 'T' } }, 'other'))
    allow.mockClear()
    const before = await collection.findOne({ _id: 'theirs' as any })
    const answers = []
    for (const id of ['theirs', 'none']) {
      answers.push(await server.push(u1, push('notes/update', { id, modifier: { $set: { title: 'x' } } })))
      answers.push(await server.push(u1, push('notes/remove', { id })))
    }
    expect(answers).toEqual([{ ok: true }, { ok: true }, { ok: true }, { ok: true }])
    expect(allow).not.toHaveBeenCalled()
    expect(await collection.findOne({ _id: 'theirs' as any })).toEqual(before)
  })

  it('insert of a foreign id is a conflict; of a doc in another access value forbidden', async () => {
    const { collection, server } = await setup()
    await server.push(u2, push('notes/insert', { doc: { _id: 'theirs', owner: 'u2', scope: 's1', title: 'T' } }, 'other'))
    await expect(server.push(u1, push('notes/insert', { doc: { _id: 'theirs', owner: 'u1', scope: 's1', title: 'X' } }))).rejects.toMatchObject({
      reason: { code: 'conflict' },
    })
    await expect(server.push(u1, push('notes/insert', { doc: { _id: 'new', owner: 'u2', scope: 's1', title: 'X' } }))).rejects.toMatchObject({
      reason: { code: 'forbidden' },
    })
    expect(await collection.countDocuments()).toBe(1)
  })

  it('remove logs a removal and a second client receives deleted', async () => {
    const { removals, client, settle, clock } = await setup()
    const writer = client('u1')
    const reader = client('u1')
    reader.scopes('notes').set(['s1'])
    await writer.collections.notes.insertAsync({ _id: 'a', owner: 'u1', scope: 's1', title: 'A' })
    await writer.push()
    settle()
    await reader.pull()
    expect((await reader.collections.notes.find().fetchAsync()).map((d) => d._id)).toEqual(['a'])

    await writer.collections.notes.removeAsync('a')
    await writer.push()
    const logged = await removals.read('notes', ['owner:u1'], { after: null, limit: 10 })
    expect(logged.ids).toEqual(['a'])
    settle()
    await reader.pull()
    expect(await reader.collections.notes.find().fetchAsync()).toEqual([])
    await writer.close()
    await reader.close()
  })

  it('an update moving a doc out of a scope delivers deleted to a second client of that scope', async () => {
    const { client, settle } = await setup()
    const writer = client('u1')
    const reader = client('u1')
    reader.scopes('notes').set(['s1'])
    await writer.collections.notes.insertAsync({ _id: 'a', owner: 'u1', scope: 's1', title: 'A' })
    await writer.push()
    settle()
    await reader.pull()
    expect((await reader.collections.notes.find().fetchAsync()).map((d) => d._id)).toEqual(['a'])

    await writer.collections.notes.updateAsync('a', { $set: { scope: 's2' } })
    await writer.push()
    expect(await writer.rejected.list()).toEqual([])
    settle()
    await reader.pull()
    expect(await reader.collections.notes.find().fetchAsync()).toEqual([])
    await writer.close()
    await reader.close()
  })

  it('soft removal sets removedAt and the doc is sent as deleted', async () => {
    const { collection, client, settle, clock } = await setup({ removedAt: 'removedAt' })
    const sync = client('u1')
    sync.scopes('notes').set(['s1'])
    await sync.collections.notes.insertAsync({ _id: 'a', owner: 'u1', scope: 's1', title: 'A' })
    await sync.push()
    settle()
    await sync.pull()
    await sync.collections.notes.removeAsync('a')
    await sync.push()
    expect((await collection.findOne({ _id: 'a' as any }))?.removedAt).toEqual(new Date(clock.now))
    settle()
    await sync.pull()
    expect(await sync.collections.notes.find().fetchAsync()).toEqual([])
    await sync.close()
  })

  it('writes are refused at construction for a filter-function source', async () => {
    await expect(
      setup({
        access: undefined,
        removals: undefined,
        filter: (ctx) => ({ owner: ctx.user }),
        accessVersion: (ctx) => ctx.user,
      }),
    ).rejects.toMatchObject({ code: 'bad_request', message: expect.stringMatching(/tag rules/) })
  })

  it('Mongo errors a write causes by its values are rejected as bad_request on the first attempt', async () => {
    const { server, collection } = await setup()
    await collection.createIndex({ title: 1 }, { unique: true })
    await server.push(u1, push('notes/insert', { doc: { _id: 'a', owner: 'u1', scope: 's1', title: 'A' } }))
    await server.push(u1, push('notes/insert', { doc: { _id: 'b', owner: 'u1', scope: 's1', title: 'B' } }))
    for (const modifier of [{ $inc: { title: 1 } }, { $set: { 'title.x': 1 } }, { $set: { title: 'B' } }]) {
      await expect(server.push(u1, push('notes/update', { id: 'a', modifier }))).rejects.toMatchObject({
        reason: { code: 'bad_request' },
      })
    }
    expect((await collection.findOne({ _id: 'a' as any }))?.title).toBe('A')
  })

  it('a value no tag rule can read is rejected as bad_request: an insert writes nothing, an update leaves the doc hidden', async () => {
    const { server, collection } = await setup()
    await expect(server.push(u1, push('notes/insert', { doc: { _id: 'x', owner: { a: 1 }, scope: 's1', title: 'X' } }))).rejects.toMatchObject({
      reason: { code: 'bad_request' },
    })
    expect(await collection.countDocuments()).toBe(0)
    // A client cannot write a field of the rules (protected); a TagError a settle raises maps the same way.
    expect(rejection(new TagError('x'))).toMatchObject({ reason: { code: 'bad_request', message: 'x' } })
  })

  it('a transient Mongo error is retried, not rejected', async () => {
    const { server, collection } = await setup()
    await server.push(u1, push('notes/insert', { doc: { _id: 'a', owner: 'u1', scope: 's1', title: 'A' } }))
    const spy = vi.spyOn(collection, 'findOneAndUpdate')
    spy.mockRejectedValueOnce(new MongoServerError({ message: 'not primary', code: 1234, errorLabels: ['RetryableWriteError'] }))
    spy.mockRejectedValueOnce(new MongoServerError({ message: 'stepdown', code: 11602 }))
    const req = push('notes/update', { id: 'a', modifier: { $set: { title: 'x' } } })
    await expect(server.push(u1, req)).rejects.toMatchObject({ code: 'retry' })
    await expect(server.push(u1, req)).rejects.toMatchObject({ code: 'retry' })
    expect(await server.push(u1, req)).toEqual({ ok: true })
    expect((await collection.findOne({ _id: 'a' as any }))?.title).toBe('x')
  })
})
