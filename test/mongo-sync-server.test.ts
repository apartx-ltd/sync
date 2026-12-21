import { afterEach, describe, expect, it, vi } from 'vitest'
import { mongoSyncServer, type MongoSyncServerOptions } from '../src/server-mongo/mongo-sync-server'
import { PROTOCOL, SyncRejected, type PullRequest, type PushRequest } from '../src/protocol'
import { encode, decode } from '../src/wire'
import { useMongo } from './support/mongo'

type Ctx = { userId: string; projects: string[] }
type Note = { _id: string; projectId: string; title: string; pinned?: boolean }

const freshDb = useMongo()
const notesDef = { name: 'notes', scope: true }
const ctx: Ctx = { userId: 'u1', projects: ['p1', 'p2'] }

let seq = 0
const push = (name: string, args: unknown): PushRequest => ({ v: PROTOCOL, clientId: 'c1', seq: ++seq, name, args })
const pullOf = (scope: string, checkpoint: unknown = null): PullRequest => ({
  v: PROTOCOL,
  clientId: 'c1',
  limit: 100,
  streams: [{ collection: 'notes', scope, checkpoint }],
})

const running: { stop(): Promise<void> }[] = []
afterEach(async () => {
  await Promise.all(running.splice(0).map((s) => s.stop()))
})

function setup(over: Partial<MongoSyncServerOptions<Ctx>> = {}) {
  const db = freshDb()
  const clock = { now: Date.UTC(2026, 0, 1) }
  const signals: unknown[] = []
  const sync = mongoSyncServer<Ctx>({
    db,
    identify: (c) => c.userId,
    signal: (s) => signals.push(s),
    onError: () => {},
    now: () => clock.now,
    ...over,
  })
  running.push(sync)
  return { db, clock, signals, sync }
}

const accessRules = { access: [{ field: 'projectId', values: (c: Ctx) => c.projects }], scope: 'projectId' }

describe('mongoSyncServer', () => {
  it('minApp false is answered upgrade_required through the facade', async () => {
    const { sync } = setup({ minApp: (app) => app === 'new' })
    sync.publish<Note>(notesDef, accessRules)
    await expect(sync.pull(ctx, { ...pullOf('p1'), app: 'old' })).rejects.toMatchObject({ code: 'upgrade_required' })
    await expect(sync.pull(ctx, { ...pullOf('p1'), app: 'new' })).resolves.toBeDefined()
  })

  it('a write through the published object reaches a pull', async () => {
    const { sync } = setup()
    const Notes = sync.publish<Note>(notesDef, accessRules)
    await sync.ensureIndexes()
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
    const res = await sync.pull(ctx, pullOf('p1'))
    expect(res.streams[0].changes.map((c) => c.id)).toEqual(['n1'])
  })

  it('scope as a field name logs a move between scopes', async () => {
    const { sync, clock } = setup()
    const Notes = sync.publish<Note>(notesDef, accessRules)
    await sync.ensureIndexes()
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
    const first = await sync.pull(ctx, pullOf('p1'))
    expect(first.streams[0].changes).toHaveLength(1)
    clock.now += 1000
    await Notes.updateOne({ _id: 'n1' as any }, { $set: { projectId: 'p2' } })
    clock.now += 1000
    const second = await sync.pull(ctx, pullOf('p1', first.streams[0].checkpoint))
    expect(second.streams[0].changes).toEqual([{ id: 'n1', deleted: true }])
  })

  it('a scope field other than the access field logs moves too', async () => {
    const { sync, clock } = setup()
    const Notes = sync.publish<Note & { list: string }>(notesDef, { access: accessRules.access, scope: 'list' })
    await sync.ensureIndexes()
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', list: 'a', title: 't' })
    const first = await sync.pull(ctx, pullOf('a'))
    expect(first.streams[0].changes).toHaveLength(1)
    clock.now += 1000
    await Notes.updateOne({ _id: 'n1' as any }, { $set: { list: 'b' } })
    clock.now += 1000
    const second = await sync.pull(ctx, pullOf('a', first.streams[0].checkpoint))
    expect(second.streams[0].changes).toEqual([{ id: 'n1', deleted: true }])
  })

  it('writes signal the collection with the tags of the doc', async () => {
    const { sync, signals } = setup()
    const Notes = sync.publish<Note>(notesDef, accessRules)
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
    expect(signals).toEqual([{ collection: 'notes', keys: ['projectId:p1'] }])
  })

  it('the 0.9 form of access fails at publish', () => {
    const { sync } = setup()
    const old = { field: 'projectId', values: (c: Ctx) => c.projects } as unknown as typeof accessRules.access
    expect(() => sync.publish<Note>(notesDef, { access: old, scope: 'projectId' })).toThrow('access is a list of rules since 0.10')
  })

  it('tags and rulesVersion pass through to the source', async () => {
    const { sync } = setup()
    const tags = { of: () => ['public'], fields: [], values: () => ['public'] }
    const Notes = sync.publish<Note>(notesDef, { ...accessRules, tags, rulesVersion: 3 })
    await sync.ensureIndexes()
    await Notes.insertOne({ _id: 'n1', projectId: 'px', title: 't' })
    expect(await Notes.collection.findOne({ _id: 'n1' as never })).toMatchObject({ _tags: ['projectId:px', 'public'], _tv: 3 })
    const res = await sync.pull(ctx, pullOf('px'))
    expect(res.streams[0].changes.map((c) => c.id)).toEqual(['n1'])
  })

  it('methods run through push and write through the published object', async () => {
    const { sync, db } = setup()
    const Notes = sync.publish<Note>(notesDef, accessRules)
    sync.methods({
      'notes/pin': async (c, args) => {
        const { id } = args as { id: string }
        await Notes.updateOne({ _id: id as any, projectId: { $in: c.projects } }, { $set: { pinned: true } })
      },
    })
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
    expect(await sync.push(ctx, push('notes/pin', { id: 'n1' }))).toEqual({ ok: true })
    expect(await db.collection('notes').findOne({ _id: 'n1' as never })).toMatchObject({ pinned: true })
  })

  it('allow enables the built-in CRUD', async () => {
    const { sync, db, signals } = setup()
    const Notes = sync.publish<Note>(notesDef, { ...accessRules, allow: () => true })
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
    signals.length = 0
    expect(await sync.push(ctx, push('notes/update', { id: 'n1', modifier: { $set: { title: 'u' } } }))).toEqual({ ok: true })
    expect(await db.collection('notes').findOne({ _id: 'n1' as never })).toMatchObject({ title: 'u' })
    expect(signals).toEqual([{ collection: 'notes', keys: ['projectId:p1'] }])

    const other = setup()
    other.sync.publish<Note>(notesDef, accessRules)
    const err = await other.sync.push(ctx, push('notes/update', { id: 'n1', modifier: { $set: { title: 'u' } } })).catch((e) => e)
    expect(err).toBeInstanceOf(SyncRejected)
    expect(err.reason.code).toBe('unknown_mutation')
  })

  it('ensureIndexes creates the source, removal log and journal indexes', async () => {
    const { sync, db } = setup()
    const Notes = sync.publish<Note>(notesDef, accessRules)
    await sync.ensureIndexes()
    const keys = async (name: string) => (await db.collection(name).indexes()).map((i) => i.key)
    expect(await keys('notes')).toEqual(expect.arrayContaining(Notes.source.requiredIndexes()))
    expect(await keys('sync-removals')).toEqual(
      expect.arrayContaining([{ collection: 1, tags: 1, n: 1, _id: 1 }, { at: 1 }]),
    )
    expect(await keys('sync-journal')).toEqual(expect.arrayContaining([{ seenAt: 1 }]))
    expect(await keys('sync-numbers')).toEqual(expect.arrayContaining([{ 'pending.by': 1 }]))
    expect((await db.listCollections({ name: 'sync-processes' }).toArray()).length).toBe(1)
  })

  it('publish wires one numbers instance into every source', async () => {
    const { sync } = setup({ numbers: { collectionName: 'nums', processesName: 'procs' } })
    const Notes = sync.publish<Note>(notesDef, accessRules)
    const Tasks = sync.publish<Note>({ name: 'tasks', scope: true }, accessRules)
    expect(Notes.source.options.numbers).toBe(Tasks.source.options.numbers)
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
    await Tasks.insertOne({ _id: 't1', projectId: 'p1', title: 't' })
    const { db } = Notes.collection
    expect(await db.collection('nums').find({}, { projection: { _id: 1, seq: 1 } }).sort({ _id: 1 }).toArray()).toEqual([
      { _id: 'notes', seq: 1 },
      { _id: 'tasks', seq: 1 },
    ])
    expect((await db.collection('notes').findOne({ _id: 'n1' as any }))?._n).toBe(1)
  })

  it('the first request starts the heartbeat', async () => {
    const { sync, db } = setup({ numbers: { heartbeatMs: 10 } })
    sync.publish<Note>(notesDef, accessRules)
    await sync.ensureIndexes()
    await new Promise((r) => setTimeout(r, 50))
    expect(await db.collection('sync-processes').countDocuments()).toBe(0)
    await sync.pull(ctx, pullOf('p1'))
    await vi.waitFor(async () => expect((await db.collection('sync-processes').findOne({}))?.beat).toBeGreaterThanOrEqual(3))
  })

  it('start() is idempotent and a write before any request starts the numbers too', async () => {
    const { sync, db } = setup({ numbers: { heartbeatMs: 10 } })
    const Notes = sync.publish<Note>(notesDef, accessRules)
    sync.start()
    sync.start()
    await vi.waitFor(async () => expect(await db.collection('sync-processes').countDocuments()).toBe(1))
    const other = setup({ numbers: { heartbeatMs: 10 } })
    const Others = other.sync.publish<Note>(notesDef, accessRules)
    await Others.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
    await vi.waitFor(async () => expect((await other.db.collection('sync-processes').findOne({}))?.beat).toBeGreaterThanOrEqual(3))
    expect(Notes.source.options.numbers).toBeDefined()
  })

  it('stop() ends it and releases nothing it does not own', async () => {
    const { sync, db } = setup({ numbers: { heartbeatMs: 10 } })
    const Notes = sync.publish<Note>(notesDef, accessRules)
    await sync.pull(ctx, pullOf('p1'))
    // Another process's number in flight.
    await db.collection<any>('sync-numbers').insertOne({ _id: 'notes', seq: 7, pending: [{ n: 7, by: 'someone-else' }] })
    await vi.waitFor(async () => expect((await db.collection('sync-processes').findOne({}))?.beat).toBeGreaterThanOrEqual(2))
    await sync.stop()
    const { beat } = (await db.collection('sync-processes').findOne({}))!
    await new Promise((r) => setTimeout(r, 60))
    expect((await db.collection('sync-processes').findOne({}))?.beat).toBe(beat)
    expect((await db.collection('sync-numbers').findOne({ _id: 'notes' as any }))?.pending).toEqual([{ n: 7, by: 'someone-else' }])
    // A stopped server takes no new numbers until start() is called again.
    await expect(Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })).rejects.toThrowError('change numbers are not started')
    sync.start()
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
  })

  it('custom journal and removal collection names are used', async () => {
    const { sync, db } = setup({ journal: { collectionName: 'j' }, removals: { collectionName: 'r', ttlDays: 5 } })
    const Notes = sync.publish<Note>(notesDef, { ...accessRules, allow: () => true })
    await sync.ensureIndexes()
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
    await Notes.updateOne({ _id: 'n1' as any }, { $set: { projectId: 'p2' } })
    await sync.push(ctx, push('notes/update', { id: 'n1', modifier: { $set: { title: 'u' } } }))
    expect(await db.collection('r').countDocuments()).toBe(1)
    expect(await db.collection('j').countDocuments()).toBe(1)
    const ttl = (await db.collection('r').indexes()).find((i) => i.expireAfterSeconds !== undefined)
    expect(ttl?.expireAfterSeconds).toBe(5 * 86400)
    const names = (await db.listCollections().toArray()).map((c) => c.name)
    expect(names).not.toContain('sync-removals')
    expect(names).not.toContain('sync-journal')
  })

  it('handler serves pull over the Fetch API', async () => {
    const { sync } = setup()
    const Notes = sync.publish<Note>(notesDef, accessRules)
    await sync.ensureIndexes()
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
    const handle = sync.handler({ authenticate: () => ctx })
    const res = await handle(new Request('http://x/sync', { method: 'POST', body: encode({ op: 'pull', req: pullOf('p1') }) }))
    expect(res.status).toBe(200)
    const body = decode(await res.text()) as { streams: { changes: { id: string }[] }[] }
    expect(body.streams[0].changes.map((c) => c.id)).toEqual(['n1'])
  })

  it('publish and methods after the first request throw', async () => {
    const { sync } = setup()
    sync.publish<Note>(notesDef, accessRules)
    await sync.ensureIndexes()
    await sync.pull(ctx, pullOf('p1'))
    expect(() => sync.publish<Note>({ name: 'tasks' }, accessRules)).toThrow('mongoSyncServer: publish() after the first request')
    expect(() => sync.methods({ x: async () => {} })).toThrow('mongoSyncServer: methods() after the first request')
  })

  it('handler() and ensureIndexes() do not freeze registration', async () => {
    const { sync } = setup()
    sync.publish<Note>(notesDef, accessRules)
    sync.handler({ authenticate: () => ctx })
    await sync.ensureIndexes()
    expect(() => sync.publish<Note>({ name: 'tasks' }, accessRules)).not.toThrow()
    expect(() => sync.methods({ x: async () => {} })).not.toThrow()
  })

  it('a duplicate collection or method name throws', () => {
    const { sync } = setup()
    sync.publish<Note>(notesDef, accessRules)
    expect(() => sync.publish<Note>(notesDef, accessRules)).toThrow(/notes/)
    sync.methods({ 'notes/pin': async () => {} })
    expect(() => sync.methods({ 'notes/pin': async () => {} })).toThrow(/notes\/pin/)
  })

  it('a scoped collection without rules.scope throws at publish', () => {
    const { sync } = setup()
    expect(() => sync.publish<Note>(notesDef, { access: accessRules.access })).toThrow(
      'publish(notes): the collection has scopes, give rules.scope',
    )
  })

  it('the weak mode passes through', async () => {
    const { sync } = setup()
    const Notes = sync.publish<Note>(notesDef, {
      filter: (c, scope) => ({ projectId: scope && c.projects.includes(scope) ? scope : { $in: [] } }),
      accessVersion: (c) => c.projects.join(','),
    })
    await sync.ensureIndexes()
    await Notes.insertOne({ _id: 'n1', projectId: 'p1', title: 't' })
    const res = await sync.pull(ctx, pullOf('p1'))
    expect(res.streams[0].changes.map((c) => c.id)).toEqual(['n1'])
  })

  it('the published object exposes source, hooks and the raw collection', async () => {
    const { sync, db, signals } = setup()
    const Notes = sync.publish<Note>(notesDef, { ...accessRules, collection: 'my-notes' })
    expect(Notes.collection.collectionName).toBe('my-notes')
    expect(Notes.source.options.collection.collectionName).toBe('my-notes')
    expect(Notes.source.rules?.fields).toEqual(['projectId'])
    // The scope field is a membership field, the field of a rule too: the removal log matches scopes on them.
    expect(Notes.source.options.membershipFields).toEqual(['projectId'])
    expect(Notes.hooks.projection).toEqual({ _id: 1, _n: 1, _tags: 1, _tv: 1, projectId: 1 })
    Notes.hooks.inserted({ _id: 'n1', projectId: 'p9', _tags: ['projectId:p9'] })
    expect(signals).toEqual([{ collection: 'notes', keys: ['projectId:p9'] }])
    for (const m of ['insertMany', 'replaceOne', 'findOneAndUpdate', 'findOneAndDelete', 'bulkWrite', 'deleteMany', 'updateMany']) {
      expect(typeof (Notes as unknown as Record<string, unknown>)[m]).toBe('function')
    }
    await Notes.collection.insertOne({ _id: 'raw' as never, projectId: 'p1' })
    expect(await db.collection('my-notes').findOne({ _id: 'raw' as never })).not.toHaveProperty('updatedAt')
  })

  it('changed forwards to the signal before and after the core is built', async () => {
    const { sync, signals } = setup()
    sync.publish<Note>(notesDef, accessRules)
    sync.changed('notes', ['p1'])
    await sync.ensureIndexes()
    await sync.pull(ctx, pullOf('p1'))
    sync.changed('notes')
    expect(signals).toEqual([{ collection: 'notes', keys: ['p1'] }, { collection: 'notes' }])
  })

  it('accessChanged signals the users before and after the core is built', async () => {
    const { sync, signals } = setup()
    sync.publish<Note>(notesDef, accessRules)
    sync.accessChanged(['u1', 'u1'])
    sync.accessChanged([])
    await sync.ensureIndexes()
    await sync.pull(ctx, pullOf('p1'))
    sync.accessChanged(['u2'])
    expect(signals).toEqual([{ users: ['u1'] }, { users: ['u2'] }])
  })

  it('userTags gives the caller tags by the rules', async () => {
    const { sync } = setup()
    const Notes = sync.publish<Note>(notesDef, accessRules)
    expect(await Notes.userTags(ctx)).toEqual(['projectId:p1', 'projectId:p2'])
  })

  it('a string scope is added to membershipFields once', () => {
    const { sync } = setup()
    const Notes = sync.publish<Note>(notesDef, { ...accessRules, membershipFields: ['projectId', 'kind'] })
    expect(Notes.source.options.membershipFields).toEqual(['projectId', 'kind'])
  })

  it('a string scope joins membershipFields, the field of a rule as well', () => {
    const { sync } = setup()
    const Notes = sync.publish<Note>(notesDef, { ...accessRules, membershipFields: ['kind'] })
    expect(Notes.source.options.membershipFields).toEqual(['kind', 'projectId'])
    const Lists = sync.publish<Note>({ name: 'lists', scope: true }, { access: accessRules.access, scope: 'list' })
    expect(Lists.source.options.membershipFields).toEqual(['list'])
  })

  it('an empty scope field name throws at publish', () => {
    const { sync } = setup()
    expect(() => sync.publish<Note>(notesDef, { access: accessRules.access, scope: '' })).toThrow(
      'publish(notes): scope must be a non-empty field name',
    )
  })

  it('the published object does not expose the internal write variants', () => {
    const { sync } = setup()
    const Notes = sync.publish<Note>(notesDef, accessRules) as unknown as Record<string, unknown>
    for (const name of ['updateOneResult', 'replaceOneResult', 'bulkWriteResult']) {
      expect(name in Notes).toBe(false)
      expect(Notes[name]).toBeUndefined()
    }
    expect(Object.keys(Notes).sort()).toEqual(
      [
        'backfill', 'bulkWrite', 'collection', 'deleteMany', 'deleteOne', 'findOneAndDelete', 'findOneAndUpdate', 'hooks',
        'insertMany', 'insertOne', 'replaceOne', 'retag', 'source', 'updateMany', 'updateOne', 'userTags',
      ].sort(),
    )
    expect('retagDocs' in (Notes.hooks as object)).toBe(false)
  })

  it('a method named like a built-in CRUD mutation overrides it', async () => {
    const { sync, db } = setup()
    sync.publish<Note>(notesDef, { ...accessRules, allow: () => true })
    const seen: unknown[] = []
    sync.methods({ 'notes/insert': async (_c, args) => void seen.push(args) })
    expect(await sync.push(ctx, push('notes/insert', { doc: { _id: 'n1', projectId: 'p1', title: 't' } }))).toEqual({ ok: true })
    expect(seen).toHaveLength(1)
    expect(await db.collection('notes').countDocuments()).toBe(0)
  })
})
