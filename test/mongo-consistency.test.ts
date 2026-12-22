import { afterAll, describe, expect, it } from 'vitest'
import { MongoClient, Timestamp, type CommandStartedEvent, type Db, type Document } from 'mongodb'
import { mongoSource, type MongoSourceOptions } from '../src/server-mongo/mongo-source'
import { steppableNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tracked } from '../src/server-mongo/tracked'
import { PROTOCOL, SyncError } from '../src/protocol'
import { bucketOf } from '../src/digest'
import { createSyncServer } from '../src/server/index'
import { useMongo, useMongoStandalone } from './support/mongo'

type Ctx = { user: string }
type Note = { _id: string; owner: string } & Record<string, unknown>
type Token = { t: number; i: number }

const freshDb = useMongo()
const clients: MongoClient[] = []
afterAll(async () => {
  for (const c of clients) await c.close()
})

/** A dedicated client on the same replica set, with command monitoring on. */
async function monitored(db: Db) {
  const { hosts, replicaSet } = db.client.options
  const uri = `mongodb://${hosts.map(String).join(',')}/${replicaSet ? `?replicaSet=${replicaSet}` : ''}`
  const client = await MongoClient.connect(uri, { monitorCommands: true })
  clients.push(client)
  const commands: CommandStartedEvent[] = []
  client.on('commandStarted', (e) => commands.push(e))
  return { client, db: client.db(db.databaseName), commands }
}

async function setup(db: Db, over: Partial<MongoSourceOptions<Ctx, Note>> = {}) {
  const collection = db.collection('notes')
  const removals = mongoRemovals(db)
  const numbers = steppableNumbers(db)
  await removals.ensureIndexes()
  await numbers.ensureIndexes()
  const source = mongoSource<Ctx, Note>({
    collection,
    access: [{ field: 'owner', values: (ctx) => [ctx.user] }],
    removals,
    numbers,
    ...over,
  })
  await source.ensureIndexes()
  return { collection, source, w: tracked(source) }
}

/** The reads a pull sent: `find`/`aggregate` commands. */
const reads = (commands: CommandStartedEvent[]) =>
  commands.filter((e) => e.commandName === 'find' || e.commandName === 'aggregate').map((e) => e.command as Document)

const tokenOf = (cp: unknown): Token => (cp as { c: Token }).c

describe('mongoSource reads in a causally consistent majority session', () => {
  it('the new checkpoint carries the session operation time', async () => {
    const { source, w } = await setup(freshDb())
    await w.insertOne({ _id: 'a', owner: 'u' })
    const r1 = await source.pull({ user: 'u' }, { scope: null, checkpoint: null, limit: 10 })
    expect(r1.changes.map((c) => c.id)).toEqual(['a'])
    const c1 = tokenOf(r1.checkpoint)
    expect(c1).toEqual({ t: expect.any(Number), i: expect.any(Number) })
    expect(c1.t).toBeGreaterThan(0)

    await w.insertOne({ _id: 'b', owner: 'u' })
    const r2 = await source.pull({ user: 'u' }, { scope: null, checkpoint: r1.checkpoint, limit: 10 })
    expect(r2.changes.map((c) => c.id)).toEqual(['b'])
    const c2 = tokenOf(r2.checkpoint)
    // The token never goes back, and moves on past a later write.
    expect(new Timestamp(c2).greaterThan(new Timestamp(c1))).toBe(true)
  })

  it('every read of a pull goes through one session with majority read concern', async () => {
    const base = freshDb()
    const { db, commands } = await monitored(base)
    const { source, w } = await setup(db)
    await w.insertOne({ _id: 'a', owner: 'u' })
    await w.insertOne({ _id: 'b', owner: 'u' })

    commands.length = 0
    const r1 = await source.pull({ user: 'u' }, { scope: null, checkpoint: null, limit: 10 })
    const first = reads(commands)
    // A first load (snapshot): the safe mark and the page.
    expect(first.length).toBeGreaterThanOrEqual(2)
    for (const cmd of first) {
      expect(cmd.lsid).toBeDefined()
      expect(cmd.readConcern?.level).toBe('majority')
    }
    expect(new Set(first.map((cmd) => cmd.lsid.id.toString('hex'))).size).toBe(1)

    // A removal event: the next round also re-checks the departure.
    await w.deleteOne({ _id: 'a' as never })
    await w.insertOne({ _id: 'c', owner: 'u' })
    commands.length = 0
    const r2 = await source.pull({ user: 'u' }, { scope: null, checkpoint: r1.checkpoint, limit: 10 })
    expect(r2.changes).toEqual(expect.arrayContaining([{ id: 'a', deleted: true }]))
    const second = reads(commands)
    expect(second.map((cmd) => cmd.find ?? cmd.aggregate)).toEqual(
      expect.arrayContaining(['sync-numbers', 'notes', 'sync-removals']),
    )
    // The rules version check, the page, and the departure re-check, which reads the collection a second time.
    expect(second.filter((cmd) => cmd.find === 'notes').length).toBe(3)
    expect(second.filter((cmd) => cmd.find === 'notes' && '_tv' in cmd.filter).length).toBe(1)
    const mark = new Timestamp(tokenOf(r1.checkpoint))
    for (const cmd of second) {
      expect(cmd.lsid).toBeDefined()
      expect(cmd.readConcern?.level).toBe('majority')
      const after = cmd.readConcern?.afterClusterTime as Timestamp
      expect(after).toBeInstanceOf(Timestamp)
      expect(after.lessThan(mark)).toBe(false)
    }
    expect(new Set(second.map((cmd) => cmd.lsid.id.toString('hex'))).size).toBe(1)
  })

  it('the snapshot phase reads in the session too and its checkpoints carry the token', async () => {
    const base = freshDb()
    const { db, commands } = await monitored(base)
    const { source, w } = await setup(db, { snapshotIndex: { day: 1 } })
    for (const id of ['a', 'b', 'c']) await w.insertOne({ _id: id, owner: 'u', day: 1 })

    commands.length = 0
    const p1 = await source.pull({ user: 'u' }, { scope: null, checkpoint: null, limit: 2 })
    expect((p1.checkpoint as { s?: unknown }).s).toBeDefined()
    const c1 = tokenOf(p1.checkpoint)
    expect(c1).toEqual({ t: expect.any(Number), i: expect.any(Number) })
    for (const cmd of reads(commands)) {
      expect(cmd.lsid).toBeDefined()
      expect(cmd.readConcern?.level).toBe('majority')
    }

    commands.length = 0
    const p2 = await source.pull({ user: 'u' }, { scope: null, checkpoint: p1.checkpoint, limit: 2 })
    expect(p2.changes.map((c) => c.id)).toEqual(['c'])
    for (const cmd of reads(commands)) {
      expect(cmd.readConcern?.level).toBe('majority')
      expect((cmd.readConcern?.afterClusterTime as Timestamp).lessThan(new Timestamp(c1))).toBe(false)
    }
    // The snapshot ends into the incremental phase, which keeps the token.
    expect(tokenOf(p2.checkpoint)).toBeDefined()
  })

  it('a token from another client of the replica set is accepted (operation time alone)', async () => {
    const base = freshDb()
    const { source, w } = await setup(base)
    await w.insertOne({ _id: 'a', owner: 'u' })
    const r1 = await source.pull({ user: 'u' }, { scope: null, checkpoint: null, limit: 10 })

    const other = await monitored(base)
    const { source: elsewhere } = await setup(other.db)
    other.commands.length = 0
    const r2 = await elsewhere.pull({ user: 'u' }, { scope: null, checkpoint: r1.checkpoint, limit: 10 })
    expect(r2.changes).toEqual([])
    const after = reads(other.commands).map((cmd) => cmd.readConcern?.afterClusterTime as Timestamp)
    expect(after.length).toBeGreaterThan(0)
    for (const t of after) expect(t.lessThan(new Timestamp(tokenOf(r1.checkpoint)))).toBe(false)
  })

  it('a token ahead of the node becomes retry', async () => {
    const { source, w } = await setup(freshDb())
    await w.insertOne({ _id: 'a', owner: 'u' })
    const r1 = await source.pull({ user: 'u' }, { scope: null, checkpoint: null, limit: 10 })
    const c = tokenOf(r1.checkpoint)
    const ahead = { ...(r1.checkpoint as object), c: { t: c.t + 86400, i: 1 } }
    const e = await source.pull({ user: 'u' }, { scope: null, checkpoint: ahead, limit: 10 }).catch((x: unknown) => x)
    expect(e).toBeInstanceOf(SyncError)
    expect((e as SyncError).code).toBe('retry')
  })

  it('ids() lists id and number, reading in a majority session advanced to the checkpoint token', async () => {
    const base = freshDb()
    const { db, commands } = await monitored(base)
    const { source, w, collection } = await setup(db)
    await w.insertOne({ _id: 'a', owner: 'u' })
    await w.insertOne({ _id: 'b', owner: 'u' })
    const r1 = await source.pull({ user: 'u' }, { scope: null, checkpoint: null, limit: 10 })
    const mark = new Timestamp(tokenOf(r1.checkpoint))

    commands.length = 0
    const listed: unknown[] = []
    for await (const item of source.ids({ user: 'u' }, { scope: null, checkpoint: r1.checkpoint })) listed.push(item)
    const finds = reads(commands)
    const stored = await collection.find({}, { projection: { _n: 1 } }).sort({ _id: 1 }).toArray()
    expect(listed).toEqual(stored.map((d) => ({ id: d._id, n: d._n })))
    expect(finds.length).toBeGreaterThan(0)
    for (const cmd of finds) {
      expect(cmd.lsid).toBeDefined()
      expect(cmd.readConcern?.level).toBe('majority')
      // A device keeps a doc it holds: the read is never older than the stream's last pull, even on a new primary.
      const after = cmd.readConcern?.afterClusterTime as Timestamp
      expect(after).toBeInstanceOf(Timestamp)
      expect(after.lessThan(mark)).toBe(false)
    }
  })

  it('the server digest hands the request token to ids()', async () => {
    const base = freshDb()
    const { db, commands } = await monitored(base)
    const { source, w } = await setup(db)
    await w.insertOne({ _id: 'a', owner: 'u' })
    const r1 = await source.pull({ user: 'u' }, { scope: null, checkpoint: null, limit: 10 })
    const server = createSyncServer<Ctx>({ identify: (c) => c.user, sources: { notes: source } })
    commands.length = 0
    const res = await server.digest({ user: 'u' }, { v: PROTOCOL, collection: 'notes', scope: null, want: { ids: [bucketOf('a')] }, token: r1.checkpoint })
    expect(res.ids).toEqual({ [bucketOf('a')]: [{ id: 'a', n: expect.any(Number) }] })
    const mark = new Timestamp(tokenOf(r1.checkpoint))
    // The rules version check and the id list, both after the token.
    const finds = reads(commands).filter((cmd) => cmd.find === 'notes')
    expect(finds.length).toBe(2)
    for (const cmd of finds) expect((cmd.readConcern?.afterClusterTime as Timestamp).lessThan(mark)).toBe(false)
  })

  it('ids() without a token still reads by majority in a session; a token ahead of the node becomes retry', async () => {
    const base = freshDb()
    const { db, commands } = await monitored(base)
    const { source, w } = await setup(db)
    await w.insertOne({ _id: 'a', owner: 'u' })
    const r1 = await source.pull({ user: 'u' }, { scope: null, checkpoint: null, limit: 10 })
    commands.length = 0
    const plain: unknown[] = []
    for await (const item of source.ids({ user: 'u' }, { scope: null, checkpoint: 'not a checkpoint' })) plain.push(item)
    expect(plain).toEqual([{ id: 'a', n: expect.any(Number) }])
    for (const cmd of reads(commands)) {
      expect(cmd.lsid).toBeDefined()
      expect(cmd.readConcern?.level).toBe('majority')
    }
    const c = tokenOf(r1.checkpoint)
    const ahead = { ...(r1.checkpoint as object), c: { t: c.t + 86400, i: 1 } }
    const drain = async () => {
      for await (const _ of source.ids({ user: 'u' }, { scope: null, checkpoint: ahead })) void _
    }
    const e = await drain().catch((x: unknown) => x)
    expect(e).toBeInstanceOf(SyncError)
    expect((e as SyncError).code).toBe('retry')
  })

  it('other server errors of a pull still propagate as they are', async () => {
    const db = freshDb()
    const { source, w } = await setup(db)
    await w.insertOne({ _id: 'a', owner: 'u' })
    await db.collection('notes').dropIndexes()
    const e = await source.pull({ user: 'u' }, { scope: null, checkpoint: null, limit: 10 }).catch((x: unknown) => x)
    expect(e).not.toBeInstanceOf(SyncError)
    expect(String((e as Error).message)).toMatch(/requiredIndexes/)
  })
})

describe('mongoSource on a standalone server', () => {
  const standalone = useMongoStandalone()

  it('ensureIndexes throws on a standalone server', async () => {
    const db = standalone()
    const source = mongoSource<Ctx, Note>({
      collection: db.collection('notes'),
      access: [{ field: 'owner', values: (ctx) => [ctx.user] }],
      numbers: steppableNumbers(db),
    })
    await expect(source.ensureIndexes()).rejects.toThrow('mongoSource needs a replica set (majority reads and writes)')
    expect(await db.collection('notes').indexes().catch(() => [])).toEqual([])
  })
})
