import { describe, expect, it } from 'vitest'
import type { Db, Document } from 'mongodb'
import { mongoSource } from '../src/server-mongo/mongo-source'
import { steppableNumbers, type Numbers } from '../src/server-mongo/numbers'
import { mongoRemovals } from '../src/server-mongo/removals'
import { tracked } from '../src/server-mongo/tracked'
import { createSyncServer, memoryJournal } from '../src/server/index'
import type { Change, StreamResponse } from '../src/protocol'
import { createSync } from './support/create-sync'
import { defineCollection } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { inProcessTransport } from './support/in-process-transport'
import { useMongo } from './support/mongo'

type Ctx = { user: string }
type Note = { _id: string; owner: string; scope: string; title?: string; n?: number }

const freshDb = useMongo()
const START = Date.UTC(2026, 0, 1)
const ctx: Ctx = { user: 'u1' }
const tick = () => new Promise((r) => setTimeout(r, 10))
const live = (changes: Change[]) => changes.flatMap((c) => ('doc' in c ? [c.id] : []))
const deleted = (changes: Change[]) => changes.flatMap((c) => ('deleted' in c ? [c.id] : []))

/** The service record's `seq` of the notes collection. */
const seqOf = async (db: Db) => (await db.collection<{ _id: string; seq: number }>('sync-numbers').findOne({ _id: 'notes' }))?.seq ?? 0

/**
 * A source over `notes` whose numbers are `wrap(real)`, a test substitute; `hold()` takes a number that stays in
 * flight until `finish` writes its doc (as the write of that number would) and releases it.
 */
async function setup(wrap: (real: Numbers, db: Db) => Numbers = (real) => real) {
  const db = freshDb()
  const collection = db.collection('notes')
  const removals = mongoRemovals(db, { now: () => START })
  await removals.ensureIndexes()
  const real = steppableNumbers(db)
  const source = mongoSource<Ctx, Note>({
    collection,
    access: [{ field: 'owner', values: (c) => [c.user] }],
    scope: (s) => ({ scope: s }),
    membershipFields: ['scope'],
    removals,
    numbers: wrap(real, db),
    now: () => START,
  })
  for (const key of source.requiredIndexes()) await collection.createIndex(key)
  const w = tracked(source)
  const hold = () => real.take('notes')
  const finish = async (n: number, doc: Note) => {
    const tags = { _tags: source.rules!.docTags(doc), _tv: source.rules!.version }
    await collection.updateOne({ _id: doc._id as any }, { $set: { ...doc, _n: n, updatedAt: new Date(START), ...tags } }, { upsert: true })
    await real.release('notes', n)
  }
  const pull = (checkpoint: unknown, limit = 100) => source.pull(ctx, { scope: 's1', checkpoint, limit })
  /** Pulls until the stream drains: every change and every checkpoint on the way. */
  const drain = async (checkpoint: unknown, limit = 100) => {
    const changes: Change[] = []
    const checkpoints: unknown[] = []
    let cp = checkpoint
    for (let i = 0; i < 100; i++) {
      const res: StreamResponse = await pull(cp, limit)
      changes.push(...res.changes)
      checkpoints.push(res.checkpoint)
      cp = res.checkpoint
      if (!res.hasMore) return { changes, checkpoints, checkpoint: cp }
    }
    throw new Error('did not drain')
  }
  return { db, collection, removals, real, source, w, hold, finish, pull, drain }
}

const note = (_id: string, scope = 's1'): Note => ({ _id, owner: 'u1', scope, n: 0 })

/** Four finished writes (numbers 1–4), the stream loaded and drained. */
async function loaded(wrap?: (real: Numbers, db: Db) => Numbers) {
  const s = await setup(wrap)
  for (const id of ['d1', 'd2', 'd3', 'd4']) await s.w.insertOne(note(id))
  const { checkpoint } = await s.drain(null)
  return { ...s, checkpoint }
}

describe('mongoSource reads by change number behind the safe mark', () => {
  it('a write that took number 5 and finishes after a pull is delivered by the next pull', async () => {
    const s = await loaded()
    expect(await s.hold()).toBe(5)
    await s.w.insertOne(note('d6'))
    const first = await s.pull(s.checkpoint)
    expect(live(first.changes)).toEqual(['d6'])
    expect(first.hasMore).toBe(false)
    expect(first.checkpoint).toMatchObject({ n: 4 })
    await s.finish(5, note('d5'))
    const second = await s.drain(first.checkpoint)
    expect(live(second.changes)).toContain('d5')
    expect(second.checkpoint).toMatchObject({ n: 6 })
  })

  it('the position never passes the safe mark', async () => {
    const s = await loaded()
    const held = await s.hold()
    for (const id of ['p', 'q', 'r']) await s.w.insertOne(note(id))
    const { changes, checkpoints } = await s.drain(s.checkpoint, 1)
    expect(live(changes)).toEqual(['p', 'q', 'r'])
    for (const cp of checkpoints as { n: number; r: { n: number } }[]) {
      expect(cp.n).toBeLessThanOrEqual(held - 1)
      expect(cp.r.n).toBeLessThanOrEqual(held - 1)
    }
  })

  it('with nothing in flight the position reaches seq', async () => {
    const s = await loaded()
    for (const id of ['p', 'q']) await s.w.insertOne(note(id))
    await s.w.deleteOne({ _id: 'd1' as any })
    const { checkpoint } = await s.drain(s.checkpoint, 1)
    const seq = await seqOf(s.db)
    expect(seq).toBe(7)
    expect(checkpoint).toMatchObject({ n: seq, id: null, r: { n: seq } })
    expect(checkpoint).not.toHaveProperty('v')
  })

  it('a departure candidate whose doc still matches the stream is not sent as deleted', async () => {
    const s = await loaded()
    // The writer logged the departure of d2 and died before changing the doc.
    const n = await s.hold()
    await s.removals.record('notes', [{ id: 'd2', tags: ['u1'], fields: { owner: 'u1', scope: 's1' }, logged: ['owner', 'scope'] }], { n })
    await s.real.release('notes', n)
    const next = await s.drain(s.checkpoint)
    expect(next.changes).toEqual([])
  })

  it('a doc that left and a doc that changed arrive in one pull, the delete for the first only', async () => {
    const s = await loaded()
    await s.w.updateOne({ _id: 'd2' as any }, { $set: { scope: 's2' } })
    await s.w.updateOne({ _id: 'd3' as any }, { $set: { n: 5 } })
    const next = await s.pull(s.checkpoint)
    expect(next.hasMore).toBe(false)
    expect(live(next.changes)).toEqual(['d3'])
    expect(deleted(next.changes)).toEqual(['d2'])
  })

  it('a 0.8 checkpoint resets the stream', async () => {
    const s = await loaded()
    const { a } = s.checkpoint as { a: string }
    const old = { t: START, id: '', r: { at: START, id: 'ffffffffffffffffffffffff' }, a }
    expect(await s.pull(old)).toEqual({ changes: [], checkpoint: null, hasMore: true, reset: true })
    const oldSnapshot = { s: ['u1', 'd1'], t: START, r: { at: START, id: 'ffffffffffffffffffffffff' }, a }
    expect((await s.pull(oldSnapshot)).reset).toBe(true)
  })

  it('the page query is a range on the number, not an $or keyset', async () => {
    const s = await loaded()
    const filters: Document[] = []
    const spy = new Proxy(s.collection, {
      get(c, key) {
        if (key !== 'find') return Reflect.get(c, key)
        return (filter: Document, opts?: Document) => {
          filters.push(filter)
          return c.find(filter, opts)
        }
      },
    })
    const source = mongoSource<Ctx, Note>({
      collection: spy,
      access: [{ field: 'owner', values: (c) => [c.user] }],
      scope: (x) => ({ scope: x }),
      membershipFields: ['scope'],
      removals: s.removals,
      numbers: s.real,
      now: () => START,
    })
    for (const id of ['p', 'q', 'r']) await s.w.insertOne(note(id))
    const first = await source.pull(ctx, { scope: 's1', checkpoint: s.checkpoint, limit: 1 })
    expect(live(first.changes)).toEqual(['p'])
    await source.pull(ctx, { scope: 's1', checkpoint: first.checkpoint, limit: 1 })
    const text = JSON.stringify(filters)
    expect(text).not.toContain('$or')
    expect(text).not.toContain('$nor')
    expect(text).toContain('"_n":{"$gte"')
  })
})

describe('mongoSource safe mark: broken variants skip a write in flight', () => {
  /** Number 5 is in flight while 6 finishes; one pull; then 5 finishes. What the stream delivers afterwards. */
  async function scenario(wrap: (real: Numbers, db: Db) => Numbers) {
    const s = await loaded(wrap)
    const five = await s.hold()
    await s.w.insertOne(note('d6'))
    const first = await s.pull(s.checkpoint)
    await s.finish(five, note('d5'))
    const rest = await s.drain(first.checkpoint)
    return [...live(first.changes), ...live(rest.changes)]
  }

  it('write 5 finishing right after the data read of a pull is still delivered: the safe mark is read first', async () => {
    const s = await loaded()
    const five = await s.hold()
    await s.w.insertOne(note('d6'))
    // The first data read of the next pull: once it has its docs, write 5 finishes (doc, then release). A pull
    // reading the safe mark after the data would see 5 finished and move its position past the doc it missed.
    let armed = true
    const spy = new Proxy(s.collection, {
      get(c, key) {
        if (key !== 'find') return Reflect.get(c, key)
        return (filter: Document, opts?: Document) => {
          const cursor = c.find(filter, opts)
          // the rules version check is no data read
          if (!armed || '_tv' in filter) return cursor
          armed = false
          const toArray = cursor.toArray.bind(cursor)
          cursor.toArray = async () => {
            const docs = await toArray()
            await s.finish(five, note('d5'))
            return docs
          }
          return cursor
        }
      },
    })
    const source = mongoSource<Ctx, Note>({
      collection: spy,
      access: [{ field: 'owner', values: (c) => [c.user] }],
      scope: (x) => ({ scope: x }),
      membershipFields: ['scope'],
      removals: s.removals,
      numbers: s.real,
      now: () => START,
    })
    const first = await source.pull(ctx, { scope: 's1', checkpoint: s.checkpoint, limit: 100 })
    expect(armed).toBe(false)
    expect(live(first.changes)).toEqual(['d6'])
    const rest = await s.drain(first.checkpoint)
    expect(live(rest.changes)).toContain('d5')
  })

  it('a position ignoring the numbers in flight: the doc of 5 is never delivered', async () => {
    const got = await scenario((real, db) => ({ ...real, safe: async () => seqOf(db) }))
    expect(got).toContain('d6')
    expect(got).not.toContain('d5')
  })
})

/** One server and clients of a mongoSource over `notes`; the source's numbers can hand a held number to a write. */
async function served(name: string) {
  const db = freshDb()
  const collection = db.collection('notes')
  const removals = mongoRemovals(db)
  await removals.ensureIndexes()
  const real = steppableNumbers(db)
  /** Numbers the next takes answer with: a write that took its number earlier and finishes now. */
  const reuse: number[] = []
  const numbers: Numbers = { ...real, take: async (c, o) => reuse.shift() ?? real.take(c, o) }
  const source = mongoSource<Ctx, Note>({
    collection,
    access: [{ field: 'owner', values: (c) => [c.user] }],
    scope: (s) => ({ scope: s }),
    membershipFields: ['scope'],
    removals,
    numbers,
    writes: { allow: () => true },
  })
  for (const key of source.requiredIndexes()) await collection.createIndex(key)
  const server = createSyncServer<Ctx>({ identify: (c) => c.user, sources: { notes: source }, journal: memoryJournal(), onError: () => {} })
  const client = (limit?: number, transport = inProcessTransport(server, { user: 'u1' })) => {
    const sync = createSync({
      name: `${name}-${Math.random().toString(36).slice(2)}`,
      collections: { notes: defineCollection<Note>({ name: 'notes', scope: true, writes: 'crud' }) },
      transport,
      engine: mingoEngine(),
      autoStart: false,
      ...(limit ? { pullLimit: limit } : {}),
    })
    sync.scopes('notes').set(['s1'])
    return sync
  }
  return { real, reuse, source, server, client }
}

describe('mongoSource safe mark: rounds and acks', () => {
  it('a round still delivers more than one page above the safe mark', async () => {
    const { real, client } = await served('safe-many')
    const sync = client()
    const reader = client(2)
    await reader.pull()
    await real.take('notes') // in flight for the whole test: every write below is above the safe mark
    for (const id of ['p', 'q', 'r', 's', 't']) await sync.collections.notes.insertAsync({ _id: id, owner: 'u1', scope: 's1', title: id })
    await sync.push()
    await reader.pull()
    expect((await reader.collections.notes.find().fetchAsync()).map((d) => d._id).sort()).toEqual(['p', 'q', 'r', 's', 't'])
    await sync.close()
    await reader.close()
  })

  it('the drain ack is capped: an edit numbered before the volatile keyset and finished between pages stays', async () => {
    const { real, reuse, source, server, client } = await served('safe-ack')
    const transport = inProcessTransport(server, { user: 'u1' })
    const sync = client(1, transport)
    const writer = tracked(source)
    await writer.insertOne({ _id: 'x', owner: 'u1', scope: 's1', title: 'X' } as Document)
    await sync.pull()
    // The edit of x takes its number now, before p and q, and finishes only between the pages of the next round.
    const early = await real.take('notes')
    await writer.insertOne({ _id: 'p', owner: 'u1', scope: 's1', title: 'P' } as Document)
    await writer.insertOne({ _id: 'q', owner: 'u1', scope: 's1', title: 'Q' } as Document)
    transport.hold()
    const round = sync.pull().catch(() => {})
    await tick()
    await sync.collections.notes.updateAsync('x', { $set: { title: 'X2' } })
    reuse.push(early)
    const pushed = sync.push().catch(() => {})
    await tick()
    const next = async (op: string) => {
      const call = transport.pending().find((c) => c.op === op)
      if (!call) return false
      await transport.release(call.id, 'deliver')
      await tick()
      return true
    }
    await next('pull') // page 1: [p], above the safe mark: the round goes on from the volatile keyset
    await next('push') // x is written under the earlier number, behind the keyset
    while ((await next('pull')) || (await next('push'))) {}
    await round
    await pushed
    expect((await sync.collections.notes.findOneAsync('x'))?.title).toBe('X2')
    await sync.close()
  })
})
