import { describe, expect, it } from 'vitest'
import { ObjectId, type Collection } from 'mongodb'
import { mongoRemovals } from '../src/server-mongo/removals'
import { mongoSource } from '../src/server-mongo/mongo-source'
import { writeHooks, type WriteHooks } from '../src/server-mongo/write-hooks'
import type { Doc } from '../src/protocol'
import { useMongo } from './support/mongo'

const freshDb = useMongo()
const START = Date.UTC(2026, 0, 1)

type Ctx = { user: string }

/** A write layer the way an application would build one on the raw driver collection. */
function hooked(raw: Collection<any>, hooks: WriteHooks) {
  return {
    async insert(doc: Doc) {
      const stamped = hooks.insert(doc)
      await raw.insertOne(stamped)
      hooks.inserted(stamped)
    },
    async update(id: string, modifier: Record<string, unknown>) {
      const stamped = hooks.update(modifier)
      const before = (await raw.find({ _id: id }, { projection: hooks.projection }).toArray()) as Doc[]
      await raw.updateOne({ _id: id }, stamped as any)
      const after = (await raw.find({ _id: id }, { projection: hooks.projection }).toArray()) as Doc[]
      await hooks.updated(before, after)
    },
    async delete(id: string) {
      const docs = (await raw.find({ _id: id }, { projection: hooks.projection }).toArray()) as Doc[]
      await raw.deleteOne({ _id: id })
      await hooks.removed(docs)
    },
  }
}

async function setup() {
  const db = freshDb()
  const clock = { now: START }
  const raw = db.collection('notes')
  const removals = mongoRemovals(db, { now: () => clock.now })
  await removals.ensureIndexes()
  const source = mongoSource<Ctx, Doc>({
    collection: raw,
    accessField: 'owner',
    access: (ctx) => [ctx.user],
    scope: (s) => ({ scope: s }),
    membershipFields: ['scope'],
    removals,
    now: () => clock.now,
  })
  for (const key of source.requiredIndexes()) await raw.createIndex(key)
  const signals: string[][] = []
  const hooks = writeHooks(source, { signal: (keys) => signals.push(keys) })
  const settle = () => void (clock.now += 10_001)
  const pull = (checkpoint: unknown, scope = 's1') => source.pull({ user: 'u1' }, { scope, checkpoint, limit: 100 })
  return { raw, hooks, w: hooked(raw, hooks), signals, settle, pull, source, clock }
}

const note = (_id: string, scope = 's1', owner = 'u1'): Doc => ({ _id, owner, scope })

describe('writeHooks', () => {
  it('an insert through hooks reaches a pull', async () => {
    const { w, raw, settle, pull } = await setup()
    await w.insert({ ...note('a'), updatedAt: new Date(0) })
    settle()
    const r = await pull(null)
    expect(r.changes.map((c) => c.id)).toEqual(['a'])
    expect(((await raw.findOne({ _id: 'a' as any })) as any).updatedAt.getTime()).toBe(START)
  })

  it('an update through hooks moves the checkpoint', async () => {
    const { w, settle, pull } = await setup()
    await w.insert(note('a'))
    settle()
    const first = await pull(null)
    await w.update('a', { $set: { n: 1 } })
    settle()
    const next = await pull(first.checkpoint)
    expect(next.changes.map((c) => c.id)).toEqual(['a'])
  })

  it('a membership change through hooks gives deleted in the old scope', async () => {
    const { w, settle, pull } = await setup()
    await w.insert(note('a'))
    settle()
    const first = await pull(null)
    await w.update('a', { $set: { scope: 's2' } })
    settle()
    const next = await pull(first.checkpoint)
    expect(next.changes.map((c) => ('deleted' in c ? `del:${c.id}` : c.id))).toEqual(['del:a'])
  })

  it('a delete through hooks gives deleted', async () => {
    const { w, settle, pull } = await setup()
    await w.insert(note('a'))
    settle()
    const first = await pull(null)
    await w.delete('a')
    settle()
    const next = await pull(first.checkpoint)
    expect(next.changes.map((c) => ('deleted' in c ? `del:${c.id}` : c.id))).toEqual(['del:a'])
  })

  it('signals the access keys before and after a move', async () => {
    const { w, signals } = await setup()
    await w.insert(note('a', 's1', 'u1'))
    signals.length = 0
    await w.update('a', { $set: { owner: 'u2' } })
    expect(signals.flat().sort()).toEqual(['u1', 'u2'])
  })

  it('updated with a shorter after does not log a move', async () => {
    const { hooks, source, signals } = await setup()
    await hooks.updated([note('a'), note('b')], [note('b')])
    expect(signals.flat()).toEqual(['u1'])
    const logged = await source.options.removals!.read('notes', ['u1'], { after: null, untilMs: START + 1e9, limit: 10 })
    expect(logged.ids).toEqual([])
  })

  it('updated logs a move of a doc with an ObjectId _id', async () => {
    const { hooks, source } = await setup()
    const hex = '65a1b2c3d4e5f60718293a4b'
    const before = { _id: new ObjectId(hex), owner: 'u1', scope: 's1' } as unknown as Doc
    const after = { _id: new ObjectId(hex), owner: 'u1', scope: 's2' } as unknown as Doc
    await hooks.updated([before], [after])
    const logged = await source.options.removals!.read('notes', ['u1'], { after: null, untilMs: START + 1e9, limit: 10 })
    expect(logged.ids).toEqual([hex])
  })

  it('removed and updated log the access and membership values of the doc before the write', async () => {
    const { w, raw } = await setup()
    const log = async () =>
      (await raw.db.collection('sync-removals').find().sort({ _id: 1 }).toArray()).map((d) => [d.id, d.access, d.fields])
    await w.insert(note('a', 's1'))
    await w.insert({ _id: 'b', owner: 'u1' })
    await w.insert(note('c', 's1'))
    await w.update('a', { $set: { scope: 's2' } })
    await w.update('c', { $set: { owner: 'u2' } })
    await w.delete('a')
    await w.delete('b')
    expect(await log()).toEqual([
      ['a', 'u1', { owner: 'u1', scope: 's1' }],
      ['c', 'u1', { owner: 'u1', scope: 's1' }],
      ['a', 'u1', { owner: 'u1', scope: 's2' }],
      ['b', 'u1', { owner: 'u1' }],
    ])
  })

  it('update rejects a replacement document', async () => {
    const { hooks } = await setup()
    expect(() => hooks.update({ title: 'x' })).toThrow('operator update required')
    expect(() => hooks.update({})).toThrow('operator update required')
  })

  it('moves: only modifiers that can reach an access or membership field', () => {
    const target = {
      options: { collection: {} as any, accessField: 'owner', updatedAt: 'updatedAt', membershipFields: ['scope', 'place'], now: () => 0 },
    }
    const hooks = writeHooks(target)
    const m = (mod: Record<string, unknown>) => hooks.moves(mod)
    expect(m({ $set: { title: 'x' }, $inc: { n: 1 } })).toBe(false)
    expect(m({ $set: { scope: 'b' } })).toBe(true)
    expect(m({ $set: { owner: 'u2' } })).toBe(true)
    expect(m({ $set: { 'place.city': 'x' } })).toBe(true) // a path reads its root
    expect(m({ $unset: { scope: '' } })).toBe(true)
    expect(m({ $rename: { title: 'scope' } })).toBe(true) // the target counts
    expect(m({ $rename: { scope: 'old' } })).toBe(true)
    expect(m({ $push: { 'place.$[x].tags': 'a' } })).toBe(true)
    expect(m({ $set: { title: 'x' }, $foo: { a: 1 } })).toBe(true) // unknown operator
    expect(m({ $set: { scoped: 1, placement: 2 } })).toBe(false) // a prefix is not the field
    const bare = writeHooks({ options: { ...target.options, accessField: undefined } })
    expect(bare.moves({ $set: { scope: 'b' }, $foo: 1 })).toBe(false)
  })

  it('touched signals the access values of the docs once, without logging', async () => {
    const signals: string[][] = []
    const hooks = writeHooks(
      { options: { collection: {} as any, accessField: 'owner', updatedAt: 'updatedAt', membershipFields: [], now: () => 0 } },
      { signal: (k) => signals.push(k) },
    )
    hooks.touched([{ _id: 'a', owner: 'u1' }, { _id: 'b', owner: 'u1' }, { _id: 'c', owner: 'u2' }, { _id: 'd' }])
    expect(signals).toEqual([['u1', 'u2']])
  })
})
