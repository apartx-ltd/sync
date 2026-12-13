import { describe, expect, it } from 'vitest'
import { defineCollection, defineMutation, type CollectionDef, type MutationDef } from '../src/define'
import { openDatabase } from '../src/db'
import { mingoEngine } from '../src/engine-mingo'
import { localApplier } from '../src/write/applier'
import { enqueue, hasWrites, type WriteDeps } from '../src/write/overlay'

let counter = 0
const dbName = () => `overlay-test-${++counter}-${Math.random().toString(36).slice(2)}`
const defs = [defineCollection({ name: 'notes' })]

const mutations: Record<string, MutationDef<any>> = {
  'notes/add': defineMutation<{ _id: string; text: string }>({
    name: 'notes/add',
    async apply(tx, args) {
      await tx.notes.insertAsync({ _id: args._id, text: args.text })
    },
  }),
  'notes/edit-then-fail': defineMutation<{ _id: string }>({
    name: 'notes/edit-then-fail',
    async apply(tx, args) {
      await tx.notes.updateAsync(args._id, { $set: { text: 'changed' } })
      throw new Error('boom')
    },
  }),
  'notes/server-only': defineMutation({ name: 'notes/server-only' }),
  'notes/online': defineMutation<{ _id: string }>({
    name: 'notes/online',
    online: true,
    async apply(tx, args) {
      await tx.notes.insertAsync({ _id: args._id })
    },
  }),
  'notes/mutate-args': defineMutation<{ _id: string; tags: string[] }>({
    name: 'notes/mutate-args',
    async apply(tx, args) {
      args.tags.push('x')
      await tx.notes.insertAsync({ _id: args._id, tags: args.tags })
    },
  }),
}

async function setup(now = () => 1000): Promise<WriteDeps> {
  const db = await openDatabase(dbName(), defs)
  return { db, defs, applier: localApplier(mutations, defs, mingoEngine()), now }
}

describe('enqueue', () => {
  it('numbers mutations 1, 2, 3 and stores the rows', async () => {
    let t = 100
    const deps = await setup(() => ++t)
    expect(await enqueue(deps, 'notes/add', { _id: 'a', text: 'A' })).toBe(1)
    expect(await enqueue(deps, 'notes/add', { _id: 'b', text: 'B' })).toBe(2)
    expect(await enqueue(deps, 'notes/server-only', { x: 1 })).toBe(3)
    expect(await deps.db.table('_outbox').toArray()).toEqual([
      { seq: 1, name: 'notes/add', args: { _id: 'a', text: 'A' }, at: 101 },
      { seq: 2, name: 'notes/add', args: { _id: 'b', text: 'B' }, at: 102 },
      { seq: 3, name: 'notes/server-only', args: { x: 1 }, at: 103 },
    ])
    expect(await deps.db.table('notes').toArray()).toEqual([
      { _id: 'a', text: 'A' },
      { _id: 'b', text: 'B' },
    ])
    expect(await deps.db.table('_base').toArray()).toEqual([
      { collection: 'notes', id: 'a', doc: null },
      { collection: 'notes', id: 'b', doc: null },
    ])
    expect(await deps.db.table('_meta').get('lastSeq')).toEqual({ key: 'lastSeq', value: 3 })
    deps.db.close()
  })

  it('after the queue is emptied the next seq continues from _meta', async () => {
    const deps = await setup()
    for (const id of ['a', 'b', 'c']) await enqueue(deps, 'notes/add', { _id: id, text: id })
    await deps.db.table('_outbox').clear()
    expect(await enqueue(deps, 'notes/server-only', null)).toBe(4)
    deps.db.close()
  })

  it('takes the larger of the last queued seq and _meta', async () => {
    const deps = await setup()
    await deps.db.table('_outbox').put({ seq: 7, name: 'notes/server-only', args: null, at: 1 })
    expect(await enqueue(deps, 'notes/server-only', null)).toBe(8)
    expect(await deps.db.table('_meta').get('lastSeq')).toEqual({ key: 'lastSeq', value: 8 })
    deps.db.close()
  })

  it('when apply throws, the queue, the tables, _base and lastSeq are untouched', async () => {
    const deps = await setup()
    await deps.db.table('notes').put({ _id: 'a', text: 'orig' })
    await expect(enqueue(deps, 'notes/edit-then-fail', { _id: 'a' })).rejects.toThrow('boom')
    expect(await deps.db.table('_outbox').count()).toBe(0)
    expect(await deps.db.table('notes').toArray()).toEqual([{ _id: 'a', text: 'orig' }])
    expect(await deps.db.table('_base').count()).toBe(0)
    expect(await deps.db.table('_meta').get('lastSeq')).toBeUndefined()
    deps.db.close()
  })

  it('a mutation without apply is queued and leaves the tables alone', async () => {
    const deps = await setup()
    await deps.db.table('notes').put({ _id: 'a', text: 'orig' })
    expect(await enqueue(deps, 'notes/server-only', { _id: 'a' })).toBe(1)
    expect(await deps.db.table('_outbox').count()).toBe(1)
    expect(await deps.db.table('notes').toArray()).toEqual([{ _id: 'a', text: 'orig' }])
    expect(await deps.db.table('_base').count()).toBe(0)
    deps.db.close()
  })

  it('an online mutation (def or flag) never runs apply and the row is marked online', async () => {
    const deps = await setup()
    expect(await enqueue(deps, 'notes/online', { _id: 'a' })).toBe(1)
    expect(await enqueue(deps, 'notes/add', { _id: 'b', text: 'B' }, { online: true })).toBe(2)
    expect(await deps.db.table('notes').count()).toBe(0)
    expect(await deps.db.table('_base').count()).toBe(0)
    const rows = await deps.db.table('_outbox').toArray()
    expect(rows.map((r) => [r.seq, r.online])).toEqual([
      [1, true],
      [2, true],
    ])
    deps.db.close()
  })

  it('args that cannot be structured-cloned are bad_request and nothing is touched', async () => {
    const deps = await setup()
    await expect(enqueue(deps, 'notes/server-only', { fn: () => 1 })).rejects.toMatchObject({ code: 'bad_request' })
    expect(await deps.db.table('_outbox').count()).toBe(0)
    expect(await deps.db.table('_meta').get('lastSeq')).toBeUndefined()
    deps.db.close()
  })

  it('an unknown mutation name is bad_request', async () => {
    const deps = await setup()
    await expect(enqueue(deps, 'notes/nope', {})).rejects.toMatchObject({ code: 'bad_request' })
    await expect(enqueue(deps, 'toString', {})).rejects.toMatchObject({ code: 'bad_request' })
    expect(await deps.db.table('_outbox').count()).toBe(0)
    deps.db.close()
  })

  it('stores a copy of args: the caller and apply cannot change the queued row', async () => {
    const deps = await setup()
    const args = { _id: 'a', tags: ['t'] }
    await enqueue(deps, 'notes/mutate-args', args)
    args.tags.push('caller')
    expect((await deps.db.table('_outbox').get(1)).args).toEqual({ _id: 'a', tags: ['t'] })
    expect(await deps.db.table('notes').get('a')).toEqual({ _id: 'a', tags: ['t', 'x'] })
    deps.db.close()
  })
})

describe('hasWrites', () => {
  it('is true with a mutation or a crud collection, false otherwise', () => {
    const plain: CollectionDef[] = [{ name: 'notes' }]
    expect(hasWrites({ defs: plain, mutations: {} })).toBe(false)
    expect(hasWrites({ defs: [{ name: 'notes', writes: 'none' }], mutations: {} })).toBe(false)
    expect(hasWrites({ defs: plain, mutations: { 'notes/add': mutations['notes/add'] } })).toBe(true)
    expect(hasWrites({ defs: [{ name: 'notes', writes: 'crud' }], mutations: {} })).toBe(true)
  })
})
