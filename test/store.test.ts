import { afterEach, describe, expect, it, vi } from 'vitest'
import type Dexie from 'dexie'
import { defineCollection } from '../src/define'
import { openDatabase } from '../src/db'
import type { StreamKey, StreamResponse } from '../src/protocol'
import { applyResponse, dropMembers, markDormant, markReset, memberIds, readStreams, streamId, touchDigest, wakeStreams } from '../src/replication/store'

let counter = 0
const defs = [
  defineCollection({ name: 'notes', indexes: [{ tag: 1 }, { a: 1, b: 1 }], scope: true }),
  defineCollection({ name: 'tasks' }),
  defineCollection({ name: 'tagged', indexes: [{ warnOnlyHere: 1 }, { p: 1, q: 1 }] }),
]
const open = () => openDatabase(`store-test-${++counter}-${Math.random().toString(36).slice(2)}`, defs)

const s1: StreamKey = { collection: 'notes', scope: 's1' }
const s2: StreamKey = { collection: 'notes', scope: 's2' }
const doc = (_id: string, extra: Record<string, unknown> = {}) => ({ id: _id, doc: { _id, ...extra } })
const resp = (changes: StreamResponse['changes'], extra: Partial<StreamResponse> = {}): StreamResponse => ({
  changes,
  checkpoint: 'cp',
  hasMore: false,
  ...extra,
})
const ids = async (db: Dexie, name = 'notes') => (await db.table(name).toArray()).map((d) => d._id).sort()

afterEach(() => vi.restoreAllMocks())

describe('store', () => {
  it('upserts docs and records membership', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a', { n: 1 }), doc('b')], { checkpoint: 7 }) }], defs)
    expect(await ids(db)).toEqual(['a', 'b'])
    expect(await memberIds(db, s1)).toEqual(['a', 'b'])
    const [state] = await readStreams(db, [s1])
    expect(state).toMatchObject({ ...s1, checkpoint: 7, gen: 0, sweepPending: false })
    expect(state.lastPulledAt).toBeTypeOf('number')
    expect(streamId(s1)).toBe('notes|s1')
    expect(streamId({ collection: 'tasks', scope: null })).toBe('tasks|')
  })

  it('returns defaults for missing streams, in key order', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s2, gen: 0, response: resp([], { checkpoint: 2 }) }], defs)
    const states = await readStreams(db, [s1, s2, { collection: 'tasks', scope: null }])
    expect(states.map((s) => s.scope)).toEqual(['s1', 's2', null])
    expect(states[0]).toMatchObject({ checkpoint: null, gen: 0, sweepPending: false, lastPulledAt: null, lastDigestAt: null })
    expect(states[1].checkpoint).toBe(2)
  })

  it('keeps a doc delivered by two streams until both drop it', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('x')]) }, { key: s2, gen: 0, response: resp([doc('x')]) }], defs)
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([{ id: 'x', deleted: true }]) }], defs)
    expect(await ids(db)).toEqual(['x'])
    await applyResponse(db, [{ key: s2, gen: 0, response: resp([{ id: 'x', deleted: true }]) }], defs)
    expect(await ids(db)).toEqual([])
    expect(await db.table('_members').count()).toBe(0)
  })

  it('applies upserts of all streams before deletes within one call', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('x')]) }], defs)
    await applyResponse(
      db,
      [
        { key: s1, gen: 0, response: resp([{ id: 'x', deleted: true }]) },
        { key: s2, gen: 0, response: resp([doc('x', { moved: true })]) },
      ],
      defs,
    )
    expect(await db.table('notes').get('x')).toMatchObject({ moved: true })
    expect(await memberIds(db, s1)).toEqual([])
    expect(await memberIds(db, s2)).toEqual(['x'])
  })

  it('ignores deleted for an unknown id and tolerates the same doc twice', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([{ id: 'ghost', deleted: true }, doc('a'), doc('a', { v: 2 })]) }], defs)
    expect(await ids(db)).toEqual(['a'])
    expect(await db.table('notes').get('a')).toMatchObject({ v: 2 })
    expect(await memberIds(db, s1)).toEqual(['a'])
  })

  it('ignores a delete for an id upserted in the same response of the same stream', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([{ id: 'a', deleted: true }, doc('a')]) }], defs)
    expect(await ids(db)).toEqual(['a'])
  })

  it('reset keeps old docs visible until the stream completes, then sweeps the ones not re-delivered', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b')]) }], defs)
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')], { reset: true, hasMore: true, checkpoint: 1 }) }], defs)
    expect(await ids(db)).toEqual(['a', 'b'])
    const [mid] = await readStreams(db, [s1])
    expect(mid).toMatchObject({ gen: 1, sweepPending: true, checkpoint: 1 })
    await applyResponse(db, [{ key: s1, gen: 1, response: resp([], { checkpoint: 2 }) }], defs)
    expect(await ids(db)).toEqual(['a'])
    expect(await memberIds(db, s1)).toEqual(['a'])
    const [end] = await readStreams(db, [s1])
    expect(end).toMatchObject({ gen: 1, sweepPending: false })
  })

  it('sweep keeps a doc still held by another stream', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')]) }, { key: s2, gen: 0, response: resp([doc('a')]) }], defs)
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([], { reset: true }) }], defs)
    expect(await ids(db)).toEqual(['a'])
    expect(await memberIds(db, s1)).toEqual([])
    expect(await memberIds(db, s2)).toEqual(['a'])
  })

  it('skips an entry with error, leaving its checkpoint untouched', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')], { checkpoint: 1 }) }], defs)
    await applyResponse(
      db,
      [{ key: s1, gen: 0, response: resp([doc('z')], { checkpoint: 9, error: { code: 'internal', message: 'x' } }) }],
      defs,
    )
    expect(await ids(db)).toEqual(['a'])
    expect((await readStreams(db, [s1]))[0].checkpoint).toBe(1)
  })

  it('dropMembers removes orphaned docs only', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b')]) }, { key: s2, gen: 0, response: resp([doc('b')]) }], defs)
    await dropMembers(db, s1, ['a', 'b', 'nope'])
    expect(await ids(db)).toEqual(['b'])
    expect(await memberIds(db, s1)).toEqual([])
    expect(await memberIds(db, s2)).toEqual(['b'])
  })

  it('a doc whose last active membership goes is deleted with its dormant memberships', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b')]) }, { key: s2, gen: 0, response: resp([doc('a')]) }], defs)
    await markDormant(db, [s1, { collection: 'notes', scope: 'never' }])
    expect((await readStreams(db, [s1]))[0].dormant).toBe(true)
    expect(await db.table('_streams').count()).toBe(2)
    await dropMembers(db, s2, ['a'])
    expect(await ids(db)).toEqual(['b']) // b is held only by the dormant stream: it stays
    expect(await memberIds(db, s1)).toEqual(['b'])
  })

  it('wakeStreams resets dormant streams only; a pull clears the flag', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')], { checkpoint: 5 }) }, { key: s2, gen: 0, response: resp([], { checkpoint: 6 }) }], defs)
    await markDormant(db, [s1])
    await wakeStreams(db, [s1, s2])
    const [one, two] = await readStreams(db, [s1, s2])
    expect(one).toMatchObject({ checkpoint: null, gen: 1, sweepPending: true })
    expect(one.dormant).toBeUndefined()
    expect(two).toMatchObject({ checkpoint: 6, gen: 0 })
    await markDormant(db, [s2])
    await applyResponse(db, [{ key: s2, gen: 0, response: resp([], { checkpoint: 7 }) }], defs)
    expect((await readStreams(db, [s2]))[0]).toMatchObject({ checkpoint: 7, gen: 0 })
    expect((await readStreams(db, [s2]))[0].dormant).toBeUndefined()
  })

  it('markReset and touchDigest update the stream row', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')], { checkpoint: 5 }) }], defs)
    await markReset(db, s1)
    expect(await readStreams(db, [s1])).toMatchObject([{ checkpoint: null, gen: 1, sweepPending: true }])
    await touchDigest(db, s1, 123)
    expect((await readStreams(db, [s1]))[0].lastDigestAt).toBe(123)
    await markReset(db, s2)
    expect((await readStreams(db, [s2]))[0]).toMatchObject({ gen: 1, sweepPending: true })
  })

  it('uses an empty scope for null and keeps scopes apart', async () => {
    const db = await open()
    const key = { collection: 'tasks', scope: null }
    await applyResponse(db, [{ key, gen: 0, response: resp([doc('t')]) }], defs)
    expect(await memberIds(db, key)).toEqual(['t'])
    expect(await db.table('_members').toArray()).toMatchObject([{ collection: 'tasks', scope: '', id: 't', gen: 0 }])
  })

  it('warns once per collection and field when an indexed field holds an array', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const db = await open()
    const key = { collection: 'tagged', scope: null }
    await applyResponse(db, [{ key, gen: 0, response: resp([doc('a', { warnOnlyHere: ['x'] }), doc('b', { warnOnlyHere: ['y'] })]) }], defs)
    await applyResponse(db, [{ key, gen: 0, response: resp([doc('c', { warnOnlyHere: ['z'], q: [1] })]) }], defs)
    const messages = warn.mock.calls.map((c) => String(c[0]))
    expect(messages).toHaveLength(2)
    expect(messages[0]).toMatch(/warnOnlyHere.*tagged.*scalar/s)
    expect(messages[1]).toMatch(/"q".*tagged.*scalar/s)
    expect(await ids(db, 'tagged')).toEqual(['a', 'b', 'c'])
  })

  it('skips an entry for an unknown collection with a warning', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const db = await open()
    await applyResponse(
      db,
      [
        { key: { collection: 'ghosts', scope: null }, gen: 0, response: resp([doc('g')]) },
        { key: s1, gen: 0, response: resp([doc('a')]) },
      ],
      defs,
    )
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('ghosts'))
    expect(await ids(db)).toEqual(['a'])
    expect((await readStreams(db, [{ collection: 'ghosts', scope: null }]))[0].checkpoint).toBeNull()
  })

  it('treats internal tables as unknown collections', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const db = await open()
    await applyResponse(db, [{ key: { collection: '_members', scope: null }, gen: 0, response: resp([doc('m')]) }], defs)
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('_members'))
    expect(await db.table('_members').count()).toBe(0)
    expect(await db.table('_streams').count()).toBe(0)
  })

  it('skips a change whose id differs from doc._id', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([{ id: 'x', doc: { _id: 'y' } }, doc('a')]) }], defs)
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('mismatched'))
    expect(await ids(db)).toEqual(['a'])
    expect(await memberIds(db, s1)).toEqual(['a'])
  })

  it('ignores a stale round that read the stream before markReset', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b')], { checkpoint: 4 }) }], defs)
    const [{ gen }] = await readStreams(db, [s1])
    await markReset(db, s1)
    await applyResponse(db, [{ key: s1, gen, response: resp([doc('a')], { checkpoint: 9 }) }], defs)
    expect(await ids(db)).toEqual(['a', 'b'])
    expect(await memberIds(db, s1)).toEqual(['a', 'b'])
    expect(await readStreams(db, [s1])).toMatchObject([{ checkpoint: null, gen: 1, sweepPending: true }])
    await applyResponse(db, [{ key: s1, gen: 1, response: resp([doc('a')], { checkpoint: 5 }) }], defs)
    expect(await ids(db)).toEqual(['a'])
    expect(await readStreams(db, [s1])).toMatchObject([{ checkpoint: 5, gen: 1, sweepPending: false }])
  })

  it('rolls back every table when a write fails partway', async () => {
    const db = await open()
    vi.spyOn(db.table('_members'), 'bulkPut').mockRejectedValueOnce(new Error('boom'))
    await expect(applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')], { checkpoint: 3 }) }], defs)).rejects.toThrow()
    expect(await ids(db)).toEqual([])
    expect(await db.table('_members').count()).toBe(0)
    expect(await db.table('_streams').count()).toBe(0)
  })

  it('keeps a doc re-delivered on a later page of a multi-page reset', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b'), doc('c')]) }], defs)
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('b')], { reset: true, hasMore: true, checkpoint: 1 }) }], defs)
    await applyResponse(db, [{ key: s1, gen: 1, response: resp([doc('a')], { hasMore: true, checkpoint: 2 }) }], defs)
    expect(await ids(db)).toEqual(['a', 'b', 'c'])
    await applyResponse(db, [{ key: s1, gen: 1, response: resp([], { checkpoint: 3 }) }], defs)
    expect(await ids(db)).toEqual(['a', 'b'])
  })

  it('handles the same stream key twice in one call', async () => {
    const db = await open()
    await applyResponse(
      db,
      [
        { key: s1, gen: 0, response: resp([doc('a')], { hasMore: true, checkpoint: 1 }) },
        { key: s1, gen: 0, response: resp([doc('b'), { id: 'a', deleted: true }], { checkpoint: 2 }) },
      ],
      defs,
    )
    expect(await ids(db)).toEqual(['a', 'b'])
    expect(await memberIds(db, s1)).toEqual(['a', 'b'])
    expect((await readStreams(db, [s1]))[0].checkpoint).toBe(2)
  })
})
