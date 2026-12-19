import { afterEach, describe, expect, it, vi } from 'vitest'
import type Dexie from 'dexie'
import { defineCollection } from '../src/define'
import { openDatabase } from '../src/db'
import type { StreamKey, StreamResponse } from '../src/protocol'
import { applyResponse, claimStreams, doubtedStreams, dropMembers, markDoubtsChecked, markReset, memberIds, readStreams, releaseLeases, streamId, sweepLapsed, touchDigest } from '../src/replication/store'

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
const T = Date.UTC(2026, 0, 1)
const LEASE = 60_000
const clock = { now: T, lease: LEASE }
const later = { now: T + LEASE, lease: LEASE }
/** Marks streams as synced by a tab right now, so their memberships pin docs. */
const live = (db: Dexie, keys: StreamKey[], tab = 'tab') => claimStreams(db, keys, tab, clock)
const member = (db: Dexie, key: StreamKey, id: string) => db.table('_members').get([key.collection, key.scope ?? '', id])

afterEach(() => vi.restoreAllMocks())

describe('store', () => {
  it('upserts docs and records membership', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a', { n: 1 }), doc('b')], { checkpoint: 7 }) }], defs, clock)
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
    await applyResponse(db, [{ key: s2, gen: 0, response: resp([], { checkpoint: 2 }) }], defs, clock)
    const states = await readStreams(db, [s1, s2, { collection: 'tasks', scope: null }])
    expect(states.map((s) => s.scope)).toEqual(['s1', 's2', null])
    expect(states[0]).toMatchObject({ checkpoint: null, gen: 0, sweepPending: false, lastPulledAt: null, lastDigestAt: null })
    expect(states[1].checkpoint).toBe(2)
  })

  it('keeps a doc delivered by two streams until both drop it', async () => {
    const db = await open()
    await live(db, [s1, s2])
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('x')]) }, { key: s2, gen: 0, response: resp([doc('x')]) }], defs, clock)
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([{ id: 'x', deleted: true }]) }], defs, clock)
    expect(await ids(db)).toEqual(['x'])
    await applyResponse(db, [{ key: s2, gen: 0, response: resp([{ id: 'x', deleted: true }]) }], defs, clock)
    expect(await ids(db)).toEqual([])
    expect(await db.table('_members').count()).toBe(0)
  })

  it('applies upserts of all streams before deletes within one call', async () => {
    const db = await open()
    await live(db, [s1, s2])
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('x')]) }], defs, clock)
    await applyResponse(
      db,
      [
        { key: s1, gen: 0, response: resp([{ id: 'x', deleted: true }]) },
        { key: s2, gen: 0, response: resp([doc('x', { moved: true })]) },
      ],
      defs,
      clock,
    )
    expect(await db.table('notes').get('x')).toMatchObject({ moved: true })
    expect(await memberIds(db, s1)).toEqual([])
    expect(await memberIds(db, s2)).toEqual(['x'])
  })

  it('ignores deleted for an unknown id and tolerates the same doc twice', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([{ id: 'ghost', deleted: true }, doc('a'), doc('a', { v: 2 })]) }], defs, clock)
    expect(await ids(db)).toEqual(['a'])
    expect(await db.table('notes').get('a')).toMatchObject({ v: 2 })
    expect(await memberIds(db, s1)).toEqual(['a'])
  })

  it('ignores a delete for an id upserted in the same response of the same stream', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([{ id: 'a', deleted: true }, doc('a')]) }], defs, clock)
    expect(await ids(db)).toEqual(['a'])
  })

  it('reset keeps old docs visible until the stream completes, then sweeps the ones not re-delivered', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b')]) }], defs, clock)
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')], { reset: true, hasMore: true, checkpoint: 1 }) }], defs, clock)
    expect(await ids(db)).toEqual(['a', 'b'])
    const [mid] = await readStreams(db, [s1])
    expect(mid).toMatchObject({ gen: 1, sweepPending: true, checkpoint: 1 })
    await applyResponse(db, [{ key: s1, gen: 1, response: resp([], { checkpoint: 2 }) }], defs, clock)
    expect(await ids(db)).toEqual(['a'])
    expect(await memberIds(db, s1)).toEqual(['a'])
    const [end] = await readStreams(db, [s1])
    expect(end).toMatchObject({ gen: 1, sweepPending: false })
  })

  it('sweep keeps a doc still held by another stream', async () => {
    const db = await open()
    await live(db, [s1, s2])
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')]) }, { key: s2, gen: 0, response: resp([doc('a')]) }], defs, clock)
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([], { reset: true }) }], defs, clock)
    expect(await ids(db)).toEqual(['a'])
    expect(await memberIds(db, s1)).toEqual([])
    expect(await memberIds(db, s2)).toEqual(['a'])
  })

  it('skips an entry with error, leaving its checkpoint untouched', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')], { checkpoint: 1 }) }], defs, clock)
    await applyResponse(
      db,
      [{ key: s1, gen: 0, response: resp([doc('z')], { checkpoint: 9, error: { code: 'internal', message: 'x' } }) }],
      defs,
      clock,
    )
    expect(await ids(db)).toEqual(['a'])
    expect((await readStreams(db, [s1]))[0].checkpoint).toBe(1)
  })

  it('dropMembers removes orphaned docs only', async () => {
    const db = await open()
    await live(db, [s1, s2])
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b')]) }, { key: s2, gen: 0, response: resp([doc('b')]) }], defs, clock)
    await dropMembers(db, s1, ['a', 'b', 'nope'], clock)
    expect(await ids(db)).toEqual(['b'])
    expect(await memberIds(db, s1)).toEqual([])
    expect(await memberIds(db, s2)).toEqual(['b'])
  })

  it('a doc whose remaining memberships all lapsed goes with them, and their streams turn dirty', async () => {
    const db = await open()
    await live(db, [s1, s2])
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b')]) }, { key: s2, gen: 0, response: resp([doc('a')]) }], defs, clock)
    await releaseLeases(db, 'tab', [s1])
    await dropMembers(db, s2, ['a'], clock)
    expect(await ids(db)).toEqual(['b']) // b is held only by the lapsed stream and was never in doubt: it stays
    expect(await memberIds(db, s1)).toEqual(['b'])
    const [one, two] = await readStreams(db, [s1, s2])
    expect(one.dirty).toBe(true)
    expect(two.dirty).toBeUndefined()
  })

  it('a live membership keeps the doc in doubt; the doc goes once that stream lapses', async () => {
    const db = await open()
    await live(db, [s1, s2])
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b')]) }, { key: s2, gen: 0, response: resp([doc('a')]) }], defs, clock)
    await dropMembers(db, s2, ['a'], clock)
    expect(await ids(db)).toEqual(['a', 'b'])
    expect(await member(db, s1, 'a')).toMatchObject({ doubt: true })
    expect((await readStreams(db, [s1]))[0].doubts).toBe(true)
    await sweepLapsed(db, clock) // s1 is still live: nothing happens
    expect(await ids(db)).toEqual(['a', 'b'])
    await sweepLapsed(db, later)
    expect(await ids(db)).toEqual(['b'])
    expect(await memberIds(db, s1)).toEqual(['b'])
    const [one] = await readStreams(db, [s1])
    expect(one.dirty).toBe(true)
    expect(one.doubts).toBeUndefined()
  })

  it('a membership held by this tab\'s own fresh lease is not put in doubt; one held by another tab is', async () => {
    const db = await open()
    const s3: StreamKey = { collection: 'notes', scope: 's3' }
    await live(db, [s1, s3])
    await live(db, [s2], 'other')
    await applyResponse(db, [s1, s2, s3].map((key) => ({ key, gen: 0, response: resp([doc('a')]) })), defs, clock)
    await dropMembers(db, s3, ['a'], { ...clock, tabId: 'tab' })
    expect(await ids(db)).toEqual(['a'])
    expect((await member(db, s1, 'a')).doubt).toBeUndefined()
    expect((await member(db, s2, 'a')).doubt).toBe(true)
    const [one, two] = await readStreams(db, [s1, s2])
    expect(one.doubts).toBeUndefined()
    expect(two.doubts).toBe(true)
  })

  it('an upsert clears the doubt of that membership, so the doc survives its stream lapsing', async () => {
    const db = await open()
    await live(db, [s1, s2])
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')]) }, { key: s2, gen: 0, response: resp([doc('a')]) }], defs, clock)
    await dropMembers(db, s2, ['a'], clock)
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a', { v: 2 })]) }], defs, clock)
    expect((await member(db, s1, 'a')).doubt).toBeUndefined()
    await sweepLapsed(db, later)
    expect(await ids(db)).toEqual(['a'])
    const [one] = await readStreams(db, [s1])
    expect(one.dirty).toBeUndefined()
    expect(one.doubts).toBeUndefined()
  })

  it('a doubted doc another live stream still holds survives the sweep, losing its doubt', async () => {
    const db = await open()
    const s3: StreamKey = { collection: 'notes', scope: 's3' }
    await live(db, [s1, s2, s3])
    await applyResponse(db, [s1, s2, s3].map((key) => ({ key, gen: 0, response: resp([doc('a')]) })), defs, clock)
    await dropMembers(db, s3, ['a'], clock)
    await claimStreams(db, [s2], 'tab', { now: T + LEASE / 2, lease: LEASE })
    await sweepLapsed(db, { now: T + LEASE, lease: LEASE }) // s1 lapsed, s2 still live
    expect(await ids(db)).toEqual(['a'])
    expect((await member(db, s1, 'a')).doubt).toBeUndefined()
    expect((await member(db, s2, 'a')).doubt).toBe(true)
    expect((await readStreams(db, [s1]))[0].dirty).toBeUndefined()
  })

  it('claimStreams stamps the lease, prunes lapsed ones and resets a dirty stream', async () => {
    const db = await open()
    await claimStreams(db, [s1], 'old', { now: T - LEASE, lease: LEASE })
    await claimStreams(db, [s1], 'other', { now: T - 1, lease: LEASE })
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')], { checkpoint: 5 }) }], defs, clock)
    await live(db, [s1])
    expect((await readStreams(db, [s1]))[0].leases).toEqual({ other: T - 1, tab: T })
    await db.table('_streams').update(streamId(s1), { dirty: true })
    await live(db, [s1, s2])
    const [one, two] = await readStreams(db, [s1, s2])
    expect(one).toMatchObject({ checkpoint: null, gen: 1, sweepPending: true })
    expect(one.dirty).toBeUndefined()
    expect(two).toMatchObject({ checkpoint: null, gen: 0, leases: { tab: T } })
  })

  it('releaseLeases drops only this tab\'s lease, on the given streams or on all', async () => {
    const db = await open()
    await live(db, [s1, s2])
    await live(db, [s1], 'other')
    await releaseLeases(db, 'tab', [s1])
    expect((await readStreams(db, [s1, s2])).map((s) => s.leases)).toEqual([{ other: T }, { tab: T }])
    await releaseLeases(db, 'tab')
    await releaseLeases(db, 'other')
    expect((await readStreams(db, [s1, s2])).map((s) => s.leases)).toEqual([{}, {}])
  })

  it('doubtedStreams lists live, clean, unchecked doubted streams of known tables, least recently pulled first, up to max', async () => {
    const db = await open()
    const k = (scope: string): StreamKey => ({ collection: 'notes', scope })
    const scopes = ['old', 'mid', 'new', 'mine', 'dirty', 'checked', 'lapsed', 'calm', 'never']
    await live(db, scopes.map(k), 'other')
    await db.table('_streams').put({ ...(await db.table('_streams').get('notes|lapsed')), leases: { other: T - LEASE } })
    const patch = (scope: string, p: Record<string, unknown>) => db.table('_streams').update(`notes|${scope}`, p)
    await patch('old', { doubts: true, lastPulledAt: 1 })
    await patch('mid', { doubts: true, lastPulledAt: 2 })
    await patch('new', { doubts: true, lastPulledAt: 3 })
    await patch('never', { doubts: true, lastPulledAt: null })
    await patch('mine', { doubts: true, lastPulledAt: 0 })
    await patch('dirty', { doubts: true, dirty: true, lastPulledAt: 0 })
    await patch('checked', { doubts: true, doubtsChecked: true, lastPulledAt: 0 })
    await patch('lapsed', { doubts: true, lastPulledAt: 0 })
    await db.table('_streams').put({ key: 'gone|x', collection: 'gone', scope: 'x', checkpoint: null, gen: 0, sweepPending: false, lastPulledAt: 0, lastDigestAt: null, leases: { other: T }, doubts: true })
    expect(await doubtedStreams(db, clock, [k('mine')], 10)).toEqual([k('never'), k('old'), k('mid'), k('new')])
    expect(await doubtedStreams(db, clock, [k('mine')], 2)).toEqual([k('never'), k('old')])
    await markDoubtsChecked(db, [k('old'), k('calm')])
    expect(await doubtedStreams(db, clock, [], 10)).toEqual([k('never'), k('mine'), k('mid'), k('new')])
    const [old, calm] = await readStreams(db, [k('old'), k('calm')])
    expect(old.doubtsChecked).toBe(true)
    expect(calm.doubtsChecked).toBeUndefined() // no doubt to check
  })

  it('a new doubt clears doubtsChecked; sweepLapsed clears it along with doubts', async () => {
    const db = await open()
    await live(db, [s1, s2])
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b')]) }, { key: s2, gen: 0, response: resp([doc('a'), doc('b')]) }], defs, clock)
    await dropMembers(db, s2, ['a'], clock)
    await markDoubtsChecked(db, [s1])
    expect((await readStreams(db, [s1]))[0]).toMatchObject({ doubts: true, doubtsChecked: true })
    await dropMembers(db, s2, ['b'], clock)
    expect((await readStreams(db, [s1]))[0].doubtsChecked).toBeUndefined()
    await markDoubtsChecked(db, [s1])
    await sweepLapsed(db, later)
    const [one] = await readStreams(db, [s1])
    expect(one.doubts).toBeUndefined()
    expect(one.doubtsChecked).toBeUndefined()
  })

  it('markReset and touchDigest update the stream row', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')], { checkpoint: 5 }) }], defs, clock)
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
    await applyResponse(db, [{ key, gen: 0, response: resp([doc('t')]) }], defs, clock)
    expect(await memberIds(db, key)).toEqual(['t'])
    expect(await db.table('_members').toArray()).toMatchObject([{ collection: 'tasks', scope: '', id: 't', gen: 0 }])
  })

  it('warns once per collection and field when an indexed field holds an array', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const db = await open()
    const key = { collection: 'tagged', scope: null }
    await applyResponse(db, [{ key, gen: 0, response: resp([doc('a', { warnOnlyHere: ['x'] }), doc('b', { warnOnlyHere: ['y'] })]) }], defs, clock)
    await applyResponse(db, [{ key, gen: 0, response: resp([doc('c', { warnOnlyHere: ['z'], q: [1] })]) }], defs, clock)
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
      clock,
    )
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('ghosts'))
    expect(await ids(db)).toEqual(['a'])
    expect((await readStreams(db, [{ collection: 'ghosts', scope: null }]))[0].checkpoint).toBeNull()
  })

  it('treats internal tables as unknown collections', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const db = await open()
    await applyResponse(db, [{ key: { collection: '_members', scope: null }, gen: 0, response: resp([doc('m')]) }], defs, clock)
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('_members'))
    expect(await db.table('_members').count()).toBe(0)
    expect(await db.table('_streams').count()).toBe(0)
  })

  it('skips a change whose id differs from doc._id', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([{ id: 'x', doc: { _id: 'y' } }, doc('a')]) }], defs, clock)
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('mismatched'))
    expect(await ids(db)).toEqual(['a'])
    expect(await memberIds(db, s1)).toEqual(['a'])
  })

  it('ignores a stale round that read the stream before markReset', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b')], { checkpoint: 4 }) }], defs, clock)
    const [{ gen }] = await readStreams(db, [s1])
    await markReset(db, s1)
    await applyResponse(db, [{ key: s1, gen, response: resp([doc('a')], { checkpoint: 9 }) }], defs, clock)
    expect(await ids(db)).toEqual(['a', 'b'])
    expect(await memberIds(db, s1)).toEqual(['a', 'b'])
    expect(await readStreams(db, [s1])).toMatchObject([{ checkpoint: null, gen: 1, sweepPending: true }])
    await applyResponse(db, [{ key: s1, gen: 1, response: resp([doc('a')], { checkpoint: 5 }) }], defs, clock)
    expect(await ids(db)).toEqual(['a'])
    expect(await readStreams(db, [s1])).toMatchObject([{ checkpoint: 5, gen: 1, sweepPending: false }])
  })

  it('rolls back every table when a write fails partway', async () => {
    const db = await open()
    vi.spyOn(db.table('_members'), 'bulkPut').mockRejectedValueOnce(new Error('boom'))
    await expect(applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')], { checkpoint: 3 }) }], defs, clock)).rejects.toThrow()
    expect(await ids(db)).toEqual([])
    expect(await db.table('_members').count()).toBe(0)
    expect(await db.table('_streams').count()).toBe(0)
  })

  it('keeps a doc re-delivered on a later page of a multi-page reset', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a'), doc('b'), doc('c')]) }], defs, clock)
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('b')], { reset: true, hasMore: true, checkpoint: 1 }) }], defs, clock)
    await applyResponse(db, [{ key: s1, gen: 1, response: resp([doc('a')], { hasMore: true, checkpoint: 2 }) }], defs, clock)
    expect(await ids(db)).toEqual(['a', 'b', 'c'])
    await applyResponse(db, [{ key: s1, gen: 1, response: resp([], { checkpoint: 3 }) }], defs, clock)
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
      clock,
    )
    expect(await ids(db)).toEqual(['a', 'b'])
    expect(await memberIds(db, s1)).toEqual(['a', 'b'])
    expect((await readStreams(db, [s1]))[0].checkpoint).toBe(2)
  })
})

describe('store: rows apply by change number', () => {
  const row = (db: Dexie, id: string) => db.table('notes').get(id)

  it('a late page does not overwrite a newer row', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 12, v: 'new' })]) }], defs, clock)
    await applyResponse(db, [{ key: s2, gen: 0, response: resp([doc('a', { _n: 10, v: 'old' })]) }], defs, clock)
    expect(await row(db, 'a')).toEqual({ _id: 'a', _n: 12, v: 'new' })
    expect(await memberIds(db, s2)).toEqual(['a'])
    expect(await memberIds(db, s1)).toEqual(['a'])
  })

  it('an equal or greater number replaces the row', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 5, v: 1 })]) }], defs, clock)
    await applyResponse(db, [{ key: s2, gen: 0, response: resp([doc('a', { _n: 5, v: 2 })]) }], defs, clock)
    expect(await row(db, 'a')).toEqual({ _id: 'a', _n: 5, v: 2 })
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 6, v: 3 })]) }], defs, clock)
    expect(await row(db, 'a')).toEqual({ _id: 'a', _n: 6, v: 3 })
  })

  it('a doc without a numeric number on either side applies as before', async () => {
    const db = await open()
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 9, v: 1 })]) }], defs, clock)
    await applyResponse(db, [{ key: s2, gen: 0, response: resp([doc('a', { v: 2 })]) }], defs, clock)
    expect(await row(db, 'a')).toEqual({ _id: 'a', v: 2 })
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 1, v: 3 })]) }], defs, clock)
    expect(await row(db, 'a')).toEqual({ _id: 'a', _n: 1, v: 3 })
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: '99', v: 4 })]) }], defs, clock)
    expect(await row(db, 'a')).toEqual({ _id: 'a', _n: '99', v: 4 })
  })

  it('the same doc twice in one call keeps the higher number', async () => {
    const db = await open()
    await applyResponse(
      db,
      [
        { key: s1, gen: 0, response: resp([doc('a', { _n: 8 })]) },
        { key: s2, gen: 0, response: resp([doc('a', { _n: 3 })]) },
      ],
      defs,
      clock,
    )
    expect(await row(db, 'a')).toEqual({ _id: 'a', _n: 8 })
    expect(await memberIds(db, s2)).toEqual(['a'])
  })

  it('a row never goes back between two applied pages', async () => {
    // Two streams deliver versions of the same docs, each in its own increasing order, interleaved at random:
    // the row holds the highest number delivered so far, after every page.
    let seed = 7
    const rand = () => {
      seed = (seed * 1103515245 + 12345) & 0x7fffffff
      return seed / 0x80000000
    }
    const docIds = ['a', 'b', 'c']
    for (let run = 0; run < 200; run++) {
      const db = await open()
      const next = [new Map<string, number>(), new Map<string, number>()]
      const best = new Map<string, number>()
      for (let step = 0; step < 12; step++) {
        const k = rand() < 0.5 ? 0 : 1
        const changes = docIds
          .filter(() => rand() < 0.6)
          .map((id) => {
            // A stream reads forward: each delivery of a doc is newer than its last one in that stream.
            const n = (next[k].get(id) ?? 0) + 1 + Math.floor(rand() * 4)
            next[k].set(id, n)
            return doc(id, { _n: n, by: k })
          })
        await applyResponse(db, [{ key: k === 0 ? s1 : s2, gen: 0, response: resp(changes) }], defs, clock)
        for (const c of changes) best.set(c.id, Math.max(best.get(c.id) ?? 0, (c.doc as Record<string, unknown>)._n as number))
        for (const [id, n] of best) {
          const stored = await row(db, id)
          if (stored?._n !== n) throw new Error(`run ${run} step ${step}: ${id} holds ${String(stored?._n)}, the highest delivered is ${n}`)
        }
      }
      db.close()
    }
  })
})
