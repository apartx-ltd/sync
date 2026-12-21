import { describe, expect, it } from 'vitest'
import { steppableNumbers } from '../src/server-mongo/numbers'
import { mongoRemovals, type RemovalCursor } from '../src/server-mongo/removals'
import { tagRules } from '../src/server-mongo/tags'
import { tracked, type TrackedTarget } from '../src/server-mongo/tracked'
import { useMongo } from './support/mongo'
import { explained } from './support/explained'

const freshDb = useMongo()

function setup(over: Partial<TrackedTarget['options']> = {}, t = { now: 1_000 }) {
  const db = freshDb()
  const removals = mongoRemovals(db, { now: () => t.now })
  const collection = db.collection('notes')
  const target: TrackedTarget = {
    options: {
      collection,
      rules: tagRules({ access: [{ field: 'scope', values: () => [] }] }),
      updatedAt: 'updatedAt',
      membershipFields: ['archived'],
      removals,
      numbers: steppableNumbers(db),
      numberField: '_n',
      now: () => t.now,
      ...over,
    },
  }
  return { db, removals, collection, target, t }
}

describe('mongoRemovals', () => {
  const read = (r: ReturnType<typeof mongoRemovals>, access: string[], after: RemovalCursor | null, limit = 10) =>
    r.read('notes', access, { after, limit })

  it('rejects ttlDays below 2, since a source resets streams older than ttlDays - 1 days', () => {
    const db = freshDb()
    for (const ttlDays of [1, 1.5, 0, -1]) {
      expect(() => mongoRemovals(db, { ttlDays })).toThrowError(expect.objectContaining({ name: 'SyncError', code: 'bad_request' }))
    }
    expect(mongoRemovals(db, { ttlDays: 2 }).ttlDays).toBe(2)
  })

  it('record + read returns ids for matching access after the cursor, lowest number first', async () => {
    const { removals } = setup()
    await removals.ensureIndexes()
    await removals.record('notes', [{ id: 'a', tags: ['p1'] }], { n: 1 })
    await removals.record('notes', [{ id: 'b', tags: ['p1'] }, { id: 'a', tags: ['p1'] }], { n: 2 })
    const all = await read(removals, ['p1'], null)
    expect(all.ids).toEqual(['a', 'b'])
    expect(all.more).toBe(false)
    // the cursor stands on the last event read
    expect(all.next).toMatchObject({ n: 2 })
    const some = await read(removals, ['p1'], null, 1)
    expect(some).toMatchObject({ ids: ['a'], more: true })
    expect(some.next?.n).toBe(1)
    expect((await read(removals, ['p1'], some.next)).ids).toEqual(['b', 'a'])
  })

  it('reads by (n, _id), not by the order of writing: a lower n written later comes first', async () => {
    const { removals } = setup()
    await removals.ensureIndexes()
    await removals.record('notes', [{ id: 'late-high', tags: ['p'] }], { n: 9 })
    await removals.record('notes', [{ id: 'early-low', tags: ['p'] }], { n: 4 })
    await removals.record('notes', [{ id: 'same-n-first', tags: ['p'] }, { id: 'same-n-second', tags: ['p'] }], { n: 4 })
    expect((await read(removals, ['p'], null)).ids).toEqual(['early-low', 'same-n-first', 'same-n-second', 'late-high'])
    // the caller's cursor, set before the lower number appeared, picks it up on the next call
    const first = await read(removals, ['p'], null, 1)
    expect(first.ids).toEqual(['early-low'])
    const behind: RemovalCursor = { n: 3, id: '000000000000000000000000' }
    expect((await read(removals, ['p'], behind)).ids).toEqual(['early-low', 'same-n-first', 'same-n-second', 'late-high'])
    await removals.record('notes', [{ id: 'inserted-behind', tags: ['p'] }], { n: 4 })
    expect((await read(removals, ['p'], first.next)).ids).toEqual(['same-n-first', 'same-n-second', 'inserted-behind', 'late-high'])
  })

  it('record writes every entry with the given n and rejects an invalid one', async () => {
    const { db, removals } = setup()
    await removals.record('notes', [{ id: 'a', tags: ['p'] }, { id: 'b', tags: ['p'] }], { n: 7 })
    expect((await db.collection('sync-removals').find().toArray()).map((d) => [d.id, d.n])).toEqual([['a', 7], ['b', 7]])
    for (const n of [-1, 1.5, NaN, Infinity]) {
      await expect(removals.record('notes', [{ id: 'x', tags: ['p'] }], { n })).rejects.toMatchObject({ code: 'bad_request' })
    }
  })

  it('read never returns events of another access value or collection', async () => {
    const { removals } = setup()
    await removals.ensureIndexes()
    await removals.record('notes', [{ id: 'a', tags: ['p1'] }, { id: 'b', tags: ['p2'] }], { n: 1 })
    await removals.record('tasks', [{ id: 'c', tags: ['p1'] }], { n: 1 })
    expect((await read(removals, ['p1'], null)).ids).toEqual(['a'])
    expect((await read(removals, ['p1', 'p2'], null)).ids.sort()).toEqual(['a', 'b'])
    expect((await read(removals, [], null)).ids).toEqual([])
  })

  it('drains more than limit events sharing one n without repeats or looping', async () => {
    const { removals } = setup()
    await removals.ensureIndexes()
    await removals.record('notes', [{ id: 'a', tags: ['p'] }, { id: 'b', tags: ['p'] }, { id: 'c', tags: ['p'] }], { n: 3 })
    const seen: string[] = []
    let after: RemovalCursor | null = null
    for (let i = 0; i < 5; i++) {
      const r = await read(removals, ['p'], after, 1)
      seen.push(...r.ids)
      after = r.next
      if (!r.more) break
    }
    expect(seen).toEqual(['a', 'b', 'c'])
    expect(after?.n).toBe(3)
    // nothing is left after the last event
    expect(await read(removals, ['p'], after)).toEqual({ ids: [], next: after, more: false })
  })

  it('an event is readable as soon as it is recorded: there is no time horizon', async () => {
    const { removals } = setup()
    await removals.ensureIndexes()
    await removals.record('notes', [{ id: 'a', tags: ['p'] }], { n: 1 })
    const first = await read(removals, ['p'], null)
    expect(first.ids).toEqual(['a'])
    await removals.record('notes', [{ id: 'b', tags: ['p'] }], { n: 2 })
    expect((await read(removals, ['p'], first.next)).ids).toEqual(['b'])
  })

  it('an empty read gives back the cursor it was given, and null for none', async () => {
    const { removals } = setup()
    await removals.ensureIndexes()
    const ahead = { n: 9_000, id: 'ffffffffffffffffffffffff' }
    expect((await read(removals, ['p'], ahead)).next).toEqual(ahead)
    expect((await read(removals, ['p'], null)).next).toBeNull()
    expect((await read(removals, [], ahead)).next).toEqual(ahead)
  })

  it('rejects a limit below 1 or non-integer', async () => {
    const { removals } = setup()
    await expect(read(removals, ['p'], null, 0)).rejects.toMatchObject({ code: 'bad_request' })
    await expect(read(removals, ['p'], null, 1.5)).rejects.toMatchObject({ code: 'bad_request' })
  })

  it('rejects a malformed cursor', async () => {
    const { removals } = setup()
    const id = 'ffffffffffffffffffffffff'
    for (const after of [{ n: NaN, id }, { n: Infinity, id }, { n: 1.5, id }, { n: -1, id }, { n: 1, id: 'nope' }, { n: 1, id: 7 }] as RemovalCursor[]) {
      await expect(read(removals, ['p'], after)).rejects.toMatchObject({ code: 'bad_request' })
    }
  })

  it('read with 450 access values is sort-free and keeps (n, _id) order across chunks', async () => {
    const db = freshDb()
    let m: ReturnType<typeof explained> | undefined
    const measuredDb = new Proxy(db, {
      get(d, key) {
        if (key !== 'collection') return Reflect.get(d, key)
        return (name: string) => (m ??= explained(d.collection(name))).proxy
      },
    })
    const removals = mongoRemovals(measuredDb)
    await removals.ensureIndexes()
    const access = Array.from({ length: 450 }, (_, i) => `p${String(i).padStart(3, '0')}`)
    // 900 events, two per access value, three per write and two writes per number: ties on `n` across chunks
    for (let b = 0; b < 300; b++) {
      await removals.record('notes', [0, 1, 2].map((k) => ({ id: `x${b * 3 + k}`, tags: [access[((b * 3 + k) * 7) % 450]] })), {
        n: 1 + Math.floor(b / 2),
      })
    }
    await db.collection('sync-removals').insertOne({ collection: 'notes', id: 'other', tags: ['p999'], n: 50, at: new Date() })
    const all = await db
      .collection('sync-removals')
      .find({ collection: 'notes', tags: { $in: access } })
      .sort({ n: 1, _id: 1 })
      .toArray()
    expect(all).toHaveLength(900)
    const seen: string[] = []
    let after: RemovalCursor | null = null
    for (let i = 0; ; i++) {
      m!.begin()
      const r = await read(removals, access, after, 5)
      const page = m!.pages.at(-1)!
      expect(page.stages.filter((s) => s === 'SORT')).toEqual([])
      expect(page.finds).toBe(5)
      // limit + 1 per chunk, plus the events of the cursor's number up to the cursor (6 per number here)
      expect(page.docs).toBeLessThanOrEqual(5 * 6 + 6)
      seen.push(...r.ids)
      after = r.next
      if (!r.more) break
      const last = all[i * 5 + 4]
      expect(r.next).toEqual({ n: last.n, id: last._id.toHexString() })
    }
    expect(seen).toEqual(all.map((d) => d.id))
  }, 30_000)

  it('an event with several tags is read by any of them, its id once', async () => {
    const { removals } = setup()
    await removals.ensureIndexes()
    await removals.record('notes', [{ id: 'm', tags: ['a', 'b'] }, { id: 'o', tags: ['z'] }], { n: 1 })
    expect((await read(removals, ['b'], null)).ids).toEqual(['m'])
    expect((await read(removals, ['a', 'c'], null)).ids).toEqual(['m'])
    expect((await read(removals, ['a', 'b'], null)).ids).toEqual(['m'])
  })

  it('record skips an entry with no tags', async () => {
    const { db, removals } = setup()
    await removals.record('notes', [{ id: 'none', tags: [] }, { id: 'one', tags: ['p'] }], { n: 1 })
    expect((await db.collection('sync-removals').find().toArray()).map((d) => d.id)).toEqual(['one'])
    await removals.record('notes', [{ id: 'none', tags: [] }], { n: 2 })
    expect(await db.collection('sync-removals').countDocuments()).toBe(1)
  })

  it('read with 250 tags (three chunks) is sort-free, in (n, _id) order, an event spanning chunks once', async () => {
    const db = freshDb()
    let m: ReturnType<typeof explained> | undefined
    const measuredDb = new Proxy(db, {
      get(d, key) {
        if (key !== 'collection') return Reflect.get(d, key)
        return (name: string) => (m ??= explained(d.collection(name))).proxy
      },
    })
    const removals = mongoRemovals(measuredDb)
    await removals.ensureIndexes()
    const tags = Array.from({ length: 250 }, (_, i) => `t${String(i).padStart(3, '0')}`)
    for (let b = 0; b < 40; b++) {
      // every third event carries tags from two different chunks
      const own = tags[(b * 7) % 250]
      await removals.record('notes', [{ id: `x${b}`, tags: b % 3 === 0 ? [own, tags[(b * 7 + 120) % 250]] : [own] }], { n: 1 + Math.floor(b / 2) })
    }
    const all = await db.collection('sync-removals').find({ collection: 'notes' }).sort({ n: 1, _id: 1 }).toArray()
    const seen: string[] = []
    let after: RemovalCursor | null = null
    for (;;) {
      m!.begin()
      const r = await read(removals, tags, after, 5)
      expect(m!.pages.at(-1)!.stages.filter((s) => s === 'SORT')).toEqual([])
      expect(new Set(r.ids).size).toBe(r.ids.length)
      seen.push(...r.ids)
      after = r.next
      if (!r.more) break
    }
    expect(seen).toEqual(all.map((d) => d.id))
  }, 30_000)

  it('read with match gives the matching events and those without fields; more and next count what it gives', async () => {
    const { removals } = setup()
    await removals.ensureIndexes()
    const logged = ['scope', 'day']
    await removals.record('notes', [
      { id: 'm1', tags: ['p'], fields: { scope: 'p', day: 'mar' }, logged },
      { id: 'd1', tags: ['p'], fields: { scope: 'p', day: 'dec' }, logged },
      { id: 'old', tags: ['p'] },
    ], { n: 1 })
    await removals.record('notes', [
      { id: 'm2', tags: ['p'], fields: { scope: 'p', day: 'mar' }, logged },
      { id: 'd2', tags: ['p'], fields: { day: 'dec' }, logged },
    ], { n: 2 })
    const match = { 'fields.day': 'mar' }
    const roots = ['day']
    const all = await removals.read('notes', ['p'], { after: null, limit: 10, match, roots })
    expect(all).toMatchObject({ ids: ['m1', 'old', 'm2'], more: false })
    const first = await removals.read('notes', ['p'], { after: null, limit: 2, match, roots })
    expect(first).toMatchObject({ ids: ['m1', 'old'], more: true })
    expect(first.next?.n).toBe(1)
    const rest = await removals.read('notes', ['p'], { after: first.next, limit: 2, match, roots })
    expect(rest).toMatchObject({ ids: ['m2'], more: false })
    expect((await read(removals, ['p'], null)).ids).toEqual(['m1', 'd1', 'old', 'm2', 'd2'])
  })

  it('an event whose doc had no such field matches an equality with null, as the doc itself would', async () => {
    const { removals } = setup()
    await removals.ensureIndexes()
    const logged = ['scope', 'f']
    await removals.record('notes', [
      { id: 'none', tags: ['p'], fields: { scope: 'p' }, logged },
      { id: 'null', tags: ['p'], fields: { scope: 'p', f: null }, logged },
      { id: 'set', tags: ['p'], fields: { scope: 'p', f: 'x' }, logged },
    ], { n: 1 })
    const r = await removals.read('notes', ['p'], { after: null, limit: 10, match: { 'fields.f': null }, roots: ['f'] })
    expect(r.ids).toEqual(['none', 'null'])
  })

  it('an event narrows only when its logged names cover every root the match reads', async () => {
    const { removals } = setup()
    await removals.ensureIndexes()
    await removals.record('notes', [
      // recorded while membershipFields was ['a']: says nothing about b
      { id: 'early', tags: ['p'], fields: { scope: 'p', a: 1 }, logged: ['scope', 'a'] },
      // recorded with membershipFields ['a', 'b']: b was absent, so it is null
      { id: 'late', tags: ['p'], fields: { scope: 'p', a: 1 }, logged: ['scope', 'a', 'b'] },
      { id: 'lateX', tags: ['p'], fields: { scope: 'p', a: 1, b: 'x' }, logged: ['scope', 'a', 'b'] },
      // with fields but without logged: cannot be told apart, so it passes like an event of 0.3
      { id: 'bare', tags: ['p'], fields: { scope: 'p', a: 1 } },
    ], { n: 1 })
    const read = (match: Record<string, unknown>, roots: string[]) =>
      removals.read('notes', ['p'], { after: null, limit: 10, match, roots }).then((r) => r.ids)
    expect(await read({ 'fields.b': 'x' }, ['b'])).toEqual(['early', 'lateX', 'bare'])
    expect(await read({ 'fields.b': null }, ['b'])).toEqual(['early', 'late', 'bare'])
    // a match on a and b: only events that logged both are narrowed
    expect(await read({ 'fields.a': 1, 'fields.b': 'x' }, ['a', 'b'])).toEqual(['early', 'lateX', 'bare'])
    // on a field every event with `logged` kept, those are narrowed
    expect(await read({ 'fields.a': 2 }, ['a'])).toEqual(['bare'])
  })

  it('record stores fields and logged when given and none otherwise', async () => {
    const { db, removals } = setup()
    await removals.record('notes', [
      { id: 'a', tags: ['p'], fields: { scope: 'p', day: 'mar' }, logged: ['scope', 'day'] },
      { id: 'b', tags: ['p'] },
    ], { n: 1 })
    const docs = await db.collection('sync-removals').find().sort({ id: 1 }).toArray()
    expect(docs.map((d) => d.fields)).toEqual([{ scope: 'p', day: 'mar' }, undefined])
    expect(docs.map((d) => d.logged)).toEqual([['scope', 'day'], undefined])
  })

  it('read with match and 450 access values stays sort-free, one query per chunk', async () => {
    const db = freshDb()
    let m: ReturnType<typeof explained> | undefined
    const measuredDb = new Proxy(db, {
      get(d, key) {
        if (key !== 'collection') return Reflect.get(d, key)
        return (name: string) => (m ??= explained(d.collection(name))).proxy
      },
    })
    const removals = mongoRemovals(measuredDb)
    await removals.ensureIndexes()
    const access = Array.from({ length: 450 }, (_, i) => `p${String(i).padStart(3, '0')}`)
    for (let b = 0; b < 100; b++) {
      await removals.record(
        'notes',
        [0, 1, 2].map((k) => ({
          id: `x${b * 3 + k}`,
          tags: [access[((b * 3 + k) * 7) % 450]],
          fields: { day: k === 0 ? 'mar' : 'dec' },
          logged: ['day'],
        })),
        { n: b + 1 },
      )
    }
    const match = { $or: [{ 'fields.day': 'mar' }, { 'fields.day': { $gte: 'z' } }] }
    const seen: string[] = []
    let after: RemovalCursor | null = null
    for (;;) {
      m!.begin()
      const r = await removals.read('notes', access, { after, limit: 7, match, roots: ['day'] })
      const page = m!.pages.at(-1)!
      expect(page.stages.filter((s) => s === 'SORT')).toEqual([])
      expect(page.finds).toBe(5)
      seen.push(...r.ids)
      after = r.next
      if (!r.more) break
    }
    expect(seen).toEqual(Array.from({ length: 100 }, (_, b) => `x${b * 3}`))
  })

  it('read on a log whose indexes were never created fails, pointing at ensureIndexes()', async () => {
    const { removals } = setup()
    await removals.record('notes', [{ id: 'a', tags: ['p1'] }], { n: 1 })
    const err = await read(removals, ['p1'], null).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(Error)
    expect((err as Error).message).toMatch(/^sync-removals: index .* is missing, call ensureIndexes\(\)$/)
    expect((err as Error).cause).toMatchObject({ name: 'MongoServerError', code: 2 })
  })

  it('ensureIndexes creates the lookup index and the TTL index', async () => {
    const { db, removals } = setup()
    await removals.ensureIndexes()
    const idx = await db.collection('sync-removals').indexes()
    expect(idx.find((i) => i.name === 'collection_1_tags_1_n_1__id_1')).toBeTruthy()
    expect(idx.find((i) => i.name === 'at_1')?.expireAfterSeconds).toBe(30 * 86400)
  })
})

describe('tracked', () => {
  const log = (db: ReturnType<typeof freshDb>) => db.collection('sync-removals').find().toArray()
  /** Docs as a tracked write leaves them: tagged by their `scope` (a doc without one has no tags). */
  const tagged = <T extends Record<string, unknown>>(docs: T[]) =>
    docs.map((d) => (typeof d.scope === 'string' ? { ...d, _tags: [`scope:${d.scope}`], _tv: 1 } : d))

  it('deleteMany logs every removed doc with its tags', async () => {
    const { db, collection, target } = setup()
    await collection.insertMany(
      tagged([
        { _id: 'a' as any, scope: 'p1' },
        { _id: 'b' as any, scope: 'p2', archived: false },
        { _id: 'c' as any, scope: 'p3' },
      ]),
    )
    const w = tracked(target)
    expect(await w.deleteMany({ scope: { $in: ['p1', 'p2'] } })).toBe(2)
    expect(await collection.countDocuments()).toBe(1)
    const entries = (await log(db)).map((d) => [d.id, d.tags, d.collection, d.fields]).sort()
    // fields hold the membership values before the write; a field the doc lacks is not written
    expect(entries).toEqual([['a', ['scope:p1'], 'notes', {}], ['b', ['scope:p2'], 'notes', { archived: false }]])
    expect(await w.deleteOne({ _id: 'c' as any })).toBe(1)
    expect(await w.deleteOne({ _id: 'zzz' as any })).toBe(0)
    expect(await log(db)).toHaveLength(3)
  })

  it('updateOne bumps updatedAt and logs only when a field of the rules or a membership field changed', async () => {
    const t = { now: 5_000 }
    const { db, collection, target } = setup({}, t)
    await collection.insertMany(tagged([{ _id: 'a' as any, scope: 'p1', title: 'x', archived: false }]))
    const w = tracked(target)
    expect(await w.updateOne({ _id: 'a' as any }, { $set: { title: 'y' } })).toBe(1)
    expect((await collection.findOne({ _id: 'a' as any }))?.updatedAt).toEqual(new Date(5_000))
    expect(await log(db)).toHaveLength(0)

    t.now = 6_000
    await w.updateOne({ _id: 'a' as any }, { $set: { archived: true } })
    expect((await collection.findOne({ _id: 'a' as any }))?.updatedAt).toEqual(new Date(6_000))
    const entries = await log(db)
    expect(entries).toHaveLength(1)
    expect(entries[0]).toMatchObject({ id: 'a', tags: ['scope:p1'], collection: 'notes', fields: { archived: false } })

    // A write to the field of a rule logs the departure under the tags the doc had.
    await w.updateOne({ _id: 'a' as any }, { $set: { scope: 'p2' } })
    expect((await log(db)).map((d) => d.tags)).toEqual([['scope:p1'], ['scope:p1']])
    expect((await log(db)).map((d) => d.fields)).toEqual([{ archived: false }, { archived: true }])
    expect(await w.updateOne({ _id: 'nope' as any }, { $set: { title: 'z' } })).toBe(0)
  })

  it('deleteMany logs the batch before deleting it: a doc changed meanwhile is logged, not deleted', async () => {
    const { db, collection, target } = setup()
    await collection.insertMany(
      tagged([
        { _id: 'a' as any, scope: 'p1', kind: 'k' },
        { _id: 'b' as any, scope: 'p1', kind: 'k' },
      ]),
    )
    // A concurrent writer changes b between tracked's read and its delete, so b no longer matches.
    const racing = new Proxy(collection, {
      get(c, key) {
        if (key !== 'bulkWrite') return Reflect.get(c, key)
        return async (ops: any[], opts: any) => {
          await c.updateOne({ _id: 'b' as any }, { $set: { kind: 'other' } })
          return c.bulkWrite(ops, opts)
        }
      },
    })
    const w = tracked({ options: { ...target.options, collection: racing } })
    expect(await w.deleteMany({ kind: 'k' })).toBe(1)
    // The departure of b is logged although b stayed: harmless, a read checks the doc again.
    expect((await log(db)).map((d) => d.id)).toEqual(['a', 'b'])
    expect((await collection.find().toArray()).map((d) => d._id)).toEqual(['b'])
  })

  describe('batches', () => {
    const seed = (n: number, extra: Record<string, unknown> = { scope: 'p1' }) =>
      tagged(Array.from({ length: n }, (_, i) => ({ _id: `d${i}` as any, kind: 'k', ...extra })))

    /** Counts driver calls and records their first arguments (filter or bulk ops) and result sizes. */
    function counting(collection: any, hook?: (method: string) => Promise<void>) {
      const calls = { bulkWrite: [] as any[], findOneAndUpdate: [] as any[], find: 0, findSizes: [] as number[], batchSizes: [] as number[] }
      const proxy = new Proxy(collection, {
        get(c, key) {
          if (key === 'bulkWrite' || key === 'findOneAndUpdate') {
            return async (...args: any[]) => {
              await hook?.(key)
              calls[key].push(args[0])
              return (c as any)[key](...args)
            }
          }
          if (key === 'find') {
            return (...args: any[]) => {
              calls.find++
              const cursor = (c as any).find(...args)
              const batchSize = cursor.batchSize.bind(cursor)
              cursor.batchSize = (n: number) => {
                calls.batchSizes.push(n)
                return batchSize(n)
              }
              const toArray = cursor.toArray.bind(cursor)
              cursor.toArray = async () => {
                const docs = await toArray()
                calls.findSizes.push(docs.length)
                return docs
              }
              return cursor
            }
          }
          return Reflect.get(c, key)
        },
      })
      return { proxy, calls }
    }
    /** The `_id`s a bulk of conditional deletes names. */
    const idsOf = (ops: any[]): unknown[] => ops.map((op) => op.deleteOne.filter.$and[1]._id)

    it('deleteMany deletes in batches and logs every doc', async () => {
      const { db, collection, target } = setup()
      await collection.insertMany(seed(5))
      const { proxy, calls } = counting(collection)
      const w = tracked({ options: { ...target.options, collection: proxy } })
      expect(await w.deleteMany({ kind: 'k' }, { batch: 2 })).toBe(5)
      expect(await collection.countDocuments()).toBe(0)
      expect(await log(db)).toHaveLength(5)
      expect(calls.bulkWrite).toHaveLength(3)
      for (const s of calls.bulkWrite) expect(idsOf(s).length).toBeLessThanOrEqual(2)
      // the cursor fetches one batch at a time; the final check reads at most one batch
      expect(calls.batchSizes).toEqual([2])
      expect(Math.max(...calls.findSizes)).toBeLessThanOrEqual(2)
    })

    it('deleteMany reads the filter with one cursor, not a query per batch', async () => {
      const { collection, target } = setup()
      await collection.insertMany(seed(5))
      const { proxy, calls } = counting(collection)
      const w = tracked({ options: { ...target.options, collection: proxy } })
      expect(await w.deleteMany({ kind: 'k' }, { batch: 2 })).toBe(5)
      // the cursor, then one final check that reads empty
      expect(calls.find).toBe(2)
      expect(calls.findSizes).toEqual([0])
    })

    it('deleteMany signals once per batch', async () => {
      const { collection, target } = setup()
      await collection.insertMany(seed(5))
      const calls: string[][] = []
      const w = tracked(target, { signal: (k) => calls.push([...k]) })
      await w.deleteMany({ kind: 'k' }, { batch: 2 })
      expect(calls).toEqual([['scope:p1'], ['scope:p1'], ['scope:p1']])
    })

    it('deleteMany rejects when logging a batch fails, before deleting it; a re-run finishes', async () => {
      const { db, collection, target, removals } = setup()
      await collection.insertMany(seed(5))
      let n = 0
      const failing = { ...removals, record: async (...a: Parameters<typeof removals.record>) => {
        if (++n === 2) throw new Error('log down')
        return removals.record(...a)
      } } as typeof removals
      const w = tracked({ options: { ...target.options, removals: failing } })
      await expect(w.deleteMany({ kind: 'k' }, { batch: 2 })).rejects.toThrow('log down')
      expect(await collection.countDocuments()).toBe(3)
      expect(await log(db)).toHaveLength(2)
      expect(await tracked(target).deleteMany({ kind: 'k' }, { batch: 2 })).toBe(3)
      expect(await collection.countDocuments()).toBe(0)
    })

    it('deleteMany removes a doc that starts matching during the run', async () => {
      const { db, collection, target } = setup()
      await collection.insertMany(seed(4))
      let inserted = false
      const { proxy } = counting(collection, async (method) => {
        if (method !== 'bulkWrite' || inserted) return
        inserted = true
        await collection.insertMany(tagged([{ _id: 'late' as any, kind: 'k', scope: 'p1' }]))
      })
      const w = tracked({ options: { ...target.options, collection: proxy } })
      expect(await w.deleteMany({ kind: 'k' }, { batch: 2 })).toBe(5)
      expect(await collection.countDocuments()).toBe(0)
      expect(await log(db)).toHaveLength(5)
    })

    it('deleteMany deletes docs without tags and does not log them', async () => {
      const { db, collection, target } = setup()
      await collection.insertMany(seed(3, {}))
      const { proxy, calls } = counting(collection)
      expect(await tracked({ options: { ...target.options, collection: proxy } }).deleteMany({ kind: 'k' }, { batch: 2 })).toBe(3)
      expect(await collection.countDocuments()).toBe(0)
      expect(await log(db)).toHaveLength(0)
      expect(calls.bulkWrite).toHaveLength(2)
    })

    it('deleteMany without removals or without tag rules still deletes in batches', async () => {
      for (const over of [{ removals: undefined }, { rules: null }]) {
        const { db, collection, target } = setup(over)
        await collection.insertMany(seed(5))
        const { proxy, calls } = counting(collection)
        expect(await tracked({ options: { ...target.options, collection: proxy } }).deleteMany({ kind: 'k' }, { batch: 2 })).toBe(5)
        expect(await collection.countDocuments()).toBe(0)
        expect(await db.collection('sync-removals').countDocuments()).toBe(0)
        expect(calls.bulkWrite).toHaveLength(3)
      }
    })

    it('updateOne reads once and logs nothing when the modifier cannot move the doc', async () => {
      const { db, collection, target } = setup()
      await collection.insertMany(seed(1, { scope: 'u1' }))
      const { proxy, calls } = counting(collection)
      const signals: string[][] = []
      const w = tracked({ options: { ...target.options, collection: proxy } }, { signal: (k) => signals.push([...k]) })
      expect(await w.updateOne({ _id: 'd0' as any }, { $set: { kind: 'z' } })).toBe(1)
      expect(calls.find).toBe(1)
      expect(signals).toEqual([['scope:u1']])
      expect(await log(db)).toHaveLength(0)
    })

    it('updateOne still reads and logs when the modifier names a membership field', async () => {
      const { db, collection, target } = setup()
      await collection.insertMany(seed(1, { scope: 'a' }))
      const { proxy, calls } = counting(collection)
      const w = tracked({ options: { ...target.options, collection: proxy } })
      expect(await w.updateOne({ _id: 'd0' as any }, { $set: { archived: true } })).toBe(1)
      expect(calls.find).toBe(1)
      const entries = await log(db)
      expect(entries).toHaveLength(1)
      expect(entries[0].tags).toEqual(['scope:a'])
    })

    it('updateMany reads the docs once when the modifier cannot move them', async () => {
      const { db, collection, target } = setup()
      await collection.insertMany([...seed(2, { scope: 'p1' }), ...tagged([{ _id: 'x' as any, scope: 'p2' }])])
      const { proxy, calls } = counting(collection)
      const signals: string[][] = []
      const w = tracked({ options: { ...target.options, collection: proxy } }, { signal: (k) => signals.push([...k].sort()) })
      expect(await w.updateMany({}, { $set: { kind: 'z' } }, { batch: 2 })).toBe(3)
      expect(calls.find).toBe(1)
      // One conditional write per doc, under one number per batch.
      expect(calls.findOneAndUpdate).toHaveLength(3)
      expect(new Set((await collection.find().toArray()).map((d) => d._n)).size).toBe(2)
      expect(new Set(signals.flat())).toEqual(new Set(['scope:p1', 'scope:p2']))
      expect(await log(db)).toHaveLength(0)
    })

    it('updateMany writes in batches and logs every move', async () => {
      const { db, collection, target } = setup()
      await collection.insertMany(seed(5))
      const { proxy, calls } = counting(collection)
      const signals: string[][] = []
      const w = tracked({ options: { ...target.options, collection: proxy } }, { signal: (k) => signals.push([...k]) })
      expect(await w.updateMany({}, { $set: { scope: 'p2' } }, { batch: 2 })).toBe(5)
      expect(calls.findOneAndUpdate).toHaveLength(5)
      expect(new Set((await collection.find().toArray()).map((d) => d._n)).size).toBe(3)
      const entries = await log(db)
      expect(entries).toHaveLength(5)
      expect(entries.every((d) => d.tags[0] === 'scope:p1')).toBe(true)
      expect(signals).toHaveLength(3)
    })

    it('updateMany applies a non-idempotent update once per doc', async () => {
      const { collection, target } = setup()
      await collection.insertMany(seed(5, { scope: 'p1', n: 0 }))
      expect(await tracked(target).updateMany({ n: { $gte: 0 } }, { $inc: { n: 1 } }, { batch: 2 })).toBe(5)
      expect((await collection.find().toArray()).map((d) => d.n)).toEqual([1, 1, 1, 1, 1])
    })

    it('batch must be an integer >= 1', async () => {
      const { collection, target } = setup()
      await collection.insertMany(seed(2))
      const w = tracked(target)
      await expect(w.deleteMany({}, { batch: 0 })).rejects.toThrow('batch must be an integer >= 1')
      await expect(w.updateMany({}, { $set: { a: 1 } }, { batch: 1.5 })).rejects.toThrow('batch must be an integer >= 1')
      expect(await collection.countDocuments()).toBe(2)
      expect(await collection.countDocuments({ a: 1 })).toBe(0)
    })
  })

  it('a replacement detects a change of a Date-valued membership field, not an equal new Date', async () => {
    const t = { now: 5_000 }
    const { db, collection, target } = setup({ membershipFields: ['archivedAt'] }, t)
    await collection.insertMany(tagged([{ _id: 'a' as any, scope: 'p1', archivedAt: new Date(1_000) }]))
    const w = tracked(target)
    await w.replaceOne({ _id: 'a' as any }, { scope: 'p1', archivedAt: new Date(1_000), title: 'x' })
    expect(await log(db)).toHaveLength(0)
    await w.replaceOne({ _id: 'a' as any }, { scope: 'p1', archivedAt: new Date(2_000) })
    expect((await log(db)).map((d) => [d.id, d.tags])).toEqual([['a', ['scope:p1']]])
  })

  it('an update naming a membership field logs the departure before the write, changed value or not', async () => {
    const t = { now: 5_000 }
    const { db, collection, target } = setup({ membershipFields: ['archivedAt'] }, t)
    await collection.insertMany(tagged([{ _id: 'a' as any, scope: 'p1', archivedAt: new Date(1_000) }]))
    await tracked(target).updateOne({ _id: 'a' as any }, { $set: { archivedAt: new Date(1_000), title: 'x' } })
    expect((await log(db)).map((d) => [d.id, d.tags])).toEqual([['a', ['scope:p1']]])
  })

  it('updateMany handles a mix of changed and unchanged docs', async () => {
    const { db, collection, target } = setup()
    await collection.insertMany(
      tagged([
        { _id: 'a' as any, scope: 'p1', kind: 'k', archived: false },
        { _id: 'b' as any, scope: 'p2', kind: 'k', archived: true },
        { _id: 'c' as any, scope: 'p1', kind: 'other', archived: false },
      ]),
    )
    const w = tracked(target)
    expect(await w.updateMany({ kind: 'k' }, { $set: { archived: true } })).toBe(2)
    const entries = await log(db)
    // Logged before the write for every doc the modifier may move; b, already archived, does not leave: harmless.
    expect(entries.map((d) => [d.id, d.tags])).toEqual([['a', ['scope:p1']], ['b', ['scope:p2']]])
    expect((await collection.findOne({ _id: 'c' as any }))?.updatedAt).toBeUndefined()
    expect((await collection.findOne({ _id: 'b' as any }))?.updatedAt).toBeInstanceOf(Date)
  })

  it('rejects pipeline and replacement updates', async () => {
    const { collection, target } = setup()
    await collection.insertOne({ _id: 'a' as any, scope: 'p1' })
    const w = tracked(target)
    await expect(w.updateOne({}, [{ $set: { a: 1 } }] as any)).rejects.toThrow('operator update required')
    await expect(w.updateMany({}, { scope: 'p2' } as any)).rejects.toThrow('operator update required')
  })

  it('signals the tags of the affected docs once per call', async () => {
    const { collection, target } = setup()
    await collection.insertMany(
      tagged([
        { _id: 'a' as any, scope: 'p1', kind: 'k' },
        { _id: 'b' as any, scope: 'p1', kind: 'k' },
        { _id: 'c' as any, scope: 'p2', kind: 'k' },
      ]),
    )
    const calls: string[][] = []
    const w = tracked(target, { signal: (k) => calls.push([...k].sort()) })
    await w.updateMany({}, { $set: { title: 't' } })
    expect(calls).toEqual([['scope:p1', 'scope:p2']])
    await w.insertOne({ _id: 'd' as any, scope: 'p4' })
    await w.deleteMany({ scope: 'p1' })
    expect(calls).toEqual([['scope:p1', 'scope:p2'], ['scope:p4'], ['scope:p1']])
    await w.updateOne({ _id: 'nope' as any }, { $set: { x: 1 } })
    await w.deleteMany({ _id: 'nope' as any })
    expect(calls).toHaveLength(3)
  })

  it('applies the caller filter atomically and rejects a non-string _id', async () => {
    const { collection, target } = setup()
    await collection.insertOne({ _id: 'a' as any, scope: 'p1', n: 1 })
    const w = tracked(target)
    expect(await w.updateOne({ scope: 'p9' }, { $set: { n: 2 } })).toBe(0)
    expect(await w.deleteOne({ scope: 'p9' })).toBe(0)
    expect(await collection.countDocuments()).toBe(1)
    await expect(w.insertOne({ scope: 'p1' })).rejects.toMatchObject({ code: 'bad_request' })
  })

  it('stamps updatedAt but writes no log without removals or tag rules', async () => {
    const a = setup({ removals: undefined })
    await a.collection.insertOne({ _id: 'a' as any, scope: 'p1' })
    await tracked(a.target).updateOne({}, { $set: { scope: 'p2' } })
    await tracked(a.target).deleteOne({})
    expect(await a.db.collection('sync-removals').countDocuments()).toBe(0)

    const b = setup({ rules: null })
    await tracked(b.target).insertOne({ _id: 'a' as any, scope: 'p1' })
    await tracked(b.target).updateMany({}, { $set: { scope: 'p2' } })
    expect((await b.collection.findOne({}))?.updatedAt).toBeInstanceOf(Date)
    await tracked(b.target).deleteMany({})
    expect(await b.db.collection('sync-removals').countDocuments()).toBe(0)
  })
})
