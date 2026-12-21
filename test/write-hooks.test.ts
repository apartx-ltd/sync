import { describe, expect, it } from 'vitest'
import { ObjectId, type Collection } from 'mongodb'
import { mongoRemovals } from '../src/server-mongo/removals'
import { TagError, tagRules, type TagRules } from '../src/server-mongo/tags'
import { mongoSource } from '../src/server-mongo/mongo-source'
import { steppableNumbers, type Numbers } from '../src/server-mongo/numbers'
import { writeHooks, type WriteHooks, type WriteTicket } from '../src/server-mongo/write-hooks'
import type { Doc } from '../src/protocol'
import { useMongoReplSet } from './support/mongo'

const freshDb = useMongoReplSet()
const START = Date.UTC(2026, 0, 1)

type Ctx = { user: string }

/**
 * A write layer the way an application would build one on the raw driver collection: a number, the doc read,
 * its departure logged first, the write conditional on the number read, the number released.
 */
function hooked(raw: Collection<any>, hooks: WriteHooks) {
  /** Reads the doc and writes it conditionally until the write matches; `write` answers whether it did. */
  const one = async (id: string, leaves: boolean, write: (filter: object, ticket: WriteTicket) => Promise<boolean>) => {
    const ticket = await hooks.begin()
    try {
      for (;;) {
        const before = (await raw.findOne({ _id: id }, { projection: hooks.projection })) as Doc | null
        if (!before) return null
        await ticket.ahead([before])
        if (leaves) await hooks.leaving([before], ticket)
        ticket.assertAlive([id])
        if (await write({ _id: id, ...hooks.unchanged(before) }, ticket)) return before
      }
    } finally {
      await ticket.release()
    }
  }
  return {
    async insert(doc: Doc) {
      const ticket = await hooks.begin()
      try {
        const stamped = hooks.insert(doc, ticket)
        ticket.assertAlive([stamped._id])
        await raw.insertOne(stamped)
        hooks.inserted(stamped)
      } finally {
        await ticket.release()
      }
    },
    async update(id: string, modifier: Record<string, unknown>) {
      let after: Doc | null = null
      const before = await one(id, hooks.moves(modifier), async (filter, ticket) => {
        after = (await raw.findOneAndUpdate(filter, hooks.update(modifier, ticket) as any, { projection: hooks.projection, returnDocument: 'after' })) as Doc | null
        return after !== null
      })
      if (before) hooks.updated([before], after ? [after] : [])
    },
    async delete(id: string) {
      const before = await one(id, true, async (filter) => (await raw.deleteOne(filter)).deletedCount === 1)
      if (before) hooks.removed([before])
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
    access: [{ field: 'owner', values: (ctx) => [ctx.user] }],
    scope: (s) => ({ scope: s }),
    membershipFields: ['scope'],
    removals,
    numbers: steppableNumbers(db),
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

  it('signals the tags a doc had before a move', async () => {
    const { w, signals } = await setup()
    await w.insert(note('a', 's1', 'u1'))
    signals.length = 0
    await w.update('a', { $set: { owner: 'u2' } })
    expect(signals.flat()).toContain('owner:u1')
  })

  it('updated signals the tags before and after and logs nothing', async () => {
    const { hooks, source, signals } = await setup()
    const tagged = (d: Doc, owner = 'u1') => ({ ...d, _tags: [`owner:${owner}`] })
    hooks.updated([tagged(note('a')), tagged(note('b'))], [tagged({ _id: 'a', owner: 'u2', scope: 's1' }, 'u2')])
    expect(signals).toEqual([['owner:u1', 'owner:u2']])
    const logged = await source.options.removals!.read('notes', ['owner:u1'], { after: null, limit: 10 })
    expect(logged.ids).toEqual([])
  })

  it("leaving logs a doc with an ObjectId _id under the ticket's number, with every tag it had", async () => {
    const { hooks, raw } = await setup()
    const hex = '65a1b2c3d4e5f60718293a4b'
    const before = { _id: new ObjectId(hex), owner: 'u1', scope: 's1', _tags: ['owner:u1', 'public'] } as unknown as Doc
    const untagged = { _id: 'x', owner: 'u1', scope: 's1' }
    const ticket = await hooks.begin()
    await hooks.leaving([before, untagged], ticket)
    await ticket.release()
    expect(await raw.db.collection('sync-removals').find().toArray()).toEqual([
      expect.objectContaining({ id: hex, tags: ['owner:u1', 'public'], n: ticket.n }),
    ])
  })

  it('a ticket takes a fresh number only when a doc read carries its number or a higher one', async () => {
    const { hooks, raw } = await setup()
    const record = () => raw.db.collection('sync-numbers').findOne({ _id: 'notes' as any })
    const ticket = await hooks.begin()
    const first = ticket.n
    await ticket.ahead([{ _id: 'a', _n: first - 1 }, { _id: 'b' }])
    expect(ticket.n).toBe(first)
    await ticket.ahead([{ _id: 'a', _n: first + 5 }])
    expect(ticket.n).toBeGreaterThan(first + 5)
    expect((await record())!.pending.map((p: { n: number }) => p.n)).toEqual([ticket.n])
    await ticket.release()
    await ticket.release()
    expect((await record())!.pending).toEqual([])
  })

  it('stamps updatedAt, the number and the tags; unchanged filters on the number read', async () => {
    const { hooks } = await setup()
    const t = { n: 7 }
    expect(hooks.insert({ _id: 'a', _n: 1, _tags: ['x'], _tv: 9 }, t)).toEqual({ _id: 'a', _n: 7, updatedAt: new Date(START), _tags: [], _tv: 1 })
    expect(hooks.insert({ _id: 'a', owner: 'u1' }, t)).toEqual({ _id: 'a', owner: 'u1', _n: 7, updatedAt: new Date(START), _tags: ['owner:u1'], _tv: 1 })
    // An update that cannot change the tags hides only a doc it inserts; one that can hides the doc it writes.
    const hidden = { _tags: ['~retag'], _tv: 1 }
    expect(hooks.update({ $set: { x: 1 }, $setOnInsert: { _n: 1, updatedAt: 0, y: 2 } }, t)).toEqual({
      $set: { x: 1, updatedAt: new Date(START), _n: 7 },
      $setOnInsert: { y: 2, ...hidden },
    })
    expect(hooks.update({ $inc: { x: 1 }, $setOnInsert: { updatedAt: 0 } }, t)).toEqual({
      $inc: { x: 1 },
      $set: { updatedAt: new Date(START), _n: 7 },
      $setOnInsert: hidden,
    })
    expect(hooks.update({ $set: { owner: 'u2' }, $setOnInsert: { y: 2, _tv: 5 } }, t)).toEqual({
      $set: { owner: 'u2', updatedAt: new Date(START), _n: 7, ...hidden },
      $setOnInsert: { y: 2 },
    })
    expect(hooks.update({ $set: { _tags: ['owner:u9'] } }, t)).toEqual({ $set: { updatedAt: new Date(START), _n: 7, ...hidden } })
    expect([{ $set: { title: 'x' } }, { $set: { owner: 'u2' } }, { $unset: { 'owner.x': 1 } }, { $foo: {} }, { $set: { scope: 's2' } }].map((m) => hooks.retags(m))).toEqual([
      false, true, true, true, false,
    ])
    expect(hooks.replace({ x: 1 }, t)).toEqual({ x: 1, updatedAt: new Date(START), _n: 7, _tags: [], _tv: 1 })
    expect(hooks.unchanged({ _id: 'a', _n: 3, _tv: 1 })).toEqual({ _n: 3, _tv: 1 })
    expect(hooks.unchanged({ _id: 'a' })).toEqual({ _n: null, _tv: null })
    expect(hooks.projection).toEqual({ _id: 1, _n: 1, _tags: 1, _tv: 1, owner: 1, scope: 1 })
  })

  it('a doc read under other rules (another _tv, or none) moves and is hidden by any update', async () => {
    const { hooks } = await setup()
    const t = { n: 7 }
    const hidden = { _tags: ['~retag'], _tv: 1 }
    const plain = { $set: { title: 'x' } }
    const other = { _id: 'a', owner: 'u1', _tags: ['owner:u1', 'team:t1'], _tv: 2 }
    const untagged = { _id: 'a', owner: 'u1' }
    const current = { _id: 'a', owner: 'u1', _tags: ['owner:u1'], _tv: 1 }
    expect([other, untagged, current].map((d) => [hooks.retags(plain, d), hooks.moves(plain, d)])).toEqual([
      [true, true],
      [true, true],
      [false, false],
    ])
    expect([hooks.retags(plain), hooks.moves(plain)]).toEqual([false, false])
    expect(hooks.update(plain, t, other)).toEqual({ $set: { title: 'x', updatedAt: new Date(START), _n: 7, ...hidden } })
    expect(hooks.update(plain, t, current)).toEqual({ $set: { title: 'x', updatedAt: new Date(START), _n: 7 }, $setOnInsert: hidden })
  })

  it('removed and updated log the tags and membership values of the doc before the write', async () => {
    const { w, raw } = await setup()
    const log = async () =>
      (await raw.db.collection('sync-removals').find().sort({ _id: 1 }).toArray()).map((d) => [d.id, d.tags, d.fields])
    await w.insert(note('a', 's1'))
    await w.insert({ _id: 'b', owner: 'u1' })
    await w.insert(note('c', 's1'))
    await w.update('a', { $set: { scope: 's2' } })
    await w.update('c', { $set: { owner: 'u2' } })
    await w.delete('a')
    await w.delete('b')
    expect(await log()).toEqual([
      ['a', ['owner:u1'], { scope: 's1' }],
      ['c', ['owner:u1'], { scope: 's1' }],
      ['a', ['owner:u1'], { scope: 's2' }],
      ['b', ['owner:u1'], {}],
    ])
  })

  it('update rejects a replacement document', async () => {
    const { hooks } = await setup()
    expect(() => hooks.update({ title: 'x' }, { n: 1 })).toThrow('operator update required')
    expect(() => hooks.update({}, { n: 1 })).toThrow('operator update required')
  })

  it('moves: only modifiers that can reach a field of the tag rules or a membership field', () => {
    const target = {
      options: {
        collection: {} as any,
        rules: tagRules({ access: [{ field: 'owner', values: () => [] }] }) as TagRules<any> | null,
        updatedAt: 'updatedAt',
        membershipFields: ['scope', 'place'],
        numbers: {} as Numbers,
        numberField: '_n',
        now: () => 0,
      },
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
    const bare = writeHooks({ options: { ...target.options, rules: null } })
    expect(bare.moves({ $set: { scope: 'b' }, $foo: 1 })).toBe(false)
  })

  it('retags: $set of a rule field, $rename in both directions, an unknown operator; not another field', async () => {
    const { hooks } = await setup()
    const r = (m: Record<string, unknown>) => hooks.retags(m)
    expect(r({ $set: { owner: 'u2' } })).toBe(true)
    expect(r({ $set: { title: 'x' } })).toBe(false)
    expect(r({ $rename: { a: 'owner' } })).toBe(true)
    expect(r({ $rename: { owner: 'a' } })).toBe(true)
    expect(r({ $foo: { a: 1 } })).toBe(true)
  })

  it('tagsOf tags a doc as written by the rules, and throws TagError on a value they cannot read', async () => {
    const { hooks } = await setup()
    expect(hooks.tagsOf({ _id: 'a', owner: 'u1' })).toEqual({ _tags: ['owner:u1'], _tv: 1 })
    expect(() => hooks.tagsOf({ _id: 'a', owner: { x: 1 } })).toThrow(TagError)
  })

  it('leaving and signals never carry a reserved tag; a doc with only that tag logs nothing', async () => {
    const { hooks, raw, signals } = await setup()
    const ticket = await hooks.begin()
    await hooks.leaving(
      [
        { _id: 'a', owner: 'u1', scope: 's1', _tags: ['owner:u1', '~retag'] },
        { _id: 'b', owner: 'u1', scope: 's1', _tags: ['~retag'] },
      ] as Doc[],
      ticket,
    )
    await ticket.release()
    expect((await raw.db.collection('sync-removals').find().toArray()).map((e) => [e.id, e.tags])).toEqual([['a', ['owner:u1']]])
    hooks.updated([{ _id: 'a', _tags: ['~retag'] }], [{ _id: 'a', _tags: ['owner:u2', '~retag'] }])
    expect(signals).toEqual([['owner:u2']])
  })

  it('touched signals the tags of the docs once, without logging; a reserved tag is no one', async () => {
    const signals: string[][] = []
    const hooks = writeHooks(
      {
        options: {
          collection: {} as any,
          rules: tagRules({ access: [{ field: 'owner', values: () => [] }] }),
          updatedAt: 'updatedAt',
          membershipFields: [],
          numbers: {} as Numbers,
          numberField: '_n',
          now: () => 0,
        },
      },
      { signal: (k) => signals.push(k) },
    )
    hooks.touched([
      { _id: 'a', _tags: ['owner:u1'] },
      { _id: 'b', _tags: ['owner:u1'] },
      { _id: 'c', _tags: ['owner:u2', 'public'] },
      { _id: 'd' },
      { _id: 'e', _tags: ['~retag'] },
    ])
    expect(signals).toEqual([['owner:u1', 'owner:u2', 'public']])
  })
})
