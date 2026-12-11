import { describe, expect, it, vi } from 'vitest'
import Dexie from 'dexie'
import { defineCollection, type CollectionDef } from '../src/define'
import { clientId, dexieIndex, openDatabase, storesFor } from '../src/db'
import { withLock } from '../src/lock'
import { applyResponse, readStreams } from '../src/replication/store'

const clock = { now: Date.now(), lease: 60_000 }
import { SyncError } from '../src/protocol'

let counter = 0
const dbName = () => `db-test-${++counter}-${Math.random().toString(36).slice(2)}`

async function seed(db: Dexie, collection: string) {
  await db.table(collection).put({ _id: 'a', a: 1, b: 2 })
  await db.table('_streams').put({ key: `${collection}|`, checkpoint: 1 })
  await db.table('_streams').put({ key: `${collection}|s1`, checkpoint: 2 })
  await db.table('_members').put({ collection, scope: '', id: 'a' })
  await db.table('_members').put({ collection, scope: 's1', id: 'a' })
}

async function counts(db: Dexie, collection: string) {
  const streams = await db.table('_streams').where('key').startsWith(`${collection}|`).count()
  const members = await db.table('_members').filter((r) => r.collection === collection).count()
  return { docs: await db.table(collection).count(), streams, members }
}

describe('defineCollection', () => {
  it('translates index specs', () => {
    expect(dexieIndex({ a: 1 })).toBe('a')
    expect(dexieIndex({ a: 1, b: 1 })).toBe('[a+b]')
    expect(storesFor([defineCollection({ name: 'notes', indexes: [{ a: 1 }, { a: 1, b: 1 }] })]).notes).toBe(
      '_id, a, [a+b]',
    )
  })

  it('declares the service tables', () => {
    const stores = storesFor([defineCollection({ name: 'notes' })])
    expect(stores._meta).toBe('key')
    expect(stores._streams).toBe('key')
    expect(stores._members).toBe('[collection+scope+id], [collection+id]')
    expect(stores._outbox).toBe('seq')
    expect(stores._rejected).toBe('seq')
    expect(stores._base).toBe('[collection+id], collection')
    expect(stores.notes).toBe('_id')
  })

  it('rejects bad definitions', () => {
    expect(() => defineCollection({ name: '_x' })).toThrow(SyncError)
    expect(() => defineCollection({ name: '' })).toThrow(SyncError)
    expect(() => defineCollection({ name: 'notes', indexes: [{ _id: 1 }] })).toThrow(SyncError)
    expect(() => defineCollection({ name: 'notes', indexes: [{}] })).toThrow(SyncError)
    expect(() => defineCollection({ name: 'notes', writes: 'crud' })).toThrow(/not available/)
    expect(() => defineCollection({ name: 'notes', writes: 'crud' })).toThrowError(
      expect.objectContaining({ code: 'not_available' }),
    )
    expect(() => defineCollection({ name: '_x' })).toThrowError(expect.objectContaining({ code: 'bad_request' }))
  })

  it.each([
    ['a name with |', { name: 'no|tes' }],
    ['a name with a comma', { name: 'no,tes' }],
    ['a name with whitespace', { name: 'no tes' }],
    ['a name with +', { name: 'no+tes' }],
    ['a name with [', { name: 'no[tes' }],
    ['a non-integer version', { name: 'notes', version: 1.5 }],
    ['a zero version', { name: 'notes', version: 0 }],
    ['an index value other than 1', { name: 'notes', indexes: [{ a: -1 as unknown as 1 }] }],
    ['an index field with +', { name: 'notes', indexes: [{ 'a+b': 1 as const }] }],
  ])('rejects %s', (_, def) => {
    expect(() => defineCollection(def as CollectionDef)).toThrowError(expect.objectContaining({ code: 'bad_request' }))
  })

  it('accepts a valid definition', () => {
    const def: CollectionDef = { name: 'notes', indexes: [{ a: 1 }], scope: true, version: 3, writes: 'none' }
    expect(defineCollection(def)).toBe(def)
  })
})

describe('openDatabase', () => {
  it('keeps data when the schema is unchanged across reopen', async () => {
    const name = dbName()
    const defs = [defineCollection({ name: 'notes', indexes: [{ a: 1 }, { a: 1, b: 1 }] })]
    const db = await openDatabase(name, defs)
    await seed(db, 'notes')
    const verno = db.verno
    db.close()

    const again = await openDatabase(name, defs)
    expect(again.verno).toBe(verno)
    expect(await again.table('notes').get('a')).toEqual({ _id: 'a', a: 1, b: 2 })
    expect(await counts(again, 'notes')).toEqual({ docs: 1, streams: 2, members: 2 })
    expect(await again.table('notes').where('[a+b]').equals([1, 2]).count()).toBe(1)
    again.close()
  })

  it('clears a collection, its streams and members when its indexes change; other collections survive', async () => {
    const name = dbName()
    const tasks = defineCollection({ name: 'tasks', indexes: [{ a: 1 }] })
    const db = await openDatabase(name, [defineCollection({ name: 'notes', indexes: [{ a: 1 }] }), tasks])
    await seed(db, 'notes')
    await seed(db, 'tasks')
    const verno = db.verno
    db.close()

    const again = await openDatabase(name, [defineCollection({ name: 'notes', indexes: [{ b: 1 }] }), tasks])
    expect(again.verno).toBe(verno + 1)
    expect(await counts(again, 'notes')).toEqual({ docs: 0, streams: 2, members: 0 })
    expect(await counts(again, 'tasks')).toEqual({ docs: 1, streams: 2, members: 2 })
    await again.table('notes').put({ _id: 'n', b: 5 })
    expect(await again.table('notes').where('b').equals(5).count()).toBe(1)
    again.close()
  })

  it('adds and drops collections, keeping the rest', async () => {
    const name = dbName()
    const tasks = defineCollection({ name: 'tasks' })
    const db = await openDatabase(name, [defineCollection({ name: 'notes' }), tasks])
    await seed(db, 'notes')
    await seed(db, 'tasks')
    db.close()

    const again = await openDatabase(name, [tasks, defineCollection({ name: 'projects' })])
    expect(again.tables.map((t) => t.name).sort()).toEqual([
      '_base',
      '_members',
      '_meta',
      '_outbox',
      '_rejected',
      '_streams',
      'projects',
      'tasks',
    ])
    expect(await counts(again, 'tasks')).toEqual({ docs: 1, streams: 2, members: 2 })
    expect(await again.table('_streams').where('key').startsWith('notes|').count()).toBe(0)
    expect(await again.table('_members').filter((r) => r.collection === 'notes').count()).toBe(0)
    again.close()
  })

  it('opens a database made without the write tables: adds them and keeps every collection', async () => {
    const name = dbName()
    const old = new Dexie(name)
    old.version(1).stores({
      _meta: 'key',
      _streams: 'key',
      _members: '[collection+scope+id], [collection+id]',
      notes: '_id, a',
    })
    await old.open()
    await seed(old, 'notes')
    await old.table('_meta').put({ key: 'v:notes', value: 1 })
    await old.table('_meta').put({ key: 'clientId', value: 'c1' })
    old.close()

    const db = await openDatabase(name, [defineCollection({ name: 'notes', indexes: [{ a: 1 }] })])
    expect(db.verno).toBe(2)
    expect(db.tables.map((t) => t.name).sort()).toEqual(['_base', '_members', '_meta', '_outbox', '_rejected', '_streams', 'notes'])
    expect(await counts(db, 'notes')).toEqual({ docs: 1, streams: 2, members: 2 })
    expect(await db.table('_streams').get('notes|s1')).toEqual({ key: 'notes|s1', checkpoint: 2 })
    expect(await clientId(db)).toBe('c1')
    expect(await db.table('_outbox').count()).toBe(0)
    db.close()
  })

  it('a collection clear drops its _base rows and keeps the others', async () => {
    const name = dbName()
    const tasks = defineCollection({ name: 'tasks' })
    const db = await openDatabase(name, [defineCollection({ name: 'notes', version: 1 }), tasks])
    await db.table('_base').bulkPut([
      { collection: 'notes', id: 'a', doc: null },
      { collection: 'notes', id: 'b', doc: { _id: 'b' } },
      { collection: 'tasks', id: 'a', doc: null },
    ])
    db.close()

    const again = await openDatabase(name, [defineCollection({ name: 'notes', version: 2 }), tasks])
    expect(await again.table('_base').toArray()).toEqual([{ collection: 'tasks', id: 'a', doc: null }])
    again.close()

    const dropped = await openDatabase(name, [defineCollection({ name: 'notes', version: 2 })])
    expect(await dropped.table('_base').count()).toBe(0)
    dropped.close()
  })

  it('clears a collection when its version changes', async () => {
    const name = dbName()
    const v1: CollectionDef[] = [defineCollection({ name: 'notes', version: 1 }), defineCollection({ name: 'tasks' })]
    const db = await openDatabase(name, v1)
    await seed(db, 'notes')
    await seed(db, 'tasks')
    db.close()

    const same = await openDatabase(name, v1)
    expect(await counts(same, 'notes')).toEqual({ docs: 1, streams: 2, members: 2 })
    same.close()

    const v2 = [defineCollection({ name: 'notes', version: 2 }), defineCollection({ name: 'tasks' })]
    const again = await openDatabase(name, v2)
    expect(await counts(again, 'notes')).toEqual({ docs: 0, streams: 2, members: 0 })
    expect(await again.table('_streams').get('notes|s1')).toEqual({
      key: 'notes|s1',
      checkpoint: null,
      gen: 1,
      sweepPending: false,
      lastPulledAt: null,
      lastDigestAt: null,
    })
    expect(await counts(again, 'tasks')).toEqual({ docs: 1, streams: 2, members: 2 })
    expect(await again.table('_meta').get('v:notes')).toEqual({ key: 'v:notes', value: 2 })
    await seed(again, 'notes')
    again.close()

    const third = await openDatabase(name, v2)
    expect(await counts(third, 'notes')).toEqual({ docs: 1, streams: 2, members: 2 })
    third.close()
  })

  it('a version clear keeps stream rows with a new gen, so a round that read the old gen is skipped', async () => {
    const name = dbName()
    const key = { collection: 'notes', scope: 's1' }
    const db = await openDatabase(name, [defineCollection({ name: 'notes', scope: true })])
    const doc = (id: string) => ({ id, doc: { _id: id } })
    await applyResponse(db, [{ key, gen: 0, response: { changes: [doc('a')], checkpoint: 3, hasMore: false } }], [defineCollection({ name: 'notes', scope: true })], clock)
    const [{ gen }] = await readStreams(db, [key])
    await db.table('_streams').update('notes|s1', { leases: { tab: 1 }, dirty: true, doubts: true })

    const v2 = [defineCollection({ name: 'notes', scope: true, version: 2 })]
    const again = await openDatabase(name, v2)
    await applyResponse(db, [{ key, gen, response: { changes: [doc('stale')], checkpoint: 9, hasMore: false } }], v2, clock)
    expect(await again.table('notes').count()).toBe(0)
    const [cleared] = await readStreams(again, [key])
    expect(cleared).toMatchObject({ checkpoint: null, gen: gen + 1 })
    expect([cleared.leases, cleared.dirty, cleared.doubts]).toEqual([undefined, undefined, undefined])
    db.close()
    again.close()
  })

  it('checks versions under the round lock', async () => {
    const name = dbName()
    let release!: () => void
    const held = withLock(`apartx-sync:${name}:round`, () => new Promise<void>((r) => (release = r)))
    let opened = false
    const opening = openDatabase(name, [defineCollection({ name: 'notes' })]).then((db) => {
      opened = true
      return db
    })
    await new Promise((r) => setTimeout(r, 50))
    expect(opened).toBe(false)
    release()
    await held
    ;(await opening).close()
  })

  it('closes a stale connection when another one upgrades the schema', async () => {
    const name = dbName()
    const stale: string[] = []
    const first = await openDatabase(name, [defineCollection({ name: 'notes', indexes: [{ a: 1 }] })], {
      onStale: () => stale.push('first'),
    })
    await seed(first, 'notes')

    const second = await openDatabase(name, [defineCollection({ name: 'notes', indexes: [{ b: 1 }] })])
    expect(stale).toEqual(['first'])
    expect(first.isOpen()).toBe(false)
    await expect(first.table('notes').count()).rejects.toThrowError(
      expect.objectContaining({ name: 'DatabaseClosedError' }),
    )
    expect(first.isOpen()).toBe(false)
    expect(second.table('notes').schema.indexes.map((i) => i.src)).toEqual(['b'])
    expect(await counts(second, 'notes')).toEqual({ docs: 0, streams: 2, members: 0 })
    second.close()
  })

  it('reports a blocked upgrade and completes once the other connection closes', async () => {
    const name = dbName()
    const db = await openDatabase(name, [defineCollection({ name: 'notes' })])
    db.close()
    // A raw connection that ignores versionchange, like a tab that does not cooperate.
    const raw = await new Promise<IDBDatabase>((resolve, reject) => {
      const req = indexedDB.open(name)
      req.onsuccess = () => resolve(req.result)
      req.onerror = () => reject(req.error)
    })

    let blocked = 0
    const again = await openDatabase(name, [defineCollection({ name: 'notes', indexes: [{ a: 1 }] })], {
      onBlocked: () => {
        blocked++
        raw.close()
      },
    })
    expect(blocked).toBe(1)
    expect(again.table('notes').schema.indexes.map((i) => i.src)).toEqual(['a'])
    again.close()
  })

  it('closes the database when opening fails after the connection is up', async () => {
    let captured: Dexie | undefined
    const spy = vi.spyOn(Dexie.prototype, 'transaction').mockImplementationOnce(function (this: Dexie) {
      captured = this
      return Promise.reject(new Error('meta write failed')) as never
    })
    try {
      await expect(openDatabase(dbName(), [defineCollection({ name: 'notes' })])).rejects.toThrow('meta write failed')
    } finally {
      spy.mockRestore()
    }
    expect(captured).toBeDefined()
    expect(captured!.isOpen()).toBe(false)
  })

  it('makes a v4 clientId without crypto.randomUUID', async () => {
    const db = await openDatabase(dbName(), [defineCollection({ name: 'notes' })])
    const real = globalThis.crypto
    vi.stubGlobal('crypto', { getRandomValues: (a: Uint8Array<ArrayBuffer>) => real.getRandomValues(a) })
    try {
      expect(await clientId(db)).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/)
    } finally {
      vi.unstubAllGlobals()
      db.close()
    }
  })

  it('returns the same clientId across reopen and a different one for another database', async () => {
    const defs = [defineCollection({ name: 'notes' })]
    const name = dbName()
    const db = await openDatabase(name, defs)
    const id = await clientId(db)
    expect(id).toMatch(/^[0-9a-f-]{36}$/)
    expect(await clientId(db)).toBe(id)
    db.close()

    const again = await openDatabase(name, defs)
    expect(await clientId(again)).toBe(id)
    again.close()

    const other = await openDatabase(dbName(), defs)
    expect(await clientId(other)).not.toBe(id)
    other.close()
  })
})
