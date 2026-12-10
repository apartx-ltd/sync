import { describe, expect, it } from 'vitest'
import Dexie from 'dexie'
import { defineCollection, type CollectionDef } from '../src/define'
import { clientId, dexieIndex, openDatabase, storesFor } from '../src/db'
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
    expect(stores.notes).toBe('_id')
  })

  it('rejects bad definitions', () => {
    expect(() => defineCollection({ name: '_x' })).toThrow(SyncError)
    expect(() => defineCollection({ name: '' })).toThrow(SyncError)
    expect(() => defineCollection({ name: 'notes', indexes: [{ _id: 1 }] })).toThrow(SyncError)
    expect(() => defineCollection({ name: 'notes', indexes: [{}] })).toThrow(SyncError)
    expect(() => defineCollection({ name: 'notes', writes: 'crud' })).toThrow(/not available/)
    try {
      defineCollection({ name: 'notes', writes: 'crud' })
    } catch (e) {
      expect((e as SyncError).code).toBe('not_available')
    }
    try {
      defineCollection({ name: '_x' })
    } catch (e) {
      expect((e as SyncError).code).toBe('bad_request')
    }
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
    expect(await counts(again, 'notes')).toEqual({ docs: 0, streams: 0, members: 0 })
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
    expect(again.tables.map((t) => t.name).sort()).toEqual(['_members', '_meta', '_streams', 'projects', 'tasks'])
    expect(await counts(again, 'tasks')).toEqual({ docs: 1, streams: 2, members: 2 })
    expect(await again.table('_streams').where('key').startsWith('notes|').count()).toBe(0)
    expect(await again.table('_members').filter((r) => r.collection === 'notes').count()).toBe(0)
    again.close()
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
    expect(await counts(again, 'notes')).toEqual({ docs: 0, streams: 0, members: 0 })
    expect(await counts(again, 'tasks')).toEqual({ docs: 1, streams: 2, members: 2 })
    expect(await again.table('_meta').get('v:notes')).toEqual({ key: 'v:notes', value: 2 })
    await seed(again, 'notes')
    again.close()

    const third = await openDatabase(name, v2)
    expect(await counts(third, 'notes')).toEqual({ docs: 1, streams: 2, members: 2 })
    third.close()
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
