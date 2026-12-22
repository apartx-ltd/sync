import assert from 'node:assert/strict'
import { MongoInternals } from 'meteor/mongo'
import { Random } from 'meteor/random'
import { Sync } from 'meteor/apartx:sync'

const db = () => MongoInternals.defaultRemoteCollectionDriver().mongo.db
const rules = { access: [{ field: 'ownerId', values: () => ['u1'] }], scope: 'projectId' }
// The stored tags of a seeded doc of owner u1, as a tracked write would have stamped them.
const TAGGED = { _tags: ['ownerId:u1'], _tv: 1 }

describe('Sync.Collection with matb33:collection-hooks', () => {
  let n: string
  let Notes: any
  let events: any[]

  const removals = () => db().collection('sync-removals').find({ collection: n }).toArray()

  beforeEach(() => {
    Sync._reset()
    events = []
    Sync.configure({ signal: { publish: (e) => events.push(e), subscribe: () => () => {} } })
    n = 't_' + Random.id()
    Notes = new Sync.Collection<any>(n, { scope: true })
    Notes.publish(rules)
  })
  after(() => Sync._reset())

  it('before and after hooks of collection-hooks still fire, and the write is tracked', async () => {
    let beforeUpdate = false
    let afterInsert = false
    let afterRemove = false
    Notes.before.update(() => {
      beforeUpdate = true
    })
    Notes.after.insert(() => {
      afterInsert = true
    })
    Notes.after.remove(() => {
      afterRemove = true
    })
    const id = await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    await Notes.updateAsync(id, { $set: { projectId: 'p2' } })
    assert.ok(afterInsert)
    assert.ok(beforeUpdate)
    const doc = await Notes.untracked().findOne({ _id: id })
    assert.equal(doc.projectId, 'p2')
    assert.ok(doc.updatedAt instanceof Date)
    assert.equal((await removals()).length, 1)
    await Notes.removeAsync(id)
    assert.ok(afterRemove)
    assert.equal((await removals()).length, 2)
    assert.ok(events.length > 0)
  })

  it('a before.update hook that moves the doc on an otherwise non-moving update gets the move logged', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' })
    Notes.before.update((_userId: string, _doc: any, _fields: string[], modifier: any) => {
      modifier.$set.projectId = 'p2'
    })
    assert.equal(await Notes.updateAsync('a', { $set: { title: 't' } }), 1)
    const doc = await Notes.untracked().findOne({ _id: 'a' })
    assert.equal(doc.projectId, 'p2')
    assert.equal(doc.title, 't')
    const logged = await removals()
    assert.equal(logged.length, 1)
    assert.equal(logged[0].fields.projectId, 'p1')
  })

  it('a before.insert hook that changes the access field signals the new value', async () => {
    Notes.before.insert((_userId: string, doc: any) => {
      doc.ownerId = 'u2'
    })
    const id = await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    assert.equal((await Notes.untracked().findOne({ _id: id })).ownerId, 'u2')
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u2'] }])
  })

  it('a before.update hook that vetoes a single update returns 0 and runs once', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' })
    let calls = 0
    Notes.before.update(() => {
      calls++
      return false
    })
    assert.equal(await Notes.updateAsync('a', { $set: { projectId: 'p2' } }), 0)
    assert.equal(calls, 1)
    assert.equal((await Notes.untracked().findOne({ _id: 'a' })).projectId, 'p1')
    assert.deepEqual(await removals(), [])
    assert.deepEqual(events, [])
  })

  it('a before.update hook that vetoes a moving multi update leaves the docs and does not throw', async () => {
    await Notes.untracked().insertMany([{ _id: 'a', ownerId: 'u1', projectId: 'p1' }, { _id: 'b', ownerId: 'u1', projectId: 'p1' }])
    let calls = 0
    Notes.before.update(() => {
      calls++
      return false
    })
    assert.equal(await Notes.updateAsync({}, { $set: { projectId: 'p2' } }, { multi: true }), 0)
    assert.equal(calls, 2)
    assert.equal(await Notes.untracked().countDocuments({ projectId: 'p1' }), 2)
    assert.deepEqual(await removals(), [])
  })

  it('a before.remove hook that vetoes ends removeAsync without a log', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' })
    Notes.before.remove(() => false)
    assert.equal(await Notes.removeAsync({}), 0)
    assert.equal(await Notes.untracked().countDocuments({}), 1)
    assert.deepEqual(await removals(), [])
  })

  it('upsertAsync is tracked and its hooks fire once per call', async () => {
    let beforeUpsert = 0
    let afterInsert = 0
    let afterUpdate = 0
    let beforeUpdate = 0
    Notes.before.upsert(() => {
      beforeUpsert++
    })
    Notes.after.insert(() => {
      afterInsert++
    })
    Notes.after.update(() => {
      afterUpdate++
    })
    Notes.before.update(() => {
      beforeUpdate++
    })
    const res = await Notes.upsertAsync({ slug: 'u' }, { $set: { ownerId: 'u1', projectId: 'p1' } })
    assert.equal(typeof res.insertedId, 'string')
    assert.ok((await Notes.untracked().findOne({ _id: res.insertedId })).updatedAt instanceof Date)
    assert.deepEqual([beforeUpsert, afterInsert, afterUpdate], [1, 1, 0])
    assert.equal((await Notes.upsertAsync({ slug: 'u' }, { $set: { projectId: 'p2' } })).numberAffected, 1)
    assert.deepEqual([beforeUpsert, afterInsert, afterUpdate], [2, 1, 1])
    // The upsert hooks stand for the update ones, as on a plain collection.
    assert.equal(beforeUpdate, 0)
    const logged = await removals()
    assert.equal(logged.length, 1)
    assert.equal(logged[0].fields.projectId, 'p1')
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }, { collection: n, keys: ['ownerId:u1'] }])
  })

  it('direct.upsertAsync is tracked and skips the hooks', async () => {
    let fired = 0
    Notes.before.upsert(() => {
      fired++
    })
    Notes.before.update(() => {
      fired++
    })
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1', slug: 's' })
    assert.equal((await Notes.direct.upsertAsync({ slug: 's' }, { $set: { projectId: 'p2' } })).numberAffected, 1)
    const inserted = await Notes.direct.upsertAsync({ slug: 'new' }, { $set: { ownerId: 'u1' } })
    assert.ok((await Notes.untracked().findOne({ _id: inserted.insertedId })).updatedAt instanceof Date)
    assert.equal(fired, 0)
    assert.ok((await Notes.untracked().findOne({ _id: 'a' })).updatedAt instanceof Date)
    assert.equal((await removals()).length, 1)
  })

  it('a subclass override of a write runs under the hooks and from direct', async () => {
    const calls: string[] = []
    class Sub extends Sync.Collection<any> {
      override updateAsync(selector: any, modifier: any, options?: any): Promise<any> {
        calls.push('update')
        return super.updateAsync(selector, modifier, options)
      }
    }
    const c: any = new Sub('t_' + Random.id(), { scope: true })
    c.publish(rules)
    let fired = 0
    c.before.update(() => {
      fired++
    })
    await c.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' })
    assert.equal(await c.updateAsync('a', { $set: { title: 't' } }), 1)
    assert.deepEqual([calls.length, fired], [1, 1])
    assert.equal(await c.direct.updateAsync('a', { $set: { title: 'u' } }), 1)
    assert.deepEqual([calls.length, fired], [2, 1])
    assert.equal((await c.untracked().findOne({ _id: 'a' })).title, 'u')
  })

  it('with a lai extension registered before collection-hooks, the hooks still run around tracked writes', async () => {
    // collection-hooks then extends the instance after the constructor returned; the package's own extension,
    // registered after collection-hooks', binds it again.
    const extensions = (globalThis as any).Package['lai:collection-extensions'].CollectionExtensions._extensions
    const earlier = async () => {}
    extensions.unshift(earlier)
    let c: any
    try {
      n = 't_' + Random.id()
      c = new Sync.Collection<any>(n, { scope: true })
      assert.equal(c.before, undefined)
      // lai iterates the live list after the constructor: drop `earlier` only once the extensions ran.
      await new Promise((resolve) => setTimeout(resolve, 10))
    } finally {
      extensions.splice(extensions.indexOf(earlier), 1)
    }
    c.publish(rules)
    let afterInsert = 0
    let beforeUpdate = 0
    c.after.insert(() => {
      afterInsert++
    })
    c.before.update(() => {
      beforeUpdate++
    })
    const id = await c.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    assert.ok((await c.untracked().findOne({ _id: id })).updatedAt instanceof Date)
    await c.updateAsync(id, { $set: { projectId: 'p2' } })
    assert.deepEqual([afterInsert, beforeUpdate], [1, 1])
    assert.equal((await removals()).length, 1)
    await c.direct.updateAsync(id, { $set: { projectId: 'p3' } })
    assert.equal(beforeUpdate, 1)
    assert.equal((await removals()).length, 2)
  })

  it('direct writes bypass the hooks and are still tracked', async () => {
    let fired = false
    Notes.before.update(() => {
      fired = true
    })
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' })
    assert.equal(await Notes.direct.updateAsync('a', { $set: { projectId: 'p2' } }), 1)
    assert.equal(fired, false)
    assert.ok((await Notes.untracked().findOne({ _id: 'a' })).updatedAt instanceof Date)
    assert.equal((await removals()).length, 1)
  })
})
