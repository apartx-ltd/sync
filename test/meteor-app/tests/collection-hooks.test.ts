import assert from 'node:assert/strict'
import { MongoInternals } from 'meteor/mongo'
import { Random } from 'meteor/random'
import { Sync } from 'meteor/apartx:sync'

const db = () => MongoInternals.defaultRemoteCollectionDriver().mongo.db
const rules = { access: { field: 'ownerId', values: () => ['u1'] }, scope: 'projectId' }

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
    await Notes.untracked().insertOne({ _id: 'a', ownerId: 'u1', projectId: 'p1' })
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
    assert.deepEqual(events, [{ collection: n, keys: ['u2'] }])
  })

  it('a before.update hook that vetoes a single update returns 0 and runs once', async () => {
    await Notes.untracked().insertOne({ _id: 'a', ownerId: 'u1', projectId: 'p1' })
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
    await Notes.untracked().insertOne({ _id: 'a', ownerId: 'u1', projectId: 'p1' })
    Notes.before.remove(() => false)
    assert.equal(await Notes.removeAsync({}), 0)
    assert.equal(await Notes.untracked().countDocuments({}), 1)
    assert.deepEqual(await removals(), [])
  })

  it('direct writes bypass the hooks and are still tracked', async () => {
    let fired = false
    Notes.before.update(() => {
      fired = true
    })
    await Notes.untracked().insertOne({ _id: 'a', ownerId: 'u1', projectId: 'p1' })
    assert.equal(await Notes.direct.updateAsync('a', { $set: { projectId: 'p2' } }), 1)
    assert.equal(fired, false)
    assert.ok((await Notes.untracked().findOne({ _id: 'a' })).updatedAt instanceof Date)
    assert.equal((await removals()).length, 1)
  })
})
