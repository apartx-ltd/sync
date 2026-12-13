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

  it('a before.update hook that vetoes a moving multi update leaves the docs and does not throw', async () => {
    await Notes.untracked().insertMany([{ _id: 'a', ownerId: 'u1', projectId: 'p1' }, { _id: 'b', ownerId: 'u1', projectId: 'p1' }])
    Notes.before.update(() => false)
    assert.equal(await Notes.updateAsync({}, { $set: { projectId: 'p2' } }, { multi: true }), 0)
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
