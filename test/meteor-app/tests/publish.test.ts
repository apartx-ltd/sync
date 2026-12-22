import assert from 'node:assert/strict'
import { Mongo, MongoInternals } from 'meteor/mongo'
import { Random } from 'meteor/random'
import { Sync } from 'meteor/apartx:sync'

const name = () => 't_' + Random.id()
const db = () => MongoInternals.defaultRemoteCollectionDriver().mongo.db
const rules = { access: [{ field: 'projectId', values: () => ['p1'] }], scope: 'projectId' }

describe('Sync.server, publish, rawCollection', () => {
  beforeEach(() => Sync._reset())
  after(() => Sync._reset())

  it('publish registers the source and returns the collection', async () => {
    const Notes = new Sync.Collection<any>(name(), { scope: true })
    assert.equal(Notes.publish(rules), Notes)
    assert.deepEqual(Notes.published!.source.rules!.fields, ['projectId'])
    assert.equal(Notes.published!.collection.collectionName, (Notes as any)._name)
  })

  it('publishing twice throws', () => {
    const Notes = new Sync.Collection<any>(name(), { scope: true })
    Notes.publish(rules)
    assert.throws(() => Notes.publish(rules), /already published/)
  })

  it('Sync.configure after the server exists throws', () => {
    Sync.configure({})
    assert.ok(Sync.server)
    assert.throws(() => Sync.configure({}), /configure/)
  })

  it('hooks of an unpublished collection throw with its name', () => {
    const c = new Sync.Collection<any>(name())
    assert.throws(() => c.hooks, new RegExp((c as any)._name))
  })

  it('rawCollection of an unpublished collection reads but refuses writes', async () => {
    const c = new Sync.Collection<any>(name())
    const n = (c as any)._name
    assert.equal(await c.rawCollection().countDocuments({}), 0)
    await assert.rejects(() => c.rawCollection().insertOne({ _id: 'a' }), new RegExp(`${n}.*publish`))
    assert.throws(() => c.rawCollection().initializeOrderedBulkOp(), /publish/)
  })

  it('rawCollection of a published collection tracks writes', async () => {
    const n = name()
    const Notes = new Sync.Collection<any>(n, { scope: true })
    Notes.publish(rules)
    await Notes.rawCollection().insertOne({ _id: 'a', projectId: 'p1' })
    const doc = await Notes.untracked().findOne({ _id: 'a' })
    assert.ok(doc!.updatedAt instanceof Date)
    await Notes.rawCollection().deleteOne({ _id: 'a' })
    assert.equal(await db().collection('sync-removals').countDocuments({ collection: n }), 1)
  })

  it('a tracked write signals through the bus', async () => {
    const n = name()
    const Notes = new Sync.Collection<any>(n, { scope: true })
    Notes.publish(rules)
    const events: any[] = []
    Sync._bus().subscribe((e) => events.push(e))
    await Notes.rawCollection().insertOne({ _id: 'b', projectId: 'p1' })
    assert.deepEqual(events, [{ collection: n, keys: ['projectId:p1'] }])
  })

  it('untracked() is the driver collection and leaves no trace', async () => {
    const Notes = new Sync.Collection<any>(name(), { scope: true })
    Notes.publish(rules)
    await Notes.untracked().insertOne({ _id: 'a', projectId: 'p1' })
    const doc = await Notes.untracked().findOne({ _id: 'a' })
    assert.equal(doc!.updatedAt, undefined)
  })

  it('rawCollection() returns the same object each time', () => {
    const c = new Sync.Collection<any>(name())
    assert.equal(c.rawCollection(), c.rawCollection())
    const p = new Sync.Collection<any>(name(), { scope: true })
    p.publish(rules)
    assert.equal(p.rawCollection(), p.rawCollection())
  })

  it('Sync.methods registers handlers; a repeated name throws', () => {
    Sync.methods({ a: async () => 1 })
    assert.throws(() => Sync.methods({ a: async () => 2 }), /already defined/)
  })

  it('Sync.ensureIndexes creates the source, removal-log and journal indexes', async () => {
    const n = name()
    const Notes = new Sync.Collection<any>(n, { scope: true })
    Notes.publish(rules)
    await Sync.ensureIndexes()
    for (const c of [n, 'sync-removals', 'sync-journal']) {
      const indexes = await db().collection(c).listIndexes().toArray()
      assert.ok(indexes.length > 1, `${c} has indexes beyond _id`)
    }
  })

  it('publish on a collection with its own connection throws', () => {
    const c = new Sync.Collection<any>(name(), { connection: null })
    assert.throws(() => c.publish(rules), /local/)
  })

  it('publish refuses a collection with Meteor mutation methods (allow/deny writes untracked)', () => {
    const own = new Sync.Collection<any>(name(), { defineMutationMethods: true })
    assert.throws(() => own.publish(rules), new RegExp(`Sync.Collection\\(${(own as any)._name}\\): publish\\(\\) needs defineMutationMethods: false`))
    // Another collection of the same name defined them.
    const n = name()
    new Mongo.Collection(n)
    assert.throws(() => new Sync.Collection<any>(n).publish(rules), /publish\(\) needs defineMutationMethods: false/)
  })

  it('publish refuses a dotted field in any rule of the list', () => {
    const first = new Sync.Collection<any>(name())
    assert.throws(() => first.publish({ access: [{ field: 'owner.id', values: () => ['u1'] }] }), /access rule field "owner\.id" is not allowed/)
    const second = new Sync.Collection<any>(name())
    assert.throws(
      () => second.publish({ access: [{ field: 'ownerId', values: () => ['u1'] }, { field: 'team.id', values: () => ['t1'] }] }),
      /access rule field "team\.id" is not allowed/,
    )
    // The refused collection is not published: a valid publish of it still goes through.
    assert.equal(second.published, undefined)
    assert.equal(second.publish({ access: [{ field: 'ownerId', values: () => ['u1'] }] }), second)
  })

  it('publish refuses the object form of access of 0.9', () => {
    const c = new Sync.Collection<any>(name())
    assert.throws(() => c.publish({ access: { field: 'ownerId', values: () => ['u1'] } } as any), /access is a list of rules since 0.10/)
  })
})
