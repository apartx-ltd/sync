import assert from 'node:assert/strict'
import { Mongo, MongoInternals } from 'meteor/mongo'
import { Random } from 'meteor/random'
import { Sync } from 'meteor/apartx:sync'

const db = () => MongoInternals.defaultRemoteCollectionDriver().mongo.db
const rules = { access: [{ field: 'ownerId', values: () => ['u1'] }], scope: 'projectId' }
// The stored tags of a seeded doc of owner u1, as a tracked write would have stamped them.
const TAGGED = { _tags: ['ownerId:u1'], _tv: 1 }
// matb33:collection-hooks (in the test app) reads through the instance's `find` too, with `reactive: false`;
// the package never passes that option.
const ownRead = (args: any[]) => args[1]?.reactive !== false

describe('Sync.Collection tracked insertAsync, updateAsync, upsertAsync', () => {
  let n: string
  let Notes: InstanceType<typeof Sync.Collection<any>>
  let events: any[]
  let reads: number

  const removals = () => db().collection('sync-removals').find({ collection: n }).toArray()
  const raw = (id: string) => Notes.untracked().findOne({ _id: id } as any)

  beforeEach(() => {
    Sync._reset()
    events = []
    Sync.configure({ signal: { publish: (e) => events.push(e), subscribe: () => () => {} } })
    n = 't_' + Random.id()
    Notes = new Sync.Collection<any>(n, { scope: true })
    Notes.publish(rules)
    reads = 0
    const find = Notes.find.bind(Notes)
    ;(Notes as any).find = (...args: any[]) => {
      if (ownRead(args)) reads++
      return (find as any)(...args)
    }
  })
  after(() => Sync._reset())

  it('insertAsync stamps updatedAt, returns a Meteor id and signals the access value', async () => {
    const id = await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1', title: 'a' })
    assert.equal(typeof id, 'string')
    const doc = await raw(id)
    assert.ok(doc!.updatedAt instanceof Date)
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('insertAsync keeps a given string _id', async () => {
    assert.equal(await Notes.insertAsync({ _id: 'x', ownerId: 'u1' }), 'x')
    assert.ok(await raw('x'))
  })

  it('insertAsync with a non-string _id throws bad_request', async () => {
    await assert.rejects(() => Notes.insertAsync({ _id: new Mongo.ObjectID() as any, ownerId: 'u1' }), (e: any) => e.code === 'bad_request')
    assert.equal(await Notes.untracked().countDocuments({}), 0)
    assert.deepEqual(events, [])
  })

  it('insertAsync of an existing _id rejects with the duplicate-key error and leaves no signal', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1' } as any)
    await assert.rejects(() => Notes.insertAsync({ _id: 'a', ownerId: 'u1' }), (e: any) => e.code === 11000)
    assert.deepEqual(events, [])
  })

  it('updateAsync by id string stamps updatedAt and signals without a second read', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' } as any)
    assert.equal(await Notes.updateAsync('a', { $set: { title: 't' } }), 1)
    const doc = await raw('a')
    assert.equal(doc!.title, 't')
    assert.ok(doc!.updatedAt instanceof Date)
    assert.equal(reads, 1)
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
    assert.deepEqual(await removals(), [])
  })

  it('updateAsync that changes the scope field logs the move and reads after', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' } as any)
    assert.equal(await Notes.updateAsync({ _id: 'a' }, { $set: { projectId: 'p2' } }), 1)
    assert.equal((await raw('a'))!.projectId, 'p2')
    const logged = await removals()
    assert.equal(logged.length, 1)
    assert.equal(logged[0].fields.projectId, 'p1')
    assert.equal(reads, 2)
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('updateAsync(id, doc) replaces, stamps updatedAt and logs a scope move', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1', title: 'old' } as any)
    assert.equal(await Notes.updateAsync('a', { ownerId: 'u1', projectId: 'p2' }), 1)
    const doc = await raw('a')
    assert.equal(doc!.title, undefined)
    assert.equal(doc!.projectId, 'p2')
    assert.ok(doc!.updatedAt instanceof Date)
    assert.equal((await removals()).length, 1)
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('updateAsync on a missing doc returns 0 and leaves no trace', async () => {
    assert.equal(await Notes.updateAsync('nope', { $set: { title: 't' } }), 0)
    assert.equal(await Notes.updateAsync({ slug: 'x' }, { ownerId: 'u1' }), 0)
    assert.equal(await Notes.untracked().countDocuments({}), 0)
    assert.deepEqual(events, [])
    assert.deepEqual(await removals(), [])
  })

  it('updateAsync with a falsy selector matches nothing, as Meteor does', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1' } as any)
    assert.equal(await Notes.updateAsync(undefined as any, { $set: { title: 't' } }), 0)
    assert.equal((await raw('a'))!.title, undefined)
    assert.deepEqual(events, [])
  })

  it('upsert without _id inserts under a Meteor id and signals', async () => {
    const res: any = await (Notes.updateAsync as any)({ slug: 'a' }, { $set: { ownerId: 'u1', projectId: 'p1' } }, { upsert: true, _returnObject: true })
    assert.equal(res.numberAffected, 1)
    assert.equal(typeof res.insertedId, 'string')
    const doc = await raw(res.insertedId)
    assert.equal(doc!.slug, 'a')
    assert.ok(doc!.updatedAt instanceof Date)
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('upsert without _returnObject returns the count', async () => {
    assert.equal(await Notes.updateAsync({ slug: 'a' }, { $set: { ownerId: 'u1' } }, { upsert: true }), 1)
    assert.equal(await Notes.untracked().countDocuments({ slug: 'a' }), 1)
  })

  it('upsert takes _id from the selector, then from $setOnInsert', async () => {
    const first: any = await Notes.upsertAsync('s1', { $set: { ownerId: 'u1' } })
    assert.equal(first.insertedId, 's1')
    assert.ok(await raw('s1'))
    const second: any = await Notes.upsertAsync({ slug: 'b' }, { $set: { ownerId: 'u1' }, $setOnInsert: { _id: 'o1', updatedAt: new Date(0) } } as any)
    assert.equal(second.insertedId, 'o1')
    const doc = await raw('o1')
    assert.equal(doc!.slug, 'b')
    assert.ok(doc!.updatedAt.getTime() > 0)
    assert.equal(events.length, 2)
  })

  it('upsert with a non-string _id throws bad_request', async () => {
    await assert.rejects(
      () => Notes.upsertAsync({ slug: 'c' }, { $set: { ownerId: 'u1' }, $setOnInsert: { _id: 1 } } as any),
      (e: any) => e.code === 'bad_request',
    )
    assert.equal(await Notes.untracked().countDocuments({}), 0)
  })

  it('upsert on an existing doc updates it and inserts nothing', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', slug: 's' } as any)
    const res: any = await Notes.upsertAsync({ slug: 's' }, { $set: { title: 't' } })
    assert.equal(res.numberAffected, 1)
    assert.equal(res.insertedId, undefined)
    assert.equal(await Notes.untracked().countDocuments({}), 1)
    assert.equal((await raw('a'))!.title, 't')
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('an update whose doc went away between the read and the write signals nothing; its departure is logged first', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' } as any)
    const find = Notes.find
    ;(Notes as any).find = (...args: any[]) => {
      const cursor = (find as any)(...args)
      if (!ownRead(args)) return cursor
      return { fetchAsync: async () => {
        const docs = await cursor.fetchAsync()
        await Notes.untracked().deleteOne({ _id: 'a' } as any)
        return docs
      } }
    }
    assert.equal(await Notes.updateAsync('a', { $set: { projectId: 'p2' } }), 0)
    assert.deepEqual(events, [])
    // Logged before the write that then found no doc: harmless, a read checks the doc again.
    assert.deepEqual((await removals()).map((e) => [e.id, e.fields.projectId]), [['a', 'p1']])
  })

  // Runs `between` once, after the first read of the write and before the write itself.
  const raceAfterFirstRead = (between: () => Promise<unknown>) => {
    const find = Notes.find
    let first = true
    ;(Notes as any).find = (...args: any[]) => {
      const cursor = (find as any)(...args)
      if (!first || !ownRead(args)) return cursor
      first = false
      return { fetchAsync: async () => {
        const docs = await cursor.fetchAsync()
        await between()
        return docs
      } }
    }
  }

  it('a move made concurrently between the read and the write is re-read: the log carries the current scope too', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' } as any)
    raceAfterFirstRead(() => Notes.untracked().updateOne({ _id: 'a' } as any, { $set: { projectId: 'p3' } }))
    assert.equal(await Notes.updateAsync('a', { $set: { projectId: 'p2' } }), 1)
    assert.equal((await raw('a'))!.projectId, 'p2')
    // The departure from p1 was logged before the write that did not apply; the one from p3 before the one that did.
    assert.deepEqual((await removals()).map((e) => e.fields.projectId), ['p1', 'p3'])
  })

  // Runs `fn(k)` before the package's k-th read (from 1); a throw fails that read.
  const beforeRead = (fn: (k: number) => unknown) => {
    const find = Notes.find
    let k = 0
    ;(Notes as any).find = (...args: any[]) => {
      const cursor = (find as any)(...args)
      if (!ownRead(args)) return cursor
      const at = ++k
      return { fetchAsync: async () => {
        await fn(at)
        return cursor.fetchAsync()
      } }
    }
  }

  it('a moving update whose after-read fails logs the move as a removal and rethrows', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' } as any)
    beforeRead((k) => {
      if (k === 2) throw new Error('after-read failed')
    })
    await assert.rejects(() => Notes.updateAsync('a', { $set: { projectId: 'p2' } }), /after-read failed/)
    assert.equal((await raw('a'))!.projectId, 'p2')
    assert.deepEqual((await removals()).map((e) => [e.id, e.fields.projectId]), [['a', 'p1']])
  })

  it('a moving update whose doc is deleted before the after-read logs the move as a removal', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' } as any)
    beforeRead(async (k) => {
      if (k === 2) await Notes.untracked().deleteOne({ _id: 'a' } as any)
    })
    assert.equal(await Notes.updateAsync('a', { $set: { projectId: 'p2' } }), 1)
    assert.deepEqual((await removals()).map((e) => [e.id, e.fields.projectId]), [['a', 'p1']])
  })

  it('a non-moving upsert whose doc left the selector between the read and the write inserts', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', slug: 's' } as any)
    raceAfterFirstRead(() => Notes.untracked().updateOne({ _id: 'a' } as any, { $set: { slug: 'x' } }))
    const res: any = await Notes.upsertAsync({ slug: 's' }, { $set: { title: 't', ownerId: 'u1' } })
    assert.equal(res.numberAffected, 1)
    assert.equal(typeof res.insertedId, 'string')
    assert.equal((await raw(res.insertedId))!.title, 't')
    assert.equal((await raw('a'))!.title, undefined)
  })

  it('a replacement guards on an absent tracked field with $exists: false', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1' } as any)
    raceAfterFirstRead(() => Notes.untracked().updateOne({ _id: 'a' } as any, { $set: { projectId: 'p3' } }))
    assert.equal(await Notes.updateAsync('a', { ownerId: 'u1', projectId: 'p2' }), 1)
    const logged = await removals()
    assert.deepEqual(
      logged.map((e) => e.fields.projectId),
      [undefined, 'p3'],
    )
  })

  it('a doc that keeps moving during the write throws after 20 attempts', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p0' } as any)
    const find = Notes.find
    let k = 0
    ;(Notes as any).find = (...args: any[]) => {
      const cursor = (find as any)(...args)
      if (!ownRead(args)) return cursor
      return { fetchAsync: async () => {
        const docs = await cursor.fetchAsync()
        await Notes.untracked().updateOne({ _id: 'a' } as any, { $set: { projectId: 'q' + ++k } })
        return docs
      } }
    }
    await assert.rejects(() => Notes.updateAsync('a', { $set: { projectId: 'p2' } }), new RegExp(`${n}.*kept changing`))
    assert.equal(k, 20)
    assert.deepEqual(events, [])
    // Each attempt logged the departure from the scope it read, before its write; none applied.
    assert.equal((await removals()).length, 20)
    assert.equal((await raw('a'))!.projectId, 'q20')
  })

  it('an upsert that changes the selector field inserts a second doc when one matching it appears concurrently', async () => {
    raceAfterFirstRead(() => Notes.untracked().insertOne({ ...TAGGED, _id: 'c', ownerId: 'u1', slug: 's' } as any))
    const res: any = await Notes.upsertAsync({ slug: 's' }, { $set: { slug: 't', ownerId: 'u1' } })
    assert.equal(res.numberAffected, 1)
    assert.equal(typeof res.insertedId, 'string')
    assert.notEqual(res.insertedId, 'c')
    assert.equal((await raw(res.insertedId))!.slug, 't')
    assert.equal((await raw('c'))!.slug, 's')
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('an upsert under a caller _id whose doc appeared concurrently updates it through the tracked path', async () => {
    raceAfterFirstRead(() => Notes.untracked().insertOne({ ...TAGGED, _id: 'c', ownerId: 'u1', slug: 's' } as any))
    const res: any = await Notes.upsertAsync({ slug: 's' }, { $set: { title: 't' }, $setOnInsert: { _id: 'c', ownerId: 'u1' } })
    assert.equal(res.numberAffected, 1)
    assert.equal(res.insertedId, undefined)
    assert.equal(await Notes.untracked().countDocuments({}), 1)
    assert.equal((await raw('c'))!.title, 't')
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('an upsert whose doc appeared concurrently never lowers its number and logs the move it makes', async () => {
    raceAfterFirstRead(() => Notes.untracked().insertOne({ ...TAGGED, _id: 'c', ownerId: 'u1', projectId: 'p1', slug: 's', _n: 1000 } as any))
    const res: any = await Notes.upsertAsync({ slug: 's' }, { $set: { projectId: 'p2' }, $setOnInsert: { _id: 'c', ownerId: 'u1' } })
    assert.equal(res.numberAffected, 1)
    assert.equal(res.insertedId, undefined)
    const doc = await raw('c')
    assert.equal(doc!.projectId, 'p2')
    assert.ok(doc!._n > 1000, `${doc!._n} > 1000`)
    assert.deepEqual((await removals()).map((e) => [e.id, e.fields.projectId]), [['c', 'p1']])
  })

  it('every tracked write stamps a change number, growing with each write', async () => {
    const id = await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    const n1 = (await raw(id))!._n
    assert.equal(typeof n1, 'number')
    await Notes.updateAsync(id, { $set: { title: 't' } })
    const n2 = (await raw(id))!._n
    await Notes.updateAsync(id, { ownerId: 'u1', projectId: 'p2' })
    const n3 = (await raw(id))!._n
    const up: any = await Notes.upsertAsync({ slug: 'u' }, { $set: { ownerId: 'u1' } })
    const n4 = (await raw(up.insertedId))!._n
    const rep: any = await Notes.upsertAsync({ slug: 'r' }, { slug: 'r', ownerId: 'u1' })
    const n5 = (await raw(rep.insertedId))!._n
    await Notes.updateAsync({ ownerId: 'u1' }, { $set: { done: true } }, { multi: true })
    const all = await Notes.untracked().find({}).toArray()
    assert.ok(n1 < n2 && n2 < n3 && n3 < n4 && n4 < n5, [n1, n2, n3, n4, n5].join(' < '))
    assert.equal(all.length, 3)
    for (const d of all) assert.ok(typeof d._n === 'number' && d._n > n5, `${d._id}: ${d._n}`)
  })

  it('every doc write carries maxTimeMS of the numbers write timeout', async () => {
    const cap = Notes.published!.source.options.numbers.writeTimeoutMs
    const seen: [string, unknown][] = []
    const d = db()
    const collection = d.collection
    ;(d as any).collection = function (this: unknown, name: string, ...rest: unknown[]) {
      const c = (collection as any).call(d, name, ...rest)
      if (name !== n) return c
      return new Proxy(c, {
        get(t, k) {
          const f = Reflect.get(t, k)
          if (typeof f !== 'function') return f
          if (!['insertOne', 'updateOne', 'updateMany', 'replaceOne', 'deleteMany'].includes(k as string)) return f.bind(t)
          return (...args: any[]) => {
            seen.push([k as string, args[args.length - 1]?.maxTimeMS])
            return f.apply(t, args)
          }
        },
      })
    }
    try {
      const id = await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
      await Notes.updateAsync(id, { $set: { title: 't' } })
      await Notes.updateAsync(id, { ownerId: 'u1', projectId: 'p2' })
      await Notes.upsertAsync({ slug: 'u' }, { $set: { ownerId: 'u1' } })
      await Notes.updateAsync({ ownerId: 'u1' }, { $set: { done: true } }, { multi: true })
      await Notes.removeAsync({ ownerId: 'u1' })
    } finally {
      delete (d as any).collection
    }
    assert.equal(d.collection, collection)
    assert.ok(seen.length >= 7, String(seen.length))
    assert.ok(typeof cap === 'number' && cap > 0)
    for (const [op, max] of seen) assert.equal(max, cap, op)
  })

  it('upsert takes _id from { _id: { $eq } }', async () => {
    const res: any = await Notes.upsertAsync({ _id: { $eq: 'e1' } } as any, { $set: { ownerId: 'u1' } })
    assert.equal(res.insertedId, 'e1')
    assert.ok(await raw('e1'))
  })

  it('upsertAsync with $setOnInsert.updatedAt on an existing doc succeeds and stamps updatedAt', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', slug: 's' } as any)
    const res: any = await Notes.upsertAsync({ slug: 's' }, { $set: { title: 't' }, $setOnInsert: { updatedAt: new Date(0) } } as any)
    assert.equal(res.numberAffected, 1)
    const doc = await raw('a')
    assert.equal(doc!.title, 't')
    assert.ok(doc!.updatedAt.getTime() > 0)
  })

  it('updateAsync takes null options', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1' } as any)
    assert.equal(await Notes.updateAsync('a', { $set: { title: 't' } }, null as any), 1)
  })

  it('upsertAsync returns { numberAffected, insertedId } and is tracked', async () => {
    assert.ok(!Object.hasOwn(Sync.Collection.prototype, 'upsertAsync'))
    const res: any = await Notes.upsertAsync({ slug: 'z' }, { $set: { ownerId: 'u1' } })
    assert.deepEqual(Object.keys(res).sort(), ['insertedId', 'numberAffected'])
    assert.equal(res.numberAffected, 1)
    assert.ok((await raw(res.insertedId))!.updatedAt instanceof Date)
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('a replacement upsert puts the generated _id into the doc', async () => {
    const res: any = await Notes.upsertAsync({ slug: 'r' }, { slug: 'r', ownerId: 'u1' })
    assert.equal(typeof res.insertedId, 'string')
    const doc = await raw(res.insertedId)
    assert.equal(doc!.ownerId, 'u1')
    assert.ok(doc!.updatedAt instanceof Date)
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('Sync.stop() stops the change numbers: a tracked write throws until the server is started again', async () => {
    await Notes.insertAsync({ _id: 'a', ownerId: 'u1' })
    await Sync.stop()
    await assert.rejects(() => Notes.insertAsync({ _id: 'b', ownerId: 'u1' }), /change numbers are not started/)
    Sync.server.start()
    await Notes.insertAsync({ _id: 'b', ownerId: 'u1' })
    assert.equal(typeof (await raw('b'))!._n, 'number')
  })

  it('an update of a rule field re-tags the doc and signals its old and new tags', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' } as any)
    assert.equal(await Notes.updateAsync('a', { $set: { ownerId: 'u2' } }), 1)
    const doc = await raw('a')
    assert.deepEqual([doc!._tags, doc!._tv], [['ownerId:u2'], 1])
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1', 'ownerId:u2'] }])
    // Its departure from ownerId:u1 is logged.
    assert.deepEqual((await removals()).map((e) => [e.id, e.tags]), [['a', ['ownerId:u1']]])
  })

  it('an upsert that inserts tags the doc', async () => {
    const res: any = await Notes.upsertAsync({ slug: 'z' }, { $set: { ownerId: 'u1', projectId: 'p1' } })
    const doc = await raw(res.insertedId)
    assert.deepEqual([doc!._tags, doc!._tv], [['ownerId:u1'], 1])
    const rep: any = await Notes.upsertAsync({ slug: 'r' }, { slug: 'r', ownerId: 'u2' })
    const replaced = await raw(rep.insertedId)
    assert.deepEqual([replaced!._tags, replaced!._tv], [['ownerId:u2'], 1])
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }, { collection: n, keys: ['ownerId:u2'] }])
  })

  it('a replacement without an _id keeps the tag of an _id rule, by update and by an upsert that inserts', async () => {
    const Profiles = new Sync.Collection<any>('t_' + Random.id())
    Profiles.publish({ access: [{ field: '_id', values: () => [] }] })
    await Profiles.insertAsync({ _id: 'u1', name: 'a' })
    assert.equal(await Profiles.updateAsync('u1', { name: 'b' }), 1)
    const doc = await Profiles.untracked().findOne({ _id: 'u1' } as any)
    assert.deepEqual([doc!.name, doc!._tags, doc!._tv], ['b', ['_id:u1'], 1])
    await Profiles.upsertAsync('u2', { name: 'c' })
    const inserted = await Profiles.untracked().findOne({ _id: 'u2' } as any)
    assert.deepEqual([inserted!.name, inserted!._tags], ['c', ['_id:u2']])
    const rep: any = await Profiles.upsertAsync({ name: 'z' }, { name: 'z' })
    assert.deepEqual((await Profiles.untracked().findOne({ _id: rep.insertedId } as any))!._tags, [`_id:${rep.insertedId}`])
  })

  it('a plain update of a doc tagged under other rules hides it and tags it under these, single and multi', async () => {
    // Tagged under rules version 2, by a tag these rules (version 1) do not give.
    const other = { _tags: ['ownerId:u1', 'team:t1'], _tv: 2 }
    await Notes.untracked().insertMany([
      { ...other, _id: 'a', ownerId: 'u1', projectId: 'p1' },
      { ...other, _id: 'b', ownerId: 'u1', projectId: 'p1' },
      { ...TAGGED, _id: 'c', ownerId: 'u1', projectId: 'p1' },
    ] as any[])
    assert.equal(await Notes.updateAsync('a', { $set: { title: 't' } }), 1)
    assert.equal(await Notes.updateAsync({ _id: { $in: ['b', 'c'] } }, { $set: { title: 't' } }, { multi: true }), 2)
    for (const id of ['a', 'b', 'c']) {
      const doc = await raw(id)
      assert.deepEqual([doc!.title, doc!._tags, doc!._tv], ['t', ['ownerId:u1'], 1])
    }
    // A departure with every tag it had for each doc read under other rules; none for `c`.
    assert.deepEqual((await removals()).map((e) => [e.id, e.tags]).sort(), [['a', ['ownerId:u1', 'team:t1']], ['b', ['ownerId:u1', 'team:t1']]])
  })

  it('an update whose new tags cannot be read leaves the doc hidden, signals the tags it left and throws', async () => {
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'a', ownerId: 'u1', projectId: 'p1' } as any)
    await assert.rejects(() => Notes.updateAsync('a', { $set: { ownerId: { x: 1 } } }), /cannot make a tag/)
    assert.deepEqual((await raw('a'))!._tags, ['~retag'])
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
    // Its departure from ownerId:u1 is logged before the write.
    assert.deepEqual((await removals()).map((e) => [e.id, e.tags]), [['a', ['ownerId:u1']]])
    // The same through an upsert that finds the doc.
    await Notes.untracked().insertOne({ ...TAGGED, _id: 'b', ownerId: 'u1', slug: 's' } as any)
    events.length = 0
    await assert.rejects(() => Notes.upsertAsync({ slug: 's' }, { $set: { ownerId: { x: 1 } } }), /cannot make a tag/)
    assert.deepEqual((await raw('b'))!._tags, ['~retag'])
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
    assert.deepEqual((await removals()).map((e) => [e.id, e.tags]), [['a', ['ownerId:u1']], ['b', ['ownerId:u1']]])
  })

  it('writes to an unpublished collection throw with its name', async () => {
    const c = new Sync.Collection<any>('t_' + Random.id())
    const name = new RegExp((c as any)._name)
    await assert.rejects(() => c.insertAsync({ _id: 'a' }), name)
    await assert.rejects(() => c.updateAsync('a', { $set: { b: 1 } }), name)
    await assert.rejects(() => c.upsertAsync('a', { $set: { b: 1 } }), name)
    assert.equal(await c.untracked().countDocuments({}), 0)
  })
})
