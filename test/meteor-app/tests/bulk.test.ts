import assert from 'node:assert/strict'
import { MongoInternals } from 'meteor/mongo'
import { Random } from 'meteor/random'
import { Sync } from 'meteor/apartx:sync'
import { SyncError } from '@apartx/sync/server'

const db = () => MongoInternals.defaultRemoteCollectionDriver().mongo.db
const rules = { access: [{ field: 'ownerId', values: () => ['u1'] }], scope: 'projectId' }
// matb33:collection-hooks (in the test app) reads through the instance's `find` too, with `reactive: false`;
// the package never passes that option.
const ownRead = (args: any[]) => args[1]?.reactive !== false

describe('Sync.Collection multi updateAsync, removeAsync, dropCollectionAsync', () => {
  let n: string
  let Notes: InstanceType<typeof Sync.Collection<any>>
  let events: any[]
  let reads: number

  const removals = () => db().collection('sync-removals').find({ collection: n }).toArray()
  const raw = (id: string) => Notes.untracked().findOne({ _id: id } as any)
  const seed = (count: number, fields: Record<string, unknown> = {}) =>
    Notes.untracked().insertMany(
      Array.from({ length: count }, (_, i) => ({ _id: 'd' + i, ownerId: 'u1', projectId: 'p1', n: 0, _tags: ['ownerId:u1'], _tv: 1, ...fields })) as any,
    )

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

  it('two concurrent non-moving multi claims apply $inc once per doc', async () => {
    await seed(3, { processed: false })
    const claim = () => Notes.updateAsync({ processed: false }, { $set: { processed: true }, $inc: { n: 1 } }, { multi: true })
    let second: unknown
    raceAfterFirstRead(async () => {
      second = await claim()
    })
    assert.equal(await claim(), 0)
    assert.equal(second, 3)
    for (const id of ['d0', 'd1', 'd2']) assert.equal((await raw(id))!.n, 1, id)
  })

  it('a non-moving multi update never lowers the number a tracked writer gave a doc meanwhile', async () => {
    await seed(3)
    let racer = 0
    raceAfterFirstRead(async () => {
      await Notes.updateAsync('d1', { $inc: { n: 10 } })
      racer = (await raw('d1'))!._n
    })
    assert.equal(await Notes.updateAsync({}, { $inc: { n: 1 } }, { multi: true }), 3)
    const d1 = (await raw('d1'))!
    assert.equal(d1.n, 11)
    assert.ok(d1._n > racer, `${d1._n} > ${racer}`)
    for (const id of ['d0', 'd2']) assert.equal((await raw(id))!.n, 1, id)
  })

  it('a pause mid-pass past the reap limit starts no further doc write of the batch', async () => {
    await seed(40)
    // The ticket reports the process reaped from its third liveness check on: the pass check, the first doc's
    // write, then nothing more.
    const hooks = Notes.hooks as any
    const begin = hooks.begin
    let checks = 0
    hooks.begin = async (...args: any[]) => {
      const ticket = await begin.apply(hooks, args)
      return Object.assign(Object.create(ticket), {
        assertAlive(ids?: unknown[]) {
          if (++checks >= 3) throw new SyncError('retry', 'reaped')
          ticket.assertAlive(ids)
        },
      })
    }
    try {
      await assert.rejects(() => Notes.updateAsync({}, { $inc: { n: 1 } }, { multi: true }), (e: any) => e.code === 'retry')
    } finally {
      hooks.begin = begin
    }
    assert.equal(await Notes.untracked().countDocuments({ n: 1 }), 1)
    assert.deepEqual((await db().collection('sync-numbers').findOne({ _id: n } as any))?.pending, [])
  })

  it('a multi update of one batch shares one number', async () => {
    await seed(3)
    assert.equal(await Notes.updateAsync({}, { $set: { title: 't' } }, { multi: true }), 3)
    const numbers = new Set(await Promise.all(['d0', 'd1', 'd2'].map(async (id) => (await raw(id))!._n)))
    assert.equal(numbers.size, 1)
  })

  it('a moving multi update logs the batch before writing it; an after-read that fails rethrows', async () => {
    await seed(2)
    beforeRead((k) => {
      if (k === 2) throw new Error('after-read failed')
    })
    await assert.rejects(() => Notes.updateAsync({}, { $set: { projectId: 'p2' } }, { multi: true }), /after-read failed/)
    assert.equal((await raw('d0'))!.projectId, 'p2')
    assert.deepEqual((await removals()).map((e) => [e.id, e.fields.projectId]), [['d0', 'p1'], ['d1', 'p1']])
  })

  it('a moving multi update whose doc is deleted before the after-read logs it as removed', async () => {
    await seed(2)
    beforeRead(async (k) => {
      if (k === 2) await Notes.untracked().deleteOne({ _id: 'd0' } as any)
    })
    assert.equal(await Notes.updateAsync({}, { $set: { projectId: 'p2' } }, { multi: true }), 2)
    const logged = (await removals()).map((e) => [e.id, e.fields.projectId]).sort()
    assert.deepEqual(logged, [['d0', 'p1'], ['d1', 'p1']])
  })

  it('removeAsync whose re-read fails after a partial removal logs the batch and rethrows', async () => {
    await seed(2)
    raceAfterFirstRead(() => Notes.untracked().updateOne({ _id: 'd1' } as any, { $set: { projectId: 'p3' } }))
    beforeRead((k) => {
      if (k === 2) throw new Error('re-read failed')
    })
    await assert.rejects(() => Notes.removeAsync({}), /re-read failed/)
    assert.equal(await raw('d0'), null)
    const logged = await removals()
    assert.equal(logged.find((e) => e.id === 'd0')?.fields.projectId, 'p1')
  })

  it('multi update applies $inc once per doc across batches', async () => {
    await seed(1001)
    assert.equal(await Notes.updateAsync({ ownerId: 'u1' }, { $inc: { n: 1 } }, { multi: true }), 1001)
    assert.equal(await Notes.untracked().countDocuments({ n: 1 }), 1001)
    assert.equal(await Notes.untracked().countDocuments({ updatedAt: { $type: 'date' } }), 1001)
  })

  it('multi update returns { numberAffected } with _returnObject', async () => {
    await seed(2)
    assert.deepEqual(await (Notes.updateAsync as any)({}, { $set: { t: 1 } }, { multi: true, _returnObject: true }), { numberAffected: 2 })
  })

  it('multi update that changes the scope field logs every move', async () => {
    await seed(3)
    assert.equal(await Notes.updateAsync({ projectId: 'p1' }, { $set: { projectId: 'p2' } }, { multi: true }), 3)
    assert.equal(await Notes.untracked().countDocuments({ projectId: 'p2' }), 3)
    const logged = await removals()
    assert.equal(logged.length, 3)
    assert.ok(logged.every((e) => e.fields.projectId === 'p1'))
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('multi update that cannot move docs reads once and logs nothing', async () => {
    await seed(2)
    assert.equal(await Notes.updateAsync({}, { $set: { title: 't' } }, { multi: true }), 2)
    assert.equal(reads, 1)
    assert.deepEqual(await removals(), [])
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }])
  })

  it('multi update of a rule field re-tags every doc; one that cannot be tagged stays hidden, the others are signalled, then it throws', async () => {
    // One modifier cannot give one doc an unreadable value: the bad value sits in a second field the rules read.
    const t = 't_' + Random.id()
    const Two = new Sync.Collection<any>(t, { scope: true })
    Two.publish({ access: [{ field: 'ownerId', values: () => [] }, { field: 'teamId', values: () => [] }], scope: 'projectId' })
    await Two.untracked().insertMany([
      { _id: 'a', ownerId: 'u1', projectId: 'p1', _tags: ['ownerId:u1'], _tv: 1 },
      { _id: 'b', ownerId: 'u2', teamId: { x: 1 }, projectId: 'p1', _tags: ['ownerId:u2'], _tv: 1 },
      { _id: 'c', ownerId: 'u3', projectId: 'p1', _tags: ['ownerId:u3'], _tv: 1 },
    ] as any)
    await assert.rejects(() => Two.updateAsync({}, { $set: { ownerId: 'u9', title: 'y' } }, { multi: true }), /cannot make a tag/)
    const docs = await Two.untracked().find({}, { sort: { _id: 1 } }).toArray()
    assert.deepEqual(docs.map((d: any) => [d._id, d.ownerId, d._tags]), [
      ['a', 'u9', ['ownerId:u9']],
      ['b', 'u9', ['~retag']],
      ['c', 'u9', ['ownerId:u9']],
    ])
    const keys = events.filter((e) => e.collection === t).flatMap((e) => e.keys)
    // The hidden doc left ownerId:u2: its readers are woken too.
    assert.deepEqual([...new Set(keys)].sort(), ['ownerId:u1', 'ownerId:u2', 'ownerId:u3', 'ownerId:u9'])
    assert.deepEqual(
      (await db().collection('sync-removals').find({ collection: t }).toArray()).map((e: any) => [e.id, e.tags]).sort(),
      [['a', ['ownerId:u1']], ['b', ['ownerId:u2']], ['c', ['ownerId:u3']]],
    )
  })

  it('multi update on no match returns 0 and leaves no trace', async () => {
    assert.equal(await Notes.updateAsync({ ownerId: 'nobody' }, { $set: { projectId: 'p2' } }, { multi: true }), 0)
    assert.deepEqual(events, [])
  })

  it('multi with upsert throws', async () => {
    await assert.rejects(
      () => Notes.updateAsync({}, { $set: { a: 1 } }, { multi: true, upsert: true }),
      /updateAsync: multi with upsert is not supported/,
    )
  })

  it('multi with a replacement document throws and writes nothing', async () => {
    await seed(2)
    await assert.rejects(() => Notes.updateAsync({}, { ownerId: 'u1', projectId: 'p2' }, { multi: true }))
    assert.equal(await Notes.untracked().countDocuments({ projectId: 'p1' }), 2)
    assert.deepEqual(events, [])
  })

  it('a moving multi update retries a doc moved concurrently: the log carries its current scope too', async () => {
    await seed(3)
    raceAfterFirstRead(() => Notes.untracked().updateOne({ _id: 'd1' } as any, { $set: { projectId: 'p3' } }))
    assert.equal(await Notes.updateAsync({ ownerId: 'u1' }, { $set: { projectId: 'p2' } }, { multi: true }), 3)
    assert.equal(await Notes.untracked().countDocuments({ projectId: 'p2' }), 3)
    const logged = await removals()
    assert.equal(logged.length, 4)
    assert.deepEqual(logged.filter((e) => e.id === 'd1').map((e) => e.fields.projectId), ['p1', 'p3'])
  })

  it('a moving multi update with $inc never writes a doc twice', async () => {
    // d0 already sits in p2: written in the first attempt, its tracked fields look unchanged afterwards.
    await seed(3)
    await Notes.untracked().updateOne({ _id: 'd0' } as any, { $set: { projectId: 'p2' } })
    raceAfterFirstRead(() => Notes.untracked().updateOne({ _id: 'd1' } as any, { $set: { projectId: 'p3' } }))
    assert.equal(await Notes.updateAsync({}, { $inc: { n: 1 }, $set: { projectId: 'p2' } }, { multi: true }), 3)
    for (const id of ['d0', 'd1', 'd2']) assert.equal((await raw(id))!.n, 1, id)
  })

  it('a moving multi update with $inc applies it once per doc across 1001 docs', async function () {
    this.timeout(60000)
    await seed(1001)
    assert.equal(await Notes.updateAsync({}, { $inc: { n: 1 }, $set: { projectId: 'p2' } }, { multi: true }), 1001)
    assert.equal(await Notes.untracked().countDocuments({ n: 1, projectId: 'p2' }), 1001)
    assert.equal((await removals()).length, 1001)
  })

  it('a doc moved by a tracked writer during a moving multi update still gets the update once', async () => {
    await seed(2)
    raceAfterFirstRead(() => Notes.updateAsync('d1', { $set: { projectId: 'p3' } }))
    assert.equal(await Notes.updateAsync({}, { $inc: { n: 1 }, $set: { projectId: 'p2' } }, { multi: true }), 2)
    for (const id of ['d0', 'd1']) {
      const doc = await raw(id)
      assert.equal(doc!.n, 1, id)
      assert.equal(doc!.projectId, 'p2', id)
    }
    // The racer logs d1 leaving p1; this update logs it leaving p1 for the batch, then p3, the scope it really left.
    const d1 = (await removals()).filter((e) => e.id === 'd1').map((e) => e.fields.projectId).sort()
    assert.deepEqual(d1, ['p1', 'p1', 'p3'])
  })

  it('removeAsync goes on when a whole batch left the selector through an untracked field', async () => {
    await seed(2)
    raceAfterFirstRead(async () => {
      await Notes.untracked().updateMany({}, { $set: { title: 'x' } })
      await Notes.untracked().insertOne({ _id: 'late', ownerId: 'u1', projectId: 'p1', _tags: ['ownerId:u1'], _tv: 1 } as any)
    })
    assert.equal(await Notes.removeAsync({ title: { $exists: false } }), 1)
    assert.equal(await raw('late'), null)
    assert.equal(await Notes.untracked().countDocuments({}), 2)
    // d0 and d1 were logged before the removal that no longer matched them: harmless.
    assert.deepEqual((await removals()).map((e) => e.id), ['d0', 'd1', 'late'])
  })

  it('a doc that leaves the selector before the retry is dropped', async () => {
    await seed(2)
    raceAfterFirstRead(() => Notes.untracked().updateOne({ _id: 'd1' } as any, { $set: { projectId: 'p3', ownerId: 'u2' } }))
    assert.equal(await Notes.updateAsync({ ownerId: 'u1' }, { $set: { projectId: 'p2' } }, { multi: true }), 1)
    assert.equal((await raw('d1'))!.projectId, 'p3')
    // The batch was logged before its writes, d1 included.
    assert.equal((await removals()).length, 2)
  })

  it('a doc that keeps moving during a multi update throws after 20 attempts', async () => {
    await seed(2)
    const find = Notes.find
    let k = 0
    ;(Notes as any).find = (...args: any[]) => {
      const cursor = (find as any)(...args)
      if (!ownRead(args)) return cursor
      return { fetchAsync: async () => {
        const docs = await cursor.fetchAsync()
        if (docs.some((d: any) => d._id === 'd1' && d.projectId !== 'p2')) {
          await Notes.untracked().updateOne({ _id: 'd1' } as any, { $set: { projectId: 'q' + ++k } })
        }
        return docs
      } }
    }
    await assert.rejects(() => Notes.updateAsync({}, { $set: { projectId: 'p2' } }, { multi: true }), new RegExp(`${n}.*kept changing`))
    assert.equal((await raw('d0'))!.projectId, 'p2')
    // The batch (d0, d1), then d1 again before each of its 19 retries.
    assert.equal((await removals()).length, 21)
  })

  it('removeAsync by selector logs every removed doc across batches', async () => {
    await seed(1001)
    assert.equal(await Notes.removeAsync({ ownerId: 'u1' }), 1001)
    assert.equal(await Notes.untracked().countDocuments({}), 0)
    assert.equal((await removals()).length, 1001)
    assert.deepEqual(events, [{ collection: n, keys: ['ownerId:u1'] }, { collection: n, keys: ['ownerId:u1'] }])
  })

  it('removeAsync by id string removes and logs one', async () => {
    await seed(2)
    assert.equal(await Notes.removeAsync('d1'), 1)
    assert.ok(await raw('d0'))
    const logged = await removals()
    assert.equal(logged.length, 1)
    assert.equal(logged[0].id, 'd1')
  })

  it('removeAsync with no match returns 0 and leaves no trace', async () => {
    assert.equal(await Notes.removeAsync({ ownerId: 'nobody' }), 0)
    assert.equal(await Notes.removeAsync(undefined as any), 0)
    assert.deepEqual(events, [])
  })

  it('removeAsync of a doc moved concurrently logs its current scope too', async () => {
    await seed(2)
    raceAfterFirstRead(() => Notes.untracked().updateOne({ _id: 'd1' } as any, { $set: { projectId: 'p3' } }))
    assert.equal(await Notes.removeAsync({}), 2)
    const logged = await removals()
    assert.equal(logged.length, 3)
    assert.deepEqual(logged.filter((e) => e.id === 'd1').map((e) => e.fields.projectId), ['p1', 'p3'])
  })

  it('removeAsync on an unpublished collection throws', async () => {
    const c = new Sync.Collection<any>('t_' + Random.id())
    await c.untracked().insertOne({ _id: 'a' } as any)
    await assert.rejects(() => c.removeAsync('a'), new RegExp((c as any)._name))
    assert.equal(await c.untracked().countDocuments({}), 1)
  })

  it('dropCollectionAsync throws with a hint', async () => {
    await seed(1)
    await assert.rejects(() => Notes.dropCollectionAsync(), new RegExp(`Sync.Collection\\(${n}\\): dropCollectionAsync is not tracked; use untracked\\(\\).drop\\(\\)`))
    const c = new Sync.Collection<any>('t_' + Random.id())
    await assert.rejects(() => c.dropCollectionAsync(), /dropCollectionAsync is not tracked/)
    assert.equal(await Notes.untracked().countDocuments({}), 1)
  })
})
