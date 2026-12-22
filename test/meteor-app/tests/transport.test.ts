import assert from 'node:assert/strict'
import { Meteor } from 'meteor/meteor'
import { Random } from 'meteor/random'
import { EJSON } from 'meteor/ejson'
import { Sync } from 'meteor/apartx:sync'
import { SyncError, SyncRejected } from '@apartx/sync/server'

const rules = { access: [{ field: 'ownerId', values: (ctx: any) => ctx.owners ?? [ctx.userId] }], scope: 'projectId' }
const handlers = () => (Meteor as any).server.method_handlers
// Every request of a client carries the protocol version (2); a test that sets its own `v` overrides it.
const call = (userId: string | null, op: 'pull' | 'push' | 'digest', req: any) =>
  handlers()[`apartx:sync/${op}`].call({ userId, unblock() {} }, req !== null && typeof req === 'object' ? { v: 2, ...req } : req)
const pullOf = (collection: string, scope: string, checkpoint: unknown = null) => ({
  v: 2,
  clientId: 'c1',
  limit: 100,
  streams: [{ collection, scope, checkpoint }],
})
let seq = 0
const pushOf = (name: string, args: unknown) => ({ clientId: 'c1', seq: ++seq, name, args })
const ids = (res: any) => res.streams[0].changes.filter((c: any) => c.doc).map((c: any) => c.id)

describe('Meteor methods transport', () => {
  let n: string
  let Notes: InstanceType<typeof Sync.Collection<any>>

  const setup = async (config: any = {}) => {
    Sync._reset()
    Sync.configure(config)
    n = 't_' + Random.id()
    Notes = new Sync.Collection<any>(n, { scope: true })
    Notes.publish(rules)
    await Sync.ensureIndexes()
  }
  beforeEach(() => setup({ onError: () => {} }))
  after(() => Sync._reset())

  it('pull returns the docs the user can see', async () => {
    await Notes.insertAsync({ _id: 'a', ownerId: 'u1', projectId: 'p1' })
    await Notes.insertAsync({ _id: 'b', ownerId: 'u2', projectId: 'p1' })
    const res = await call('u1', 'pull', pullOf(n, 'p1'))
    assert.deepEqual(ids(res), ['a'])
    assert.ok(res.streams[0].changes[0].doc.updatedAt instanceof Date)
  })

  it('responses hold only EJSON values', async () => {
    await Notes.insertAsync({ _id: 'a', ownerId: 'u1', projectId: 'p1' })
    Sync.methods({ 'notes/echo': async (_ctx, args) => ({ echoed: args, at: new Date(0) }) })
    const walk = (v: any, path: string) => {
      assert.notEqual(v, undefined, path)
      if (v && typeof v === 'object' && !(v instanceof Date)) for (const k of Object.keys(v)) walk(v[k], `${path}.${k}`)
    }
    const responses = [
      await call('u1', 'pull', pullOf(n, 'p1')),
      await call('u1', 'digest', { collection: n, scope: 'p1', want: 'total' }),
      await call('u1', 'push', { ...pushOf('notes/echo', { x: 1 }), online: true }),
    ]
    for (const res of responses) {
      walk(res, 'res')
      assert.deepEqual(EJSON.parse(EJSON.stringify(res)), res)
    }
  })

  it('Sync.contextFor builds the ctx a custom transport passes to Sync.server', async () => {
    await Notes.insertAsync({ _id: 'a', ownerId: 'u1', projectId: 'p1' })
    const res = await Sync.server.pull((await Sync.contextFor('u1'))!, pullOf(n, 'p1') as any)
    assert.deepEqual(ids(res), ['a'])
    await assert.rejects(
      () => Sync.server.pull({ userId: 'u1' }, pullOf(n, 'p1') as any),
      (e: any) => e instanceof SyncError && e.code === 'unauthorized',
    )
    assert.equal(await Sync.contextFor(null), null)
  })

  it('pull without a user is unauthorized', async () => {
    await assert.rejects(() => call(null, 'pull', pullOf(n, 'p1')), (e: any) => e.error === 'unauthorized')
  })

  it('an older protocol is answered upgrade_required, after the user check', async () => {
    await assert.rejects(() => call('u1', 'pull', { ...pullOf(n, 'p1'), v: 1 }), (e: any) => e.error === 'upgrade_required')
    await assert.rejects(() => call(null, 'pull', { ...pullOf(n, 'p1'), v: 1 }), (e: any) => e.error === 'unauthorized')
  })

  it('a non-object request fails the check', async () => {
    await assert.rejects(() => call('u1', 'pull', 'x'), (e: any) => e.error === 400 || /Match/.test(e.message))
  })

  it('Sync.configure({ context }) builds the ctx the rules receive', async () => {
    await setup({ onError: () => {}, context: (userId: string) => ({ userId, owners: ['p1'] }) })
    await Notes.insertAsync({ _id: 'a', ownerId: 'p1', projectId: 'p1' })
    await Notes.insertAsync({ _id: 'b', ownerId: 'u1', projectId: 'p1' })
    assert.deepEqual(ids(await call('u1', 'pull', pullOf(n, 'p1'))), ['a'])
  })

  it('a context that returns null is unauthorized', async () => {
    await setup({ onError: () => {}, context: () => null })
    await assert.rejects(() => call('u1', 'pull', pullOf(n, 'p1')), (e: any) => e.error === 'unauthorized')
  })

  it('push runs a Sync.methods handler with the ctx and returns its result', async () => {
    let seen: any
    Sync.methods({
      'notes/echo': async (ctx, args) => {
        seen = { ctx, args }
        return { echoed: args }
      },
    })
    const res = await call('u1', 'push', { ...pushOf('notes/echo', { x: 1 }), online: true })
    assert.deepEqual(res, { ok: true, result: { echoed: { x: 1 } } })
    assert.equal(seen.ctx.userId, 'u1')
    assert.deepEqual(seen.args, { x: 1 })
  })

  it('a rejected push carries the reason', async () => {
    Sync.methods({
      'notes/no': async () => {
        throw new SyncRejected({ code: 'forbidden', message: 'nope' })
      },
    })
    await assert.rejects(
      () => call('u1', 'push', pushOf('notes/no', {})),
      (e: any) => e.error === 'rejected' && e.reason === 'nope' && e.details.reason.code === 'forbidden',
    )
  })

  it('an unknown collection: per-stream error in pull, the SyncError code in digest', async () => {
    // As over HTTP, a pull fails per stream: the error rides in the stream, the call succeeds.
    const res = await call('u1', 'pull', pullOf('nope_' + n, 'p1'))
    assert.equal(res.streams[0].error.code, 'unknown_collection')
    await assert.rejects(
      () => call('u1', 'digest', { collection: 'nope_' + n, scope: 'p1', want: 'total' }),
      (e: any) => e.error === 'unknown_collection',
    )
  })

  it('a handler crash is hidden: retry from push, internal from a crashing context, both reported to onError', async () => {
    const errors: any[] = []
    await setup({ onError: (e: unknown) => errors.push(e) })
    Sync.methods({
      'notes/boom': async () => {
        throw new Error('secret detail')
      },
    })
    await assert.rejects(
      () => call('u1', 'push', pushOf('notes/boom', {})),
      (e: any) => e.error === 'retry' && !/secret/.test(e.message + e.reason),
    )
    assert.ok(errors.some((e) => /secret detail/.test(e?.message)))
    errors.length = 0
    await setup({
      onError: (e: unknown) => errors.push(e),
      context: () => {
        throw new Error('secret context')
      },
    })
    await assert.rejects(
      () => call('u1', 'pull', pullOf(n, 'p1')),
      (e: any) => e.error === 'internal' && e.reason === 'internal error',
    )
    assert.ok(errors.some((e) => /secret context/.test(e?.message)))
  })

  it('digest answers for a published collection', async () => {
    await Notes.insertAsync({ _id: 'a', ownerId: 'u1', projectId: 'p1' })
    const res = await call('u1', 'digest', { collection: n, scope: 'p1', want: 'total' })
    assert.equal(res.total.count, 1)
    assert.equal(typeof res.total.hash, 'string')
  })

  it('methods: false turns the three methods off', async () => {
    await setup({ onError: () => {}, methods: false })
    for (const [op, req] of [
      ['pull', pullOf(n, 'p1')],
      ['push', pushOf('x', {})],
      ['digest', { collection: n, scope: 'p1', want: 'total' }],
    ] as const)
      await assert.rejects(() => call('u1', op, req), (e: any) => e.error === 'not_available')
  })

  it('a write through updateAsync reaches the next pull', async () => {
    const first = await call('u1', 'pull', pullOf(n, 'p1'))
    await Notes.insertAsync({ _id: 'a', ownerId: 'u1', projectId: 'p1', title: 'x' })
    await Notes.updateAsync('a', { $set: { title: 'y' } })
    const second = await call('u1', 'pull', pullOf(n, 'p1', first.streams[0].checkpoint))
    assert.deepEqual(ids(second), ['a'])
    assert.equal(second.streams[0].changes[0].doc.title, 'y')
  })

  it('a doc moved out of the scope by updateAsync(id, doc) is removed in the next pull', async () => {
    await Notes.insertAsync({ _id: 'a', ownerId: 'u1', projectId: 'p1' })
    const first = await call('u1', 'pull', pullOf(n, 'p1'))
    assert.deepEqual(ids(first), ['a'])
    await Notes.updateAsync('a', { ownerId: 'u1', projectId: 'p2' })
    const second = await call('u1', 'pull', pullOf(n, 'p1', first.streams[0].checkpoint))
    assert.deepEqual(
      second.streams[0].changes.filter((c: any) => c.deleted).map((c: any) => c.id),
      ['a'],
    )
  })
})
