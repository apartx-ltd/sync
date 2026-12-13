import assert from 'node:assert/strict'
import { Meteor } from 'meteor/meteor'
import { Random } from 'meteor/random'
import { Sync } from 'meteor/apartx:sync'

const rules = { access: { field: 'ownerId', values: (ctx: any) => [ctx.userId] }, scope: 'projectId' }
const NAME = 'apartx:sync/signal'

const subscribe = (userId: string | null) => {
  const calls: any[] = []
  const stops: (() => void)[] = []
  const sub = {
    userId,
    added: (...a: any[]) => calls.push(['added', ...a]),
    changed: (...a: any[]) => calls.push(['changed', ...a]),
    ready: () => calls.push(['ready']),
    onStop: (f: () => void) => stops.push(f),
  }
  const done = (Meteor as any).server.publish_handlers[NAME].call(sub)
  return { calls, done, stop: () => stops.forEach((f) => f()) }
}
const changes = (calls: any[]) => calls.filter((c) => c[0] === 'changed')

describe('signal publication', () => {
  let n: string
  let Notes: InstanceType<typeof Sync.Collection<any>>
  const setup = async (config: any = {}) => {
    Sync._reset()
    Sync.configure({ onError: () => {}, ...config })
    n = 't_' + Random.id()
    Notes = new Sync.Collection<any>(n, { scope: true })
    Notes.publish(rules)
    await Sync.ensureIndexes()
  }
  beforeEach(() => setup())
  after(() => Sync._reset())

  it('adds one signal doc per published collection and gets ready', async () => {
    const s = subscribe('u1')
    await s.done
    assert.deepEqual(s.calls, [['added', 'apartx:sync/signals', n, { n: 0 }], ['ready']])
    s.stop()
  })

  it('a write under an access value of the user bumps the counter', async () => {
    const s = subscribe('u1')
    await s.done
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    assert.deepEqual(changes(s.calls), [
      ['changed', 'apartx:sync/signals', n, { n: 1 }],
      ['changed', 'apartx:sync/signals', n, { n: 2 }],
    ])
    s.stop()
  })

  it('a write under another access value does not', async () => {
    const s = subscribe('u1')
    await s.done
    await Notes.insertAsync({ ownerId: 'u2', projectId: 'p1' })
    assert.deepEqual(changes(s.calls), [])
    s.stop()
  })

  it('an event without keys reaches every subscriber', async () => {
    const a = subscribe('u1')
    const b = subscribe('u2')
    await a.done
    await b.done
    Sync.server.changed(n)
    assert.equal(changes(a.calls).length, 1)
    assert.equal(changes(b.calls).length, 1)
    a.stop()
    b.stop()
  })

  it('a collection without an access field always notifies', async () => {
    const f = 't_' + Random.id()
    const Filtered = new Sync.Collection<any>(f, { scope: true })
    Filtered.publish({ filter: () => ({}), accessVersion: () => '1' } as any)
    const s = subscribe('u1')
    await s.done
    Sync._bus().publish({ collection: f, keys: ['zzz'] })
    assert.deepEqual(changes(s.calls), [['changed', 'apartx:sync/signals', f, { n: 1 }]])
    s.stop()
  })

  it('an unpublished collection event is skipped', async () => {
    const s = subscribe('u1')
    await s.done
    Sync._bus().publish({ collection: 'other' })
    assert.deepEqual(changes(s.calls), [])
    s.stop()
  })

  it('without a user the publication is ready and silent', async () => {
    const s = subscribe(null)
    await s.done
    assert.deepEqual(s.calls, [['ready']])
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    Sync.server.changed(n)
    assert.deepEqual(s.calls, [['ready']])
  })

  it('a context that returns null or throws is ready and silent', async () => {
    await setup({ context: () => null })
    let s = subscribe('u1')
    await s.done
    assert.deepEqual(s.calls, [['ready']])
    const errors: any[] = []
    await setup({ context: () => { throw new Error('boom') }, onError: (e: any) => errors.push(e) })
    s = subscribe('u1')
    await s.done
    assert.deepEqual(s.calls, [['ready']])
    assert.equal(errors.length, 1)
  })

  it('an access(ctx) that throws reports, then the publication is ready and silent', async () => {
    const errors: any[] = []
    await setup({ onError: (e: any) => errors.push(e) })
    const bad = 't_' + Random.id()
    new Sync.Collection<any>(bad, { scope: true }).publish({
      access: { field: 'ownerId', values: () => { throw new Error('boom') } },
      scope: 'projectId',
    })
    const s = subscribe('u1')
    await s.done
    assert.deepEqual(s.calls, [['ready']])
    assert.equal(errors.length, 1)
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    assert.deepEqual(s.calls, [['ready']])
  })

  it('methods: false makes the publication ready without documents', async () => {
    await setup({ methods: false })
    const s = subscribe('u1')
    await s.done
    assert.deepEqual(s.calls, [['ready']])
  })

  it('onStop unsubscribes from the bus', async () => {
    const s = subscribe('u1')
    await s.done
    s.stop()
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    assert.deepEqual(changes(s.calls), [])
  })

  it('an event during the access read is delivered after ready', async () => {
    let release!: () => void
    const gate = new Promise<void>((r) => (release = r))
    Sync._reset()
    Sync.configure({ onError: () => {} })
    n = 't_' + Random.id()
    Notes = new Sync.Collection<any>(n, { scope: true })
    Notes.publish({ access: { field: 'ownerId', values: async (ctx: any) => (await gate, [ctx.userId]) }, scope: 'projectId' })
    const s = subscribe('u1')
    await new Promise((r) => setTimeout(r, 20))
    Sync._bus().publish({ collection: n, keys: ['u1'] })
    release()
    await s.done
    assert.deepEqual(s.calls.map((c) => c[0]), ['added', 'ready', 'changed'])
    s.stop()
  })

  it('a custom bus receives the events and feeds the publication', async () => {
    const listeners = new Set<(e: any) => void>()
    const published: any[] = []
    const custom = {
      publish: (e: any) => {
        published.push(e)
        listeners.forEach((l) => l(e))
      },
      subscribe: (l: any) => (listeners.add(l), () => listeners.delete(l)),
    }
    await setup({ signal: custom })
    const s = subscribe('u1')
    await s.done
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    assert.equal(published.length, 1)
    assert.equal(changes(s.calls).length, 1)
    s.stop()
  })
})
