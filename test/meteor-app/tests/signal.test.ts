import assert from 'node:assert/strict'
import { Meteor } from 'meteor/meteor'
import { Random } from 'meteor/random'
import { Sync } from 'meteor/apartx:sync'

const rules = { access: [{ field: 'ownerId', values: (ctx: any) => [ctx.userId] }], scope: 'projectId' }
const NAME = 'apartx:sync/signal'

const subscribe = (userId: string | null) => {
  const calls: any[] = []
  const stops: (() => void)[] = []
  const ids = new Set<string>()
  const sub = {
    userId,
    added: (...a: any[]) => (ids.add(a[1]), calls.push(['added', ...a])),
    // As Meteor's: a change of a doc never added throws.
    changed: (...a: any[]) => {
      if (!ids.has(a[1])) throw new Error(`changed() of a doc never added: ${a[1]}`)
      calls.push(['changed', ...a])
    },
    ready: () => calls.push(['ready']),
    onStop: (f: () => void) => stops.push(f),
  }
  const done = (Meteor as any).server.publish_handlers[NAME].call(sub)
  return { calls, done, stop: () => stops.forEach((f) => f()) }
}
const changes = (calls: any[]) => calls.filter((c) => c[0] === 'changed')
// Waits (up to a second) until `done()` holds.
const until = async (done: () => boolean) => {
  for (let i = 0; i < 100 && !done(); i++) await new Promise((r) => setTimeout(r, 10))
  assert.ok(done(), 'timed out')
}
// The collections a subscriber was woken on, in order.
const woken = (calls: any[]) => changes(calls).map((c) => c[2])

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
      access: [{ field: 'ownerId', values: () => { throw new Error('boom') } }],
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
    Notes.publish({ access: [{ field: 'ownerId', values: async (ctx: any) => (await gate, [ctx.userId]) }], scope: 'projectId' })
    const s = subscribe('u1')
    await new Promise((r) => setTimeout(r, 20))
    Sync._bus().publish({ collection: n, keys: ['ownerId:u1'] })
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

  it("the subscriber's tags are the collection's userTags(ctx): only writes with a tag in common wake it", async () => {
    Sync._reset()
    Sync.configure({ onError: () => {}, context: (userId: string) => ({ userId, teams: ['t1'] }) })
    n = 't_' + Random.id()
    Notes = new Sync.Collection<any>(n, { scope: true })
    Notes.publish({
      access: [
        { field: 'ownerId', values: (ctx: any) => [ctx.userId] },
        { field: 'teamId', values: (ctx: any) => ctx.teams },
      ],
      scope: 'projectId',
    })
    const seen: any[] = []
    const userTags = Notes.published!.userTags
    ;(Notes.published as any).userTags = (ctx: any) => (seen.push(ctx), userTags(ctx))
    const s = subscribe('u1')
    await s.done
    assert.deepEqual(seen, [{ userId: 'u1', teams: ['t1'] }])
    await Notes.insertAsync({ ownerId: 'u2', teamId: 't1', projectId: 'p1' })
    await Notes.insertAsync({ ownerId: 'u2', teamId: 't2', projectId: 'p1' })
    await Notes.insertAsync({ ownerId: 'u1', teamId: 't2', projectId: 'p1' })
    // A bare access value is no tag: it wakes no one.
    Sync._bus().publish({ collection: n, keys: ['u1', 't1'] })
    assert.deepEqual(woken(s.calls), [n, n])
    s.stop()
  })

  it('a write that moves a doc between tags wakes the subscribers of both', async () => {
    await Notes.insertAsync({ _id: 'a', ownerId: 'u1', projectId: 'p1' })
    const a = subscribe('u1')
    const b = subscribe('u2')
    const c = subscribe('u3')
    await Promise.all([a.done, b.done, c.done])
    assert.equal(await Notes.updateAsync('a', { $set: { ownerId: 'u2' } }), 1)
    assert.deepEqual((await Notes.untracked().findOne({ _id: 'a' }))!._tags, ['ownerId:u2'])
    assert.deepEqual([woken(a.calls), woken(b.calls), woken(c.calls)], [[n], [n], []])
    for (const s of [a, b, c]) s.stop()
  })

  it("Sync.accessChanged recomputes the user's tags and wakes them on every collection", async () => {
    const teams: Record<string, string[]> = { u1: ['t1'], u2: ['t1'] }
    const events: any[] = []
    Sync._reset()
    Sync.configure({ onError: () => {}, context: (userId: string) => ({ userId, teams: [...(teams[userId] ?? [])] }) })
    Sync._bus().subscribe((e) => events.push(e))
    n = 't_' + Random.id()
    Notes = new Sync.Collection<any>(n, { scope: true })
    Notes.publish({ access: [{ field: 'teamId', values: (ctx: any) => ctx.teams }], scope: 'projectId' })
    const f = 't_' + Random.id()
    new Sync.Collection<any>(f, { scope: true }).publish({ filter: () => ({}), accessVersion: () => '1' } as any)
    const a = subscribe('u1')
    const b = subscribe('u2')
    await Promise.all([a.done, b.done])
    await Notes.insertAsync({ teamId: 't2', projectId: 'p1' })
    assert.deepEqual(woken(a.calls), [])
    teams.u1 = ['t1', 't2']
    Sync.accessChanged(['u1', 'u1'])
    assert.deepEqual(events.at(-1), { users: ['u1'] })
    await until(() => woken(a.calls).length === 2)
    assert.deepEqual(woken(a.calls).sort(), [f, n].sort())
    assert.deepEqual(woken(b.calls), [])
    // The new set is in force: a write under t2 wakes u1, not u2.
    await Notes.insertAsync({ teamId: 't2', projectId: 'p1' })
    await until(() => woken(a.calls).length === 3)
    assert.equal(woken(a.calls)[2], n)
    assert.deepEqual(woken(b.calls), [])
    // Losing t1 takes effect the same way.
    teams.u1 = ['t2']
    Sync.accessChanged(['u1'])
    await until(() => woken(a.calls).length === 5)
    await Notes.insertAsync({ teamId: 't1', projectId: 'p1' })
    assert.equal(woken(a.calls).length, 5)
    assert.deepEqual(woken(b.calls), [n])
    a.stop()
    b.stop()
  })

  it('Sync.accessChanged during the first context read is applied after ready', async () => {
    let release!: () => void
    const gate = new Promise<void>((r) => (release = r))
    let reads = 0
    await setup({ context: async (userId: string) => (++reads === 1 && (await gate), { userId }) })
    const s = subscribe('u1')
    await new Promise((r) => setTimeout(r, 20))
    Sync.accessChanged(['u1'])
    release()
    await s.done
    await until(() => woken(s.calls).length === 1)
    assert.equal(reads, 2)
    s.stop()
  })

  it('Sync.accessChanged of a user without a subscription, or of no user, is a no-op', async () => {
    const events: any[] = []
    Sync._bus().subscribe((e) => events.push(e))
    const s = subscribe('u1')
    await s.done
    Sync.accessChanged(['u9'])
    Sync.accessChanged([])
    await new Promise((r) => setTimeout(r, 30))
    assert.deepEqual(events, [{ users: ['u9'] }])
    assert.deepEqual(woken(s.calls), [])
    s.stop()
  })

  it('Sync.accessChanged after the subscription stopped does nothing', async () => {
    let reads = 0
    await setup({ context: (userId: string) => (reads++, { userId }) })
    const s = subscribe('u1')
    await s.done
    s.stop()
    Sync.accessChanged(['u1'])
    await new Promise((r) => setTimeout(r, 30))
    assert.equal(reads, 1)
    assert.deepEqual(woken(s.calls), [])
  })

  it('a recompute that fails reports, wakes the user everywhere and then wakes it on every write', async () => {
    const errors: any[] = []
    let fail = false
    await setup({ onError: (e: any) => errors.push(e), context: (userId: string) => {
      if (fail) throw new Error('boom')
      return { userId }
    } })
    const s = subscribe('u1')
    await s.done
    fail = true
    Sync.accessChanged(['u1'])
    await until(() => woken(s.calls).length === 1)
    assert.equal(errors.length, 1)
    // Its tags are unknown now: waking too often is safe, a pull checks access anyway.
    await Notes.insertAsync({ ownerId: 'u2', projectId: 'p1' })
    assert.deepEqual(woken(s.calls), [n, n])
    s.stop()
  })

  it('a recompute whose context refuses the user wakes it everywhere once, then it is silent', async () => {
    let refuse = false
    await setup({ context: (userId: string) => (refuse ? null : { userId }) })
    const s = subscribe('u1')
    await s.done
    refuse = true
    Sync.accessChanged(['u1'])
    await until(() => woken(s.calls).length === 1)
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    Sync.server.changed(n)
    assert.deepEqual(woken(s.calls), [n])
    s.stop()
  })

  it('a context that refuses the user at the first read lets it in on a later accessChanged', async () => {
    let refuse = true
    await setup({ context: (userId: string) => (refuse ? null : { userId }) })
    const s = subscribe('u1')
    await s.done
    assert.deepEqual(s.calls, [['ready']])
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    // Still refused: a refresh shows and wakes nothing.
    Sync.accessChanged(['u1'])
    await new Promise((r) => setTimeout(r, 30))
    assert.deepEqual(s.calls, [['ready']])
    refuse = false
    Sync.accessChanged(['u1'])
    await until(() => woken(s.calls).length === 1)
    assert.deepEqual(s.calls.slice(1), [
      ['added', 'apartx:sync/signals', n, { n: 0 }],
      ['changed', 'apartx:sync/signals', n, { n: 1 }],
    ])
    // Its tags are in force: a write under them wakes it.
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    assert.deepEqual(woken(s.calls), [n, n])
    s.stop()
  })

  it('a context that throws at the first read lets the user in on a later accessChanged', async () => {
    const errors: any[] = []
    let fail = true
    await setup({ onError: (e: any) => errors.push(e), context: (userId: string) => {
      if (fail) throw new Error('boom')
      return { userId }
    } })
    const s = subscribe('u1')
    await s.done
    assert.deepEqual(s.calls, [['ready']])
    assert.equal(errors.length, 1)
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    assert.deepEqual(s.calls, [['ready']])
    fail = false
    Sync.accessChanged(['u1'])
    await until(() => woken(s.calls).length === 1)
    await Notes.insertAsync({ ownerId: 'u2', projectId: 'p1' })
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    assert.deepEqual(woken(s.calls), [n, n])
    assert.equal(errors.length, 1)
    s.stop()
  })

  it('a refresh that throws for a user never let in reports and stays silent; a later one may let it in', async () => {
    const errors: any[] = []
    let mode: 'refuse' | 'throw' | 'let' = 'refuse'
    await setup({ onError: (e: any) => errors.push(e), context: (userId: string) => {
      if (mode === 'throw') throw new Error('boom')
      return mode === 'refuse' ? null : { userId }
    } })
    const s = subscribe('u1')
    await s.done
    mode = 'throw'
    Sync.accessChanged(['u1'])
    await until(() => errors.length === 1)
    await new Promise((r) => setTimeout(r, 30))
    // No signal docs, no wakes: not on the refresh, not on any write.
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    await Notes.insertAsync({ ownerId: 'u2', projectId: 'p1' })
    Sync.server.changed(n)
    assert.deepEqual(s.calls, [['ready']])
    mode = 'let'
    Sync.accessChanged(['u1'])
    await until(() => woken(s.calls).length === 1)
    await Notes.insertAsync({ ownerId: 'u2', projectId: 'p1' })
    await Notes.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    assert.deepEqual(woken(s.calls), [n, n])
    s.stop()
  })

  it('a collection published after the subscription stays out of it, through a refresh too', async () => {
    const errors: any[] = []
    await setup({ onError: (e: any) => errors.push(e) })
    const s = subscribe('u1')
    await s.done
    const late = 't_' + Random.id()
    const Late = new Sync.Collection<any>(late, { scope: true })
    Late.publish(rules)
    await Sync.ensureIndexes()
    Sync.accessChanged(['u1'])
    await until(() => woken(s.calls).length === 1)
    assert.deepEqual(woken(s.calls), [n])
    await Late.insertAsync({ ownerId: 'u1', projectId: 'p1' })
    Sync.server.changed(late)
    await new Promise((r) => setTimeout(r, 30))
    assert.deepEqual(woken(s.calls), [n])
    assert.deepEqual(errors, [])
    s.stop()
  })

  it('a custom bus carries the accessChanged event', async () => {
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
    Sync.accessChanged(['u1'])
    assert.deepEqual(published, [{ users: ['u1'] }])
    await until(() => woken(s.calls).length === 1)
    s.stop()
  })
})
