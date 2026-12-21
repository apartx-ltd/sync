import { afterEach, describe, expect, it, vi } from 'vitest'
import type Dexie from 'dexie'
import { createSync } from './support/create-sync'
import { openDatabase } from '../src/db'
import { defineCollection } from '../src/define'
import { bucketOf } from '../src/digest'
import { mingoEngine } from '../src/engine-mingo'
import { SyncError, type StreamKey, type Transport } from '../src/protocol'
import { reconcileStream } from '../src/replication/reconcile'
import { runRound, type RoundContext } from '../src/replication/round'
import { dropMembers, memberIds, readStreams } from '../src/replication/store'
import { createSyncServer } from '../src/server/index'
import { memorySource } from '../src/server/memory-source'
import { inProcessTransport } from './support/in-process-transport'

type Note = { _id: string; owner: string; scope: string | null; n: number }
type Ctx = { user: string }

let counter = 0
const uniqueName = () => `reconcile-${++counter}-${Math.random().toString(36).slice(2)}`
const collections = {
  notes: defineCollection<Note>({ name: 'notes', scope: true }),
  tasks: defineCollection<Note>({ name: 'tasks' }),
}
const defs = Object.values(collections)
const key = (scope: string): StreamKey => ({ collection: 'notes', scope })
const ids = async (db: Dexie) => (await db.table('notes').toArray()).map((d) => d._id).sort()
const T = Date.UTC(2026, 0, 1)
const at = (ms: number) => vi.setSystemTime(T + ms)

afterEach(() => {
  vi.useRealTimers()
})

function setup() {
  // `hidden` holds "scope:id" pairs made invisible without a change event (no version bump).
  const hidden = new Set<string>()
  const notes = memorySource<Ctx, Note>({
    visible: (ctx, scope, doc) =>
      doc.owner === ctx.user && (doc.scope === scope || doc.scope === '*') && !hidden.has(`${scope}:${doc._id}`),
  })
  const tasks = memorySource<Ctx, Note>({ visible: (ctx, _scope, doc) => doc.owner === ctx.user })
  const server = createSyncServer<Ctx>({ identify: (ctx) => ctx.user, sources: { notes, tasks } })
  const transport = inProcessTransport(server, { user: 'u1' })
  const seed = (scope: string, count: number) => {
    for (let i = 0; i < count; i++) notes.put({ _id: `${scope}-${i}`, owner: 'u1', scope, n: i })
  }
  const make = async (options: { transport?: Transport; reconcileAfter?: number } = {}) => {
    const db = await openDatabase(uniqueName(), defs)
    const ctx: RoundContext = {
      db,
      defs,
      transport: options.transport ?? transport,
      clientId: 'c1',
      tabId: 't1',
      now: () => Date.now(),
      scopeLease: 900_000,
      limit: 100,
      maxStreamsPerRequest: 100,
      isClosed: () => false,
      reconcileAfter: options.reconcileAfter,
    }
    return ctx
  }
  return { notes, hidden, transport, seed, make }
}

describe('reconcileStream', () => {
  it('match: one digest call, nothing changes', async () => {
    const { transport, seed, make } = setup()
    seed('s1', 20)
    const ctx = await make()
    at(0)
    await runRound(ctx, [key('s1')])
    const before = await ids(ctx.db)
    at(1000)
    expect(await reconcileStream(ctx, key('s1'))).toBe('match')
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(transport.digestCalls).toEqual([{ collection: 'notes', scope: 's1', want: 'total', token: state.checkpoint }])
    expect(await ids(ctx.db)).toEqual(before)
    expect((await readStreams(ctx.db, [key('s1')]))[0].lastDigestAt).toBe(T + 1000)
  })

  it('a complete pull from null sets the digest baseline', async () => {
    const { seed, make } = setup()
    seed('s1', 3)
    const ctx = await make()
    at(5000)
    await runRound(ctx, [key('s1')])
    expect((await readStreams(ctx.db, [key('s1')]))[0].lastDigestAt).toBe(T + 5000)
  })

  it('swept: removes local ghosts the server no longer has, asking ids only for mismatched buckets', async () => {
    const { notes, transport, seed, make } = setup()
    seed('s1', 20)
    const ctx = await make()
    await runRound(ctx, [key('s1')])
    notes.removeSilently('s1-7')
    expect(await reconcileStream(ctx, key('s1'))).toBe('swept')
    expect(transport.digestCalls.map((c) => c.want)).toEqual(['total', 'buckets', { ids: [bucketOf('s1-7')] }])
    expect(await ids(ctx.db)).toEqual(
      Array.from({ length: 20 }, (_, i) => `s1-${i}`)
        .filter((id) => id !== 's1-7')
        .sort(),
    )
    expect((await readStreams(ctx.db, [key('s1')]))[0].checkpoint).not.toBeNull()
  })

  it('a ghost in one stream that another stream still holds keeps its document', async () => {
    const { notes, hidden, make } = setup()
    notes.put({ _id: 'shared', owner: 'u1', scope: '*', n: 0 })
    const ctx = await make()
    await runRound(ctx, [key('s1'), key('s2')])
    hidden.add('s1:shared')
    expect(await reconcileStream(ctx, key('s1'))).toBe('swept')
    expect(await memberIds(ctx.db, key('s1'))).toEqual([])
    expect(await memberIds(ctx.db, key('s2'))).toEqual(['shared'])
    expect(await ids(ctx.db)).toEqual(['shared'])
  })

  it('detects a bucket with an equal count but a different hash', async () => {
    const { notes, transport, seed, make } = setup()
    seed('s1', 5)
    const ctx = await make()
    await runRound(ctx, [key('s1')])
    const bucket = bucketOf('s1-0')
    let twin = 0
    while (bucketOf(`twin-${twin}`) !== bucket) twin++
    notes.removeSilently('s1-0')
    notes.put({ _id: `twin-${twin}`, owner: 'u1', scope: 's1', n: 0 })
    expect(await reconcileStream(ctx, key('s1'))).toBe('suspect')
    expect(transport.digestCalls.map((c) => c.want)).toEqual(['total', 'buckets', { ids: [bucket] }])
    expect(await ids(ctx.db)).not.toContain('s1-0')
    expect((await readStreams(ctx.db, [key('s1')]))[0].suspects).toEqual([`twin-${twin}`])
  })

  it('skips the ids request when no bucket mismatches', async () => {
    const { transport, seed, make } = setup()
    seed('s1', 3)
    const lying: Transport = {
      pull: (req) => transport.pull(req),
      async digest(req) {
        const res = await transport.digest!(req)
        return req.want === 'total' ? { total: { count: -1, hash: 'x' } } : res
      },
    }
    const ctx = await make({ transport: lying })
    await runRound(ctx, [key('s1')])
    expect(await reconcileStream(ctx, key('s1'))).toBe('match')
    expect(transport.digestCalls.map((c) => c.want)).toEqual(['total', 'buckets'])
  })

  it("'immediate' resets a stream missing a doc, and the next pull restores it", async () => {
    const { seed, make } = setup()
    seed('s1', 5)
    const ctx = await make()
    await runRound(ctx, [key('s1')])
    await dropMembers(ctx.db, key('s1'), ['s1-2'], { now: Date.now(), lease: ctx.scopeLease })
    expect(await reconcileStream(ctx, key('s1'), 'immediate')).toBe('reset')
    expect((await readStreams(ctx.db, [key('s1')]))[0].checkpoint).toBeNull()
    await runRound(ctx, [key('s1')])
    expect(await ids(ctx.db)).toEqual(['s1-0', 's1-1', 's1-2', 's1-3', 's1-4'])
    expect(await reconcileStream(ctx, key('s1'))).toBe('match')
  })

  it('an id missing only once (delivered by the next pull) does not reset the stream', async () => {
    const { notes, transport, seed, make } = setup()
    seed('s1', 3)
    const ctx = await make({ reconcileAfter: Number.MAX_SAFE_INTEGER })
    const reconciliations = () => transport.digestCalls.filter((c) => c.want === 'total').length
    at(0)
    await runRound(ctx, [key('s1')])
    notes.put({ _id: 's1-new', owner: 'u1', scope: 's1', n: 9 }) // newer than the stream's checkpoint
    expect(await reconcileStream(ctx, key('s1'))).toBe('suspect')
    at(1000)
    await runRound(ctx, [key('s1')]) // delivers s1-new; suspects too young to re-check
    expect(reconciliations()).toBe(1)
    at(31_000)
    await runRound(ctx, [key('s1')]) // ripe suspects are re-checked
    expect(reconciliations()).toBe(2)
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(state.suspects).toBeUndefined()
    expect(state.checkpoint).not.toBeNull()
    expect(state.lastDigestAt).toBe(T + 31_000)
  })

  it('an id missing twice, 30 s apart, resets the stream through auto-reconciliation', async () => {
    const { transport, seed, make } = setup()
    seed('s1', 5)
    const ctx = await make({ reconcileAfter: 60_000 })
    at(0)
    await runRound(ctx, [key('s1')])
    await dropMembers(ctx.db, key('s1'), ['s1-2'], { now: Date.now(), lease: ctx.scopeLease }) // lost locally; the server will never send it again
    at(61_000)
    await runRound(ctx, [key('s1')]) // stale: reconciles, finds a suspect
    expect((await readStreams(ctx.db, [key('s1')]))[0]).toMatchObject({ suspects: ['s1-2'], suspectsAt: T + 61_000 })
    expect(await ids(ctx.db)).not.toContain('s1-2')
    const digests = transport.digestCalls.length
    at(62_000)
    await runRound(ctx, [key('s1')]) // neither stale nor ripe
    expect(transport.digestCalls.length).toBe(digests)
    at(91_000)
    await runRound(ctx, [key('s1')]) // ripe: confirmed, reset
    expect((await readStreams(ctx.db, [key('s1')]))[0].checkpoint).toBeNull()
    await runRound(ctx, [key('s1')])
    expect(await ids(ctx.db)).toEqual(['s1-0', 's1-1', 's1-2', 's1-3', 's1-4'])
  })

  it('skipped when the transport has no digest', async () => {
    const { transport, seed, make } = setup()
    seed('s1', 3)
    const ctx = await make({ transport: { pull: (req) => transport.pull(req) } })
    at(0)
    await runRound(ctx, [key('s1')])
    expect(await reconcileStream(ctx, key('s1'))).toBe('skipped')
    expect(transport.digestCalls).toEqual([])
    expect((await readStreams(ctx.db, [key('s1')]))[0].lastDigestAt).toBe(T)
  })

  it('skipped, quietly, when the source cannot list ids', async () => {
    const { transport, seed, make } = setup()
    seed('s1', 3)
    const warn = vi.spyOn(console, 'warn')
    const ctx = await make({
      transport: {
        pull: (req) => transport.pull(req),
        digest: () => Promise.reject(new SyncError('not_available', 'cannot list ids')),
      },
      reconcileAfter: 0,
    })
    at(0)
    await runRound(ctx, [key('s1')])
    at(5000)
    await runRound(ctx, [key('s1')])
    expect((await readStreams(ctx.db, [key('s1')]))[0].lastDigestAt).toBe(T + 5000)
    expect(warn).not.toHaveBeenCalled()
    warn.mockRestore()
  })

  it('reconcile finds a stale row with the right id', async () => {
    const { notes, transport, seed, make } = setup()
    seed('s1', 5)
    const ctx = await make()
    await runRound(ctx, [key('s1')])
    const row = () => ctx.db.table('notes').get('s1-3') as Promise<Note & { _n: number }>
    const old = (await row())._n
    // A newer version on the server that no pull has delivered yet (the device holds an older number).
    notes.put({ _id: 's1-3', owner: 'u1', scope: 's1', n: 33 })
    expect(await reconcileStream(ctx, key('s1'))).toBe('suspect')
    expect(transport.digestCalls.map((c) => c.want)).toEqual(['total', 'buckets', { ids: [bucketOf('s1-3')] }])
    expect((await readStreams(ctx.db, [key('s1')]))[0].suspects).toEqual(['s1-3'])
    // Nothing is dropped: the row is in the server's set.
    expect(await ids(ctx.db)).toEqual(['s1-0', 's1-1', 's1-2', 's1-3', 's1-4'])

    expect(await reconcileStream(ctx, key('s1'), 'immediate')).toBe('reset')
    await runRound(ctx, [key('s1')])
    const now = await row()
    expect(now.n).toBe(33)
    expect(now._n).toBeGreaterThan(old)
    expect(await reconcileStream(ctx, key('s1'))).toBe('match')
  })

  it('a row newer than the server read is neither a suspect nor dropped', async () => {
    const { transport, seed, make } = setup()
    seed('s1', 3)
    const ctx = await make()
    await runRound(ctx, [key('s1')])
    const stored = (await ctx.db.table('notes').get('s1-1')) as Note & { _n: number }
    await ctx.db.table('notes').put({ ...stored, _n: stored._n + 100 })
    expect(await reconcileStream(ctx, key('s1'))).toBe('swept')
    expect(transport.digestCalls.map((c) => c.want)).toEqual(['total', 'buckets', { ids: [bucketOf('s1-1')] }])
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(state.suspects).toBeUndefined()
    expect(state.checkpoint).not.toBeNull()
    expect(await ids(ctx.db)).toEqual(['s1-0', 's1-1', 's1-2'])
  })

  it("the digest of a member hashes the server version's number, not a queued local edit's", async () => {
    const { seed, make } = setup()
    seed('s1', 3)
    const ctx = await make()
    await runRound(ctx, [key('s1')])
    // A queued mutation edited the row locally: `_base` holds the server version.
    const stored = (await ctx.db.table('notes').get('s1-1')) as Note & { _n: number }
    await ctx.db.table('_base').put({ collection: 'notes', id: 's1-1', doc: stored })
    await ctx.db.table('notes').put({ ...stored, _n: stored._n + 1, n: 99 })
    expect(await reconcileStream(ctx, key('s1'))).toBe('match')
  })

  it('every digest request carries the stream checkpoint as its consistency token', async () => {
    const { transport, seed, make } = setup()
    seed('s1', 3)
    const ctx = await make()
    await runRound(ctx, [key('s1')])
    await ctx.db.table('notes').delete('s1-1')
    await reconcileStream(ctx, key('s1'))
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(state.checkpoint).not.toBeNull()
    expect(transport.digestCalls.length).toBe(3)
    for (const call of transport.digestCalls) expect(call.token).toEqual(state.checkpoint)
  })
})

describe('reconciliation in createSync', () => {
  const make = (transport: Transport, reconcileAfter: number) =>
    createSync({ name: uniqueName(), collections, transport, engine: mingoEngine(), autoStart: false, reconcileAfter })

  it('auto-reconciles at most one stale stream per round, the stalest first', async () => {
    const { transport, seed } = setup()
    seed('s1', 3)
    seed('s2', 3)
    const sync = make(transport, 1000)
    sync.scopes('notes').set(['s1', 's2'])
    const reconciled: string[][] = []
    for (let i = 0; i < 5; i++) {
      at(i * 2000)
      const before = transport.digestCalls.length
      await sync.pull()
      reconciled.push([...new Set(transport.digestCalls.slice(before).map((c) => `${c.collection}|${c.scope}`))])
    }
    // Round 1 sets the baseline; then one stream per round, the one reconciled longest ago.
    expect(reconciled).toEqual([[], ['notes|s1'], ['notes|s2'], ['tasks|null'], ['notes|s1']])
    await sync.close()
  })

  it('a reset found by auto-reconciliation runs a follow-up round at once', async () => {
    const { transport, hidden, seed } = setup()
    seed('s1', 3)
    hidden.add('s1:s1-2') // the client never receives it
    const sync = createSync({
      name: uniqueName(),
      collections,
      transport,
      engine: mingoEngine(),
      autoStart: false,
      reconcileAfter: 60_000,
      pollInterval: 1e9,
      scopeLease: 2e9,
    })
    sync.scopes('notes').set(['s1'])
    at(0)
    await sync.pull()
    hidden.delete('s1:s1-2') // visible on the server now, but no change event will ever carry it
    at(61_000)
    await sync.pull() // stale: becomes a suspect
    at(91_000)
    sync.start() // ripe: confirmed, reset, and pulled again right away
    await expect
      .poll(async () => (await sync.collections.notes.find().fetchAsync()).map((d) => d._id).sort())
      .toEqual(['s1-0', 's1-1', 's1-2'])
    await sync.close()
  })

  it('does not reconcile a stream that is not stale', async () => {
    const { transport, seed } = setup()
    seed('s1', 3)
    const sync = make(transport, 60_000)
    sync.scopes('notes').set(['s1'])
    at(0)
    await sync.pull()
    at(30_000)
    await sync.pull()
    expect(transport.digestCalls).toEqual([])
    await sync.close()
  })

  it('a failing reconciliation does not fail the round', async () => {
    const { transport, seed } = setup()
    seed('s1', 3)
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const failing: Transport = {
      pull: (req) => transport.pull(req),
      digest: () => Promise.reject(new Error('digest down')),
    }
    const sync = make(failing, 0)
    sync.scopes('notes').set(['s1'])
    at(0)
    await sync.pull()
    at(1000)
    await expect(sync.pull()).resolves.toBeUndefined()
    expect(sync.status.current.error).toBeNull()
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('digest down'))
    expect(await sync.collections.notes.find().fetchAsync()).toHaveLength(3)
    warn.mockRestore()
    await sync.close()
  })

  it('resync() reconciles every pulled active stream of the collection, resetting at once, and then pulls', async () => {
    const { notes, hidden, transport, seed } = setup()
    seed('s1', 3)
    seed('s2', 3)
    seed('s3', 3)
    seed('s4', 1)
    hidden.add('s2:s2-2') // the client never receives it
    const sync = make(transport, Number.MAX_SAFE_INTEGER)
    sync.scopes('notes').set(['s1', 's2', 's3'])
    await sync.pull()
    sync.scopes('notes').set(['s1', 's2', 's4']) // s3 inactive, s4 never pulled
    notes.removeSilently('s1-0')
    hidden.delete('s2:s2-2') // visible on the server now, but no change event will ever carry it
    const start = transport.sequence.length
    const digestStart = transport.digestCalls.length
    await sync.resync('notes')
    const streams = transport.digestCalls.slice(digestStart).map((c) => `${c.collection}|${c.scope}`)
    expect([...new Set(streams)]).toEqual(['notes|s1', 'notes|s2'])
    expect(transport.sequence.slice(start).join(',')).toMatch(/^(digest,)+pull(,pull)*$/)
    const local = (await sync.collections.notes.find().fetchAsync()).map((d) => d._id).sort()
    expect(local).toEqual(['s1-1', 's1-2', 's2-0', 's2-1', 's2-2', 's3-0', 's3-1', 's3-2', 's4-0'])
    await expect(sync.resync('nope' as 'notes')).rejects.toMatchObject({ code: 'unknown_collection' })
    await sync.close()
  })
})
