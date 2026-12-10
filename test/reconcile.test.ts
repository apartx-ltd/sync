import { describe, expect, it, vi } from 'vitest'
import type Dexie from 'dexie'
import { createSync } from '../src/create-sync'
import { openDatabase } from '../src/db'
import { defineCollection } from '../src/define'
import { bucketOf } from '../src/digest'
import { mingoEngine } from '../src/engine-mingo'
import type { StreamKey, Transport } from '../src/protocol'
import { reconcileStream } from '../src/replication/reconcile'
import { runRound, type RoundContext } from '../src/replication/round'
import { dropMembers, readStreams } from '../src/replication/store'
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

function setup() {
  const notes = memorySource<Ctx, Note>({
    visible: (ctx, scope, doc) => doc.owner === ctx.user && doc.scope === scope,
  })
  const tasks = memorySource<Ctx, Note>({ visible: (ctx, _scope, doc) => doc.owner === ctx.user })
  const server = createSyncServer<Ctx>({ identify: (ctx) => ctx.user, sources: { notes, tasks } })
  const transport = inProcessTransport(server, { user: 'u1' })
  const seed = (scope: string, count: number) => {
    for (let i = 0; i < count; i++) notes.put({ _id: `${scope}-${i}`, owner: 'u1', scope, n: i })
  }
  const make = async (t: Transport = transport) => {
    const db = await openDatabase(uniqueName(), defs)
    const ctx: RoundContext = { db, defs, transport: t, clientId: 'c1', limit: 100, maxStreamsPerRequest: 100, isClosed: () => false }
    return ctx
  }
  return { notes, transport, seed, make }
}

describe('reconcileStream', () => {
  it('match: one digest call, nothing changes', async () => {
    const { transport, seed, make } = setup()
    seed('s1', 20)
    const ctx = await make()
    await runRound(ctx, [key('s1')])
    const before = await ids(ctx.db)
    expect(await reconcileStream(ctx, key('s1'))).toBe('match')
    expect(transport.digestCalls).toEqual([{ collection: 'notes', scope: 's1', want: 'total' }])
    expect(await ids(ctx.db)).toEqual(before)
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(state.lastDigestAt).not.toBeNull()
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
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(state.lastDigestAt).not.toBeNull()
    expect(state.checkpoint).not.toBeNull()
  })

  it('reset: a doc missing locally marks the stream for a full re-pull, and the next pull restores it', async () => {
    const { seed, make } = setup()
    seed('s1', 5)
    const ctx = await make()
    await runRound(ctx, [key('s1')])
    await dropMembers(ctx.db, key('s1'), ['s1-2'])
    expect(await ids(ctx.db)).not.toContain('s1-2')
    expect(await reconcileStream(ctx, key('s1'))).toBe('reset')
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(state.checkpoint).toBeNull()
    await runRound(ctx, [key('s1')])
    expect(await ids(ctx.db)).toEqual(['s1-0', 's1-1', 's1-2', 's1-3', 's1-4'])
    expect(await reconcileStream(ctx, key('s1'))).toBe('match')
  })

  it('skipped when the transport has no digest', async () => {
    const { transport, seed, make } = setup()
    seed('s1', 3)
    const ctx = await make({ pull: (req) => transport.pull(req) })
    await runRound(ctx, [key('s1')])
    expect(await reconcileStream(ctx, key('s1'))).toBe('skipped')
    expect(transport.digestCalls).toEqual([])
    const [state] = await readStreams(ctx.db, [key('s1')])
    expect(state.lastDigestAt).toBeNull()
  })
})

describe('reconciliation in createSync', () => {
  const make = (transport: Transport, reconcileAfter: number) =>
    createSync({ name: uniqueName(), collections, transport, engine: mingoEngine(), autoStart: false, reconcileAfter })

  it('auto-reconciles at most one stale stream per round', async () => {
    const { transport, seed } = setup()
    seed('s1', 3)
    seed('s2', 3)
    const sync = make(transport, 0)
    sync.scopes('notes').set(['s1', 's2'])
    const reconciled: string[][] = []
    for (let i = 0; i < 4; i++) {
      const before = transport.digestCalls.length
      await sync.pull()
      reconciled.push([...new Set(transport.digestCalls.slice(before).map((c) => `${c.collection}|${c.scope}`))])
    }
    // Every round reconciles exactly one stream, the stalest first (never-reconciled streams win).
    expect(reconciled).toEqual([['notes|s1'], ['notes|s2'], ['tasks|null'], ['notes|s1']])
    await sync.close()
  })

  it('does not reconcile a stream that is not stale', async () => {
    const { transport, seed } = setup()
    seed('s1', 3)
    const sync = make(transport, 60_000)
    sync.scopes('notes').set(['s1'])
    await sync.pull()
    await sync.pull()
    await sync.pull()
    // One digest per stream on its first round (never reconciled), none afterwards.
    expect(transport.digestCalls.filter((c) => c.collection === 'notes').length).toBe(1)
    expect(transport.digestCalls.filter((c) => c.collection === 'tasks').length).toBe(1)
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
    await expect(sync.pull()).resolves.toBeUndefined()
    expect(sync.status.current.error).toBeNull()
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('digest down'))
    expect(await sync.collections.notes.find().fetchAsync()).toHaveLength(3)
    warn.mockRestore()
    await sync.close()
  })

  it('resync() reconciles every active stream of the collection and then pulls', async () => {
    const { notes, transport, seed } = setup()
    seed('s1', 3)
    seed('s2', 3)
    seed('s3', 3)
    const sync = make(transport, Number.MAX_SAFE_INTEGER)
    sync.scopes('notes').set(['s1', 's2', 's3'])
    await sync.pull()
    sync.scopes('notes').set(['s1', 's2'])
    notes.removeSilently('s1-0')
    notes.removeSilently('s2-1')
    notes.put({ _id: 's2-new', owner: 'u1', scope: 's2', n: 9 })
    const digestsBefore = transport.digestCalls.length
    const pullsBefore = transport.calls.length
    await sync.resync('notes')
    const digests = transport.digestCalls.slice(digestsBefore)
    expect([...new Set(digests.map((c) => `${c.collection}|${c.scope}`))].sort()).toEqual(['notes|s1', 'notes|s2'])
    expect(transport.calls.length).toBeGreaterThan(pullsBefore)
    const local = (await sync.collections.notes.find().fetchAsync()).map((d) => d._id).sort()
    expect(local).toEqual(['s1-1', 's1-2', 's2-0', 's2-2', 's2-new', 's3-0', 's3-1', 's3-2'])
    await expect(sync.resync('nope' as 'notes')).rejects.toMatchObject({ code: 'unknown_collection' })
    await sync.close()
  })
})
