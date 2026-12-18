import { afterEach, describe, expect, it, vi } from 'vitest'
import Dexie, { liveQuery } from 'dexie'
import { defineCollection, defineMutation, type CollectionDef, type MutationDef } from '../src/define'
import { openDatabase } from '../src/db'
import { mingoEngine } from '../src/engine-mingo'
import type { PullRequest, PullResponse, StreamKey, StreamResponse } from '../src/protocol'
import { applyResponse, claimStreams, dropMembers, readStreams, sweepLapsed } from '../src/replication/store'
import { runRound, type RoundContext } from '../src/replication/round'
import { localApplier } from '../src/write/applier'
import { enqueue, hasWrites, rebase, type WriteDeps } from '../src/write/overlay'

let counter = 0
const dbName = () => `rebase-test-${++counter}-${Math.random().toString(36).slice(2)}`
const defs = [defineCollection({ name: 'notes', scope: true })]

const mutations: Record<string, MutationDef<any>> = {
  rename: defineMutation<{ id: string; title: string }>({
    name: 'rename',
    async apply(tx, args) {
      await tx.notes.updateAsync(args.id, { $set: { title: args.title } })
    },
  }),
  add: defineMutation<{ id: string; title: string }>({
    name: 'add',
    async apply(tx, args) {
      await tx.notes.insertAsync({ _id: args.id, title: args.title })
    },
  }),
  drop: defineMutation<{ id: string }>({
    name: 'drop',
    async apply(tx, args) {
      await tx.notes.removeAsync(args.id)
    },
  }),
  bump: defineMutation<{ id: string }>({
    name: 'bump',
    async apply(tx, args) {
      await tx.notes.updateAsync(args.id, { $inc: { n: 1 } })
    },
  }),
  strict: defineMutation<{ id: string }>({
    name: 'strict',
    async apply(tx, args) {
      if (!(await tx.notes.findOneAsync(args.id))) throw new Error(`no ${args.id}`)
      await tx.notes.updateAsync(args.id, { $set: { strict: true } })
    },
  }),
}

const s1: StreamKey = { collection: 'notes', scope: 's1' }
const s2: StreamKey = { collection: 'notes', scope: 's2' }
const T = Date.UTC(2026, 0, 1)
const LEASE = 60_000
const clock = { now: T, lease: LEASE, tabId: 'mine' }
const later = { now: T + LEASE, lease: LEASE, tabId: 'mine' }
const doc = (_id: string, extra: Record<string, unknown> = {}) => ({ id: _id, doc: { _id, ...extra } })
const gone = (id: string) => ({ id, deleted: true as const })
const resp = (changes: StreamResponse['changes'], extra: Partial<StreamResponse> = {}): StreamResponse => ({
  changes,
  checkpoint: 'cp',
  hasMore: false,
  ...extra,
})

function depsFor(db: Dexie, d: CollectionDef[] = defs, m = mutations): WriteDeps {
  return { db, defs: d, applier: localApplier(m, d, mingoEngine()), now: () => 1 }
}

async function setup(name = dbName(), d: CollectionDef[] = defs): Promise<WriteDeps> {
  return depsFor(await openDatabase(name, d), d)
}

/** Applies server docs to stream s1 (and any other) as a plain page. */
const serve = (deps: WriteDeps, changes: StreamResponse['changes'], key = s1, extra: Partial<StreamResponse> = {}) =>
  applyResponse(deps.db, [{ key, gen: 0, response: resp(changes, extra) }], defs, clock, deps)

const notes = async (db: Dexie) => (await db.table('notes').toArray()).sort((a, b) => (a._id < b._id ? -1 : 1))
const queued = async (db: Dexie) => (await db.table('_outbox').toArray()).map((r) => r.seq)
const markSent = (db: Dexie, seq: number) => db.table('_outbox').update(seq, { sent: true })
const replayWarnings = (spy: ReturnType<typeof vi.spyOn>) =>
  spy.mock.calls.filter((c: unknown[]) => String(c[0]).includes('could not be applied locally'))

afterEach(() => vi.restoreAllMocks())

describe('rebase over server writes', () => {
  it('a server change to another field keeps the unsent rename; _base holds the server version', async () => {
    const deps = await setup()
    await serve(deps, [doc('a', { title: 'old', n: 1 })])
    await enqueue(deps, 'rename', { id: 'a', title: 'new' })
    await serve(deps, [doc('a', { title: 'old', n: 2 })])
    expect(await notes(deps.db)).toEqual([{ _id: 'a', title: 'new', n: 2 }])
    expect(await deps.db.table('_base').toArray()).toEqual([
      { collection: 'notes', id: 'a', doc: { _id: 'a', title: 'old', n: 2 } },
    ])
    deps.db.close()
  })

  it('a server delete under an unsent strict mutation: the doc goes, the other rename stays, one warning', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const deps = await setup()
    await serve(deps, [doc('a', { title: 'A' }), doc('b', { title: 'B' })])
    await enqueue(deps, 'strict', { id: 'a' })
    await enqueue(deps, 'rename', { id: 'b', title: 'B2' })
    await serve(deps, [gone('a')])
    expect(await notes(deps.db)).toEqual([{ _id: 'b', title: 'B2' }])
    expect(await queued(deps.db)).toEqual([1, 2])
    await rebase(deps)
    expect(await notes(deps.db)).toEqual([{ _id: 'b', title: 'B2' }])
    expect(replayWarnings(warn)).toEqual([['@apartx/sync: mutation strict #1 could not be applied locally: no a']])
    deps.db.close()
  })

  it('a sent insert whose doc a stream already delivered replays without a warning', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const deps = await setup()
    await enqueue(deps, 'add', { id: 'x', title: 'X' })
    await markSent(deps.db, 1)
    await applyResponse(deps.db, [{ key: s1, gen: 0, response: resp([doc('x', { title: 'X' })]) }], defs, { ...clock, ackedThrough: 1 }, deps)
    expect(await notes(deps.db)).toEqual([{ _id: 'x', title: 'X' }])
    expect(await queued(deps.db)).toEqual([1])
    expect(warn).not.toHaveBeenCalled()
    deps.db.close()
  })

  it('a stream reset keeps a locally created doc the server has not seen yet', async () => {
    const deps = await setup()
    await serve(deps, [doc('b', { title: 'B' })])
    await enqueue(deps, 'add', { id: 'x', title: 'X' })
    await serve(deps, [doc('b', { title: 'B' })], s1, { reset: true })
    expect(await notes(deps.db)).toEqual([
      { _id: 'b', title: 'B' },
      { _id: 'x', title: 'X' },
    ])
    expect(await deps.db.table('_base').toArray()).toEqual([{ collection: 'notes', id: 'x', doc: null }])
    deps.db.close()
  })

  it('dropMembers removes a doc under an unsent rename; its _base row goes too', async () => {
    const deps = await setup()
    await serve(deps, [doc('a', { title: 'A' })])
    await enqueue(deps, 'rename', { id: 'a', title: 'A2' })
    await dropMembers(deps.db, s1, ['a'], clock, deps)
    expect(await notes(deps.db)).toEqual([])
    expect(await deps.db.table('_base').count()).toBe(0)
    expect(await queued(deps.db)).toEqual([1])
    deps.db.close()
  })

  it('sweepLapsed evicts a doc under an unsent rename; its _base row goes too', async () => {
    const deps = await setup()
    await claimStreams(deps.db, [s2], 'other', clock)
    await applyResponse(
      deps.db,
      [
        { key: s1, gen: 0, response: resp([doc('a', { title: 'A' })]) },
        { key: s2, gen: 0, response: resp([doc('a', { title: 'A' })]) },
      ],
      defs,
      clock,
      deps,
    )
    await enqueue(deps, 'rename', { id: 'a', title: 'A2' })
    // s2 is live in another tab: dropping a from s1 only puts the s2 membership in doubt.
    await serve(deps, [gone('a')])
    expect(await notes(deps.db)).toEqual([{ _id: 'a', title: 'A2' }])
    await sweepLapsed(deps.db, later, deps)
    expect(await notes(deps.db)).toEqual([])
    expect(await deps.db.table('_base').count()).toBe(0)
    deps.db.close()
  })

  it('a liveQuery on the collection fires once for a page applied with a rebase', async () => {
    const deps = await setup()
    await serve(deps, [doc('a', { title: 'old', n: 1 })])
    await enqueue(deps, 'rename', { id: 'a', title: 'new' })
    const seen: unknown[] = []
    const sub = liveQuery(() => deps.db.table('notes').toArray()).subscribe((v) => seen.push(v))
    await vi.waitFor(() => expect(seen).toHaveLength(1))
    await serve(deps, [doc('a', { title: 'old', n: 2 })])
    await new Promise((r) => setTimeout(r, 50))
    sub.unsubscribe()
    expect(seen).toEqual([[{ _id: 'a', title: 'new', n: 1 }], [{ _id: 'a', title: 'new', n: 2 }]])
    deps.db.close()
  })

  it('two tabs: an enqueue in one between the other reading its stream and applying the page', async () => {
    const name = dbName()
    const tabA = await setup(name)
    const tabB = await setup(name)
    await serve(tabB, [doc('a', { title: 'old', n: 1 })])
    const [state] = await readStreams(tabB.db, [s1])
    await enqueue(tabA, 'rename', { id: 'a', title: 'new' })
    await applyResponse(tabB.db, [{ key: s1, gen: state.gen, response: resp([doc('a', { title: 'old', n: 2 })]) }], defs, clock, tabB)
    expect(await notes(tabA.db)).toEqual([{ _id: 'a', title: 'new', n: 2 }])
    tabA.db.close()
    tabB.db.close()
  })

  it('a collection version change keeps the queue; rebase brings back a locally created doc', async () => {
    const name = dbName()
    const first = await setup(name)
    await enqueue(first, 'add', { id: 'x', title: 'X' })
    first.db.close()
    const bumped = [defineCollection({ name: 'notes', scope: true, version: 2 })]
    const second = await setup(name, bumped)
    expect(await second.db.table('notes').count()).toBe(0)
    expect(await queued(second.db)).toEqual([1])
    await rebase(second)
    expect(await notes(second.db)).toEqual([{ _id: 'x', title: 'X' }])
    expect(await second.db.table('_base').toArray()).toEqual([{ collection: 'notes', id: 'x', doc: null }])
    second.db.close()
  })

  it('an instance without writes opens the page transaction on its own tables only', async () => {
    const db = await openDatabase(dbName(), defs)
    // As createSync: an instance without writes passes no write deps.
    const plain = hasWrites({ defs, mutations: {} }) ? depsFor(db, defs, {}) : undefined
    const table = db.table('notes')
    const bulkPut = table.bulkPut.bind(table)
    let scope: string[] | undefined
    vi.spyOn(table, 'bulkPut').mockImplementation(((...args: Parameters<typeof bulkPut>) => {
      scope = [...(Dexie.currentTransaction?.storeNames ?? [])].sort()
      return bulkPut(...args)
    }) as typeof bulkPut)
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('a')]) }], defs, clock, plain)
    expect(scope).toEqual(['_members', '_streams', 'notes'])
    await applyResponse(db, [{ key: s1, gen: 0, response: resp([doc('b')]) }], defs, clock, depsFor(db))
    expect(scope).toEqual(db.tables.map((t) => t.name).sort())
    db.close()
  })
})

describe('rebase in a round', () => {
  /** A round over s1 (and s2) whose pages come from `pages`; `seen` runs before each pull. */
  async function round(
    deps: WriteDeps,
    pages: PullResponse[],
    keys: StreamKey[] = [s1],
    seen?: (req: Omit<PullRequest, 'v' | 'app'>) => Promise<void>,
  ) {
    const ctx: RoundContext = {
      db: deps.db,
      defs,
      transport: {
        async pull(req) {
          await seen?.(req)
          const page = pages.shift()
          if (!page) throw new Error('no more pages')
          return page
        },
      },
      clientId: 'c1',
      tabId: 'mine',
      now: () => T,
      scopeLease: LEASE,
      limit: 10,
      maxStreamsPerRequest: 10,
      isClosed: () => false,
      write: deps,
    }
    return runRound(ctx, keys)
  }

  it('an acked sent mutation stays queued while the stream has more, and goes once the round drained', async () => {
    const deps = await setup()
    await serve(deps, [doc('a', { title: 'old' })])
    await enqueue(deps, 'rename', { id: 'a', title: 'new' })
    await markSent(deps.db, 1)
    let midway: { queue: number[]; notes: unknown[] } | undefined
    await round(
      deps,
      [
        { ackedThrough: 1, streams: [resp([], { checkpoint: 1, hasMore: true })] },
        { ackedThrough: 1, streams: [resp([doc('a', { title: 'new', n: 1 })], { checkpoint: 2 })] },
      ],
      [s1],
      async (req) => {
        if (req.streams[0].checkpoint === 1) midway = { queue: await queued(deps.db), notes: await notes(deps.db) }
      },
    )
    expect(midway).toEqual({ queue: [1], notes: [{ _id: 'a', title: 'new' }] })
    expect(await queued(deps.db)).toEqual([])
    expect(await deps.db.table('_base').count()).toBe(0)
    expect(await notes(deps.db)).toEqual([{ _id: 'a', title: 'new', n: 1 }])
    deps.db.close()
  })

  it('ackedThrough never drops an unsent mutation', async () => {
    const deps = await setup()
    await serve(deps, [doc('a', { title: 'old' })])
    await enqueue(deps, 'rename', { id: 'a', title: 'new' })
    await round(deps, [{ ackedThrough: 5, streams: [resp([])] }])
    expect(await queued(deps.db)).toEqual([1])
    expect(await notes(deps.db)).toEqual([{ _id: 'a', title: 'new' }])
    deps.db.close()
  })

  it('a live stream that errors keeps an acked mutation queued until a round drains it', async () => {
    const deps = await setup()
    await serve(deps, [doc('a', { title: 'old' })])
    await enqueue(deps, 'rename', { id: 'a', title: 'new' })
    await markSent(deps.db, 1)
    const failed = resp([], { checkpoint: null, error: { code: 'invalid_scope', message: 'bad' } })
    // s1 drains past the ack, so it redelivers a with the rename (a real server would).
    const result = await round(deps, [{ ackedThrough: 1, streams: [failed, resp([doc('a', { title: 'new' })])] }], [s2, s1])
    expect(result.errors).toHaveLength(1)
    expect(await queued(deps.db)).toEqual([1])
    expect(await notes(deps.db)).toEqual([{ _id: 'a', title: 'new' }])
    await round(deps, [{ ackedThrough: 1, streams: [resp([]), resp([doc('a', { title: 'new' })])] }], [s2, s1])
    expect(await queued(deps.db)).toEqual([])
    expect(await deps.db.table('_base').count()).toBe(0)
    expect(await notes(deps.db)).toEqual([{ _id: 'a', title: 'new' }])
    deps.db.close()
  })

  it("another tab's live stream not drained since the ack keeps the mutation queued and its doc edited", async () => {
    const deps = await setup()
    await claimStreams(deps.db, [s2], 'other', clock)
    await applyResponse(deps.db, [{ key: s2, gen: 0, response: resp([doc('b', { title: 'old' })]) }], defs, { ...clock, ackedThrough: 0 }, deps)
    await serve(deps, [doc('a', { title: 'A' })])
    await enqueue(deps, 'rename', { id: 'b', title: 'new' })
    await markSent(deps.db, 1)
    await round(deps, [{ ackedThrough: 1, streams: [resp([])] }], [s1])
    expect(await queued(deps.db)).toEqual([1])
    expect(await notes(deps.db)).toEqual([
      { _id: 'a', title: 'A' },
      { _id: 'b', title: 'new' },
    ])
    await round(deps, [{ ackedThrough: 1, streams: [resp([doc('b', { title: 'new', n: 1 })])] }], [s2])
    expect(await queued(deps.db)).toEqual([])
    expect(await notes(deps.db)).toEqual([
      { _id: 'a', title: 'A' },
      { _id: 'b', title: 'new', n: 1 },
    ])
    deps.db.close()
  })

  /** Doc a (n = 1, plus `extra`) in s1 and in s2, which another tab keeps live and has not drained since the ack. */
  async function sharedDoc(deps: WriteDeps, extra: Record<string, unknown> = {}): Promise<void> {
    await claimStreams(deps.db, [s2], 'other', clock)
    await applyResponse(
      deps.db,
      [
        { key: s1, gen: 0, response: resp([doc('a', { ...extra, n: 1 })]) },
        { key: s2, gen: 0, response: resp([doc('a', { ...extra, n: 1 })]) },
      ],
      defs,
      { ...clock, ackedThrough: 0 },
      deps,
    )
  }

  it('a sent bump is not replayed onto a doc a drained stream already delivered with it', async () => {
    const deps = await setup()
    await sharedDoc(deps)
    await enqueue(deps, 'bump', { id: 'a' })
    await markSent(deps.db, 1)
    await round(deps, [{ ackedThrough: 1, streams: [resp([doc('a', { n: 2 })])] }], [s1])
    expect(await notes(deps.db)).toEqual([{ _id: 'a', n: 2 }])
    expect(await queued(deps.db)).toEqual([1])
    await round(deps, [{ ackedThrough: 1, streams: [resp([])] }], [s2])
    expect(await queued(deps.db)).toEqual([])
    expect(await notes(deps.db)).toEqual([{ _id: 'a', n: 2 }])
    deps.db.close()
  })

  it("a doc leaving the stream that delivered it keeps that delivery's ack: a sent bump is not replayed again", async () => {
    const deps = await setup()
    await sharedDoc(deps, { _n: 1 })
    await enqueue(deps, 'bump', { id: 'a' })
    await markSent(deps.db, 1)
    await round(deps, [{ ackedThrough: 1, streams: [resp([doc('a', { _n: 2, n: 2 })])] }], [s1])
    expect(await notes(deps.db)).toEqual([{ _id: 'a', _n: 2, n: 2 }])
    // a leaves s1; s2 (live, not drained) still holds the version s1 delivered
    await round(deps, [{ ackedThrough: 1, streams: [resp([gone('a')])] }], [s1])
    expect(await notes(deps.db)).toEqual([{ _id: 'a', _n: 2, n: 2 }])
    expect(await queued(deps.db)).toEqual([1])
    deps.db.close()
  })

  it("a late page with an older version and a lower ack does not lower the membership's ack: a sent bump is not replayed again", async () => {
    const deps = await setup()
    await sharedDoc(deps, { _n: 1 })
    await enqueue(deps, 'bump', { id: 'a' })
    await markSent(deps.db, 1)
    // a page of s1 with more to come: s1 is not drained, only the membership's ack proves the bump is in
    await applyResponse(deps.db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 2, n: 2 })], { hasMore: true }) }], defs, { ...clock, ackedThrough: 1 }, deps)
    expect(await notes(deps.db)).toEqual([{ _id: 'a', _n: 2, n: 2 }])
    // another tab's page of s1, read before the bump, applies late: its version is refused as older
    await applyResponse(deps.db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 1, n: 1 })], { hasMore: true }) }], defs, { ...clock, ackedThrough: 0 }, deps)
    expect(await notes(deps.db)).toEqual([{ _id: 'a', _n: 2, n: 2 }])
    expect(await queued(deps.db)).toEqual([1])
    deps.db.close()
  })

  it('a late page with the same version and a lower ack keeps the higher ack', async () => {
    const deps = await setup()
    await sharedDoc(deps, { _n: 1 })
    await enqueue(deps, 'bump', { id: 'a' })
    await markSent(deps.db, 1)
    await applyResponse(deps.db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 2, n: 2 })], { hasMore: true }) }], defs, { ...clock, ackedThrough: 1 }, deps)
    await applyResponse(deps.db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 2, n: 2 })], { hasMore: true }) }], defs, { ...clock, ackedThrough: 0 }, deps)
    expect(await notes(deps.db)).toEqual([{ _id: 'a', _n: 2, n: 2 }])
    deps.db.close()
  })

  it('a newer version on a page with a lower ack keeps the higher ack: the newer number holds the older version', async () => {
    const deps = await setup()
    await sharedDoc(deps, { _n: 1 })
    await enqueue(deps, 'bump', { id: 'a' })
    await markSent(deps.db, 1)
    await applyResponse(deps.db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 2, n: 2 })], { hasMore: true }) }], defs, { ...clock, ackedThrough: 1 }, deps)
    await applyResponse(deps.db, [{ key: s1, gen: 0, response: resp([doc('a', { _n: 3, n: 2, title: 'x' })], { hasMore: true }) }], defs, { ...clock, ackedThrough: 0 }, deps)
    expect(await notes(deps.db)).toEqual([{ _id: 'a', _n: 3, n: 2, title: 'x' }])
    deps.db.close()
  })

  it('an unsent bump after a confirmed one is replayed once: n + 1 over the server, never n + 2', async () => {
    const deps = await setup()
    await sharedDoc(deps)
    await enqueue(deps, 'bump', { id: 'a' })
    await markSent(deps.db, 1)
    await enqueue(deps, 'bump', { id: 'a' })
    expect(await notes(deps.db)).toEqual([{ _id: 'a', n: 3 }])
    await round(deps, [{ ackedThrough: 1, streams: [resp([doc('a', { n: 2 })])] }], [s1])
    expect(await notes(deps.db)).toEqual([{ _id: 'a', n: 3 }])
    expect(await queued(deps.db)).toEqual([1, 2])
    await round(deps, [{ ackedThrough: 1, streams: [resp([])] }], [s2])
    expect(await notes(deps.db)).toEqual([{ _id: 'a', n: 3 }])
    expect(await queued(deps.db)).toEqual([2])
    deps.db.close()
  })

  it('a confirmed local insert no stream delivered stays shown until every live stream drained', async () => {
    const deps = await setup()
    await claimStreams(deps.db, [s2], 'other', clock)
    await applyResponse(deps.db, [{ key: s2, gen: 0, response: resp([]) }], defs, { ...clock, ackedThrough: 0 }, deps)
    await enqueue(deps, 'add', { id: 'x', title: 'X' })
    await markSent(deps.db, 1)
    await round(deps, [{ ackedThrough: 1, streams: [resp([])] }], [s1])
    expect(await notes(deps.db)).toEqual([{ _id: 'x', title: 'X' }])
    expect(await queued(deps.db)).toEqual([1])
    await round(deps, [{ ackedThrough: 1, streams: [resp([])] }], [s2])
    expect(await queued(deps.db)).toEqual([])
    expect(await notes(deps.db)).toEqual([])
    deps.db.close()
  })

  it('a reset in a response keeps the stream acked', async () => {
    const deps = await setup()
    await applyResponse(deps.db, [{ key: s1, gen: 0, response: resp([]) }], defs, { ...clock, ackedThrough: 3 }, deps)
    expect((await readStreams(deps.db, [s1]))[0].acked).toBe(3)
    await applyResponse(deps.db, [{ key: s1, gen: 0, response: resp([], { reset: true, hasMore: true }) }], defs, clock, deps)
    expect((await readStreams(deps.db, [s1]))[0].acked).toBe(3)
    deps.db.close()
  })

  it('a lapsed stream with an old acked does not keep the mutation queued', async () => {
    const deps = await setup()
    await claimStreams(deps.db, [s2], 'other', { now: T - LEASE, lease: LEASE })
    await applyResponse(deps.db, [{ key: s2, gen: 0, response: resp([doc('b', { title: 'B' })]) }], defs, { ...clock, ackedThrough: 0 }, deps)
    expect((await readStreams(deps.db, [s2]))[0].acked).toBe(0)
    await serve(deps, [doc('a', { title: 'old' })])
    await enqueue(deps, 'rename', { id: 'a', title: 'new' })
    await markSent(deps.db, 1)
    await round(deps, [{ ackedThrough: 1, streams: [resp([doc('a', { title: 'new' })])] }], [s1])
    expect(await queued(deps.db)).toEqual([])
    expect((await readStreams(deps.db, [s1]))[0].acked).toBe(1)
    deps.db.close()
  })

  it('a round that stops with more: true does not drop acked mutations', async () => {
    const deps = await setup()
    await enqueue(deps, 'add', { id: 'x', title: 'X' })
    await markSent(deps.db, 1)
    let n = 0
    const pages = new Proxy([] as PullResponse[], {
      get(target, prop) {
        if (prop === 'shift') return () => ({ ackedThrough: 1, streams: [resp([], { checkpoint: ++n, hasMore: true })] })
        return Reflect.get(target, prop)
      },
    })
    const result = await round(deps, pages)
    expect(result.more).toBe(true)
    expect(await queued(deps.db)).toEqual([1])
    expect(await notes(deps.db)).toEqual([{ _id: 'x', title: 'X' }])
    deps.db.close()
  }, 60_000)
})
