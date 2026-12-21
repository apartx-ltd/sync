import { afterEach, describe, expect, it, vi } from 'vitest'
import { coreDatabase, createCore, type Core, type CoreConfig, type CoreEvents } from '../src/core'
import { crudMutations } from '../src/crud'
import { defineCollection, defineMutation } from '../src/define'
import { mingoEngine } from '../src/engine-mingo'
import { SyncError } from '../src/protocol'
import { createSyncServer, memoryJournal } from '../src/server/index'
import { memorySource } from '../src/server/memory-source'
import type { StatusValue } from '../src/status'
import { localApplier } from '../src/write/applier'
import { inProcessTransport } from './support/in-process-transport'

type Note = { _id: string; owner: string; scope: string; title: string }
type Ctx = { user: string }

let counter = 0
const uniqueName = () => `core-${++counter}-${Math.random().toString(36).slice(2)}`

const notes = defineCollection<Note>({ name: 'notes', scope: true, writes: 'crud', indexes: [{ title: 1 }] })
const pay = defineMutation<{ amount: number }, { paid: number }>({ name: 'notes/pay', online: true })

const METHODS = [
  'ready',
  'mutate',
  'mutateOnline',
  'push',
  'pull',
  'resync',
  'setScopes',
  'discardRejected',
  'retryRejected',
  'kick',
  'start',
  'stop',
  'close',
] as const satisfies readonly (keyof Core)[]

/** The core as a port would see it: every argument and every answer goes through `structuredClone`. */
function cloned(core: Core): Core {
  const out = {} as Record<string, (...args: unknown[]) => unknown>
  for (const key of METHODS) {
    out[key] = (...args: unknown[]) => {
      const answer = (core[key] as (...a: unknown[]) => unknown)(...structuredClone(args))
      return answer instanceof Promise ? answer.then((value) => structuredClone(value)) : structuredClone(answer)
    }
  }
  return out as unknown as Core
}

function setup(serverOptions: { minApp?(app: string | undefined): boolean } = {}) {
  const source = memorySource<Ctx, Note>({ visible: (ctx, scope, doc) => doc.owner === ctx.user && doc.scope === scope })
  const server = createSyncServer<Ctx>({
    identify: (ctx) => ctx.user,
    sources: { notes: source },
    journal: memoryJournal(),
    onError: () => {},
    ...serverOptions,
    mutations: {
      async 'notes/insert'(_ctx, args) {
        source.put((args as { doc: Note }).doc)
      },
      async 'notes/pay'(_ctx, args) {
        return { paid: (args as { amount: number }).amount }
      },
    },
  })
  const transport = inProcessTransport(server, { user: 'u1' })
  const defs = [notes]
  const byName = { ...crudMutations(defs), [pay.name]: pay }
  const patches: Partial<StatusValue>[] = []
  const events: CoreEvents = {
    status: (patch) => patches.push(structuredClone(patch)),
    stale: () => {},
  }
  const config: CoreConfig = structuredClone({
    name: uniqueName(),
    defs: [{ name: 'notes', scope: true, writes: 'crud', indexes: [{ title: 1 }] }],
    writes: true,
    pollInterval: 60_000,
    pullLimit: 200,
    maxStreamsPerRequest: 100,
    reconcileAfter: 86_400_000,
    requestTimeout: 60_000,
    scopeLease: 900_000,
    pushAttempts: 5,
    autoStart: false,
  } satisfies CoreConfig)
  const make = (app?: string) => {
    const core = createCore(app === undefined ? config : { ...config, app }, { transport, applier: localApplier(byName, defs, mingoEngine()), now: Date.now }, events)
    return { core, api: cloned(core), db: () => coreDatabase(core)! }
  }
  return { source, transport, patches, make }
}

let open: Core[] = []
afterEach(async () => {
  for (const core of open) await core.close()
  open = []
  vi.unstubAllGlobals()
})

describe('createCore', () => {
  it('the client stops rounds and pushes, keeps the outbox, reports status upgrade', async () => {
    const { make, patches, transport } = setup({ minApp: (app) => app === '2.0.0' })
    const { core, api, db } = make('1.0.0')
    open.push(core)
    await api.ready()
    const doc = (n: number) => ({ _id: `n${n}`, owner: 'u1', scope: 's1', title: `t${n}` })
    await api.mutate('notes/insert', { doc: doc(1) })
    await expect(api.pull()).rejects.toMatchObject({ code: 'upgrade_required' })
    expect(patches.at(-1)).toMatchObject({ syncing: false, upgrade: true, error: { code: 'upgrade_required' } })
    // Only the first push went out: no row was counted a failed attempt or rejected, and no round was run.
    expect(transport.sequence).toEqual(['push'])
    expect(transport.pushCalls[0]).toMatchObject({ v: 2, app: '1.0.0' })

    await expect(api.pull()).rejects.toMatchObject({ code: 'upgrade_required' })
    await expect(api.push()).rejects.toMatchObject({ code: 'upgrade_required' })
    await expect(api.mutateOnline('notes/pay', { amount: 1 })).rejects.toMatchObject({ code: 'upgrade_required' })
    // Writing goes on into the queue; the scheduler stays stopped even when told to start or to run.
    await api.mutate('notes/insert', { doc: doc(2) })
    api.start()
    api.kick(true)
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(transport.sequence).toEqual(['push'])
    const rows = await (await db()).table('_outbox').toArray()
    expect(rows.map((r) => [r.seq, r.name, r.sent, r.attempts])).toEqual([
      [1, 'notes/insert', undefined, undefined],
      [2, 'notes/insert', undefined, undefined],
    ])
    expect(await (await db()).table('_rejected').count()).toBe(0)
  })

  it('a pull the server turns away stops the rounds and says so in the status', async () => {
    const { make, patches, transport } = setup({ minApp: () => false })
    const { core, api } = make()
    open.push(core)
    await api.ready()
    await api.setScopes('notes', ['s1'])
    await expect(api.pull()).rejects.toMatchObject({ code: 'upgrade_required' })
    expect(patches.some((p) => p.upgrade === true)).toBe(true)
    expect(transport.sequence).toEqual(['pull'])
    await expect(api.pull()).rejects.toMatchObject({ code: 'upgrade_required' })
    expect(transport.sequence).toEqual(['pull'])
  })

  it('mutate queues the mutation, applies it locally and answers with seq and applied', async () => {
    const { make } = setup()
    const { core, api, db } = make()
    open.push(core)
    await api.ready()
    const doc = { _id: 'n1', owner: 'u1', scope: 's1', title: 'hello' }
    const answer = await api.mutate('notes/insert', { doc })
    expect(answer).toEqual({ seq: 1, applied: 'n1' })
    const database = await db()
    expect(await database.table('_outbox').toArray()).toMatchObject([{ seq: 1, name: 'notes/insert', args: { doc } }])
    expect(await database.table('notes').get('n1')).toEqual(doc)
  })

  it('mutateOnline rejects with offline when offline at call time', async () => {
    vi.stubGlobal('navigator', { onLine: false })
    const { make } = setup()
    const { core, api, db } = make()
    open.push(core)
    await api.ready()
    const error = await api.mutateOnline('notes/pay', { amount: 5 }).catch((e: unknown) => e)
    expect(error).toBeInstanceOf(SyncError)
    expect(error).toMatchObject({ code: 'offline' })
    expect(await (await db()).table('_outbox').count()).toBe(0)
  })

  it('mutateOnline sends the queue and answers with the raw outcome', async () => {
    const { make } = setup()
    const { core, api, db } = make()
    open.push(core)
    await api.ready()
    expect(await api.mutateOnline('notes/pay', { amount: 5 })).toEqual({ seq: 1, outcome: { ok: true, result: { paid: 5 } } })
    expect(await (await db()).table('_outbox').count()).toBe(0)
  })

  it('reports pending through events.status: 1 after mutate, 0 after push', async () => {
    const { make, patches } = setup()
    const { core, api } = make()
    open.push(core)
    await api.ready()
    await api.mutate('notes/insert', { doc: { _id: 'n1', owner: 'u1', scope: 's1', title: 'a' } })
    await vi.waitFor(() => expect(patches.filter((p) => 'pending' in p).at(-1)).toEqual({ pending: 1 }))
    await api.push()
    await vi.waitFor(() => expect(patches.filter((p) => 'pending' in p).at(-1)).toEqual({ pending: 0 }))
  })

  it('setScopes: a new scope runs a round, a dropped one gives up its lease', async () => {
    const { make, transport, source } = setup()
    source.put({ _id: 'a', owner: 'u1', scope: 's1', title: 'x' })
    const { core, api, db } = make()
    open.push(core)
    await api.ready()
    api.start()
    // No active scope: the first round has no stream to pull.
    await api.pull()
    expect(transport.calls).toEqual([])
    await api.setScopes('notes', ['s1'])
    await vi.waitFor(() => expect(transport.calls.some((c) => c.streams.some((s) => s.scope === 's1'))).toBe(true))
    const database = await db()
    await vi.waitFor(async () => expect(await database.table('notes').get('a')).toBeDefined())
    const leased = await database.table('_streams').get('notes|s1')
    expect(Object.keys(leased.leases ?? {})).toHaveLength(1)
    await api.setScopes('notes', [])
    await vi.waitFor(async () => {
      const row = await database.table('_streams').get('notes|s1')
      expect(Object.keys(row.leases ?? {})).toHaveLength(0)
    })
  })

  it('every method answers with cloneable values', async () => {
    const { make } = setup()
    const { core, api } = make()
    open.push(core)
    await api.ready()
    await api.setScopes('notes', ['s1'])
    await api.mutate('notes/insert', { doc: { _id: 'n1', owner: 'u1', scope: 's1', title: 'a' } })
    await api.push()
    await api.pull()
    await api.resync('notes')
    api.kick()
    api.stop()
    await expect(api.retryRejected(99)).rejects.toMatchObject({ code: 'bad_request' })
    await api.discardRejected(99)
    await api.close()
  })
})
