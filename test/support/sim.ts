/**
 * A deterministic simulator of the write path: several clients (each with several tabs sharing one Dexie
 * database) against one server, through gated in-process transports. Every request parks at its gate; the
 * simulator decides, from a seeded PRNG, which parked call goes next and how (delivered, request lost,
 * response lost), interleaved with mutations, rounds, server-side writes, handler crashes, scope changes,
 * tab restarts and clock jumps. Invariants are checked after every step and once the system is quiet.
 *
 * Nothing here uses `Math.random` or a real timer: idle detection counts the `setImmediate` callbacks that
 * fake-indexeddb schedules, and every clock is a simulated one.
 */
import { appendFileSync } from 'node:fs'
import Dexie from 'dexie'
import { createSync, type Sync } from '../../src/create-sync'
import { defineCollection, defineMutation, type MutationTx, type TxCollection } from '../../src/define'
import { mingoEngine } from '../../src/engine-mingo'
import { SyncError, SyncRejected, type Doc, type PullRequest, type PullResponse, type PushRequest, type PushResponse } from '../../src/protocol'
import type { Selector, SortSpec } from '../../src/query/engine'
import { createSyncServer, memoryJournal, type Journal, type Outcome, type SyncServer } from '../../src/server/index'
import { crudHandlers } from '../../src/server/crud'
import { memorySource } from '../../src/server/memory-source'
import { inProcessTransport } from './in-process-transport'

export type SimOptions = {
  seed: number
  clients: number
  tabsPerClient: number
  steps: number
  faults: { dropRequest: number; dropResponse: number; serverRetry: number; reorder: boolean } // probabilities 0..1
  backend: 'memory' | 'mongo'
  /**
   * Test-only breakages proving the checks catch real defects (none in normal runs):
   * - `duplicate-push`: the transport runs a delivered push's handler a second time, bypassing the journal;
   * - `future-ack`: every pull response carries a future `ackedThrough` (the client's highest queued seq);
   * - `stale-ack`: a pull response carries the pages as of its request but the `ackedThrough` as of its answer;
   * - `skip-handler`: the server records `ok` for a push without running its handler.
   */
  breakage?: 'duplicate-push' | 'future-ack' | 'stale-ack' | 'skip-handler'
  /** Check without the tolerance for a known defect (D1, D2: see the constants below). Also `SIM_STRICT_D1=1` / `SIM_STRICT_D2=1`. */
  strict?: { d1?: boolean; d2?: boolean }
}

export type SimResult = { steps: string[]; stats: Record<string, number> }

// ---------------------------------------------------------------------------------------------------------
// Determinism helpers

/** The mulberry32 PRNG: a 32-bit state, uniform floats in [0, 1). */
export function mulberry32(seed: number): () => number {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

const realSetImmediate = globalThis.setImmediate
let pendingImmediates = 0
let installed = 0

/** Counts the `setImmediate` callbacks still due, so the simulator can tell when every async chain is parked or done. */
function installImmediateCounter(): () => void {
  if (installed++ === 0) {
    const counting = ((fn: (...args: unknown[]) => void, ...args: unknown[]) => {
      pendingImmediates++
      return realSetImmediate(() => {
        pendingImmediates--
        fn(...args)
      })
    }) as unknown as typeof setImmediate
    globalThis.setImmediate = counting
  }
  return () => {
    if (--installed === 0) globalThis.setImmediate = realSetImmediate
  }
}

/** Waits until no IndexedDB work is due: every promise chain is now parked at a gate or finished. */
async function settle(): Promise<void> {
  let quiet = 0
  for (let i = 0; i < 1_000_000; i++) {
    await new Promise<void>((resolve) => realSetImmediate(resolve))
    if (pendingImmediates === 0) {
      if (++quiet >= 3) return
    } else quiet = 0
  }
  throw new Error('settle: the system never went idle')
}

/** Key-sorted JSON, so equal docs compare equal whatever their key order. */
function canon(value: unknown): string {
  return JSON.stringify(value, (_k, v) =>
    v && typeof v === 'object' && !Array.isArray(v) ? Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) : v,
  )
}

class Violation extends Error {}

// ---------------------------------------------------------------------------------------------------------
// The domain: notes owned by a user, each in one scope

type Note = Doc & { owner: string; scope: string; title: string; n: number }
type Ctx = { owner: string; god?: true; clientId?: string; seq?: number }

const SCOPES = ['a', 'b', 'c']
/**
 * Defect D1 of the task report: the pusher marks a row `sent` without a rebase, so a doc a caught-up stream
 * holds keeps the row's replayed effect (on top of truth that already has it) until the next rebase. While
 * on, I1 also accepts the tables of "the last sent rows not yet rebased as sent". Turn off once fixed.
 */
const TOLERATE_MARK_SENT = (o: SimOptions) => !o.strict?.d1 && process.env.SIM_STRICT_D1 !== '1'
/**
 * Defect D2 of the task report: a round with no active stream sends no pull, so it never learns `ackedThrough`
 * and sent rows stay queued for as long as no tab of the client has a scope. While on, quiescence gives such
 * a client one scope before checking Q1. Turn off once fixed.
 */
const TOLERATE_NO_STREAMS = (o: SimOptions) => !o.strict?.d2 && process.env.SIM_STRICT_D2 !== '1'
const LEASE = 400_000
const engine = mingoEngine()
const notesDef = defineCollection<Note>({ name: 'notes', scope: true, writes: 'crud' })

type Args = Record<string, any>
/** Local effects, shared by the client definitions and the I1 model. */
const applies: Record<string, (tx: MutationTx, a: Args) => Promise<unknown>> = {
  rename: (tx, a) => tx.notes.updateAsync(a.id, { $set: { title: a.title } }),
  bump: (tx, a) => tx.notes.updateAsync(a.id, { $inc: { n: 1 } }),
  add: (tx, a) => tx.notes.insertAsync(a.doc),
  drop: (tx, a) => tx.notes.removeAsync(a.id),
  move: (tx, a) => tx.notes.updateAsync(a.id, { $set: { scope: a.scope } }),
  strict: (tx, a) => tx.notes.updateAsync(a.id, { $inc: { n: 2 } }),
  // The CRUD applies, reimplemented rather than taken from the library.
  'notes/insert': (tx, a) => tx.notes.insertAsync(a.doc),
  'notes/update': (tx, a) => tx.notes.updateAsync(a.id, a.modifier),
  'notes/remove': (tx, a) => tx.notes.removeAsync(a.id),
}

const clientMutations = {
  rename: defineMutation<Args>({ name: 'rename', apply: (tx, a) => applies.rename(tx, a).then(() => {}) }),
  bump: defineMutation<Args>({ name: 'bump', apply: (tx, a) => applies.bump(tx, a).then(() => {}) }),
  add: defineMutation<Args>({ name: 'add', apply: (tx, a) => applies.add(tx, a).then(() => {}) }),
  drop: defineMutation<Args>({ name: 'drop', apply: (tx, a) => applies.drop(tx, a).then(() => {}) }),
  move: defineMutation<Args>({ name: 'move', apply: (tx, a) => applies.move(tx, a).then(() => {}) }),
  strict: defineMutation<Args>({ name: 'strict', apply: (tx, a) => applies.strict(tx, a).then(() => {}) }),
  claim: defineMutation<Args>({ name: 'claim', online: true }),
}
const ONLINE = new Set(['claim'])

/**
 * What a server mutation does to the docs, as a pure function over a map. Both the server handlers and the
 * Q5 model use it; the CRUD handlers are the library's own, and `serverCrud` mirrors memorySource's rules.
 */
function serverEffect(docs: Map<string, Note>, owner: string, name: string, a: Args): void {
  const mine = (id: string) => {
    const doc = docs.get(id)
    return doc && doc.owner === owner ? doc : undefined
  }
  const odd = (code: string) => new SyncRejected({ code, message: 'n is odd' })
  switch (name) {
    case 'rename': {
      const d = mine(a.id)
      if (d) docs.set(d._id, { ...d, title: a.title })
      return
    }
    case 'bump': {
      const d = mine(a.id)
      if (d) docs.set(d._id, { ...d, n: d.n + 1 })
      return
    }
    case 'add': {
      const existing = docs.get(a.doc._id)
      if (existing) {
        if (existing.owner === owner) return
        throw new SyncRejected({ code: 'conflict', message: 'id taken' })
      }
      docs.set(a.doc._id, { ...a.doc, owner })
      return
    }
    case 'drop': {
      if (mine(a.id)) docs.delete(a.id)
      return
    }
    case 'move': {
      const d = mine(a.id)
      if (d) docs.set(d._id, { ...d, scope: a.scope })
      return
    }
    case 'strict': {
      const d = mine(a.id)
      if (!d) return
      if (d.n % 2 === 1) throw odd('odd')
      docs.set(d._id, { ...d, n: d.n + 2 })
      return
    }
    case 'claim': {
      const d = mine(a.id)
      if (!d) return
      if (d.n % 2 === 1) throw odd('odd')
      docs.set(d._id, { ...d, n: d.n + 10 })
      return
    }
    default:
      serverCrud(docs, owner, name, a)
  }
}

/** memorySource's CRUD rules, as a model: what an `ok` CRUD outcome must have done. */
function serverCrud(docs: Map<string, Note>, owner: string, name: string, a: Args): void {
  const forbidden = () => new SyncRejected({ code: 'forbidden', message: 'forbidden' })
  if (name === 'notes/insert') {
    const existing = docs.get(a.doc._id)
    if (existing) {
      if (existing.owner === owner) return
      throw new SyncRejected({ code: 'conflict', message: 'conflict' })
    }
    if (a.doc.owner !== owner) throw forbidden()
    docs.set(a.doc._id, structuredClone(a.doc))
    return
  }
  if (name === 'notes/update') {
    const existing = docs.get(a.id)
    if (!existing || existing.owner !== owner) return
    const next = engine.modify(existing, a.modifier) as Note
    if (next._id !== a.id || next.owner !== owner) throw forbidden()
    docs.set(a.id, next)
    return
  }
  if (name === 'notes/remove') {
    const existing = docs.get(a.id)
    if (existing && existing.owner === owner) docs.delete(a.id)
    return
  }
  throw new Error(`model: unknown mutation ${name}`)
}

// ---------------------------------------------------------------------------------------------------------
// The I1 model: a pure in-memory replay of the queue over server truth

/** A mutation's view of a map: reads see the map plus the buffer, writes stay buffered (like the library's tx). */
function modelTx(docs: Map<string, Note>): { tx: MutationTx; buffer: Map<string, Note | null> } {
  const buffer = new Map<string, Note | null>()
  const current = (id: string): Note | undefined => (buffer.has(id) ? (buffer.get(id) ?? undefined) : docs.get(id))
  const all = (): Note[] => {
    const out: Note[] = []
    for (const [id, doc] of docs) if (!buffer.has(id)) out.push(doc)
    for (const doc of buffer.values()) if (doc) out.push(doc)
    return out
  }
  const select = (selector: Selector, o: { sort?: SortSpec; limit?: number; skip?: number }): Note[] => {
    const match = engine.matcher(selector)
    let result = all().filter((d) => match(d))
    if (o.sort) result = result.sort(engine.sorter(o.sort))
    const skip = o.skip ?? 0
    result = result.slice(skip, o.limit === undefined ? undefined : skip + o.limit)
    return result.map((d) => structuredClone(d))
  }
  const notes: TxCollection = {
    async findOneAsync(s) {
      if (typeof s === 'string') {
        const d = current(s)
        return d && structuredClone(d)
      }
      return select(s ?? {}, { limit: 1 })[0]
    },
    find: (selector = {}, options = {}) => ({ fetchAsync: async () => select(selector, options) }),
    async insertAsync(doc) {
      if (typeof doc?._id !== 'string' || doc._id === '') throw new Error('model: insert needs an _id')
      if (current(doc._id)) throw new Error('model: duplicate _id')
      buffer.set(doc._id, structuredClone(doc) as Note)
      return doc._id
    },
    async updateAsync(id, modifier) {
      const d = current(id)
      if (!d) return 0
      const next = engine.modify(d, modifier) as Note
      if (next._id !== id) throw new Error('model: _id changed')
      buffer.set(id, structuredClone(next))
      return 1
    },
    async removeAsync(id) {
      if (!current(id)) return 0
      buffer.set(id, null)
      return 1
    },
  }
  return { tx: { notes } as MutationTx, buffer }
}

type Snapshot = {
  table: Map<string, Note>
  base: { collection: string; id: string; doc: Note | null }[]
  outbox: { seq: number; name: string; args: unknown; sent?: true; online?: true; cancel?: true }[]
  rejected: { seq: number; name: string; reason: { code: string } }[]
  members: { collection: string; scope: string; id: string }[]
  streams: { key: string; collection: string; scope: string | null; checkpoint: unknown; acked?: number; leases?: Record<string, number>; dirty?: boolean }[]
  meta: Map<string, unknown>
}

/**
 * Replays the queue over server truth. `noHolder` decides whether a doc no stream holds is caught up with a
 * sent `seq`: the library takes that limit from the live streams or from `_meta` depending on which write
 * rebased last, so the caller runs the model under several limits.
 */
async function replayModel(s: Snapshot, noHolder: (seq: number) => boolean, unsentFrom = Infinity): Promise<Map<string, Note>> {
  const docs = new Map(s.table)
  for (const b of s.base) {
    if (b.collection !== 'notes') continue
    if (b.doc) docs.set(b.id, b.doc)
    else docs.delete(b.id)
  }
  const ackedOf = new Map(s.streams.map((r) => [r.key, r.acked]))
  const caughtUp = (seq: number, id: string): boolean => {
    const holders = s.members.filter((m) => m.collection === 'notes' && m.id === id)
    if (holders.length > 0) return holders.some((m) => (ackedOf.get(`notes|${m.scope}`) ?? 0) >= seq)
    return noHolder(seq)
  }
  for (const row of [...s.outbox].sort((a, b) => a.seq - b.seq)) {
    if (row.online || row.cancel) continue
    const apply = applies[row.name]
    if (!apply) continue
    const { tx, buffer } = modelTx(docs)
    try {
      await apply(tx, structuredClone(row.args) as Args)
    } catch {
      continue
    }
    for (const [id, doc] of buffer) {
      if (row.sent && row.seq < unsentFrom && caughtUp(row.seq, id)) continue
      if (doc) docs.set(id, doc)
      else docs.delete(id)
    }
  }
  return docs
}

/** The `liveAcked` limit as of one clock: the lowest `acked` of live clean streams, else `_meta` `acked`. */
function liveAckedAt(s: Snapshot, now: number): number {
  const live = s.streams.filter((r) => !r.dirty && Object.values(r.leases ?? {}).some((at) => now - at < LEASE))
  if (live.length > 0) return Math.min(...live.map((r) => r.acked ?? 0))
  return (s.meta.get('acked') as number | undefined) ?? 0
}

// ---------------------------------------------------------------------------------------------------------
// The simulation

type Gated = ReturnType<typeof inProcessTransport<Ctx>>
type Parked = { transport: Gated; id: number; op: string; stamp: number; client: number; label: string }
type AnySync = Sync<{ notes: typeof notesDef }, typeof clientMutations>

type Tab = {
  label: string
  sync: AnySync | null
  transport: Gated
  clock: { t: number }
  scopes: string[]
  instance: number
  /** The instance finished opening its database. */
  ready: boolean
}

type Client = {
  index: number
  owner: string
  name: string
  tabs: Tab[]
  inspector: Dexie | null
  clientId: string | null
  /** Highest seq ever observed in this database. */
  maxSeq: number
  /** Seqs that must end as `ok` in the journal or as a row in `_rejected`. */
  obligations: Set<number>
  online: { seq: number; result: 'pending' | 'ok' | 'rejected' | 'unknown' | 'closed' | 'offline' | 'other'; detail?: string }[]
  last: Snapshot | null
}

type FinishEntry = { clientId: string; seq: number; outcome: Outcome; version: number }
type LogEntry =
  | { kind: 'mutation'; owner: string; name: string; args: Args; clientId: string; seq: number }
  | { kind: 'put'; doc: Note }
  | { kind: 'remove'; id: string }

export async function runSim(o: SimOptions): Promise<SimResult> {
  if (o.backend !== 'memory') throw new Error(`backend "${o.backend}" is not supported by the simulator yet`)
  const uninstall = installImmediateCounter()
  const warn = console.warn
  const stats: Record<string, number> = {}
  const count = (k: string, by = 1) => (stats[k] = (stats[k] ?? 0) + by)
  console.warn = () => count('warnings')
  const steps: string[] = []
  const sim = new Simulation(o, steps, count)
  try {
    await sim.run()
    return { steps, stats }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    const tail = steps.slice(-60).join('\n')
    const wrapped = new Error(`sim seed ${o.seed} failed at step ${steps.length}: ${message}\n--- last steps ---\n${tail}`)
    ;(wrapped as Error & { steps: string[] }).steps = steps
    throw wrapped
  } finally {
    await sim.dispose().catch(() => {})
    console.warn = warn
    uninstall()
  }
}

class Simulation {
  rand: () => number
  clients: Client[] = []
  parked: Parked[] = []
  stamp = 0
  idCounter = 0
  quiet = false
  serverClock = { t: 1_000 }
  failNextHandler = false

  // Server side
  source = memorySource<Ctx, Note>({
    visible: (ctx, scope, doc) => ctx.god === true || (doc.owner === ctx.owner && doc.scope === scope),
    owns: (ctx, doc) => doc.owner === ctx.owner,
    modify: (doc, m) => engine.modify(doc, m),
  })
  inner: Journal = memoryJournal({ now: () => this.serverClock.t })
  finishes: FinishEntry[] = []
  lastSeqOf = new Map<string, number>()
  outcomeOf = new Map<string, Outcome>()
  log: LogEntry[] = []
  requests = new Map<string, { owner: string; name: string; args: Args }>()
  calls = new Map<string, number>()
  successes = new Map<string, number>()
  version = 0
  handlers: Record<string, (ctx: Ctx, args: unknown) => Promise<void>> = {}
  server!: SyncServer<Ctx>
  simServer!: SyncServer<Ctx>

  constructor(
    public o: SimOptions,
    public steps: string[],
    public count: (k: string, by?: number) => void,
  ) {
    this.rand = mulberry32(o.seed)
    this.buildServer()
  }

  pick<T>(items: readonly T[]): T {
    return items[Math.floor(this.rand() * items.length)]
  }

  chance(p: number): boolean {
    return this.rand() < p
  }

  note(line: string): void {
    this.steps.push(`${this.steps.length} ${line}`)
    // Debugging aid: SIM_TRACE=<file> streams the step log while a run is in progress.
    if (process.env.SIM_TRACE) appendFileSync(process.env.SIM_TRACE, `${this.o.seed} ${this.steps.at(-1)}\n`)
  }

  // ---- server ----

  async probeVersion(): Promise<number> {
    const r = await this.source.pull({ owner: '', god: true }, { scope: null, checkpoint: this.version, limit: 1e9 })
    this.version = r.checkpoint as number
    return this.version
  }

  async serverDocs(): Promise<Map<string, Note>> {
    const r = await this.source.pull({ owner: '', god: true }, { scope: null, checkpoint: null, limit: 1e9 })
    const docs = new Map<string, Note>()
    for (const c of r.changes) if ('doc' in c) docs.set(c.id, c.doc as Note)
    return docs
  }

  buildServer(): void {
    const journal: Journal = {
      lastSeq: (c, owner) => this.inner.lastSeq(c, owner),
      begin: (c, owner, seq) => this.inner.begin(c, owner, seq),
      release: (c, seq) => this.inner.release(c, seq),
      finish: async (clientId, seq, outcome) => {
        await this.inner.finish(clientId, seq, outcome)
        if (seq <= (this.lastSeqOf.get(clientId) ?? 0)) return
        this.lastSeqOf.set(clientId, seq)
        this.outcomeOf.set(`${clientId}:${seq}`, outcome)
        this.finishes.push({ clientId, seq, outcome, version: await this.probeVersion() })
        if (!('ok' in outcome)) return
        const req = this.requests.get(`${clientId}:${seq}`)
        if (!req) throw new Violation(`journal: ok for ${clientId}:${seq} without a request`)
        this.log.push({ kind: 'mutation', owner: req.owner, name: req.name, args: req.args, clientId, seq })
      },
    }
    const crud = crudHandlers<Ctx>({ notes: this.source }, () => {})
    const own: Record<string, (ctx: Ctx, args: unknown) => Promise<void>> = {}
    for (const name of ['rename', 'bump', 'add', 'drop', 'move', 'strict', 'claim']) {
      own[name] = async (ctx, args) => {
        const docs = await this.serverDocs()
        const before = new Map(docs)
        serverEffect(docs, ctx.owner, name, args as Args)
        if (process.env.SIM_TRACE) appendFileSync(process.env.SIM_TRACE, `handler ${name} ${canon(args)} ${canon(ctx)} → ${canon(docs.get((args as Args).id))} before ${canon(before.get((args as Args).id))}\n`)
        for (const [id, doc] of docs) if (canon(before.get(id)) !== canon(doc)) this.source.put(doc)
        for (const id of before.keys()) if (!docs.has(id)) this.source.remove(id)
      }
    }
    for (const [name, handler] of Object.entries({ ...crud, ...own })) {
      this.handlers[name] = async (ctx, args) => {
        const key = `${ctx.clientId}:${ctx.seq}`
        this.calls.set(key, (this.calls.get(key) ?? 0) + 1)
        if (this.failNextHandler) {
          this.failNextHandler = false
          this.count('handlerCrashes')
          throw new Error('sim: handler crashed')
        }
        await handler(ctx, args)
        this.successes.set(key, (this.successes.get(key) ?? 0) + 1)
      }
    }
    this.server = createSyncServer<Ctx>({
      identify: (ctx) => ctx.owner,
      sources: { notes: this.source },
      journal,
      mutations: this.handlers,
      onError: () => {},
    })
    const real = this.server
    this.simServer = {
      pull: (ctx, req) => real.pull(ctx, req),
      digest: (ctx, req) => real.digest(ctx, req),
      changed: real.changed,
      push: async (ctx, req) => {
        const full: Ctx = { ...ctx, clientId: req.clientId, seq: req.seq }
        if (!req.cancel) this.requests.set(`${req.clientId}:${req.seq}`, { owner: ctx.owner, name: req.name, args: req.args as Args })
        if (this.o.breakage === 'skip-handler' && !req.cancel) {
          const begin = await journal.begin(req.clientId, ctx.owner, req.seq)
          if (begin.state === 'run') {
            await journal.finish(req.clientId, req.seq, { ok: true })
            return { ok: true }
          }
        }
        const answer = await real.push(full, req)
        if (this.o.breakage === 'duplicate-push' && !req.cancel && 'ok' in answer) {
          await this.handlers[req.name]?.(full, req.args).catch(() => {})
        }
        return answer
      },
    }
  }

  async serverWrite(): Promise<void> {
    const docs = await this.serverDocs()
    const owner = `u${Math.floor(this.rand() * this.o.clients)}`
    const ids = [...docs.keys()].filter((id) => docs.get(id)!.owner === owner)
    const r = this.rand()
    if (ids.length === 0 || r < 0.3) {
      const doc: Note = { _id: this.freshId(), owner, scope: this.pick(SCOPES), title: 'server', n: Math.floor(this.rand() * 4) }
      this.source.put(doc)
      this.log.push({ kind: 'put', doc: structuredClone(doc) })
      this.note(`server put ${doc._id} ${owner}/${doc.scope}`)
      return
    }
    const id = this.pick(ids)
    if (r < 0.45) {
      this.source.remove(id)
      this.log.push({ kind: 'remove', id })
      this.note(`server remove ${id}`)
      return
    }
    const d = docs.get(id)!
    const next: Note = r < 0.65 ? { ...d, scope: this.pick(SCOPES) } : r < 0.85 ? { ...d, n: d.n + 1 } : { ...d, title: `s${this.idCounter}` }
    this.source.put(next)
    this.log.push({ kind: 'put', doc: structuredClone(next) })
    this.note(`server update ${id} → ${next.scope}/n${next.n}/${next.title}`)
  }

  freshId(): string {
    return `d${++this.idCounter}`
  }

  // ---- clients and tabs ----

  makeTransport(client: Client): Gated {
    const t = inProcessTransport<Ctx>(this.simServer, { owner: client.owner })
    t.hold()
    const track = <T>(op: string, label: string, call: () => Promise<T>): Promise<T> => {
      const before = new Set(t.pending().map((p) => p.id))
      const promise = call()
      for (const p of t.pending()) {
        if (before.has(p.id)) continue
        this.parked.push({ transport: t, id: p.id, op, stamp: ++this.stamp, client: client.index, label })
      }
      return promise
    }
    const pull = t.pull.bind(t)
    const push = t.push.bind(t)
    t.pull = (req: PullRequest) => {
      const promise = track('pull', 'pull', () => pull(req))
      if (this.o.breakage === 'future-ack') {
        return promise.then((res: PullResponse) => ({ ...res, ackedThrough: Math.max(res.ackedThrough, client.maxSeq) }))
      }
      if (this.o.breakage === 'stale-ack') {
        // The pages as of the request, the ackedThrough as of the response: mutations run meanwhile look caught up.
        const early = this.server.pull({ owner: client.owner }, structuredClone(req))
        early.catch(() => {})
        return promise.then(async (res: PullResponse) => ({ ackedThrough: res.ackedThrough, streams: structuredClone((await early).streams) }))
      }
      return promise
    }
    t.push = (req: PushRequest): Promise<PushResponse> =>
      track('push', `push #${req.seq} ${req.name}${req.cancel ? ' cancel' : ''}`, () => push(req))
    return t
  }

  openTab(client: Client, tab: Tab): void {
    tab.instance++
    tab.transport = this.makeTransport(client)
    const sync = createSync({
      name: client.name,
      collections: { notes: notesDef },
      mutations: clientMutations,
      transport: tab.transport,
      engine,
      autoStart: false,
      now: () => tab.clock.t,
      scopeLease: LEASE,
      requestTimeout: 2_000_000_000,
      reconcileAfter: 1e15,
    })
    tab.ready = false
    // Opening takes the round lock, which a parked round of another instance may hold for a while.
    sync.ready.then(
      () => {
        if (tab.sync === sync) tab.ready = true
      },
      () => {},
    )
    sync.scopes('notes').set(tab.scopes)
    tab.sync = sync as AnySync
  }

  async setup(): Promise<void> {
    for (let c = 0; c < this.o.clients; c++) {
      const owner = `u${c}`
      for (let i = 0; i < 4; i++) {
        const doc: Note = { _id: this.freshId(), owner, scope: this.pick(SCOPES), title: 'seed', n: Math.floor(this.rand() * 3) }
        this.source.put(doc)
        this.log.push({ kind: 'put', doc: structuredClone(doc) })
      }
    }
    for (let c = 0; c < this.o.clients; c++) {
      const client: Client = {
        index: c,
        owner: `u${c}`,
        name: `sim-${this.o.seed}-${c}-${++runCounter}`,
        tabs: [],
        inspector: null,
        clientId: null,
        maxSeq: 0,
        obligations: new Set(),
        online: [],
        last: null,
      }
      for (let t = 0; t < this.o.tabsPerClient; t++) {
        const tab: Tab = {
          label: `c${c}t${t}`,
          sync: null,
          transport: undefined as unknown as Gated,
          clock: { t: 1_000_000 },
          scopes: this.randomScopes(),
          instance: 0,
          ready: false,
        }
        client.tabs.push(tab)
      }
      this.clients.push(client)
    }
    for (const client of this.clients) {
      // The first tab creates the database; the others open it after.
      this.openTab(client, client.tabs[0])
      await client.tabs[0].sync!.ready
      for (const tab of client.tabs.slice(1)) this.openTab(client, tab)
      await Promise.all(client.tabs.map((t) => t.sync!.ready))
      client.inspector = new Dexie(client.name)
      await client.inspector.open()
      client.clientId = (await client.inspector.table('_meta').get('clientId'))?.value ?? null
    }
    await settle()
  }

  randomScopes(): string[] {
    const s = SCOPES.filter(() => this.chance(0.5))
    return s.length > 0 ? s : [this.pick(SCOPES)]
  }

  openTabs(client: Client): Tab[] {
    return client.tabs.filter((t) => t.sync !== null)
  }

  async snapshot(client: Client): Promise<Snapshot> {
    const db = client.inspector!
    return db.transaction('r', db.tables, async () => {
      const table = new Map<string, Note>()
      for (const d of (await db.table('notes').toArray()) as Note[]) table.set(d._id, d)
      const meta = new Map<string, unknown>()
      for (const m of await db.table('_meta').toArray()) meta.set(m.key, m.value)
      return {
        table,
        base: await db.table('_base').toArray(),
        outbox: await db.table('_outbox').toArray(),
        rejected: await db.table('_rejected').toArray(),
        members: await db.table('_members').toArray(),
        streams: await db.table('_streams').toArray(),
        meta,
      }
    })
  }

  // ---- invariants after every step ----

  async checkStep(): Promise<void> {
    for (const client of this.clients) {
      const s = await this.snapshot(client)
      client.last = s
      if (!client.clientId) client.clientId = (s.meta.get('clientId') as string | undefined) ?? null
      await this.checkI1(client, s)
      this.checkI2(client, s)
      this.checkI3(client, s)
    }
  }

  async checkI1(client: Client, s: Snapshot): Promise<void> {
    const limits: ((seq: number) => boolean)[] = [() => true, () => false]
    const metaAcked = (s.meta.get('acked') as number | undefined) ?? 0
    limits.push((seq) => seq <= metaAcked)
    for (const tab of this.openTabs(client)) {
      const limit = liveAckedAt(s, tab.clock.t)
      limits.push((seq) => seq <= limit)
    }
    const variants = await Promise.all(limits.map((limit) => replayModel(s, limit)))
    const [strictly, loosely] = variants
    /** Known defect D1 (see the report): rows marked sent since the last rebase may still show as unsent. */
    let tolerant: Map<string, Note>[] | undefined
    const sentSeqs = s.outbox.filter((r) => r.sent).map((r) => r.seq)
    const ids = new Set<string>([...s.table.keys()])
    for (const v of variants) for (const id of v.keys()) ids.add(id)
    for (const id of [...ids].sort()) {
      const actual = canon(s.table.get(id) ?? null)
      const a = canon(strictly.get(id) ?? null)
      const b = canon(loosely.get(id) ?? null)
      if (a === b && actual === a) continue
      // A sent mutation touching a doc no stream holds: the library's limit depends on the write that rebased last.
      if (a !== b) this.count('i1Ambiguous')
      if (a !== b && variants.some((v) => canon(v.get(id) ?? null) === actual)) continue
      if (TOLERATE_MARK_SENT(this.o) && sentSeqs.length > 0) {
        tolerant ??= (await Promise.all(sentSeqs.flatMap((from) => limits.map((limit) => replayModel(s, limit, from))))).flat()
        if (tolerant.some((v) => canon(v.get(id) ?? null) === actual)) {
          this.count('i1MarkSentTolerated')
          continue
        }
      }
      const allowed = a === b ? a : variants.map((v) => canon(v.get(id) ?? null)).join(' | ')
      throw new Violation(`I1 ${client.name}: doc ${id} is ${actual}, the model says ${allowed}\n${await this.explain(client, s, id)}`)
    }
  }

  /** The client rows behind one doc, for a violation message. */
  async explain(client: Client, s: Snapshot, id: string): Promise<string> {
    const outcomes = s.outbox.map((r) => `#${r.seq}:${canon(this.outcomeOf.get(`${client.clientId}:${r.seq}`) ?? null)}`)
    return [
      `  server: ${canon((await this.serverDocs()).get(id) ?? null)}; journal: ${outcomes.join(' ')}`,
      `  base: ${canon(s.base.filter((b) => b.id === id))}`,
      `  outbox: ${canon(s.outbox)}`,
      `  members: ${canon(s.members.filter((m) => m.id === id))}`,
      `  streams: ${canon(s.streams.map((r) => ({ key: r.key, acked: r.acked, checkpoint: r.checkpoint, leases: r.leases, dirty: r.dirty })))}`,
      `  meta acked: ${String(s.meta.get('acked'))}`,
    ].join('\n')
  }

  checkI2(client: Client, s: Snapshot): void {
    const out = new Set(s.outbox.map((r) => r.seq))
    for (const r of s.rejected) if (out.has(r.seq)) throw new Violation(`I2 ${client.name}: seq ${r.seq} is both queued and rejected`)
    const lastSeq = (s.meta.get('lastSeq') as number | undefined) ?? 0
    for (const seq of [...out, ...s.rejected.map((r) => r.seq)]) {
      if (seq > lastSeq) throw new Violation(`I2 ${client.name}: seq ${seq} is above lastSeq ${lastSeq}`)
    }
    if (lastSeq < client.maxSeq) throw new Violation(`I2 ${client.name}: lastSeq went back from ${client.maxSeq} to ${lastSeq}`)
    client.maxSeq = lastSeq
  }

  /**
   * I3: a stream's `acked` is a seq the server finished, and the stream's checkpoint covers every write made
   * up to that finish — the premise of dropping confirmed mutations (R6a) and of skipping caught-up docs (R6b).
   */
  checkI3(client: Client, s: Snapshot): void {
    if (!client.clientId) return
    const finished = this.lastSeqOf.get(client.clientId) ?? 0
    const checkAck = (what: string, acked: number, checkpoint?: unknown) => {
      if (acked === 0) return
      if (acked > finished) throw new Violation(`I3 ${client.name}: ${what} acked ${acked} but the server finished only ${finished}`)
      const entry = this.finishes.find((f) => f.clientId === client.clientId && f.seq === acked)
      if (!entry) throw new Violation(`I3 ${client.name}: ${what} acked ${acked}, which the server never finished`)
      if (checkpoint !== undefined && (checkpoint as number) < entry.version) {
        throw new Violation(`I3 ${client.name}: ${what} acked ${acked} at checkpoint ${checkpoint}, but that finish was at version ${entry.version}`)
      }
    }
    for (const r of s.streams) if (r.acked !== undefined) checkAck(`stream ${r.key}`, r.acked, r.checkpoint ?? 0)
    checkAck('_meta acked', (s.meta.get('acked') as number | undefined) ?? 0)
  }

  // ---- steps ----

  async run(): Promise<void> {
    await this.setup()
    await this.checkStep()
    for (let i = 0; i < this.o.steps; i++) {
      await this.step()
      await settle()
      await this.checkStep()
    }
    await this.quiesce()
  }

  async step(): Promise<void> {
    const options: [number, () => Promise<void>][] = [
      [30, () => this.stepMutate()],
      [12, () => this.stepPull()],
      [4, () => this.stepPush()],
      [this.parked.length > 0 ? 34 : 0, () => this.stepRelease()],
      [5, () => this.serverWrite()],
      [4, () => this.stepScopes()],
      [3, () => this.stepCloseOrOpen()],
      [3, () => this.stepClock()],
      [this.clients.some((c) => (c.last?.rejected.length ?? 0) > 0) ? 4 : 0, () => this.stepRejected()],
    ]
    const total = options.reduce((a, [w]) => a + w, 0)
    let r = this.rand() * total
    for (const [w, run] of options) {
      if ((r -= w) < 0) return run()
    }
  }

  /** An open tab of a random client (a ready one when `ready`); null when there is none, after reopening one. */
  randomTab(ready = false): { client: Client; tab: Tab } | null {
    const client = this.pick(this.clients)
    const open = this.openTabs(client)
    if (open.length === 0) {
      const tab = client.tabs[0]
      this.openTab(client, tab)
      this.note(`${tab.label} reopened (no open tab)`)
      return null
    }
    const candidates = ready ? open.filter((t) => t.ready) : open
    if (candidates.length === 0) {
      this.note(`c${client.index} has no ready tab`)
      return null
    }
    return { client, tab: this.pick(candidates) }
  }

  targetId(client: Client): string {
    const local = [...(client.last?.table.keys() ?? [])].sort()
    const r = this.rand()
    if (local.length > 0 && r < 0.8) return this.pick(local)
    if (r < 0.95) return `d${1 + Math.floor(this.rand() * Math.max(1, this.idCounter))}`
    return `missing${Math.floor(this.rand() * 5)}`
  }

  async stepMutate(): Promise<void> {
    const picked = this.randomTab(true)
    if (!picked) return
    const { client, tab } = picked
    const sync = tab.sync!
    const r = this.rand()
    let name: string
    let args: Args
    let call: () => Promise<unknown>
    if (r < 0.12) {
      name = 'rename'
      args = { id: this.targetId(client), title: `t${this.idCounter}-${Math.floor(this.rand() * 100)}` }
      call = () => sync.mutate.rename(args)
    } else if (r < 0.27) {
      name = 'bump'
      args = { id: this.targetId(client) }
      call = () => sync.mutate.bump(args)
    } else if (r < 0.37) {
      name = 'add'
      args = { doc: { _id: this.freshId(), owner: client.owner, scope: this.pick(SCOPES), title: 'add', n: 0 } }
      call = () => sync.mutate.add(args)
    } else if (r < 0.44) {
      name = 'drop'
      args = { id: this.targetId(client) }
      call = () => sync.mutate.drop(args)
    } else if (r < 0.52) {
      name = 'move'
      args = { id: this.targetId(client), scope: this.pick(SCOPES) }
      call = () => sync.mutate.move(args)
    } else if (r < 0.62) {
      name = 'strict'
      args = { id: this.targetId(client) }
      call = () => sync.mutate.strict(args)
    } else if (r < 0.68) {
      name = 'claim'
      args = { id: this.targetId(client) }
      call = () => sync.mutate.claim(args)
    } else if (r < 0.78) {
      name = 'notes/insert'
      // A foreign owner now and then: the server forbids it.
      const owner = this.chance(0.1) ? `u${(client.index + 1) % this.o.clients}` : client.owner
      args = { doc: { _id: this.chance(0.05) ? this.targetId(client) : this.freshId(), owner, scope: this.pick(SCOPES), title: 'ins', n: 1 } }
      call = () => sync.collections.notes.insertAsync(args.doc)
    } else if (r < 0.92) {
      name = 'notes/update'
      const k = this.rand()
      const modifier =
        k < 0.4 ? { $inc: { n: 1 } } : k < 0.7 ? { $set: { title: `u${this.idCounter}` } } : k < 0.95 ? { $set: { scope: this.pick(SCOPES) } } : { $set: { owner: 'someone' } }
      args = { id: this.targetId(client), modifier }
      call = () => sync.collections.notes.updateAsync(args.id, modifier)
    } else {
      name = 'notes/remove'
      args = { id: this.targetId(client) }
      call = () => sync.collections.notes.removeAsync(args.id)
    }
    const before = (await this.snapshot(client)).meta.get('lastSeq') as number | undefined
    let outcome: string = 'pending'
    let value: unknown
    const promise = call().then(
      (v) => {
        outcome = 'ok'
        value = v
      },
      (e: unknown) => {
        outcome = 'error'
        value = e
      },
    )
    await settle()
    const after = (await this.snapshot(client)).meta.get('lastSeq') as number | undefined
    const seq = after !== undefined && after !== before ? after : undefined
    if (seq !== undefined && seq <= client.maxSeq) throw new Violation(`I2 ${client.name}: new seq ${seq} is not above ${client.maxSeq}`)
    const online = ONLINE.has(name)
    if (online) {
      if (seq === undefined) {
        this.note(`${tab.label} mutate ${name} ${canon(args)} → not queued (${outcome} ${errText(value)})`)
        return
      }
      const entry: Client['online'][number] = { seq, result: 'pending' }
      client.online.push(entry)
      promise.then(() => {
        if (outcome === 'ok') {
          entry.result = 'ok'
          return
        }
        entry.detail = errText(value)
        if (value instanceof SyncRejected) entry.result = 'rejected'
        else if (value instanceof SyncError && value.code === 'outcome_unknown') entry.result = 'unknown'
        else if (value instanceof SyncError && value.code === 'closed') entry.result = 'closed'
        else if (value instanceof SyncError && value.code === 'offline') entry.result = 'offline'
        else entry.result = 'other'
      })
      this.note(`${tab.label} mutate ${name} ${canon(args)} → online #${seq}`)
      this.count('online')
      return
    }
    if (outcome === 'pending') throw new Violation(`mutate ${name} did not resolve with its seq while the network is held`)
    if (seq === undefined) {
      if (outcome === 'ok') throw new Violation(`mutate ${name} resolved but nothing was queued`)
      this.note(`${tab.label} mutate ${name} ${canon(args)} → refused locally (${errText(value)})`)
      this.count('refused')
      return
    }
    if (outcome !== 'ok') throw new Violation(`mutate ${name} queued #${seq} but rejected: ${errText(value)}`)
    if (!name.startsWith('notes/') && value !== seq) throw new Violation(`mutate ${name} resolved with ${String(value)}, queued #${seq}`)
    client.obligations.add(seq)
    this.count('queued')
    this.note(`${tab.label} mutate ${name} ${canon(args)} → #${seq}`)
  }

  async stepPull(): Promise<void> {
    const picked = this.randomTab()
    if (!picked) return
    const { tab } = picked
    tab.sync!.pull().catch(() => {})
    this.note(`${tab.label} pull`)
  }

  async stepPush(): Promise<void> {
    const picked = this.randomTab()
    if (!picked) return
    const { tab } = picked
    tab.sync!.push().catch(() => {})
    this.note(`${tab.label} push`)
  }

  async stepRelease(): Promise<void> {
    const order = [...this.parked].sort((a, b) => a.stamp - b.stamp)
    const p = this.o.faults.reorder ? this.pick(order) : order[0]
    let how: 'deliver' | 'drop-request' | 'drop-response' = 'deliver'
    const r = this.rand()
    if (!this.quiet) {
      if (r < this.o.faults.dropRequest) how = 'drop-request'
      else if (r < this.o.faults.dropRequest + this.o.faults.dropResponse) how = 'drop-response'
      if (p.op === 'push' && how !== 'drop-request' && this.chance(this.o.faults.serverRetry)) this.failNextHandler = true
    }
    await this.release(p, how)
  }

  async release(p: Parked, how: 'deliver' | 'drop-request' | 'drop-response'): Promise<void> {
    this.parked.splice(this.parked.indexOf(p), 1)
    const crash = this.failNextHandler ? ' +crash' : ''
    this.note(`release c${p.client} ${p.label} ${how}${crash}`)
    this.count(`release:${how}`)
    this.serverClock.t += 10
    await p.transport.release(p.id, how)
    this.failNextHandler = false
  }

  async stepScopes(): Promise<void> {
    const picked = this.randomTab()
    if (!picked) return
    const { tab } = picked
    tab.scopes = this.chance(0.1) ? [] : this.randomScopes()
    tab.sync!.scopes('notes').set(tab.scopes)
    this.note(`${tab.label} scopes [${tab.scopes.join(',')}]`)
  }

  async stepCloseOrOpen(): Promise<void> {
    const client = this.pick(this.clients)
    const tab = this.pick(client.tabs)
    if (tab.sync) {
      const sync = tab.sync
      tab.sync = null
      tab.ready = false
      this.note(`${tab.label} close`)
      // Not awaited: closing waits for the database, whose opening may wait for a parked round.
      sync.close().catch(() => {})
      return
    }
    this.openTab(client, tab)
    this.note(`${tab.label} open (instance ${tab.instance})`)
  }

  async stepClock(): Promise<void> {
    const picked = this.randomTab()
    if (!picked) return
    const { tab } = picked
    const by = this.chance(0.3) ? LEASE + Math.floor(this.rand() * LEASE) : Math.floor(this.rand() * 100_000)
    tab.clock.t += by
    this.note(`${tab.label} clock +${by}`)
  }

  async stepRejected(): Promise<void> {
    const client = this.pick(this.clients.filter((c) => (c.last?.rejected.length ?? 0) > 0))
    const open = this.openTabs(client).filter((t) => t.ready)
    if (open.length === 0) return
    const tab = this.pick(open)
    const row = this.pick(client.last!.rejected)
    if (this.chance(0.6)) {
      try {
        const next = await tab.sync!.rejected.retry(row.seq)
        client.obligations.delete(row.seq)
        client.obligations.add(next)
        this.note(`${tab.label} retry #${row.seq} (${row.reason.code}) → #${next}`)
      } catch (e) {
        this.note(`${tab.label} retry #${row.seq} failed: ${errText(e)}`)
      }
      return
    }
    await tab.sync!.rejected.discard(row.seq)
    client.obligations.delete(row.seq)
    this.note(`${tab.label} discard #${row.seq} (${row.reason.code})`)
  }

  // ---- quiescence ----

  /** Releases parked calls (delivered) until `done` settles and nothing is parked. */
  async drive(done: Promise<unknown>): Promise<void> {
    let finished = false
    done.then(
      () => (finished = true),
      () => (finished = true),
    )
    for (let i = 0; i < 10_000; i++) {
      await settle()
      if (this.parked.length === 0) {
        if (finished) return
        throw new Violation('quiescence: a call hangs with nothing parked')
      }
      const oldest = [...this.parked].sort((a, b) => a.stamp - b.stamp)[0]
      await this.release(oldest, 'deliver')
    }
    throw new Violation('quiescence: too many requests')
  }

  async stateKey(): Promise<string> {
    const parts: string[] = []
    for (const client of this.clients) {
      const s = await this.snapshot(client)
      parts.push(
        canon({
          table: [...s.table.entries()].sort(),
          base: s.base,
          outbox: s.outbox,
          rejected: s.rejected,
          members: s.members,
          streams: s.streams.map((r) => ({ ...r, lastPulledAt: null, lastDigestAt: null })),
        }),
      )
    }
    parts.push(canon([...(await this.serverDocs()).entries()].sort()))
    return parts.join('\n')
  }

  async quiesce(): Promise<void> {
    this.quiet = true
    this.note('--- quiescence ---')
    for (const client of this.clients) for (const tab of client.tabs) if (!tab.sync) this.openTab(client, tab)
    await this.drive(Promise.all(this.clients.flatMap((c) => c.tabs.map((t) => t.sync!.ready))))
    if (TOLERATE_NO_STREAMS(this.o)) {
      for (const client of this.clients) {
        if (client.tabs.some((t) => t.scopes.length > 0)) continue
        // Defect D2: with no active stream a round sends no request, so sent rows are never confirmed.
        const tab = client.tabs[0]
        tab.scopes = [this.pick(SCOPES)]
        tab.sync!.scopes('notes').set(tab.scopes)
        this.count('d2Tolerated')
        this.note(`${tab.label} scopes [${tab.scopes.join(',')}] (D2: no client tab had a scope)`)
      }
    }
    // Every lease stamped so far lapses: only the tabs that pull from now on hold streams.
    const t = Math.max(...this.clients.flatMap((c) => c.tabs.map((tab) => tab.clock.t))) + LEASE + 1
    for (const client of this.clients) for (const tab of client.tabs) tab.clock.t = t
    let previous = ''
    let stable = 0
    for (let round = 0; round < 40 && stable < 2; round++) {
      for (const client of this.clients) {
        for (const tab of client.tabs) {
          await this.drive(tab.sync!.pull().catch(() => {}))
          await this.checkStep()
        }
      }
      const key = await this.stateKey()
      stable = key === previous ? stable + 1 : 0
      previous = key
    }
    if (stable < 2) throw new Violation('quiescence: the state kept changing')
    await this.drive(Promise.resolve())
    await this.checkQuiet()
  }

  async checkQuiet(): Promise<void> {
    const server = await this.serverDocs()
    for (const client of this.clients) {
      const s = await this.snapshot(client)
      // Q1
      if (s.outbox.length > 0) throw new Violation(`Q1 ${client.name}: queue not empty: ${canon(s.outbox)}\n${await this.explain(client, s, '')}\n  tabs: ${client.tabs.map((t) => `${t.label}[${t.scopes}]@${t.clock.t}`).join(' ')}; lastSeq on server ${this.lastSeqOf.get(client.clientId!)}`)
      if (s.base.length > 0) throw new Violation(`Q1 ${client.name}: _base not empty: ${canon(s.base)}`)
      // Q2
      const active = new Set(client.tabs.flatMap((t) => t.scopes))
      const expected = [...server.values()].filter((d) => d.owner === client.owner && active.has(d.scope))
      for (const doc of expected) {
        if (canon(s.table.get(doc._id) ?? null) !== canon(doc)) {
          throw new Violation(`Q2 ${client.name}: doc ${doc._id} is ${canon(s.table.get(doc._id) ?? null)}, the server has ${canon(doc)}`)
        }
      }
      const shown = new Set(expected.map((d) => d._id))
      for (const [id, doc] of s.table) {
        if (shown.has(id)) continue
        // A doc outside the active scopes may linger only as long as no active stream holds it.
        const held = s.members.filter((m) => m.id === id && active.has(m.scope))
        if (held.length > 0) throw new Violation(`Q2 ${client.name}: doc ${id} ${canon(doc)} is held by active scope ${held[0].scope} but not on the server there`)
        this.count('lingering')
      }
      // Q3
      const cid = client.clientId!
      for (const seq of client.obligations) {
        const outcome = this.outcomeOf.get(`${cid}:${seq}`)
        const ok = outcome !== undefined && 'ok' in outcome
        const rejected = s.rejected.some((r) => r.seq === seq)
        if (ok === rejected) throw new Violation(`Q3 ${client.name}: #${seq} ok in the journal: ${ok}, rejected locally: ${rejected}`)
      }
      for (const entry of client.online) {
        const outcome = this.outcomeOf.get(`${cid}:${entry.seq}`)
        const kind = outcome === undefined ? 'none' : Object.keys(outcome)[0]
        const fine =
          (entry.result === 'ok' && kind === 'ok') ||
          (entry.result === 'rejected' && kind === 'rejected') ||
          (entry.result === 'unknown' && kind !== 'none') ||
          // The caller left: the row may have been cancelled, run, or dropped unsent as offline.
          entry.result === 'closed' ||
          (entry.result === 'offline' && kind !== 'ok')
        if (!fine) throw new Violation(`Q3 ${client.name}: online #${entry.seq} ended ${entry.result} (${entry.detail ?? ''}), the journal has ${kind}`)
        this.count(`online:${entry.result}`)
      }
    }
    // Q4
    for (const [key, n] of this.calls) {
      if (this.o.faults.serverRetry === 0 && n > 1) throw new Violation(`Q4 handler ran ${n} times for ${key}`)
      if ((this.successes.get(key) ?? 0) > 1) throw new Violation(`Q4 handler succeeded ${this.successes.get(key)} times for ${key}`)
    }
    // Q5
    const model = new Map<string, Note>()
    for (const entry of this.log) {
      if (entry.kind === 'put') model.set(entry.doc._id, structuredClone(entry.doc))
      else if (entry.kind === 'remove') model.delete(entry.id)
      else {
        try {
          serverEffect(model, entry.owner, entry.name, entry.args)
        } catch (e) {
          throw new Violation(`Q5: ${entry.clientId}:${entry.seq} ${entry.name} is ok in the journal, but the model rejects it: ${errText(e)}`)
        }
      }
    }
    const ids = new Set([...model.keys(), ...server.keys()])
    for (const id of [...ids].sort()) {
      if (canon(model.get(id) ?? null) !== canon(server.get(id) ?? null)) {
        throw new Violation(`Q5: doc ${id} on the server is ${canon(server.get(id) ?? null)}, the model says ${canon(model.get(id) ?? null)}`)
      }
    }
    this.count('serverDocs', server.size)
  }

  async dispose(): Promise<void> {
    const closing = this.clients.flatMap((c) => c.tabs.map((t) => t.sync?.close().catch(() => {})))
    for (let i = 0; i < 1000; i++) {
      await settle().catch(() => {})
      if (this.parked.length === 0) break
      for (const p of [...this.parked]) await this.release(p, 'drop-request').catch(() => {})
    }
    await Promise.all(closing)
    for (const client of this.clients) {
      client.inspector?.close()
      await settle().catch(() => {})
      await Dexie.delete(client.name).catch(() => {})
    }
  }
}

let runCounter = 0

function errText(e: unknown): string {
  if (e instanceof SyncRejected) return `SyncRejected(${e.reason.code})`
  if (e instanceof SyncError) return `SyncError(${e.code}: ${e.message})`
  if (e instanceof Error) return e.message
  return String(e)
}
