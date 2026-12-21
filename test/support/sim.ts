/**
 * A deterministic simulator of the write path: several clients (each with several tabs sharing one Dexie
 * database) against one server, through gated in-process transports. Every request parks at its gate; the
 * simulator decides, from a seeded PRNG, which parked call goes next and how (delivered, request lost,
 * response lost), interleaved with mutations, rounds, server-side writes, handler crashes, scope changes,
 * tab restarts and crashes, and clock jumps. Invariants are checked after every step and once the system is quiet;
 * before quiescence, a scripted ghost probe per client (`ghostProbe`) exercises guest pulls.
 *
 * Nothing here uses `Math.random` or a real timer: idle detection counts the `setImmediate` callbacks that
 * fake-indexeddb schedules, and every clock is a simulated one.
 */
import { AsyncLocalStorage } from 'node:async_hooks'
import { appendFileSync } from 'node:fs'
import { isDeepStrictEqual } from 'node:util'
import Dexie, { type DBCore, type Middleware } from 'dexie'
import type { Collection, Db, Document, Filter } from 'mongodb'
import { createSync, type Sync } from '../../src/create-sync'
import { SyncError, SyncRejected, type DigestRequest, type DigestResponse, type PullRequest, type PullResponse, type PushRequest, type PushResponse } from '../../src/protocol'
import { createSyncServer, memoryJournal, type Journal, type MutationHandler, type Outcome, type Source, type SyncServer } from '../../src/server/index'
import { crudHandlers } from '../../src/server/crud'
import { memorySource } from '../../src/server/memory-source'
import { mongoJournal, mongoRemovals, mongoSource, tracked, writeHooks, type MongoSource, type Removals } from '../../src/server-mongo/index'
import { steppableNumbers, type Liveness, type Numbers, type SteppableNumbers } from '../../src/server-mongo/numbers'
import type { TrackedTarget } from '../../src/server-mongo/tracked'
import { HOLD_ATTEMPTS } from '../../src/server-mongo/write-hooks'
import { ACCESS_CHUNK } from '../../src/server-mongo/merge'
import { TagError } from '../../src/server-mongo/tags'
import { decode } from '../../src/wire'
import { inProcessTransport } from './in-process-transport'
import { inProcessWorker, isCall } from './in-process-worker'
import {
  LEASE,
  ONLINE,
  SCOPES,
  accessTags,
  canon,
  noteTags,
  sees,
  type Access,
  clientMutations,
  engine,
  liveAckedAt,
  notesDef,
  replayModel,
  serverEffect,
  serverResult,
  type Args,
  type Ctx,
  type Note,
  type Snapshot,
} from './sim-model'

export type SimOptions = {
  seed: number
  clients: number
  tabsPerClient: number
  steps: number
  faults: { dropRequest: number; dropResponse: number; serverRetry: number; reorder: boolean } // probabilities 0..1
  backend: 'memory' | 'mongo'
  /** The `mongo` backend: a fresh database per call (`useMongo()`). */
  mongo?: () => Db
  /**
   * Every tab runs its core in an in-process worker (`inProcessWorker`), one worker per tab. Default: on with
   * `SYNC_WORKER=1`, otherwise on even seeds.
   */
  worker?: boolean
  /**
   * Test-only breakages proving the checks catch real defects (none in normal runs):
   * - `duplicate-push`: the transport runs a delivered push's handler a second time, bypassing the journal;
   * - `future-ack`: the first pull response of a round carries a future `ackedThrough` (the client's highest queued seq);
   * - `stale-ack`: a pull response carries the pages as of its request but the `ackedThrough` as of its answer;
   * - `skip-handler`: the server records `ok` for a push without running its handler;
   * - `under-ack`: pull responses carry `ackedThrough - 1`, so a delivered effect is replayed again;
   * - `fresh-result`: an online push whose `seq` is recorded `ok` (checked once the server answered, since the client
   *   never repeats an online push: a stopped one becomes a cancel) answers what running the handler again would
   *   answer, not the recorded result;
   * - `skip-guest-pull`: a pulled stream outside the tab's active scopes (a guest) is answered with an error, as if
   *   the client never pulled it as a guest;
   * - `leak-removals`: the MongoDB removal log ignores `match`, so a stream gets the removals of every scope;
   * - `skip-move-read`: the MongoDB writer of the upsert kinds (`updateOne`, `findOneAndUpdate`, `bulkWrite` with
   *   `upsert`) sees a source with no membership field, so a scope move skips the re-read and its removal event is
   *   never logged.
   */
  breakage?:
    | 'duplicate-push'
    | 'future-ack'
    | 'stale-ack'
    | 'skip-handler'
    | 'under-ack'
    | 'fresh-result'
    | 'skip-guest-pull'
    | 'leak-removals'
    | 'skip-move-read'
  /** MongoDB: the mix of the gated writes (`SimProfile`); unset fields, and gate points of `park`, keep their defaults. */
  profile?: Partial<Omit<SimProfile, 'park'>> & { park?: Partial<SimProfile['park']> }
  /**
   * MongoDB: now and then a write past the framework leaves a doc tagged under other rules (another `_tv`, tags the
   * current rules do not give), and a later step runs `retag()`. Pulls fail with `stale_rules` meanwhile. Off in
   * normal runs: it stops every pull for a while.
   */
  staleRules?: boolean
  /**
   * MongoDB: parts of the write path and of the device store replaced for one run, to prove a broken variant is
   * caught. Each factory gets the real part (per process for the numbers, removals and collection) and returns
   * what the library uses instead; the simulator's gates wrap the result. `store` is a Dexie middleware added to
   * every client database of the run.
   */
  substitute?: {
    numbers?(real: Numbers, sim: SimView): Numbers
    removals?(real: Removals, sim: SimView): Removals
    collection?(real: Collection<any>, sim: SimView): Collection<any>
    store?: Middleware<DBCore>
  }
}

/**
 * Where a gated call can park: after a number is taken or a departure recorded, before a doc write, a release or
 * a writer's own beat (the repair of a late write), before a stream is read, before the tags are stamped on a doc a
 * write hid (`settleTags`).
 */
export type GatePoint = 'take' | 'record' | 'write' | 'release' | 'beat' | 'pull' | 'tag'

/** MongoDB: how the gated writes are mixed into a run. */
export type SimProfile = {
  /**
   * The chance that a call parks at each gate point. `beat` parks a resumed writer too (its other gates pass so
   * that it runs to its end in the resume step): the process may stall again, or die, in the middle of a repair.
   * `tag` (default 0, drawn from a stream of its own): between the write that hid a doc and its tags, where other
   * writers overtake it and pulls read past it.
   */
  park: Record<GatePoint, number>
  /** Step weights: a push, a new server write, opening a parked call, a process crash, the reaper's clock moving. */
  push: number
  serverWrites: number
  /** The chance a server write moves a doc a parked pull has read to a scope the pull reads next. */
  chase: number
  openPark: number
  crash: number
  reaper: number
  /**
   * Step weight of a stall: a server process holding parked writers pauses (it neither beats nor runs its calls)
   * while the others' clock moves past the liveness window, so the reaper removes its numbers; a later step
   * resumes it (its heartbeat first, then its writers). Default 0.
   */
  stall: number
  /** Server writes pick among the first `hot` docs of an owner (0: any of them), for writers on the same docs. */
  hot: number
  /**
   * The chance that a server write's take commits and its reply is lost (a failover): the driver throws
   * (`SimTransient`), and the number is in flight with nobody holding it. Default 0.
   */
  lostTake: number
  /**
   * The chance that each step of a server write's repair of a late write (its fresh take, its beat, its stamp)
   * fails as in a failover (`SimTransient`); a stamp fails before or after it landed. The repair then waits for its
   * process's heartbeat. Default 0.
   */
  repairFault: number
  /** Where `repairFault` applies; default all three. */
  repairFaultAt: ('take' | 'beat' | 'stamp')[]
  /**
   * The chance that the stamp of a queued repair's attempt (run by its process's heartbeat) fails before it
   * lands: the repair waits for the next tick, its numbers held meanwhile. Default 0.
   */
  deferredFault: number
  /**
   * Step weight of a server write that changes what decides access (`stepAccessWrite`): a doc moves to another
   * client's owner, is shared (`$push`/`$pull` on a list of owners), made public or private, or a write the rules
   * refuse (a value no rule can read). Default 0.
   */
  accessWrites: number
  /** Step weight of a client given or denied a tag between its rounds (`stepGrant`). Default 0. */
  grants: number
}

const DEFAULT_PROFILE: SimProfile = {
  park: { take: 0.25, record: 0.3, write: 0.3, release: 0.6, beat: 0.5, pull: 0.15, tag: 0 },
  push: 10,
  serverWrites: 8,
  chase: 0,
  openPark: 8,
  crash: 1,
  reaper: 1,
  stall: 0,
  hot: 0,
  lostTake: 0,
  repairFault: 0,
  repairFaultAt: ['take', 'beat', 'stamp'],
  deferredFault: 0,
  accessWrites: 0,
  grants: 0,
}

/** The access changes of a run (`SimOptions.profile`): the steps, and the window between a hiding write and its tags. */
export const ACCESS_PROFILE: NonNullable<SimOptions['profile']> = { accessWrites: 5, grants: 2, park: { tag: 0.5 } }

/** A driver error of a failover the simulator injects (`SimProfile.lostTake`, `repairFault`): a server write may end in it. */
export class SimTransient extends Error {
  override name = 'MongoNetworkError'
  constructor(what: string) {
    super(`sim: ${what} (connection lost)`)
  }
}

/** What a substitute (`SimOptions.substitute`) may look at. */
export type SimView = {
  /** The database of the run. */
  db: Db
  /**
   * The writer the current call belongs to (one object per writer): `n` is the change number it holds now, `kind`
   * `server` for a server write (one a process may end in an error).
   */
  writer(): { readonly n?: number; readonly kind: string } | undefined
  /** The numbers held by parked writers whose doc write has not landed under them yet. */
  unwritten(): number[]
  /** The tags the source's rules give a doc (throws `TagError` on a value no rule can read). */
  docTags(doc: Record<string, unknown>): string[]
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
const realWaitFor = Dexie.waitFor
/**
 * Worker mode: the waits of workers for their page inside a transaction (`Dexie.waitFor` in the host). Dexie
 * keeps the transaction alive with a request per turn, so the system never looks idle while one lasts.
 */
const pageWaits = new Set<Promise<unknown>>()

/**
 * Counts the `setImmediate` callbacks still due, so the simulator can tell when every async chain is parked or
 * done, and tracks the waits of workers for their page (`pageWaits`).
 */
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
    Dexie.waitFor = ((what: PromiseLike<unknown>, timeout?: number) => {
      // The host waits for a plain promise (its run queue), which settles once the page answered or the wait timed out.
      const waited = Promise.resolve(what).then(
        () => {},
        () => {},
      )
      pageWaits.add(waited)
      void waited.then(() => pageWaits.delete(waited))
      return realWaitFor(what, timeout)
    }) as typeof Dexie.waitFor
  }
  return () => {
    if (--installed > 0) return
    globalThis.setImmediate = realSetImmediate
    Dexie.waitFor = realWaitFor
  }
}

/**
 * Waits until no IndexedDB work is due: every promise chain is now parked at a gate or finished. While a worker
 * waits for its page, its transaction is busy by design: settle waits for those waits to end (each is bounded by
 * its applyTimeout) without counting turns, so how many turns fit in a wait (the speed of the machine) never
 * decides whether the system went idle.
 */
async function settle(): Promise<void> {
  let quiet = 0
  for (let i = 0; i < 1_000_000; i++) {
    if (pageWaits.size > 0) {
      await Promise.all([...pageWaits])
      quiet = 0
      continue
    }
    await new Promise<void>((resolve) => realSetImmediate(resolve))
    if (pendingImmediates === 0) {
      if (++quiet >= 3) return
    } else quiet = 0
  }
  throw new Error('settle: the system never went idle')
}


class Violation extends Error {}

/**
 * Worker mode: how long a worker waits for its page inside a transaction while `stepUnresponsive` drops
 * messages (ms); otherwise it waits the default 5000 ms, which no GC pause reaches. The one real timer the
 * steps await: `stepUnresponsive` waits for it (a close with a parked call also meets the default one, which
 * outlasts nothing the steps check).
 */
const APPLY_TIMEOUT = 100


// ---------------------------------------------------------------------------------------------------------
// The simulation

type Gated = ReturnType<typeof inProcessTransport<Ctx>>
type Parked = { transport: Gated; id: number; op: string; stamp: number; client: number; tab: string; label: string; seq?: number }
type AnySync = Sync<{ notes: typeof notesDef }, typeof clientMutations>

type Tab = {
  label: string
  sync: AnySync | null
  transport: Gated
  /** Worker mode: the worker of the current instance. */
  worker: ReturnType<typeof inProcessWorker> | null
  /** Worker mode: whether a message between the page and the worker is lost (`stepUnresponsive`). */
  drop: ((message: any, from: 'page' | 'worker') => boolean) | null
  clock: { t: number }
  scopes: string[]
  instance: number
  /** The instance finished opening its database. */
  ready: boolean
  /** Counts scope changes, so a watched round knows its keys stayed the same. */
  epoch: number
}

/**
 * A round G1 checks once it ends: started by `pull()` after the watch was taken, so it reads the server as of
 * then or later. `gone`: docs its own streams held then that the server already showed this client in no scope.
 * `tainted`: why the round proves nothing (a lost or failed request, a server stream error, a scope or clock
 * change, the instance gone); a round that then resolves anyway was cut short.
 */
type Watch = {
  client: Client
  tab: Tab
  sync: AnySync
  transport: Gated
  epoch: number
  clock: number
  order: number
  gone: string[]
  /** Docs some queued mutation named while the round ran. */
  touched: Set<string>
  /** Streams pulled outside the tab's own scopes. */
  guests: number
  requests: number
  tainted: string | null
  state: 'running' | 'done' | 'failed'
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
  /** `value`: what an `ok` call resolved with (its `result`), for Q6. */
  online: { seq: number; result: 'pending' | 'ok' | 'rejected' | 'unknown' | 'closed' | 'offline' | 'other'; detail?: string; value?: unknown }[]
  last: Snapshot | null
  /** The R6b limits (value → where it comes from) the library may have last rebased with; see `checkStep`. */
  candidates: Map<number, string> | null
  /** Docs `stepResync` deleted from local storage: I3m skips them. */
  lost: Set<string>
  /** O1: the queue row each mutation of a step got (by seq), until it leaves the queue for good. */
  queued: Map<number, { name: string; args: string; online: boolean }>
  /** N2: the highest number the client ever held of each doc. */
  heldN: Map<string, number>
  /** What the client may see now (`Ctx.owners`, `Ctx.reader`): every transport's ctx reads it. */
  access: { owners: string[]; reader: boolean }
  /**
   * MongoDB: the access (`accessKey`) each pull response was read under, by `stream key|checkpoint`: a stream whose
   * checkpoint was read under another access than the client's now has not been reset yet (I3m waits for it).
   */
  readUnder: Map<string, string>
  /** Its access changed at least once (`stepGrant`). */
  accessChanged: boolean
}

/** `version`: the memory source's checkpoint at the finish (null on MongoDB); `order`: the history position. */
type FinishEntry = { clientId: string; seq: number; outcome: Outcome; version: number | null; order: number }
type LogEntry =
  /** `access`: what the caller saw when its handler ran (CRUD writes reach only those docs). */
  | { kind: 'mutation'; owner: string; access: Access; name: string; args: Args; clientId: string; seq: number }
  | { kind: 'put'; doc: Note }
  | { kind: 'remove'; id: string }
  /** Where a handler's writes happened (`client:seq`); its finish (`ok`) turns the last one into the mutation. */
  | { kind: 'slot'; key: string }

export async function runSim(o: SimOptions): Promise<SimResult> {
  if (o.backend === 'mongo' && !o.mongo) throw new Error('the mongo backend needs `mongo`, a database factory')
  const uninstall = installImmediateCounter()
  const warn = console.warn
  const stats: Record<string, number> = {}
  const count = (k: string, by = 1) => (stats[k] = (stats[k] ?? 0) + by)
  console.warn = () => count('warnings')
  const store = o.substitute?.store
  const addon = (db: Dexie) => {
    if (store && db.name.startsWith('sim-')) db.use(store)
  }
  if (store) Dexie.addons.push(addon)
  const steps: string[] = []
  const sim = new Simulation(o, steps, count)
  try {
    await sim.run()
    return { steps, stats }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    const tail = steps.slice(-60).join('\n')
    const wrapped = new Error(`sim seed ${o.seed} failed at step ${steps.length}: ${message}\n--- last steps ---\n${tail}`)
    // `violation`: an invariant broke (anything else is a defect of the simulator or of the run).
    Object.assign(wrapped, { steps, violation: error instanceof Violation })
    throw wrapped
  } finally {
    await sim.dispose().catch(() => {})
    if (store) Dexie.addons.splice(Dexie.addons.indexOf(addon), 1)
    console.warn = warn
    uninstall()
  }
}

// ---------------------------------------------------------------------------------------------------------
// Backends: the server side behind the sync server

/** The source, the journal, and a god's-eye view of the server docs with writes the clients learn about by pulling. */
type Backend = {
  source: Source<Ctx>
  journal: Journal
  init(): Promise<void>
  docs(): Promise<Map<string, Note>>
  put(doc: Note): Promise<void>
  remove(id: string): Promise<void>
  /** The memory source's checkpoint now, for I3's checkpoint check; null where checkpoints are not counters. */
  version(): Promise<number | null>
  dispose(): Promise<void>
}

function memoryBackend(clock: { t: number }): Backend {
  // In memory a client sees its own docs only: no access changes run here.
  const source = memorySource<Ctx, Note>({
    visible: (ctx, scope, doc) => ctx.god === true || (doc.owner === ctx.owner && doc.scope === scope),
    owns: (ctx, doc) => doc.owner === ctx.owner,
    modify: (doc, m) => engine.modify(doc, m),
  })
  const god: Ctx = { owner: '', owners: [], god: true }
  let version = 0
  return {
    source,
    journal: memoryJournal({ now: () => clock.t }),
    async init() {},
    async docs() {
      const r = await source.pull(god, { scope: null, checkpoint: null, limit: 1e9 })
      const docs = new Map<string, Note>()
      for (const c of r.changes) if ('doc' in c) docs.set(c.id, c.doc as Note)
      return docs
    },
    async put(doc) {
      source.put(doc)
    },
    async remove(id) {
      source.remove(id)
    },
    async version() {
      const r = await source.pull(god, { scope: null, checkpoint: version, limit: 1e9 })
      version = r.checkpoint as number
      return version
    },
    async dispose() {},
  }
}

/** Server time of the MongoDB backend: far ahead of the real clock, so no TTL index ever expires a record. */
const MONGO_EPOCH = Date.UTC(2100, 0, 1)
/**
 * The old `lagMs` of mongoSource (0.8), which ordered reads by time. Reads go by change number now and the clock
 * orders nothing; the clock steps and skews built on it are kept so seed histories stay as they are.
 */
const LAG = 10_000

type StoredNote = Note & { updatedAt: Date; _tags?: string[]; _tv?: number }
/** A doc a write hid (`~retag`) until it is tagged: no one sees it. */
const hidden = (d: Record<string, unknown>) => Array.isArray(d._tags) && d._tags.includes('~retag')
/** `tracked()` takes driver filters, whose default typing wants an ObjectId `_id`. */
const byId = (id: string): Filter<any> => ({ _id: id })
type MongoBackend = Backend & {
  raw: Collection<StoredNote>
  source: MongoSource<Ctx, Note>
  /** An update by modifier through `tracked()` (or the write hooks around a driver call), of a kind `writeRand` picks. */
  modify(id: string, modifier: Document): Promise<void>
  /** A write the rules refuse before anything is written: an insert, or a replace of `id`, of `doc`. */
  refused(kind: 'insert' | 'replace', doc: Record<string, unknown>): Promise<void>
}

/** 250 access values, three chunks of `ACCESS_CHUNK`: the owner in the middle of the second, the rest hold no docs. */
function wideAccess(owner: string): string[] {
  const list = Array.from({ length: 249 }, (_, k) => `${owner}~${String(k).padStart(3, '0')}`)
  list.splice(ACCESS_CHUNK * 1.5, 0, owner)
  return list
}

/** What a process writes through: its numbers, the removal log and the notes collection, each gated. */
type Parts = { numbers: Numbers; removals: Removals; collection: Collection<StoredNote> }

/**
 * `mongoSource` with tag rules: the access rule on `owner` (the values `ctx.owners`; `wideAccess` for the wide
 * client, read in chunks) and the tag `public` of a doc with `pub` for a `ctx.reader`. Scopes by filter with
 * `snapshotIndex: { scope: 1, title: 1 }` (a title is a string or a number), the removal log narrowed by
 * `membershipFields: ['scope']`, `mongoJournal`, CRUD writes, every clock the simulator's. Writes go through
 * `tracked()`, or through `writeHooks` around driver calls when `hooked()` says so; `raw` bypasses both.
 * `narrowed(n)` counts removal events a read left out because of its `match`; `leak` reads the log without it.
 * The source writes (CRUD) through the parts of the app process `app`; `put` and `remove` through those of the
 * process the current writer runs on (`parts()`, null for the app process).
 */
function mongoBackend(
  db: Db,
  raw: Collection<StoredNote>,
  log: Removals,
  clock: { t: number },
  hooked: () => boolean,
  o: {
    leak: boolean
    narrowed(n: number): void
    /** Picks the kind of a `tracked()` write, from its own stream. */
    writeRand: () => number
    skipMoveRead: boolean
    count(k: string): void
    app: Parts
    parts(): Parts | null
  },
): MongoBackend {
  const removals: Removals = {
    ...o.app.removals,
    async read(collection, access, r) {
      const { match, roots: _roots, ...unmatched } = r
      if (o.leak) return log.read(collection, access, unmatched)
      const page = await log.read(collection, access, r)
      if (!match) return page
      const all = await log.read(collection, access, unmatched)
      const kept = new Set(page.ids)
      o.narrowed(all.ids.filter((id) => !kept.has(id)).length)
      return page
    },
  }
  const numbers = o.app.numbers
  const source = mongoSource<Ctx, Note>({
    collection: o.app.collection,
    access: [{ field: 'owner', values: (ctx) => ctx.owners }],
    tags: { of: (d) => (d.pub ? ['public'] : []), fields: ['pub'], values: (ctx) => (ctx.reader ? ['public'] : []) },
    scope: (s) => {
      if (!SCOPES.includes(s)) throw new SyncError('invalid_scope', `unknown scope: ${s}`)
      return { scope: s }
    },
    snapshotIndex: { scope: 1, title: 1 },
    // `_n` left out by `fields` still reaches the clients: rows apply by it.
    fields: { updatedAt: 0, _n: 0 },
    membershipFields: ['scope'],
    removals,
    numbers,
    now: () => clock.t,
    writes: { allow: () => true },
  })
  const journalCollection = db.collection('sync-journal')
  const journal = mongoJournal(journalCollection, { now: () => clock.t })
  /** The source as the current writer's process writes through it. */
  const target = (): TrackedTarget => {
    const parts = o.parts()
    return parts ? { ...source, options: { ...source.options, ...parts } } : source
  }
  /**
   * An application's own write layer: driver calls on the collection, with the `tracked()` rules as hooks around
   * them: a number, the doc read, its departure logged first, the write conditional on the number read, the tags of
   * a doc the write hid stamped before the number goes. No doc: `insert` is inserted (none: nothing is written).
   */
  const hookedUpdate = async (t: TrackedTarget, _id: string, modifier: Document, insert?: Note) => {
    const hooks = writeHooks(t)
    const coll = t.options.collection as Collection<StoredNote>
    const ticket = await hooks.begin()
    try {
      for (;;) {
        const before = await coll.findOne(byId(_id), { projection: hooks.projection })
        if (!before) {
          if (!insert) return
          const stamped = hooks.insert(insert, ticket)
          ticket.assertAlive([_id])
          await coll.insertOne(stamped as StoredNote)
          hooks.inserted(stamped)
          return
        }
        await ticket.ahead([before as Note])
        if (hooks.moves(modifier, before as Note)) await hooks.leaving([before as Note], ticket)
        ticket.assertAlive([_id])
        const after = await coll.findOneAndUpdate({ ...byId(_id), ...hooks.unchanged(before as Note) }, hooks.update(modifier, ticket, before as Note), {
          projection: hooks.projection,
          returnDocument: 'after',
        })
        if (!after) continue
        // A write that can change the tags, or met a doc tagged under other rules, hid the doc: tagged before the number goes.
        const tags = hooks.retags(modifier, before as Note) ? await hooks.settleTags(_id, ticket) : null
        hooks.updated([before as Note], [{ ...after, ...tags } as Note])
        return
      }
    } finally {
      await ticket.release()
    }
  }
  return {
    source,
    journal,
    raw,
    async modify(id, modifier) {
      const t = target()
      if (hooked()) return hookedUpdate(t, id, modifier)
      const kind = Math.floor(o.writeRand() * 3)
      if (kind === 0) {
        await tracked(t).updateOne(byId(id), modifier)
        return
      }
      if (kind === 1) {
        o.count('findAndUpdateWrite')
        await tracked(t).findOneAndUpdate(byId(id), modifier, { returnDocument: 'after' })
        return
      }
      o.count('bulkWrite')
      await tracked(t).bulkWrite([{ updateOne: { filter: byId(id), update: modifier } }])
    },
    async refused(kind, doc) {
      const w = tracked(target())
      if (kind === 'insert') await w.insertOne(doc as Note)
      else await w.replaceOne(byId(doc._id as string), doc as Note)
    },
    async init() {
      for (const key of source.requiredIndexes()) await raw.createIndex(key)
      await journalCollection.createIndexes(journal.requiredIndexes())
      await log.ensureIndexes()
      await numbers.ensureIndexes()
    },
    async docs() {
      const docs = new Map<string, Note>()
      // As the clients get them: without `updatedAt` (left out by `fields`) and the tags, with `_n`.
      for (const d of await raw.find({}).sort({ _id: 1 }).toArray()) {
        if (hidden(d)) continue
        const { updatedAt: _, _tags: __, _tv: ___, ...doc } = d as StoredNote
        docs.set(doc._id, doc as Note)
      }
      return docs
    },
    async put(doc) {
      const { _id, ...rest } = doc
      const t = target()
      if (hooked()) return hookedUpdate(t, _id, { $set: rest }, doc)
      // A quarter the plain update-or-insert, the rest equally replace, upsert, findOneAndUpdate, bulkWrite.
      const kind = Math.floor(o.writeRand() * 16)
      if (kind < 4) {
        const w = tracked(t)
        if ((await w.updateOne(byId(_id), { $set: rest })) === 0) await w.insertOne(doc)
        return
      }
      if (kind < 7) {
        o.count('replaceWrite')
        const w = tracked(t)
        if ((await w.replaceOne(byId(_id), doc)) === 0) await w.insertOne(doc)
        return
      }
      // The upsert kinds' writer: with `skip-move-read`, a copy of the source that knows no membership field, so a
      // scope move looks harmless to `moves`, the re-read is skipped and the move is never logged. Pulls are still
      // served by the real source.
      const writer = o.skipMoveRead ? tracked({ ...t, options: { ...t.options, membershipFields: [] } }) : tracked(t)
      // An upsert: a tracked field (`owner`, `scope`) the write keeps goes into the filter (an insert takes it from
      // there) and out of `$set`, so a write that moves nothing has a modifier `moves` lets skip the re-read.
      // Another writer may move the doc between this read and the upsert: the upsert then fails on the duplicate
      // `_id` (as the driver would), and the simulator counts a failed server write.
      const before = await raw.findOne(byId(_id), { projection: { owner: 1, scope: 1 } })
      const filter: Record<string, unknown> = { _id }
      const set: Record<string, unknown> = { ...rest }
      for (const f of ['owner', 'scope'] as const) {
        if (before && before[f] !== doc[f]) continue
        filter[f] = doc[f]
        delete set[f]
      }
      const modifier = { $set: set }
      if (before && !writeHooks(t).moves(modifier)) o.count('skippedRead')
      if (kind < 10) {
        o.count('upsertWrite')
        await writer.updateOne(filter, modifier, { upsert: true })
        return
      }
      if (kind < 13) {
        o.count('findAndUpdateWrite')
        await writer.findOneAndUpdate(filter, modifier, { upsert: true, returnDocument: 'after' })
        return
      }
      o.count('bulkWrite')
      await writer.bulkWrite([{ updateOne: { filter, update: modifier, upsert: true } }])
    },
    async remove(id) {
      const t = target()
      if (hooked()) {
        const hooks = writeHooks(t)
        const coll = t.options.collection as Collection<StoredNote>
        const ticket = await hooks.begin()
        try {
          for (;;) {
            const before = await coll.findOne(byId(id), { projection: hooks.projection })
            if (!before) return
            await ticket.ahead([before as Note])
            await hooks.leaving([before as Note], ticket)
            ticket.assertAlive([id])
            if ((await coll.deleteOne({ ...byId(id), ...hooks.unchanged(before as Note) })).deletedCount === 0) continue
            hooks.removed([before as Note])
            return
          }
        } finally {
          await ticket.release()
        }
      }
      await tracked(t).deleteOne(byId(id))
    },
    async version() {
      return null
    },
    async dispose() {
      await db.dropDatabase()
    },
  }
}

/** The doc ids a mutation's args name. */
const idsOf = (a: Args): string[] => [a?.id, a?.doc?._id].filter((id): id is string => typeof id === 'string')

// ---------------------------------------------------------------------------------------------------------
// Gated writes (MongoDB): every write runs as a task the simulator steps

/**
 * A chain of server work the simulator drives: a released client call (a pull, a push whose handler writes), or a
 * server write. Only one task runs at a time; it runs until it parks at a gate or ends (`wake`), so every gate
 * draw and every write happens in an order the seed decides.
 */
type Task = {
  id: number
  label: string
  /** `server`: a server write on a process that may die; `handler`: a push whose handler runs; `call`: any other call. */
  kind: 'server' | 'handler' | 'call'
  proc: Proc | null
  done: Promise<void>
  finished: boolean
  /** Called once when the task parks or ends: the step that set it goes on. */
  wake: (() => void) | null
  /** The change number its writer holds now, and the one its last doc write landed under. */
  n?: number
  landedN?: number
  /** The history position of its first landing. */
  firstLanding?: number
  /** The numbers it took since a repair of its late write started (round), with the liveness at each take. */
  repairTakes?: { n: number; live: Liveness }[]
  /** The docs it writes: a server write's target, a handler's mutation's docs. No server write lands on a handler's docs while it runs. */
  ids: string[]
  /** A server bulk removal: its docs are found as it goes. */
  bulk?: true
  /** Handler: `client:seq`, and whether its first write landed (its slot in the history log). */
  key?: string
  slotted?: boolean
  /** A write that parks nowhere: it lands whole in its step (a write chasing a pull, see `SimProfile.chase`). */
  steady?: true
  /** A delivered call: the rebase its answer runs on the client (see `release`), in the step the task ends. */
  rebase?: string
  /** The history position when it last logged each doc's departure: a doc it then hides is gone from there on. */
  departed?: Map<string, number>
}

/**
 * A server process writing through its own change numbers (`steppableNumbers` with its own process id) on the
 * simulator's monotonic clock. Process 0 runs the app (pulls, handlers) and never dies; the others run the server
 * writes and may crash with writers parked inside them.
 */
type Proc = {
  id: number
  real: SteppableNumbers
  parts: Parts
  dead: boolean
  crashable: boolean
  /** Its process id in the numbers record, learnt when it dies with numbers in flight; `reaped` once they are gone. */
  by?: string
  reaped: boolean
  /** Paused (see `SimProfile.stall`): it does not beat, and its parked calls stay parked until it resumes. */
  stalled: boolean
}

type Park = { task: Task; point: GatePoint; stamp: number; step: number; open(): void; fail(e: Error): void }

/** A process that died: its calls fail from now on, its numbers stay in flight until the reaper removes them. */
class Crashed extends Error {
  constructor() {
    super('sim: the process crashed')
  }
}

/** The task each call runs in (unset outside the simulator's tasks: setup, checks, quiescence probes). */
const tasks = new AsyncLocalStorage<Task>()
/** Set inside an attempt of a queued repair (run by a process's heartbeat, outside any task). */
const deferredRuns = new AsyncLocalStorage<true>()

/** The numbers' liveness window on the simulator's monotonic clock. */
const DEAD_AFTER = 30_000
/** The processes' heartbeat: the clock moves by at most this between two beats of a process that is not stalled. */
const HEARTBEAT = DEAD_AFTER / 4

/** Collection methods that write: each parks at the `write` gate before it runs and is recorded once it landed. */
const WRITE_METHODS = new Set([
  'insertOne', 'insertMany', 'updateOne', 'updateMany', 'replaceOne', 'deleteOne', 'deleteMany',
  'findOneAndUpdate', 'findOneAndReplace', 'findOneAndDelete', 'bulkWrite',
])

/** The `_id`s a write filter pins (`_id: v`, `_id: { $in }`, through `$and`); null when it pins none. */
function pinnedIds(filter: unknown): string[] | null {
  if (!filter || typeof filter !== 'object') return null
  const f = filter as Document
  const own = typeof f._id === 'string' ? [f._id] : Array.isArray(f._id?.$in) ? (f._id.$in as unknown[]).filter((v): v is string => typeof v === 'string') : null
  if (own) return own
  if (!Array.isArray(f.$and)) return null
  for (const part of f.$and) {
    const ids = pinnedIds(part)
    if (ids) return ids
  }
  return null
}

/** The doc ids a driver write may change; null when it does not pin them. */
function writtenIds(method: string, args: unknown[]): string[] | null {
  if (method === 'insertOne') return [String((args[0] as Document)._id)]
  if (method === 'insertMany') return (args[0] as Document[]).map((d) => String(d._id))
  if (method === 'bulkWrite') {
    const ids: string[] = []
    for (const op of args[0] as Document[]) {
      const [kind, spec] = Object.entries(op)[0] as [string, Document]
      const pinned = kind === 'insertOne' ? [String(spec.document._id)] : pinnedIds(spec.filter)
      if (!pinned) return null
      ids.push(...pinned)
    }
    return ids
  }
  return pinnedIds(args[0])
}

class Simulation {
  rand: () => number
  /**
   * Its own stream, so the main stream (and the seeds that found defects) stays the same up to the first bulk
   * removal; after one, the server state and so the later draws differ.
   */
  bulkRand: () => number
  /** MongoDB: picks the kind of each `tracked()` server write (`mongoBackend.put`), apart from the main stream too. */
  writeRand: () => number
  clients: Client[] = []
  parked: Parked[] = []
  stamp = 0
  idCounter = 0
  quiet = false
  serverClock = { t: 1_000 }
  failNextHandler = false
  /** Pushes (`client:seq`) whose response was lost, to count a later delivered repeat. */
  lostResponses = new Set<string>()
  /** Client databases whose `_base` was written since the last check (from Dexie's `storagemutated`). */
  rebased = new Set<string>()
  /** `client|meta` and `client|live@tab`: which rebases the current step can have run (see `limitsOf`). */
  rebaseKinds = new Set<string>()
  /** The step only queued mutations locally (mutate, retry): its `_base` writes are no rebase. */
  localOnly = false
  onMutated = (parts: Record<string, unknown>) => {
    for (const key of Object.keys(parts)) {
      const match = /^idb:\/\/([^/]+)\/_base\//.exec(key)
      if (match) this.rebased.add(match[1])
    }
  }

  // Server side
  backend: Backend
  mongo: MongoBackend | null = null
  inner: Journal
  /**
   * Every server doc's versions in write order (`null`: gone), for I3m and the table check. `order` counts writes and
   * finishes, so a finish knows which versions it follows.
   */
  history = new Map<string, { order: number; doc: Note | null; hidden?: true }[]>()
  order = 0
  /** Docs a write bypassing `tracked()` touched: only reconciliation repairs them, so I3m skips them. */
  rawIds = new Set<string>()
  /** The history position when a mutation's last handler run started (`client:seq`), for the table check. */
  startOrder = new Map<string, number>()
  /**
   * A push whose finish the next journal `finish` for its `client:seq` holds: its handler has written, the
   * journal does not know yet. `reached` resolves once the finish waits on the gate.
   */
  nextGate: { key: string; open: () => void; opened: Promise<void>; reached: () => void; waiting: Promise<void> } | null = null
  /** Finishes held at their gate, oldest first; `done` settles with the push call. */
  gated: { key: string; label: string; open: () => void; done: Promise<void>; step: number; rebase: string | null }[] = []
  /** MongoDB: the next handler runs on an app server whose clock is behind (500 ms to half of `lagMs`). */
  skewNextHandler = false
  stepIndex = 0
  finishes: FinishEntry[] = []
  lastSeqOf = new Map<string, number>()
  outcomeOf = new Map<string, Outcome>()
  log: LogEntry[] = []
  /** `access`: what the caller saw when its handler last ran. */
  requests = new Map<string, { owner: string; name: string; args: Args; access?: Access }>()
  calls = new Map<string, number>()
  successes = new Map<string, number>()
  handlers: Record<string, MutationHandler<Ctx>> = {}
  server!: SyncServer<Ctx>
  simServer!: SyncServer<Ctx>
  /** MongoDB: the owner whose access list is `wideAccess`, on every other seed. */
  wide: string | null = null
  /**
   * `tag|scope|id` for each tag (`noteTags`) of every doc version the server ever had (raw writes too), and the tags
   * a doc tagged under other rules carried (`staleRules`): L1's history.
   */
  visible = new Set<string>()
  /** Instances thrown away without `close()` (`stepCrash`): closed only at quiescence. */
  crashed: AnySync[] = []
  /** Transports of crashed instances: every call they make is lost. */
  dead = new Set<Gated>()
  /** Rounds started by `pull()` whose end G1 checks. */
  watches: Watch[] = []
  /** A violation found inside a transport callback, thrown by the next `checkStep`. */
  pendingViolation: Violation | null = null
  /** Every tab runs its core in a worker (`SimOptions.worker`). */
  workerMode: boolean

  // MongoDB: the gated writes
  profile: SimProfile = DEFAULT_PROFILE
  /** Draws at the gates (whether to park, the order streams are read in), apart from the main stream. */
  gateRand: () => number
  /** Draws the order a stalled process resumes in, apart from the main stream (it keeps the seeds' runs as they were). */
  resumeRand: () => number
  /** Draws whether a writer's own beat parks, apart from `gateRand` (it keeps the seeds' runs as they were). */
  beatRand: () => number
  /** Draws the failover faults (`SimProfile.lostTake`, `repairFault`), apart from the others; never with both at 0. */
  faultRand: () => number
  /** Draws whether a tag stamp parks (`SimProfile.park.tag`), apart from the others; never with its chance at 0. */
  tagRand: () => number
  /**
   * MongoDB: docs hidden (`~retag`) for good, which no one sees: a write the rules refused left them hidden, or their
   * writer died or gave up between hiding them and tagging them. Each entered the history as gone; a later write
   * that tags it, or `retag()`, brings it back.
   */
  stuck = new Set<string>()
  /** MongoDB (`staleRules`): docs a write past the framework tagged under other rules, until `retag()` runs. */
  stale = new Set<string>()
  /** MongoDB: the docs hidden now by a write whose tags are not stamped yet (not `stuck`), as of the last check. */
  hiding = new Set<string>()
  /** Off: no call parks (setup, quiescence). */
  gatesOn = true
  /** Calls parked at a gate, oldest first. */
  parks: Park[] = []
  procs: Proc[] = []
  /** The monotonic clock of every process's numbers: their liveness and the reaper go by it. */
  mono = { t: 1_000 }
  taskCounter = 0
  /** Handlers running now (parked inside): no server write lands on their docs meanwhile. */
  handlerTasks = new Set<Task>()
  /** The highest number a doc write landed under, for `lateWrite`. */
  maxLanded = 0
  /**
   * Queued repairs of late writes (`Numbers.defer`). `h`: the last fresh number the repair took in its last round
   * before it was queued (none: every take failed); `from`..`to`: the history positions of the landing and
   * of the repair done (open while queued); `checking`: whether H still holds it (see `checkHolds`).
   */
  repairs: { proc: Proc; ids: string[]; h?: number; from: number; to: number; attempts: number; checking: boolean }[] = []
  /** S1: the highest `_n` each server doc had. */
  serverN = new Map<string, number>()
  /** A failure inside a task that is no broken invariant, thrown by the next `checkStep`. */
  pendingError: Error | null = null
  /** N2: the highest number each pull response delivered per doc, until the step's checks. */
  deliveries: { client: Client; key: string; checkpoint: string; docs: Map<string, number> }[] = []
  /** The pulls between stream reads: what they read so far, the scopes left (the profile's `chase`). */
  chases = new Map<Ctx, { ids: Set<string>; to: Set<string> }>()
  db: Db | null = null
  raw: Collection<StoredNote> | null = null
  removalLog: Removals | null = null
  view: SimView

  constructor(
    public o: SimOptions,
    public steps: string[],
    public count: (k: string, by?: number) => void,
  ) {
    this.rand = mulberry32(o.seed)
    this.bulkRand = mulberry32(o.seed ^ 0x5bd1e995)
    this.writeRand = mulberry32(o.seed ^ 0x2545f491)
    this.gateRand = mulberry32(o.seed ^ 0x7f4a7c15)
    this.resumeRand = mulberry32(o.seed ^ 0x1b873593)
    this.beatRand = mulberry32(o.seed ^ 0x85ebca6b)
    this.faultRand = mulberry32(o.seed ^ 0xc2b2ae35)
    this.tagRand = mulberry32(o.seed ^ 0x27d4eb2f)
    this.workerMode = o.worker ?? (process.env.SYNC_WORKER === '1' || o.seed % 2 === 0)
    this.view = {
      db: null as unknown as Db,
      writer: () => tasks.getStore(),
      unwritten: () => this.parks.filter((p) => p.task.n !== undefined && p.task.landedN !== p.task.n).map((p) => p.task.n!),
      docTags: (doc) => this.mongo!.source.rules!.docTags(doc),
    }
    if (o.backend === 'mongo') {
      this.serverClock.t = MONGO_EPOCH
      this.profile = { ...DEFAULT_PROFILE, ...o.profile, park: { ...DEFAULT_PROFILE.park, ...o.profile?.park } }
      // Every other seed, the first client reads through 250 access values.
      this.wide = o.seed % 2 === 0 ? 'u0' : null
      const hooked = () => {
        if (!this.chance(0.5)) return false
        this.count('hookedWrite')
        return true
      }
      const db = o.mongo!()
      this.db = this.view.db = db
      this.raw = db.collection<StoredNote>('notes')
      this.removalLog = mongoRemovals(db, { now: () => this.serverClock.t })
      const app = this.makeProc(false)
      this.mongo = mongoBackend(db, this.raw, this.removalLog, this.serverClock, hooked, {
        leak: o.breakage === 'leak-removals',
        narrowed: (n) => this.count('narrowedRemoval', n),
        writeRand: this.writeRand,
        skipMoveRead: o.breakage === 'skip-move-read',
        count: (k) => this.count(k),
        app: app.parts,
        parts: () => tasks.getStore()?.proc?.parts ?? null,
      })
      this.makeProc(true)
      this.makeProc(true)
      this.backend = this.mongo
    } else this.backend = memoryBackend(this.serverClock)
    this.inner = this.backend.journal
    this.buildServer()
  }

  get source(): Source<Ctx> {
    return this.backend.source
  }

  // ---- gated writes (MongoDB) ----

  /** A process with its own numbers, and its parts (as substituted, see `SimOptions.substitute`) gated. */
  makeProc(crashable: boolean): Proc {
    const db = this.profile.lostTake > 0 ? this.lossyTakes(this.db!) : this.db!
    const real = steppableNumbers(db, { monotonic: () => this.mono.t, deadAfterMs: DEAD_AFTER, heartbeatMs: HEARTBEAT, now: () => this.serverClock.t })
    const sub = this.o.substitute
    const proc = { id: this.procs.length, real, dead: false, crashable, reaped: false, stalled: false } as Proc
    proc.parts = {
      numbers: this.gatedNumbers(proc, sub?.numbers ? sub.numbers(real, this.view) : real),
      removals: this.gatedRemovals(proc, sub?.removals ? sub.removals(this.removalLog!, this.view) : this.removalLog!),
      collection: this.gatedCollection(proc, sub?.collection ? sub.collection(this.raw!, this.view) : this.raw!),
    }
    this.procs.push(proc)
    return proc
  }

  /** Inside a server write, with chance `p` (`faultRand`): a failover fault of kind `what` happens now (counted). */
  fault(what: string, p: number): boolean {
    if (p <= 0 || tasks.getStore()?.kind !== 'server' || this.faultRand() >= p) return false
    this.count(what)
    return true
  }

  /** The chance of a repair fault at `point` (`SimProfile.repairFault`, `repairFaultAt`). */
  repairFault(point: 'take' | 'beat' | 'stamp'): number {
    return this.profile.repairFaultAt.includes(point) ? this.profile.repairFault : 0
  }

  /** `db` whose numbers record's `findOneAndUpdate` (a take) may commit and lose its reply (`SimProfile.lostTake`). */
  lossyTakes(db: Db): Db {
    const sim = this
    return new Proxy(db, {
      get(d, key) {
        const v = Reflect.get(d, key)
        if (key !== 'collection') return typeof v === 'function' ? v.bind(d) : v
        return (name: string, ...rest: unknown[]) => {
          const c = d.collection(name, ...(rest as []))
          if (name !== 'sync-numbers') return c
          return new Proxy(c, {
            get(cc, k) {
              const f = Reflect.get(cc, k)
              if (typeof f !== 'function') return f
              if (k !== 'findOneAndUpdate') return f.bind(cc)
              return async (...args: unknown[]) => {
                const r = await (f as (...a: unknown[]) => Promise<unknown>).apply(cc, args)
                if (sim.fault('lostTake', sim.profile.lostTake)) throw new SimTransient('the reply of a take')
                return r
              }
            },
          })
        }
      },
    })
  }

  /**
   * `take` parks after the number is taken; `release` before the number goes (a dead process never releases);
   * `beat` (a writer's own, repairing a late write) before it is sent, and fails if the process died meanwhile.
   * With `SimProfile.repairFault`, the repair's take (one after the writer's doc landed) and its beat may fail.
   */
  gatedNumbers(proc: Proc, inner: Numbers): Numbers {
    return {
      writeTimeoutMs: inner.writeTimeoutMs,
      safe: (collection, o) => inner.safe(collection, o),
      assertAlive: (epoch) => {
        if (proc.dead) throw new Crashed()
        inner.assertAlive(epoch)
      },
      epoch: () => inner.epoch(),
      liveness: () => inner.liveness(),
      lost: (mark) => {
        const lost = inner.lost(mark)
        // A repair starts (or goes another round): the writer's takes from here are its fresh numbers.
        const task = tasks.getStore()
        if (lost && task && !deferredRuns.getStore()) task.repairTakes = []
        return lost
      },
      beat: async () => {
        this.count('repairBeat')
        await this.gate('beat', proc)
        if (this.fault('repairBeatFailed', this.repairFault('beat'))) throw new SimTransient('a repair beat')
        await inner.beat()
      },
      register: (collection, top) => inner.register(collection, top),
      defer: (job) => {
        this.count('repairQueued')
        // The docs of the late write, as its task found them (a bulk removal's as it went).
        const task = tasks.getStore()
        const last = task?.repairTakes?.at(-1)
        // A number taken before this process may have been declared dead may be reaped already (the documented limit).
        const checking = !!last && !inner.lost(last.live) && !proc.dead
        const repair = { proc, ids: task?.ids ?? [], h: last?.n, from: task?.firstLanding ?? this.order, to: Infinity, attempts: 0, checking }
        this.repairs.push(repair)
        // Handed over by a writer its process's crash woke: it dies with it (see `crashProc`).
        if (proc.dead) {
          for (const id of repair.ids) this.rawIds.add(id)
          this.count('repairDiedWithProcess')
        }
        if (task) task.repairTakes = undefined
        inner.defer({
          what: job.what,
          // Only a substitute abandons a job before the run ends: the repair is dropped, its docs left as they are.
          abandon: () => {
            if (repair.to === Infinity) repair.to = this.order
            repair.checking = false
            return job.abandon?.() ?? Promise.resolve()
          },
          run: async () => {
            repair.attempts++
            const done = await deferredRuns.run(true, () => job.run())
            // The library's bound: after it the repair holds no number.
            if (repair.attempts >= HOLD_ATTEMPTS) repair.checking = false
            if (done) {
              this.count('repairDeferredDone')
              repair.to = this.order
              repair.checking = false
            }
            return done
          },
        })
      },
      start: () => inner.start(),
      stop: () => inner.stop(),
      ensureIndexes: () => inner.ensureIndexes(),
      take: async (collection, o) => {
        if (proc.dead) throw new Crashed()
        const writer = tasks.getStore()
        if (writer?.landedN !== undefined && !writer.bulk && this.fault('repairTakeFailed', this.repairFault('take'))) throw new SimTransient('a repair take')
        const n = await inner.take(collection, o)
        const task = tasks.getStore()
        if (task) task.n = n
        if (task?.repairTakes && !deferredRuns.getStore()) task.repairTakes.push({ n, live: inner.liveness() })
        await this.gate('take', proc)
        return n
      },
      release: async (collection, n) => {
        if (proc.dead) return
        try {
          await this.gate('release', proc)
        } catch {
          return // the process died while parked: its number stays in flight
        }
        await inner.release(collection, n)
      },
    }
  }

  /** `record` parks once the departure is logged. */
  gatedRemovals(proc: Proc, inner: Removals): Removals {
    return {
      ttlDays: inner.ttlDays,
      read: (collection, access, o) => inner.read(collection, access, o),
      ensureIndexes: () => inner.ensureIndexes(),
      record: async (collection, entries, o) => {
        if (proc.dead) throw new Crashed()
        await inner.record(collection, entries, o)
        const task = tasks.getStore()
        if (task) for (const e of entries) (task.departed ??= new Map()).set(e.id, this.order)
        await this.gate('record', proc)
      },
    }
  }

  /** Every write method parks before it runs; what it changed is recorded once it landed (`landed`). */
  gatedCollection(proc: Proc, inner: Collection<any>): Collection<StoredNote> {
    const sim = this
    return new Proxy(inner, {
      get(target, prop) {
        const value = Reflect.get(target, prop, target)
        if (typeof value !== 'function') return value
        if (typeof prop !== 'string' || !WRITE_METHODS.has(prop)) return value.bind(target)
        return async (...args: unknown[]) => {
          const set = (args[1] as { $set?: Record<string, unknown> } | undefined)?.$set
          // The tags stamped on a doc a write hid (`settleTags`) park at a gate of their own (`SimProfile.park.tag`,
          // drawn from its own stream, so the runs without it keep their histories): between the hiding write and
          // the tags, other writers overtake it and pulls read.
          const tagging = prop === 'updateOne' && !!set && '_tags' in set && '_tv' in set && Object.keys(set).every((k) => ['_tags', '_tv', '_n'].includes(k))
          await sim.gate(tagging ? 'tag' : 'write', proc)
          // A late write stamped again: only the number is set, on docs still carrying the late one.
          const restamp = prop === 'updateMany' && !!set && Object.keys(set).join() === '_n'
          if (restamp) sim.count('restamped')
          const task = tasks.getStore()
          // A repair's stamp failing in a failover: before it landed, or after, its reply lost.
          const failed = restamp && sim.fault('restampFailed', sim.repairFault('stamp'))
          const afterLanding = failed && sim.faultRand() < 0.5
          if (failed && !afterLanding) throw new SimTransient('a repair stamp')
          if (restamp && deferredRuns.getStore() && sim.profile.deferredFault > 0 && sim.faultRand() < sim.profile.deferredFault) {
            sim.count('deferredStampFailed')
            throw new SimTransient('a queued repair stamp')
          }
          try {
            const result = await value.apply(target, args)
            // A stamp that moved the doc to the ticket's number: a write overtook the hiding one meanwhile.
            if (tagging && '_n' in set && (result as { matchedCount?: number }).matchedCount === 1) sim.count('retagged')
            return result
          } finally {
            await sim.landed(task, writtenIds(prop, args))
            if (afterLanding) throw new SimTransient('the reply of a repair stamp')
          }
        }
      },
    }) as Collection<StoredNote>
  }

  /**
   * A gate inside the current task: with the profile's chance it parks until a step opens it (`openPark`) or its
   * process dies (`Crashed`). Outside a task, or with the gates off, it passes; in a steady task too, but for
   * `beat` (see `SimProfile.park`).
   */
  async gate(point: GatePoint, proc: Proc | null): Promise<void> {
    // Without the tag gate a stamp passes as it did before the gate existed (the pinned seeds' histories stay).
    if (point === 'tag' && this.profile.park.tag <= 0) return
    if (proc?.dead) throw new Crashed()
    const task = tasks.getStore()
    if (!task || !this.gatesOn || (task.steady && point !== 'beat')) return
    const draw = point === 'beat' ? this.beatRand() : point === 'tag' ? this.tagRand() : this.gateRand()
    if (draw >= this.profile.park[point]) return
    await new Promise<void>((open, fail) => {
      this.parks.push({ task, point, stamp: ++this.stamp, step: this.stepIndex, open, fail })
      if (point === 'pull') this.count('pullParked')
      if (point === 'beat') this.count('beatParked')
      if (task.kind === 'handler') this.count('handlerParked')
      const wake = task.wake
      task.wake = null
      wake?.()
    })
    if (proc?.dead) throw new Crashed()
  }

  /** Runs `fn` as a task until it parks or ends. */
  async runTask(o: { kind: Task['kind']; label: string; proc?: Proc | null; ids?: string[]; bulk?: true; steady?: true }, fn: () => Promise<unknown>): Promise<Task> {
    const task: Task = { id: ++this.taskCounter, kind: o.kind, label: o.label, proc: o.proc ?? null, ids: o.ids ?? [], done: Promise.resolve(), finished: false, wake: null }
    if (o.bulk) task.bulk = true
    if (o.steady) task.steady = true
    const ready = this.untilParked(task)
    task.done = tasks
      .run(task, fn)
      .then(
        () => {},
        (e: unknown) => {
          this.pendingError ??= new Error(`task ${task.label} failed: ${errText(e)}`, { cause: e })
        },
      )
      .finally(() => {
        task.finished = true
        const wake = task.wake
        task.wake = null
        wake?.()
      })
    await ready
    return task
  }

  /** Resolves when `task` next parks or ends. */
  untilParked(task: Task): Promise<void> {
    if (task.finished) return Promise.resolve()
    return new Promise<void>((resolve) => (task.wake = resolve))
  }

  async openPark(p: Park, why = 'open'): Promise<void> {
    this.parks.splice(this.parks.indexOf(p), 1)
    this.note(`${why} ${p.task.label} at ${p.point}`)
    const ready = this.untilParked(p.task)
    p.open()
    await ready
    if (p.task.finished && p.task.rebase) this.rebaseKinds.add(p.task.rebase)
  }

  /**
   * After a write: the versions of the docs it pinned (every doc when it pinned none), read back by id, enter the
   * history where they changed; a server write's also enter the Q5 log as puts and removals, a handler's first
   * write places its mutation's slot there. S1: a server doc's number never goes down.
   */
  async landed(task: Task | undefined, ids: string[] | null): Promise<void> {
    const raw = this.raw!
    const list = ids ?? (await raw.find({}, { projection: { _id: 1 } }).toArray()).map((d) => d._id as string)
    let changed = false
    for (const id of [...new Set(list)].sort()) {
      const stored = await raw.findOne(byId(id))
      // A doc a write hid until it is tagged (`settleTags`) is no new version (no Q5 entry): the version that counts is
      // the one the tags make visible. While hidden, no one sees it: the history marks the window (`hidden`), which a
      // stamp landing before any finish takes back. Its number still never goes down (S1).
      if (stored && hidden(stored)) {
        const n = stored._n
        const was = this.serverN.get(id)
        if (typeof n === 'number') {
          if (was !== undefined && n < was) this.pendingViolation ??= new Violation(`S1 doc ${id} went from _n ${was} down to ${n} on the server (${task?.label ?? 'no task'})`)
          this.serverN.set(id, Math.max(was ?? n, n))
        }
        if (process.env.SIM_TRACE) appendFileSync(process.env.SIM_TRACE, `landed ${task?.label ?? '-'} n=${task?.n} ${id}: hidden at _n ${n}\n`)
        // A value no rule can read: the write is refused once it hid the doc, which stays hidden for good.
        if (!this.taggable(stored)) this.goneForGood(id)
        else if (!this.stuck.has(id) && !this.history.get(id)?.at(-1)?.hidden) {
          // The window opens where the writer logged the departure, before the hiding write: a reader may drop
          // the doc from there on (the tags the stamp sets may show it again).
          const at = task?.departed?.get(id)
          const tail = this.history.get(id)?.at(-1)?.order ?? -1
          this.pushVersion(id, null, true, at !== undefined && at + 0.5 > tail ? at + 0.5 : undefined)
        }
        changed = true
        continue
      }
      this.stuck.delete(id)
      let doc: Note | null = null
      if (stored) {
        const { updatedAt: _, _tags: __, _tv: ___, ...rest } = stored as StoredNote
        doc = rest as Note
      }
      // A hidden window stays in the history once the tags land: a reader that dropped the doc on its departure
      // may hold it again only after its next finish (the stamp moves it past that reader's checkpoint).
      const versions = this.history.get(id)
      const last = this.lastTagged(id)
      if (process.env.SIM_TRACE) appendFileSync(process.env.SIM_TRACE, `landed ${task?.label ?? '-'} n=${task?.n} ${id}: ${canon(last)} → ${canon(doc)}\n`)
      // A window a finish saw ends with this version, whatever it holds.
      if (canon(last) === canon(doc) && !versions?.at(-1)?.hidden) continue
      changed = true
      // What decides access changed (coverage).
      if (last && doc && typeof last.owner === 'string' && typeof doc.owner === 'string' && last.owner !== doc.owner) this.count('ownerMoved')
      if (last && doc && !last.pub && doc.pub) this.count('madePublic')
      if (last && doc && last.pub && !doc.pub) this.count('madePrivate')
      const n = (doc as { _n?: unknown } | null)?._n
      // A removed doc's lifetime ends: one inserted again under its id may carry a lower number (a writer that
      // took it earlier), which stays in flight until it lands, so no reader passes it.
      if (!doc) this.serverN.delete(id)
      if (typeof n === 'number') {
        const was = this.serverN.get(id)
        if (was !== undefined && n < was) this.pendingViolation ??= new Violation(`S1 doc ${id} went from _n ${was} down to ${n} on the server (${task?.label ?? 'no task'})`)
        this.serverN.set(id, Math.max(was ?? n, n))
      }
      this.recordVersion(id, doc)
      if (task?.kind !== 'handler') this.log.push(doc ? { kind: 'put', doc: structuredClone(doc) } : { kind: 'remove', id })
    }
    if (!changed || !task) return
    if (task.n !== undefined) {
      if (task.n < this.maxLanded) this.count('lateWrite')
      this.maxLanded = Math.max(this.maxLanded, task.n)
      task.landedN = task.n
      task.firstLanding ??= this.order
    }
    if (task.kind === 'handler' && !task.slotted) {
      task.slotted = true
      this.log.push({ kind: 'slot', key: task.key! })
    }
  }

  /** Whether the rules can tag a stored doc (a value no rule can read throws `TagError`). */
  taggable(stored: Record<string, unknown>): boolean {
    try {
      this.mongo!.source.rules!.docTags(stored)
      return true
    } catch (e) {
      if (e instanceof TagError) return false
      throw e
    }
  }

  /**
   * A doc stays hidden (`~retag`) for good: no one sees it until a write tags it again, so the history and the Q5
   * log take it as gone. Its number stays (S1 goes on when it is back).
   */
  goneForGood(id: string): void {
    if (this.stuck.has(id)) return
    this.stuck.add(id)
    this.count('stuckHidden')
    const was = this.lastTagged(id)
    const tail = this.history.get(id)?.at(-1)
    if (was === null && !tail?.hidden) return
    this.recordVersion(id, null)
    if (was !== null) this.log.push({ kind: 'remove', id })
  }

  /** The last version of a doc the tags made visible (or its removal), past any hidden window. */
  lastTagged(id: string): Note | null {
    const versions = this.history.get(id) ?? []
    for (let i = versions.length - 1; i >= 0; i--) if (!versions[i].hidden) return versions[i].doc
    return null
  }

  /** Whether one of `ids` is stored with a value no rule can read. */
  async unreadable(ids: string[]): Promise<boolean> {
    for (const id of ids) {
      const stored = await this.raw!.findOne(byId(id))
      if (stored && !this.taggable(stored)) return true
    }
    return false
  }

  /** The docs hidden now (`~retag`) whose tags a live writer is still to stamp: hidden, but not for good. */
  async hiddenInFlight(): Promise<Set<string>> {
    const docs = await this.raw!.find({ _tags: '~retag' }, { projection: { _id: 1 } }).toArray()
    return new Set(docs.map((d) => d._id as string).filter((id) => !this.stuck.has(id)))
  }

  /** The docs of `ids` a writer left hidden when it died or gave up: hidden for good (see `goneForGood`). */
  async leftHidden(ids: string[]): Promise<void> {
    if (!this.raw) return
    for (const d of await this.raw.find({ _id: { $in: ids }, _tags: '~retag' }, { projection: { _id: 1 } }).sort({ _id: 1 }).toArray()) {
      this.goneForGood(d._id as string)
    }
  }

  /**
   * Before a handler runs: the parked server writes on its docs (and the bulk removals) go to their end, so no
   * server write lands on a doc between the handler's read and its write.
   */
  async drainFor(ids: string[]): Promise<void> {
    for (;;) {
      const p = this.parks.find((q) => q.task.kind === 'server' && (q.task.bulk || q.task.ids.some((id) => ids.includes(id))))
      if (!p) return
      this.count('handlerWaited')
      // A stalled process resumes first: its writers go on with its heartbeat behind them.
      if (p.task.proc?.stalled) {
        await this.resumeProc(p.task.proc)
        continue
      }
      await this.openPark(p, 'drain')
    }
  }

  /** Docs no server write may pick now: those of the handlers running. */
  busyIds(): Set<string> {
    return new Set([...this.handlerTasks].flatMap((t) => t.ids))
  }

  /**
   * The source as the sync server reads it: the streams of one request are read one at a time, in an order the
   * gate draws decide, each after the `pull` gate. A stream read after a parked one sees the writes made meanwhile.
   */
  servedSource(): Source<Ctx> {
    const source = this.source
    type Item = { req: Parameters<Source<Ctx>['pull']>[1]; ctx: Ctx; resolve(v: Awaited<ReturnType<Source<Ctx>['pull']>>): void; reject(e: unknown): void }
    /** The stream reads of the request being gathered: they all arrive in one turn. */
    const gathering: { items: Item[] | null } = { items: null }
    const run = async (items: Item[]) => {
      const order = [...items]
      for (let i = order.length - 1; i > 0; i--) {
        const j = Math.floor(this.gateRand() * (i + 1))
        ;[order[i], order[j]] = [order[j], order[i]]
      }
      for (const item of order) {
        // With the profile's `chase`: the docs a request's reads delivered, for a server write to move to a scope
        // it reads later (its stream reads may come in several turns; the request's context ties them).
        const chase = this.chases.get(item.ctx)
        try {
          await this.gate('pull', null)
          const page = await source.pull(item.ctx, item.req)
          for (const c of page.changes) if ('doc' in c) chase?.ids.add(c.id)
          item.resolve(page)
        } catch (e) {
          item.reject(e)
        } finally {
          chase?.to.delete(item.req.scope as string)
          if (chase?.to.size === 0) this.chases.delete(item.ctx)
        }
      }
    }
    return {
      ...source,
      pull: (ctx, req) =>
        new Promise((resolve, reject) => {
          let items = gathering.items
          if (!items) {
            const started: Item[] = []
            items = gathering.items = started
            queueMicrotask(() => {
              gathering.items = null
              void run(started)
            })
          }
          items.push({ ctx, req, resolve, reject })
          const chase = this.chases.get(ctx) ?? { ids: new Set<string>(), to: new Set<string>() }
          chase.to.add(req.scope as string)
          this.chases.set(ctx, chase)
        }),
    }
  }

  /** The parked calls of `proc` fail: it died. Its writers stop for good; their numbers stay in flight. */
  async crashProc(proc: Proc): Promise<void> {
    proc.dead = true
    const victims = this.parks.filter((p) => p.task.proc === proc)
    this.note(`process p${proc.id} crashes (${victims.map((p) => `${p.task.label} at ${p.point}`).join(', ') || 'idle'})`)
    this.count('writerCrash', victims.length)
    // Its process id, as its numbers in flight carry it: the reaper's work is seen by them going.
    const held = new Set(victims.map((p) => p.task.n).filter((n) => n !== undefined))
    const record = await this.db!.collection<{ _id: string; pending?: { n: number; by: string }[] }>('sync-numbers').findOne({ _id: 'notes' })
    proc.by = record?.pending?.find((p) => held.has(p.n))?.by
    // A queued repair dies with its process (the documented limit): its late docs wait for reconciliation.
    for (const r of this.repairs) {
      if (r.proc !== proc || r.to !== Infinity) continue
      for (const id of r.ids) this.rawIds.add(id)
      r.checking = false
      this.count('repairDiedWithProcess')
    }
    for (const p of victims) {
      this.parks.splice(this.parks.indexOf(p), 1)
      const ready = this.untilParked(p.task)
      p.fail(new Crashed())
      await ready
    }
    // A writer that died between hiding a doc and tagging it: the doc stays hidden until `retag()`.
    await this.leftHidden(victims.flatMap((p) => p.task.ids))
    this.makeProc(true)
  }

  /**
   * The processes' clock moves by `by`, a heartbeat at a time: at each, every live process that is not stalled
   * beats and runs its reaper pass. A stalled one neither beats nor reaps.
   */
  async reap(by: number): Promise<void> {
    for (let left = by; left > 0; left -= HEARTBEAT) {
      this.mono.t += Math.min(left, HEARTBEAT)
      for (const proc of this.procs) if (!proc.dead && !proc.stalled) await proc.real.tick()
    }
    // A dead process with numbers in flight is reaped once none of them is left.
    const holders = new Set(await this.db!.collection('sync-numbers').distinct('pending.by'))
    for (const proc of this.procs) {
      if (!proc.dead || proc.reaped || proc.by === undefined || holders.has(proc.by)) continue
      proc.reaped = true
      this.count('reaped')
    }
  }

  /** Records what changed on the server between two views as new versions in the history. */
  recordDiff(before: Map<string, Note>, after: Map<string, Note>): void {
    for (const id of new Set([...before.keys(), ...after.keys()])) {
      const doc = after.get(id) ?? null
      if (canon(before.get(id) ?? null) !== canon(doc)) this.recordVersion(id, doc)
    }
  }

  recordVersion(id: string, doc: Note | null): void {
    if (doc) for (const tag of noteTags(doc)) this.visible.add(`${tag}|${doc.scope}|${id}`)
    this.pushVersion(id, doc)
  }

  /** A version in the history; `hidden`: the doc hidden between a write and its tags (seen by no one, not gone). */
  pushVersion(id: string, doc: Note | null, hidden?: true, order?: number): void {
    const versions = this.history.get(id) ?? []
    versions.push({ order: order ?? ++this.order, doc: doc && structuredClone(doc), ...(hidden ? { hidden } : {}) })
    this.history.set(id, versions)
  }

  /** Whether the rules show a doc version to the client now (none: no). */
  seenBy(client: Client, doc: Note | null | undefined): boolean {
    return !!doc && sees(client.access, doc)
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

  serverDocs(): Promise<Map<string, Note>> {
    return this.backend.docs()
  }

  /** MongoDB: the server docs of `ids`, as `serverDocs` gives them. */
  async docsById(ids: string[]): Promise<Map<string, Note>> {
    const docs = new Map<string, Note>()
    for (const d of await this.raw!.find({ _id: { $in: ids } }).sort({ _id: 1 }).toArray()) {
      if (hidden(d)) continue
      const { updatedAt: _, _tags: __, _tv: ___, ...doc } = d as StoredNote
      docs.set(doc._id, doc as Note)
    }
    return docs
  }

  /**
   * A server write the clients learn about by pulling, with its version (the doc as stored, with the `_n` the write
   * took) and its Q5 log entry. On MongoDB the write records both itself as it lands (`landed`).
   */
  async serverPut(doc: Note): Promise<void> {
    await this.backend.put(doc)
    if (this.mongo) return
    this.recordVersion(doc._id, (await this.serverDocs()).get(doc._id) ?? null)
    this.log.push({ kind: 'put', doc: structuredClone(doc) })
  }

  async serverRemove(id: string): Promise<void> {
    await this.backend.remove(id)
    if (this.mongo) return
    this.recordVersion(id, null)
    this.log.push({ kind: 'remove', id })
  }

  buildServer(): void {
    const journal: Journal = {
      lastSeq: (c, owner) => this.inner.lastSeq(c, owner),
      running: (c, owner) => this.inner.running(c, owner),
      begin: (c, owner, seq) => this.inner.begin(c, owner, seq),
      release: (c, seq) => this.inner.release(c, seq),
      finish: async (clientId, seq, outcome) => {
        const gate = this.nextGate
        if (gate && gate.key === `${clientId}:${seq}`) {
          this.nextGate = null
          this.count('finishGated')
          gate.reached()
          await gate.opened
        }
        await this.inner.finish(clientId, seq, outcome)
        if (seq <= (this.lastSeqOf.get(clientId) ?? 0)) return
        this.lastSeqOf.set(clientId, seq)
        this.outcomeOf.set(`${clientId}:${seq}`, outcome)
        this.finishes.push({ clientId, seq, outcome, version: await this.backend.version(), order: ++this.order })
        if (!('ok' in outcome)) return
        const req = this.requests.get(`${clientId}:${seq}`)
        if (!req) throw new Violation(`journal: ok for ${clientId}:${seq} without a request`)
        const entry: LogEntry = { kind: 'mutation', owner: req.owner, access: req.access ?? { owners: [req.owner] }, name: req.name, args: req.args, clientId, seq }
        // In write order: a finish held at a gate comes after writes that followed the handler's.
        const key = `${clientId}:${seq}`
        let slot = this.log.length - 1
        while (slot >= 0 && !(this.log[slot].kind === 'slot' && (this.log[slot] as { key: string }).key === key)) slot--
        if (slot >= 0) this.log[slot] = entry
        else this.log.push(entry)
      },
    }
    const crud = crudHandlers<Ctx>({ notes: this.source }, () => {})
    const own: Record<string, MutationHandler<Ctx>> = {}
    for (const name of ['rename', 'bump', 'add', 'drop', 'move', 'strict', 'claim']) {
      own[name] = async (ctx, args, info) => {
        const docs = this.mongo ? await this.docsById(idsOf(args as Args)) : await this.serverDocs()
        const before = new Map(docs)
        serverEffect(docs, ctx.owner, name, args as Args)
        if (process.env.SIM_TRACE) appendFileSync(process.env.SIM_TRACE, `handler ${name} ${canon(args)} ${canon(ctx)} → ${canon(docs.get((args as Args).id))} before ${canon(before.get((args as Args).id))}\n`)
        for (const [id, doc] of docs) if (canon(before.get(id)) !== canon(doc)) await this.backend.put(doc)
        for (const id of before.keys()) if (!docs.has(id)) await this.backend.remove(id)
        return serverResult(docs, ctx.owner, name, args as Args, { seq: info.seq, now: this.serverClock.t })
      }
    }
    for (const [name, handler] of Object.entries({ ...crud, ...own })) {
      this.handlers[name] = async (ctx, args, info) => {
        const key = `${info.clientId}:${info.seq}`
        this.calls.set(key, (this.calls.get(key) ?? 0) + 1)
        const req = this.requests.get(key)
        if (req) req.access = { owners: [...ctx.owners], reader: !!ctx.reader }
        if (this.failNextHandler) {
          this.failNextHandler = false
          this.count('handlerCrashes')
          throw new Error('sim: handler crashed')
        }
        // MongoDB: the handler's writes enter the history as they land, its first one places its slot in the log;
        // no server write lands on its docs while it runs. In memory they enter the history as a diff.
        const task = this.mongo ? tasks.getStore() : undefined
        if (task) {
          const ids = idsOf(args as Args)
          await this.drainFor(ids)
          Object.assign(task, { kind: 'handler', key, ids, slotted: false })
          this.handlerTasks.add(task)
        }
        const before = this.mongo ? null : await this.serverDocs()
        this.startOrder.set(key, this.order)
        // Behind by 500 ms to half the lag window: before docs that pages past the horizon already sent.
        const skew = this.skewNextHandler ? 500 + Math.floor(this.rand() * (LAG / 2 - 500 + 1)) : 0
        this.skewNextHandler = false
        if (skew) this.count('skewedHandler')
        this.serverClock.t -= skew
        let result: unknown
        try {
          result = await handler(ctx, args, info)
        } finally {
          this.serverClock.t += skew
          if (task) this.handlerTasks.delete(task)
          if (before) this.recordDiff(before, await this.serverDocs())
        }
        this.successes.set(key, (this.successes.get(key) ?? 0) + 1)
        if (!task?.slotted) this.log.push({ kind: 'slot', key })
        return result
      }
    }
    this.server = createSyncServer<Ctx>({
      identify: (ctx) => ctx.owner,
      sources: { notes: this.mongo ? this.servedSource() : this.source },
      journal,
      mutations: this.handlers,
      onError: () => {},
    })
    const real = this.server
    this.simServer = {
      pull: async (ctx, req) => {
        const res = await real.pull(ctx, req).catch((error: unknown) => {
          if (error instanceof SyncError && error.code === 'busy') this.count('busyPull')
          throw error
        })
        for (const stream of res.streams) {
          // A page read past the safe mark (a write in flight had written its doc) goes on from a volatile keyset.
          const cp = stream.checkpoint as { v?: unknown; vr?: unknown } | null
          if (cp && typeof cp === 'object' && (cp.v || cp.vr)) this.count('volatilePage')
          if (!stream.hasMore && stream.ackCap !== undefined) this.count('volatileDrain')
          if (!stream.hasMore && stream.ackCap !== undefined && stream.ackCap < res.ackedThrough) this.count('ackCapped')
        }
        return this.o.breakage === 'under-ack' ? { ...res, ackedThrough: Math.max(0, res.ackedThrough - 1) } : res
      },
      digest: (ctx, req) => real.digest(ctx, req),
      changed: real.changed,
      accessChanged: real.accessChanged,
      push: async (ctx, req) => {
        // A request sent again keeps the access its handler ran under (the journal answers it without a run).
        const key = `${req.clientId}:${req.seq}`
        if (!req.cancel) this.requests.set(key, { owner: ctx.owner, name: req.name, args: req.args as Args, access: this.requests.get(key)?.access })
        if (this.o.breakage === 'skip-handler' && !req.cancel) {
          const begin = await journal.begin(req.clientId, ctx.owner, req.seq)
          if (begin.state === 'run') {
            await journal.finish(req.clientId, req.seq, { ok: true })
            return { ok: true }
          }
        }
        const answer = await real.push(ctx, req)
        const recorded = this.outcomeOf.get(`${req.clientId}:${req.seq}`)
        if (this.o.breakage === 'fresh-result' && req.online && recorded && 'ok' in recorded && 'ok' in answer) {
          // The handler's logic run again on a copy of the docs, without writing: what a fresh execution answers.
          const docs = await this.serverDocs()
          try {
            serverEffect(docs, ctx.owner, req.name, req.args as Args)
          } catch {
            return answer
          }
          return { ok: true, result: serverResult(docs, ctx.owner, req.name, req.args as Args, { seq: req.seq, now: this.serverClock.t }) }
        }
        if (this.o.breakage === 'duplicate-push' && !req.cancel && 'ok' in answer) {
          await this.handlers[req.name]?.(ctx, req.args, { clientId: req.clientId, seq: req.seq }).catch(() => {})
        }
        return answer
      },
    }
  }

  async serverWrite(): Promise<void> {
    if (this.mongo) return this.serverWriteTask()
    const docs = await this.serverDocs()
    const owner = `u${Math.floor(this.rand() * this.o.clients)}`
    const ids = [...docs.keys()].filter((id) => docs.get(id)!.owner === owner)
    const r = this.rand()
    if (ids.length === 0 || r < 0.3) {
      const doc: Note = { _id: this.freshId(), owner, scope: this.pick(SCOPES), title: this.serverTitle('server'), n: Math.floor(this.rand() * 4) }
      await this.serverPut(doc)
      this.note(`server put ${doc._id} ${owner}/${doc.scope}`)
      return
    }
    const id = this.pick(ids)
    if (r < 0.45) {
      await this.serverRemove(id)
      this.note(`server remove ${id}`)
      return
    }
    const d = docs.get(id)!
    const next: Note = r < 0.65 ? { ...d, scope: this.pick(SCOPES) } : r < 0.85 ? { ...d, n: d.n + 1 } : { ...d, title: this.serverTitle(`s${this.idCounter}`) }
    await this.serverPut(next)
    this.note(`server update ${id} → ${next.scope}/n${next.n}/${next.title}`)
  }

  /**
   * MongoDB: a server write as a task on a process that may die, running until it parks. It picks among docs no
   * running handler holds (with the profile's `hot`, among the first few of the owner's), so it may write a doc
   * another server write in flight also writes. Its writes enter the history and the Q5 log as they land.
   */
  async serverWriteTask(): Promise<void> {
    const docs = await this.serverDocs()
    const owner = `u${Math.floor(this.rand() * this.o.clients)}`
    const busy = this.busyIds()
    let ids = [...docs.keys()].filter((id) => docs.get(id)!.owner === owner && !busy.has(id))
    if (this.profile.hot > 0) ids = ids.slice(0, this.profile.hot)
    // A stalled process starts nothing.
    const running = this.procs.filter((p) => p.crashable && !p.dead && !p.stalled)
    if (running.length === 0) return this.note('no server write: every server process stalls')
    const proc = this.pick(running)
    const label = `w${this.taskCounter + 1}`
    const run = (what: string, ids: string[], write: () => Promise<unknown>, bulk?: true) => {
      this.note(`server ${what} (${label} on p${proc.id})`)
      return this.runTask({ kind: 'server', label, proc, ids, ...(bulk ? { bulk } : {}) }, () => write().catch((e: unknown) => this.serverWriteFailed(label, e, ids)))
    }
    // The profile's `chase`: a doc a parked pull has read moves to a scope the pull reads next.
    const chase = this.profile.chase > 0 && this.chance(this.profile.chase) ? [...this.chases.values()].find((c) => c.to.size > 0 && c.ids.size > 0) : undefined
    const chased = chase && [...chase.ids].find((id) => docs.has(id) && !busy.has(id) && [...chase.to].some((s) => s !== docs.get(id)!.scope))
    if (chase && chased) {
      const d = docs.get(chased)!
      chase.ids.delete(chased)
      const next: Note = { ...d, scope: this.pick([...chase.to].filter((s) => s !== d.scope)) }
      this.count('chased')
      this.note(`server update ${chased} → ${next.scope}, chasing a pull (${label} on p${proc.id})`)
      await this.runTask({ kind: 'server', label, proc, ids: [chased], steady: true }, () => this.backend.put(next).catch((e: unknown) => this.serverWriteFailed(label, e, [chased])))
      return
    }
    if (this.bulkRand() < 0.1) {
      // A bulk removal through `tracked()`, in batches of two: every batch logs its removals and signals.
      const scope = SCOPES[Math.floor(this.bulkRand() * SCOPES.length)]
      const gone = [...docs.values()].filter((d) => d.owner === owner && d.scope === scope && !busy.has(d._id)).map((d) => d._id)
      const source = this.mongo!.source
      const writer = tracked({ ...source, options: { ...source.options, ...proc.parts } })
      await run(`bulk remove ${owner}/${scope} (${gone.length})`, gone, async () => this.count('bulkRemove', await writer.deleteMany({ owner, scope, _id: { $nin: [...busy] } } as Filter<any>, { batch: 2 })), true)
      return
    }
    if (this.chance(0.2)) return this.rawWrite(docs, owner, ids)
    const r = this.rand()
    if (ids.length === 0 || r < 0.3) {
      const doc: Note = { _id: this.freshId(), owner, scope: this.pick(SCOPES), title: this.serverTitle('server'), n: Math.floor(this.rand() * 4) }
      await run(`put ${doc._id} ${owner}/${doc.scope}`, [doc._id], () => this.backend.put(doc))
      return
    }
    const id = this.pick(ids)
    if (r < 0.45) {
      await run(`remove ${id}`, [id], () => this.backend.remove(id))
      return
    }
    const d = docs.get(id)!
    const next: Note = r < 0.65 ? { ...d, scope: this.pick(SCOPES) } : r < 0.85 ? { ...d, n: d.n + 1 } : { ...d, title: this.serverTitle(`s${this.idCounter}`) }
    await run(`update ${id} → ${next.scope}/n${next.n}/${next.title}`, [id], () => this.backend.put(next))
  }

  /**
   * A server write that ended in an error a write may end in: its process died, its doc kept changing
   * (`retry`), an upsert met the doc another writer moved (a duplicate `_id`), or a failover fault the simulator
   * injected (`SimTransient`). Anything else is a defect.
   */
  async serverWriteFailed(label: string, e: unknown, ids: string[] = [], refusable = false): Promise<void> {
    if (e instanceof Crashed) return
    // A write of a value no rule can read (`stepAccessWrite`): refused, as it must be.
    if (refusable && e instanceof TagError) {
      this.count('refusedWrite')
      this.note(`${label} refused: ${errText(e)}`)
      await this.leftHidden(ids)
      return
    }
    // A writer parked between hiding a doc and stamping its tags, overtaken by a refused write that left a value no
    // rule can read: its stamp cannot tag the doc either, which stays hidden.
    if (e instanceof TagError && (await this.unreadable(ids))) {
      this.count('stampRefused')
      this.note(`${label} could not tag: ${errText(e)}`)
      await this.leftHidden(ids)
      return
    }
    if (e instanceof SyncError || e instanceof SimTransient || (e as { code?: unknown }).code === 11000) {
      this.count('failedServerWrite')
      this.note(`${label} failed: ${errText(e)}`)
      // A write that gave up between hiding a doc and tagging it (`retry`) leaves it hidden until `retag()`.
      await this.leftHidden(ids)
      return
    }
    throw e
  }

  /**
   * MongoDB only: a write bypassing `tracked()` — a delete with no removal event, a scope move with no new
   * `updatedAt` and no event, an insert stamped in the past. No pull ever delivers it; only reconciliation
   * (`resync`, run on every tab before the quiescence checks) repairs the clients.
   */
  async rawWrite(docs: Map<string, Note>, owner: string, ids: string[]): Promise<void> {
    const raw = this.mongo!.raw
    const r = this.rand()
    this.count('rawWrite')
    if (ids.length > 0 && r < 0.35) {
      const id = this.pick(ids)
      await raw.deleteOne({ _id: id })
      this.rawIds.add(id)
      await this.recordRaw(id)
      this.log.push({ kind: 'remove', id })
      this.note(`server raw remove ${id}`)
      return
    }
    if (ids.length > 0 && r < 0.7) {
      const id = this.pick(ids)
      const next: Note = { ...docs.get(id)!, scope: this.pick(SCOPES) }
      this.visible.add(`${owner}|${next.scope}|${id}`)
      await raw.updateOne({ _id: id }, { $set: { scope: next.scope } })
      this.rawIds.add(id)
      await this.recordRaw(id)
      this.log.push({ kind: 'put', doc: structuredClone(next) })
      this.note(`server raw move ${id} → ${next.scope}`)
      return
    }
    const doc: Note = { _id: this.freshId(), owner, scope: this.pick(SCOPES), title: this.serverTitle('raw'), n: Math.floor(this.rand() * 4) }
    this.visible.add(`${owner}|${doc.scope}|${doc._id}`)
    // Tagged as the rules would tag it: a write past the framework that got the tags right (only numbers are skipped).
    await raw.insertOne({ ...doc, updatedAt: new Date(MONGO_EPOCH), _n: 0, _tags: [`owner:${owner}`], _tv: 1 } as StoredNote)
    this.rawIds.add(doc._id)
    await this.recordRaw(doc._id)
    this.log.push({ kind: 'put', doc: structuredClone(doc) })
    this.note(`server raw put ${doc._id} ${owner}/${doc.scope}`)
  }

  /** A raw write's version enters the history too: a tracked write landing on the doc later compares with it. */
  async recordRaw(id: string): Promise<void> {
    this.recordVersion(id, (await this.docsById([id])).get(id) ?? null)
  }

  /**
   * MongoDB (`SimProfile.accessWrites`): a server write, as a task on a process that may die, that changes what
   * decides access through every update path (`tracked()` and the write hooks): a doc moves to another client's
   * owner, is shared with one (`$set` of a list, `$push`, `$pull`), made public or private. Or a write of a value no
   * rule can read in `owner`, which must be refused: an insert or a replace writes nothing, an update leaves the doc
   * hidden for good (`stuck`) until a later write tags it, which this step also makes. Or, while a writer is parked
   * between hiding a doc and tagging it, a write on that doc that overtakes it.
   */
  async stepAccessWrite(): Promise<void> {
    const running = this.procs.filter((p) => p.crashable && !p.dead && !p.stalled)
    if (running.length === 0) return this.note('no access write: every server process stalls')
    const proc = this.pick(running)
    const label = `w${this.taskCounter + 1}`
    const backend = this.mongo!
    const run = (what: string, ids: string[], write: () => Promise<unknown>, refusable = false) => {
      this.note(`server ${what} (${label} on p${proc.id})`)
      return this.runTask({ kind: 'server', label, proc, ids }, () => write().catch((e: unknown) => this.serverWriteFailed(label, e, ids, refusable)))
    }
    const busy = this.busyIds()
    const owners = this.clients.map((c) => c.owner)
    const r = this.rand()
    // A doc a parked writer hid and has not tagged yet: this write lands on it first.
    const hiding = [...new Set(this.parks.filter((p) => p.point === 'tag').flatMap((p) => p.task.ids))].filter((id) => !busy.has(id)).sort()
    if (hiding.length > 0 && r < 0.4) {
      const id = this.pick(hiding)
      const stored = await backend.raw.findOne(byId(id))
      if (!stored || !hidden(stored) || !this.taggable(stored)) return this.note(`no overtake: ${id} is no longer hidden`)
      this.count('overtakeWrite')
      const k = this.rand()
      // A removal; an update that leaves the rules alone (the doc stays hidden under the overtaking number, the
      // hiding writer moves it to a number of its own); a whole-doc write, which hides it again.
      if (k < 1 / 3) {
        await run(`remove ${id}, over the writer that hid it`, [id], () => backend.remove(id))
        return
      }
      const title = this.serverTitle(`o${this.idCounter}`)
      if (k < 2 / 3) {
        await run(`update ${id} → ${title}, over the writer that hid it`, [id], () => backend.modify(id, { $set: { title } }))
        return
      }
      const { updatedAt: _, _tags: __, _tv: ___, ...doc } = stored
      const next = { ...doc, title } as Note
      await run(`put ${id} → ${title}, over the writer that hid it`, [id], () => backend.put(next))
      return
    }
    const docs = [...(await this.serverDocs()).values()].filter((d) => !busy.has(d._id))
    const other = (d: Note) => this.pick(owners.filter((o) => !(Array.isArray(d.owner) ? d.owner : [d.owner]).includes(o)))
    if (r < 0.5) {
      const d = this.pickDoc(docs.filter((x) => typeof x.owner === 'string'))
      if (!d) return this.note('no owner move: no doc')
      const next = { ...d, owner: other(d) }
      await run(`update ${d._id} → owner ${next.owner}`, [d._id], () => backend.put(next))
      return
    }
    if (r < 0.62) {
      const d = this.pickDoc(docs)
      if (!d) return this.note('no share: no doc')
      const list = Array.isArray(d.owner) ? (d.owner as string[]) : null
      const modifier = !list
        ? { $set: { owner: [d.owner, other(d)] } }
        : list.length > 1 && (list.length === owners.length || this.chance(0.5))
          ? { $pull: { owner: this.pick(list) } }
          : { $push: { owner: other(d) } }
      this.count('sharedWrite')
      await run(`update ${d._id} ${canon(modifier)}`, [d._id], () => backend.modify(d._id, modifier))
      return
    }
    if (r < 0.82) {
      // Half the time a public doc, when there is one: few docs are.
      const open = docs.filter((x) => x.pub)
      const d = this.pickDoc(open.length > 0 && this.chance(0.5) ? open : docs)
      if (!d) return this.note('no visibility change: no doc')
      const modifier = d.pub ? { $unset: { pub: '' } } : { $set: { pub: true } }
      await run(`update ${d._id} ${canon(modifier)}`, [d._id], () => backend.modify(d._id, modifier))
      return
    }
    if (r < 0.93) {
      const bad = { refused: label }
      const k = this.rand()
      // An update hides the doc before its tags are read: a public doc would come back public, which the model's
      // revival (a doc of the fields alone) does not write. A private one is picked.
      const d = this.pickDoc(docs.filter((x) => !x.pub && typeof x.owner === 'string'))
      if (k < 0.5 && d) {
        await run(`update ${d._id} → owner ${canon(bad)}, which no rule can read`, [d._id], () => backend.modify(d._id, { $set: { owner: bad } }), true)
        return
      }
      if (k < 0.75 && d) {
        await run(`replace ${d._id} with owner ${canon(bad)}, which no rule can read`, [d._id], () => backend.refused('replace', { ...d, owner: bad }), true)
        return
      }
      const doc = { _id: this.freshId(), owner: bad, scope: this.pick(SCOPES), title: this.serverTitle('refused'), n: 0 }
      await run(`insert ${doc._id} with owner ${canon(bad)}, which no rule can read`, [doc._id], () => backend.refused('insert', doc), true)
      return
    }
    // A doc a refused update left hidden comes back: a write tags it.
    const refused = await backend.raw.find({ _id: { $in: [...this.stuck] }, _tags: '~retag' }).sort({ _id: 1 }).toArray()
    const lost = refused.filter((x) => !this.taggable(x) && !busy.has(x._id))
    if (lost.length === 0) return this.note('no revival: no doc a refused write hid')
    const id = this.pick(lost)._id
    const doc: Note = { _id: id, owner: this.pick(owners), scope: this.pick(SCOPES), title: this.serverTitle('revived'), n: 0 }
    this.count('revivedWrite')
    await run(`put ${id} ${doc.owner}/${doc.scope}, tagging the doc a refused write hid`, [id], () => backend.put(doc))
  }

  /** A random doc of `docs` (in `_id` order), or none. */
  pickDoc(docs: Note[]): Note | undefined {
    if (docs.length === 0) return undefined
    return this.pick([...docs].sort((a, b) => (a._id < b._id ? -1 : 1)))
  }

  /**
   * MongoDB (`SimProfile.grants`): between its rounds, a client is given or denied a tag: another client's owner
   * joins or leaves its `owners`, or it becomes a reader of public docs or stops being one. The server is told
   * (`accessChanged`); the client's streams reset at their next pull (the fingerprint of what it sees changed), and
   * once read again hold exactly what the new list shows (I3m, then Q2).
   */
  async stepGrant(): Promise<void> {
    const client = this.pick(this.clients)
    const mine = (label: string) => label.startsWith(`c${client.index} `)
    // Between rounds: a call of the client at the server (a pull between its stream reads, a handler, a finish
    // held) reads what it sees under one access.
    if (this.parks.some((p) => mine(p.task.label)) || this.gated.some((g) => mine(g.label))) {
      return this.note(`c${client.index}: no access change while a call of it runs`)
    }
    const a = client.access
    const others = this.clients.map((c) => c.owner).filter((o) => o !== client.owner)
    const given = others.filter((o) => !a.owners.includes(o))
    const held = others.filter((o) => a.owners.includes(o))
    const r = this.rand()
    let what: string
    if (r < 0.4 && given.length > 0) {
      const o = this.pick(given)
      a.owners = [...a.owners, o]
      what = `is given owner:${o}`
      this.count('granted')
    } else if (r < 0.75 && held.length > 0) {
      const o = this.pick(held)
      a.owners = a.owners.filter((x) => x !== o)
      what = `loses owner:${o}`
      this.count('revoked')
    } else {
      a.reader = !a.reader
      what = a.reader ? 'is given public' : 'loses public'
      this.count(a.reader ? 'granted' : 'revoked')
    }
    client.accessChanged = true
    this.server.accessChanged([client.owner])
    for (const w of this.watches) if (w.client === client && w.state === 'running') w.tainted ??= 'the access changed'
    this.note(`c${client.index} ${what}`)
  }

  /**
   * MongoDB (`SimOptions.staleRules`): a process of another release writes a doc past this one's rules: tagged
   * under another rules version (`_tv` 2) with the tag of a client the current rules do not show it to, under a
   * number of its own. Until `retag()` runs (`stepRetag`), pulls fail with `stale_rules`; were they to read it, that
   * client would get a doc it may not see (L2). Under the old rules that client saw it: L1 lets its removal through.
   */
  async stepStaleWrite(): Promise<void> {
    const owner = this.pick(this.clients).owner
    const readers = this.clients.filter((c) => !sees(c.access, { owner }))
    if (readers.length === 0) return this.note('no stale write: every client sees every owner')
    const reader = this.pick(readers)
    const doc: Note = { _id: this.freshId(), owner, scope: this.pick(SCOPES), title: this.serverTitle('stale'), n: 0 }
    const tag = `owner:${reader.owner}`
    const numbers = this.procs[0].real
    const n = await numbers.take('notes')
    await this.raw!.insertOne({ ...doc, updatedAt: new Date(this.serverClock.t), _n: n, _tags: [tag], _tv: 2 } as StoredNote)
    await numbers.release('notes', n)
    this.stale.add(doc._id)
    this.rawIds.add(doc._id)
    this.visible.add(`${tag}|${doc.scope}|${doc._id}`)
    await this.recordRaw(doc._id)
    this.log.push({ kind: 'put', doc: (await this.docsById([doc._id])).get(doc._id)! })
    this.count('staleWrite')
    this.note(`server stale put ${doc._id} ${owner}/${doc.scope} tagged ${tag} under rules 2`)
  }

  /** MongoDB: `retag()` on the collection (outside any task: it runs whole in its step). */
  async stepRetag(): Promise<void> {
    const r = await this.mongo!.source.retag()
    this.stale.clear()
    this.count('retagRun')
    this.note(`retag: checked ${r.checked}, fixed ${r.fixed}, failed ${r.failed}`)
  }

  freshId(): string {
    return `d${++this.idCounter}`
  }

  /** MongoDB: a number for every other id, so the snapshot index field `title` mixes numbers and strings. */
  serverTitle(label: string): string | number {
    return this.mongo && this.idCounter % 2 === 1 ? this.idCounter : label
  }

  // ---- clients and tabs ----

  makeTransport(client: Client, tab: Tab): Gated {
    // One ctx per transport (a request's stream reads are tied by it, see `chases`), reading the client's access now.
    const ctx: Ctx = {
      owner: client.owner,
      get owners() {
        return client.access.owners
      },
      get reader() {
        return client.access.reader
      },
    }
    const t = inProcessTransport<Ctx>(this.simServer, ctx)
    t.hold()
    const track = <T>(op: string, label: string, call: () => Promise<T>, seq?: number): Promise<T> => {
      const before = new Set(t.pending().map((p) => p.id))
      const promise = call()
      for (const p of t.pending()) {
        if (before.has(p.id)) continue
        // A crashed instance's calls never reach the server.
        if (this.dead.has(t)) {
          void t.release(p.id, 'drop-request')
          continue
        }
        this.parked.push({ transport: t, id: p.id, op, stamp: ++this.stamp, client: client.index, tab: tab.label, label, seq })
      }
      return promise
    }
    const pull = t.pull.bind(t)
    const push = t.push.bind(t)
    let roundStart = true
    t.pull = (req: PullRequest) => {
      const scopes = [...tab.scopes]
      const promise = track('pull', 'pull', () => pull(req)).then(
        (res: PullResponse) => {
          this.observePull(client, t, req, res, scopes)
          return res
        },
        (error: unknown) => {
          this.taint(t, `pull failed: ${errText(error)}`)
          throw error
        },
      )
      if (this.o.breakage === 'skip-guest-pull') {
        // What the server answered for a guest stream never reaches the client.
        return promise.then((res: PullResponse) => ({
          ...res,
          streams: res.streams.map((st, i) =>
            scopes.includes(req.streams[i].scope as string) ? st : { changes: [], checkpoint: req.streams[i].checkpoint, hasMore: false, error: { code: 'internal', message: 'sim: guest skipped' } },
          ),
        }))
      }
      if (this.o.breakage === 'future-ack') {
        // Only the round's first response, the one the library takes `ackedThrough` from. A round ends with a
        // response that drains every stream, or with a failure.
        const first = roundStart
        return promise.then(
          (res: PullResponse) => {
            roundStart = !res.streams.some((st) => st.hasMore)
            return first ? { ...res, ackedThrough: Math.max(res.ackedThrough, client.maxSeq) } : res
          },
          (error: unknown) => {
            roundStart = true
            throw error
          },
        )
      }
      if (this.o.breakage === 'stale-ack') {
        // The pages as of the request, the ackedThrough as of the response: mutations run meanwhile look caught up.
        const early = this.server.pull({ ...ctx }, structuredClone(req))
        early.catch(() => {})
        return promise.then(async (res: PullResponse) => ({ ackedThrough: res.ackedThrough, streams: structuredClone((await early).streams) }))
      }
      return promise
    }
    t.push = (req: PushRequest): Promise<PushResponse> =>
      track('push', `push #${req.seq} ${req.name}${req.cancel ? ' cancel' : ''}`, () => push(req), req.seq)
    const digest = t.digest!.bind(t)
    t.digest = (req: DigestRequest): Promise<DigestResponse> =>
      track('digest', `digest ${req.scope}`, () => digest(req)).catch((error: unknown) => {
        this.taint(t, `digest failed: ${errText(error)}`)
        throw error
      })
    return t
  }

  /** Marks the running watched rounds of the instance behind `t` as proving nothing for G1. */
  taint(t: Gated, why: string): void {
    for (const w of this.watches) if (w.transport === t && w.state === 'running' && !w.tainted) w.tainted = why
  }

  /**
   * A pull response as the server sent it (before any breakage rewrites it): L1, the watched rounds' bookkeeping,
   * and the coverage counters. `scopes`: the tab's active scopes when the request left.
   */
  observePull(client: Client, t: Gated, req: PullRequest, res: PullResponse, scopes: string[]): void {
    for (const w of this.watches) {
      if (w.transport !== t || w.state !== 'running') continue
      if (++w.requests > 900) w.tainted ??= 'near the request cap of a round'
      w.guests += req.streams.filter((k) => !scopes.includes(k.scope as string)).length
    }
    // One doc in two streams of a response, an older copy in the later stream: the store keeps the newer (N2).
    const firstN = new Map<string, number>()
    for (const st of res.streams) {
      for (const c of st.changes) {
        const n = 'doc' in c ? (c.doc as { _n?: unknown })._n : undefined
        if (typeof n !== 'number') continue
        if ((firstN.get(c.id) ?? -1) > n) this.count('olderLater')
        firstN.set(c.id, Math.max(firstN.get(c.id) ?? n, n))
      }
    }
    const tags = accessTags(client.access)
    res.streams.forEach((st, i) => {
      const key = req.streams[i]
      if (st.error) {
        if (st.error.code === 'stale_rules') this.count('staleRulesRefused')
        this.taint(t, `stream ${key.scope} failed: ${st.error.code}`)
        return
      }
      // The client's access does not change while a call of it runs (`stepGrant`): the response was read under this.
      client.readUnder.set(`notes|${key.scope}|${canon(st.checkpoint)}`, accessKey(client))
      // L1: a removal names only an id the client could once see in that scope, by one of the tags it holds.
      for (const c of st.changes) {
        if (!('deleted' in c) || tags.some((tag) => this.visible.has(`${tag}|${key.scope}|${c.id}`))) continue
        this.pendingViolation ??= new Violation(`L1 ${client.name}: stream ${key.scope} got deleted ${c.id}, which the server never showed this client there`)
      }
      // L2: a doc the client gets is one the rules show it, as the doc reads.
      for (const c of st.changes) {
        if (!('doc' in c) || sees(client.access, c.doc as Note)) continue
        this.pendingViolation ??= new Violation(`L2 ${client.name}: stream ${key.scope} got ${canon(c.doc)}, which the rules do not show this client (${tags.length > 4 ? `${tags.length} tags` : tags.join(',')})`)
      }
      if (!this.mongo) return
      // N2: the highest number the page delivered per doc.
      const docs = new Map<string, number>()
      for (const c of st.changes) {
        const n = 'doc' in c ? (c.doc as { _n?: unknown })._n : undefined
        if (typeof n === 'number') docs.set(c.id, Math.max(docs.get(c.id) ?? n, n))
      }
      if (docs.size > 0) this.deliveries.push({ client, key: `notes|${key.scope}`, checkpoint: canon(st.checkpoint), docs })
      // What the client receives from MongoDB: server resets, snapshot pages, removal events.
      if (st.reset) this.count('serverReset')
      // A reset because what the client sees changed since its checkpoint was read.
      const was = client.readUnder.get(`notes|${key.scope}|${canon(key.checkpoint)}`)
      if (st.reset && was !== undefined && was !== accessKey(client)) this.count('accessReset')
      if (st.checkpoint && typeof st.checkpoint === 'object' && 's' in st.checkpoint) this.count('snapshotPage')
      this.count('removalDelivered', st.changes.filter((c) => 'deleted' in c).length)
      if (st.reset) return
      const cp = key.checkpoint as { s?: unknown[] } | null
      // An incremental page of the wide access list: read chunk by chunk and merged.
      if (client.owner === this.wide && cp && !cp.s) this.count('mergedChunks')
      // A snapshot page that holds titles of both kinds, counting the cursor's.
      if (cp && !cp.s) return
      const kinds = new Set<string>(st.changes.flatMap((c) => ('doc' in c ? [typeof c.doc.title] : [])))
      if (cp?.s) kinds.add(typeof cp.s[2])
      if (kinds.size > 1) this.count('mixedKinds')
    })
  }

  openTab(client: Client, tab: Tab): void {
    tab.instance++
    tab.transport = this.makeTransport(client, tab)
    // Worker mode: the tab's clock drives the worker's core (a page's `now` cannot cross to a worker).
    // Only while it drops messages does the worker wait for its page the short `APPLY_TIMEOUT`.
    let worker: ReturnType<typeof inProcessWorker> | null = null
    const dropping = () => tab.worker === worker && tab.drop !== null
    worker = this.workerMode ? inProcessWorker({ now: () => tab.clock.t, applyTimeout: (page) => (dropping() ? APPLY_TIMEOUT : page) }) : null
    tab.worker = worker
    if (worker) {
      worker.faults.page = (m) => (dropping() && tab.drop!(m, 'page') ? 'drop' : 'deliver')
      worker.faults.worker = (m) => (dropping() && tab.drop!(m, 'worker') ? 'drop' : 'deliver')
    }
    const sync = createSync({
      name: client.name,
      collections: { notes: notesDef },
      mutations: clientMutations,
      transport: tab.transport,
      engine,
      autoStart: false,
      ...(worker ? { worker } : { now: () => tab.clock.t }),
      scopeLease: LEASE,
      requestTimeout: 2_000_000_000,
      reconcileAfter: 1e15,
      // MongoDB: small pages, so first loads page through the snapshot index.
      ...(this.mongo ? { pullLimit: 2 } : {}),
    })
    tab.ready = false
    // Opening takes the round lock, which a parked round of another instance may hold for a while.
    sync.ready.then(
      () => {
        // Opening rebases a non-empty queue with `_meta` `acked`: also in an instance closed or crashed meanwhile.
        this.rebaseKinds.add(`${client.name}|meta`)
        if (tab.sync !== sync) return
        tab.ready = true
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
        const doc: Note = { _id: this.freshId(), owner, scope: this.pick(SCOPES), title: this.serverTitle('seed'), n: Math.floor(this.rand() * 3) }
        await this.serverPut(doc)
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
        candidates: null,
        lost: new Set(),
        queued: new Map(),
        heldN: new Map(),
        // The wide client reads through 250 access values; the second client reads public docs too.
        access: { owners: `u${c}` === this.wide ? wideAccess(`u${c}`) : [`u${c}`], reader: c === 1 },
        readUnder: new Map(),
        accessChanged: false,
      }
      for (let t = 0; t < this.o.tabsPerClient; t++) {
        const tab: Tab = {
          label: `c${c}t${t}`,
          sync: null,
          transport: undefined as unknown as Gated,
          worker: null,
          drop: null,
          clock: { t: 1_000_000 },
          scopes: this.randomScopes(),
          instance: 0,
          ready: false,
          epoch: 0,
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

  /**
   * The R6b limits the rebases of the step just checked may have used, from the state after it: `_meta` `acked`
   * for pusher writes and opening, `liveAcked` at the clock of the tab whose round got an answer, and for a
   * reconciliation's answer `liveAcked` from the state before the step (see `release`). A round start sweeps lapsed doubts with `liveAcked` too, so a stream in doubt before the step
   * admits `liveAcked` at every tab's clock.
   */
  limitsOf(client: Client, s: Snapshot, before: Snapshot | null): Map<number, string> {
    const limits = new Map<number, string>()
    const add = (limit: number, from: string) => limits.has(limit) || limits.set(limit, from)
    if (this.rebaseKinds.has(`${client.name}|meta`)) add((s.meta.get('acked') as number | undefined) ?? 0, 'meta')
    const sweep = before?.streams.some((r) => r.doubts) ?? false
    // A scope release queued behind the round lock drops its leases right after the round's rebase, in the
    // same step: that rebase saw the drained `acked` with the leases from before the step.
    const leasesBefore: Snapshot | null = before && {
      ...s,
      streams: s.streams.map((r) => ({ ...r, leases: before.streams.find((b) => b.key === r.key)?.leases ?? r.leases })),
    }
    for (const tab of client.tabs) {
      if (sweep || this.rebaseKinds.has(`${client.name}|live@${tab.label}`)) {
        add(liveAckedAt(s, tab.clock.t), `liveAcked@${tab.label}`)
        if (leasesBefore) add(liveAckedAt(leasesBefore, tab.clock.t), `liveAcked-leases-before@${tab.label}`)
      }
      if (before && this.rebaseKinds.has(`${client.name}|before@${tab.label}`)) {
        add(liveAckedAt(before, tab.clock.t), `liveAcked-before@${tab.label}`)
      }
    }
    return limits
  }

  /**
   * The limit for docs no stream holds is the one the library last rebased with, and clocks and leases move
   * without a rebase. So the candidates change only after a step in which the client's `_base` was rewritten
   * (every rebase clears it), and are then the limits of the rebases that step can have run (`limitsOf`). A local mutate also writes `_base` but rebases nothing, so mutate and retry steps keep
   * the candidates.
   */
  async checkStep(): Promise<void> {
    if (this.pendingViolation) throw this.pendingViolation
    if (this.pendingError) throw this.pendingError
    const server = await this.serverDocs()
    if (this.mongo) this.checkS1(server)
    if (this.mongo) await this.checkHolds()
    if (this.mongo) this.hiding = await this.hiddenInFlight()
    for (const client of this.clients) {
      const before = client.last
      const s = await this.snapshot(client)
      for (const r of s.streams) {
        const was = before?.streams.find((b) => b.key === r.key)
        if (!was || (r.gen ?? 0) <= (was.gen ?? 0)) continue
        this.count('streamReset')
        // `resetRow` forgets `acked` without a rebase: a sent row the stream had drained, on a doc it still holds.
        const scope = r.key.slice('notes|'.length)
        const held = new Set(s.members.filter((m) => m.scope === scope).map((m) => m.id))
        const drained = s.outbox.filter((o) => o.sent && o.seq <= (was.acked ?? 0) && idsOf(o.args as Args).some((id) => held.has(id)))
        if (drained.length > 0) this.count('resetWithDrainedHeld')
      }
      client.last = s
      if (!client.clientId) client.clientId = (s.meta.get('clientId') as string | undefined) ?? null
      if (!client.candidates) {
        client.candidates = new Map([[(s.meta.get('acked') as number | undefined) ?? 0, 'meta']])
      } else if (this.rebased.has(client.name) && !this.localOnly) {
        const limits = this.limitsOf(client, s, before)
        if (limits.size === 0) throw new Violation(`I1 ${client.name}: a rebase in a step that runs none (${this.steps.at(-1)})`)
        client.candidates = limits
      }
      await this.checkI1(client, s)
      this.checkI2(client, s)
      this.checkI3(client, s)
      if (this.mongo) this.checkI3m(client, s)
      await this.checkTable(client, s)
      this.checkN1(client, s, server)
      if (this.mongo) this.checkN2(client, s)
      this.checkO1(client, s)
      await this.checkView(client, s)
    }
    this.deliveries = []
    await this.checkG1()
    this.rebased.clear()
    this.rebaseKinds.clear()
    this.localOnly = false
  }

  /**
   * I1 with R6b: a doc no stream holds counts as caught up with a sent seq up to the limit the library last
   * rebased with (`client.candidates`). The whole snapshot must match the replay under one candidate limit.
   */
  async checkI1(client: Client, s: Snapshot): Promise<void> {
    const distinct = [...client.candidates!.entries()]
    const variants = await Promise.all(distinct.map(([limit]) => replayModel(s, (seq) => seq <= limit)))
    const ids = [...new Set<string>([...s.table.keys(), ...variants.flatMap((v) => [...v.keys()])])].sort()
    const mismatch = (v: Map<string, Note>) => ids.find((id) => canon(s.table.get(id) ?? null) !== canon(v.get(id) ?? null))
    const misses = variants.map(mismatch)
    const differ = ids.some((id) => variants.some((v) => canon(v.get(id) ?? null) !== canon(variants[0].get(id) ?? null)))
    // The candidate limits disagree on some doc: the snapshot is decided by which one the library used.
    if (differ) this.count('i1Ambiguous')
    if (misses.some((m) => m === undefined)) return
    const id = misses[0]!
    const allowed = variants.map((v, i) => `${distinct[i][1]}=${distinct[i][0]}: ${canon(v.get(id) ?? null)}`).join(' | ')
    throw new Violation(`I1 ${client.name}: doc ${id} is ${canon(s.table.get(id) ?? null)}, the model says ${allowed}\n${await this.explain(client, s, id)}`)
  }

  /**
   * V1: what each ready tab's `find` returns is the table I1 just checked against the model ("server truth +
   * unsent"). In worker mode the page reads through its own connection while the worker writes.
   */
  async checkView(client: Client, s: Snapshot): Promise<void> {
    const table = canon([...s.table.values()].sort((a, b) => (a._id < b._id ? -1 : 1)))
    for (const tab of this.openTabs(client).filter((t) => t.ready)) {
      const docs = await tab.sync!.collections.notes.find({}, { sort: { _id: 1 } }).fetchAsync()
      if (canon(docs) !== table) throw new Violation(`V1 ${tab.label}: find() shows ${canon(docs)}, the table holds ${table}`)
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
      `  tabs: ${client.tabs.map((t) => `${t.label}${t.sync ? '' : '(closed)'}[${t.scopes}]@${t.clock.t}`).join(' ')}; candidates: ${canon([...(client.candidates ?? [])])}`,
    ].join('\n')
  }

  /**
   * N1 (rules 7 and 14): a row never runs ahead of the server. The server version a client holds of a doc (the
   * `_base` copy, else the row) carries a number no larger than the server doc's now; numbers only grow, so a
   * larger one would be a version the server never had, or a row that went back and forth. That an up-to-date
   * row carries exactly the server's `_n` is Q2, which compares whole docs, `_n` included.
   */
  checkN1(client: Client, s: Snapshot, server: Map<string, Note>): void {
    const baseOf = new Map(s.base.filter((b) => b.collection === 'notes').map((b) => [b.id, b.doc]))
    const numberOf = (d: Note | null | undefined) => (d as { _n?: unknown } | null | undefined)?._n
    for (const id of new Set([...s.table.keys(), ...baseOf.keys()])) {
      const held = numberOf(baseOf.has(id) ? baseOf.get(id) : s.table.get(id))
      const now = numberOf(server.get(id))
      if (typeof held !== 'number' || typeof now !== 'number') continue
      this.count('n1Checked')
      if (held > now) throw new Violation(`N1 ${client.name}: doc ${id} is held at _n ${held}, the server has ${now}\n  server: ${canon(server.get(id))}`)
    }
  }

  /**
   * S1 (rule 7): a server doc's number never goes down while the doc lives (a doc removed and inserted again
   * under its id starts over). `landed` checks every tracked write as it lands; this catches what else changed
   * the docs between steps.
   */
  checkS1(server: Map<string, Note>): void {
    for (const id of this.serverN.keys()) if (!server.has(id)) this.serverN.delete(id)
    for (const [id, doc] of server) {
      const n = (doc as { _n?: unknown })._n
      if (typeof n !== 'number') continue
      const was = this.serverN.get(id)
      if (was !== undefined && n < was) throw new Violation(`S1 doc ${id} went from _n ${was} down to ${n} on the server`)
      this.serverN.set(id, Math.max(was ?? n, n))
    }
  }

  /**
   * N2 (rules 7 and 14): a row on the device never goes back to a lower number. The number a client holds of a doc
   * (the `_base` copy, else the row) never drops below one it held before while it holds the doc, and once a pull response is applied
   * (its stream row carries the response's checkpoint), below the highest number the response delivered for the
   * doc, whichever stream delivered it. Docs a raw write or a local loss touched are skipped.
   */
  checkN2(client: Client, s: Snapshot): void {
    const baseOf = new Map(s.base.filter((b) => b.collection === 'notes').map((b) => [b.id, b.doc]))
    const numberOf = (id: string) => {
      const d = baseOf.has(id) ? baseOf.get(id) : s.table.get(id)
      const n = (d as { _n?: unknown } | null | undefined)?._n
      return typeof n === 'number' ? n : undefined
    }
    const skip = (id: string) => this.rawIds.has(id) || client.lost.has(id)
    const held = new Set([...s.table.keys(), ...baseOf.keys()])
    // A row gone from the device ends its lifetime there: the doc may come back as one inserted again (S1).
    for (const id of client.heldN.keys()) if (!held.has(id)) client.heldN.delete(id)
    for (const id of held) {
      const n = numberOf(id)
      if (n === undefined || skip(id)) continue
      const was = client.heldN.get(id)
      if (was !== undefined && n < was) throw new Violation(`N2 ${client.name}: doc ${id} went back from _n ${was} to ${n} on the device`)
      client.heldN.set(id, Math.max(was ?? n, n))
    }
    const checkpoints = new Map(s.streams.map((r) => [r.key, canon(r.checkpoint)]))
    for (const d of this.deliveries) {
      if (d.client !== client || checkpoints.get(d.key) !== d.checkpoint) continue
      for (const [id, delivered] of d.docs) {
        const n = numberOf(id)
        if (n === undefined || skip(id) || n >= delivered) continue
        throw new Violation(`N2 ${client.name}: doc ${id} is held at _n ${n} after a response delivered it at ${delivered} (stream ${d.key})`)
      }
    }
  }

  /**
   * O1: a seq names one mutation for good. `_outbox` is keyed by seq, so a seq handed out twice (two workers of
   * one client) shows as a row whose name or arguments changed, or a row gone without its outcome. While queued,
   * every recorded row keeps its name and arguments; a queued (not online) row leaves only when the server
   * finished it or it moved to `_rejected`.
   */
  checkO1(client: Client, s: Snapshot): void {
    for (const [seq, was] of client.queued) {
      const row = s.outbox.find((r) => r.seq === seq)
      if (row) {
        const now = { name: row.name, args: canon(row.args) }
        if (now.name !== was.name || now.args !== was.args) {
          throw new Violation(`O1 ${client.name}: queued #${seq} was ${was.name} ${was.args}, the queue now holds ${now.name} ${now.args} under it`)
        }
        continue
      }
      client.queued.delete(seq)
      if (was.online) continue // an online row may also be dropped unsent (offline)
      const rejected = s.rejected.find((r) => r.seq === seq)
      if (rejected) {
        if (rejected.name !== was.name) throw new Violation(`O1 ${client.name}: queued #${seq} was ${was.name}, rejected as ${rejected.name}`)
        continue
      }
      if (!this.outcomeOf.has(`${client.clientId}:${seq}`)) {
        throw new Violation(`O1 ${client.name}: queued #${seq} ${was.name} left the queue without a server outcome or a rejection`)
      }
    }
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
      if (checkpoint !== undefined && entry.version !== null && (checkpoint as number) < entry.version) {
        throw new Violation(`I3 ${client.name}: ${what} acked ${acked} at checkpoint ${checkpoint}, but that finish was at version ${entry.version}`)
      }
    }
    // A reset stream keeps the `acked` of its last drain while it pulls again from null (`sweepPending`):
    // the checkpoint that covered that finish is gone, and the next drain sets `acked` with a new one.
    for (const r of s.streams) {
      if (r.acked !== undefined) checkAck(`stream ${r.key}`, r.acked, r.sweepPending ? undefined : (r.checkpoint ?? 0))
    }
    checkAck('_meta acked', (s.meta.get('acked') as number | undefined) ?? 0)
  }

  /**
   * H: while a late write's repair is queued, the safe mark stays below the last fresh number the repair took in its
   * last round before the hand-over: no reader passes a write that began after the landing before the repair lands.
   * Not past the library's bound on attempts (HOLD_ATTEMPTS), nor once the process stalled (the reaper takes its
   * numbers) or died, nor when that number was taken under a liveness already `lost()` at the hand-over. Checked
   * after every step; the docs of a queued repair are what I3m skips (see there).
   */
  async checkHolds(): Promise<void> {
    const active = this.repairs.filter((r) => r.checking)
    if (active.length === 0) return
    const record = await this.db!.collection<{ _id: string; seq: number; pending?: { n: number }[] }>('sync-numbers').findOne({ _id: 'notes' })
    if (!record) return
    const pending = (record.pending ?? []).map((p) => p.n)
    const mark = pending.length > 0 ? Math.min(...pending) - 1 : record.seq
    for (const r of active) {
      if (mark >= r.h!) throw new Violation(`H a repair of ${r.ids.join(',')} is queued (attempts ${r.attempts}), but the safe mark ${mark} passed its number ${r.h}`)
    }
  }

  /**
   * I3 on MongoDB, where a checkpoint is no counter: what I3 guards, checked on the data.
   * A clean stream with `acked` N (not reset since) holds every doc at least as new as the server had it at N's
   * finish: for each doc, its membership in the stream and its server-truth content (the `_base` copy, else the
   * table) match versions no older than the one current at that finish. Docs a raw write or a local loss touched
   * are skipped, and so are the docs of a queued repair for finishes between its landing and the repair done
   * (or dropped): readers may already be past their number (H checks what the hold keeps instead).
   */
  checkI3m(client: Client, s: Snapshot): void {
    const baseOf = new Map(s.base.filter((b) => b.collection === 'notes').map((b) => [b.id, b.doc]))
    const now = accessKey(client)
    for (const r of s.streams) {
      if (!r.acked || r.sweepPending || r.dirty || r.collection !== 'notes') continue
      // Read under another access than the client's now: the stream resets at its next pull (a fingerprint change).
      const under = client.readUnder.get(`${r.key}|${canon(r.checkpoint)}`)
      if (under === undefined ? client.accessChanged : under !== now) {
        this.count('i3mAccessWait')
        continue
      }
      const finish = this.finishes.find((f) => f.clientId === client.clientId && f.seq === r.acked)
      if (!finish) continue // I3 already failed
      // A late doc under a queued repair: readers may already be past its number, and writers that held numbers
      // below the repair's finish after it; it reaches them once the repair lands (H checks what the hold keeps).
      const repairing = new Set(this.repairs.filter((q) => q.from <= finish.order && finish.order < q.to).flatMap((q) => q.ids))
      // A doc hidden between a write and its tags (a `hidden` version) is seen by no one: held or not, it matches.
      const skip = (id: string) => this.rawIds.has(id) || client.lost.has(id) || repairing.has(id)
      const held = new Set(s.members.filter((m) => m.collection === 'notes' && m.scope === r.scope).map((m) => m.id))
      for (const [id, versions] of this.history) {
        if (skip(id)) continue
        let k = -1
        for (let i = 0; i < versions.length && versions[i].order < finish.order; i++) k = i
        if (k < 0) continue
        // Hidden at that finish: a reader may hold it as it was before (the departure not read yet) or not at all.
        while (k > 0 && versions[k].hidden) k--
        const newer = versions.slice(k)
        const inStream = (d: Note | null) => !!d && sees(client.access, d) && d.scope === r.scope
        const isHeld = held.has(id)
        const view = isHeld ? (baseOf.has(id) ? baseOf.get(id)! : (s.table.get(id) ?? null)) : null
        const member = newer.some((v) => inStream(v.doc) === isHeld)
        const content = !isHeld || newer.some((v) => canon(v.doc) === canon(view))
        if (member && content) continue
        throw new Violation(
          `I3m ${client.name}: stream ${r.key} acked ${r.acked}, doc ${id} ${isHeld ? `held as ${canon(view)}` : 'not held'}, but at that finish the server had ${canon(versions[k].doc)}; since: ${canon(newer.slice(1).map((v) => v.doc))}`,
        )
      }
    }
  }

  /**
   * No effect twice in the table: a held doc whose `_base` version already includes a sent row's effect must
   * not get that row replayed. "Includes": the first history version equal to `_base` was written after that
   * row's (successful) handler run started. Rows the library replays but whose effect the server version
   * has are skipped in this model; any difference from the table is an effect shown twice.
   */
  async checkTable(client: Client, s: Snapshot): Promise<void> {
    const baseOf = new Map(s.base.filter((b) => b.collection === 'notes').map((b) => [b.id, b.doc]))
    const held = new Set(s.members.filter((m) => m.collection === 'notes').map((m) => m.id))
    const checked = (id: string) => held.has(id) && baseOf.has(id) && !this.rawIds.has(id) && !client.lost.has(id)
    const included = (seq: number, id: string): boolean => {
      if (!checked(id)) return false
      // The handler ran to the end (its finish may still be held): its writes are in the history.
      const start = this.startOrder.get(`${client.clientId}:${seq}`)
      if (!this.successes.get(`${client.clientId}:${seq}`) || start === undefined) return false
      const first = this.history.get(id)?.find((v) => canon(v.doc) === canon(baseOf.get(id)))
      return !!first && first.order > start
    }
    const [limit] = client.candidates!.keys()
    const model = await replayModel(s, (seq) => seq <= limit, included)
    for (const id of [...baseOf.keys()].sort()) {
      if (!checked(id) || canon(s.table.get(id) ?? null) === canon(model.get(id) ?? null)) continue
      throw new Violation(
        `Table ${client.name}: doc ${id} is ${canon(s.table.get(id) ?? null)}, but its server version ${canon(baseOf.get(id))} already has the effect of a replayed row: ${canon(model.get(id) ?? null)}\n${await this.explain(client, s, id)}`,
      )
    }
  }

  // ---- steps ----

  async run(): Promise<void> {
    Dexie.on('storagemutated', this.onMutated)
    await this.backend.init()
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
    this.stepIndex++
    // A held finish lives a few steps at most: the claim must not outlive the journal's runTimeout.
    const stale = this.gated.find((g) => this.stepIndex - g.step > 20)
    if (stale) return this.openGate(stale)
    // So does a handler parked at a gate: it holds the claim too.
    const parkedHandler = this.parks.find((p) => p.task.kind === 'handler' && this.stepIndex - p.step > 20)
    if (parkedHandler) return this.openPark(parkedHandler)
    const handlerRuns = this.handlerTasks.size > 0
    const crashable = this.procs.some((p) => p.crashable && !p.dead && this.parks.some((q) => q.task.proc === p))
    // A stalled process's parked calls wait for it to resume.
    const openable = this.parks.filter((p) => !p.task.proc?.stalled)
    const stallable = this.procs.some((p) => p.crashable && !p.dead && !p.stalled && this.parks.some((q) => q.task.proc === p))
    const options: [number, () => Promise<void>][] = [
      [30, () => this.stepMutate()],
      [12, () => this.stepPull()],
      [this.mongo ? this.profile.push : 4, () => this.stepPush()],
      [this.parked.length > 0 ? 34 : 0, () => this.stepRelease()],
      [this.mongo ? this.profile.serverWrites : 5, () => this.serverWrite()],
      [4, () => this.stepScopes()],
      [3, () => this.stepCloseOrOpen()],
      [2, () => this.stepCrash()],
      [3, () => this.stepClock()],
      [3, () => this.stepResync()],
      // A jump past the journal's runTimeout would let a held claim lapse: not while a finish is held or a handler runs.
      [this.mongo && this.gated.length === 0 && !handlerRuns ? 1 : 0, () => this.stepServerClock()],
      [this.gated.length > 0 ? 3 : 0, () => this.openGate(this.pick(this.gated))],
      [this.clients.some((c) => (c.last?.rejected.length ?? 0) > 0) ? 4 : 0, () => this.stepRejected()],
      // Worker mode only (a zero weight leaves the draws of one-thread seeds as they were).
      [this.workerMode ? 2 : 0, () => this.stepUnresponsive()],
      [this.workerMode ? 2 : 0, () => this.stepWorkerRestart()],
      // MongoDB only: the gated writes.
      [this.mongo && openable.length > 0 ? this.profile.openPark : 0, () => this.openPark(this.pick(openable))],
      [this.mongo && crashable ? this.profile.crash : 0, () => this.stepProcCrash()],
      [this.mongo ? this.profile.reaper : 0, () => this.stepReaper()],
      // Zero weights (the default profile) leave the draws of the other steps as they were.
      [this.mongo && stallable ? this.profile.stall : 0, () => this.stepStall()],
      [this.mongo && this.procs.some((p) => p.stalled && !p.dead) ? this.profile.stall * 2 : 0, () => this.stepResume()],
      // Access changes (zero weights by default too).
      [this.mongo ? this.profile.accessWrites : 0, () => this.stepAccessWrite()],
      [this.mongo ? this.profile.grants : 0, () => this.stepGrant()],
      [this.mongo && this.o.staleRules ? 2 : 0, () => this.stepStaleWrite()],
      [this.mongo && this.stale.size > 0 ? 3 : 0, () => this.stepRetag()],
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

  /**
   * A mutation on a random ready tab. `unresponsive` (worker mode): before it, the tab's page stops answering the
   * next 1–3 messages of the `apply` exchange; the worker then waits `APPLY_TIMEOUT` and rolls the transaction back.
   */
  async stepMutate(unresponsive = false): Promise<void> {
    const picked = this.randomTab(true)
    if (!picked) return
    this.localOnly = true
    const { client, tab } = picked
    let dropped = 0
    if (unresponsive) {
      let budget = 1 + Math.floor(this.rand() * 3)
      tab.drop = (m, from) => {
        const hit = from === 'page' ? isCall(m, 'apply.op') || isCall(m, 'apply.done') : m?.t === 'evt' && m.event === 'apply'
        if (!hit || budget === 0) return false
        budget--
        dropped++
        return true
      }
    }
    try {
      await this.mutateOn(client, tab, unresponsive ? () => dropped : null)
    } finally {
      tab.drop = null
      if (dropped > 0) this.count('pageUnresponsive')
    }
  }

  /** `dropped`: on an unresponsive page, how many messages of the exchange were lost so far. */
  async mutateOn(client: Client, tab: Tab, dropped: (() => number) | null): Promise<void> {
    const unresponsive = dropped !== null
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
    // The page stopped answering: the worker gives up after APPLY_TIMEOUT, which `settle()` waits for; the page's
    // own timers of the exchange are real ones it does not see.
    if (unresponsive && !ONLINE.has(name) && outcome === 'pending') {
      let timer: ReturnType<typeof setTimeout> | undefined
      const bound = new Promise<void>((resolve) => (timer = setTimeout(resolve, 50 * APPLY_TIMEOUT)))
      await Promise.race([promise, bound])
      clearTimeout(timer)
      if (outcome === 'pending') throw new Violation(`mutate ${name} on an unresponsive page did not settle within ${50 * APPLY_TIMEOUT} ms`)
      await settle()
    }
    const snap = await this.snapshot(client)
    const after = snap.meta.get('lastSeq') as number | undefined
    const seq = after !== undefined && after !== before ? after : undefined
    if (seq !== undefined && seq <= client.maxSeq) throw new Violation(`I2 ${client.name}: new seq ${seq} is not above ${client.maxSeq}`)
    const online = ONLINE.has(name)
    // The page dropped part of the `apply` exchange: the transaction must have rolled back.
    if (dropped && dropped() > 0 && !online && seq !== undefined) {
      throw new Violation(`mutate ${name} queued #${seq} though the page dropped ${dropped()} messages of its apply`)
    }
    const row = seq === undefined ? undefined : snap.outbox.find((r) => r.seq === seq)
    if (row) client.queued.set(seq!, { name: row.name, args: canon(row.args), online })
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
          entry.value = (value as { result?: unknown }).result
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
      // `_outbox` rows are added, never put: a seq handed out twice fails the add instead of overwriting.
      if (/ConstraintError|Key already exists|constraint was not satisfied/.test(`${(value as Error)?.name} ${errText(value)}`)) {
        throw new Violation(`O1 ${client.name}: mutate ${name} was refused because its seq is taken: ${errText(value)}`)
      }
      // Which side's timer fired first decides the message of an unanswered apply: not part of the step text.
      const timedOut = unresponsive && value instanceof SyncError && value.code === 'internal'
      this.note(`${tab.label} mutate ${name} ${canon(args)} → refused locally (${timedOut ? 'the page did not answer' : errText(value)})`)
      this.count(timedOut ? 'refusedUnresponsive' : 'refused')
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
    const { client, tab } = picked
    await this.watchedPull(client, tab)
    this.note(`${tab.label} pull`)
  }

  /**
   * `pull()` on a tab, its round watched for G1: the docs its own streams hold now (the last snapshot) that the
   * server already shows this client in no scope. Resolves once the watch is taken; `done` settles with the
   * round and never rejects.
   */
  async watchedPull(client: Client, tab: Tab): Promise<{ done: Promise<void> }> {
    const s = client.last!
    const server = await this.serverDocs()
    const held = new Set(s.members.filter((m) => m.collection === 'notes' && tab.scopes.includes(m.scope)).map((m) => m.id))
    const gone = [...held].filter((id) => !this.seenBy(client, server.get(id))).sort()
    const w: Watch = {
      client,
      tab,
      sync: tab.sync!,
      transport: tab.transport,
      epoch: tab.epoch,
      clock: tab.clock.t,
      order: this.order,
      gone,
      touched: new Set(s.outbox.flatMap((r) => idsOf(r.args as Args))),
      guests: 0,
      requests: 0,
      tainted: null,
      state: 'running',
    }
    this.watches.push(w)
    const done = tab.sync!.pull().then(
      () => {
        w.state = 'done'
      },
      () => {
        w.state = 'failed'
      },
    )
    return { done }
  }

  /**
   * G1 (no ghost): once a watched round ended clean, no doc its own streams held when it started and the server
   * already showed this client in no scope is left in the local table, wherever else it is held: another tab's
   * live stream, a crashed tab's included, is pulled as a guest and delivers its removal. Docs a queued mutation
   * named, docs written past the removal log (raw), lost locally or shown again since are skipped.
   */
  async checkG1(): Promise<void> {
    for (const w of this.watches) for (const r of w.client.last!.outbox) for (const id of idsOf(r.args as Args)) w.touched.add(id)
    const due = this.watches.filter((w) => w.state !== 'running')
    if (due.length === 0) return
    this.watches = this.watches.filter((w) => w.state === 'running')
    const server = await this.serverDocs()
    for (const w of due) {
      const { client, tab } = w
      if (w.state === 'failed') continue
      if (!w.tainted && tab.sync !== w.sync) w.tainted = 'the instance closed'
      if (!w.tainted && tab.epoch !== w.epoch) w.tainted = 'the scopes changed'
      if (!w.tainted && tab.clock.t !== w.clock) w.tainted = 'the clock moved'
      if (w.tainted) {
        this.count('g1Skipped')
        continue
      }
      this.count('g1Checked')
      this.count('guestPull', w.guests)
      const s = client.last!
      for (const id of w.gone) {
        if (this.seenBy(client, server.get(id))) continue
        const back = (this.history.get(id) ?? []).some((v) => v.order > w.order && this.seenBy(client, v.doc))
        // Hidden between a write and its tags: its readers may not have read its departure yet (see I3m).
        if (back || this.rawIds.has(id) || client.lost.has(id) || w.touched.has(id) || this.hiding.has(id)) continue
        this.count('g1Gone')
        if (!s.table.has(id)) continue
        throw new Violation(`G1 ${client.name}: ${tab.label}'s round ended clean, but doc ${id}, gone from the server before it, is still in the table\n${await this.explain(client, s, id)}`)
      }
    }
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
      // The finish window: the handler writes, its finish waits; the client's pulls meanwhile are answered busy.
      if (p.op === 'push' && how !== 'drop-request' && !this.failNextHandler && this.chance(0.3)) return this.releaseGated(p, how)
      if (p.op === 'push' && how !== 'drop-request' && this.mongo && this.chance(0.15)) this.skewNextHandler = true
    }
    await this.release(p, how)
    // Unused when the handler did not run (a repeat, a crash).
    this.skewNextHandler = false
  }

  /** Releases a push whose finish is held at a gate until `openGate`. */
  async releaseGated(p: Parked, how: 'deliver' | 'drop-response'): Promise<void> {
    // A lost answer is lost at once: the client goes on (pulls, repeats) while the finish is held.
    const key = `${this.clients[p.client].clientId}:${p.seq}`
    let open!: () => void
    let reached!: () => void
    const opened = new Promise<void>((r) => (open = r))
    const waiting = new Promise<void>((r) => (reached = r))
    this.nextGate = { key, open, opened, reached, waiting }
    this.note(`gate the finish of c${p.client} #${p.seq}`)
    const done = this.release(p, how === 'drop-response' ? 'lose-response' : how)
    // Either the finish waits at the gate, or the push ended without one (done, busy, rejected before running).
    const held = await Promise.race([waiting.then(() => true), done.then(() => false)])
    this.nextGate = null
    // The push answer, if delivered, comes once the gate opens: its rebase happens in that step.
    const rebase = how === 'deliver' ? `${this.clients[p.client].name}|meta` : null
    if (held) this.gated.push({ key, label: `c${p.client} #${p.seq}`, open, done, step: this.stepIndex, rebase })
  }

  async openGate(g: (typeof this.gated)[number]): Promise<void> {
    this.gated.splice(this.gated.indexOf(g), 1)
    this.note(`open the finish of ${g.label}`)
    if (g.rebase) this.rebaseKinds.add(g.rebase)
    g.open()
    await g.done
  }

  async release(p: Parked, how: 'deliver' | 'drop-request' | 'drop-response' | 'lose-response'): Promise<void> {
    this.parked.splice(this.parked.indexOf(p), 1)
    const crash = this.failNextHandler ? ' +crash' : ''
    this.note(`release c${p.client} ${p.label} ${how}${crash}`)
    this.count(`release:${how}`)
    if (p.op === 'push') {
      const key = `${p.client}:${p.seq}`
      if (how === 'drop-response' || how === 'lose-response') this.lostResponses.add(key)
      else if (how === 'deliver' && this.lostResponses.has(key)) this.count('repeatAfterLostResponse')
    }
    // Which limit a rebase in this step may use: a push answer rebases in the pusher (`_meta` `acked`), a pull
    // answer in the round of that tab (`liveAcked` at its clock, with the drain it applies). A digest answer
    // drops ghosts in the reconciliation, which runs before the round it precedes claims its leases: that
    // rebase sees the stream rows as they were before the step.
    const name = this.clients[p.client].name
    const rebase = how !== 'deliver' ? undefined : p.op === 'push' ? `${name}|meta` : `${name}|${p.op === 'digest' ? 'before' : 'live'}@${p.tab}`
    // MongoDB: 500 per call, so the lag window spans twenty; once quiet, every call moves the clock past it, so
    // the last writes reach every pull.
    this.serverClock.t += !this.mongo ? 10 : this.quiet ? LAG + 1 : 500
    // MongoDB: the call runs as a task until it ends or parks at a gate (a handler's write, a stream's read). A
    // parked call's answer arrives, and is rebased with, in the step that lets it end (`openPark`).
    const task = await this.runTask({ kind: 'call', label: `c${p.client} ${p.label}` }, () => p.transport.release(p.id, how))
    if (rebase && (task.finished || !this.mongo)) this.rebaseKinds.add(rebase)
    else if (rebase) task.rebase = rebase
    this.failNextHandler = false
  }

  async stepScopes(): Promise<void> {
    const picked = this.randomTab()
    if (!picked) return
    const { client, tab } = picked
    if (client.last?.outbox.some((r) => r.sent)) this.count('scopeChangeWithSentRow')
    tab.scopes = this.chance(0.1) ? [] : this.randomScopes()
    tab.epoch++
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

  /**
   * A tab dies without `close()`: its leases stay until they lapse, so its streams stay live for the other tabs
   * (whose rounds pull them as guests). Its calls in flight are lost (a push's after the server got it, half of
   * the time), and so is every later call of the instance; it is closed only at quiescence.
   */
  async stepCrash(): Promise<void> {
    const picked = this.randomTab()
    if (!picked) return
    await this.crash(picked.tab)
  }

  /** Worker mode: a mutation while the tab's page stops answering a few messages of its `apply` exchange. */
  async stepUnresponsive(): Promise<void> {
    await this.stepMutate(true)
  }

  /**
   * Worker mode: the tab's worker is killed and the tab opens a new instance, as a reload does. The killed
   * instance is a crash (its calls in flight are lost), except that its worker's core closes with the port.
   */
  async stepWorkerRestart(): Promise<void> {
    const picked = this.randomTab()
    if (!picked) return
    const { client, tab } = picked
    tab.worker!.kill()
    this.count('workerRestart')
    this.note(`${tab.label} worker killed`)
    await this.crash(tab)
    this.openTab(client, tab)
    this.note(`${tab.label} reopened with a new worker (instance ${tab.instance})`)
  }

  async crash(tab: Tab): Promise<void> {
    const sync = tab.sync!
    tab.sync = null
    tab.ready = false
    this.crashed.push(sync)
    this.dead.add(tab.transport)
    this.count('tabCrash')
    this.note(`${tab.label} crash`)
    for (const p of this.parked.filter((q) => q.transport === tab.transport).sort((a, b) => a.stamp - b.stamp)) {
      await this.release(p, p.op === 'push' && this.chance(0.5) ? 'drop-response' : 'drop-request')
    }
  }

  /**
   * `resync()` on a tab, half of the time after local storage lost a doc one of its active streams holds (doc and
   * memberships gone, as after an eviction): the digest then misses an id and the stream is reset at once.
   */
  async stepResync(): Promise<void> {
    const picked = this.randomTab(true)
    if (!picked) return
    const { client, tab } = picked
    let lost = ''
    if (this.chance(0.5) && client.last) {
      const s = client.last
      // Never a doc a queued mutation touches: its loss would change what R6b replays, not just the stored data.
      const based = new Set([
        ...s.base.map((b) => b.id),
        ...s.outbox.flatMap((r) => idsOf(r.args as Args)),
      ])
      const held = s.members.filter((m) => tab.scopes.includes(m.scope) && !based.has(m.id)).map((m) => m.id)
      if (held.length > 0) {
        lost = this.pick([...new Set(held)].sort())
        const db = client.inspector!
        await db.transaction('rw', ['notes', '_members'], async () => {
          await db.table('notes').delete(lost)
          await db.table('_members').where('[collection+id]').equals(['notes', lost]).delete()
        })
        this.count('lostLocally')
        client.lost.add(lost)
      }
    }
    tab.sync!.resync('notes').catch(() => {})
    this.note(`${tab.label} resync${lost ? ` after losing ${lost} locally` : ''}`)
  }

  /** MongoDB: a server process with writers parked inside it dies; a new one takes its place. */
  async stepProcCrash(): Promise<void> {
    await this.crashProc(this.pick(this.procs.filter((p) => p.crashable && !p.dead && this.parks.some((q) => q.task.proc === p))))
  }

  /**
   * MongoDB: the processes' monotonic clock moves (up to the liveness window) and every live process beats and
   * runs its reaper pass: the numbers of a process dead for longer than the window are removed.
   */
  async stepReaper(): Promise<void> {
    const by = 1 + Math.floor(this.rand() * DEAD_AFTER)
    this.note(`reaper clock +${by}`)
    await this.reap(by)
  }

  /**
   * MongoDB: a server process holding parked writers stalls (a long GC pause, a frozen VM): it stops beating while
   * the clock of the others moves past the liveness window, and their reaper removes its numbers and its process
   * record. Its writers stay parked, still holding their tickets, while other steps run (devices read past the
   * reaped numbers) until `stepResume`.
   */
  async stepStall(): Promise<void> {
    const proc = this.pick(this.procs.filter((p) => p.crashable && !p.dead && !p.stalled && this.parks.some((q) => q.task.proc === p)))
    proc.stalled = true
    const held = this.parks.filter((q) => q.task.proc === proc)
    this.note(`process p${proc.id} stalls (${held.map((p) => `${p.task.label} at ${p.point}`).join(', ')})`)
    this.count('stalled')
    // Its numbers, a queued repair's hold included, are reaped: H no longer holds them (the documented limit).
    for (const r of this.repairs) if (r.proc === proc) r.checking = false
    await this.reap(DEAD_AFTER + 2 * HEARTBEAT)
  }

  /** MongoDB: a stalled process resumes. */
  async stepResume(): Promise<void> {
    await this.resumeProc(this.pick(this.procs.filter((p) => p.stalled && !p.dead)))
  }

  /**
   * A stalled process resumes, in an order drawn from `resumeRand`: its heartbeat timer fires first and its beat
   * lands, then each of its parked writers goes on; or its writers go on first (what they awaited returns before
   * the timer fires) and the tick runs after them. Each writer runs to its end in this step, except at the repair
   * beat of a late write (the `beat` gate parks even a steady writer): other steps may run between the late write
   * and its repair.
   */
  async resumeProc(proc: Proc): Promise<void> {
    proc.stalled = false
    const tickFirst = this.resumeRand() < 0.5
    this.note(`process p${proc.id} resumes${tickFirst ? '' : ', its writers before its heartbeat'}`)
    this.count('resumed')
    if (!tickFirst) this.count('resumedWritersFirst')
    if (tickFirst) await proc.real.tick()
    for (const p of this.parks.filter((q) => q.task.proc === proc)) {
      p.task.steady = true
      await this.openPark(p, 'resume')
    }
    if (!tickFirst) await proc.real.tick()
  }

  /**
   * MongoDB only: the server clock jumps a month. Every checkpoint is now older than the removal log keeps
   * (`ttlDays - 1`), so the next pull of each stream is answered with `reset` and the stream loads again.
   */
  async stepServerClock(): Promise<void> {
    this.serverClock.t += 30 * 86_400_000
    this.note('server clock +30d')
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
    this.localOnly = true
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
      if (this.gated.length > 0) {
        await this.openGate(this.gated[0])
        await settle()
        await this.checkStep()
        continue
      }
      if (this.parks.length > 0) {
        await this.openPark(this.parks[0])
        await settle()
        await this.checkStep()
        continue
      }
      if (this.parked.length === 0) {
        if (finished) return
        throw new Violation('quiescence: a call hangs with nothing parked')
      }
      const oldest = [...this.parked].sort((a, b) => a.stamp - b.stamp)[0]
      await this.release(oldest, 'deliver')
      await settle()
      await this.checkStep()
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
          // A MongoDB checkpoint follows the server clock (its removal cursor), which every call moves.
          streams: s.streams.map((r) => ({ ...r, lastPulledAt: null, lastDigestAt: null, ...(this.mongo ? { checkpoint: null } : {}) })),
        }),
      )
    }
    parts.push(canon([...(await this.serverDocs()).entries()].sort()))
    return parts.join('\n')
  }

  /**
   * The ghost a guest pull exists for, once per client with two open tabs A and B whose scopes each have one the
   * other lacks, without faults and on one wall clock: A and B pull; A crashes, keeping its leases; the server
   * moves a doc only A's stream holds into a scope of B's; B pulls (now both streams hold it); the server removes
   * it; B pulls. B's stream sees the removal and leaves A's stream in doubt: G1 wants that settled in the same
   * round, by B pulling A's stream as a guest.
   */
  async ghostProbe(): Promise<void> {
    const pulled = async (client: Client, tab: Tab) => {
      await this.drive((await this.watchedPull(client, tab)).done)
      await this.checkStep()
    }
    await this.drive(Promise.resolve())
    await this.checkStep()
    for (const client of this.clients) {
      if (client.tabs.length < 2) continue
      for (const tab of client.tabs) if (!tab.sync) this.openTab(client, tab)
      await this.drive(Promise.all(client.tabs.map((x) => x.sync!.ready)))
      await this.checkStep()
      const [a, b] = this.chance(0.5) ? [client.tabs[0], client.tabs[1]] : [client.tabs[1], client.tabs[0]]
      if (!a.scopes.some((x) => !b.scopes.includes(x)) || !b.scopes.some((x) => !a.scopes.includes(x))) {
        // Each gets a scope the other lacks.
        const x = this.pick(SCOPES)
        const y = this.pick(SCOPES.filter((z) => z !== x))
        for (const [tab, scopes] of [[a, [x]], [b, [y]]] as const) {
          tab.scopes = [...scopes]
          tab.epoch++
          tab.sync!.scopes('notes').set(tab.scopes)
          this.note(`${tab.label} scopes [${tab.scopes.join(',')}]`)
        }
      }
      const t = Math.max(...client.tabs.map((x) => x.clock.t))
      for (const x of client.tabs) x.clock.t = t
      const only = (s: Snapshot, docs: Map<string, Note>) => {
        const queued = new Set(s.outbox.flatMap((r) => idsOf(r.args as Args)))
        const ids = s.members.filter((m) => m.collection === 'notes' && a.scopes.includes(m.scope) && !b.scopes.includes(m.scope)).map((m) => m.id)
        return [...new Set(ids)].filter((id) => !queued.has(id) && !this.rawIds.has(id) && this.seenBy(client, docs.get(id))).sort()
      }
      if (only(client.last!, await this.serverDocs()).length === 0) {
        // A doc for A alone to hold.
        const doc: Note = { _id: this.freshId(), owner: client.owner, scope: this.pick(a.scopes.filter((x) => !b.scopes.includes(x))), title: this.serverTitle('ghost'), n: 0 }
        await this.serverPut(doc)
        this.note(`ghost probe: server put ${doc._id} ${client.owner}/${doc.scope}`)
      }
      await pulled(client, a)
      await pulled(client, b)
      const docs = await this.serverDocs()
      const held = only(client.last!, docs)
      if (held.length === 0) {
        this.note(`ghost probe c${client.index}: no doc only ${a.label} holds`)
        continue
      }
      const id = this.pick(held)
      await this.crash(a)
      const moved: Note = { ...docs.get(id)!, scope: this.pick(b.scopes.filter((x) => !a.scopes.includes(x))) }
      await this.serverPut(moved)
      this.note(`ghost probe: server move ${id} → ${moved.scope}`)
      await this.checkStep()
      await pulled(client, b)
      await this.serverRemove(id)
      this.note(`ghost probe: server remove ${id}`)
      await this.checkStep()
      await pulled(client, b)
      this.count('ghostProbe')
    }
  }

  async quiesce(): Promise<void> {
    this.quiet = true
    this.note('--- quiescence ---')
    if (this.mongo) {
      // Nothing parks from now on; the writes in flight end, and the numbers of the dead processes are reaped
      // (a first pass sees their beats, a later one past the liveness window removes them).
      this.gatesOn = false
      for (const proc of this.procs) if (proc.stalled && !proc.dead) await this.resumeProc(proc)
      await this.drive(Promise.resolve())
      await this.checkStep()
      for (let i = 0; i < 3; i++) await this.reap(DEAD_AFTER + 1)
      if (this.procs.some((p) => p.dead && p.by !== undefined && !p.reaped)) throw new Violation('quiescence: a dead process keeps numbers in flight past the reaper')
      // Progress: every write ended and every repair a live process kept was done on its ticks: nothing in flight.
      const left = (await this.db!.collection<{ _id: string; pending?: { n: number }[] }>('sync-numbers').findOne({ _id: 'notes' }))?.pending ?? []
      if (left.length > 0) throw new Violation(`quiescence: numbers ${left.map((p) => p.n).join(', ')} stay in flight after every write ended`)
      await this.repairHidden()
      await this.checkStep()
    }
    await this.ghostProbe()
    // Crashed instances go for good: their online rows (no longer held by a live instance) can be cancelled.
    await this.drive(Promise.all(this.crashed.splice(0).map((sync) => sync.close().catch(() => {}))))
    for (const client of this.clients) for (const tab of client.tabs) if (!tab.sync) this.openTab(client, tab)
    await this.drive(Promise.all(this.clients.flatMap((c) => c.tabs.map((t) => t.sync!.ready))))
    await this.checkStep()
    // Every lease stamped so far lapses: only the tabs that pull from now on hold streams.
    const t = Math.max(...this.clients.flatMap((c) => c.tabs.map((tab) => tab.clock.t))) + LEASE + 1
    for (const client of this.clients) for (const tab of client.tabs) tab.clock.t = t
    await this.checkStep()
    // MongoDB: `resync` passes over a stream still in its first load, and a snapshot may have passed the id of a
    // raw insert stamped in the past: every stream drains first, then reconciliation sees them all.
    if (this.mongo) {
      for (const client of this.clients) {
        for (const tab of client.tabs) {
          await this.drive(tab.sync!.pull().catch(() => {}))
          await this.checkStep()
        }
      }
    }
    // Local losses (see `stepResync`) are repaired only by reconciliation, which the steps may have cut short.
    for (const client of this.clients) {
      for (const tab of client.tabs) {
        await this.drive(tab.sync!.resync('notes').catch(() => {}))
        await this.checkStep()
      }
    }
    let previous = ''
    let stable = 0
    for (let round = 0; round < 40 && stable < 2; round++) {
      for (const client of this.clients) {
        for (const tab of client.tabs) {
          await this.drive((await this.watchedPull(client, tab)).done)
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

  /**
   * MongoDB: no doc is left hidden (`~retag`) once the writes ended. The views (`serverDocs`, `docsById`) pass over
   * a hidden doc as one no one sees yet; one hidden for good (a tag stamp skipped or undone) would read as absent.
   */
  async checkNoneHidden(when: string): Promise<void> {
    if (!this.mongo) return
    // Only a doc a refused write left hidden stays so: its owner is a value no rule can read.
    const left = (await this.raw!.find({ _tags: '~retag' }).toArray()).filter((d) => !this.stuck.has(d._id) || this.taggable(d))
    if (left.length > 0) throw new Violation(`H quiescence: docs ${left.map((d) => `${String(d._id)}@${d._n}`).join(', ')} stay hidden (~retag) ${when}`)
  }

  /**
   * MongoDB, once every write ended: the docs still hidden are those the model knows stay hidden for good (`stuck`);
   * `retag()` tags those a writer left (it died or gave up between hiding and tagging) and the docs tagged under
   * other rules (`staleRules`), as the documented repair does. Any other hidden doc is a broken tag stamp.
   */
  async repairHidden(): Promise<void> {
    const left = await this.raw!.find({ _tags: '~retag' }).sort({ _id: 1 }).toArray()
    const unknown = left.filter((d) => !this.stuck.has(d._id))
    if (unknown.length > 0) {
      throw new Violation(`H quiescence: docs ${unknown.map((d) => `${String(d._id)}@${d._n}`).join(', ')} stay hidden (~retag) after every write ended, though no writer died or gave up holding them`)
    }
    if (this.stale.size > 0 || left.some((d) => this.taggable(d))) await this.stepRetag()
    await this.checkNoneHidden('after every write ended')
  }

  async checkQuiet(): Promise<void> {
    await this.checkNoneHidden('at the end')
    const server = await this.serverDocs()
    for (const client of this.clients) {
      const s = await this.snapshot(client)
      // Q1
      if (s.outbox.length > 0) throw new Violation(`Q1 ${client.name}: queue not empty: ${canon(s.outbox)}\n${await this.explain(client, s, '')}\n  tabs: ${client.tabs.map((t) => `${t.label}[${t.scopes}]@${t.clock.t}`).join(' ')}; lastSeq on server ${this.lastSeqOf.get(client.clientId!)}`)
      if (s.base.length > 0) throw new Violation(`Q1 ${client.name}: _base not empty: ${canon(s.base)}`)
      // Q2
      const active = new Set(client.tabs.flatMap((t) => t.scopes))
      const expected = [...server.values()].filter((d) => this.seenBy(client, d) && active.has(d.scope))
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
        // Q6: an online call that ended ok resolved with the result its journal outcome recorded.
        if (entry.result !== 'ok') continue
        const stored = outcome && 'ok' in outcome ? outcome.result : undefined
        if (stored === undefined) throw new Violation(`Q6 ${client.name}: online #${entry.seq} ended ok with ${canon(entry.value)}, the journal has no result`)
        const recorded = decode(stored)
        if (!isDeepStrictEqual(entry.value, recorded)) {
          throw new Violation(`Q6 ${client.name}: online #${entry.seq} resolved with ${canon(entry.value)}, the journal recorded ${canon(recorded)}`)
        }
        this.count('online:result')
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
      else if (entry.kind === 'slot') continue
      else {
        try {
          serverEffect(model, entry.owner, entry.name, entry.args, entry.access)
        } catch (e) {
          throw new Violation(`Q5: ${entry.clientId}:${entry.seq} ${entry.name} is ok in the journal, but the model rejects it: ${errText(e)}`)
        }
      }
    }
    const ids = new Set([...model.keys(), ...server.keys()])
    // The log replays effects, not numbers: only the server hands out `_n`, so content is compared without it.
    const content = (d: Note | undefined) => {
      if (!d) return null
      const { _n: _, ...rest } = d as Note & { _n?: number }
      return rest
    }
    for (const id of [...ids].sort()) {
      if (canon(content(model.get(id))) !== canon(content(server.get(id)))) {
        throw new Violation(`Q5: doc ${id} on the server is ${canon(server.get(id) ?? null)}, the model says ${canon(model.get(id) ?? null)}`)
      }
    }
    this.count('serverDocs', server.size)
  }

  async dispose(): Promise<void> {
    Dexie.on('storagemutated').unsubscribe(this.onMutated)
    // A run that failed may leave calls parked at gates: they fail, so their chains end before the database goes.
    this.gatesOn = false
    for (const p of this.parks.splice(0)) {
      const ready = this.untilParked(p.task)
      p.fail(new Crashed())
      await ready
    }
    const closing = [
      ...this.clients.flatMap((c) => c.tabs.map((t) => t.sync?.close().catch(() => {}))),
      ...this.crashed.map((sync) => sync.close().catch(() => {})),
    ]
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
    for (const proc of this.procs) if (!proc.dead) await proc.real.stop().catch(() => {})
    await this.backend.dispose()
  }
}

let runCounter = 0

/** What a client may see now, as one string: equal for two accesses that hold the same tags. */
function accessKey(client: Client): string {
  return [...new Set(accessTags(client.access))].sort().join('\n')
}

function errText(e: unknown): string {
  if (e instanceof SyncRejected) return `SyncRejected(${e.reason.code})`
  if (e instanceof SyncError) return `SyncError(${e.code}: ${e.message})`
  // Without the run's database name (each run has its own): the steps of a seed stay the same from run to run.
  if (e instanceof Error) return e.message.replace(/collection: \w+\./g, 'collection: ')
  return String(e)
}
