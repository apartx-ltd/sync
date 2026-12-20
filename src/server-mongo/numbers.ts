import type { ClientSession, Db } from 'mongodb'
import { SyncError } from '../protocol'

/**
 * Change numbers of a collection: a per-collection service record `{ _id: collection, seq, pending: [{ n, by, t }] }`
 * holds the last number given out and the list of numbers whose writes have not finished ("in flight"): each
 * with the process that took it (`by`) and the take's own token (`t`, unique within the process).
 */
export interface Numbers {
  /**
   * A new number for `collection`, listed as in flight. Never inside the caller's session. With `above`, the number is also greater than `above`: `seq` becomes `max(seq, above) + 1` in the same atomic
   * operation (for a writer whose doc already carries a number at or past `seq`). Throws unless `start()` was
   * called and `stop()` was not since: without the heartbeat every write would fail `assertAlive` soon after.
   * A take that throws after its update may have committed (the reply was lost) leaves no number in flight: the
   * entry is removed by its token at once, or on a later tick should that fail too.
   */
  take(collection: string, o?: { above?: number }): Promise<number>
  /** Drops `n` from the in-flight list. Idempotent. */
  release(collection: string, n: number): Promise<void>
  /**
   * The highest number every write up to which has finished or been reaped: min(pending) - 1, or seq. Read by
   * majority; with `session` (a causally consistent one, not in a transaction) in it, like the reads after it.
   */
  safe(collection: string, o?: { session?: ClientSession }): Promise<number>
  /**
   * The liveness epoch of this process. It grows with each beat after which this process may have been declared
   * dead meanwhile: a beat acknowledged more than half of `deadAfterMs` after the one before was sent, or one that
   * re-created the process record (the reaper had removed it). A number taken under one epoch must not be written
   * under another: read it before `take` and pass it to `assertAlive`.
   *
   * Every beat's age, here and in `assertAlive` and `beat`, is counted from when the beat was sent, not from when
   * it was acknowledged: the reaper cannot see a beat before it was sent, and until it sees it judges this process
   * by the one before, so counting from the acknowledgement would overstate how long this process stays alive.
   */
  epoch(): number
  /**
   * Throws SyncError('retry') when this process may already have been declared dead: its last beat (counted from
   * when it was sent) is older than half of `deadAfterMs`, or, with `epoch`, the epoch moved on since that value
   * was read.
   */
  assertAlive(epoch?: number): void
  /** The epoch and the monotonic time now, for `lost`. */
  liveness(): Liveness
  /**
   * Whether this process may have been declared dead since `mark`: the epoch moved on, or more than half of
   * `deadAfterMs` went by (a write that passed `assertAlive` at `mark` may then land after its number was reaped).
   */
  lost(mark: Liveness): boolean
  /**
   * One heartbeat now, shared with a heartbeat tick or a first `take` running meanwhile. For a writer that found
   * itself not alive enough (`assertAlive` threw `retry`, as after a pause) and must not wait for the next tick;
   * throws when the beat cannot land. Once it lands, this process counts as alive from when it was sent, not
   * from the acknowledgement.
   */
  beat(): Promise<void>
  /**
   * Registers how to read the highest number the docs of `collection` carry. When the collection has no numbers
   * record (it was never written, or the record was lost), the first `take` of this instance and `ensureIndexes`
   * create it with `seq` at least that number, so no new number falls below one devices may have read past.
   * `mongoSource` registers its collection; idempotent, the last registration wins.
   */
  register(collection: string, top: () => Promise<number>): void
  /**
   * Keeps `job` and runs it on every heartbeat tick, after the beat, until `run` resolves `true` (`false` or a throw
   * keeps it; one run at a time). For work this process must not abandon while it lives: `writeHooks` hands over
   * the stamping again of a late write that could not finish at once. `stop()` calls `abandon` of every job still
   * kept, drops them and logs them (by `what`) at error; a job deferred after `stop()` (and before a new `start()`)
   * is abandoned and logged the same way at once.
   */
  defer(job: DeferredJob): void
  /** Starts the heartbeat and the reaper; idempotent. `take` throws until it is called. */
  start(): void
  /**
   * Stops the heartbeat and the reaper and makes a last attempt at the releases and the cleanups of lost takes
   * that failed; `take` throws after it. Repairs still kept (see `defer`) are logged at error.
   */
  stop(): Promise<void>
  /** Creates the collections and the index of the numbers, and the records of the registered collections that have none. */
  ensureIndexes(): Promise<void>
  /**
   * The longest a doc write under one of these numbers may take (`maxTimeMS`): short of the half of `deadAfterMs`
   * after which `assertAlive` throws, so a write that started alive ends before its number can be reaped.
   */
  readonly writeTimeoutMs: number
}

/** Work handed to the heartbeat (see `Numbers.defer`). */
export interface DeferredJob {
  /** Names the job in the error `stop()` logs while it is still kept. */
  readonly what: string
  /** One attempt; `true` when done. */
  run(): Promise<boolean>
  /** Called by `stop()` while the job is still kept, before it is dropped: lets go of what it holds. */
  abandon?(): Promise<void>
}

/** A point of this process's liveness: its epoch and its monotonic time (see `Numbers.lost`). */
export interface Liveness {
  readonly epoch: number
  readonly at: number
}

export interface MongoNumbersOptions {
  /** The collection of service records; default `'sync-numbers'`. */
  collectionName?: string
  /** The collection of process records `{ _id: by, beat }`; default `'sync-processes'`. */
  processesName?: string
  /**
   * Interval of the heartbeat and of the reaper; default 5000. A reaper pass coming more than twice this after the
   * previous successful one (the reaper itself stalled, or the database was out of reach) judges no process: every
   * process's clock starts again from it.
   */
  heartbeatMs?: number
  /** A process whose beat has not changed for this long, on the reaper's own monotonic clock, is dead; default 30000. */
  deadAfterMs?: number
  /** Wall clock, for stored dates only. */
  now?(): number
  /** Monotonic clock in ms; default `performance.now`. Every liveness decision uses it. */
  monotonic?(): number
}

interface NumbersDoc {
  _id: string
  seq: number
  pending: { n: number; by: string; t?: number }[]
}

interface ProcessDoc {
  _id: string
  beat: number
  at: Date
}

const MAJORITY = { writeConcern: { w: 'majority' as const } }
const DUPLICATE_KEY = 11000
const NAMESPACE_EXISTS = 48

/** `Numbers` plus `tick()`: one beat and one reaper pass, without timers. For tests. */
export interface SteppableNumbers extends Numbers {
  tick(): Promise<void>
}

const NOT_STARTED = '@apartx/sync: change numbers are not started — call start() (mongoSyncServer starts them on the first request)'

/**
 * The change numbers of the collections of `db`. Call `start()` before the first write (`take` throws until then)
 * and `stop()` on shutdown; `mongoSyncServer` does both for its own instance.
 */
export function mongoNumbers(db: Db, o: MongoNumbersOptions = {}): Numbers {
  const numbers = numbersOf(db, o)
  const { tick: _, ...rest } = numbers
  return {
    ...rest,
    take(collection, t) {
      if (!numbers.running()) return Promise.reject(new Error(NOT_STARTED))
      return numbers.take(collection, t)
    },
  }
}

/**
 * The same as `mongoNumbers`, exposing `tick()` so a test can step the heartbeat and the reaper itself. Its `take`
 * works without `start()`: a test that never starts it keeps `assertAlive` passing by calling `tick()` (or by a
 * `monotonic` clock that does not move), and calls `start()` / `stop()` only to test the timers.
 */
export function steppableNumbers(db: Db, o: MongoNumbersOptions = {}): SteppableNumbers {
  const { running: _, ...numbers } = numbersOf(db, o)
  return numbers
}

function numbersOf(db: Db, o: MongoNumbersOptions): SteppableNumbers & { running(): boolean } {
  const heartbeatMs = o.heartbeatMs ?? 5000
  const deadAfterMs = o.deadAfterMs ?? 30000
  const now = o.now ?? Date.now
  const monotonic = o.monotonic ?? (() => performance.now())
  const records = db.collection<NumbersDoc>(o.collectionName ?? 'sync-numbers')
  const processes = db.collection<ProcessDoc>(o.processesName ?? 'sync-processes')
  const by = crypto.randomUUID()

  let beat = 0
  // No beat yet: `assertAlive` throws until the first one lands.
  let lastBeatAt = -Infinity
  let beaten = false
  let epoch = 0
  let timer: ReturnType<typeof setTimeout> | undefined
  let running: Promise<void> | undefined
  let started = false
  /** `stop()` ran and no `start()` since: a repair deferred now is never run. */
  let stopped = false
  const writeTimeoutMs = Math.max(1, Math.floor(deadAfterMs / 4))
  /** Grows with each `start()`: a tick of an earlier start never schedules the next one. */
  let generation = 0
  /** For each other process: its last seen `beat` and our monotonic time at which that value first showed up. */
  const seen = new Map<string, { beat: number; since: number }>()
  /** The end of the reaper's last successful pass, on the monotonic clock. */
  let reapedAt: number | undefined

  /** How to read the highest number of each registered collection's docs, and the seeding done once per collection. */
  const tops = new Map<string, () => Promise<number>>()
  const seeds = new Map<string, Promise<void>>()

  /** Creates the record of `collection` from its docs when it has none; once per collection, again after a failure. */
  function seeded(collection: string): Promise<void> | undefined {
    const top = tops.get(collection)
    if (!top) return undefined
    let p = seeds.get(collection)
    if (!p) {
      p = (async () => {
        if (await records.findOne({ _id: collection }, { projection: { _id: 1 }, readConcern: { level: 'majority' } })) return
        const n = await top()
        if (!(n > 0)) return
        // `$max`: a take that created the record meanwhile keeps its higher seq.
        await records
          .updateOne({ _id: collection }, { $max: { seq: n } }, { upsert: true, ...MAJORITY })
          .catch(async (e: { code?: number }) => {
            if (e.code !== DUPLICATE_KEY) throw e
            await records.updateOne({ _id: collection }, { $max: { seq: n } }, MAJORITY)
          })
      })()
      seeds.set(collection, p)
      p.catch(() => seeds.delete(collection))
    }
    return p
  }

  /** Releases whose write failed, as `collection\0n`: retried on every tick until they succeed. */
  const unreleased = new Map<string, { collection: string; n: number }>()

  async function dropOnce(collection: string, n: number): Promise<void> {
    await records.updateOne({ _id: collection }, { $pull: { pending: { n } } }, MAJORITY)
  }

  /** Tries every failed release again; a failure stays in the set and is reported. */
  async function retryReleases(): Promise<void> {
    for (const [key, { collection, n }] of [...unreleased]) {
      try {
        await dropOnce(collection, n)
        unreleased.delete(key)
      } catch (e) {
        console.warn(`@apartx/sync: retrying the release of number ${n} of "${collection}" failed: ${e instanceof Error ? e.message : String(e)}`)
      }
    }
  }

  /**
   * Takes that threw (their reply may have been lost after the update committed), as `collection\0t`, with the
   * monotonic time by which the server is done with the take (its `maxTimeMS` ran out). The entry is pulled on
   * every tick until a pull starts past that time, so a take the server was still running when the earlier
   * cleanups came is removed too, however often the heartbeat ticks.
   */
  const untaken = new Map<string, { collection: string; t: number; until: number }>()
  /** The token of the next take: with `by`, it names its in-flight entry. */
  let takes = 0

  /** Removes the in-flight entry of a take that threw; a take that never committed removes nothing. */
  async function untake(collection: string, t: number): Promise<void> {
    const at = monotonic()
    await records.updateOne({ _id: collection }, { $pull: { pending: { by, t } } }, MAJORITY)
    const key = `${collection}\0${t}`
    const entry = untaken.get(key)
    if (entry && at > entry.until) untaken.delete(key)
  }

  /** Cleans every lost take again (see `untaken`); a failure is reported. */
  async function retryUntakes(): Promise<void> {
    for (const { collection, t } of [...untaken.values()]) {
      await untake(collection, t).catch((e: unknown) => {
        console.warn(`@apartx/sync: removing a lost take of "${collection}" from the numbers in flight failed again: ${e instanceof Error ? e.message : String(e)}`)
      })
    }
  }

  /** Repairs handed over by `defer`, run on every tick until they report done. */
  const deferred = new Map<DeferredJob, { busy: boolean }>()

  async function runDeferred(): Promise<void> {
    for (const [job, state] of [...deferred]) {
      if (state.busy) continue
      state.busy = true
      try {
        if (await job.run()) deferred.delete(job)
      } catch {
        // Kept: tried again on the next tick.
      } finally {
        state.busy = false
      }
    }
  }

  /** One beat at a time: a first `take` and the first tick share it, so neither counts the other's as a re-creation. */
  let beating: Promise<void> | undefined
  function beatOnce(): Promise<void> {
    beating ??= beatNow().finally(() => {
      beating = undefined
    })
    return beating
  }

  async function beatNow(): Promise<void> {
    const next = beat + 1
    const sent = monotonic()
    const r = await processes.updateOne({ _id: by }, { $set: { beat: next, at: new Date(now()) } }, { upsert: true, ...MAJORITY })
    const at = monotonic()
    // The gap since the previous beat is measured to this one's acknowledgement: a pause during the beat itself
    // counts too. A record re-created means the reaper judged this process dead, its numbers in flight included.
    if (beaten && (at - lastBeatAt > deadAfterMs / 2 || r.upsertedCount > 0)) epoch++
    beat = next
    beaten = true
    // Liveness counts from the send: the reaper sees the new beat value no earlier than it was sent, so counting
    // from there never overstates how long this process stays alive (the acknowledgement may come much later).
    lastBeatAt = sent
  }

  async function reap(): Promise<void> {
    // A process counts by its record or by its numbers in flight: one with numbers and no record (it crashed
    // between a late `take` and its next beat, or the record was removed) is judged like one whose beat froze.
    const beats = new Map<string, number>()
    for (const p of await processes.find({}, { readConcern: { level: 'majority' } }).toArray()) beats.set(p._id, p.beat)
    for (const id of await records.distinct('pending.by', {}, { readConcern: { level: 'majority' } })) {
      if (!beats.has(id)) beats.set(id, -1)
    }
    beats.delete(by)
    // The reaper was blind since its last pass (it stalled, or the database was out of reach, an election): a beat
    // may have changed and changed back unseen, or failed to land, so no process's stillness counts from before.
    const blind = reapedAt !== undefined && monotonic() - reapedAt > 2 * heartbeatMs
    if (blind) for (const entry of seen.values()) entry.since = monotonic()
    for (const [id, current] of beats) {
      const prev = seen.get(id)
      if (!prev || prev.beat !== current) {
        seen.set(id, { beat: current, since: monotonic() })
        continue
      }
      if (monotonic() - prev.since <= deadAfterMs) continue
      // Numbers first: should the process wake up meanwhile, its record is recreated by its next beat.
      await records.updateMany({ 'pending.by': id }, { $pull: { pending: { by: id } } }, MAJORITY)
      await processes.deleteOne({ _id: id, beat: current }, MAJORITY)
      seen.delete(id)
    }
    for (const id of seen.keys()) if (!beats.has(id)) seen.delete(id)
    reapedAt = monotonic()
  }

  /** The deferred repairs started by a background tick and still running: one run at a time, `stop()` waits for it. */
  let jobs: Promise<void> | undefined

  /**
   * One beat, the deferred repairs and one reaper pass; the repairs and the reaper run even when the beat failed,
   * and the first failure is rethrown. Failed releases and cleanups of lost takes are tried again first. With
   * `detach` (the background heartbeat) the repairs run on without holding back this tick, so a slow one never
   * delays the next beat; a stepped `tick()` awaits them.
   */
  async function tick(o: { detach?: boolean } = {}): Promise<void> {
    let failure: unknown
    await retryReleases()
    await retryUntakes()
    try {
      await beatOnce()
    } catch (e) {
      failure = e
    }
    if (o.detach) {
      jobs ??= runDeferred().finally(() => {
        jobs = undefined
      })
    } else await runDeferred()
    try {
      await reap()
    } catch (e) {
      failure ??= e
    }
    if (failure !== undefined) throw failure
  }

  /** A background tick: a failure is reported, `assertAlive` handles a beat that stays behind. */
  function background(gen: number): void {
    const p: Promise<void> = tick({ detach: true })
      .catch((e: unknown) => {
        const message = e instanceof Error ? e.message : String(e)
        console.warn(`@apartx/sync: change numbers heartbeat or reaper failed: ${message}`)
      })
      .finally(() => {
        if (running === p) running = undefined
        // A tick of an earlier start (one `stop()` ended while it ran) never schedules: one chain only.
        if (started && gen === generation) schedule(gen)
      })
    running = p
  }

  function schedule(gen: number): void {
    timer = setTimeout(() => background(gen), heartbeatMs)
    timer.unref?.()
  }

  async function take(collection: string, o: { above?: number } = {}): Promise<number> {
    const above = o.above ?? 0
    if (!Number.isFinite(above)) throw new SyncError('bad_request', 'above must be a finite number')
    await seeded(collection)
    // A process that has not beaten yet is unknown to the reaper: its numbers would never be reaped.
    if (!beaten) await beatOnce()
    const t = ++takes
    const update = [
      { $set: { seq: { $add: [{ $max: [{ $ifNull: ['$seq', 0] }, Math.floor(above)] }, 1] } } },
      { $set: { pending: { $concatArrays: [{ $ifNull: ['$pending', []] }, [{ n: '$seq', by, t }]] } } },
    ]
    for (;;) {
      try {
        // Bounded like the doc write it serves, so a take whose reply was lost is over by the `until` of its entry.
        const doc = await records.findOneAndUpdate({ _id: collection }, update, {
          upsert: true,
          returnDocument: 'after',
          maxTimeMS: writeTimeoutMs,
          ...MAJORITY,
        })
        if (!doc) throw new SyncError('retry', `no number record for "${collection}"`)
        return doc.seq
      } catch (e) {
        // Two first takes of a collection race to insert the record: the loser repeats as an update.
        if ((e as { code?: number }).code === DUPLICATE_KEY) continue
        // The update may have committed with its reply lost (a failover): nobody would ever release that number,
        // and this live process keeps beating, so the reaper would not either. Its entry goes by its token, now
        // or on a later tick.
        untaken.set(`${collection}\0${t}`, { collection, t, until: monotonic() + writeTimeoutMs })
        await untake(collection, t).catch((u: unknown) => {
          console.warn(`@apartx/sync: a take of "${collection}" failed and removing it from the numbers in flight failed too, will retry: ${u instanceof Error ? u.message : String(u)}`)
        })
        throw e
      }
    }
  }

  return {
    writeTimeoutMs,
    take,
    async release(collection, n) {
      try {
        await dropOnce(collection, n)
      } catch (e) {
        // Never thrown: the caller's own error must win. The reaper only removes numbers of dead processes, so
        // this live process keeps the number and retries it on each tick.
        unreleased.set(`${collection}\0${n}`, { collection, n })
        console.warn(`@apartx/sync: releasing number ${n} of "${collection}" failed, will retry: ${e instanceof Error ? e.message : String(e)}`)
      }
    },
    async safe(collection, opts) {
      const doc = await records.findOne(
        { _id: collection },
        { readConcern: { level: 'majority' }, ...(opts?.session ? { session: opts.session } : {}) },
      )
      if (!doc) return 0
      if (!doc.pending?.length) return doc.seq
      return Math.min(...doc.pending.map((p) => p.n)) - 1
    },
    epoch: () => epoch,
    assertAlive(e) {
      if (monotonic() - lastBeatAt > deadAfterMs / 2) {
        throw new SyncError('retry', 'this process has not beaten for long enough to be declared dead')
      }
      if (e !== undefined && e !== epoch) {
        throw new SyncError('retry', 'this process may have been declared dead since its number was taken')
      }
    },
    liveness: () => ({ epoch, at: monotonic() }),
    lost: (mark) => mark.epoch !== epoch || monotonic() - mark.at > deadAfterMs / 2,
    beat: beatOnce,
    register(collection, top) {
      tops.set(collection, top)
      seeds.delete(collection)
    },
    defer(job) {
      if (stopped) {
        // No tick will run it: the write finished during the shutdown.
        void job.abandon?.().catch(() => {})
        console.error(`@apartx/sync: a repair of a late write came after change numbers stopped (${job.what}): those docs stay below what devices may have read past until the daily reconciliation or a new write of them`)
        return
      }
      deferred.set(job, { busy: false })
    },
    start() {
      if (started) return
      started = true
      stopped = false
      background(++generation)
    },
    async stop() {
      started = false
      stopped = true
      if (timer) clearTimeout(timer)
      timer = undefined
      await running
      await jobs
      const left = [...deferred.keys()]
      deferred.clear()
      for (const job of left) await job.abandon?.().catch(() => {})
      await retryReleases()
      await retryUntakes()
      if (left.length > 0) {
        const whats = left.map((j) => j.what).join('; ')
        console.error(`@apartx/sync: change numbers stopped with ${left.length} repair(s) of late writes not done (${whats}): those docs stay below what devices may have read past until the daily reconciliation or a new write of them`)
      }
    },
    async ensureIndexes() {
      for (const name of [records.collectionName, processes.collectionName]) {
        await db.createCollection(name).catch((e: { code?: number }) => {
          if (e.code !== NAMESPACE_EXISTS) throw e
        })
      }
      await records.createIndex({ 'pending.by': 1 })
      for (const collection of tops.keys()) await seeded(collection)
    },
    tick: () => tick(),
    running: () => started,
  }
}
