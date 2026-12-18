import type { ClientSession, Db } from 'mongodb'
import { SyncError } from '../protocol'

/**
 * Change numbers of a collection: a per-collection service record `{ _id: collection, seq, pending: [{ n, by }] }`
 * holds the last number given out and the list of numbers whose writes have not finished ("in flight").
 */
export interface Numbers {
  /** A new number for `collection`, listed as in flight. Never inside the caller's session. */
  take(collection: string): Promise<number>
  /** Drops `n` from the in-flight list. Idempotent. */
  release(collection: string, n: number): Promise<void>
  /** The highest number every write up to which has finished or been reaped: min(pending) - 1, or seq. */
  safe(collection: string, o?: { session?: ClientSession }): Promise<number>
  /** Throws SyncError('retry') when this process may already have been declared dead. */
  assertAlive(): void
  /** Starts the heartbeat and the reaper; idempotent. */
  start(): void
  stop(): Promise<void>
  ensureIndexes(): Promise<void>
}

export interface MongoNumbersOptions {
  /** The collection of service records; default `'sync-numbers'`. */
  collectionName?: string
  /** The collection of process records `{ _id: by, beat }`; default `'sync-processes'`. */
  processesName?: string
  /** Interval of the heartbeat and of the reaper; default 5000. */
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
  pending: { n: number; by: string }[]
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

export function mongoNumbers(db: Db, o: MongoNumbersOptions = {}): Numbers {
  return steppableNumbers(db, o)
}

/** The same as `mongoNumbers`, exposing `tick()` so a test can step the heartbeat and the reaper itself. */
export function steppableNumbers(db: Db, o: MongoNumbersOptions = {}): SteppableNumbers {
  const heartbeatMs = o.heartbeatMs ?? 5000
  const deadAfterMs = o.deadAfterMs ?? 30000
  const now = o.now ?? Date.now
  const monotonic = o.monotonic ?? (() => performance.now())
  const records = db.collection<NumbersDoc>(o.collectionName ?? 'sync-numbers')
  const processes = db.collection<ProcessDoc>(o.processesName ?? 'sync-processes')
  const by = crypto.randomUUID()

  let beat = 0
  let lastBeatAt = monotonic()
  let beaten = false
  let timer: ReturnType<typeof setTimeout> | undefined
  let running: Promise<void> | undefined
  let started = false
  /** For each other process: its last seen `beat` and our monotonic time at which that value first showed up. */
  const seen = new Map<string, { beat: number; since: number }>()

  async function beatOnce(): Promise<void> {
    const next = beat + 1
    await processes.updateOne({ _id: by }, { $set: { beat: next, at: new Date(now()) } }, { upsert: true, ...MAJORITY })
    beat = next
    beaten = true
    lastBeatAt = monotonic()
  }

  async function reap(): Promise<void> {
    const present = new Set<string>()
    for (const p of await processes.find({}, { readConcern: { level: 'majority' } }).toArray()) {
      if (p._id === by) continue
      present.add(p._id)
      const prev = seen.get(p._id)
      if (!prev || prev.beat !== p.beat) {
        seen.set(p._id, { beat: p.beat, since: monotonic() })
        continue
      }
      if (monotonic() - prev.since <= deadAfterMs) continue
      // Numbers first: should the process wake up meanwhile, its record is recreated by its next beat.
      await records.updateMany({ 'pending.by': p._id }, { $pull: { pending: { by: p._id } } }, MAJORITY)
      await processes.deleteOne({ _id: p._id, beat: p.beat }, MAJORITY)
      seen.delete(p._id)
    }
    for (const id of seen.keys()) if (!present.has(id)) seen.delete(id)
  }

  async function tick(): Promise<void> {
    await beatOnce()
    await reap()
  }

  function schedule(): void {
    timer = setTimeout(() => {
      running = tick()
        .catch(() => {
          // A failed beat leaves `lastBeatAt` behind: `assertAlive` takes it from here.
        })
        .finally(() => {
          running = undefined
          if (started) schedule()
        })
    }, heartbeatMs)
    timer.unref?.()
  }

  async function take(collection: string): Promise<number> {
    // A process that has not beaten yet is unknown to the reaper: its numbers would never be reaped.
    if (!beaten) await beatOnce()
    const update = [
      { $set: { seq: { $add: [{ $ifNull: ['$seq', 0] }, 1] } } },
      { $set: { pending: { $concatArrays: [{ $ifNull: ['$pending', []] }, [{ n: '$seq', by }]] } } },
    ]
    for (;;) {
      try {
        const doc = await records.findOneAndUpdate({ _id: collection }, update, {
          upsert: true,
          returnDocument: 'after',
          ...MAJORITY,
        })
        if (!doc) throw new SyncError('retry', `no number record for "${collection}"`)
        return doc.seq
      } catch (e) {
        // Two first takes of a collection race to insert the record: the loser repeats as an update.
        if ((e as { code?: number }).code === DUPLICATE_KEY) continue
        throw e
      }
    }
  }

  return {
    take,
    async release(collection, n) {
      await records.updateOne({ _id: collection }, { $pull: { pending: { n } } }, MAJORITY)
    },
    async safe(collection, opts) {
      const doc = await records.findOne(
        { _id: collection },
        opts?.session ? { session: opts.session } : { readConcern: { level: 'majority' } },
      )
      if (!doc) return 0
      if (!doc.pending?.length) return doc.seq
      return Math.min(...doc.pending.map((p) => p.n)) - 1
    },
    assertAlive() {
      if (monotonic() - lastBeatAt > deadAfterMs / 2) {
        throw new SyncError('retry', 'this process has not beaten for long enough to be declared dead')
      }
    },
    start() {
      if (started) return
      started = true
      running = tick()
        .catch(() => {})
        .finally(() => {
          running = undefined
          if (started) schedule()
        })
    },
    async stop() {
      started = false
      if (timer) clearTimeout(timer)
      timer = undefined
      await running
    },
    async ensureIndexes() {
      for (const name of [records.collectionName, processes.collectionName]) {
        await db.createCollection(name).catch((e: { code?: number }) => {
          if (e.code !== NAMESPACE_EXISTS) throw e
        })
      }
      await records.createIndex({ 'pending.by': 1 })
    },
    tick,
  }
}
