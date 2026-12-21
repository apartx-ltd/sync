import { AsyncLocalStorage } from 'node:async_hooks'
import type { DBCore, DBCoreGetManyRequest, Middleware } from 'dexie'
import type { Collection, Document } from 'mongodb'
import { describe, expect, it } from 'vitest'
import type { Numbers } from '../src/server-mongo/numbers'
import type { Removals } from '../src/server-mongo/removals'
import { runSim, SimTransient, type SimOptions, type SimView } from './support/sim'
import { useMongo } from './support/mongo'

const freshDb = useMongo()

const faulty: SimOptions['faults'] = { dropRequest: 0.2, dropResponse: 0.2, serverRetry: 0.2, reorder: true }

/**
 * Server writers on few docs of each owner, many of them in flight at once, processes that die, a reaper that runs,
 * and now and then a doc moved under a pull between its stream reads.
 */
const contention: SimOptions['profile'] = {
  park: { take: 0.25, record: 0.3, write: 0.3, release: 0.6, pull: 0.6 },
  serverWrites: 14,
  crash: 3,
  reaper: 3,
  hot: 3,
  chase: 0.6,
}

const base = { clients: 3, tabsPerClient: 2, backend: 'mongo' as const, mongo: freshDb, steps: 200, faults: faulty, profile: contention }

/**
 * Stalling processes in a failing-over database: a take's reply lost now and then, and the repairs of late writes
 * failing at their take, beat or stamp, then now and then at the stamp of an attempt on a heartbeat tick (the
 * repair holds its numbers meanwhile; 0.35^12 makes a repair that outlasts its holds unlikely); the repair beat never
 * parks (it would let the heartbeat beat first).
 */
const failover: SimOptions['profile'] = { stall: 8, lostTake: 0.05, repairFault: 0.6, deferredFault: 0.35, park: { ...contention!.park, beat: 0 } }

/**
 * For the variants of a queued repair's hold (invariant H): every in-process repair fails at its stamp (so it hands
 * over holding a number), queued attempts fail often, few releases park (they would keep the safe mark back anyway),
 * and no process crashes (a repair that dies with its process is the documented limit).
 */
const holdProfile: SimOptions['profile'] = {
  ...failover,
  repairFault: 1,
  repairFaultAt: ['stamp'],
  deferredFault: 0.6,
  crash: 0,
  park: { ...contention!.park, release: 0.1, beat: 0 },
}

/** `SIM_SEEDS` scales the runs (`npm run test:sim`); the default keeps `npm test` short. */
const scale = Number(process.env.SIM_SEEDS ?? 0)
const seeds = scale > 0 ? scale : 3
/** How many seeds a broken variant may take to show a violation. */
const VARIANT_SEEDS = 200
const timeout = 120_000

/**
 * A deliberately broken variant of the write path or of the device store, built by substituting the parts the
 * library takes (never by its options): fresh per run, as a substitute may keep state.
 */
type Variant = {
  name: string
  make(): NonNullable<SimOptions['substitute']>
  profile?: SimOptions['profile']
  /** The first seed that shows the violation: `npm test` runs it alone, `npm run test:sim` searches from 1. */
  seed: number
  /** The invariant the defect breaks: a violation of any other one fails the test (it proves nothing of this). */
  expect: RegExp
}

/** The seed and message of the first violation the variant shows within `from..VARIANT_SEEDS`, or null. */
async function firstViolation(v: Variant, from: number, to: number): Promise<{ seed: number; message: string } | null> {
  for (let seed = from; seed <= to; seed++) {
    try {
      await runSim({ ...base, seed, profile: { ...contention, ...v.profile }, substitute: v.make() })
    } catch (e) {
      // Only a broken invariant counts: anything else is a defect of the simulator or of the run.
      if (!(e as { violation?: boolean }).violation) throw e
      return { seed, message: String((e as Error).message).split('\n')[0] }
    }
  }
  return null
}

/** The numbers record of a collection, read as `safe()` reads it. */
async function record(sim: SimView, collection: string, session: Parameters<Numbers['safe']>[1]) {
  return sim.db
    .collection<{ _id: string; seq: number; pending?: { n: number }[] }>('sync-numbers')
    .findOne({ _id: collection }, { readConcern: { level: 'majority' }, ...(session?.session ? { session: session.session } : {}) })
}

const WRITES = new Set(['updateOne', 'updateMany', 'replaceOne', 'deleteOne', 'deleteMany', 'findOneAndUpdate', 'findOneAndReplace', 'findOneAndDelete'])

/** A write filter without the condition on the number the doc was read with (`{ _n: v }`, v a number or null). */
function unconditional(filter: Document): Document {
  const isCondition = (v: unknown) => v === null || typeof v === 'number'
  // The condition on the number only: `unchanged` also conditions on the rules version (`_tv`), which stays.
  const strip = (f: Document): Document => {
    if (!('_n' in f && isCondition(f._n))) return f
    const { _n: _, ...rest } = f
    return rest
  }
  if (Array.isArray(filter.$and)) return { ...filter, $and: filter.$and.map(strip).filter((f: Document) => Object.keys(f).length > 0) }
  return strip(filter)
}


const variants: Variant[] = [
  {
    name: 'the position ignores the in-flight list',
    seed: 7,
    // An ack past a write in flight: the device lacks its doc, or holds an older version of it.
    expect: / I3m /,
    make: () => ({
      numbers: (real: Numbers, sim: SimView): Numbers => ({
        ...real,
        async safe(collection, o) {
          return (await record(sim, collection, o))?.seq ?? 0
        },
      }),
    }),
  },
  {
    // Read after the data, the safe mark counts as finished a write whose doc the data read missed: the writes in
    // flight that have not written their doc yet finish between the two reads.
    name: 'the safe mark is read after the data',
    seed: 44,
    expect: / I3m /,
    make: () => ({
      numbers: (real: Numbers, sim: SimView): Numbers => ({
        ...real,
        async safe(collection, o) {
          const rec = await record(sim, collection, o)
          if (!rec) return 0
          const finishing = new Set(sim.unwritten())
          const pending = (rec.pending ?? []).map((p) => p.n).filter((n) => !finishing.has(n))
          return pending.length > 0 ? Math.min(...pending) - 1 : rec.seq
        },
      }),
    }),
  },
  {
    // The departure is logged when the writer releases its number, after the doc changed.
    name: 'the trace is written after the doc',
    seed: 7,
    // A writer dies between its doc write and its release: the trace never lands, the reaper frees its number,
    // and the device keeps the doc it removed or moved out of the scope, for good.
    expect: / I3m .* held as .*, but at that finish the server had /,
    make: () => {
      const late = new Map<number, (() => Promise<void>)[]>()
      return {
        numbers: (real: Numbers): Numbers => ({
          ...real,
          async release(collection, n) {
            for (const write of late.get(n) ?? []) await write()
            late.delete(n)
            await real.release(collection, n)
          },
        }),
        removals: (real: Removals): Removals => ({
          ...real,
          async record(collection, entries, o) {
            late.set(o.n, [...(late.get(o.n) ?? []), () => real.record(collection, entries, o)])
          },
        }),
      }
    },
  },
  {
    name: 'the doc is written without the condition on its number',
    seed: 4,
    expect: / S1 doc .* down to /,
    make: () => ({
      collection: (real: Collection<any>): Collection<any> =>
        new Proxy(real, {
          get(target, prop) {
            const value = Reflect.get(target, prop, target)
            if (typeof value !== 'function') return value
            if (prop === 'bulkWrite') {
              return (ops: Document[], ...rest: unknown[]) =>
                value.call(
                  target,
                  ops.map((op) => Object.fromEntries(Object.entries(op).map(([k, spec]) => [k, spec.filter ? { ...spec, filter: unconditional(spec.filter) } : spec]))),
                  ...rest,
                )
            }
            if (typeof prop !== 'string' || !WRITES.has(prop)) return value.bind(target)
            return (filter: Document, ...rest: unknown[]) => value.call(target, unconditional(filter), ...rest)
          },
        }),
    }),
  },
  {
    // `ahead` finds a doc at or past the writer's number: the writer keeps its number instead of taking a fresh one.
    name: 'an overtaken writer keeps its old number',
    seed: 4,
    expect: / S1 doc .* down to /,
    make: () => {
      const kept = new WeakMap<object, number>()
      return {
        numbers: (real: Numbers, sim: SimView): Numbers => ({
          ...real,
          async take(collection, o) {
            const writer = sim.writer()
            if (o?.above === undefined || writer?.n === undefined) return real.take(collection, o)
            kept.set(writer, writer.n)
            return writer.n
          },
          async release(collection, n) {
            const writer = sim.writer()
            if (writer && kept.get(writer) === n) {
              kept.delete(writer)
              return
            }
            await real.release(collection, n)
          },
        }),
      }
    },
  },
  {
    // 0.9.0 as first written: liveness is only "the last beat is recent". A process that stalled past the window
    // while holding a ticket was reaped; on resume its heartbeat lands first, so `assertAlive` passes and the doc is
    // written under the reaped number (or a write already on its way lands under it), below what devices read past.
    name: 'a resumed process writes under its reaped number',
    seed: 26,
    expect: / I3m /,
    make: () => ({
      numbers: (real: Numbers): Numbers => ({
        ...real,
        assertAlive: () => real.assertAlive(),
        lost: () => false,
      }),
    }),
    profile: { stall: 3 },
  },
  {
    // 0.9.0 before fix 4: a repair of a late write whose take, beat or stamp fails once (a failover) gives up and
    // releases its numbers; the docs stay under the reaped number, below what devices read past.
    name: 'the repair gives up on a transient error',
    seed: 26,
    expect: / I3m /,
    make: () => ({
      numbers: (real: Numbers): Numbers => ({
        ...real,
        defer: (job) => void job.abandon?.(),
      }),
    }),
    // Every step of a repair fails once (the fixed library converges on the same seeds: its heartbeat finishes it).
    profile: { stall: 3, repairFault: 1, park: { ...contention!.park, beat: 0 } },
  },
  {
    // A queued repair keeps no number in flight while it waits: readers pass writes that began after the late one
    // landed, before its docs reach them.
    name: 'a queued repair holds no number',
    seed: 4,
    expect: / H /,
    make: holdsNoNumber,
    profile: holdProfile,
  },
  {
    // fb56554: each failed attempt of a queued repair keeps its own fresh number in flight in place of the one held
    // before: readers pass a write that took a number between the two.
    name: 'the repair swaps its hold',
    seed: 5,
    expect: / H /,
    make: swapsHold,
    profile: holdProfile,
  },
  {
    // A take that committed and lost its reply is not removed from the numbers in flight: nobody releases it, and
    // the live process keeps beating, so the reaper never does either. The safe mark stays below it for good.
    name: 'a lost take reply is never cleaned',
    seed: 1,
    expect: / quiescence: numbers .* stay in flight /,
    make: () => {
      let takes = 0
      return {
        numbers: (real: Numbers, sim: SimView): Numbers => ({
          ...real,
          async take(collection, o) {
            const n = await real.take(collection, o)
            if (sim.writer()?.kind === 'server' && ++takes % 9 === 0) throw new SimTransient('the reply of a take')
            return n
          },
        }),
      }
    },
  },
  {
    // Applying a response, the store reads no stored row: every delivered doc replaces the row, older or not.
    name: 'the device applies a doc without comparing numbers',
    seed: 25,
    expect: / N2 .* after a response delivered it at /,
    make: () => ({ store: blindStore }),
    // An older copy reaches a device in one response only: a stream read before a write moved the doc, the
    // stream of its new scope read after it, and applied first. Pulls park between their stream reads, and server
    // writes move what a parked pull has read to a scope it reads next.
    profile: { park: { take: 0.25, record: 0.3, write: 0.3, release: 0.6, pull: 0.9 }, serverWrites: 20, hot: 2, chase: 0.8 },
  },
]

/**
 * The numbers a writer took since a repair of its late write started (a round: `lost` answered true outside a queued
 * attempt), not yet released: what the repair is handed over with. Takes and releases inside a queued attempt are
 * the variant's own (`inRun`).
 */
function repairLedger(real: Numbers, sim: SimView, inRun: AsyncLocalStorage<unknown>) {
  const taken = new WeakMap<object, Set<number>>()
  /** Every number released outside a queued attempt. */
  const released = new Set<number>()
  const numbers: Numbers = {
    ...real,
    lost(mark) {
      const lost = real.lost(mark)
      const w = sim.writer()
      if (lost && w && !inRun.getStore()) taken.set(w, new Set())
      return lost
    },
    async take(collection, o) {
      const n = await real.take(collection, o)
      const w = sim.writer()
      if (w && !inRun.getStore()) taken.get(w)?.add(n)
      return n
    },
    async release(collection, n) {
      const w = sim.writer()
      if (!inRun.getStore()) {
        if (w) taken.get(w)?.delete(n)
        released.add(n)
      }
      await real.release(collection, n)
    },
  }
  /** The writer's numbers of its repair now, forgotten here. */
  const handOver = (): number[] => {
    const w = sim.writer()
    const list = [...(w ? (taken.get(w) ?? []) : [])]
    if (w) taken.delete(w)
    return list
  }
  return { numbers, handOver, released }
}

/** A queued repair keeps no number in flight: what it is handed over with goes at once. */
function holdsNoNumber(): NonNullable<SimOptions['substitute']> {
  const inRun = new AsyncLocalStorage<true>()
  return {
    numbers: (real: Numbers, sim: SimView): Numbers => {
      const { numbers, handOver } = repairLedger(real, sim, inRun)
      return {
        ...numbers,
        defer(job) {
          for (const n of handOver()) void real.release('notes', n)
          real.defer({ ...job, run: () => inRun.run(true, () => job.run()) })
        },
      }
    },
  }
}

/**
 * The hold of a queued repair as fb56554 kept it: each failed attempt's fresh number stays in flight in place of the
 * one held before. Built around the library's repair by a ledger of the job's numbers in flight: inside an attempt
 * the library's releases are held back; after a failed attempt only its newest fresh number stays, the rest goes;
 * once the attempt is done, or the library lets go of its hold (its bound on attempts), everything goes and the
 * variant steps aside.
 */
function swapsHold(): NonNullable<SimOptions['substitute']> {
  const inRun = new AsyncLocalStorage<{ taken: number[]; withheld: number[] }>()
  return {
    numbers: (real: Numbers, sim: SimView): Numbers => {
      const { numbers, handOver, released } = repairLedger(real, sim, inRun)
      const release = (n: number) => real.release('notes', n)
      return {
        ...numbers,
        async take(collection, o) {
          const n = await numbers.take(collection, o)
          inRun.getStore()?.taken.push(n)
          return n
        },
        async release(collection, n) {
          const run = inRun.getStore()
          if (!run) return numbers.release(collection, n)
          run.withheld.push(n)
        },
        defer(job) {
          const handed = handOver()
          /** The job's numbers in flight: read at its first attempt, once the hand-over released what it does not hold. */
          let inflight: Set<number> | undefined
          let aside = false
          const letGo = async (more: number[]) => {
            for (const n of new Set([...(inflight ?? []), ...more])) await release(n)
            inflight = new Set()
            aside = true
          }
          real.defer({
            what: job.what,
            run: async () => {
              if (aside) return job.run()
              // What the hand-over kept of its numbers (it released the others after handing over).
              inflight ??= new Set(handed.filter((n) => !released.has(n)))
              const ctx = { taken: [] as number[], withheld: [] as number[] }
              let done = false
              try {
                done = await inRun.run(ctx, () => job.run())
                return done
              } finally {
                for (const n of ctx.taken) inflight.add(n)
                // Done, or the library let go of its hold (a number released that this attempt did not take).
                if (done || ctx.withheld.some((n) => !ctx.taken.includes(n))) await letGo(ctx.withheld)
                else {
                  const newest = ctx.taken.at(-1)
                  for (const n of [...inflight]) {
                    if (newest === undefined || n === newest) continue
                    inflight.delete(n)
                    await release(n)
                  }
                }
              }
            },
            abandon: async () => {
              if (aside) return job.abandon?.()
              const ctx = { taken: [] as number[], withheld: [] as number[] }
              await inRun.run(ctx, () => job.abandon?.() ?? Promise.resolve())
              await letGo(ctx.withheld)
            },
          })
        },
      }
    },
  }
}

const blindStore: Middleware<DBCore> = {
  stack: 'dbcore',
  name: 'sim-blind-apply',
  level: 20,
  create: (down) => ({
    ...down,
    table(name) {
      const table = down.table(name)
      if (name !== 'notes') return table
      return {
        ...table,
        getMany: (req: DBCoreGetManyRequest) =>
          (req.trans as { mode?: string }).mode === 'readwrite' ? Promise.resolve(req.keys.map(() => undefined)) : table.getMany(req),
      }
    },
  }),
}

describe('numbered writes in the simulator', () => {
  /** Stats summed over the seeds, for the coverage floors. */
  const totals: Record<string, number> = {}
  let runs = 0

  for (let seed = 1; seed <= seeds; seed++) {
    it(`interleaved multi-step writers, crashes and the reaper: devices converge (seed ${seed})`, async () => {
      const { stats } = await runSim({ ...base, seed })
      for (const [k, v] of Object.entries(stats)) totals[k] = (totals[k] ?? 0) + v
      runs++
    }, timeout)
  }

  /** Stats of the stalling runs, summed over the seeds. */
  const stalls: Record<string, number> = {}
  let stallRuns = 0
  for (let seed = 1; seed <= seeds; seed++) {
    it(`server processes stall past the liveness window and resume: devices converge (seed ${seed})`, async () => {
      const { stats } = await runSim({ ...base, seed, profile: { ...contention, stall: 3 } })
      for (const [k, v] of Object.entries(stats)) stalls[k] = (stalls[k] ?? 0) + v
      stallRuns++
    }, timeout)
  }

  /** Stats of the failover runs, summed over the seeds. */
  const failovers: Record<string, number> = {}
  let failoverRuns = 0
  for (let seed = 1; seed <= seeds; seed++) {
    it(`takes lose their replies and repairs fail in a failover: devices converge, nothing stays in flight (seed ${seed})`, async () => {
      const { stats } = await runSim({ ...base, seed, profile: { ...contention, ...failover } })
      for (const [k, v] of Object.entries(stats)) failovers[k] = (failovers[k] ?? 0) + v
      failoverRuns++
    }, timeout)
  }

  it('coverage floors of the failover runs', (ctx) => {
    if (failoverRuns < seeds) ctx.skip()
    const floors = ['lostTake', 'repairQueued', 'repairDeferredDone']
    // Each kind of repair failure: too rare apart for the few default seeds.
    if (scale > 0) floors.push('repairTakeFailed', 'repairBeatFailed', 'restampFailed', 'deferredStampFailed')
    for (const key of floors) expect(failovers[key] ?? 0, `coverage of ${key}`).toBeGreaterThan(0)
  })

  it('coverage floors of the stalling runs', (ctx) => {
    if (stallRuns < seeds) ctx.skip()
    const floors = ['stalled', 'resumed', 'resumedWritersFirst', 'restamped']
    // A repair's own beat parked (the process may stall again or die in the middle of a repair): too rare for the
    // few default seeds.
    if (scale > 0) floors.push('repairBeat', 'beatParked')
    for (const key of floors) expect(stalls[key] ?? 0, `coverage of ${key}`).toBeGreaterThan(0)
  })

  it('coverage floors across the seeds', (ctx) => {
    if (runs < seeds) ctx.skip() // a filtered run: the floors do not apply
    // A writer whose number was taken before another's wrote its doc after it, once per seed on average.
    expect(totals.lateWrite ?? 0, 'coverage of lateWrite').toBeGreaterThanOrEqual(seeds)
    // A writer stopped for good after one of its steps (its process died), once per seed on average.
    expect(totals.writerCrash ?? 0, 'coverage of writerCrash').toBeGreaterThanOrEqual(seeds)
    const floors = ['reaped', 'pullParked', 'handlerParked', 'handlerWaited']
    // A drain capped by a read past the safe mark: too rare for the few default seeds.
    // A response holding a doc twice, the newer copy in the stream applied first (`chase`): the store keeps it.
    if (scale > 0) floors.push('ackCapped', 'olderLater')
    for (const key of floors) expect(totals[key] ?? 0, `coverage of ${key}`).toBeGreaterThan(0)
  })

  for (const v of variants) {
    it(`BROKEN: ${v.name} — a violation within ${VARIANT_SEEDS} seeds`, async () => {
      // `npm test` runs the pinned seed; `npm run test:sim` searches every seed from 1, stopping at the first.
      // `npm run test:worker` searches too: the seeds are pinned in the mixed mode (even seeds in a worker), and
      // here every seed runs in one.
      const search = scale > 0 || process.env.SYNC_WORKER === '1'
      const caught = search ? await firstViolation(v, 1, VARIANT_SEEDS) : await firstViolation(v, v.seed, v.seed)
      expect(caught, `no violation in ${VARIANT_SEEDS} seeds`).not.toBeNull()
      if (search) console.log(`BROKEN: ${v.name}: seed ${caught!.seed}: ${caught!.message}`)
      // The first violation must be the one the defect breaks, not an incidental one.
      expect(caught!.message, `seed ${caught!.seed} broke another invariant`).toMatch(v.expect)
    }, scale > 0 || process.env.SYNC_WORKER === '1' ? VARIANT_SEEDS * 10_000 : timeout)
  }
})
