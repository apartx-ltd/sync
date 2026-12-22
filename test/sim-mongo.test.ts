import type { Collection, Document, FindCursor } from 'mongodb'
import { describe, expect, it } from 'vitest'
import type { Removals } from '../src/server-mongo/removals'
import { ACCESS_PROFILE, runSim, type SimOptions, type SimView } from './support/sim'
import { engine } from './support/sim-model'
import { useMongo } from './support/mongo'

const freshDb = useMongo()

const faulty: SimOptions['faults'] = { dropRequest: 0.2, dropResponse: 0.2, serverRetry: 0.2, reorder: true }
const clean: SimOptions['faults'] = { dropRequest: 0, dropResponse: 0, serverRetry: 0, reorder: false }

const base = { clients: 3, tabsPerClient: 2, backend: 'mongo' as const, mongo: freshDb }
/** Access changes in every run but the self-checks of the older invariants (their seeds are pinned without them). */
const access = { ...base, profile: ACCESS_PROFILE }

/** `SIM_SEEDS` scales the runs (`npm run test:sim`); the default keeps `npm test` short. */
const scale = Number(process.env.SIM_SEEDS ?? 0)
const faultySeeds = scale > 0 ? scale : 5
const cleanSeeds = scale > 0 ? Math.max(1, Math.round(scale / 20)) : 1
const steps = 200
const timeout = 120_000
/** How many seeds a broken variant may take to show a violation. */
const VARIANT_SEEDS = 200

/** Seeds that once found a defect on this backend and are outside the default faulty seeds; each stays in every run. */
const regressions: number[] = []

const RETAG = '~retag'

/** The `_id` a write filter pins (`_id: v`, through `$and`), or none. */
function idOf(filter: unknown): string | undefined {
  if (!filter || typeof filter !== 'object') return undefined
  const f = filter as Document
  if (typeof f._id === 'string') return f._id
  if (!Array.isArray(f.$and)) return undefined
  for (const part of f.$and) {
    const id = idOf(part)
    if (id) return id
  }
  return undefined
}

/** A write that hides the doc it updates until it is tagged (`$set: { _tags: ['~retag'] }`). */
const hides = (update: unknown): boolean => {
  const tags = (update as { $set?: { _tags?: unknown } } | undefined)?.$set?._tags
  return Array.isArray(tags) && tags.length === 1 && tags[0] === RETAG
}

/** The tag stamp of a doc a write hid (`settleTags`): conditional on the doc still hidden. */
const stamps = (filter: unknown): boolean => (filter as { _tags?: unknown } | undefined)?._tags === RETAG

/** An update write of the collection as `(filter, update)`, rewritten by a variant. */
type Rewrite = (call: { filter: Document; update: Document }) => Promise<{ filter: Document; update: Document }>

/**
 * `real` with every update rewritten by `rewrite` (`updateOne`, `findOneAndUpdate`, the `updateOne` ops of
 * `bulkWrite`), and `findOne` answered through `read` when given.
 */
function rewriting(real: Collection<any>, rewrite: Rewrite, read?: (filter: Document, found: Document | null) => Document | null): Collection<any> {
  return new Proxy(real, {
    get(target, prop) {
      const value = Reflect.get(target, prop, target)
      if (typeof value !== 'function') return value
      if (prop === 'updateOne' || prop === 'findOneAndUpdate') {
        return async (filter: Document, update: Document, ...rest: unknown[]) => {
          const next = await rewrite({ filter, update })
          return value.call(target, next.filter, next.update, ...rest)
        }
      }
      if (prop === 'bulkWrite') {
        return async (ops: Document[], ...rest: unknown[]) => {
          const next: Document[] = []
          for (const op of ops) {
            if (!op.updateOne) {
              next.push(op)
              continue
            }
            const r = await rewrite({ filter: op.updateOne.filter, update: op.updateOne.update })
            next.push({ updateOne: { ...op.updateOne, filter: r.filter, update: r.update } })
          }
          return value.call(target, next, ...rest)
        }
      }
      if (prop === 'findOne' && read) {
        return async (filter: Document, ...rest: unknown[]) => read(filter, await value.call(target, filter, ...rest))
      }
      return value.bind(target)
    },
  })
}

/**
 * A deliberately broken variant of the tag path, built by substituting the parts the library takes (as in the
 * numbers sim): fresh per run, as a substitute may keep state. Runs with the access changes.
 */
type Variant = {
  name: string
  make(): NonNullable<SimOptions['substitute']>
  /** The run writes docs under other rules now and then (`SimOptions.staleRules`). */
  staleRules?: true
  /** The first seed that shows the violation: `npm test` runs it alone, `npm run test:sim` searches from 1. */
  seed: number
  /** The invariant the defect breaks: a violation of any other one fails the test (it proves nothing of this). */
  expect: RegExp
}

const variants: Variant[] = [
  {
    // The tags of an update are computed from the doc as it was before the modifier: a doc moved to another owner, or
    // made private, keeps the tags that showed it to its old readers.
    name: 'tags-from-before',
    seed: 1,
    // A doc shown by tags it no longer has (L2), or missing from a device its new tags show it to (I3m, G1).
    expect: / (L2|I3m|G1) /,
    make: () => {
      const before = new Map<string, unknown>()
      return {
        collection: (real) =>
          rewriting(real, async ({ filter, update }) => {
            const id = idOf(filter)
            if (!id) return { filter, update }
            if (stamps(filter)) {
              const was = before.get(id)
              before.delete(id)
              return was ? { filter, update: { ...update, $set: { ...update.$set, _tags: was } } } : { filter, update }
            }
            if (hides(update)) {
              const d = await real.findOne({ _id: id } as Document, { projection: { _tags: 1 } })
              const tags = d?._tags
              if (Array.isArray(tags) && !tags.includes(RETAG)) before.set(id, tags)
            }
            return { filter, update }
          }),
      }
    },
  },
  {
    // The conditional write leaves the old tags on the doc until its tags are stamped: a pull between the two reads
    // the new doc under the old tags.
    name: 'no-hide',
    seed: 1,
    // A doc read under the old tags (L2), or held by a device after a pull read it past its departure (I3m, G1).
    expect: / (L2|I3m|G1) /,
    make: () => {
      /** The docs a writer wrote without hiding them, until it stamps their tags: that writer sees them hidden. */
      const pending = new Map<string, object>()
      let view: SimView
      return {
        collection: (real, sim) => {
          view = sim
          return rewriting(
            real,
            async ({ filter, update }) => {
              const id = idOf(filter)
              const writer = view.writer()
              if (!id) return { filter, update }
              if (stamps(filter) && pending.get(id) === writer) {
                pending.delete(id)
                const { _tags: _, ...rest } = filter
                return { filter: rest, update }
              }
              if (!hides(update) || !writer) return { filter, update }
              pending.set(id, writer)
              const { _tags: _, _tv: __, ...set } = update.$set as Document
              return { filter, update: { ...update, $set: set } }
            },
            (filter, found) => {
              const id = idOf(filter)
              if (!found || !id || pending.get(id) !== view.writer()) return found
              return { ...found, _tags: [RETAG] }
            },
          )
        },
      }
    },
  },
  {
    // The departure an update logs carries only the tags the doc loses (as a retag's does), not all: computed from
    // the modifier, it is logged before the write. Readers of a tag the doc keeps are not told; when the doc is
    // removed before its tags are stamped, the removal's writer finds it hidden and logs nothing either: they keep it.
    name: 'departure-lost-only',
    seed: 4,
    expect: / (I3m|G1|Q2) /,
    make: () => {
      type Held = { collection: string; entries: Parameters<Removals['record']>[1]; o: Parameters<Removals['record']>[2] }
      /** The departures a writer logged, until its next write: logged then, cut to the lost tags before a hiding one. */
      const held = new Map<object, Held[]>()
      let log: Removals
      let view: SimView
      const flush = async (writer: object | undefined, update?: { id: string; doc: Document | null; modifier: Document }) => {
        const list = writer ? held.get(writer) : undefined
        if (!writer || !list) return
        held.delete(writer)
        for (const h of list) {
          let entries = h.entries
          if (update?.doc) {
            const after = engine.modify(update.doc as Parameters<typeof engine.modify>[0], update.modifier as Record<string, unknown>) as Document
            let tags: string[] | null
            try {
              tags = view.docTags(after)
            } catch {
              tags = null
            }
            // A scope move keeps every tag: only a change of the rules is cut.
            if (tags && after.scope === update.doc.scope) {
              const kept = tags
              entries = entries.map((e) => (e.id === update.id ? { ...e, tags: e.tags.filter((t) => !kept.includes(t)) } : e)).filter((e) => e.tags.length > 0)
            }
          }
          if (entries.length > 0) await log.record(h.collection, entries, h.o)
        }
      }
      /** Writes other than updates: each logs what its writer held first, as the library's order is. */
      const others = new Set(['insertOne', 'insertMany', 'replaceOne', 'deleteOne', 'deleteMany', 'updateMany', 'findOneAndReplace', 'findOneAndDelete'])
      return {
        removals: (real, sim) => {
          log = real
          view = sim
          return {
            ...real,
            async record(collection, entries, o) {
              const writer = sim.writer()
              if (!writer) return real.record(collection, entries, o)
              held.set(writer, [...(held.get(writer) ?? []), { collection, entries, o }])
            },
          }
        },
        collection: (real, sim) => {
          const updates = rewriting(real, async ({ filter, update }) => {
            const id = idOf(filter)
            if (id && hides(update)) await flush(sim.writer(), { id, doc: await real.findOne({ _id: id } as Document), modifier: update })
            else await flush(sim.writer())
            return { filter, update }
          })
          return new Proxy(updates, {
            get(target, prop) {
              const value = Reflect.get(target, prop, target)
              if (typeof value !== 'function') return value
              if (typeof prop !== 'string' || !others.has(prop)) return value.bind(target)
              return async (...args: unknown[]) => {
                await flush(sim.writer())
                return value.apply(target, args)
              }
            },
          })
        },
      }
    },
  },
  {
    // Pulls read a collection that holds docs tagged under other rules: a write past this release's rules shows a
    // doc to a client the current rules do not show it to, until `retag()`. Both halves of the gate are off: the
    // check at the request's first read, and the version of each doc a read meets.
    name: 'skip-version-gate',
    staleRules: true,
    seed: 1,
    expect: / L2 /,
    make: () => ({
      collection: (real) =>
        new Proxy(real, {
          get(target, prop) {
            const value = Reflect.get(target, prop, target)
            if (typeof value !== 'function') return value
            if (prop !== 'find') return value.bind(target)
            return (filter: Document, ...rest: unknown[]) => {
              const tv = filter?._tv as Document | undefined
              // The rules version check: it finds nothing stale.
              if (tv && typeof tv === 'object' && '$ne' in tv) return value.call(target, { _id: { $in: [] } }, ...rest)
              const cursor = value.call(target, filter, ...rest) as FindCursor<Document>
              // A stream read (in a session): every doc it meets reads as tagged under the current rules (version 1).
              const opts = rest[0] as { session?: unknown } | undefined
              return opts?.session ? cursor.map((d) => ('_tv' in d ? { ...d, _tv: 1 } : d)) : cursor
            }
          },
        }),
    }),
  },
]

/** The seed and message of the first violation the variant shows within `from..to`, or null. */
async function firstViolation(v: Variant, from: number, to: number): Promise<{ seed: number; message: string } | null> {
  for (let seed = from; seed <= to; seed++) {
    try {
      await runSim({ ...access, seed, steps, faults: faulty, substitute: v.make(), ...(v.staleRules ? { staleRules: true } : {}) })
    } catch (e) {
      // Only a broken invariant counts: anything else is a defect of the simulator or of the run.
      if (!(e as { violation?: boolean }).violation) throw e
      return { seed, message: String((e as Error).message).split('\n')[0] }
    }
  }
  return null
}

describe('sync simulator on MongoDB', () => {
  // Each mode pins its own seeds: the worker steps change a seed's history.
  for (const worker of [false, true]) {
    const mode = worker ? 'worker' : 'one thread'

    // The seeds of the self-checks were picked again when the writes became gated tasks (plan 3a, task 13).
    it(`self-check: an effect shown twice in the table fails the table check (${mode})`, async () => {
      // Seed 4 in a worker: at seed 1 Q1 meets the defect first since the sim's own write layer names its docs to
      // `assertAlive` (fix round 1 of plan 3a's failover fixes).
      await expect(runSim({ ...base, seed: worker ? 4 : 1, steps: 200, faults: faulty, breakage: 'under-ack', worker })).rejects.toThrow(/Table .* already has the effect/)
    }, timeout)

    it(`self-check: a removal log that ignores the scope leaks ids and fails L1 (${mode})`, async () => {
      await expect(runSim({ ...base, seed: 1, steps: 200, faults: faulty, breakage: 'leak-removals', worker })).rejects.toThrow(/L1 .* never showed this client there/)
    }, timeout)

    it(`self-check: a scope move that skips the re-read is caught (${mode})`, async () => {
      // Seed 2: at seed 1 (one thread) I3m meets the defect before G1 does.
      await expect(runSim({ ...base, seed: 2, steps: 200, faults: faulty, breakage: 'skip-move-read', worker })).rejects.toThrow(/G1 .* gone from the server before it, is still in the table/)
    }, timeout)

    it(`is deterministic for a seed (${mode})`, async () => {
      const o: SimOptions = { ...access, seed: 3, steps: 120, faults: faulty, worker }
      const a = await runSim(o)
      const b = await runSim(o)
      expect(b.steps).toEqual(a.steps)
      expect(b.stats).toEqual(a.stats)
    }, timeout)
  }

  for (const seed of regressions) {
    it(`regression seed ${seed}`, async () => {
      await runSim({ ...access, seed, steps, faults: faulty })
    }, timeout)
  }

  /** Stats summed over the faulty seeds, for the coverage floors. */
  const totals: Record<string, number> = {}
  let faultyRuns = 0

  for (let seed = 1; seed <= faultySeeds; seed++) {
    it(`faults, seed ${seed}`, async () => {
      const { stats } = await runSim({ ...access, seed, steps, faults: faulty })
      for (const [k, v] of Object.entries(stats)) totals[k] = (totals[k] ?? 0) + v
      faultyRuns++
    }, timeout)
  }

  for (let seed = 1; seed <= cleanSeeds; seed++) {
    it(`no faults, seed ${1000 + seed}`, async () => {
      await runSim({ ...access, seed: 1000 + seed, steps: 600, faults: clean })
    }, timeout)
  }

  it('docs written under other rules: pulls wait for retag(), devices converge', async () => {
    const { stats } = await runSim({ ...access, seed: 1, steps, faults: faulty, staleRules: true })
    for (const key of ['staleWrite', 'staleRulesRefused', 'retagRun']) expect(stats[key] ?? 0, `coverage of ${key}`).toBeGreaterThan(0)
  }, timeout)

  // Runs after the seeds above (tests in a file run in order): each case happened at least once.
  it('coverage floors across the faulty seeds', (ctx) => {
    if (faultyRuns < faultySeeds) ctx.skip() // a filtered run: the floors do not apply
    const floors = ['repeatAfterLostResponse', 'handlerCrashes', 'streamReset', 'serverReset', 'snapshotPage', 'rawWrite', 'removalDelivered', 'finishGated', 'busyPull', 'skewedHandler', 'hookedWrite', 'tabCrash', 'guestPull', 'mergedChunks', 'narrowedRemoval', 'mixedKinds', 'bulkRemove', 'replaceWrite', 'upsertWrite', 'findAndUpdateWrite', 'bulkWrite', 'skippedRead', 'lateWrite', 'pullParked', 'handlerParked']
    // A drain capped by an earlier volatile read needs a pull above the safe mark: a write parked between its doc
    // write and its release while a pull runs. Too rare for the few default seeds, and for CI's 50 (no seed in 1..50
    // meets it here): the full run's 200 does. The numbers sim pins the case at any scale.
    if (scale > 0) floors.push('writerCrash', 'reaped')
    // Access changes: a doc moved to another owner, made public and private, a tag stamp moved to the ticket's number
    // (another write overtook the hiding one), a client given and denied tags, its streams reset for it.
    if (scale > 0) floors.push('ownerMoved', 'madePublic', 'madePrivate', 'retagged', 'granted', 'revoked', 'accessReset', 'refusedWrite', 'sharedWrite')
    if (scale >= 200) floors.push('ackCapped')
    // `SIM_STATS=1`: the counters summed over the seeds, for a look at how often each case happens.
    if (process.env.SIM_STATS === '1') console.log(`coverage over ${faultyRuns} seeds: ${JSON.stringify(Object.fromEntries(Object.entries(totals).sort()))}`)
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
