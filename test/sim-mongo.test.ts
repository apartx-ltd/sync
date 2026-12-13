import { describe, expect, it } from 'vitest'
import { runSim, type SimOptions } from './support/sim'
import { useMongo } from './support/mongo'

const freshDb = useMongo()

const faulty: SimOptions['faults'] = { dropRequest: 0.2, dropResponse: 0.2, serverRetry: 0.2, reorder: true }
const clean: SimOptions['faults'] = { dropRequest: 0, dropResponse: 0, serverRetry: 0, reorder: false }

const base = { clients: 3, tabsPerClient: 2, backend: 'mongo' as const, mongo: freshDb }

/** `SIM_SEEDS` scales the runs (`npm run test:sim`); the default keeps `npm test` short. */
const scale = Number(process.env.SIM_SEEDS ?? 0)
const faultySeeds = scale > 0 ? scale : 5
const cleanSeeds = scale > 0 ? Math.max(1, Math.round(scale / 20)) : 1
const steps = 200
const timeout = 120_000

/** Seeds that once found a defect on this backend and are outside the default faulty seeds; each stays in every run. */
const regressions: number[] = []

describe('sync simulator on MongoDB', () => {
  it('self-check: an effect shown twice in the table fails the table check', async () => {
    // Seed 2: at seed 1 a bulk removal makes Q1 fire before the table check.
    await expect(runSim({ ...base, seed: 2, steps: 200, faults: faulty, breakage: 'under-ack' })).rejects.toThrow(/Table .* already has the effect/)
  }, timeout)

  it('self-check: a removal log that ignores the scope leaks ids and fails L1', async () => {
    await expect(runSim({ ...base, seed: 4, steps: 200, faults: faulty, breakage: 'leak-removals' })).rejects.toThrow(/L1 .* never showed this client there/)
  }, timeout)

  it('self-check: a scope move that skips the re-read is caught', async () => {
    await expect(runSim({ ...base, seed: 1, steps: 200, faults: faulty, breakage: 'skip-move-read' })).rejects.toThrow(/G1 .* gone from the server before it, is still in the table/)
  }, timeout)

  it('is deterministic for a seed', async () => {
    const o: SimOptions = { ...base, seed: 3, steps: 120, faults: faulty }
    const a = await runSim(o)
    const b = await runSim(o)
    expect(b.steps).toEqual(a.steps)
    expect(b.stats).toEqual(a.stats)
  }, timeout)

  for (const seed of regressions) {
    it(`regression seed ${seed}`, async () => {
      await runSim({ ...base, seed, steps, faults: faulty })
    }, timeout)
  }

  /** Stats summed over the faulty seeds, for the coverage floors. */
  const totals: Record<string, number> = {}
  let faultyRuns = 0

  for (let seed = 1; seed <= faultySeeds; seed++) {
    it(`faults, seed ${seed}`, async () => {
      const { stats } = await runSim({ ...base, seed, steps, faults: faulty })
      for (const [k, v] of Object.entries(stats)) totals[k] = (totals[k] ?? 0) + v
      faultyRuns++
    }, timeout)
  }

  for (let seed = 1; seed <= cleanSeeds; seed++) {
    it(`no faults, seed ${1000 + seed}`, async () => {
      await runSim({ ...base, seed: 1000 + seed, steps: 600, faults: clean })
    }, timeout)
  }

  // Runs after the seeds above (tests in a file run in order): each case happened at least once.
  it('coverage floors across the faulty seeds', (ctx) => {
    if (faultyRuns < faultySeeds) ctx.skip() // a filtered run: the floors do not apply
    const floors = ['repeatAfterLostResponse', 'handlerCrashes', 'streamReset', 'serverReset', 'snapshotPage', 'rawWrite', 'removalDelivered', 'finishGated', 'busyPull', 'skewedHandler', 'hookedWrite', 'tabCrash', 'guestPull', 'mergedChunks', 'narrowedRemoval', 'mixedKinds', 'bulkRemove', 'replaceWrite', 'upsertWrite', 'findAndUpdateWrite', 'bulkWrite', 'skippedRead']
    // A drain capped by an earlier volatile read: about one in twenty seeds, so only the large run has a floor.
    if (scale > 0) floors.push('ackCapped')
    for (const key of floors) expect(totals[key] ?? 0, `coverage of ${key}`).toBeGreaterThan(0)
  })
})
