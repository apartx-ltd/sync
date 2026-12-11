import { describe, expect, it } from 'vitest'
import { runSim, type SimOptions } from './support/sim'

const faulty: SimOptions['faults'] = { dropRequest: 0.2, dropResponse: 0.2, serverRetry: 0.2, reorder: true }
const clean: SimOptions['faults'] = { dropRequest: 0, dropResponse: 0, serverRetry: 0, reorder: false }

const base = { clients: 3, tabsPerClient: 2, backend: 'memory' as const }

/** `SIM_SEEDS` scales the runs: the default keeps this file well under two minutes. */
const scale = Number(process.env.SIM_SEEDS ?? 0)
const faultySeeds = scale > 0 ? scale : 40
const cleanSeeds = scale > 0 ? Math.max(1, Math.round(scale / 4)) : 6
const timeout = 120_000

/** Seeds that once found a defect; each stays in every run. */
const regressions: number[] = []

/**
 * Seeds that fail on a known library defect once its tolerance is off (see the task report). When the defect
 * is fixed, its test fails: move the seed to `regressions` and drop the tolerance in `sim.ts`.
 */
const knownDefects: { defect: 'd1' | 'd2'; seed: number; pattern: RegExp }[] = [
  { defect: 'd1', seed: 2, pattern: /I1 / },
  { defect: 'd2', seed: 15, pattern: /Q1 / },
]

describe('sync simulator', () => {
  describe('self-check: a deliberate breakage is caught', () => {
    const o = { ...base, seed: 7, steps: 200, faults: { ...faulty, serverRetry: 0 } }

    it('a push run twice past the journal fails Q4', async () => {
      await expect(runSim({ ...o, breakage: 'duplicate-push' })).rejects.toThrow(/Q4/)
    }, timeout)

    it('a future ackedThrough fails I3', async () => {
      await expect(runSim({ ...o, breakage: 'future-ack' })).rejects.toThrow(/I3/)
    }, timeout)

    it('pages older than their ackedThrough fail I3', async () => {
      await expect(runSim({ ...o, breakage: 'stale-ack' })).rejects.toThrow(/I3 .* at checkpoint/)
    }, timeout)

    it('ok without running the handler fails Q5', async () => {
      await expect(runSim({ ...o, breakage: 'skip-handler' })).rejects.toThrow(/Q5/)
    }, timeout)
  })

  it('is deterministic for a seed', async () => {
    const o: SimOptions = { ...base, seed: 3, steps: 150, faults: faulty }
    const a = await runSim(o)
    const b = await runSim(o)
    expect(b.steps).toEqual(a.steps)
    expect(b.stats).toEqual(a.stats)
  }, timeout)

  for (const { defect, seed, pattern } of knownDefects) {
    it(`known defect ${defect.toUpperCase()} still shows on seed ${seed}`, async () => {
      await expect(runSim({ ...base, seed, steps: 300, faults: faulty, strict: { [defect]: true } })).rejects.toThrow(pattern)
    }, timeout)
  }

  for (const seed of regressions) {
    it(`regression seed ${seed}`, async () => {
      await runSim({ ...base, seed, steps: 300, faults: faulty })
    }, timeout)
  }

  for (let seed = 1; seed <= faultySeeds; seed++) {
    it(`faults, seed ${seed}`, async () => {
      await runSim({ ...base, seed, steps: 300, faults: faulty })
    }, timeout)
  }

  for (let seed = 1; seed <= cleanSeeds; seed++) {
    it(`no faults, seed ${1000 + seed}`, async () => {
      await runSim({ ...base, seed: 1000 + seed, steps: 1000, faults: clean })
    }, timeout)
  }
})
