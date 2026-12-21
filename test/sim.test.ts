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
const regressions: number[] = [2, 15, 54, 85, 107, 430, 526]


describe('sync simulator', () => {
  // Each mode pins its own seeds: the worker steps change a seed's history.
  for (const worker of [false, true]) {
    describe(`self-check: a deliberate breakage is caught (${worker ? 'worker' : 'one thread'})`, () => {
      const o = { ...base, seed: 7, steps: 200, faults: { ...faulty, serverRetry: 0 }, worker }

      it('a push run twice past the journal fails Q4', async () => {
        await expect(runSim({ ...o, breakage: 'duplicate-push' })).rejects.toThrow(/Q4/)
      }, timeout)

      it('a future ackedThrough fails I3', async () => {
        await expect(runSim({ ...o, breakage: 'future-ack' })).rejects.toThrow(/I3/)
      }, timeout)

      it('pages older than their ackedThrough fail I3', async () => {
        // Needs a mutation finishing while a pull is answered, which seed 7 no longer meets.
        await expect(runSim({ ...o, seed: 2, breakage: 'stale-ack' })).rejects.toThrow(/I3 .* at checkpoint/)
      }, timeout)

      it('ok without running the handler fails Q5', async () => {
        await expect(runSim({ ...o, breakage: 'skip-handler' })).rejects.toThrow(/Q5/)
      }, timeout)

      it('an ack one short shows an effect twice and fails the table check', async () => {
        // Seed 7 now ends with the replayed row left in the queue (Q1) before the table check meets it.
        await expect(runSim({ ...o, seed: worker ? 4 : 3, breakage: 'under-ack' })).rejects.toThrow(/Table .* already has the effect/)
      }, timeout)

      it('Q6 catches a result that is not the recorded one', async () => {
        // Needs an online mutation that ends ok, which seed 7 does not meet.
        await expect(runSim({ ...o, seed: worker ? 3 : 2, breakage: 'fresh-result' })).rejects.toThrow(/Q6/)
      }, timeout)

      it('a guest stream never pulled leaves a ghost and fails G1', async () => {
        await expect(runSim({ ...o, breakage: 'skip-guest-pull' })).rejects.toThrow(/G1 .* is still in the table/)
      }, timeout)
    })

    it(`is deterministic for a seed (${worker ? 'worker' : 'one thread'})`, async () => {
      const o: SimOptions = { ...base, seed: 3, steps: 150, faults: faulty, worker }
      const a = await runSim(o)
      const b = await runSim(o)
      expect(b.steps).toEqual(a.steps)
      expect(b.stats).toEqual(a.stats)
    }, timeout)
  }

  for (const seed of regressions) {
    it(`regression seed ${seed}`, async () => {
      await runSim({ ...base, seed, steps: 300, faults: faulty })
    }, timeout)
  }

  /** Stats summed over the faulty seeds, for the coverage floors. */
  const totals: Record<string, number> = {}
  /** The same, over the faulty seeds that ran in worker mode only. */
  const workerTotals: Record<string, number> = {}
  let faultyRuns = 0
  let workerRuns = 0

  for (let seed = 1; seed <= faultySeeds; seed++) {
    it(`faults, seed ${seed}`, async () => {
      // As the simulator picks its mode: every seed with SYNC_WORKER=1, otherwise the even ones.
      const worker = process.env.SYNC_WORKER === '1' || seed % 2 === 0
      const { stats } = await runSim({ ...base, seed, steps: 300, faults: faulty, worker })
      for (const [k, v] of Object.entries(stats)) totals[k] = (totals[k] ?? 0) + v
      if (worker) for (const [k, v] of Object.entries(stats)) workerTotals[k] = (workerTotals[k] ?? 0) + v
      faultyRuns++
      if (worker) workerRuns++
    }, timeout)
  }

  for (let seed = 1; seed <= cleanSeeds; seed++) {
    it(`no faults, seed ${1000 + seed}`, async () => {
      await runSim({ ...base, seed: 1000 + seed, steps: 1000, faults: clean })
    }, timeout)
  }

  // Runs after the seeds above (tests in a file run in order): each case happened at least once.
  it('coverage floors across the faulty seeds', (ctx) => {
    if (faultyRuns < faultySeeds) ctx.skip() // a filtered run: the floors do not apply
    const floors = ['repeatAfterLostResponse', 'online:ok', 'online:closed', 'handlerCrashes', 'scopeChangeWithSentRow', 'streamReset', 'finishGated', 'busyPull', 'tabCrash', 'guestPull']
    for (const key of floors) expect(totals[key] ?? 0, `coverage of ${key}`).toBeGreaterThan(0)
    // The worker steps, counted on the worker seeds alone.
    if (workerRuns === 0) return
    for (const key of ['pageUnresponsive', 'refusedUnresponsive', 'workerRestart']) {
      expect(workerTotals[key] ?? 0, `coverage of ${key} on worker seeds`).toBeGreaterThan(0)
    }
  })
})
