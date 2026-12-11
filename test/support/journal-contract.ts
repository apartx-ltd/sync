import { describe, it, expect } from 'vitest'
import type { Journal } from '../../src/server/index'

export type JournalHarness = Journal & { advance(ms: number): void }
/** `keep` and `runTimeout` must be the values the journal under test was built with. */
export type JournalSettings = { keep: number; runTimeout: number }

export function describeJournalContract(
  name: string,
  make: () => Promise<JournalHarness>,
  { keep: KEEP, runTimeout: RUN_TIMEOUT }: JournalSettings,
): void {
  describe(`journal contract: ${name}`, () => {
    it('claims a new seq, reports busy until finished, then done', async () => {
      const j = await make()
      expect(await j.begin('c', 'o', 1)).toEqual({ state: 'run' })
      expect(await j.begin('c', 'o', 1)).toEqual({ state: 'busy' })
      await j.finish('c', 1, { ok: true })
      expect(await j.begin('c', 'o', 1)).toEqual({ state: 'done', outcome: { ok: true } })
      expect(await j.lastSeq('c', 'o')).toBe(1)
    })

    it('accepts a non-consecutive seq after a finish', async () => {
      const j = await make()
      await j.begin('c', 'o', 1)
      await j.finish('c', 1, { ok: true })
      expect(await j.begin('c', 'o', 5)).toEqual({ state: 'run' })
    })

    it('treats another owner as foreign and reports lastSeq 0 for it', async () => {
      const j = await make()
      await j.begin('c', 'o', 1)
      await j.finish('c', 1, { ok: true })
      expect(await j.begin('c', 'other', 2)).toEqual({ state: 'foreign' })
      expect(await j.lastSeq('c', 'other')).toBe(0)
      expect(await j.lastSeq('unknown', 'o')).toBe(0)
    })

    it('returns a rejected outcome as it was recorded', async () => {
      const j = await make()
      const outcome = { rejected: { code: 'denied', message: 'no' } }
      await j.begin('c', 'o', 1)
      await j.finish('c', 1, outcome)
      expect(await j.begin('c', 'o', 1)).toEqual({ state: 'done', outcome })
    })

    it('keeps result and tooLarge of an ok outcome', async () => {
      const j = await make()
      const withResult = { ok: true as const, result: '{"a.b":1,"$x":2}' }
      await j.begin('c', 'o', 1)
      await j.finish('c', 1, withResult)
      expect(await j.begin('c', 'o', 1)).toEqual({ state: 'done', outcome: withResult })
      await j.begin('c', 'o', 2)
      await j.finish('c', 2, { ok: true, tooLarge: true })
      expect(await j.begin('c', 'o', 2)).toEqual({ state: 'done', outcome: { ok: true, tooLarge: true } })
    })

    it('returns a cancelled outcome as it was recorded', async () => {
      const j = await make()
      await j.begin('c', 'o', 1)
      await j.finish('c', 1, { cancelled: true })
      expect(await j.begin('c', 'o', 1)).toEqual({ state: 'done', outcome: { cancelled: true } })
    })

    it('keeps the newest keep outcomes: the first is evicted after keep + 1 finishes, the second stays', async () => {
      const j = await make()
      for (let seq = 1; seq <= KEEP + 1; seq++) {
        expect(await j.begin('c', 'o', seq)).toEqual({ state: 'run' })
        await j.finish('c', seq, seq === 2 ? { cancelled: true } : { ok: true })
      }
      expect(await j.begin('c', 'o', 1)).toEqual({ state: 'done', outcome: null })
      expect(await j.begin('c', 'o', 2)).toEqual({ state: 'done', outcome: { cancelled: true } })
      expect(await j.lastSeq('c', 'o')).toBe(KEEP + 1)
    })

    it('ignores finish for an unknown client', async () => {
      const j = await make()
      await j.finish('ghost', 1, { ok: true })
      expect(await j.lastSeq('ghost', 'o')).toBe(0)
      expect(await j.begin('ghost', 'o', 1)).toEqual({ state: 'run' })
    })

    it('keeps the first outcome of a seq finished twice', async () => {
      const j = await make()
      await j.begin('c', 'o', 1)
      await j.finish('c', 1, { ok: true })
      await j.finish('c', 1, { cancelled: true })
      expect(await j.begin('c', 'o', 1)).toEqual({ state: 'done', outcome: { ok: true } })
    })

    it('never moves lastSeq backwards', async () => {
      const j = await make()
      await j.begin('c', 'o', 5)
      await j.finish('c', 5, { ok: true })
      await j.finish('c', 3, { ok: true })
      expect(await j.lastSeq('c', 'o')).toBe(5)
      expect(await j.begin('c', 'o', 5)).toEqual({ state: 'done', outcome: { ok: true } })
    })

    it('release frees the claim and keeps lastSeq', async () => {
      const j = await make()
      await j.begin('c', 'o', 1)
      await j.finish('c', 1, { ok: true })
      await j.begin('c', 'o', 2)
      await j.release('c', 2)
      expect(await j.lastSeq('c', 'o')).toBe(1)
      expect(await j.begin('c', 'o', 2)).toEqual({ state: 'run' })
    })

    it('takes over a claim older than runTimeout', async () => {
      const j = await make()
      await j.begin('c', 'o', 1)
      j.advance(RUN_TIMEOUT - 1)
      expect(await j.begin('c', 'o', 1)).toEqual({ state: 'busy' })
      j.advance(2)
      expect(await j.begin('c', 'o', 1)).toEqual({ state: 'run' })
    })

    it('reports a live claim as running until it is finished or released', async () => {
      const j = await make()
      expect(await j.running('c', 'o')).toBeUndefined()
      await j.begin('c', 'o', 1)
      expect(await j.running('c', 'o')).toBe(1)
      expect(await j.running('c', 'other')).toBeUndefined()
      expect(await j.running('unknown', 'o')).toBeUndefined()
      await j.finish('c', 1, { ok: true })
      expect(await j.running('c', 'o')).toBeUndefined()
      await j.begin('c', 'o', 2)
      expect(await j.running('c', 'o')).toBe(2)
      await j.release('c', 2)
      expect(await j.running('c', 'o')).toBeUndefined()
    })

    it('does not report a claim older than runTimeout as running', async () => {
      const j = await make()
      await j.begin('c', 'o', 1)
      j.advance(RUN_TIMEOUT - 1)
      expect(await j.running('c', 'o')).toBe(1)
      j.advance(2)
      expect(await j.running('c', 'o')).toBeUndefined()
    })

    it('lets exactly one of two parallel begins of one seq run', async () => {
      const j = await make()
      const states = (await Promise.all([j.begin('c', 'o', 1), j.begin('c', 'o', 1)])).map((b) => b.state).sort()
      expect(states).toEqual(['busy', 'run'])
    })

    it('keeps clients independent', async () => {
      const j = await make()
      await j.begin('a', 'o', 1)
      await j.finish('a', 1, { ok: true })
      expect(await j.begin('b', 'o', 1)).toEqual({ state: 'run' })
      expect(await j.lastSeq('b', 'o')).toBe(0)
    })
  })
}
