import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import type { Source } from '../../src/server/index'
import type { Change, StreamResponse } from '../../src/protocol'

export type TestDoc = { _id: string; owner: string; scope: string; n: number }
export type Harness = {
  source: Source<{ user: string }>
  put(doc: TestDoc): Promise<void>
  remove(id: string): Promise<void>
  /** Called after writes, before the pulls that must see them; every write has finished by then. */
  settle(): Promise<void>
  close?(): Promise<void>
}

const ctx = { user: 'u1' }
const doc = (id: string, n = 0, scope = 's1', owner = 'u1'): TestDoc => ({ _id: id, owner, scope, n })

const live = (changes: Change[]) =>
  changes.flatMap((c) => ('doc' in c ? [c.id] : []))
const deleted = (changes: Change[]) =>
  changes.flatMap((c) => ('deleted' in c ? [c.id] : []))

export function describeSourceContract(name: string, make: () => Promise<Harness>): void {
  describe(`source contract: ${name}`, () => {
    let h: Harness

    beforeEach(async () => {
      h = await make()
    })
    afterEach(async () => {
      await h.close?.()
    })

    const pull = (scope: string | null, checkpoint: unknown, limit = 100) =>
      h.source.pull(ctx, { scope, checkpoint, limit })

    /** Pulls until hasMore is false; returns every change and the final checkpoint. */
    async function drain(scope: string, checkpoint: unknown = null, limit = 100) {
      const changes: Change[] = []
      let cp = checkpoint
      for (let i = 0; i < 50; i++) {
        const res: StreamResponse = await pull(scope, cp, limit)
        changes.push(...res.changes)
        cp = res.checkpoint
        if (!res.hasMore) return { changes, checkpoint: cp }
      }
      throw new Error('drain did not finish')
    }

    it('pages through every visible doc exactly once', async () => {
      for (let i = 1; i <= 5; i++) await h.put(doc(`d${i}`, i))
      await h.settle()
      const seen: string[] = []
      let cp: unknown = null
      const more: boolean[] = []
      for (let i = 0; i < 10; i++) {
        const res = await pull('s1', cp, 2)
        expect(res.changes.length).toBeLessThanOrEqual(2)
        seen.push(...live(res.changes))
        more.push(res.hasMore)
        cp = res.checkpoint
        if (!res.hasMore) break
      }
      expect([...seen].sort()).toEqual(['d1', 'd2', 'd3', 'd4', 'd5'])
      expect(new Set(seen).size).toBe(seen.length)
      expect(more.at(-1)).toBe(false)
      expect(more.slice(0, -1).every(Boolean)).toBe(true)
    })

    it('goes quiet: after settle() and one more pull, the next two pulls return no changes and hasMore false', async () => {
      await h.put(doc('d1'))
      await h.put(doc('d2'))
      await h.settle()
      const first = await drain('s1')
      expect([...live(first.changes)].sort()).toEqual(['d1', 'd2'])
      const a = await pull('s1', first.checkpoint)
      const b = await pull('s1', a.checkpoint)
      const c = await pull('s1', b.checkpoint)
      expect(b.changes).toEqual([])
      expect(c.changes).toEqual([])
      expect(b.hasMore).toBe(false)
      expect(c.hasMore).toBe(false)
    })

    it('delivers an updated doc after its checkpoint', async () => {
      await h.put(doc('d1', 1))
      await h.put(doc('d2', 1))
      await h.settle()
      const first = await drain('s1')
      await h.put(doc('d1', 2))
      await h.settle()
      const next = await drain('s1', first.checkpoint)
      const d1 = next.changes.filter((c) => c.id === 'd1')
      expect(d1.length).toBeGreaterThan(0)
      const last = d1.at(-1)!
      expect('doc' in last && last.doc.n).toBe(2)
    })

    it("never returns another owner's docs", async () => {
      await h.put(doc('mine'))
      await h.put(doc('theirs', 0, 's1', 'u2'))
      await h.settle()
      const { changes } = await drain('s1')
      expect(changes.map((c) => c.id)).toEqual(['mine'])
    })

    it("never emits deleted for another owner's docs", async () => {
      await h.put(doc('mine'))
      await h.settle()
      const s1 = await drain('s1')
      const s2 = await drain('s2')
      await h.put(doc('theirs', 0, 's1', 'u2'))
      await h.put(doc('theirs', 1, 's2', 'u2'))
      await h.remove('theirs')
      await h.settle()
      const all = [...(await drain('s1', s1.checkpoint)).changes, ...(await drain('s2', s2.checkpoint)).changes]
      expect(all.map((c) => c.id)).not.toContain('theirs')
    })

    it('emits deleted for a removed doc', async () => {
      await h.put(doc('d1'))
      await h.put(doc('d2'))
      await h.settle()
      const first = await drain('s1')
      await h.remove('d1')
      await h.settle()
      const next = await drain('s1', first.checkpoint)
      expect(deleted(next.changes)).toContain('d1')
      expect(live(next.changes)).not.toContain('d1')
    })

    it('a doc moved to another scope is deleted in the old stream, present in the new one, and not deleted there', async () => {
      await h.put(doc('d1', 0, 's1'))
      await h.settle()
      const s1 = await drain('s1')
      const s2 = await drain('s2')
      expect(live(s1.changes)).toEqual(['d1'])
      expect(s2.changes).toEqual([])
      await h.put({ ...doc('d1', 0, 's1'), scope: 's2' })
      await h.settle()
      const old = await drain('s1', s1.checkpoint)
      const moved = await drain('s2', s2.checkpoint)
      expect(deleted(old.changes)).toContain('d1')
      expect(live(old.changes)).not.toContain('d1')
      expect(live(moved.changes)).toContain('d1')
      expect(deleted(moved.changes)).not.toContain('d1')
    })

    it('moved to another scope, drained with limit 1 after interleaved writes, still deletes from the old stream', async () => {
      await h.put(doc('a', 0, 's1'))
      await h.settle()
      const s1 = await drain('s1')
      await h.put(doc('b', 0, 's1'))
      await h.put(doc('a', 0, 's2'))
      await h.put(doc('c', 0, 's1'))
      await h.put(doc('a', 1, 's2'))
      await h.settle()
      const next = await drain('s1', s1.checkpoint, 1)
      expect(deleted(next.changes)).toContain('a')
      expect(live(next.changes)).not.toContain('a')
      expect([...live(next.changes)].sort()).toEqual(['b', 'c'])
    })

    it('rejects an unknown scope with invalid_scope', async () => {
      await h.put(doc('d1'))
      await h.settle()
      await expect(pull('nope', null)).rejects.toMatchObject({ name: 'SyncError', code: 'invalid_scope' })
    })

    it('answers an unparseable checkpoint with a reset', async () => {
      await h.put(doc('d1'))
      await h.settle()
      const reset = { changes: [], checkpoint: null, hasMore: true, reset: true }
      for (const cp of [-1, 'x', [], { t: 'x' }]) expect(await pull('s1', cp)).toEqual(reset)
    })

    it('answers a checkpoint of the time-ordered 0.8 format with a reset', async () => {
      await h.put(doc('d1'))
      await h.settle()
      const old = { t: 1_767_225_600_000, id: 'd1', r: { at: 1_767_225_600_000, id: 'ffffffffffffffffffffffff' }, a: '' }
      expect(await pull('s1', old)).toEqual({ changes: [], checkpoint: null, hasMore: true, reset: true })
    })

    it('ids() lists exactly the docs visible now', async () => {
      await h.put(doc('a'))
      await h.put(doc('b'))
      await h.put(doc('c', 0, 's2'))
      await h.put(doc('x', 0, 's1', 'u2'))
      await h.remove('b')
      await h.settle()
      const ids: unknown[] = []
      for await (const id of h.source.ids!(ctx, { scope: 's1' })) ids.push(id)
      expect(ids).toEqual([{ id: 'a', n: expect.any(Number) }])
    })

    it('ids() carries the number the doc is delivered with', async () => {
      await h.put(doc('a'))
      await h.put(doc('b'))
      await h.put(doc('a', 1))
      await h.settle()
      const { changes } = await drain('s1')
      const delivered = new Map(changes.flatMap((c) => ('doc' in c ? [[c.id, c.doc._n]] : [])))
      const listed = new Map<string, unknown>()
      for await (const item of h.source.ids!(ctx, { scope: 's1' })) {
        if (typeof item === 'string') throw new Error(`ids() listed ${item} without a number`)
        listed.set(item.id, item.n)
      }
      expect(listed).toEqual(delivered)
      expect([...listed.values()].every((n) => typeof n === 'number')).toBe(true)
    })
  })
}
