import { describe, it, expect } from 'vitest'
import { memorySource } from '../src/server/memory-source'
import { SyncError, type Change } from '../src/protocol'
import { describeSourceContract, type TestDoc } from './support/source-contract'

const make = () =>
  memorySource<{ user: string }, TestDoc>({
    visible(ctx, scope, doc) {
      if (scope !== 's1' && scope !== 's2') throw new SyncError('invalid_scope')
      return doc.owner === ctx.user && doc.scope === scope
    },
  })

describeSourceContract('memory', async () => {
  const source = make()
  return {
    source,
    put: async (doc) => source.put(doc),
    remove: async (id) => source.remove(id),
    settle: async () => {},
  }
})

describe('memorySource', () => {
  const ctx = { user: 'u1' }

  it('removeSilently drops a doc with no version bump and no deleted event', async () => {
    const source = make()
    source.put({ _id: 'a', owner: 'u1', scope: 's1', n: 0 })
    const first = await source.pull(ctx, { scope: 's1', checkpoint: null, limit: 10 })
    source.removeSilently('a')
    const next = await source.pull(ctx, { scope: 's1', checkpoint: first.checkpoint, limit: 10 })
    expect(next).toEqual({ changes: [], checkpoint: first.checkpoint, hasMore: false })
    const ids: unknown[] = []
    for await (const id of source.ids(ctx, { scope: 's1' })) ids.push(id)
    expect(ids).toEqual([])
  })

  it('emits deleted when a doc left the stream through several changes since the checkpoint', async () => {
    const source = make()
    source.put({ _id: 'a', owner: 'u1', scope: 's1', n: 0 })
    const first = await source.pull(ctx, { scope: 's1', checkpoint: null, limit: 10 })
    source.put({ _id: 'a', owner: 'u1', scope: 's2', n: 0 })
    source.put({ _id: 'a', owner: 'u1', scope: 's2', n: 1 })
    const next = await source.pull(ctx, { scope: 's1', checkpoint: first.checkpoint, limit: 10 })
    expect(next.changes).toEqual([{ id: 'a', deleted: true }])
  })

  it('keeps a delete across pages when the doc left the stream amid interleaved writes', async () => {
    const source = make()
    const put = (_id: string, scope: string, n = 0) => source.put({ _id, owner: 'u1', scope, n })
    put('a', 's1')
    const first = await source.pull(ctx, { scope: 's1', checkpoint: null, limit: 10 })
    put('b', 's1')
    put('a', 's2')
    put('c', 's1')
    put('a', 's2', 1)
    const changes: Change[] = []
    let cp = first.checkpoint
    for (let more = true; more; ) {
      const res = await source.pull(ctx, { scope: 's1', checkpoint: cp, limit: 1 })
      changes.push(...res.changes)
      cp = res.checkpoint
      more = res.hasMore
    }
    expect(changes).toEqual([
      { id: 'b', doc: { _id: 'b', owner: 'u1', scope: 's1', n: 0, _n: 2 } },
      { id: 'c', doc: { _id: 'c', owner: 'u1', scope: 's1', n: 0, _n: 4 } },
      { id: 'a', deleted: true },
    ])
  })

  it('never emits deleted for a doc that was never visible in the stream', async () => {
    const source = make()
    source.put({ _id: 'a', owner: 'u1', scope: 's2', n: 0 })
    source.put({ _id: 'a', owner: 'u2', scope: 's1', n: 0 })
    source.remove('a')
    const res = await source.pull(ctx, { scope: 's1', checkpoint: null, limit: 10 })
    expect(res.changes).toEqual([])
    expect(res.hasMore).toBe(false)
  })

  it('every pulled doc carries _n equal to the version of its last change', async () => {
    const source = make()
    source.put({ _id: 'a', owner: 'u1', scope: 's1', n: 0 }) // version 1
    source.put({ _id: 'b', owner: 'u1', scope: 's1', n: 0 }) // version 2
    source.put({ _id: 'a', owner: 'u1', scope: 's1', n: 1 }) // version 3
    const res = await source.pull(ctx, { scope: 's1', checkpoint: null, limit: 10 })
    const ns = Object.fromEntries(res.changes.map((c) => [c.id, 'doc' in c ? (c.doc as { _n?: number })._n : undefined]))
    expect(ns).toEqual({ b: 2, a: 3 })
    expect(res.checkpoint).toBe(3)
  })
})
