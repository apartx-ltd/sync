import { describe, it, expect } from 'vitest'
import { memorySource } from '../src/server/memory-source'
import { SyncError } from '../src/protocol'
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
    const ids: string[] = []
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

  it('does not emit deleted for a doc created and removed after the checkpoint', async () => {
    const source = make()
    source.put({ _id: 'a', owner: 'u1', scope: 's1', n: 0 })
    source.remove('a')
    const res = await source.pull(ctx, { scope: 's1', checkpoint: null, limit: 10 })
    expect(res.changes).toEqual([])
    expect(res.hasMore).toBe(false)
  })
})
