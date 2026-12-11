import { describe, expect, it, vi } from 'vitest'
import { minimongoEngine, type MinimongoLike } from '../src/engine-minimongo'

function fakeDeps() {
  const calls = { matcherCtor: 0, sorterCtor: 0, modify: [] as Array<[object, object]>, projection: 0 }
  const deps: MinimongoLike = {
    Minimongo: {
      Matcher: class {
        constructor(public selector: { v?: number }) {
          calls.matcherCtor++
        }
        documentMatches(doc: { v?: number }) {
          return { result: doc.v === this.selector.v }
        }
      },
      Sorter: class {
        constructor() {
          calls.sorterCtor++
        }
        getComparator() {
          return (a: object, b: object) => (a as { n: number }).n - (b as { n: number }).n
        }
      },
    },
    LocalCollection: {
      _modify(doc: object, modifier: object) {
        calls.modify.push([doc, modifier])
        const set = (modifier as { $set: Record<string, unknown> }).$set
        Object.assign(doc, set)
      },
      _compileProjection: vi.fn(() => {
        calls.projection++
        return (doc: object) => ({ _id: (doc as { _id: string })._id })
      }),
    },
  }
  return { deps, calls }
}

describe('minimongoEngine (fake minimongo)', () => {
  it('matcher returns .result and builds the Matcher once per call', () => {
    const { deps, calls } = fakeDeps()
    const match = minimongoEngine(deps).matcher({ v: 1 })
    expect(match({ _id: 'a', v: 1 })).toBe(true)
    expect(match({ _id: 'b', v: 2 })).toBe(false)
    expect(match({ _id: 'c', v: 1 })).toBe(true)
    expect(calls.matcherCtor).toBe(1)
  })

  it('sorter returns the comparator, built once', () => {
    const { deps, calls } = fakeDeps()
    const cmp = minimongoEngine(deps).sorter({ n: 1 })
    expect(cmp({ _id: 'a', n: 2 }, { _id: 'b', n: 1 })).toBe(1)
    expect(cmp({ _id: 'a', n: 1 }, { _id: 'b', n: 2 })).toBe(-1)
    expect(calls.sorterCtor).toBe(1)
  })

  it('modify works on a copy and returns it; input and modifier are not aliased', () => {
    const { deps, calls } = fakeDeps()
    const doc = { _id: 'a', title: 'x', tags: ['t'] }
    const value = { deep: [1] }
    const modifier = { $set: { title: 'y', value } }
    const out = minimongoEngine(deps).modify(doc, modifier) as Record<string, unknown>
    expect(out.title).toBe('y')
    expect(doc).toEqual({ _id: 'a', title: 'x', tags: ['t'] })
    expect(calls.modify[0][0]).toBe(out)
    expect(calls.modify[0][1]).not.toBe(modifier)
    expect(out.value).toEqual(value)
    expect(out.value).not.toBe(value)
    expect(out.tags).not.toBe(doc.tags)
  })

  it('projector delegates to _compileProjection', () => {
    const { deps, calls } = fakeDeps()
    const project = minimongoEngine(deps).projector({ title: 1 })
    expect(project({ _id: 'a', title: 'x' })).toEqual({ _id: 'a' })
    expect(calls.projection).toBe(1)
  })
})
