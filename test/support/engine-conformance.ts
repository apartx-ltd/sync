import { describe, it, expect } from 'vitest'
import type { QueryEngine, Selector } from '../../src/query/engine'

const docs = [
  { _id: 'a', n: 1, tags: ['x'], at: new Date(10), nested: { k: 'v' } },
  { _id: 'b', n: 2, tags: ['x', 'y'], at: new Date(20) },
  { _id: 'c', n: null, tags: [] },
]

export function describeEngine(name: string, make: () => QueryEngine): void {
  describe(`query engine: ${name}`, () => {
    const e = make()

    it('matches comparison, $in, $exists, dotted paths, $and/$or, $regex, $elemMatch', () => {
      const ids = (sel: Selector) => docs.filter(e.matcher(sel)).map((d) => d._id)
      expect(ids({ n: { $gte: 2 } })).toEqual(['b'])
      expect(ids({ n: null })).toEqual(['c'])
      expect(ids({ tags: 'y' })).toEqual(['b'])
      expect(ids({ 'nested.k': 'v' })).toEqual(['a'])
      expect(ids({ $or: [{ n: 1 }, { n: 2 }] })).toEqual(['a', 'b'])
      expect(ids({ at: { $gt: new Date(10) } })).toEqual(['b'])
      expect(ids({ _id: { $regex: '^[ab]$' } })).toEqual(['a', 'b'])
      expect(ids({ at: { $exists: false } })).toEqual(['c'])
      expect(ids({ _id: { $in: ['a', 'c'] } })).toEqual(['a', 'c'])
      expect(ids({ $and: [{ n: { $gte: 1 } }, { tags: 'y' }] })).toEqual(['b'])
      expect(ids({ tags: { $elemMatch: { $eq: 'y' } } })).toEqual(['b'])
    })

    it('sorts by several keys, missing and null first ascending', () => {
      expect([...docs].sort(e.sorter({ n: 1 })).map((d) => d._id)).toEqual(['c', 'a', 'b'])
      expect([...docs].sort(e.sorter({ n: -1 })).map((d) => d._id)).toEqual(['b', 'a', 'c'])
      const rows = [
        { _id: '1', g: 'x', n: 2 },
        { _id: '2', g: 'x', n: 1 },
        { _id: '3', g: 'a', n: 5 },
      ]
      expect([...rows].sort(e.sorter({ g: 1, n: -1 })).map((d) => d._id)).toEqual(['3', '1', '2'])
    })

    it('modifies with $set/$unset/$inc/$push/$pull/$addToSet without touching the input', () => {
      const src = { _id: 'a', n: 1, tags: ['x'] }
      const out = e.modify(src, { $set: { 'm.k': 1 }, $inc: { n: 2 }, $push: { tags: 'y' } })
      expect(out).toEqual({ _id: 'a', n: 3, tags: ['x', 'y'], m: { k: 1 } })
      expect(src).toEqual({ _id: 'a', n: 1, tags: ['x'] })
      const out2 = e.modify(out, { $unset: { m: '' }, $pull: { tags: 'x' }, $addToSet: { tags: 'y' } })
      expect(out2).toEqual({ _id: 'a', n: 3, tags: ['y'] })
    })

    it('projects inclusion and exclusion, always keeping _id', () => {
      expect(e.projector({ n: 1 })(docs[0])).toEqual({ _id: 'a', n: 1 })
      expect(e.projector({ tags: 0, at: 0, nested: 0 })(docs[0])).toEqual({ _id: 'a', n: 1 })
    })
  })
}
