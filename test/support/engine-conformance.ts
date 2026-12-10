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

    it('sorts by dotted paths, through arrays of subdocuments', () => {
      const rows = [
        { _id: '1', o: { n: 3 } },
        { _id: '2', o: { n: 1 } },
        { _id: '3', o: [{ n: 5 }, { n: 0 }] },
        { _id: '4' },
      ]
      expect([...rows].sort(e.sorter({ 'o.n': 1 })).map((d) => d._id)).toEqual(['4', '3', '2', '1'])
      expect([...rows].sort(e.sorter({ 'o.n': -1 })).map((d) => d._id)).toEqual(['3', '1', '2', '4'])
    })

    it('sorts an array field by its min element ascending and max descending', () => {
      const rows = [
        { _id: 'a', v: [5, 1] },
        { _id: 'b', v: [3, 2] },
      ]
      expect([...rows].sort(e.sorter({ v: 1 })).map((d) => d._id)).toEqual(['a', 'b'])
      expect([...rows].sort(e.sorter({ v: -1 })).map((d) => d._id)).toEqual(['a', 'b'])
      const rows2 = [
        { _id: 'a', v: [5, 1] },
        { _id: 'b', v: [4, 2] },
      ]
      expect([...rows2].sort(e.sorter({ v: -1 })).map((d) => d._id)).toEqual(['a', 'b'])
      expect([...rows2].sort(e.sorter({ v: 1 })).map((d) => d._id)).toEqual(['a', 'b'])
    })

    it('sorts mixed types in Mongo order', () => {
      const rows = [
        { _id: 'date', v: new Date(5) },
        { _id: 'bool', v: true },
        { _id: 'str', v: 'a' },
        { _id: 'num', v: 7 },
        { _id: 'obj', v: { k: 1 } },
        { _id: 'arr', v: [[1]] },
        { _id: 'none' },
      ]
      const asc = [...rows].sort(e.sorter({ v: 1 })).map((d) => d._id)
      expect(asc[0]).toBe('none')
      expect(asc.slice(1)).toEqual(['num', 'str', 'obj', 'arr', 'bool', 'date'])
      const desc = [...rows].sort(e.sorter({ v: -1 })).map((d) => d._id)
      expect(desc.slice(0, 6)).toEqual(['date', 'bool', 'arr', 'obj', 'str', 'num'])
      expect(desc[6]).toBe('none')
    })

    it('projects _id explicitly', () => {
      expect(e.projector({ _id: 1 })(docs[0])).toEqual({ _id: 'a' })
      expect(e.projector({ _id: 0, n: 1 })(docs[0])).toEqual({ n: 1 })
      expect(e.projector({ _id: 0 })(docs[1])).toEqual({ n: 2, tags: ['x', 'y'], at: new Date(20) })
    })

    it('projects nested paths for inclusion and exclusion without touching the source', () => {
      const src = { _id: 'a', n: 1, nested: { k: 'v', z: 2 }, list: [{ a: 1, b: 2 }, { a: 3, b: 4 }] }
      const copy = structuredClone(src)
      expect(e.projector({ 'nested.k': 1 })(src)).toEqual({ _id: 'a', nested: { k: 'v' } })
      expect(e.projector({ 'list.a': 1 })(src)).toEqual({ _id: 'a', list: [{ a: 1 }, { a: 3 }] })
      expect(e.projector({ 'nested.k': 0 })(src)).toEqual({
        _id: 'a', n: 1, nested: { z: 2 }, list: src.list,
      })
      expect(e.projector({ 'list.b': 0 })(src)).toEqual({
        _id: 'a', n: 1, nested: { k: 'v', z: 2 }, list: [{ a: 1 }, { a: 3 }],
      })
      expect(src).toEqual(copy)
    })

    it('throws when inclusion and exclusion are mixed', () => {
      expect(() => e.projector({ n: 1, tags: 0 })).toThrow()
    })

    it('modifies with $push $each, $inc on a missing field, $set of an object', () => {
      const out = e.modify({ _id: 'a', tags: ['x'] }, { $push: { tags: { $each: ['y', 'z'] } }, $inc: { cnt: 2 } })
      expect(out).toEqual({ _id: 'a', tags: ['x', 'y', 'z'], cnt: 2 })
      expect(e.modify({ _id: 'a' }, { $set: { o: { a: { b: 1 } } } })).toEqual({ _id: 'a', o: { a: { b: 1 } } })
    })

    it('does not mutate or alias the modifier', () => {
      const modifier = { $set: { o: { a: { b: 1 } } }, $push: { list: { x: 1 } } }
      const out = e.modify({ _id: 'a', list: [] as unknown[] }, modifier) as any
      out.o.a.b = 99
      out.list[0].x = 99
      expect(modifier).toEqual({ $set: { o: { a: { b: 1 } } }, $push: { list: { x: 1 } } })
    })

    it('throws on an unknown modifier operator', () => {
      expect(() => e.modify({ _id: 'a' }, { $bogus: { n: 1 } })).toThrow()
    })
  })
}
