import { describe, expect, it } from 'vitest'
import type { IndexSpec } from '../src/define'
import { isIndexable, plan } from '../src/query/planner'

const idx: IndexSpec[] = [{ roomId: 1 }, { projectId: 1, startDate: 1 }, { status: 1 }]
const d1 = new Date('2026-01-01')
const d2 = new Date('2026-02-01')

describe('plan', () => {
  it('equality on a single index', () =>
    expect(plan({ roomId: 'r1' }, undefined, idx)).toMatchObject({
      index: 'roomId',
      keyRange: { type: 'equals', value: 'r1' },
    }))

  it('prefers the compound index with prefix equality + range', () =>
    expect(plan({ projectId: 'p', startDate: { $gte: d1, $lt: d2 }, roomId: 'r' }, undefined, idx)).toMatchObject({
      index: '[projectId+startDate]',
      keyRange: { type: 'range', lower: ['p', d1], lowerOpen: false, upper: ['p', d2], upperOpen: true },
    }))

  it('$in on a single index', () =>
    expect(plan({ status: { $in: ['a', 'b'] } }, undefined, idx).keyRange).toEqual({
      type: 'anyOf',
      values: ['a', 'b'],
    }))

  it('primary key', () => expect(plan({ _id: 'x' }, undefined, idx).index).toBe(':id'))

  it('reads conditions inside $and', () =>
    expect(plan({ $and: [{ roomId: 'r' }] }, undefined, idx).index).toBe('roomId'))

  it('does not use an index for null, boolean, $ne, $exists, $or or regex', () => {
    for (const sel of [
      { roomId: null },
      { roomId: true },
      { roomId: { $ne: 'r' } },
      { roomId: { $exists: false } },
      { $or: [{ roomId: 'r' }] },
      { roomId: /r/ },
      { status: { $in: ['a', null] } },
    ])
      expect(plan(sel, undefined, idx).index).toBeNull()
  })

  it('covers the sort only when the same index is already ranged on that field', () => {
    expect(plan({ projectId: 'p', startDate: { $gte: d1 } }, { startDate: -1 }, idx)).toMatchObject({
      index: '[projectId+startDate]',
      sortCovered: true,
      reverse: true,
    })
    expect(plan({ projectId: 'p' }, { startDate: -1 }, idx)).toMatchObject({ index: null, sortCovered: false })
    expect(plan({}, { startDate: 1 }, idx)).toMatchObject({ index: null, sortCovered: false })
    expect(plan({ roomId: 'r' }, { startDate: 1 }, idx).sortCovered).toBe(false)
  })

  it('does not pick a compound index constrained only on its prefix', () =>
    expect(plan({ projectId: 'p' }, undefined, idx).index).toBeNull())

  it('uses equality on every field of a compound index', () =>
    expect(plan({ projectId: 'p', startDate: d1 }, undefined, idx)).toMatchObject({
      index: '[projectId+startDate]',
      keyRange: { type: 'equals', value: ['p', d1] },
    }))

  it('ranges on a single index, and the earlier-declared index wins a tie', () => {
    expect(plan({ status: { $gt: 'a' } }, { status: 1 }, idx)).toMatchObject({
      index: 'status',
      keyRange: { type: 'range', lower: 'a', lowerOpen: true },
      sortCovered: true,
      reverse: false,
    })
    expect(plan({ roomId: 'r', status: 's' }, undefined, idx).index).toBe('roomId')
  })
})

describe('isIndexable', () => {
  it('accepts strings, finite numbers and valid dates only', () => {
    for (const v of ['a', 1, new Date()]) expect(isIndexable(v)).toBe(true)
    for (const v of [null, undefined, true, {}, [], /r/, NaN, Infinity, new Date('x')]) expect(isIndexable(v)).toBe(false)
  })
})
