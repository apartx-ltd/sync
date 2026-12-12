import { describe, expect, it } from 'vitest'
import type { Document } from 'mongodb'
import { membershipMatch } from '../src/server-mongo/membership-match'

describe('membershipMatch', () => {
  it('prefixes field paths with fields.', () => {
    expect(membershipMatch({ day: { $gte: 'a', $lt: 'b' } }, ['owner', 'day'])).toEqual({
      match: { 'fields.day': { $gte: 'a', $lt: 'b' } },
      roots: ['day'],
    })
  })

  it('recurses into $and, $or and $nor, dotted paths keep their tail; roots are read once each', () => {
    expect(membershipMatch({ $or: [{ day: 'a' }, { $and: [{ 'place.city': 'x' }, { $nor: [{ day: 'b' }] }] }] }, ['day', 'place']))
      .toEqual({
        match: { $or: [{ 'fields.day': 'a' }, { $and: [{ 'fields.place.city': 'x' }, { $nor: [{ 'fields.day': 'b' }] }] }] },
        roots: ['day', 'place'],
      })
  })

  it('throws naming a field whose root is not allowed', () => {
    expect(() => membershipMatch({ kind: 'public' }, ['day'])).toThrow(/kind/)
    expect(() => membershipMatch({ $or: [{ day: 'a' }, { 'kind.x': 1 }] }, ['day'])).toThrow(/kind/)
  })

  it('gives null for an operator it cannot rewrite or an _id condition, anywhere in the tree', () => {
    expect(membershipMatch({ $expr: { $eq: ['$a', 1] } }, ['a'])).toBeNull()
    // a string _id, which the driver's default typing of `_id` (ObjectId) rejects
    const byId: Document = { _id: 'x' }
    expect(membershipMatch(byId, ['day'])).toBeNull()
    expect(membershipMatch({ $and: [{ day: 'a' }, { $or: [{ $where: 'true' }] }] }, ['day'])).toBeNull()
  })

  it('an empty filter gives an empty match and no roots', () => {
    expect(membershipMatch({}, [])).toEqual({ match: {}, roots: [] })
  })
})
