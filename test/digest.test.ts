import { describe, it, expect } from 'vitest'
import { bucketOf, digestIds } from '../src/digest'

const ids = Array.from({ length: 300 }, (_, i) => `id-${i}`)

describe('digestIds', () => {
  it('does not depend on order', () => {
    expect(digestIds([...ids].reverse())).toEqual(digestIds(ids))
  })

  it('changes when one id is replaced', () => {
    const other = [...ids.slice(0, -1), 'id-other']
    expect(digestIds(other).total.hash).not.toBe(digestIds(ids).total.hash)
    expect(digestIds(other).total.count).toBe(ids.length)
  })

  it('bucket counts add up to the number of ids', () => {
    const { total, buckets } = digestIds(ids)
    expect(total.count).toBe(ids.length)
    expect(Object.values(buckets).reduce((s, b) => s + b.count, 0)).toBe(ids.length)
    expect(total.hash).toMatch(/^[0-9a-f]{16}$/)
    for (const [k, b] of Object.entries(buckets)) {
      expect(k).toMatch(/^[0-9a-f]{2}$/)
      expect(b.hash).toMatch(/^[0-9a-f]{16}$/)
    }
  })

  it('bucketOf(id) is the key of the bucket the id landed in', () => {
    for (const id of ids) {
      const key = bucketOf(id)
      const without = digestIds(ids.filter((x) => x !== id)).buckets
      const withIt = digestIds(ids).buckets
      expect(withIt[key]!.count).toBe((without[key]?.count ?? 0) + 1)
    }
  })

  it('an empty set has a zero total', () => {
    expect(digestIds([])).toEqual({ total: { count: 0, hash: '0000000000000000' }, buckets: {} })
  })

  it('digests of a source without numbers are unchanged', () => {
    // The values of 0.8, before ids could carry a change number.
    expect(digestIds(['a', 'b', 'c'])).toEqual({
      total: { count: 3, hash: 'e50c289b4f74b880' },
      buckets: {
        '2c': { count: 1, hash: 'e40c292c4c74b617' },
        '52': { count: 1, hash: 'e60c2c524e74b93d' },
        e5: { count: 1, hash: 'e70c2de54d74b7aa' },
      },
    })
    expect(digestIds(ids).total).toEqual({ count: 300, hash: '400341d02a0020ac' })
  })

  it('an id with a number hashes id and number, in the bucket of its id', () => {
    const numbered = digestIds([{ id: 'a', n: 5 }])
    const plain = digestIds(['a'])
    expect(Object.keys(numbered.buckets)).toEqual([bucketOf('a')])
    expect(numbered.total.count).toBe(1)
    expect(numbered.total.hash).not.toBe(plain.total.hash)
    expect(digestIds([{ id: 'a', n: 6 }]).total.hash).not.toBe(numbered.total.hash)
    expect(digestIds([{ id: 'a', n: 5 }, 'b'])).toEqual(digestIds(['b', { id: 'a', n: 5 }]))
    // The same item hashed the same way on both sides.
    expect(digestIds([{ id: 'a', n: 5 }])).toEqual(numbered)
  })
})
