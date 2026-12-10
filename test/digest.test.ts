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
})
