import type { BucketDigest, DigestId } from './protocol'

const utf8 = new TextEncoder()

/** 32-bit FNV-1a over the UTF-8 bytes of `text`. */
function fnv1a32(text: string): number {
  let h = 0x811c9dc5
  for (const byte of utf8.encode(text)) {
    h ^= byte
    h = Math.imul(h, 0x01000193)
  }
  return h >>> 0
}

const hex8 = (n: number) => (n >>> 0).toString(16).padStart(8, '0')
const hex2 = (n: number) => (n & 0xff).toString(16).padStart(2, '0')

/** The bucket an id belongs to: the low byte of its hash as 2 hex chars (256 buckets). */
export function bucketOf(id: string): string {
  return hex2(fnv1a32(id))
}

type Acc = { count: number; h1: number; h2: number }

const toDigest = (a: Acc): BucketDigest => ({ count: a.count, hash: hex8(a.h1) + hex8(a.h2) })

/** The id of a digest item. */
export const idOf = (item: DigestId): string => (typeof item === 'string' ? item : item.id)

/**
 * Order-independent digest of a set of ids: per bucket and in total, the count and
 * the XOR of two independent 32-bit hashes. Shared by client and server. An item with a change number
 * hashes `id + '\u0000' + n`, so a doc held at another number counts as a difference; the bucket is
 * always that of the id, and a plain id hashes as it always did.
 */
export function digestIds(ids: Iterable<DigestId>): { total: BucketDigest; buckets: Record<string, BucketDigest> } {
  const total: Acc = { count: 0, h1: 0, h2: 0 }
  const acc = new Map<string, Acc>()
  for (const item of ids) {
    const id = idOf(item)
    const text = typeof item === 'string' ? id : `${id}\u0000${item.n}`
    const h1 = fnv1a32(text)
    const h2 = fnv1a32('\u0001' + text)
    const key = bucketOf(id)
    let b = acc.get(key)
    if (!b) {
      b = { count: 0, h1: 0, h2: 0 }
      acc.set(key, b)
    }
    for (const a of [b, total]) {
      a.count++
      a.h1 ^= h1
      a.h2 ^= h2
    }
  }
  const buckets: Record<string, BucketDigest> = {}
  for (const [key, a] of [...acc].sort(([x], [y]) => (x < y ? -1 : 1))) buckets[key] = toDigest(a)
  return { total: toDigest(total), buckets }
}
