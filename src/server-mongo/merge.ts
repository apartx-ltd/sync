import { MongoServerError } from 'mongodb'

/**
 * How many access values one query holds. Past about 200 values in an `$in` MongoDB stops merging the
 * per-value index ranges and sorts in memory; a list longer than this is read chunk by chunk and merged here.
 */
export const ACCESS_CHUNK = 100

/**
 * A MongoDB server error. Matches by name too: under Meteor the driver errors come from Meteor's own copy
 * of `mongodb`, which is not the copy this library loaded, so `instanceof` alone silently fails.
 */
export function isServerError(e: unknown): e is MongoServerError {
  return e instanceof MongoServerError || (e instanceof Error && e.name === 'MongoServerError')
}

/** The server refused a hint naming no existing index (BadValue). */
export function missingHint(e: unknown): boolean {
  return isServerError(e) && e.code === 2 && /hint/i.test(e.message)
}

/**
 * Two string ids in MongoDB's order (simple collation: UTF-8 bytes). JavaScript's `<` compares UTF-16 code
 * units and disagrees past the BMP, e.g. U+E000 sorts after U+1F600 in JavaScript and before it in MongoDB.
 */
export function compareIds(a: string, b: string): number {
  return Buffer.compare(Buffer.from(a), Buffer.from(b))
}

/** `list` cut into consecutive parts of at most `size` items; an empty list gives no parts. */
export function chunks<T>(list: T[], size: number): T[][] {
  const out: T[][] = []
  for (let i = 0; i < list.length; i += size) out.push(list.slice(i, i + size))
  return out
}

/**
 * The first `limit` items of the common order of `pages`, each already sorted by `compare`.
 * When every page holds the first `limit` items of its own part, these are the first `limit` of the union.
 */
export function mergeSorted<T>(pages: T[][], compare: (a: T, b: T) => number, limit: number): T[] {
  if (pages.length === 1) return pages[0].slice(0, limit)
  const at = pages.map(() => 0)
  const out: T[] = []
  while (out.length < limit) {
    let best = -1
    for (let p = 0; p < pages.length; p++) {
      if (at[p] >= pages[p].length) continue
      if (best < 0 || compare(pages[p][at[p]], pages[best][at[best]]) < 0) best = p
    }
    if (best < 0) break
    out.push(pages[best][at[best]++])
  }
  return out
}
