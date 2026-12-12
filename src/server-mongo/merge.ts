/**
 * How many access values one query holds. Past about 200 values in an `$in` MongoDB stops merging the
 * per-value index ranges and sorts in memory; a list longer than this is read chunk by chunk and merged here.
 */
export const ACCESS_CHUNK = 100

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
