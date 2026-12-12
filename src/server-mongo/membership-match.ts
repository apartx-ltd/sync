import type { Document, Filter } from 'mongodb'

/** A filter reads a field the removal log does not keep; `field` is the root of its path. */
export class MembershipFieldError extends Error {
  constructor(readonly field: string) {
    super(`filter reads ${field}, which is not among the logged fields`)
  }
}

/**
 * `filter` rewritten onto the values a removal event keeps under `fields`: every field path gets the prefix
 * `fields.`, through `$and` / `$or` / `$nor`. Throws `MembershipFieldError` when the root of a path (up to the
 * first dot) is not in `allowed`. `null` when the tree holds another top-level operator (`$expr`, `$where`,
 * `$text`, ...) or a condition on `_id`: such a filter cannot be rewritten and the log is read unnarrowed.
 * `roots` are the root field names the match reads, each once. An empty filter gives `{}` and no roots.
 */
export function membershipMatch(filter: Filter<Document>, allowed: string[]): { match: Filter<Document>; roots: string[] } | null {
  let rewritable = true
  const roots = new Set<string>()
  const walk = (f: Document): Document => {
    const out: Document = {}
    for (const [key, value] of Object.entries(f)) {
      if (key === '$and' || key === '$or' || key === '$nor') {
        if (!Array.isArray(value)) rewritable = false
        else out[key] = value.map((part) => walk(part as Document))
        continue
      }
      if (key.startsWith('$') || key === '_id' || key.startsWith('_id.')) {
        rewritable = false
        continue
      }
      const root = key.split('.')[0]
      if (!allowed.includes(root)) throw new MembershipFieldError(root)
      roots.add(root)
      out[`fields.${key}`] = value
    }
    return out
  }
  const match = walk(filter)
  return rewritable ? { match, roots: [...roots] } : null
}
