/** The doc field holding the doc's tags. */
export const TAGS = '_tags'
/** The doc field holding the version of the tag rules the doc's tags were computed under. */
export const TAGS_VERSION = '_tv'
/** A doc whose tags are being recomputed: no user holds it, so the doc is hidden meanwhile. */
export const RETAG = '~retag'

const MAX_TAG_LENGTH = 512

export interface AccessRule<Ctx> {
  field: string
  values(ctx: Ctx): string[] | Promise<string[]>
}

export interface TagFunction<Ctx> {
  of(doc: Record<string, unknown>): string[]
  fields: string[]
  values(ctx: Ctx): string[] | Promise<string[]>
}

export interface TagRules<Ctx> {
  readonly version: number
  /** Every top-level field the doc's tags depend on: each rule's field, then `tags.fields`; unique. */
  readonly fields: string[]
  /** The doc's tags, sorted, unique. Throws `TagError` on a value a rule cannot read. */
  docTags(doc: Record<string, unknown>): string[]
  /** The caller's tags, sorted, unique; computed once per `memo` (one per server request). */
  userTags(ctx: Ctx, memo?: object): Promise<string[]>
}

export class TagError extends Error {}

const checkField = (field: unknown, where: string): void => {
  if (typeof field !== 'string' || field === '' || field.includes('.') || field.startsWith('$') || field === TAGS || field === TAGS_VERSION) {
    throw new Error(`tagRules: ${where} field ${JSON.stringify(field)} is not allowed`)
  }
}

const scalarTag = (field: string, value: unknown, id: unknown): string => {
  if (typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value))) return `${field}:${String(value)}`
  throw new TagError(`doc ${String(id)}: field "${field}" holds a value that cannot make a tag`)
}

const sortedUnique = (tags: Iterable<string>): string[] => [...new Set(tags)].sort()

export function tagRules<Ctx>(o: { access?: AccessRule<Ctx>[]; tags?: TagFunction<Ctx>; version?: number }): TagRules<Ctx> {
  const access = o.access ?? []
  const fn = o.tags
  if (access.length === 0 && !fn) throw new Error('tagRules: needs `access` rules or `tags`')
  const version = o.version ?? 1
  if (!Number.isInteger(version) || version < 1) throw new Error(`tagRules: version must be an integer >= 1, got ${String(version)}`)
  for (const rule of access) checkField(rule.field, 'access rule')
  for (const field of fn?.fields ?? []) checkField(field, 'tags.fields')
  const fields = [...new Set([...access.map((r) => r.field), ...(fn?.fields ?? [])])]
  const memos = new WeakMap<object, Promise<string[]>>()

  const compute = async (ctx: Ctx): Promise<string[]> => {
    const lists = await Promise.all([...access.map((r) => r.values(ctx)), ...(fn ? [fn.values(ctx)] : [])])
    return sortedUnique(lists.flat())
  }

  return {
    version,
    fields,
    docTags(doc) {
      const id = doc._id
      const tags: string[] = []
      for (const { field } of access) {
        const value = doc[field]
        if (value === null || value === undefined) continue
        if (Array.isArray(value)) for (const el of value) tags.push(scalarTag(field, el, id))
        else tags.push(scalarTag(field, value, id))
      }
      if (fn) {
        const own: unknown = fn.of(doc)
        if (!Array.isArray(own)) throw new TagError(`doc ${String(id)}: tags.of must return an array`)
        for (const tag of own) {
          if (typeof tag !== 'string' || tag === '' || tag.startsWith('~') || tag.length > MAX_TAG_LENGTH) {
            throw new TagError(`doc ${String(id)}: tags.of returned an invalid tag ${JSON.stringify(tag)}`)
          }
          tags.push(tag)
        }
      }
      return sortedUnique(tags)
    },
    userTags(ctx, memo) {
      if (!memo) return compute(ctx)
      let cached = memos.get(memo)
      if (!cached) {
        cached = compute(ctx)
        memos.set(memo, cached)
      }
      return cached
    },
  }
}
