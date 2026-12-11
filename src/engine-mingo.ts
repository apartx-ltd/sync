import { Query } from 'mingo'
import { update } from 'mingo/updater'
import type { Doc } from './protocol'
import type { QueryEngine, Selector, SortSpec, FieldsSpec } from './query/engine'

type Cloner = <T>(value: T) => T
type Updater = (obj: Record<string, unknown>, expr: never) => unknown

type Obj = Record<string, unknown>

function isObj(v: unknown): v is Obj {
  return v !== null && typeof v === 'object' && !Array.isArray(v) && !(v instanceof Date)
}

/** Candidate sort values at a dotted path; arrays are traversed, array leaves are expanded. */
function sortCandidates(value: unknown, path: string[]): unknown[] {
  if (path.length === 0) {
    if (Array.isArray(value)) return value.length === 0 ? [undefined] : value
    return [value]
  }
  if (Array.isArray(value)) return value.flatMap((el) => (isObj(el) ? sortCandidates(el, path) : []))
  if (!isObj(value)) return [undefined]
  return sortCandidates(value[path[0]], path.slice(1))
}

// Mongo order: undefined/null < numbers < strings < objects < arrays < booleans < dates
function rank(v: unknown): number {
  if (v === undefined || v === null) return 0
  if (typeof v === 'number') return 1
  if (typeof v === 'string') return 2
  if (Array.isArray(v)) return 4
  if (v instanceof Date) return 6
  if (typeof v === 'boolean') return 5
  return 3
}

function compareValues(a: unknown, b: unknown): number {
  const ra = rank(a)
  const rb = rank(b)
  if (ra !== rb) return ra - rb
  if (ra === 1 || ra === 2 || ra === 5) {
    const x = a as number | string | boolean
    const y = b as number | string | boolean
    if (x < y) return -1
    return x > y ? 1 : 0
  }
  if (ra === 6) return (a as Date).getTime() - (b as Date).getTime()
  return 0
}

function extreme(values: unknown[], dir: 1 | -1): unknown {
  if (values.length === 0) return undefined
  return values.reduce((best, v) => (compareValues(v, best) * dir < 0 ? v : best))
}

type PathTree = Map<string, PathTree | true>

function buildTree(paths: string[]): PathTree {
  const root: PathTree = new Map()
  for (const path of paths) {
    const parts = path.split('.')
    let node = root
    parts.forEach((part, i) => {
      if (i === parts.length - 1) {
        node.set(part, true)
        return
      }
      const next = node.get(part)
      if (next instanceof Map) {
        node = next
        return
      }
      const created: PathTree = new Map()
      node.set(part, created)
      node = created
    })
  }
  return root
}

function includeTree(src: Obj, tree: PathTree): Obj {
  const out: Obj = {}
  for (const [key, sub] of tree) {
    if (!(key in src)) continue
    const v = src[key]
    if (sub === true) out[key] = v
    else if (Array.isArray(v)) out[key] = v.filter(isObj).map((el) => includeTree(el, sub))
    else if (isObj(v)) out[key] = includeTree(v, sub)
  }
  return out
}

function excludeTree(src: Obj, tree: PathTree): Obj {
  const out: Obj = { ...src }
  for (const [key, sub] of tree) {
    if (!(key in out)) continue
    if (sub === true) {
      delete out[key]
      continue
    }
    const v = out[key]
    if (Array.isArray(v)) out[key] = v.map((el) => (isObj(el) ? excludeTree(el, sub) : el))
    else if (isObj(v)) out[key] = excludeTree(v, sub)
  }
  return out
}

export function mingoEngine(): QueryEngine {
  const clone: Cloner = structuredClone
  const apply = update as unknown as Updater
  return {
    matcher(selector: Selector) {
      const query = new Query(selector)
      return (doc: Doc) => query.test(doc)
    },

    sorter(sort: SortSpec) {
      const keys = Object.entries(sort).map(([k, dir]) => ({ path: k.split('.'), dir }))
      return (a: Doc, b: Doc) => {
        for (const { path, dir } of keys) {
          const c = compareValues(
            extreme(sortCandidates(a, path), dir),
            extreme(sortCandidates(b, path), dir),
          )
          if (c !== 0) return c * dir
        }
        return 0
      }
    },

    modify<T extends Doc>(doc: T, modifier: Record<string, unknown>): T {
      const out = clone(doc)
      const ops = clone(modifier)
      // mingo accepts a single operator per call
      for (const [op, args] of Object.entries(ops)) apply(out, { [op]: args } as never)
      return out
    },

    projector(fields: FieldsSpec) {
      const idSpec = fields._id
      const others = Object.entries(fields).filter(([k]) => k !== '_id')
      const included = others.filter(([, v]) => v === 1).map(([k]) => k)
      const excluded = others.filter(([, v]) => v !== 1).map(([k]) => k)
      if (included.length > 0 && excluded.length > 0) {
        throw new Error('projector: cannot mix inclusion and exclusion')
      }
      if (included.length > 0 || (others.length === 0 && idSpec === 1)) {
        const tree = buildTree(included)
        return (doc: Doc) => {
          const out = includeTree(doc, tree)
          if (idSpec === 0) return out as Doc
          return { _id: doc._id, ...out } as Doc
        }
      }
      const tree = buildTree(idSpec === 0 ? [...excluded, '_id'] : excluded)
      return (doc: Doc) => excludeTree(doc, tree) as Doc
    },
  }
}
