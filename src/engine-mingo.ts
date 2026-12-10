import { Query } from 'mingo'
import { update } from 'mingo/updater'
import type { Doc } from './protocol'
import type { QueryEngine, Selector, SortSpec, FieldsSpec } from './query/engine'

type Cloner = <T>(value: T) => T
type Updater = (obj: Record<string, unknown>, expr: never) => unknown

function getPath(doc: unknown, path: string[]): unknown {
  let cur: unknown = doc
  for (const key of path) {
    if (cur === null || typeof cur !== 'object') return undefined
    cur = (cur as Record<string, unknown>)[key]
  }
  return cur
}

// undefined/null < numbers < strings < booleans < dates < everything else
function rank(v: unknown): number {
  if (v === undefined || v === null) return 0
  if (typeof v === 'number') return 1
  if (typeof v === 'string') return 2
  if (typeof v === 'boolean') return 3
  if (v instanceof Date) return 4
  return 5
}

function compareValues(a: unknown, b: unknown): number {
  const ra = rank(a)
  const rb = rank(b)
  if (ra !== rb) return ra - rb
  if (ra === 0 || ra === 5) return 0
  const x = a instanceof Date ? a.getTime() : (a as number | string | boolean)
  const y = b instanceof Date ? b.getTime() : (b as number | string | boolean)
  if (x < y) return -1
  return x > y ? 1 : 0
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
          const c = compareValues(getPath(a, path), getPath(b, path))
          if (c !== 0) return c * dir
        }
        return 0
      }
    },

    modify<T extends Doc>(doc: T, modifier: Record<string, unknown>): T {
      const out = clone(doc)
      // mingo accepts a single operator per call
      for (const [op, args] of Object.entries(modifier)) apply(out, { [op]: args } as never)
      return out
    },

    projector(fields: FieldsSpec) {
      const entries = Object.entries(fields).filter(([k]) => k !== '_id')
      const inclusive = entries.some(([, v]) => v === 1)
      if (inclusive) {
        const keep = entries.filter(([, v]) => v === 1).map(([k]) => k)
        return (doc: Doc) => {
          const out: Doc = { _id: doc._id }
          for (const k of keep) if (k in doc) out[k] = doc[k]
          return out
        }
      }
      const drop = entries.map(([k]) => k)
      return (doc: Doc) => {
        const out: Doc = { ...doc }
        for (const k of drop) delete out[k]
        return out
      }
    },
  }
}
