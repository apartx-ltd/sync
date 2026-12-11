import Dexie from 'dexie'
import type { IndexSpec } from '../define'
import { dexieIndex } from '../db'
import type { Selector, SortSpec } from './engine'

export type KeyRange =
  | { type: 'equals'; value: unknown }
  | { type: 'anyOf'; values: unknown[] }
  | { type: 'range'; lower?: unknown; lowerOpen?: boolean; upper?: unknown; upperOpen?: boolean }

export type Plan = { index: string | null; keyRange: KeyRange | null; sortCovered: boolean; reverse: boolean }

type Bound = { value: unknown; open: boolean }
type Condition = {
  eq?: { value: unknown }
  in?: unknown[]
  lower?: Bound
  upper?: Bound
}

const PRIMARY_KEY = ':id'
const NO_PLAN: Plan = { index: null, keyRange: null, sortCovered: false, reverse: false }

/** Strings, finite numbers and valid dates are the values an IndexedDB index can hold and compare. */
export function isIndexable(value: unknown): boolean {
  if (typeof value === 'string') return true
  if (typeof value === 'number') return Number.isFinite(value)
  return value instanceof Date && !Number.isNaN(value.getTime())
}

function kindOf(value: unknown): string {
  return value instanceof Date ? 'date' : typeof value
}

function isOperatorObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false
  if (Object.getPrototypeOf(value) !== Object.prototype) return false
  const keys = Object.keys(value)
  return keys.length > 0 && keys.every((k) => k.startsWith('$'))
}

function conditionOf(raw: unknown): Condition | null {
  if (!isOperatorObject(raw)) return isIndexable(raw) ? { eq: { value: raw } } : null
  const condition: Condition = {}
  if ('$eq' in raw && isIndexable(raw.$eq)) condition.eq = { value: raw.$eq }
  if (Array.isArray(raw.$in) && raw.$in.every(isIndexable)) condition.in = raw.$in
  for (const [op, open, side] of [
    ['$gt', true, 'lower'],
    ['$gte', false, 'lower'],
    ['$lt', true, 'upper'],
    ['$lte', false, 'upper'],
  ] as const) {
    if (op in raw && isIndexable(raw[op]) && !condition[side]) condition[side] = { value: raw[op], open }
  }
  // A range across value types is meaningless in IndexedDB; keep the lower bound only.
  if (condition.lower && condition.upper && kindOf(condition.lower.value) !== kindOf(condition.upper.value)) {
    delete condition.upper
  }
  return condition.eq || condition.in || condition.lower || condition.upper ? condition : null
}

/** Top-level fields and `$and` members; everything else (`$or`, `$nor`, nested) is not index-accelerated. */
function collect(selector: Selector, into: Map<string, Condition>): void {
  for (const [key, raw] of Object.entries(selector)) {
    if (key === '$and' && Array.isArray(raw)) {
      for (const part of raw) {
        if (typeof part === 'object' && part !== null) collect(part as Selector, into)
      }
      continue
    }
    if (key.startsWith('$')) continue
    const next = conditionOf(raw)
    if (!next) continue
    const previous = into.get(key)
    into.set(key, previous ? { ...next, ...previous } : next)
  }
}

type Candidate = { name: string; score: number; keyRange: KeyRange; rangeField: string | null }

function single(name: string, field: string, condition: Condition | undefined): Candidate | null {
  if (!condition) return null
  if (condition.eq) {
    return { name, score: 2, keyRange: { type: 'equals', value: condition.eq.value }, rangeField: null }
  }
  if (condition.in) return { name, score: 2, keyRange: { type: 'anyOf', values: condition.in }, rangeField: null }
  if (!condition.lower && !condition.upper) return null
  return { name, score: 1, keyRange: rangeOf(condition, []), rangeField: field }
}

function rangeOf(condition: Condition, prefix: unknown[]): KeyRange {
  const compound = prefix.length > 0
  const range: KeyRange = { type: 'range' }
  if (condition.lower) {
    range.lower = compound ? [...prefix, condition.lower.value] : condition.lower.value
    range.lowerOpen = condition.lower.open
  } else if (compound) {
    range.lower = [...prefix, Dexie.minKey]
    range.lowerOpen = false
  }
  if (condition.upper) {
    range.upper = compound ? [...prefix, condition.upper.value] : condition.upper.value
    range.upperOpen = condition.upper.open
  } else if (compound) {
    range.upper = [...prefix, Dexie.maxKey]
    range.upperOpen = false
  }
  return range
}

/**
 * A compound index is eligible only when every field has a usable condition: IndexedDB leaves a
 * document out of a compound index when any of its fields is missing, so prefix-only use would
 * silently drop documents.
 */
function compound(spec: IndexSpec, conditions: Map<string, Condition>): Candidate | null {
  const fields = Object.keys(spec)
  const prefix: unknown[] = []
  for (const field of fields.slice(0, -1)) {
    const eq = conditions.get(field)?.eq
    if (!eq) return null
    prefix.push(eq.value)
  }
  const lastField = fields[fields.length - 1]
  const last = conditions.get(lastField)
  if (!last) return null
  const name = dexieIndex(spec)
  const score = 2 * prefix.length
  if (last.eq) {
    return { name, score: score + 2, keyRange: { type: 'equals', value: [...prefix, last.eq.value] }, rangeField: null }
  }
  if (!last.lower && !last.upper) return null
  return { name, score: score + 1, keyRange: rangeOf(last, prefix), rangeField: lastField }
}

export function plan(selector: Selector, sort: SortSpec | undefined, indexes: IndexSpec[]): Plan {
  const conditions = new Map<string, Condition>()
  collect(selector, conditions)

  const candidates: Candidate[] = []
  const primary = single(PRIMARY_KEY, '_id', conditions.get('_id'))
  if (primary) candidates.push(primary)
  for (const spec of indexes) {
    const fields = Object.keys(spec)
    const candidate =
      fields.length === 1 ? single(dexieIndex(spec), fields[0], conditions.get(fields[0])) : compound(spec, conditions)
    if (candidate) candidates.push(candidate)
  }

  let best: Candidate | null = null
  for (const candidate of candidates) if (!best || candidate.score > best.score) best = candidate
  if (!best) return NO_PLAN

  const sortFields = Object.keys(sort ?? {})
  const sortCovered = sortFields.length === 1 && best.rangeField === sortFields[0]
  return {
    index: best.name,
    keyRange: best.keyRange,
    sortCovered,
    reverse: sortCovered && sort?.[sortFields[0]] === -1,
  }
}
