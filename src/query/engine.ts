import type { Doc } from '../protocol'

export type Selector = Record<string, unknown>
export type SortSpec = Record<string, 1 | -1>
export type FieldsSpec = Record<string, 0 | 1>

/** Pluggable query engine: Mongo-style selectors, sorting, update modifiers and projections. */
export interface QueryEngine {
  matcher(selector: Selector): (doc: Doc) => boolean
  sorter(sort: SortSpec): (a: Doc, b: Doc) => number
  /** Returns a new object; the input is never mutated. */
  modify<T extends Doc>(doc: T, modifier: Record<string, unknown>): T
  projector(fields: FieldsSpec): (doc: Doc) => Doc
}
