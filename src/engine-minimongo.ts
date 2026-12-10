import type { Doc } from './protocol'
import type { QueryEngine, Selector, SortSpec, FieldsSpec } from './query/engine'

/** The slice of Meteor's `Minimongo` / `LocalCollection` that the engine needs; pass the real ones in. */
export interface MinimongoLike {
  Minimongo: {
    Matcher: new (selector: object) => { documentMatches(doc: object): { result: boolean } }
    Sorter: new (sort: object) => { getComparator(): (a: object, b: object) => number }
  }
  LocalCollection: {
    _modify(doc: object, modifier: object): void
    _compileProjection(fields: object): (doc: object) => object
  }
}

export function minimongoEngine(deps: MinimongoLike): QueryEngine {
  const { Minimongo, LocalCollection } = deps
  return {
    matcher(selector: Selector) {
      const m = new Minimongo.Matcher(selector)
      return (doc: Doc) => m.documentMatches(doc).result
    },

    sorter(sort: SortSpec) {
      const cmp = new Minimongo.Sorter(sort).getComparator()
      return (a: Doc, b: Doc) => cmp(a, b)
    },

    modify<T extends Doc>(doc: T, modifier: Record<string, unknown>): T {
      const out = structuredClone(doc)
      LocalCollection._modify(out, structuredClone(modifier))
      return out
    },

    projector(fields: FieldsSpec) {
      const project = LocalCollection._compileProjection(fields)
      return (doc: Doc) => project(doc) as Doc
    },
  }
}
