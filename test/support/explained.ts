import type { Document } from 'mongodb'

/** What the finds of one page cost: finds run, docs and index keys examined, plan stages of each winning plan. */
export type PageStats = { finds: number; docs: number; keys: number; stages: string[] }

export const stagesOf = (plan: unknown, out: string[] = []): string[] => {
  if (Array.isArray(plan)) plan.forEach((p) => stagesOf(p, out))
  if (!plan || typeof plan !== 'object' || Array.isArray(plan)) return out
  const rec = plan as Record<string, unknown>
  if (typeof rec.stage === 'string') out.push(rec.stage)
  Object.values(rec).forEach((v) => stagesOf(v, out))
  return out
}

/** A collection whose every find is explained (executionStats) and counted into the current page. */
export function explained(collection: any) {
  const pages: PageStats[] = []
  let current: PageStats = { finds: 0, docs: 0, keys: 0, stages: [] }
  let finds = 0
  const proxy = new Proxy(collection, {
    get(c, key) {
      if (key !== 'find') return Reflect.get(c, key)
      return (filter: Document, opts?: Document) => {
        finds++
        const cursor = c.find(filter, opts)
        const toArray = cursor.toArray.bind(cursor)
        cursor.toArray = async () => {
          const ex = (await cursor.clone().explain('executionStats')) as Document
          current.finds++
          current.docs += ex.executionStats.totalDocsExamined
          current.keys += ex.executionStats.totalKeysExamined
          current.stages.push(...stagesOf(ex.queryPlanner.winningPlan))
          return toArray()
        }
        return cursor
      }
    },
  })
  return {
    proxy,
    pages,
    finds: () => finds,
    begin() {
      current = { finds: 0, docs: 0, keys: 0, stages: [] }
      pages.push(current)
    },
  }
}
