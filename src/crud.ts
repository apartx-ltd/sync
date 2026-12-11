import type { CollectionDef, MutationDef, MutationTx } from './define'
import type { Doc } from './protocol'

/** The built-in CRUD operations; each is the mutation `<collection>/<op>`. */
export const CRUD_OPS = ['insert', 'update', 'remove'] as const
export type CrudOp = (typeof CRUD_OPS)[number]

/** The update operators a CRUD update may use. */
const OPERATORS = new Set(['$set', '$unset', '$inc', '$push', '$pull', '$addToSet'])

export const isPlainObject = (v: unknown): v is Record<string, unknown> => {
  if (v === null || typeof v !== 'object' || Array.isArray(v)) return false
  const proto = Object.getPrototypeOf(v)
  return proto === Object.prototype || proto === null
}

/**
 * Why a CRUD update modifier is not allowed, or null when it is: only the operators `$set`, `$unset`, `$inc`,
 * `$push`, `$pull`, `$addToSet`, each with an object of field paths; no path segment empty or starting with
 * `$`; no path on `_id` or a `protectedFields` field (or inside one). `malformed` marks a modifier that is
 * not an object of objects at all, as opposed to one that names something forbidden.
 */
export function checkModifier(
  modifier: unknown,
  protectedFields: readonly string[],
): { malformed: boolean; message: string } | null {
  if (!isPlainObject(modifier) || Object.keys(modifier).length === 0) {
    return { malformed: true, message: 'modifier must be a non-empty object of update operators' }
  }
  const guarded = new Set(['_id', ...protectedFields])
  for (const [op, fields] of Object.entries(modifier)) {
    if (!OPERATORS.has(op)) return { malformed: false, message: `operator not allowed: ${op}` }
    if (!isPlainObject(fields)) return { malformed: true, message: `${op} must hold an object of fields` }
    for (const path of Object.keys(fields)) {
      const segments = path.split('.')
      if (segments.some((s) => s === '' || s.startsWith('$'))) return { malformed: false, message: `field not allowed: ${path}` }
      if (guarded.has(segments[0])) return { malformed: false, message: `field not allowed: ${path}` }
    }
  }
  return null
}

/** The value the local effect of a CRUD mutation resolves with: the `_id` of an insert, the count otherwise. */
type CrudApply = (tx: MutationTx, args: any) => Promise<unknown>

/** The CRUD mutations of every `writes: 'crud'` collection, by their wire name. Their `apply` returns a value. */
export function crudMutations(defs: CollectionDef[]): Record<string, MutationDef<any>> {
  const out: Record<string, MutationDef<any>> = {}
  for (const def of defs) {
    if (def.writes !== 'crud') continue
    const name = def.name
    const applies: Record<CrudOp, CrudApply> = {
      insert: (tx, args: { doc: Doc }) => tx[name].insertAsync(args.doc),
      update: (tx, args: { id: string; modifier: Record<string, unknown> }) => tx[name].updateAsync(args.id, args.modifier),
      remove: (tx, args: { id: string }) => tx[name].removeAsync(args.id),
    }
    for (const op of CRUD_OPS) {
      out[`${name}/${op}`] = { name: `${name}/${op}`, apply: applies[op] as MutationDef<any>['apply'] }
    }
  }
  return out
}
