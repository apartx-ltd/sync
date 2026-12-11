import { checkModifier, isPlainObject } from '../crud'
import { SyncRejected } from '../protocol'
import type { Source } from './index'

type Handler<Ctx> = (ctx: Ctx, args: unknown) => Promise<void>

const badRequest = (message: string) => new SyncRejected({ code: 'bad_request', message })

const idOf = (args: unknown): string => {
  if (!isPlainObject(args) || typeof args.id !== 'string' || args.id === '') throw badRequest('id must be a non-empty string')
  return args.id
}

/**
 * The built-in CRUD mutations `<collection>/insert|update|remove` of every source with `write`. Arguments
 * come from an untrusted client: anything malformed is rejected for good as `bad_request`, a modifier naming
 * something it may not as `forbidden_field`, before the source is called.
 */
export function crudHandlers<Ctx>(
  sources: Record<string, Source<Ctx>>,
  changed: (collection: string, keys?: string[]) => void,
): Record<string, Handler<Ctx>> {
  const handlers: Record<string, Handler<Ctx>> = {}
  for (const [collection, source] of Object.entries(sources)) {
    const write = source.write
    if (!write) continue
    const o = { signal: (keys?: string[]) => changed(collection, keys) }

    handlers[`${collection}/insert`] = async (ctx, args) => {
      const doc = isPlainObject(args) ? args.doc : undefined
      if (!isPlainObject(doc) || typeof doc._id !== 'string' || doc._id === '') {
        throw badRequest('doc must be an object with a non-empty string _id')
      }
      const field = Object.keys(doc).find((k) => k.startsWith('$'))
      if (field) throw new SyncRejected({ code: 'forbidden_field', message: `field not allowed: ${field}` })
      await write.insert(ctx, doc as { _id: string }, o)
    }

    handlers[`${collection}/update`] = async (ctx, args) => {
      const id = idOf(args)
      const modifier = (args as { modifier?: unknown }).modifier
      const problem = checkModifier(modifier, write.protectedFields)
      if (problem?.malformed) throw badRequest(problem.message)
      if (problem) throw new SyncRejected({ code: 'forbidden_field', message: problem.message })
      await write.update(ctx, id, modifier as Record<string, unknown>, o)
    }

    handlers[`${collection}/remove`] = async (ctx, args) => {
      await write.remove(ctx, idOf(args), o)
    }
  }
  return handlers
}
