import { SyncRejected, type Change, type Doc } from '../protocol'
import type { Source, SourceWrite } from './index'

/** One state of a doc: `doc` is null once removed. */
type State<T> = { version: number; doc: T | null }

/**
 * An in-memory source for tests and prototypes. Every write gets the next version number;
 * the checkpoint is the last version a stream has seen. Each doc keeps its history so that
 * `deleted` is sent to a stream only when the doc is not visible there now but some state of
 * it was: the caller never learns an id it could not see, and a page boundary never drops a delete.
 */
export function memorySource<Ctx, T extends Doc>(o: {
  visible(ctx: Ctx, scope: string | null, doc: T): boolean
  /**
   * CRUD writes: whether the caller may write `doc` at all, i.e. sees it in some scope. Whether a doc is
   * visible in any scope cannot be computed from `visible`, so this is its own rule; the default is
   * `visible(ctx, null, doc)`. A doc the caller does not own is treated as missing by update and remove, a
   * conflict by insert of its id; an insert of a new doc it would not own, or an update after which it
   * would not own the doc, is forbidden.
   */
  owns?(ctx: Ctx, doc: T): boolean
  /** CRUD writes: whether `op` on `doc` (the new doc for insert, the current one otherwise) is allowed. Default: all. */
  allow?(ctx: Ctx, op: 'insert' | 'update' | 'remove', doc: T): boolean
  /** Applies an update modifier for CRUD updates, e.g. `(doc, m) => mingoEngine().modify(doc, m)`. Without it updates are rejected. */
  modify?(doc: T, modifier: Record<string, unknown>): T
}): Source<Ctx> & {
  write: SourceWrite<Ctx>
  put(doc: T): void
  remove(id: string): void
  /** Drops a doc without a version bump or a deleted event (simulates a lost removal). */
  removeSilently(id: string): void
  /** Each visible id with its `_n` (the version of its last write), as a pull delivers it. */
  ids(ctx: Ctx, req: { scope: string | null; memo?: object; checkpoint?: unknown }): AsyncIterable<{ id: string; n: number }>
} {
  let version = 0
  const history = new Map<string, State<T>[]>()

  function write(id: string, doc: T | null): void {
    const states = history.get(id) ?? []
    states.push({ version: ++version, doc })
    history.set(id, states)
  }

  const current = (id: string): T | null => history.get(id)?.at(-1)?.doc ?? null
  const owns = (ctx: Ctx, doc: T) => (o.owns ? o.owns(ctx, doc) : o.visible(ctx, null, doc))
  const allow = (ctx: Ctx, op: 'insert' | 'update' | 'remove', doc: T) => (o.allow ? o.allow(ctx, op, doc) : true)
  const forbidden = (op: string) => new SyncRejected({ code: 'forbidden', message: `${op} not allowed` })

  function changeFor(ctx: Ctx, scope: string | null, id: string, states: State<T>[]): Change | null {
    const now = states.at(-1)!.doc
    if (now && o.visible(ctx, scope, now)) return { id, doc: { ...structuredClone(now), _n: states.at(-1)!.version } }
    const seen = states.some((s) => s.doc !== null && o.visible(ctx, scope, s.doc))
    if (seen) return { id, deleted: true }
    return null
  }

  /** The version a checkpoint stands for, or null when it is not one of ours. */
  function toVersion(checkpoint: unknown): number | null {
    if (checkpoint === null || checkpoint === undefined) return 0
    if (typeof checkpoint === 'number' && Number.isInteger(checkpoint) && checkpoint >= 0) return checkpoint
    return null
  }

  return {
    async pull(ctx, { scope, checkpoint, limit }) {
      const since = toVersion(checkpoint)
      // A checkpoint we cannot read restarts the stream instead of failing it forever.
      if (since === null) return { changes: [], checkpoint: null, hasMore: true, reset: true }
      const pending = [...history]
        .map(([id, states]) => ({ id, states, version: states.at(-1)!.version }))
        .filter((e) => e.version > since)
        .sort((a, b) => a.version - b.version)
      const changes: Change[] = []
      let next = since
      for (const e of pending) {
        const change = changeFor(ctx, scope, e.id, e.states)
        if (change && changes.length >= limit) return { changes, checkpoint: next, hasMore: true }
        if (change) changes.push(change)
        next = e.version
      }
      return { changes, checkpoint: next, hasMore: false }
    },

    async *ids(ctx, { scope }) {
      for (const [id, states] of history) {
        const last = states.at(-1)!
        if (last.doc && o.visible(ctx, scope, last.doc)) yield { id, n: last.version }
      }
    },

    put(doc) {
      write(doc._id, structuredClone(doc))
    },

    remove(id) {
      if (!history.get(id)?.at(-1)?.doc) return
      write(id, null)
    },

    removeSilently(id) {
      history.delete(id)
    },

    write: {
      protectedFields: [],

      async insert(ctx, doc, w) {
        const existing = current(doc._id)
        if (existing) {
          if (owns(ctx, existing)) return
          throw new SyncRejected({ code: 'conflict', message: `id already exists: ${doc._id}` })
        }
        if (!owns(ctx, doc as T) || !allow(ctx, 'insert', doc as T)) throw forbidden('insert')
        write(doc._id, structuredClone(doc) as T)
        w?.signal?.()
      },

      async update(ctx, id, modifier, w) {
        const existing = current(id)
        if (!existing || !owns(ctx, existing)) return
        if (!allow(ctx, 'update', existing)) throw forbidden('update')
        if (!o.modify) throw new SyncRejected({ code: 'not_available', message: 'this source has no modify for updates' })
        const next = o.modify(structuredClone(existing), modifier)
        // An update may not hand the doc to someone else.
        if (next._id !== id || !owns(ctx, next)) throw forbidden('update')
        write(id, structuredClone(next))
        w?.signal?.()
      },

      async remove(ctx, id, w) {
        const existing = current(id)
        if (!existing || !owns(ctx, existing)) return
        if (!allow(ctx, 'remove', existing)) throw forbidden('remove')
        write(id, null)
        w?.signal?.()
      },
    },
  }
}
