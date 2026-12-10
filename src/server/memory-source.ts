import { SyncError, type Change, type Doc } from '../protocol'
import type { Source } from './index'

/** One state of a doc: `doc` is null once removed. */
type State<T> = { version: number; doc: T | null }

/**
 * An in-memory source for tests and prototypes. Every write gets the next version number;
 * the checkpoint is the last version a stream has seen. Each doc keeps its history so that
 * `deleted` is sent to a stream only when the doc was visible there as of the caller's
 * checkpoint and is not visible now.
 */
export function memorySource<Ctx, T extends Doc>(o: {
  visible(ctx: Ctx, scope: string | null, doc: T): boolean
}): Source<Ctx> & {
  put(doc: T): void
  remove(id: string): void
  /** Drops a doc without a version bump or a deleted event (simulates a lost removal). */
  removeSilently(id: string): void
  ids(ctx: Ctx, req: { scope: string | null }): AsyncIterable<string>
} {
  let version = 0
  const history = new Map<string, State<T>[]>()

  function write(id: string, doc: T | null): void {
    const states = history.get(id) ?? []
    states.push({ version: ++version, doc })
    history.set(id, states)
  }

  function stateAt(states: State<T>[], at: number): State<T> | undefined {
    for (let i = states.length - 1; i >= 0; i--) if (states[i]!.version <= at) return states[i]
    return undefined
  }

  function changeFor(ctx: Ctx, scope: string | null, id: string, states: State<T>[], since: number): Change | null {
    const now = states.at(-1)!.doc
    if (now && o.visible(ctx, scope, now)) return { id, doc: structuredClone(now) }
    const before = stateAt(states, since)?.doc
    if (before && o.visible(ctx, scope, before)) return { id, deleted: true }
    return null
  }

  function toVersion(checkpoint: unknown): number {
    if (checkpoint === null || checkpoint === undefined) return 0
    if (typeof checkpoint === 'number' && Number.isInteger(checkpoint) && checkpoint >= 0) return checkpoint
    throw new SyncError('bad_request', 'invalid checkpoint')
  }

  return {
    async pull(ctx, { scope, checkpoint, limit }) {
      const since = toVersion(checkpoint)
      const pending = [...history]
        .map(([id, states]) => ({ id, states, version: states.at(-1)!.version }))
        .filter((e) => e.version > since)
        .sort((a, b) => a.version - b.version)
      const changes: Change[] = []
      let next = since
      for (const e of pending) {
        const change = changeFor(ctx, scope, e.id, e.states, since)
        if (change && changes.length >= limit) return { changes, checkpoint: next, hasMore: true }
        if (change) changes.push(change)
        next = e.version
      }
      return { changes, checkpoint: next, hasMore: false }
    },

    async *ids(ctx, { scope }) {
      for (const [id, states] of history) {
        const now = states.at(-1)!.doc
        if (now && o.visible(ctx, scope, now)) yield id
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
  }
}
