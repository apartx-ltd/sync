import { SyncError, type Doc } from './protocol'
import type { Cursor, ReactivityHooks } from './query/collection'

export interface TrackerLike {
  active: boolean
  currentComputation: { onInvalidate(fn: () => void): void; onStop(fn: () => void): void; stopped: boolean } | null
  Dependency: new () => { depend(): boolean; changed(): void }
  afterFlush(fn: () => void): void
}

type Computation = NonNullable<TrackerLike['currentComputation']>

interface Entry {
  dependency: { depend(): boolean; changed(): void }
  handle: { stop(): void }
  /** Generation of the computation run that last asked for this query. */
  gen: number
  /** Generation the entry was created in. */
  createdGen: number
  docs: Doc[]
  /** Observe deliveries so far. */
  deliveries: number
  /** A snapshot was handed out before the first delivery, so the computation saw `[]`. */
  snapshotEmpty: boolean
  /** Docs an async read of the creating run resolved with, before the first delivery. */
  readDocs?: Doc[]
  /** Was asked for after its run's flush (a read after `await`): the flush sweep must not drop it. */
  late: boolean
  errored: boolean
  dead: boolean
}

interface State {
  entries: Map<string, Entry>
  /** Bumped on every invalidation: one generation per run. */
  gen: number
  /** The generation whose flush already ran, so the run's synchronous part is over. */
  flushed: number
  /** `onInvalidate` is registered for the current run. */
  watching: boolean
}

function same(a: unknown, b: unknown): boolean {
  if (a === b) return true
  if (a instanceof Date && b instanceof Date) return a.getTime() === b.getTime()
  if (Array.isArray(a) && Array.isArray(b)) return a.length === b.length && a.every((v, i) => same(v, b[i]))
  if (!isPlain(a) || !isPlain(b)) return false
  const keys = Object.keys(a)
  if (keys.length !== Object.keys(b).length) return false
  return keys.every((k) => Object.hasOwn(b, k) && same(a[k], b[k]))
}

function isPlain(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null) return false
  const proto = Object.getPrototypeOf(value)
  return proto === Object.prototype || proto === null
}

/**
 * Reactivity for Meteor's Tracker: inside a computation, collection reads subscribe the computation to
 * their query, and a change of the query's result reruns it. Pass Meteor's `Tracker`:
 * `createSync({ reactivity: trackerReactivity(Tracker) })`.
 *
 * - Async reads are reactive when they start inside the computation: before the first `await` of an
 *   async autorun, or later inside `Tracker.withComputation(c, () => ...)`.
 * - Sync reads (`fetch`, `findOne`, `count`, `ready`...) return the subscription's latest result; until it
 *   arrives they return `[]` and `ready()` is false, then the computation reruns. Outside a computation
 *   they throw `reactive_context_required`.
 * - One subscription per computation and query, kept across reruns; a rerun that no longer asks for a
 *   query drops it after the flush, and stopping the computation drops all of them. A query asked for
 *   after the flush (after an `await`, through `withComputation`) cannot be judged then: it is dropped at
 *   the next invalidation if the whole run before it did not ask for it.
 * - The first result of a new subscription is read separately from the async read that created it. When
 *   the two differ (a write landed in between), the computation reruns.
 * - A failed subscription reruns the computation once and stays failed: async reads then reject with
 *   their own error, sync reads keep the last result. It is subscribed again when a run stops asking for
 *   it and a later run asks again.
 */
export function trackerReactivity(Tracker: TrackerLike): ReactivityHooks {
  const states = new WeakMap<Computation, State>()

  function drop(state: State, key: string, entry: Entry): void {
    entry.dead = true
    entry.handle.stop()
    state.entries.delete(key)
  }

  function stateOf(computation: Computation): State {
    let state = states.get(computation)
    if (!state) {
      const created: State = { entries: new Map(), gen: 0, flushed: -1, watching: false }
      state = created
      states.set(computation, created)
      computation.onStop(() => {
        for (const [key, entry] of created.entries) drop(created, key, entry)
      })
      // The run that creates the state may not be inside a flush; its synchronous part ends before the
      // next microtask either way.
      queueMicrotask(() => {
        if (created.gen === 0) created.flushed = 0
      })
    }
    if (!state.watching) {
      const watched = state
      watched.watching = true
      computation.onInvalidate(() => {
        watched.watching = false
        const ended = watched.gen++
        const gen = watched.gen
        // Late queries are dropped once a whole run went by without asking for them.
        for (const [key, entry] of watched.entries) if (entry.late && entry.gen < ended) drop(watched, key, entry)
        // After the rerun's synchronous part, drop the other queries it no longer asked for.
        Tracker.afterFlush(() => {
          if (watched.gen !== gen) return
          watched.flushed = gen
          for (const [key, entry] of watched.entries) if (!entry.late && entry.gen < gen) drop(watched, key, entry)
        })
      })
    }
    return state
  }

  function changed(computation: Computation, entry: Entry): void {
    if (entry.dead || computation.stopped) return
    entry.dependency.changed()
  }

  function entryFor(computation: Computation, cursor: Cursor<any>): { entry: Entry; state: State } {
    const state = stateOf(computation)
    let entry = state.entries.get(cursor.key)
    if (!entry) {
      const created: Entry = {
        dependency: new Tracker.Dependency(),
        handle: { stop() {} },
        gen: state.gen,
        createdGen: state.gen,
        docs: [],
        deliveries: 0,
        snapshotEmpty: false,
        late: false,
        errored: false,
        dead: false,
      }
      entry = created
      state.entries.set(cursor.key, created)
      created.handle = cursor.observe(
        (docs) => {
          if (created.dead || created.errored) return
          created.docs = docs
          created.deliveries++
          if (created.deliveries > 1 || created.snapshotEmpty) return changed(computation, created)
          if (created.readDocs && !same(created.readDocs, docs)) changed(computation, created)
          created.readDocs = undefined
        },
        () => {
          if (created.dead || created.errored) return
          created.errored = true
          changed(computation, created)
        },
      )
    }
    entry.gen = state.gen
    if (state.flushed === state.gen) entry.late = true
    entry.dependency.depend()
    return { entry, state }
  }

  return {
    depend(cursor) {
      const computation = Tracker.currentComputation
      if (!computation) return
      const { entry, state } = entryFor(computation, cursor)
      if (entry.deliveries > 0 || entry.createdGen !== state.gen) return
      const gen = state.gen
      return (docs) => {
        if (entry.dead || state.gen !== gen) return
        if (entry.deliveries === 0) {
          entry.readDocs = docs
          return
        }
        if (entry.deliveries === 1 && !same(docs, entry.docs)) changed(computation, entry)
      }
    },

    snapshot<T>(cursor: Cursor<T & Doc>) {
      const computation = Tracker.currentComputation
      if (!computation) throw new SyncError('reactive_context_required')
      const { entry } = entryFor(computation, cursor)
      const ready = entry.deliveries > 0
      if (!ready) entry.snapshotEmpty = true
      return { docs: entry.docs as T[], ready }
    },
  }
}
