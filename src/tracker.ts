import { SyncError, type Doc } from './protocol'
import type { Cursor, ReactivityHooks } from './query/collection'

export interface TrackerLike {
  active: boolean
  currentComputation: {
    onInvalidate(fn: () => void): void
    onStop(fn: () => void): void
    stopped: boolean
    /** True only during the synchronous part of the computation's first run. */
    firstRun: boolean
  } | null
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
  /** Observe deliveries so far (a replacement of a failed entry starts at 1 when it inherits docs). */
  deliveries: number
  /** Deliveries of this subscription itself. */
  own: number
  /** A snapshot was handed out before the first delivery, so the computation saw `[]`. */
  snapshotEmpty: boolean
  /** What an async read of the creating run got before the first delivery: docs, or `null` if it failed. */
  readDocs?: Doc[] | null
  /** Was asked for after its run's flush (a read after `await`): the flush sweep must not drop it. */
  late: boolean
  /** Replaces a failed entry: failing again before any data does not rerun the computation. */
  retry: boolean
  /** Started from earlier docs (a failed entry's or a retired late query's): its first data is compared to them. */
  inherited: boolean
  errored: boolean
  dead: boolean
}

const retiredByComputation = new WeakMap<object, Map<string, Doc[]>>()

/** @internal For tests: how many swept late queries a computation keeps the last docs of. */
export function retainedQueries(computation: object): number {
  return retiredByComputation.get(computation)?.size ?? 0
}

interface State {
  entries: Map<string, Entry>
  /** Last docs of swept late queries, least recently retired first; at most 32 of them. */
  retired: Map<string, Doc[]>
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
 *   the next invalidation if the whole run before it did not ask for it. Its last docs are kept (up to 32
 *   such queries per computation, until it stops), so a run still in flight that asks again reads them
 *   at once, ready, and reruns only if the new subscription's first data differ.
 * - Reads made for a stopped computation (an async run still in flight after `stop()`) subscribe to
 *   nothing; sync reads then return `[]`, not ready.
 * - The first result of a new subscription is read separately from the async read that created it. When
 *   the two differ (a write landed in between, or the read failed), the computation reruns.
 * - A failed subscription reruns the computation. The next read of the query subscribes again (sync reads
 *   meanwhile keep the last result); if that fails too before any data, it does not rerun again.
 */
export function trackerReactivity(Tracker: TrackerLike): ReactivityHooks {
  const states = new WeakMap<Computation, State>()

  function drop(state: State, key: string, entry: Entry): void {
    entry.dead = true
    entry.handle.stop()
    state.entries.delete(key)
  }

  function watch(computation: Computation, state: State): void {
    if (state.watching || computation.stopped) return
    state.watching = true
    computation.onInvalidate(() => {
      state.watching = false
      const ended = state.gen++
      const gen = state.gen
      // Late queries are dropped once a whole run went by without asking for them. A run still in flight
      // may yet ask (Tracker does not say when an async rerun settles), so their last docs are kept.
      for (const [key, entry] of state.entries) {
        if (!entry.late || entry.gen >= ended) continue
        drop(state, key, entry)
        if (entry.errored || entry.deliveries === 0) continue
        state.retired.delete(key)
        state.retired.set(key, entry.docs)
        if (state.retired.size > 32) state.retired.delete(state.retired.keys().next().value!)
      }
      // After the rerun's synchronous part, drop the other queries it no longer asked for.
      Tracker.afterFlush(() => {
        if (state.gen !== gen || computation.stopped) return
        state.flushed = gen
        for (const [key, entry] of state.entries) if (!entry.late && entry.gen < gen) drop(state, key, entry)
        // A run that read nothing still has to end the late queries' lives at its invalidation.
        if (state.entries.size > 0) watch(computation, state)
      })
    })
  }

  function stateOf(computation: Computation): State {
    let state = states.get(computation)
    if (!state) {
      // Created after the first run's synchronous part: every read now is late.
      const created: State = {
        entries: new Map(),
        retired: new Map(),
        gen: 0,
        flushed: computation.firstRun ? -1 : 0,
        watching: false,
      }
      state = created
      states.set(computation, created)
      retiredByComputation.set(computation, created.retired)
      computation.onStop(() => {
        for (const [key, entry] of created.entries) drop(created, key, entry)
        created.retired.clear()
      })
      // The first run may not be inside a flush; its synchronous part ends before the next microtask.
      queueMicrotask(() => {
        if (created.gen === 0) created.flushed = 0
      })
    }
    watch(computation, state)
    return state
  }

  function changed(computation: Computation, entry: Entry): void {
    if (entry.dead || computation.stopped) return
    entry.dependency.changed()
  }

  function subscribe(computation: Computation, state: State, cursor: Cursor<any>, failed?: Entry): Entry {
    const retired = state.retired.get(cursor.key)
    state.retired.delete(cursor.key)
    const earlier = failed && failed.deliveries > 0 ? failed.docs : retired
    const entry: Entry = {
      dependency: failed?.dependency ?? new Tracker.Dependency(),
      handle: { stop() {} },
      gen: state.gen,
      createdGen: state.gen,
      docs: earlier ?? [],
      deliveries: earlier ? 1 : 0,
      own: 0,
      snapshotEmpty: false,
      // A retired query was late; asked for again, it still is.
      late: (failed?.late ?? false) || retired !== undefined,
      retry: failed !== undefined,
      inherited: earlier !== undefined,
      errored: false,
      dead: false,
    }
    state.entries.set(cursor.key, entry)
    entry.handle = cursor.observe(
      (docs) => {
        if (entry.dead || entry.errored) return
        const previous = entry.docs
        entry.docs = docs
        entry.deliveries++
        entry.own++
        if (entry.own > 1 || entry.snapshotEmpty || entry.readDocs === null) return changed(computation, entry)
        // What the computation saw: its own async read, or the docs the entry started from.
        const seen = entry.readDocs ?? (entry.inherited ? previous : undefined)
        entry.readDocs = undefined
        if (seen && !same(seen, docs)) changed(computation, entry)
      },
      () => {
        if (entry.dead || entry.errored) return
        entry.errored = true
        if (entry.retry && entry.own === 0) return
        changed(computation, entry)
      },
    )
    return entry
  }

  function entryFor(computation: Computation, cursor: Cursor<any>): { entry: Entry; state: State } {
    const state = stateOf(computation)
    let entry = state.entries.get(cursor.key)
    if (entry?.errored) {
      entry.dead = true
      entry.handle.stop()
      entry = subscribe(computation, state, cursor, entry)
    }
    if (!entry) entry = subscribe(computation, state, cursor)
    entry.gen = state.gen
    if (state.flushed === state.gen) entry.late = true
    entry.dependency.depend()
    return { entry, state }
  }

  return {
    depend(cursor) {
      const computation = Tracker.currentComputation
      if (!computation || computation.stopped) return
      const { entry, state } = entryFor(computation, cursor)
      if (entry.own > 0 || entry.createdGen !== state.gen) return
      const gen = state.gen
      return (docs) => {
        if (entry.dead || state.gen !== gen) return
        if (entry.own === 0) {
          entry.readDocs = docs
          return
        }
        if (entry.own === 1 && (docs === null || !same(docs, entry.docs))) changed(computation, entry)
      }
    },

    snapshot<T>(cursor: Cursor<T & Doc>) {
      const computation = Tracker.currentComputation
      if (!computation) throw new SyncError('reactive_context_required')
      if (computation.stopped) return { docs: [], ready: false }
      const { entry } = entryFor(computation, cursor)
      const ready = entry.deliveries > 0
      if (!ready) entry.snapshotEmpty = true
      return { docs: entry.docs.slice() as T[], ready }
    },
  }
}
