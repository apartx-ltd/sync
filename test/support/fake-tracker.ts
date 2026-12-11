/**
 * A minimal Tracker that follows Meteor 3's semantics where the adapter depends on them:
 * - `currentComputation` is set only during the synchronous part of a run, or inside `withComputation`;
 * - invalidation runs `onInvalidate` callbacks once and schedules a flush (like Meteor, on a timer);
 *   `onInvalidate` on an invalidated computation and `onStop` on a stopped one run at once;
 * - `flush()` reruns invalidated computations, then runs `afterFlush` callbacks, until both queues are empty;
 * - `stop()` invalidates, then runs `onStop` callbacks;
 * - an async run is not awaited: a rerun may start while the previous run is still pending.
 */
export class Computation {
  stopped = false
  invalidated = false
  firstRun = true
  firstRunPromise: Promise<unknown> = Promise.resolve()
  /** Errors thrown or rejected by reruns (the first run's go to `firstRunPromise`). */
  errors: unknown[] = []
  private onInvalidateCallbacks: (() => void)[] = []
  private onStopCallbacks: (() => void)[] = []

  constructor(
    private readonly tracker: FakeTracker,
    private readonly fn: (c: Computation) => unknown,
  ) {}

  onInvalidate(fn: () => void): void {
    if (this.invalidated) {
      this.tracker.nonreactive(fn)
      return
    }
    this.onInvalidateCallbacks.push(fn)
  }

  onStop(fn: () => void): void {
    if (this.stopped) {
      this.tracker.nonreactive(fn)
      return
    }
    this.onStopCallbacks.push(fn)
  }

  invalidate(): void {
    if (this.invalidated) return
    this.invalidated = true
    if (!this.stopped) this.tracker.schedule(this)
    const callbacks = this.onInvalidateCallbacks
    this.onInvalidateCallbacks = []
    for (const fn of callbacks) this.tracker.nonreactive(fn)
  }

  stop(): void {
    if (this.stopped) return
    this.stopped = true
    this.invalidate()
    const callbacks = this.onStopCallbacks
    this.onStopCallbacks = []
    for (const fn of callbacks) this.tracker.nonreactive(fn)
  }

  /** @internal */
  compute(): void {
    this.invalidated = false
    const result = this.tracker.withComputation(this, () => {
      try {
        return this.fn(this)
      } catch (error) {
        // Like Meteor: a synchronous first-run error stops the computation and is thrown from autorun.
        if (this.firstRun) {
          this.firstRun = false
          this.stop()
          throw error
        }
        this.errors.push(error)
        return undefined
      }
    })
    if (this.firstRun) {
      this.firstRun = false
      this.firstRunPromise = Promise.resolve(result)
      return
    }
    if (result instanceof Promise) result.catch((error: unknown) => this.errors.push(error))
  }

  /** @internal */
  recompute(): void {
    if (this.invalidated && !this.stopped) this.compute()
  }
}

export class FakeTracker {
  currentComputation: Computation | null = null
  private pending: Computation[] = []
  private afterFlushCallbacks: (() => void)[] = []
  private flushScheduled = false
  private flushing = false

  get active(): boolean {
    return this.currentComputation !== null
  }

  Dependency = (() => {
    const tracker = this
    return class Dependency {
      private dependents = new Set<Computation>()

      depend(computation: Computation | null = tracker.currentComputation): boolean {
        if (!computation || this.dependents.has(computation)) return false
        this.dependents.add(computation)
        computation.onInvalidate(() => this.dependents.delete(computation))
        return true
      }

      changed(): void {
        for (const c of [...this.dependents]) c.invalidate()
      }

      hasDependents(): boolean {
        return this.dependents.size > 0
      }
    }
  })()

  autorun(fn: (c: Computation) => unknown): Computation {
    const c = new Computation(this, fn)
    c.compute()
    return c
  }

  withComputation<R>(computation: Computation | null, fn: () => R): R {
    const previous = this.currentComputation
    this.currentComputation = computation
    try {
      return fn()
    } finally {
      this.currentComputation = previous
    }
  }

  nonreactive<R>(fn: () => R): R {
    return this.withComputation(null, fn)
  }

  afterFlush(fn: () => void): void {
    this.afterFlushCallbacks.push(fn)
    this.requireFlush()
  }

  flush(): void {
    if (this.flushing) throw new Error('flush() called during flush')
    this.flushing = true
    try {
      while (this.pending.length || this.afterFlushCallbacks.length) {
        while (this.pending.length) this.pending.shift()!.recompute()
        const fn = this.afterFlushCallbacks.shift()
        try {
          fn?.()
        } catch (error) {
          // Like Meteor: a failing callback is reported and the flush goes on.
          console.error('Exception from Tracker afterFlush function:', error)
        }
      }
    } finally {
      this.flushing = false
    }
  }

  /** @internal */
  schedule(c: Computation): void {
    this.pending.push(c)
    this.requireFlush()
  }

  private requireFlush(): void {
    if (this.flushScheduled || this.flushing) return
    this.flushScheduled = true
    setTimeout(() => {
      this.flushScheduled = false
      if (!this.flushing) this.flush()
    }, 0)
  }
}
