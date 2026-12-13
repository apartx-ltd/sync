import { errorValue, type Core, type CoreConfig, type CoreEvents } from '../core'
import type { MutationDef } from '../define'
import { HTTP_DESCRIPTOR, type HttpDescriptor } from '../http-transport'
import { SyncError, type Transport } from '../protocol'
import { VERSION } from '../version'
import type { QueryEngine } from '../query/engine'
import { timed } from '../timed'
import { applicable, mutationOf } from '../write/applier'
import type { OnlineOutcome } from '../write/overlay'
import { storable, txFrom, type TxOps } from '../write/tx'
import { errorData, errorFrom, settle, type ApplyFail, type Failed, type InitPayload, type OpRequest, type TransportSpec } from './messages'
import { rpc, type Port } from './port'

/** How many original errors of failed `apply` runs the page keeps for `mutate` to throw (replays never claim theirs). */
const FAILURES_KEPT = 100

/** The longest `setTimeout` delay; a larger one fires at once. */
const MAX_DELAY = 2_147_483_647

/** `value` when it can cross to the worker, otherwise `undefined` (what a user mutation's `apply` returns is not used). */
function cloneable(value: unknown): unknown {
  try {
    structuredClone(value)
    return value
  } catch {
    return undefined
  }
}

/** Calls that a close cuts short end quietly in one thread (a round or push stops without an error). */
const QUIET = new Set(['pull', 'push', 'resync', 'setScopes'])

const isFailed = (answer: unknown): answer is Failed => typeof answer === 'object' && answer !== null && 'failed' in answer

/**
 * The page side of a core in a worker: the same `Core`, every call a message. The page runs `apply` when
 * the worker asks, over `tx` whose reads and writes go back to the worker's open transaction, and runs
 * the transport unless it is an `httpTransport` the worker rebuilds.
 */
export function remoteCore(
  port: Port,
  config: CoreConfig,
  page: {
    transport: Transport
    mutations: Record<string, MutationDef<any>>
    engine: QueryEngine
    applyTimeout: number
    /** How long the worker may take to answer `init` (load, open, version check). Default 30 s; tests shorten it. */
    initTimeout?: number
  },
  events: CoreEvents,
): Core {
  const { transport, mutations, engine, applyTimeout } = page
  const initTimeout = page.initTimeout ?? 30_000
  const channel = rpc(port)
  const collections = config.defs.map((def) => def.name)
  /** The errors `apply` threw, by run, until `mutate` claims them. */
  const failures = new Map<number, unknown>()
  let closed = false
  let closing: Promise<void> | undefined

  const descriptor = (transport as { [HTTP_DESCRIPTOR]?: HttpDescriptor })[HTTP_DESCRIPTOR]
  const spec: TransportSpec = descriptor
    ? { kind: 'http', url: descriptor.url, timeout: descriptor.timeout, headers: descriptor.headers !== undefined }
    : { kind: 'page', push: transport.push !== undefined, digest: transport.digest !== undefined }

  channel.on('status', (patch) => events.status(patch))
  channel.on('stale', () => events.stale())
  channel.on('apply', (message: { run: number; name: string; args: unknown }) => void runApply(message))
  channel.serve({
    'transport.pull': (req) => settle(() => transport.pull(req)),
    'transport.push': (req) => settle(() => transport.push!(req)),
    'transport.digest': (req) => settle(() => transport.digest!(req)),
    headers: () => settle(async () => (await descriptor?.headers?.()) ?? {}),
  })
  // The signal stays here; each one asks the worker for a round.
  const unsubscribeSignal = spec.kind === 'page' ? transport.onSignal?.(() => channel.emit('kick')) : undefined

  const payload: InitPayload = {
    version: VERSION,
    config,
    mutations: Object.values(mutations).map((def) => ({ name: def.name, apply: Boolean(def.apply), online: def.online === true })),
    transport: spec,
    applyTimeout,
  }
  const inited = timed(
    channel.call('init', payload),
    initTimeout,
    () => new SyncError('internal', `the worker did not start within ${initTimeout} ms`),
  )
  /** The worker died (its `error` event) or failed to start: the status says why, and nothing talks to it any more. */
  let died = false
  // Registered after `rpc`'s own, so the pending calls are already rejected `closed` when this runs.
  port.onClose?.((reason) => {
    if (closed || died) return
    died = true
    closed = true
    events.status({ syncing: false, error: { code: 'closed', message: reason ?? 'the worker closed' } })
    port.close() // terminate the worker
  })
  // A worker that fails to start (no answer in time, version mismatch, load error) leaves `ready` rejected and
  // the status in error, and is terminated: it never syncs.
  inited.catch((error: unknown) => {
    if (closed || died) return
    died = true
    events.status({ error: errorValue(error) })
    channel.close()
  })

  /** Calls still waiting for the worker; `close()` lets them settle before it shuts the channel. */
  const flights = new Set<{ result: Promise<unknown>; giveUp(): void }>()

  /**
   * Calls `method` once the worker is initialised. After `close()` it rejects `closed` at once. A call in
   * flight at `close()` gets the worker's own answer, or, when none comes in time, the one-thread outcome
   * of a call cut short by close: these methods end quietly, the others reject `closed`.
   */
  function call<T = unknown>(method: string, args?: unknown): Promise<T> {
    if (closed) return Promise.reject(new SyncError('closed', 'sync is closed'))
    let resolve!: (value: T) => void
    let reject!: (error: unknown) => void
    const result = new Promise<T>((res, rej) => ((resolve = res), (reject = rej)))
    const flight = {
      result,
      giveUp: () => (QUIET.has(method) ? resolve(undefined as T) : reject(new SyncError('closed', 'sync is closed'))),
    }
    flights.add(flight)
    inited
      .then(() => channel.call<T>(method, args))
      .then(resolve, reject)
      .finally(() => flights.delete(flight))
    return result
  }

  /**
   * Waits up to `applyTimeout` for the calls in flight (not when the worker never started: no answer can
   * come), settles the rest as one thread would, then shuts the channel.
   */
  async function drain(started: boolean): Promise<void> {
    if (started && flights.size > 0) {
      let timer: ReturnType<typeof setTimeout> | undefined
      const bound = new Promise<void>((resolve) => (timer = setTimeout(resolve, applyTimeout)))
      await Promise.race([Promise.allSettled([...flights].map((f) => f.result)), bound])
      clearTimeout(timer)
    }
    for (const flight of flights) flight.giveUp()
    flights.clear()
    channel.close()
  }

  /** A fire-and-forget call: a failure is warned about unless closed. */
  function fire(method: string): void {
    call(method).catch((error: unknown) => {
      if (closed) return
      console.warn(`@apartx/sync: ${method} in the worker failed: ${error instanceof Error ? error.message : String(error)}`)
    })
  }

  /**
   * The ops of run `run` over the channel. When the channel itself fails under one (no answer within
   * `applyTimeout`, or the port closed) `onLost` runs: that is no failure of `apply`, and the worker must
   * roll the transaction back rather than skip the mutation in a replay.
   */
  function remoteOps(run: number, onLost: () => void): TxOps {
    const op = async <T>(args: OpRequest): Promise<T> => {
      const expired = new SyncError('internal', 'the worker did not answer inside a transaction')
      // The call's own timer only clears the pending entry once this side gave up.
      const reply = channel.call<T>('apply.op', { run, ...args }, { timeout: Math.min(applyTimeout + 1000, MAX_DELAY) })
      try {
        return await timed(reply, applyTimeout, () => expired)
      } catch (error) {
        if (error === expired || (error instanceof SyncError && error.code === 'closed')) onLost()
        throw error
      }
    }
    return {
      get: (collection, id) => op({ op: 'get', collection, id }),
      all: (collection) => op({ op: 'all', collection }),
      // Checked here, so an uncloneable doc fails as it does in one thread.
      put: (collection, doc) => op({ op: 'put', collection, doc: storable(doc) }),
      remove: (collection, id) => op({ op: 'remove', collection, id }),
    }
  }

  async function runApply({ run, name, args }: { run: number; name: string; args: unknown }): Promise<void> {
    let lost = false
    try {
      const value = await applicable(mutations, name).apply(txFrom(remoteOps(run, () => (lost = true)), collections, engine), args)
      // Even an `apply` that caught the failure ran on a broken channel: its result does not count.
      if (lost) throw new SyncError('internal', 'the worker did not answer inside a transaction')
      await channel.call('apply.done', { run, value: cloneable(value) }, { timeout: applyTimeout })
    } catch (error) {
      if (lost) {
        await channel.call('apply.fail', { run, lost: true } satisfies ApplyFail, { timeout: applyTimeout }).catch(() => {})
        return
      }
      failures.set(run, error)
      if (failures.size > FAILURES_KEPT) failures.delete(failures.keys().next().value!)
      await channel.call('apply.fail', { run, error: errorData(error) } satisfies ApplyFail, { timeout: applyTimeout }).catch(() => {})
    }
  }

  /** Throws what `apply` threw on this page when the worker reports it failed. */
  function unless<T>(answer: T | Failed): T {
    if (!isFailed(answer)) return answer
    if (!failures.has(answer.failed)) throw errorFrom(answer.error)
    const original = failures.get(answer.failed)
    failures.delete(answer.failed)
    throw original
  }

  /** Arguments that cannot be stored fail here as they do in one thread, not as an unsendable message. */
  function checkArgs(name: string, args: unknown): void {
    if (!mutationOf(mutations, name)) return
    try {
      structuredClone(args)
    } catch (error) {
      throw new SyncError('bad_request', `Arguments of "${name}" cannot be stored: ${(error as Error).message}`)
    }
  }

  return {
    ready: () => call('ready'),
    async mutate(name, args) {
      checkArgs(name, args)
      return unless(await call<{ seq: number; applied?: unknown } | Failed>('mutate', { name, args }))
    },
    async mutateOnline(name, args) {
      checkArgs(name, args)
      return call<{ seq: number; outcome: OnlineOutcome }>('mutateOnline', { name, args })
    },
    push: () => call('push'),
    pull: () => call('pull'),
    resync: (collection) => call('resync', collection),
    setScopes: (collection, scopes) => call('setScopes', { collection, scopes }),
    discardRejected: (seq) => call('discardRejected', seq),
    async retryRejected(seq) {
      return unless(await call<number | Failed>('retryRejected', seq))
    },
    kick(now) {
      if (closed) return
      inited.then(
        () => channel.emit('kick', now ? { now: true } : undefined),
        () => {},
      )
    },
    start: () => fire('start'),
    stop: () => fire('stop'),
    close() {
      if (closing) return closing
      closed = true
      unsubscribeSignal?.()
      closing = (async () => {
        // A worker still starting gets `applyTimeout` to finish; one that does not is terminated without a `close`.
        const started = await timed(inited, applyTimeout).then(
          () => true,
          () => false,
        )
        // A worker that is gone or does not answer in time is terminated all the same.
        if (started) await channel.call('close', undefined, { timeout: applyTimeout }).catch(() => {})
        // As in one thread, close() does not wait for a round it cut short; the channel stays up for its answer.
        void drain(started)
      })()
      return closing
    },
  }
}
