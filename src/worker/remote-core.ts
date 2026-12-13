import type { Core, CoreConfig, CoreEvents } from '../core'
import type { MutationDef } from '../define'
import { HTTP_DESCRIPTOR, type HttpDescriptor } from '../http-transport'
import { SyncError, SyncRejected, type Transport } from '../protocol'
import type { QueryEngine } from '../query/engine'
import type { OnlineOutcome } from '../write/overlay'
import { storable, txFrom, type TxOps } from '../write/tx'
import { errorData, errorFrom, type Failed, type OpRequest, type InitPayload, type Settled, type TransportSpec } from './host'
import { rpc, type Port } from './port'

/** How many original errors of failed `apply` runs the page keeps for `mutate` to throw (replays never claim theirs). */
const FAILURES_KEPT = 100

/** Runs a page transport call; a failure that is not a `SyncError` crosses as data so it stays a network error. */
async function settle<T>(work: () => Promise<T>): Promise<Settled<T>> {
  try {
    return { value: await work() }
  } catch (error) {
    if (error instanceof SyncError || error instanceof SyncRejected) throw error
    return { error: error instanceof Error ? error.message : String(error) }
  }
}

/** `value` when it can cross to the worker, otherwise `undefined` (what a user mutation's `apply` returns is not used). */
function cloneable(value: unknown): unknown {
  try {
    structuredClone(value)
    return value
  } catch {
    return undefined
  }
}

const isFailed = (answer: unknown): answer is Failed => typeof answer === 'object' && answer !== null && 'failed' in answer

/**
 * The page side of a core in a worker: the same `Core`, every call a message. The page runs `apply` when
 * the worker asks, over `tx` whose reads and writes go back to the worker's open transaction, and runs
 * the transport unless it is an `httpTransport` the worker rebuilds.
 */
export function remoteCore(
  port: Port,
  config: CoreConfig,
  page: { transport: Transport; mutations: Record<string, MutationDef<any>>; engine: QueryEngine; applyTimeout: number },
  events: CoreEvents,
): Core {
  const { transport, mutations, engine, applyTimeout } = page
  const channel = rpc(port)
  const collections = config.defs.map((def) => def.name)
  const find = (name: string) => (Object.hasOwn(mutations, name) ? mutations[name] : undefined)
  /** The errors `apply` threw, by run, until `mutate` claims them. */
  const failures = new Map<number, unknown>()
  let closed = false
  let closing: Promise<void> | undefined

  const descriptor = (transport as { [HTTP_DESCRIPTOR]?: HttpDescriptor })[HTTP_DESCRIPTOR]
  const spec: TransportSpec = descriptor
    ? { kind: 'http', url: descriptor.url, timeout: descriptor.timeout, headers: descriptor.headers !== undefined }
    : { kind: 'page', push: transport.push !== undefined, digest: transport.digest !== undefined, signal: transport.onSignal !== undefined }

  channel.on('status', (patch) => events.status(patch))
  channel.on('stale', () => events.stale())
  channel.on('apply', (message: { run: number; name: string; args: unknown }) => void runApply(message))
  channel.serve({
    'transport.pull': (req) => settle(() => transport.pull(req)),
    'transport.push': (req) => settle(() => transport.push!(req)),
    'transport.digest': (req) => settle(() => transport.digest!(req)),
    headers: async () => (await descriptor?.headers?.()) ?? {},
  })
  // The signal stays here; each one asks the worker for a round.
  const unsubscribeSignal = spec.kind === 'page' ? transport.onSignal?.(() => channel.emit('kick')) : undefined

  const payload: InitPayload = {
    config,
    mutations: Object.values(mutations).map((def) => ({ name: def.name, apply: Boolean(def.apply), online: def.online === true })),
    transport: spec,
    applyTimeout,
  }
  const inited = channel.call('init', payload)
  inited.catch(() => {})

  /** Calls `method` once the worker is initialised. */
  const call = <T = unknown>(method: string, args?: unknown): Promise<T> => inited.then(() => channel.call<T>(method, args))

  /** A fire-and-forget call: a failure is warned about unless closed. */
  function fire(method: string): void {
    call(method).catch((error: unknown) => {
      if (closed) return
      console.warn(`@apartx/sync: ${method} in the worker failed: ${error instanceof Error ? error.message : String(error)}`)
    })
  }

  function remoteOps(run: number): TxOps {
    const op = <T>(args: OpRequest) => channel.call<T>('apply.op', { run, ...args }, { timeout: applyTimeout })
    return {
      get: (collection, id) => op({ op: 'get', collection, id }),
      all: (collection) => op({ op: 'all', collection }),
      // Checked here, so an uncloneable doc fails as it does in one thread.
      put: (collection, doc) => op({ op: 'put', collection, doc: storable(doc) }),
      remove: (collection, id) => op({ op: 'remove', collection, id }),
    }
  }

  async function runApply({ run, name, args }: { run: number; name: string; args: unknown }): Promise<void> {
    try {
      const def = find(name)
      if (!def?.apply) throw new SyncError('bad_request', `Mutation "${name}" has no local apply`)
      const value = await def.apply(txFrom(remoteOps(run), collections, engine), args)
      await channel.call('apply.done', { run, value: cloneable(value) }, { timeout: applyTimeout })
    } catch (error) {
      failures.set(run, error)
      if (failures.size > FAILURES_KEPT) failures.delete(failures.keys().next().value!)
      await channel.call('apply.fail', { run, error: errorData(error) }, { timeout: applyTimeout }).catch(() => {})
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
    if (!find(name)) return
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
    kick() {
      if (closed) return
      inited.then(
        () => channel.emit('kick'),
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
        try {
          await inited
          await channel.call('close', undefined, { timeout: 5000 })
        } catch {
          // The worker failed to start or is gone: terminating it below is all that is left.
        }
        channel.close()
      })()
      return closing
    },
  }
}
