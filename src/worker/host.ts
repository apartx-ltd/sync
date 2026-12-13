import Dexie from 'dexie'
import { createCore, type Core, type CoreConfig } from '../core'
import { httpTransport } from '../http-transport'
import { SyncError, SyncRejected, type Doc, type Reason, type SyncErrorCode, type Transport } from '../protocol'
import { ApplierGone, type Applier } from '../write/applier'
import type { TxOps } from '../write/tx'
import { rpc, type Port, type Rpc } from './port'

// The channel between the page and the worker, on top of `rpc`:
//   page → worker calls: `init`, one per `Core` method, and `apply.op` / `apply.done` / `apply.fail` of a run.
//   page → worker event: `kick`.
//   worker → page events: `status`, `stale`, `apply` (a run starts).
//   worker → page calls: `transport.pull|push|digest`, `headers`.

/** What the worker knows of a mutation: no functions cross. */
export type MutationSpec = { name: string; apply: boolean; online: boolean }

/** `http`: the worker rebuilds `httpTransport`; `page`: it calls the page's transport. */
export type TransportSpec =
  | { kind: 'http'; url: string; timeout?: number; headers: boolean }
  | { kind: 'page'; push: boolean; digest: boolean; signal: boolean }

export type InitPayload = { config: CoreConfig; mutations: MutationSpec[]; transport: TransportSpec; applyTimeout: number }

/** An error as data: `plain` is any error that is neither a `SyncError` nor a `SyncRejected`. */
export type ErrorData = { kind: 'sync'; code: SyncErrorCode; message: string } | { kind: 'rejected'; reason: Reason } | { kind: 'plain'; message: string }

/** A read or write of `apply`, executed by the worker inside its transaction. */
export type OpRequest =
  | { op: 'get'; collection: string; id: string }
  | { op: 'all'; collection: string }
  | { op: 'put'; collection: string; doc: Doc }
  | { op: 'remove'; collection: string; id: string }
export type ApplyOp = { run: number } & OpRequest

/** The answer of `mutate` and `retryRejected` when `apply` failed on the page in run `failed`. */
export type Failed = { failed: number; error: ErrorData }

/** The answer of a page transport call: a failure that is not a `SyncError` (a network error) comes as `error`. */
export type Settled<T> = { value: T } | { error: string }

export function errorData(error: unknown): ErrorData {
  if (error instanceof SyncRejected) return { kind: 'rejected', reason: { code: error.reason.code, message: error.reason.message } }
  if (error instanceof SyncError) return { kind: 'sync', code: error.code, message: error.message }
  return { kind: 'plain', message: error instanceof Error ? error.message : String(error) }
}

export function errorFrom(data: ErrorData): Error {
  if (data.kind === 'rejected') return new SyncRejected(data.reason)
  if (data.kind === 'sync') return new SyncError(data.code, data.message)
  return new Error(data.message)
}

/** `apply` failed on the page in run `run`: the page still holds the original error. */
class PageApplyFailed extends Error {
  constructor(
    readonly run: number,
    readonly data: ErrorData,
  ) {
    super(data.kind === 'rejected' ? data.reason.message : data.message)
  }
}

type Entry =
  | { t: 'op'; op: ApplyOp; resolve(value: unknown): void; reject(error: unknown): void }
  | { t: 'done'; value: unknown }
  | { t: 'fail'; error: ErrorData }

/** The messages of one run, in arrival order; `next` waits at most `timeout` ms for one. */
function runQueue() {
  const items: Entry[] = []
  let waiter: ((entry: Entry) => void) | undefined
  return {
    items,
    push(entry: Entry): void {
      const w = waiter
      waiter = undefined
      if (w) w(entry)
      else items.push(entry)
    },
    next(timeout: number): Promise<Entry> {
      const queued = items.shift()
      if (queued) return Promise.resolve(queued)
      return new Promise<Entry>((resolve, reject) => {
        const timer = setTimeout(() => {
          waiter = undefined
          reject(new ApplierGone())
        }, timeout)
        waiter = (entry) => {
          clearTimeout(timer)
          resolve(entry)
        }
      })
    },
  }
}

function perform(ops: TxOps, op: ApplyOp): Promise<unknown> {
  switch (op.op) {
    case 'get':
      return ops.get(op.collection, op.id)
    case 'all':
      return ops.all(op.collection)
    case 'put':
      return ops.put(op.collection, op.doc)
    case 'remove':
      return ops.remove(op.collection, op.id)
  }
}

/**
 * The applier of the worker: `run` asks the page to run `apply` and executes its reads and writes inside
 * the open transaction, kept alive by `Dexie.waitFor` while the page thinks.
 */
function remoteApplier(channel: Rpc, mutations: MutationSpec[], applyTimeout: number): Applier & { receive: Record<string, (args: any) => unknown> } {
  const byName = new Map(mutations.map((m) => [m.name, m]))
  const runs = new Map<number, ReturnType<typeof runQueue>>()
  let nextRun = 1
  const over = () => new SyncError('internal', 'the transaction of this apply is over')

  return {
    describe(name) {
      const spec = byName.get(name)
      return spec && { apply: spec.apply, online: spec.online }
    },
    async run(name, args, ops) {
      const id = nextRun++
      const queue = runQueue()
      runs.set(id, queue)
      try {
        // A closed channel drops the event; the wait below then times out like a silent page.
        channel.emit('apply', { run: id, name, args })
        for (;;) {
          // The safety margin keeps Dexie's own timeout from firing before the queue's.
          const entry = await Dexie.waitFor(queue.next(applyTimeout), applyTimeout + 1000)
          if (entry.t === 'done') return entry.value
          if (entry.t === 'fail') throw new PageApplyFailed(id, entry.error)
          // Back in the transaction zone: the Dexie operations of `ops` join the open transaction.
          try {
            entry.resolve(await perform(ops, entry.op))
          } catch (error) {
            entry.reject(error)
          }
        }
      } finally {
        runs.delete(id)
        for (const entry of queue.items) if (entry.t === 'op') entry.reject(over())
      }
    },
    receive: {
      'apply.op'(op: ApplyOp) {
        const queue = runs.get(op.run)
        if (!queue) throw over()
        return new Promise((resolve, reject) => queue.push({ t: 'op', op, resolve, reject }))
      },
      'apply.done'({ run, value }: { run: number; value: unknown }) {
        runs.get(run)?.push({ t: 'done', value })
      },
      'apply.fail'({ run, error }: { run: number; error: ErrorData }) {
        runs.get(run)?.push({ t: 'fail', error })
      },
    },
  }
}

/** The longest timer `setTimeout` keeps. */
const MAX_TIMER = 2_147_483_647

/**
 * The transport of the worker. A page call waits a little longer than `requestTimeout`, so the core's own
 * timeout (`request timed out`, which the pusher reads as a network failure) fires first.
 */
function workerTransport(channel: Rpc, spec: TransportSpec, requestTimeout: number): Transport {
  const timeout = Math.min(requestTimeout + 1000, MAX_TIMER)
  if (spec.kind === 'http') {
    return httpTransport({
      url: spec.url,
      timeout: spec.timeout,
      headers: spec.headers ? () => channel.call<Record<string, string>>('headers', undefined, { timeout }) : undefined,
    })
  }
  const via =
    <Req, Res>(op: string) =>
    async (req: Req): Promise<Res> => {
      const settled = await channel.call<Settled<Res>>(`transport.${op}`, req, { timeout })
      if ('error' in settled) throw new Error(settled.error)
      return settled.value
    }
  const transport: Transport = { pull: via('pull') }
  if (spec.push) transport.push = via('push')
  if (spec.digest) transport.digest = via('digest')
  return transport
}

/** Serves one core over `port`: created by the `init` call, closed with the port. */
export function hostCore(port: Port): void {
  const channel = rpc(port)
  let core: Core | undefined
  let applier: ReturnType<typeof remoteApplier> | undefined

  const need = (): Core => {
    if (!core) throw new SyncError('bad_request', 'the worker got no init')
    return core
  }
  const receive = (method: string, args: unknown) => {
    if (!applier) throw new SyncError('bad_request', 'the worker got no init')
    return applier.receive[method](args)
  }
  /** `apply` failing on the page comes back as data, so the page can throw the very error `apply` threw. */
  const orFailed = async <T>(work: () => Promise<T>): Promise<T | Failed> => {
    try {
      return await work()
    } catch (error) {
      if (error instanceof PageApplyFailed) return { failed: error.run, error: error.data }
      throw error
    }
  }

  channel.serve({
    init({ config, mutations, transport, applyTimeout }: InitPayload) {
      if (core) throw new SyncError('bad_request', 'the worker is already initialised')
      applier = remoteApplier(channel, mutations, applyTimeout)
      core = createCore(
        config,
        { transport: workerTransport(channel, transport, config.requestTimeout), applier, now: Date.now },
        {
          status: (patch) => channel.emit('status', patch),
          stale: () => channel.emit('stale'),
        },
      )
    },
    ready: () => need().ready(),
    mutate: ({ name, args }: { name: string; args: unknown }) => orFailed(() => need().mutate(name, args)),
    mutateOnline: ({ name, args }: { name: string; args: unknown }) => need().mutateOnline(name, args),
    push: () => need().push(),
    pull: () => need().pull(),
    resync: (collection: string) => need().resync(collection),
    setScopes: ({ collection, scopes }: { collection: string; scopes: string[] }) => need().setScopes(collection, scopes),
    discardRejected: (seq: number) => need().discardRejected(seq),
    retryRejected: (seq: number) => orFailed(() => need().retryRejected(seq)),
    start: () => need().start(),
    stop: () => need().stop(),
    close: () => need().close(),
    'apply.op': (op: ApplyOp) => receive('apply.op', op),
    'apply.done': (args: unknown) => receive('apply.done', args),
    'apply.fail': (args: unknown) => receive('apply.fail', args),
  })
  channel.on('kick', () => core?.kick())
  port.onClose?.(() => {
    core?.close().catch(() => {})
  })
}
