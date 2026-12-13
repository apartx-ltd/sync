import Dexie from 'dexie'
import { createCore, type Core } from '../core'
import { httpTransport } from '../http-transport'
import { SyncError, type Transport } from '../protocol'
import { VERSION } from '../version'
import { ApplierGone, type Applier } from '../write/applier'
import type { TxOps } from '../write/tx'
import { unsettle, type ApplyFail, type ApplyOp, type ErrorData, type Failed, type InitPayload, type MutationSpec, type Settled, type TransportSpec } from './messages'
import { rpc, type Port, type Rpc } from './port'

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
  | { t: 'fail'; fail: ApplyFail }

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
function remoteApplier(
  channel: Rpc,
  mutations: MutationSpec[],
  wait: () => number,
): Applier & { receive: Record<string, (args: any) => unknown>; gone(): void } {
  const byName = new Map(mutations.map((m) => [m.name, m]))
  const runs = new Map<number, ReturnType<typeof runQueue>>()
  let nextRun = 1
  /** The port closed: no page can answer any more. */
  let gone = false
  const over = () => new SyncError('internal', 'the transaction of this apply is over')

  return {
    describe(name) {
      const spec = byName.get(name)
      return spec && { apply: spec.apply, online: spec.online }
    },
    async run(name, args, ops) {
      // A core may still open a transaction after its port closed (an open that waited for the round lock):
      // it rolls back at once instead of holding the tables for applyTimeout, waiting for no page.
      if (gone) throw new ApplierGone()
      const id = nextRun++
      const queue = runQueue()
      runs.set(id, queue)
      try {
        channel.emit('apply', { run: id, name, args })
        for (;;) {
          // The safety margin keeps Dexie's own timeout from firing before the queue's.
          const applyTimeout = wait()
          const entry = await Dexie.waitFor(queue.next(applyTimeout), applyTimeout + 1000)
          if (entry.t === 'done') return entry.value
          if (entry.t === 'fail') {
            // The channel failed under `apply` (not `apply` itself): roll back like a silent page.
            if ('lost' in entry.fail) throw new ApplierGone()
            throw new PageApplyFailed(id, entry.fail.error)
          }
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
      'apply.fail'(fail: ApplyFail) {
        runs.get(fail.run)?.push({ t: 'fail', fail })
      },
    },
    /** The port closed: every run waiting for the page rolls back now, as with a lost channel; later runs at once. */
    gone() {
      gone = true
      for (const [run, queue] of runs) queue.push({ t: 'fail', fail: { run, lost: true } })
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
      // A plain error of the page's `headers()` stays plain here, so the pusher reads it as a network failure.
      headers: spec.headers
        ? async () => unsettle(await channel.call<Settled<Record<string, string>>>('headers', undefined, { timeout }))
        : undefined,
    })
  }
  const via =
    <Req, Res>(op: string) =>
    async (req: Req): Promise<Res> =>
      unsettle(await channel.call<Settled<Res>>(`transport.${op}`, req, { timeout }))
  const transport: Transport = { pull: via('pull') }
  if (spec.push) transport.push = via('push')
  if (spec.digest) transport.digest = via('digest')
  return transport
}

/** Test seams of `hostCore`; the worker file passes none. */
export type HostOptions = {
  /** The library version of this worker file (tests pass another to play an outdated copy). Default `VERSION`. */
  version?: string
  /** The clock of scope leases (the simulator passes its simulated one: a page's `now` cannot cross). Default `Date.now`. */
  now?: () => number
  /** How long this side waits for the page inside a transaction, given the page's `applyTimeout`. Default: that value. */
  applyTimeout?: (page: number) => number
}

/** Serves one core over `port`: created by the `init` call, closed with the port. */
export function hostCore(port: Port, o: HostOptions = {}): void {
  const version = o.version ?? VERSION
  const now = o.now ?? Date.now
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
    init({ version: pageVersion, config, mutations, transport, applyTimeout }: InitPayload) {
      if (core) throw new SyncError('bad_request', 'the worker is already initialised')
      if (pageVersion !== version) {
        throw new SyncError('bad_request', `worker file version ${version} does not match the library version ${pageVersion}: update the copied worker file`)
      }
      applier = remoteApplier(channel, mutations, () => o.applyTimeout?.(applyTimeout) ?? applyTimeout)
      core = createCore(
        config,
        { transport: workerTransport(channel, transport, config.requestTimeout), applier, now },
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
  channel.on('kick', (payload?: { now?: true }) => core?.kick(payload?.now))
  port.onClose?.(() => {
    applier?.gone()
    core?.close().catch(() => {})
  })
}
