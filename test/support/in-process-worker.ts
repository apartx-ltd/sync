import type { WorkerLike } from '../../src/create-sync'
import { hostCore } from '../../src/worker/host'
import { memoryPorts, type Port } from '../../src/worker/port'

/** What happens to one message: delivered, dropped, or delivered after `delay` ms. */
export type Fault = 'deliver' | 'drop' | { delay: number }
export type Faults = {
  /** Decides the fate of every message the page sends to the worker. */
  page?: (message: any) => Fault
  /** Decides the fate of every message the worker sends to the page. */
  worker?: (message: any) => Fault
}

/** Whether `message` is the rpc call `method` (and, for `apply.op`, the operation `op`). */
export function isCall(message: any, method: string, op?: string): boolean {
  if (message?.t !== 'call' || message.method !== method) return false
  return op === undefined || message.args?.op === op
}

function faulty(port: Port, fault: () => ((message: unknown) => Fault) | undefined): Port {
  return {
    ...port,
    post(message) {
      const how = fault()?.(message) ?? 'deliver'
      if (how === 'deliver') return port.post(message)
      structuredClone(message) // an uncloneable message still fails at the sender, as postMessage does
      if (how === 'drop') return
      setTimeout(() => port.post(message), how.delay)
    },
  }
}

/**
 * A "worker" in this process: a `memoryPorts` pair with `hostCore` on the far side. Messages are
 * cloned and delivered asynchronously; `faults` drops or delays them; `kill()` ends both sides.
 */
export function inProcessWorker(): WorkerLike & { kill(): void; faults: Faults } {
  const faults: Faults = {}
  const { a, b, kill } = memoryPorts()
  const page = faulty(a, () => faults.page)
  hostCore(faulty(b, () => faults.worker))
  const listeners = new Map<(e: { data: unknown }) => void, () => void>()
  return {
    faults,
    kill: () => kill('a'),
    postMessage: (message) => page.post(message),
    addEventListener(_type, cb) {
      if (!listeners.has(cb)) listeners.set(cb, page.listen((data) => cb({ data })))
    },
    removeEventListener(_type, cb) {
      listeners.get(cb)?.()
      listeners.delete(cb)
    },
    terminate: () => page.close(),
  }
}
