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
export function inProcessWorker(o: { version?: string } = {}): WorkerLike & { kill(): void; faults: Faults } {
  const faults: Faults = {}
  const { a, b, kill } = memoryPorts()
  const page = faulty(a, () => faults.page)
  hostCore(faulty(b, () => faults.worker), o.version)
  const post = (message: unknown) => page.post(message)
  // One entry per (type, callback): `error` and `messageerror` fire when the worker dies, like a real Worker.
  const listeners = new Map<string, () => void>()
  const key = (type: string, cb: object) => `${type}:${keys.get(cb) ?? (keys.set(cb, ++seq), seq)}`
  const keys = new WeakMap<object, number>()
  let seq = 0
  return {
    faults,
    kill: () => kill('a'),
    postMessage: post,
    addEventListener(type, cb) {
      const k = key(type, cb)
      if (listeners.has(k)) return
      listeners.set(k, type === 'message' ? page.listen((data) => cb({ data })) : type === 'error' ? page.onClose!(() => cb({ data: undefined })) : () => {})
    },
    removeEventListener(type, cb) {
      const k = key(type, cb)
      listeners.get(k)?.()
      listeners.delete(k)
    },
    terminate: () => page.close(),
  }
}
