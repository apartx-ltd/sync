import { SyncError, SyncRejected, type SyncErrorCode } from '../protocol'

/**
 * One end of a message channel; a Worker and `self` in a worker both fit after `portOf`.
 * `onClose` is optional: ports that can learn of the other side going away (memoryPorts) implement
 * it so `rpc` rejects pending calls; `portOf` implements it from the Worker's `error` and `messageerror`
 * (the page side only). `cb` gets a human-readable reason when there is one.
 */
export interface Port {
  post(message: unknown): void
  listen(cb: (message: unknown) => void): () => void
  close(): void
  onClose?(cb: (reason?: string) => void): () => void
}

/** What of an `ErrorEvent` / `MessageEvent` the port reads. */
type PortEvent = { data?: unknown; message?: string; filename?: string; lineno?: number }

/** The reason of an `error` event: its message, with `filename:line` when present. */
function describe(type: 'error' | 'messageerror', e: PortEvent): string {
  if (type === 'messageerror') return 'the worker sent a message the page could not read'
  const where = e.filename ? ` (${e.filename}${e.lineno ? `:${e.lineno}` : ''})` : ''
  return `${e.message || 'uncaught error in the worker'}${where}`
}

/**
 * `watch: false` leaves out `onClose`: in a worker, `error` on `self` is the worker's own uncaught error,
 * not the page going away.
 */
export function portOf(
  target: {
    postMessage(m: unknown): void
    addEventListener(t: 'message' | 'error' | 'messageerror', cb: (e: PortEvent) => void): void
    removeEventListener(t: 'message' | 'error' | 'messageerror', cb: (e: PortEvent) => void): void
    terminate?(): void
  },
  o: { watch?: boolean } = {},
): Port {
  const port: Port = {
    post: (message) => target.postMessage(message),
    listen(cb) {
      const handler = (e: PortEvent) => cb(e.data)
      target.addEventListener('message', handler)
      return () => target.removeEventListener('message', handler)
    },
    close: () => target.terminate?.(),
    // A Worker that fails to load or throws fires `error`; one that cannot read a message, `messageerror`.
    // Either way the other side cannot be relied on any more.
    onClose(cb) {
      const onError = (e: PortEvent) => cb(describe('error', e))
      const onMessageError = (e: PortEvent) => cb(describe('messageerror', e))
      target.addEventListener('error', onError)
      target.addEventListener('messageerror', onMessageError)
      return () => {
        target.removeEventListener('error', onError)
        target.removeEventListener('messageerror', onMessageError)
      }
    },
  }
  if (o.watch === false) delete port.onClose
  return port
}

export interface Rpc {
  /** Calls `method` on the other side; rejects with its error, with `closed` when the port closed, with `internal` after `timeout` ms. */
  call<T = unknown>(method: string, args?: unknown, o?: { timeout?: number }): Promise<T>
  /** Serves calls of the other side; an unknown method answers `bad_request`. */
  serve(methods: Record<string, (args: any) => unknown | Promise<unknown>>): void
  /** Fire-and-forget. */
  emit(event: string, payload?: unknown): void
  on(event: string, cb: (payload: any) => void): () => void
  close(): void
}

type WireError = { kind: 'sync'; code: string; message: string } | { kind: 'rejected'; reason: { code: string; message: string } }
type Wire =
  | { $rpc: 1; t: 'call'; id: number; method: string; args: unknown }
  | { $rpc: 1; t: 'ok'; id: number; value: unknown }
  | { $rpc: 1; t: 'err'; id: number; error: WireError }
  | { $rpc: 1; t: 'evt'; event: string; payload: unknown }

function encodeError(e: unknown): WireError {
  if (e instanceof SyncRejected) return { kind: 'rejected', reason: { code: e.reason.code, message: e.reason.message } }
  if (e instanceof SyncError) return { kind: 'sync', code: e.code, message: e.message }
  return { kind: 'sync', code: 'internal', message: e instanceof Error ? e.message : String(e) }
}

function decodeError(w: WireError): Error {
  if (w.kind === 'rejected') return new SyncRejected(w.reason)
  return new SyncError(w.code as SyncErrorCode, w.message)
}

const isWire = (m: unknown): m is Wire => typeof m === 'object' && m !== null && (m as { $rpc?: unknown }).$rpc === 1

export function rpc(port: Port): Rpc {
  let closed = false
  let nextId = 1
  let methods: Record<string, (args: any) => unknown | Promise<unknown>> = {}
  const pending = new Map<number, { resolve(v: unknown): void; reject(e: unknown): void; timer?: ReturnType<typeof setTimeout> }>()
  const listeners = new Map<string, Set<(payload: any) => void>>()

  const failAll = () => {
    for (const p of pending.values()) {
      if (p.timer) clearTimeout(p.timer)
      p.reject(new SyncError('closed', 'port closed'))
    }
    pending.clear()
  }
  const shut = () => {
    if (closed) return
    closed = true
    stop()
    stopClose?.()
    failAll()
  }

  const answer = async (msg: Extract<Wire, { t: 'call' }>) => {
    let reply: Wire
    try {
      const fn = Object.hasOwn(methods, msg.method) ? methods[msg.method] : undefined
      if (!fn) throw new SyncError('bad_request', `unknown method ${msg.method}`)
      reply = { $rpc: 1, t: 'ok', id: msg.id, value: await fn(msg.args) }
    } catch (e) {
      reply = { $rpc: 1, t: 'err', id: msg.id, error: encodeError(e) }
    }
    if (closed) return
    try {
      port.post(reply)
    } catch (e) {
      // The result was not cloneable (or the port died): tell the caller instead of leaving it hanging.
      try {
        port.post({ $rpc: 1, t: 'err', id: msg.id, error: encodeError(new SyncError('internal', `result not transferable: ${e instanceof Error ? e.message : String(e)}`)) })
      } catch {
        /* port gone */
      }
    }
  }

  const stop = port.listen((raw) => {
    if (closed || !isWire(raw)) return
    if (raw.t === 'call') void answer(raw)
    else if (raw.t === 'evt') {
      for (const cb of [...(listeners.get(raw.event) ?? [])]) {
        try {
          cb(raw.payload)
        } catch {
          /* one listener's failure must not reach the others */
        }
      }
    } else {
      const p = pending.get(raw.id)
      if (!p) return // late or unknown answer
      pending.delete(raw.id)
      if (p.timer) clearTimeout(p.timer)
      if (raw.t === 'ok') p.resolve(raw.value)
      else p.reject(decodeError(raw.error))
    }
  })
  const stopClose = port.onClose?.(shut)

  return {
    call<T = unknown>(method: string, args?: unknown, o?: { timeout?: number }): Promise<T> {
      if (closed) return Promise.reject(new SyncError('closed', 'port closed'))
      return new Promise<T>((resolve, reject) => {
        const id = nextId++
        try {
          port.post({ $rpc: 1, t: 'call', id, method, args } satisfies Wire)
        } catch (e) {
          reject(new SyncError('bad_request', `cannot send ${method}: ${e instanceof Error ? e.message : String(e)}`))
          return
        }
        const entry: { resolve(v: unknown): void; reject(e: unknown): void; timer?: ReturnType<typeof setTimeout> } = {
          resolve: resolve as (v: unknown) => void,
          reject,
        }
        if (o?.timeout !== undefined) {
          entry.timer = setTimeout(() => {
            pending.delete(id)
            reject(new SyncError('internal', `${method} timed out after ${o.timeout} ms`))
          }, o.timeout)
        }
        pending.set(id, entry)
      })
    },
    serve(m) {
      methods = m
    },
    emit(event, payload) {
      if (closed) return
      try {
        port.post({ $rpc: 1, t: 'evt', event, payload } satisfies Wire)
      } catch (e) {
        throw new SyncError('bad_request', `cannot emit ${event}: ${e instanceof Error ? e.message : String(e)}`)
      }
    },
    on(event, cb) {
      let set = listeners.get(event)
      if (!set) listeners.set(event, (set = new Set()))
      set.add(cb)
      return () => {
        set.delete(cb)
      }
    },
    close() {
      if (closed) return
      shut()
      port.close()
    },
  }
}

/** Two connected ports in one process: messages are cloned (`structuredClone`) and delivered in order, each in its own microtask. */
export function memoryPorts(o?: { fault?(message: unknown, from: 'a' | 'b'): 'drop' | 'deliver' }): { a: Port; b: Port; kill(side: 'a' | 'b'): void } {
  let dead = false
  const inbox = { a: new Set<(m: unknown) => void>(), b: new Set<(m: unknown) => void>() }
  const closers = new Set<() => void>()

  const kill = () => {
    if (dead) return
    dead = true
    inbox.a.clear()
    inbox.b.clear()
    for (const cb of [...closers]) cb()
    closers.clear()
  }
  const make = (self: 'a' | 'b', other: 'a' | 'b'): Port => ({
    post(message) {
      if (dead) return
      const copy = structuredClone(message) // throws DataCloneError synchronously, like postMessage
      if (o?.fault?.(message, self) === 'drop') return
      queueMicrotask(() => {
        if (dead) return
        for (const cb of [...inbox[other]]) cb(copy)
      })
    },
    listen(cb) {
      inbox[self].add(cb)
      return () => inbox[self].delete(cb)
    },
    close: kill,
    onClose(cb) {
      if (dead) {
        // Already gone (killed before this side attached): tell it, as a Worker that failed to start does.
        queueMicrotask(cb)
        return () => {}
      }
      closers.add(cb)
      return () => closers.delete(cb)
    },
  })
  return { a: make('a', 'b'), b: make('b', 'a'), kill }
}
