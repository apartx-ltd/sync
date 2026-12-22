import { decode, encode } from './wire'
import {
  SyncError,
  SyncRejected,
  type DigestRequest,
  type DigestResponse,
  type PullRequest,
  type PullResponse,
  type PushRequest,
  type PushResponse,
  type SyncErrorCode,
  type Transport,
} from './protocol'

export interface HttpTransportOptions {
  url: string
  headers?(): Record<string, string> | Promise<Record<string, string>>
  fetch?: typeof fetch
  /** Per-request timeout in ms (default 30000); a timed-out request rejects with `internal`. */
  timeout?: number
}

const CODES: ReadonlySet<string> = new Set<SyncErrorCode>([
  'unauthorized',
  'bad_request',
  'unknown_collection',
  'invalid_scope',
  'limit_exceeded',
  'reactive_context_required',
  'not_available',
  'closed',
  'retry',
  'busy',
  'result_too_large',
  'internal',
  'upgrade_required',
  'stale_rules',
])

function errorFrom(status: number, text: string, op: string): SyncError | SyncRejected {
  const fallback = new SyncError('bad_request', `HTTP ${status}`)
  let body: unknown
  try {
    body = decode(text)
  } catch {
    return fallback
  }
  if (op === 'push' && status === 409) {
    const reason = (body as { reason?: { code?: unknown; message?: unknown } } | null)?.reason
    if (reason !== null && typeof reason === 'object' && typeof reason.code === 'string' && typeof reason.message === 'string') {
      return new SyncRejected({ code: reason.code, message: reason.message })
    }
    return new SyncError('internal', 'internal error')
  }
  const error = (body as { error?: { code?: unknown; message?: unknown } } | null)?.error
  if (error === null || typeof error !== 'object') return fallback
  const code = typeof error.code === 'string' && CODES.has(error.code) ? (error.code as SyncErrorCode) : 'internal'
  return new SyncError(
    code,
    code === 'internal' || typeof error.message !== 'string' ? 'internal error' : error.message,
  )
}

/**
 * Set on the object `httpTransport` returns when it can be rebuilt in a worker (no custom `fetch`): the
 * worker copies `url` and `timeout` and asks this thread for `headers` before every request.
 */
export const HTTP_DESCRIPTOR: unique symbol = Symbol('apartx-sync http transport')
export type HttpDescriptor = { url: string; timeout?: number; headers?: HttpTransportOptions['headers'] }

/** A transport that talks to `fetchHandler` over HTTP. Pull-only: there is no `onSignal`. */
export function httpTransport(options: HttpTransportOptions): Transport {
  const doFetch = options.fetch ?? ((input, init) => fetch(input, init))
  const timeout = options.timeout ?? 30_000
  if (!Number.isFinite(timeout) || timeout <= 0 || timeout > 2_147_483_647) {
    throw new SyncError('bad_request', 'timeout must be a positive number of at most 2147483647 ms')
  }

  async function call<T>(op: 'pull' | 'digest' | 'push', req: PullRequest | DigestRequest | PushRequest): Promise<T> {
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout> | undefined
    let timedOut = false
    const expired = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        timedOut = true
        controller.abort()
        reject(new SyncError('internal', 'request timed out'))
      }, timeout)
    })
    const run = async (): Promise<T> => {
      const extra = (await options.headers?.()) ?? {}
      const response = await doFetch(options.url, {
        method: 'POST',
        headers: { ...extra, 'content-type': 'application/json' },
        body: encode({ op, req }),
        signal: controller.signal,
      })
      const text = await response.text()
      if (!response.ok) throw errorFrom(response.status, text, op)
      return decode(text) as T
    }
    const work = run()
    work.catch(() => {}) // a late rejection after the timeout must not be unhandled
    try {
      return await Promise.race([work, expired])
    } catch (err) {
      if (timedOut) throw new SyncError('internal', 'request timed out')
      throw err
    } finally {
      clearTimeout(timer)
    }
  }

  const transport: Transport = {
    pull: (req): Promise<PullResponse> => call('pull', req),
    push: (req): Promise<PushResponse> => call('push', req),
    digest: (req): Promise<DigestResponse> => call('digest', req),
  }
  // Not enumerable: a wrapper made by spreading this object must not pass for it and be bypassed in a worker.
  if (!options.fetch) {
    const descriptor: HttpDescriptor = { url: options.url, timeout, headers: options.headers }
    Object.defineProperty(transport, HTTP_DESCRIPTOR, { value: descriptor })
  }
  return transport
}
