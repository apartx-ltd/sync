import { decode, encode } from './wire'
import {
  SyncError,
  type DigestRequest,
  type DigestResponse,
  type PullRequest,
  type PullResponse,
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
  'internal',
])

function errorFrom(status: number, text: string): SyncError {
  const fallback = new SyncError('bad_request', `HTTP ${status}`)
  let body: unknown
  try {
    body = decode(text)
  } catch {
    return fallback
  }
  const error = (body as { error?: { code?: unknown; message?: unknown } } | null)?.error
  if (error === null || typeof error !== 'object') return fallback
  const code = typeof error.code === 'string' && CODES.has(error.code) ? (error.code as SyncErrorCode) : 'internal'
  return new SyncError(
    code,
    code === 'internal' || typeof error.message !== 'string' ? 'internal error' : error.message,
  )
}

/** A transport that talks to `fetchHandler` over HTTP. Pull-only: there is no `onSignal`. */
export function httpTransport(options: HttpTransportOptions): Transport {
  const doFetch = options.fetch ?? ((input, init) => fetch(input, init))
  const timeout = options.timeout ?? 30_000
  if (!Number.isFinite(timeout) || timeout <= 0 || timeout > 2_147_483_647) {
    throw new SyncError('bad_request', 'timeout must be a positive number of at most 2147483647 ms')
  }

  async function call<T>(op: 'pull' | 'digest', req: PullRequest | DigestRequest): Promise<T> {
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
      if (!response.ok) throw errorFrom(response.status, text)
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

  return {
    pull: (req): Promise<PullResponse> => call('pull', req),
    digest: (req): Promise<DigestResponse> => call('digest', req),
  }
}
