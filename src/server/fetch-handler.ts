import { decode, encode } from '../wire'
import { SyncError, SyncRejected, type DigestRequest, type PullRequest, type PushRequest } from '../protocol'
import type { SyncServer } from './index'

export interface FetchHandlerOptions<Ctx> {
  /** The caller's context, or null when unauthenticated. A throw is reported and answered as 500. */
  authenticate(request: Request): Promise<Ctx | null> | Ctx | null
  /** Receives exceptions hidden from the client as `internal`. Default: `console.error`. */
  onError?(error: unknown): void
}

const STATUS = new Map<string, number>([
  ['unauthorized', 401],
  ['rejected', 409],
  ['retry', 503],
  ['busy', 503],
  // A server-side condition (docs tagged under other rules): the client retries later, after retag().
  ['stale_rules', 503],
  ['upgrade_required', 426],
  ['internal', 500],
])

function json(status: number, body: unknown): Response {
  return new Response(encode(body), { status, headers: { 'content-type': 'application/json' } })
}

function failure(code: string, message: string, extra?: Record<string, unknown>): Response {
  return json(STATUS.get(code) ?? 400, {
    error: { code, message: code === 'internal' ? 'internal error' : message },
    ...extra,
  })
}

/** Adapts a sync server to the Fetch API: `POST { op: 'pull' | 'digest' | 'push', req }` → JSON. */
export function fetchHandler<Ctx>(
  server: SyncServer<Ctx>,
  options: FetchHandlerOptions<Ctx>,
): (request: Request) => Promise<Response> {
  const onError = options.onError ?? ((error: unknown) => console.error(error))
  const hidden = () => failure('internal', 'internal error')

  return async (request) => {
    if (request.method !== 'POST') {
      const res = failure('bad_request', 'method not allowed')
      return new Response(res.body, { status: 405, headers: { 'content-type': 'application/json', allow: 'POST' } })
    }

    let ctx: Ctx | null
    try {
      ctx = await options.authenticate(request)
    } catch (err) {
      onError(err)
      return hidden()
    }
    if (ctx == null) return failure('unauthorized', 'unauthorized')

    let body: { op?: unknown; req?: unknown }
    try {
      const parsed = decode(await request.text())
      if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('not an object')
      body = parsed
    } catch {
      return failure('bad_request', 'malformed request body')
    }
    if (body.op !== 'pull' && body.op !== 'digest' && body.op !== 'push') return failure('bad_request', 'unknown op')
    if (body.req === null || typeof body.req !== 'object') return failure('bad_request', 'missing req')

    try {
      const result =
        body.op === 'pull'
          ? await server.pull(ctx, body.req as PullRequest)
          : body.op === 'push'
            ? await server.push(ctx, body.req as PushRequest)
            : await server.digest(ctx, body.req as DigestRequest)
      return json(200, result)
    } catch (err) {
      if (err instanceof SyncRejected) return failure('rejected', err.reason.message, { reason: err.reason })
      if (err instanceof SyncError) return failure(err.code, err.message)
      onError(err)
      return hidden()
    }
  }
}
