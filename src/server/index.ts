import { bucketOf, digestIds } from '../digest'
import {
  SyncError,
  type DigestRequest,
  type DigestResponse,
  type PullRequest,
  type PullResponse,
  type StreamRequest,
  type StreamResponse,
} from '../protocol'

export { memorySource } from './memory-source'
export { fetchHandler } from './fetch-handler'
export { memoryJournal } from './journal'
export type { Journal, Outcome, Begin } from './journal'
export type { FetchHandlerOptions } from './fetch-handler'
// Server entries' declarations refer to Doc; without a public re-export it stays in a private chunk.
export type { Doc } from '../protocol'
export { SyncError, SyncRejected } from '../protocol'
export type { PushRequest, PushResponse, Reason } from '../protocol'
export type { SyncErrorCode } from '../protocol'

/**
 * Where one collection's data comes from. Must never reveal ids the caller cannot see.
 * `memo` is one object per server request, shared by every source call it makes: a key for caching
 * per-request work such as the caller's access list. Absent when a source is called directly.
 */
export interface Source<Ctx> {
  pull(ctx: Ctx, req: { scope: string | null; checkpoint: unknown; limit: number; memo?: object }): Promise<StreamResponse>
  /** Ids visible to `ctx` in `scope` right now; enables reconciliation via `digest`. */
  ids?(ctx: Ctx, req: { scope: string | null; memo?: object }): AsyncIterable<string>
}

export interface SyncServerOptions<Ctx> {
  /** The caller's identity, or null when unauthenticated (undefined is treated as null). */
  identify(ctx: Ctx): string | null | Promise<string | null>
  sources: Record<string, Source<Ctx>>
  /** Defaults: 500 streams per request, 500 changes per stream, 5000 changes per request. */
  limits?: { streams?: number; perStream?: number; perRequest?: number }
  signal?(event: { collection: string; keys?: string[] }): void
  /** Receives errors that are hidden from the client as `internal`. Default: `console.error`. */
  onError?(error: unknown, info: { collection?: string }): void
}

export interface SyncServer<Ctx> {
  pull(ctx: Ctx, req: PullRequest): Promise<PullResponse>
  digest(ctx: Ctx, req: DigestRequest): Promise<DigestResponse>
  changed(collection: string, keys?: string[]): void
}

const BATCH = 8

const isObject = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v)

function validateStream(s: unknown): void {
  if (!isObject(s) || typeof s.collection !== 'string' || !(s.scope === null || typeof s.scope === 'string')) {
    throw new SyncError('bad_request', 'malformed stream')
  }
}

function validatePull(req: unknown): void {
  if (!isObject(req) || !Array.isArray(req.streams)) throw new SyncError('bad_request', 'streams must be an array')
  for (const s of req.streams) validateStream(s)
}

function validateDigest(req: unknown): void {
  validateStream(req)
  const want = (req as Record<string, unknown>).want
  if (want === 'total' || want === 'buckets') return
  if (isObject(want) && Array.isArray(want.ids) && want.ids.every((id) => typeof id === 'string')) return
  throw new SyncError('bad_request', 'malformed want')
}

/** A stateless sync server: routes each stream of a request to its collection's source. */
export function createSyncServer<Ctx>(options: SyncServerOptions<Ctx>): SyncServer<Ctx> {
  const maxStreams = options.limits?.streams ?? 500
  const perStream = options.limits?.perStream ?? 500
  const perRequest = options.limits?.perRequest ?? 5000

  const onError = options.onError ?? ((error: unknown) => console.error(error))

  async function authorize(ctx: Ctx): Promise<void> {
    if ((await options.identify(ctx)) == null) throw new SyncError('unauthorized')
  }

  /** SyncErrors reach the client as they are; anything else is reported and hidden as `internal`. */
  function exposed(err: unknown, collection: string): SyncError {
    if (err instanceof SyncError) return err
    onError(err, { collection })
    return new SyncError('internal', 'internal error')
  }

  function sourceOf(collection: string): Source<Ctx> {
    const source = Object.hasOwn(options.sources, collection) ? options.sources[collection] : undefined
    if (!source) throw new SyncError('unknown_collection', `unknown collection: ${collection}`)
    return source
  }

  /** Fails this stream only, an unknown collection included. */
  async function pullStream(ctx: Ctx, s: StreamRequest, limit: number, memo: object): Promise<StreamResponse> {
    try {
      return await sourceOf(s.collection).pull(ctx, { scope: s.scope, checkpoint: s.checkpoint, limit, memo })
    } catch (err) {
      const { code, message } = exposed(err, s.collection)
      return { changes: [], checkpoint: s.checkpoint, hasMore: false, error: { code, message } }
    }
  }

  return {
    async pull(ctx, req) {
      await authorize(ctx)
      validatePull(req)
      if (req.streams.length > maxStreams) {
        throw new SyncError('limit_exceeded', `at most ${maxStreams} streams per request`)
      }
      if (!Number.isInteger(req.limit) || req.limit <= 0) {
        throw new SyncError('bad_request', 'limit must be a positive integer')
      }
      const memo = {}
      const limit = Math.min(req.limit, perStream)
      const streams: StreamResponse[] = []
      let delivered = 0
      for (let i = 0; i < req.streams.length; i += BATCH) {
        const batch = req.streams.slice(i, i + BATCH)
        if (delivered >= perRequest) {
          streams.push(...batch.map((s) => ({ changes: [], checkpoint: s.checkpoint, hasMore: true })))
          continue
        }
        const results = await Promise.all(batch.map((s) => pullStream(ctx, s, limit, memo)))
        for (const r of results) delivered += r.changes.length
        streams.push(...results)
      }
      return { ackedThrough: 0, streams }
    },

    async digest(ctx, req) {
      await authorize(ctx)
      validateDigest(req)
      const source = sourceOf(req.collection)
      if (!source.ids) throw new SyncError('not_available', `${req.collection} cannot list ids`)
      const ids: string[] = []
      try {
        for await (const id of source.ids(ctx, { scope: req.scope, memo: {} })) ids.push(id)
      } catch (err) {
        throw exposed(err, req.collection)
      }
      const { total, buckets } = digestIds(ids)
      if (req.want === 'total') return { total }
      if (req.want === 'buckets') return { total, buckets }
      const byBucket: Record<string, string[]> = {}
      for (const key of req.want.ids) {
        if (!/^[0-9a-f]{2}$/.test(key)) throw new SyncError('bad_request', `not a bucket key: ${key}`)
        byBucket[key] = []
      }
      for (const id of ids) byBucket[bucketOf(id)]?.push(id)
      return { total, ids: byBucket }
    },

    changed(collection, keys) {
      options.signal?.(keys ? { collection, keys } : { collection })
    },
  }
}
