import { bucketOf, digestIds, idOf } from '../digest'
import { decode, encode } from '../wire'
import { crudHandlers } from './crud'
import type { Journal, Outcome } from './journal'
import {
  PROTOCOL,
  SyncError,
  SyncRejected,
  type DigestId,
  type DigestRequest,
  type Doc,
  type DigestResponse,
  type PullRequest,
  type PullResponse,
  type PushRequest,
  type PushResponse,
  type Reason,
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
export type { DigestId, PushRequest, PushResponse, Reason } from '../protocol'
export type { SyncErrorCode } from '../protocol'

/**
 * Where one collection's data comes from. Must never reveal ids the caller cannot see.
 * `memo` is one object per server request, shared by every source call it makes: a key for caching
 * per-request work such as the caller's access list. Absent when a source is called directly.
 */
export interface Source<Ctx> {
  /**
   * `ackedThrough`: the client's last finished mutation as read before this query (0 without a journal).
   * A source that pages on from a position read in an earlier request returns `ackCap`, the ack read
   * before that earlier request: a write that finished later may sit before the position, unread.
   */
  pull(
    ctx: Ctx,
    req: { scope: string | null; checkpoint: unknown; limit: number; memo?: object; ackedThrough?: number },
  ): Promise<StreamResponse>
  /**
   * Ids visible to `ctx` in `scope` right now; enables reconciliation via `digest`. A source whose docs carry a
   * change number `_n` lists each id with it (`{ id, n }`, the number the doc is delivered with): the device
   * hashes its rows with their `_n`, so a plain id against a numbered row reads as a difference every time.
   * `checkpoint` is the stream's stored checkpoint (absent or anything else when the client has none): a source
   * whose checkpoint carries a consistency token reads no older than it.
   */
  ids?(ctx: Ctx, req: { scope: string | null; memo?: object; checkpoint?: unknown }): AsyncIterable<DigestId>
  /** Enables the built-in CRUD mutations `<collection>/insert|update|remove` for this source. */
  write?: SourceWrite<Ctx>
}

/**
 * The writes behind the built-in CRUD mutations. The server checks the arguments and the update modifier
 * (operators, `_id` and `protectedFields`) before calling these. Throw `SyncRejected` to reject a write for good.
 * - `insert`: a doc with this `_id` that the caller can see → success without effect; one it cannot see →
 *   `SyncRejected({ code: 'conflict' })`, the only answer that shows a foreign id exists (ids are random UUIDs).
 * - `update` / `remove`: a doc that is missing or that the caller cannot see → success without effect, the
 *   same answer for both, so a foreign id is never disclosed (and a repeat after execution is harmless).
 * - a write the source's rules forbid → `SyncRejected({ code: 'forbidden' })`.
 * `signal` reports the access keys a write touched (none: the whole collection).
 */
export interface SourceWrite<Ctx> {
  /** Top-level fields an update may not name besides `_id`, e.g. the access field and bookkeeping fields. */
  protectedFields: string[]
  insert(ctx: Ctx, doc: Doc, o?: WriteOptions): Promise<void>
  update(ctx: Ctx, id: string, modifier: Record<string, unknown>, o?: WriteOptions): Promise<void>
  remove(ctx: Ctx, id: string, o?: WriteOptions): Promise<void>
}

export interface WriteOptions {
  signal?(keys?: string[]): void
}

/** Identifies one push; stable across retries, so a handler may use it as an idempotency key. */
export type PushInfo = { clientId: string; seq: number }

/** A client mutation's handler. Its resolved value is returned to the caller of an online mutation. */
export type MutationHandler<Ctx> = (ctx: Ctx, args: unknown, info: PushInfo) => Promise<unknown>

/**
 * What `signal` reports: docs of a collection changed (`keys`: the access keys they touched, none: any), or
 * the access of these users changed (`accessChanged`).
 */
export type SignalEvent = { collection: string; keys?: string[] } | { users: string[] }

export interface SyncServerOptions<Ctx> {
  /** The caller's identity, or null when unauthenticated (undefined is treated as null). */
  identify(ctx: Ctx): string | null | Promise<string | null>
  sources: Record<string, Source<Ctx>>
  /** Defaults: 500 streams per request, 500 changes per stream, 5000 changes per request, 16384 characters of an encoded online result. */
  limits?: { streams?: number; perStream?: number; perRequest?: number; result?: number }
  signal?(event: SignalEvent): void
  /** Receives errors that are hidden from the client as `internal`. Default: `console.error`. */
  onError?(error: unknown, info: { collection?: string }): void
  /** Handlers of client mutations by name. A handler that writes through `tracked()` signals by itself. */
  mutations?: Record<string, MutationHandler<Ctx>>
  /** Record of executed mutations; required when `mutations` is given. Enables `ackedThrough` in pull. */
  journal?: Journal
  /** How a handler error ends: `reject` for good, or `retry` later. Default: `SyncRejected` rejects, anything else retries. */
  classify?(error: unknown): 'reject' | 'retry'
  /**
   * Whether this app version may still sync (`app` is what the client was created with, `undefined` when it
   * gave none). `false` answers `upgrade_required`. Called after the protocol version check, before `identify`.
   */
  minApp?(app: string | undefined): boolean
}

export interface SyncServer<Ctx> {
  pull(ctx: Ctx, req: PullRequest): Promise<PullResponse>
  digest(ctx: Ctx, req: DigestRequest): Promise<DigestResponse>
  /** Runs one client mutation at most once per recorded outcome. Throws `SyncRejected` when it is rejected for good. */
  push(ctx: Ctx, req: PushRequest): Promise<PushResponse>
  changed(collection: string, keys?: string[]): void
  /** The access of these users changed (their tags): signals `{ users }`; an empty list signals nothing, repeats count once. */
  accessChanged(users: string[]): void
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

function validatePush(req: unknown): void {
  if (!isObject(req)) throw new SyncError('bad_request', 'push request must be an object')
  if (typeof req.clientId !== 'string' || req.clientId === '') throw new SyncError('bad_request', 'clientId must be a non-empty string')
  if (!Number.isInteger(req.seq) || (req.seq as number) < 1) throw new SyncError('bad_request', 'seq must be an integer >= 1')
  if (typeof req.name !== 'string') throw new SyncError('bad_request', 'name must be a string')
  if (req.online !== undefined && req.online !== true) throw new SyncError('bad_request', 'online must be true when given')
}

const defaultClassify = (error: unknown): 'reject' | 'retry' => (error instanceof SyncRejected ? 'reject' : 'retry')

/** The response a finished mutation's outcome stands for; an evicted outcome (null) was accepted or is moot. */
function answer(outcome: Outcome | null): PushResponse {
  if (outcome === null) return { ok: true }
  if ('ok' in outcome) {
    if (outcome.tooLarge) return { ok: true, tooLarge: true }
    return outcome.result === undefined ? { ok: true } : { ok: true, result: decode(outcome.result) }
  }
  if ('cancelled' in outcome) return { cancelled: true }
  throw new SyncRejected(outcome.rejected)
}

/** A stateless sync server: routes each stream of a request to its collection's source. */
export function createSyncServer<Ctx>(options: SyncServerOptions<Ctx>): SyncServer<Ctx> {
  const maxStreams = options.limits?.streams ?? 500
  const perStream = options.limits?.perStream ?? 500
  const perRequest = options.limits?.perRequest ?? 5000
  const maxResult = options.limits?.result ?? 16_384
  if (!Number.isInteger(maxResult) || maxResult < 1) throw new Error('createSyncServer: limits.result must be a positive integer')

  const onError = options.onError ?? ((error: unknown) => console.error(error))
  const { journal } = options
  const classify = options.classify ?? defaultClassify
  if (options.mutations && !journal) throw new Error('createSyncServer: mutations need a journal')
  const changed = (collection: string, keys?: string[]) => options.signal?.(keys ? { collection, keys } : { collection })
  // A user mutation named like a built-in CRUD one wins: it is spread last.
  const mutations: Record<string, MutationHandler<Ctx>> = {
    ...crudHandlers(options.sources, changed),
    ...options.mutations,
  }

  /**
   * A request from a client older than this server accepts is answered `upgrade_required` before any work is
   * done for it: no identity check, no source or handler call. Not an object: left to the request validation.
   */
  function checkHello(req: unknown): void {
    if (!isObject(req)) return
    const { v, app } = req
    if (!(Number.isInteger(v) && (v as number) >= PROTOCOL)) throw new SyncError('upgrade_required', 'this client speaks an older protocol; update the app')
    if (app !== undefined && typeof app !== 'string') throw new SyncError('bad_request', 'app must be a string')
    if (options.minApp?.(app) === false) throw new SyncError('upgrade_required', 'this app version is no longer supported; update the app')
  }

  /** The caller's owner id; unauthenticated callers are refused. */
  async function authorize(ctx: Ctx): Promise<string> {
    const owner = await options.identify(ctx)
    if (owner == null) throw new SyncError('unauthorized')
    return owner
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
  async function pullStream(ctx: Ctx, s: StreamRequest, limit: number, memo: object, ackedThrough: number): Promise<StreamResponse> {
    try {
      return await sourceOf(s.collection).pull(ctx, { scope: s.scope, checkpoint: s.checkpoint, limit, memo, ackedThrough })
    } catch (err) {
      const { code, message } = exposed(err, s.collection)
      return { changes: [], checkpoint: s.checkpoint, hasMore: false, error: { code, message } }
    }
  }

  return {
    async pull(ctx, req) {
      checkHello(req)
      const owner = await authorize(ctx)
      validatePull(req)
      if (req.streams.length > maxStreams) {
        throw new SyncError('limit_exceeded', `at most ${maxStreams} streams per request`)
      }
      if (!Number.isInteger(req.limit) || req.limit <= 0) {
        throw new SyncError('bad_request', 'limit must be a positive integer')
      }
      if (journal && (typeof req.clientId !== 'string' || req.clientId === '')) {
        throw new SyncError('bad_request', 'clientId must be a non-empty string')
      }
      const limit = Math.min(req.limit, perStream)
      const read = async (ackedThrough: number): Promise<StreamResponse[]> => {
        const memo = {}
        const streams: StreamResponse[] = []
        let delivered = 0
        for (let i = 0; i < req.streams.length; i += BATCH) {
          const batch = req.streams.slice(i, i + BATCH)
          if (delivered >= perRequest) {
            streams.push(...batch.map((s) => ({ changes: [], checkpoint: s.checkpoint, hasMore: true })))
            continue
          }
          const results = await Promise.all(batch.map((s) => pullStream(ctx, s, limit, memo, ackedThrough)))
          for (const r of results) delivered += r.changes.length
          streams.push(...results)
        }
        return streams
      }
      if (!journal) return { ackedThrough: 0, streams: await read(0) }
      // A handler writes before its finish is recorded: while a mutation of this client runs, its effect may
      // be in the pages but not in the ack, so the client waits (a claim begun during the query counts too).
      const idle = async () => {
        if ((await journal.running(req.clientId, owner)) !== undefined) {
          throw new SyncError('busy', 'a mutation of this client is still running')
        }
      }
      // The ack covers the pages: no claim before or after the sources, and `lastSeq` before and after them
      // agrees, so no mutation of this client finished while they ran, and none of a later seq wrote. The pages
      // hold the effect of every mutation up to the ack, as of their read (for a lagged source, see `ackCap`).
      await idle()
      let ackedThrough = await journal.lastSeq(req.clientId, owner)
      for (let attempt = 0; ; attempt++) {
        const streams = await read(ackedThrough)
        // The claim first: one still running is busy; one finished before or in between moves `lastSeq`; one
        // begun after this check wrote nothing the pages could hold.
        await idle()
        const after = await journal.lastSeq(req.clientId, owner)
        if (after === ackedThrough) return { ackedThrough, streams }
        // Still moving after three re-runs: no page is stamped with an ack that does not cover it, so none goes out.
        if (attempt === 3) throw new SyncError('busy', 'a mutation of this client keeps finishing during the read')
        ackedThrough = after
      }
    },

    async digest(ctx, req) {
      checkHello(req)
      await authorize(ctx)
      validateDigest(req)
      const source = sourceOf(req.collection)
      if (!source.ids) throw new SyncError('not_available', `${req.collection} cannot list ids`)
      const ids: DigestId[] = []
      try {
        for await (const id of source.ids(ctx, { scope: req.scope, memo: {}, checkpoint: req.token })) ids.push(id)
      } catch (err) {
        throw exposed(err, req.collection)
      }
      const { total, buckets } = digestIds(ids)
      if (req.want === 'total') return { total }
      if (req.want === 'buckets') return { total, buckets }
      const byBucket: Record<string, DigestId[]> = {}
      for (const key of req.want.ids) {
        if (!/^[0-9a-f]{2}$/.test(key)) throw new SyncError('bad_request', `not a bucket key: ${key}`)
        byBucket[key] = []
      }
      for (const id of ids) byBucket[bucketOf(idOf(id))]?.push(id)
      return { total, ids: byBucket }
    },

    async push(ctx, req) {
      checkHello(req)
      const owner = await authorize(ctx)
      validatePush(req)
      if (!journal) throw new SyncError('not_available', 'this server accepts no mutations')
      const { clientId, seq, name } = req
      const begin = await journal.begin(clientId, owner, seq)
      if (begin.state === 'foreign') throw new SyncError('unauthorized', 'client belongs to another owner')
      if (begin.state === 'busy') throw new SyncError('busy', 'this mutation is still running')
      if (begin.state === 'done') return answer(begin.outcome)

      if (req.cancel === true) {
        await journal.finish(clientId, seq, { cancelled: true })
        return { cancelled: true }
      }
      const handler = Object.hasOwn(mutations, name) ? mutations[name] : undefined
      if (!handler) {
        const reason: Reason = { code: 'unknown_mutation', message: `unknown mutation: ${name}` }
        await journal.finish(clientId, seq, { rejected: reason })
        throw new SyncRejected(reason)
      }
      let value: unknown
      try {
        value = await handler(ctx, req.args, { clientId, seq })
      } catch (err) {
        // A classify that throws is no verdict: the claim must not stay held, so it counts as a retry.
        let verdict: 'reject' | 'retry' = 'retry'
        try {
          verdict = classify(err)
        } catch (classifyError) {
          onError(classifyError, {})
        }
        if (verdict === 'reject') {
          const reason: Reason =
            err instanceof SyncRejected
              ? err.reason
              : { code: 'rejected', message: err instanceof Error ? err.message : String(err) }
          await journal.finish(clientId, seq, { rejected: reason })
          throw new SyncRejected(reason)
        }
        await journal.release(clientId, seq)
        onError(err, {})
        throw new SyncError('retry')
      }
      // Only an online push has a caller waiting for the value; `undefined` means no result.
      let outcome: Outcome = { ok: true }
      if (req.online === true && value !== undefined) {
        let encoded: unknown
        let failure: unknown
        try {
          encoded = encode(value)
        } catch (err) {
          failure = err
        }
        if (typeof encoded !== 'string') {
          // The effect stands: record it as done and tell the caller the value is missing.
          outcome = { ok: true, tooLarge: true }
          onError(new Error(`result of ${name} could not be encoded`, { cause: failure }), {})
        } else if (encoded.length > maxResult) {
          outcome = { ok: true, tooLarge: true }
          onError(new Error(`result of ${name} is longer than ${maxResult}`), {})
        } else {
          outcome = { ok: true, result: encoded }
        }
      }
      try {
        await journal.finish(clientId, seq, outcome)
      } catch (err) {
        // The effect stands; a journal that cannot store the result (a document size limit) records it as
        // done without the value. A second failure propagates as any other journal failure.
        if (!('result' in outcome)) throw err
        onError(err, {})
        outcome = { ok: true, tooLarge: true }
        await journal.finish(clientId, seq, outcome)
      }
      // No signal here: handlers that write through `tracked()` signal their collections themselves.
      return answer(outcome)
    },

    changed,

    accessChanged(users) {
      const unique = [...new Set(users)]
      if (unique.length > 0) options.signal?.({ users: unique })
    },
  }
}
