export type Doc = { _id: string } & Record<string, unknown>
export type Change<T extends Doc = Doc> = { id: string; doc: T } | { id: string; deleted: true }
export type StreamKey = { collection: string; scope: string | null }
export type StreamRequest = StreamKey & { checkpoint: unknown }
/** The wire protocol version this library speaks; a server answers `upgrade_required` to a request with a lower one. */
export const PROTOCOL = 2
/** What every pull, push and digest request tells the server: the protocol version and the app's own version string. */
export type Hello = { v: number; app?: string }
export type PullRequest = Hello & { clientId: string; limit: number; streams: StreamRequest[] }
export type StreamResponse = {
  changes: Change[]
  checkpoint: unknown
  hasMore: boolean
  /**
   * The highest ack this stream may take when it drains on this page, if lower than the response's
   * `ackedThrough`: the page went on from a read whose ack was lower (see `ackedThrough` in a source pull).
   */
  ackCap?: number
  reset?: boolean
  error?: { code: string; message: string }
}
export type PullResponse = { ackedThrough: number; streams: StreamResponse[] }
export type BucketDigest = { count: number; hash: string }
/**
 * One doc in a digest: its id, with the change number of its last write when the source has numbers. The
 * device lists its own rows the same way, with each row's `_n`.
 */
export type DigestId = string | { id: string; n: number }
/**
 * `token`: the stream's stored checkpoint, opaque to the client. The source reads its consistency token from it,
 * so the id list is never older than what the stream already read (an id the device holds is not missing from it).
 */
export type DigestRequest = Hello & StreamKey & { want: 'total' | 'buckets' | { ids: string[] }; token?: unknown }
export type DigestResponse = {
  total: BucketDigest
  buckets?: Record<string, BucketDigest>
  ids?: Record<string, DigestId[]>
}
export type Signal = { collection?: string }

export type PushRequest = Hello & { clientId: string; seq: number; name: string; args: unknown; cancel?: true; online?: true }
/** `tooLarge`: the result was not stored: longer than `limits.result` or not encodable. */
export type PushResponse = { ok: true; result?: unknown; tooLarge?: true } | { cancelled: true }
export type Reason = { code: string; message: string }

/** Thrown by a transport's `push` when the server rejects a mutation for good. */
export class SyncRejected extends Error {
  constructor(public reason: Reason) {
    super(reason.message)
    this.name = 'SyncRejected'
  }
}

export interface Transport {
  pull(req: PullRequest): Promise<PullResponse>
  /** Sends one queued mutation. Throws `SyncRejected` when the server rejects it. */
  push?(req: PushRequest): Promise<PushResponse>
  digest?(req: DigestRequest): Promise<DigestResponse>
  onSignal?(cb: (signal?: Signal) => void): () => void
}

/**
 * A transport as the replication and write code calls it: without the handshake, which the core adds to every
 * request in one place (see `createCore`). A `Transport` is accepted wherever a `ClientTransport` is.
 */
export interface ClientTransport {
  pull(req: Omit<PullRequest, keyof Hello>): Promise<PullResponse>
  push?(req: Omit<PushRequest, keyof Hello>): Promise<PushResponse>
  digest?(req: Omit<DigestRequest, keyof Hello>): Promise<DigestResponse>
}

export type SyncErrorCode =
  | 'unauthorized'
  | 'bad_request'
  | 'unknown_collection'
  | 'invalid_scope'
  | 'limit_exceeded'
  | 'reactive_context_required'
  | 'not_available'
  | 'closed'
  | 'retry'
  | 'busy'
  | 'offline'
  | 'outcome_unknown'
  | 'result_too_large'
  | 'internal'
  | 'upgrade_required'
  /** Docs of the collection carry tags of another rules version: nothing is read until `retag()` ran. */
  | 'stale_rules'

export class SyncError extends Error {
  constructor(
    public code: SyncErrorCode,
    message?: string,
  ) {
    super(message ?? code)
    this.name = 'SyncError'
  }
}
