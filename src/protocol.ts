export type Doc = { _id: string } & Record<string, unknown>
export type Change<T extends Doc = Doc> = { id: string; doc: T } | { id: string; deleted: true }
export type StreamKey = { collection: string; scope: string | null }
export type StreamRequest = StreamKey & { checkpoint: unknown }
export type PullRequest = { clientId: string; limit: number; streams: StreamRequest[] }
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
export type DigestRequest = StreamKey & { want: 'total' | 'buckets' | { ids: string[] } }
export type DigestResponse = {
  total: BucketDigest
  buckets?: Record<string, BucketDigest>
  ids?: Record<string, string[]>
}
export type Signal = { collection?: string }

export type PushRequest = { clientId: string; seq: number; name: string; args: unknown; cancel?: true; online?: true }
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

export class SyncError extends Error {
  constructor(
    public code: SyncErrorCode,
    message?: string,
  ) {
    super(message ?? code)
    this.name = 'SyncError'
  }
}
