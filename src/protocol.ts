export type Doc = { _id: string } & Record<string, unknown>
export type Change<T extends Doc = Doc> = { id: string; doc: T } | { id: string; deleted: true }
export type StreamKey = { collection: string; scope: string | null }
export type StreamRequest = StreamKey & { checkpoint: unknown }
export type PullRequest = { clientId: string; limit: number; streams: StreamRequest[] }
export type StreamResponse = {
  changes: Change[]
  checkpoint: unknown
  hasMore: boolean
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

export interface Transport {
  pull(req: PullRequest): Promise<PullResponse>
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
