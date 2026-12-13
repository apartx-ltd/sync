import type { CoreConfig } from '../core'
import { SyncError, SyncRejected, type Doc, type Reason, type SyncErrorCode } from '../protocol'

// The channel between the page and the worker, on top of `rpc`. Shared by both sides; imports no writer.
//   page → worker calls: `init`, one per `Core` method, and `apply.op` / `apply.done` / `apply.fail` of a run.
//   page → worker event: `kick` (`{ now: true }`: at once, for the tab coming back; otherwise debounced like a signal).
//   worker → page events: `status`, `stale`, `apply` (a run starts).
//   worker → page calls: `transport.pull|push|digest`, `headers` — each answers `Settled`.

/** What the worker knows of a mutation: no functions cross. */
export type MutationSpec = { name: string; apply: boolean; online: boolean }

/** `http`: the worker rebuilds `httpTransport`; `page`: it calls the page's transport (whose signal stays on the page). */
export type TransportSpec =
  | { kind: 'http'; url: string; timeout?: number; headers: boolean }
  | { kind: 'page'; push: boolean; digest: boolean }

export type InitPayload = { version: string; config: CoreConfig; mutations: MutationSpec[]; transport: TransportSpec; applyTimeout: number }

/** An error as data: `plain` is any error that is neither a `SyncError` nor a `SyncRejected`. */
export type ErrorData = { kind: 'sync'; code: SyncErrorCode; message: string } | { kind: 'rejected'; reason: Reason } | { kind: 'plain'; message: string }

/** A read or write of `apply`, executed by the worker inside its transaction. */
export type OpRequest =
  | { op: 'get'; collection: string; id: string }
  | { op: 'all'; collection: string }
  | { op: 'put'; collection: string; doc: Doc }
  | { op: 'remove'; collection: string; id: string }
export type ApplyOp = { run: number } & OpRequest

/**
 * How a run failed on the page: `apply` threw `error`, or the channel itself failed under it (`lost`: an
 * operation went unanswered or the port closed), which the worker treats as a silent page.
 */
export type ApplyFail = { run: number; error: ErrorData } | { run: number; lost: true }

/** The answer of `mutate` and `retryRejected` when `apply` failed on the page in run `failed`. */
export type Failed = { failed: number; error: ErrorData }

/** The answer of a call the worker makes to the page: a failure that is not a `SyncError` (a network error) comes as `error`. */
export type Settled<T> = { value: T } | { error: string }

export function errorData(error: unknown): ErrorData {
  if (error instanceof SyncRejected) return { kind: 'rejected', reason: { code: error.reason.code, message: error.reason.message } }
  if (error instanceof SyncError) return { kind: 'sync', code: error.code, message: error.message }
  return { kind: 'plain', message: error instanceof Error ? error.message : String(error) }
}

export function errorFrom(data: ErrorData): Error {
  if (data.kind === 'rejected') return new SyncRejected(data.reason)
  if (data.kind === 'sync') return new SyncError(data.code, data.message)
  return new Error(data.message)
}

/** Page side: runs `work`; a failure that is not a `SyncError` or `SyncRejected` crosses as data, so it stays one. */
export async function settle<T>(work: () => Promise<T>): Promise<Settled<T>> {
  try {
    return { value: await work() }
  } catch (error) {
    if (error instanceof SyncError || error instanceof SyncRejected) throw error
    return { error: error instanceof Error ? error.message : String(error) }
  }
}

/** Worker side: the value of a `Settled` answer, or the plain `Error` it carries. */
export function unsettle<T>(settled: Settled<T>): T {
  if ('error' in settled) throw new Error(settled.error)
  return settled.value
}
