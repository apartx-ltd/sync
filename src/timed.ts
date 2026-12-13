import { SyncError } from './protocol'

/**
 * Rejects with `expired` (default `SyncError('internal', 'request timed out')`) when `request` takes longer
 * than `ms`; without `ms` it is `request` itself.
 */
export function timed<T>(request: Promise<T>, ms: number | undefined, expired?: () => Error): Promise<T> {
  if (ms === undefined) return request
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(expired ? expired() : new SyncError('internal', 'request timed out')), ms)
  })
  request.catch(() => {}) // a late rejection after the timeout must not be unhandled
  return Promise.race([request, timeout]).finally(() => clearTimeout(timer))
}
