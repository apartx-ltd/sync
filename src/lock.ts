type LockManager = { request<T>(name: string, fn: () => Promise<T>): Promise<T> }

const tails = new Map<string, Promise<void>>()

/** Runs `fn` exclusively for `name`: across tabs via `navigator.locks`, otherwise within this process. */
export function withLock<T>(name: string, fn: () => Promise<T>): Promise<T> {
  const locks = (globalThis as { navigator?: { locks?: LockManager } }).navigator?.locks
  if (locks) return locks.request(name, fn)

  const run = (tails.get(name) ?? Promise.resolve()).then(fn)
  const tail = run.then(
    () => {},
    () => {},
  )
  tails.set(name, tail)
  void tail.then(() => {
    if (tails.get(name) === tail) tails.delete(name)
  })
  return run
}
