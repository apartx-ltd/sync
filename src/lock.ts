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

type LockQuery = { query?(): Promise<{ held?: { name?: string }[]; pending?: { name?: string }[] }> }

/** Names held by `holdLock` in this process. */
const held = new Set<string>()

/**
 * Holds the lock `name` until the returned function is called: across tabs via `navigator.locks`
 * (a request whose callback waits for the release), and always in this process.
 */
export function holdLock(name: string): () => void {
  held.add(name)
  const locks = (globalThis as { navigator?: { locks?: LockManager } }).navigator?.locks
  let release = () => {}
  if (locks) {
    const until = new Promise<void>((resolve) => (release = resolve))
    Promise.resolve()
      .then(() => locks.request(name, () => until))
      .catch(() => {})
  }
  return () => {
    held.delete(name)
    release()
  }
}

/** Whether some holder (this process, or any tab via `navigator.locks.query`) holds or awaits `name`. */
export async function isHeld(name: string): Promise<boolean> {
  if (held.has(name)) return true
  const locks = (globalThis as { navigator?: { locks?: LockQuery } }).navigator?.locks
  if (!locks?.query) return false
  const state = await locks.query()
  return [...(state.held ?? []), ...(state.pending ?? [])].some((lock) => lock.name === name)
}
