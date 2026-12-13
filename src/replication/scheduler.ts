export interface Scheduler {
  start(): void
  stop(): void
  kick(): void
}

const BACKOFF_BASE = 5_000
/** The longest wait between rounds after failures (ms). */
export const BACKOFF_CAP = 300_000

type Target = { addEventListener(type: string, cb: () => void): void; removeEventListener(type: string, cb: () => void): void }

/** Runs rounds: now on start, then every `pollInterval`; failures back off; `kick()` runs one as soon as possible. */
export function createScheduler(o: {
  run(): Promise<void>
  pollInterval: number
  onOnline?(online: boolean): void
}): Scheduler {
  let started = false
  let running = false
  let again = false
  let failures = 0
  let timer: ReturnType<typeof setTimeout> | undefined
  let unlisten: (() => void) | undefined

  function clear(): void {
    clearTimeout(timer)
    timer = undefined
  }

  function tick(): void {
    clear()
    if (running) {
      again = true
      return
    }
    running = true
    o.run().then(
      () => {
        failures = 0
      },
      () => {
        failures++
      },
    ).then(() => {
      running = false
      if (!started) return
      if (again) {
        again = false
        tick()
        return
      }
      const delay = failures === 0 ? o.pollInterval : Math.min(BACKOFF_BASE * 2 ** (failures - 1), BACKOFF_CAP)
      timer = setTimeout(tick, delay)
    })
  }

  function listen(): () => void {
    const g = globalThis as Partial<Target> & { window?: Target; document?: Target & { visibilityState?: string } }
    // A worker has no window: `online` and `offline` come to its global scope. Visibility only where there is a document.
    const network: Target | undefined = g.window ?? (typeof g.addEventListener === 'function' ? (g as Target) : undefined)
    const online = () => {
      o.onOnline?.(true)
      kick()
    }
    const offline = () => o.onOnline?.(false)
    const visible = () => {
      if (g.document?.visibilityState === 'visible') kick()
    }
    network?.addEventListener('online', online)
    network?.addEventListener('offline', offline)
    g.document?.addEventListener('visibilitychange', visible)
    return () => {
      network?.removeEventListener('online', online)
      network?.removeEventListener('offline', offline)
      g.document?.removeEventListener('visibilitychange', visible)
    }
  }

  function kick(): void {
    if (!started) return
    tick()
  }

  return {
    start() {
      if (started) return
      started = true
      failures = 0
      unlisten = listen()
      tick()
    },
    stop() {
      started = false
      again = false
      clear()
      unlisten?.()
      unlisten = undefined
    },
    kick,
  }
}
