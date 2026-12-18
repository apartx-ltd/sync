export type StatusValue = {
  online: boolean
  syncing: boolean
  lastSyncedAt: number | null
  error: { code: string; message: string } | null
  /** Queued mutations not yet sent. */
  pending: number
  /** The server asked for a newer app: syncing stopped for good; local reads and the queue keep working. Reload to resume. */
  upgrade: boolean
}

export interface Status {
  readonly current: StatusValue
  /** Svelte store contract: `run` gets the current value immediately, then every change. */
  subscribe(run: (v: StatusValue) => void): () => void
}

export function createStatus(online = true): Status & { set(patch: Partial<StatusValue>): void } {
  let current: StatusValue = { online, syncing: false, lastSyncedAt: null, error: null, pending: 0, upgrade: false }
  const listeners = new Set<(v: StatusValue) => void>()
  return {
    get current() {
      return current
    },
    subscribe(run) {
      const listener = (v: StatusValue) => run(v)
      listeners.add(listener)
      run(current)
      return () => listeners.delete(listener)
    },
    set(patch) {
      current = { ...current, ...patch }
      for (const listener of [...listeners]) listener(current)
    },
  }
}
