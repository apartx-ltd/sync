import type { Reason } from '../protocol'

/** `result` is the handler's value as an `encode` string (opaque to a journal); `tooLarge`: the result was not stored: longer than `limits.result` or not encodable. */
export type Outcome = { ok: true; result?: string; tooLarge?: true } | { rejected: Reason } | { cancelled: true }

export type Begin =
  | { state: 'run' }
  | { state: 'done'; outcome: Outcome | null }
  | { state: 'busy' }
  | { state: 'foreign' }

/**
 * Per-client record of executed mutations: lets the server run one client's mutations in `seq` order
 * and never run one `seq` twice once its outcome is recorded.
 */
export interface Journal {
  /** Highest finished `seq`; 0 for an unknown client and for one owned by someone else. */
  lastSeq(clientId: string, owner: string): Promise<number>
  /**
   * The `seq` of a live claim of the client (begun, neither finished nor released, younger than
   * `runTimeout`); undefined when there is none, for an unknown client and for one owned by someone else.
   */
  running(clientId: string, owner: string): Promise<number | undefined>
  /**
   * Claims `seq` for execution. `run`: the caller owns the claim and must `finish` or `release` it.
   * `done`: already finished (`outcome` is null once evicted). `busy`: a live claim exists.
   * `foreign`: the client belongs to another owner.
   * Another live claim on a different `seq` of the same client is treated differently: `memoryJournal` grants
   * it (`run`, claims are kept per `seq`), `mongoJournal` answers `busy` (one claim per client). The server
   * itself is safe either way, as a client pushes one `seq` at a time.
   */
  begin(clientId: string, owner: string, seq: number): Promise<Begin>
  /** Records the outcome, sets `lastSeq = seq` and drops the claim. */
  finish(clientId: string, seq: number, outcome: Outcome): Promise<void>
  /** Drops the claim without recording an outcome; `lastSeq` stays. */
  release(clientId: string, seq: number): Promise<void>
}

type Client = {
  owner: string
  lastSeq: number
  outcomes: Map<number, Outcome>
  claims: Map<number, number>
}

/** A journal in process memory. `keep`: outcomes retained per client (100); `runTimeout`: claim lifetime in ms (60_000). */
export function memoryJournal(o: { keep?: number; runTimeout?: number; now?(): number } = {}): Journal {
  const keep = o.keep ?? 100
  const runTimeout = o.runTimeout ?? 60_000
  const now = o.now ?? Date.now
  const clients = new Map<string, Client>()

  // No awaits between check and claim: each method is atomic on the event loop.
  return {
    async lastSeq(clientId, owner) {
      const c = clients.get(clientId)
      return c && c.owner === owner ? c.lastSeq : 0
    },

    async running(clientId, owner) {
      const c = clients.get(clientId)
      if (!c || c.owner !== owner) return undefined
      const live = [...c.claims].filter(([, at]) => now() - at < runTimeout).map(([seq]) => seq)
      return live.length > 0 ? Math.min(...live) : undefined
    },

    async begin(clientId, owner, seq) {
      let c = clients.get(clientId)
      if (!c) {
        c = { owner, lastSeq: 0, outcomes: new Map(), claims: new Map() }
        clients.set(clientId, c)
      }
      if (c.owner !== owner) return { state: 'foreign' }
      if (seq <= c.lastSeq) return { state: 'done', outcome: c.outcomes.get(seq) ?? null }
      const claimedAt = c.claims.get(seq)
      if (claimedAt !== undefined && now() - claimedAt < runTimeout) return { state: 'busy' }
      c.claims.set(seq, now())
      return { state: 'run' }
    },

    async finish(clientId, seq, outcome) {
      const c = clients.get(clientId)
      if (!c) return
      if (seq <= c.lastSeq) {
        // Already finished: the first outcome stays and lastSeq never moves backwards.
        c.claims.delete(seq)
        return
      }
      c.outcomes.set(seq, outcome)
      c.claims.delete(seq)
      c.lastSeq = seq
      // Keys are inserted in finish order, so the first ones are the oldest.
      while (c.outcomes.size > keep) c.outcomes.delete(c.outcomes.keys().next().value as number)
    },

    async release(clientId, seq) {
      clients.get(clientId)?.claims.delete(seq)
    },
  }
}
