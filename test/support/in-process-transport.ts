import type { SyncServer } from '../../src/server/index'
import { PROTOCOL } from '../../src/protocol'
import type { Bare } from './server'
import type {
  DigestRequest,
  DigestResponse,
  PullRequest,
  PullResponse,
  PushRequest,
  PushResponse,
  Signal,
} from '../../src/protocol'
import { decode, encode } from '../../src/wire'

/** Round-trips a value through the wire codec, as a real transport would. */
const wire = <T>(value: T): T => decode(encode(value)) as T

type Op = 'pull' | 'push' | 'digest'
/**
 * `deliver`: run and answer; `drop-request`: never run, throw network; `drop-response`: run, then throw network;
 * `lose-response`: throw network at once while the call runs on (the connection broke mid-call).
 */
type How = 'deliver' | 'drop-request' | 'drop-response' | 'lose-response'
type Parked = { op: Op; id: number; settle(how: How): Promise<void> }

/** A transport that calls the server directly, with failure injection and gates for tests. */
export function inProcessTransport<Ctx>(
  server: SyncServer<Ctx>,
  ctx: Ctx,
): {
  pull(req: Bare<PullRequest>): Promise<PullResponse>
  push(req: Bare<PushRequest>): Promise<PushResponse>
  digest(req: Bare<DigestRequest>): Promise<DigestResponse>
  onSignal(cb: (signal?: Signal) => void): () => void
  signal(s?: Signal): void
  failAt(pullCallNumber: number): void
  /** While on, every pull and push fails with a network error. */
  failAlways(on: boolean): void
  /** From now on every call is parked until `release`. */
  hold(): void
  /** Parked calls in arrival order. */
  pending(): { op: Op; id: number }[]
  /** Settles a parked call as `how` says; resolves once the caller's promise is settled. */
  release(id: number, how: How): Promise<void>
  calls: Bare<PullRequest>[]
  digestCalls: Bare<DigestRequest>[]
  pushCalls: Bare<PushRequest>[]
  /** Every pull, push and digest call in order. */
  sequence: Op[]
} {
  const listeners = new Set<(signal?: Signal) => void>()
  const failing = new Set<number>()
  let always = false
  let holding = false
  let nextId = 1
  const parked: Parked[] = []
  const calls: Bare<PullRequest>[] = []
  const digestCalls: Bare<DigestRequest>[] = []
  const pushCalls: Bare<PushRequest>[] = []
  const sequence: Op[] = []

  /** Runs `run` now, or parks it while held. */
  function gate<T>(op: Op, run: () => Promise<T>): Promise<T> {
    if (!holding) return run()
    return new Promise<T>((resolve, reject) => {
      parked.push({
        op,
        id: nextId++,
        async settle(how) {
          if (how === 'drop-request') return reject(new Error('network'))
          if (how === 'lose-response') reject(new Error('network'))
          try {
            const result = await run()
            if (how === 'drop-response') return reject(new Error('network'))
            resolve(result)
          } catch (err) {
            reject(how === 'drop-response' ? new Error('network') : err)
          }
        },
      })
    })
  }

  return {
    calls,
    digestCalls,
    pushCalls,
    sequence,
    async pull(req: Bare<PullRequest>): Promise<PullResponse> {
      calls.push(req)
      sequence.push('pull')
      const n = calls.length
      if (always || failing.delete(n)) throw new Error('network')
      return gate('pull', async () => wire(await server.pull(ctx, wire({ v: PROTOCOL, ...req }))))
    },
    async push(req: Bare<PushRequest>): Promise<PushResponse> {
      pushCalls.push(req)
      sequence.push('push')
      if (always) throw new Error('network')
      return gate('push', async () => wire(await server.push(ctx, wire({ v: PROTOCOL, ...req }))))
    },
    async digest(req: Bare<DigestRequest>): Promise<DigestResponse> {
      digestCalls.push(req)
      sequence.push('digest')
      return gate('digest', async () => wire(await server.digest(ctx, wire({ v: PROTOCOL, ...req }))))
    },
    onSignal(cb) {
      listeners.add(cb)
      return () => listeners.delete(cb)
    },
    signal(s?: Signal) {
      for (const cb of [...listeners]) cb(s)
    },
    failAt(pullCallNumber: number) {
      failing.add(pullCallNumber)
    },
    failAlways(on: boolean) {
      always = on
    },
    hold() {
      holding = true
    },
    pending() {
      return parked.map(({ op, id }) => ({ op, id }))
    },
    async release(id, how) {
      const i = parked.findIndex((p) => p.id === id)
      if (i < 0) throw new Error(`no parked call ${id}`)
      const [call] = parked.splice(i, 1)
      await call!.settle(how)
    },
  }
}
