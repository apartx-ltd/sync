import type { SyncServer } from '../../src/server/index'
import type { DigestRequest, DigestResponse, PullRequest, PullResponse, Signal, Transport } from '../../src/protocol'
import { decode, encode } from '../../src/wire'

/** Round-trips a value through the wire codec, as a real transport would. */
const wire = <T>(value: T): T => decode(encode(value)) as T

/** A transport that calls the server directly, with failure injection for tests. */
export function inProcessTransport<Ctx>(
  server: SyncServer<Ctx>,
  ctx: Ctx,
): Transport & {
  signal(s?: Signal): void
  failAt(pullCallNumber: number): void
  failAlways(on: boolean): void
  calls: PullRequest[]
  digestCalls: DigestRequest[]
  /** Every pull and digest call in order. */
  sequence: ('pull' | 'digest')[]
} {
  const listeners = new Set<(signal?: Signal) => void>()
  const failing = new Set<number>()
  let always = false
  const calls: PullRequest[] = []
  const digestCalls: DigestRequest[] = []
  const sequence: ('pull' | 'digest')[] = []

  return {
    calls,
    digestCalls,
    sequence,
    async pull(req: PullRequest): Promise<PullResponse> {
      calls.push(req)
      sequence.push('pull')
      const n = calls.length
      if (always || failing.delete(n)) throw new Error('network')
      return wire(await server.pull(ctx, wire(req)))
    },
    async digest(req): Promise<DigestResponse> {
      digestCalls.push(req)
      sequence.push('digest')
      return wire(await server.digest(ctx, wire(req)))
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
  }
}
