import type { SyncServer } from '../../src/server/index'
import type { DigestResponse, PullRequest, PullResponse, Signal, Transport } from '../../src/protocol'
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
} {
  const listeners = new Set<(signal?: Signal) => void>()
  const failing = new Set<number>()
  let always = false
  const calls: PullRequest[] = []

  return {
    calls,
    async pull(req: PullRequest): Promise<PullResponse> {
      calls.push(req)
      const n = calls.length
      if (always || failing.delete(n)) throw new Error('network')
      return wire(await server.pull(ctx, wire(req)))
    },
    async digest(req): Promise<DigestResponse> {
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
