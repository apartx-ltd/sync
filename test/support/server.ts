import { PROTOCOL, type DigestRequest, type DigestResponse, type PullResponse, type PushResponse, type Transport, type Hello, type PullRequest, type PushRequest } from '../../src/protocol'
import { createSyncServer as realCreateSyncServer, type SyncServer, type SyncServerOptions } from '../../src/server/index'

/** A request as most tests write it: the handshake is optional and defaults to the current protocol version. */
export type Bare<R> = Omit<R, keyof Hello> & Partial<Hello>

/** What a test's request gets when it names no handshake of its own (an explicit `v`, even `undefined`, wins). */
export const withHello = <R extends object>(req: Bare<R>): R => ({ v: PROTOCOL, ...req }) as unknown as R

export type TestServer<Ctx> = Omit<SyncServer<Ctx>, 'pull' | 'digest' | 'push'> & {
  pull(ctx: Ctx, req: Bare<PullRequest>): ReturnType<SyncServer<Ctx>['pull']>
  digest(ctx: Ctx, req: Bare<DigestRequest>): ReturnType<SyncServer<Ctx>['digest']>
  push(ctx: Ctx, req: Bare<PushRequest>): ReturnType<SyncServer<Ctx>['push']>
}

/** `createSyncServer` whose entry points add the current handshake to a request that has none. */
export function createSyncServer<Ctx>(options: SyncServerOptions<Ctx>): TestServer<Ctx> {
  const server = realCreateSyncServer(options)
  return {
    ...server,
    pull: (ctx, req) => server.pull(ctx, withHello<PullRequest>(req)),
    digest: (ctx, req) => server.digest(ctx, withHello<DigestRequest>(req)),
    push: (ctx, req) => server.push(ctx, withHello<PushRequest>(req)),
  }
}

/** A transport whose requests get the current handshake when they name none. */
export function helloTransport(transport: Transport): {
  pull(req: Bare<PullRequest>): Promise<PullResponse>
  push(req: Bare<PushRequest>): Promise<PushResponse>
  digest(req: Bare<DigestRequest>): Promise<DigestResponse>
} {
  return {
    pull: (req) => transport.pull(withHello<PullRequest>(req)),
    push: (req) => transport.push!(withHello<PushRequest>(req)),
    digest: (req) => transport.digest!(withHello<DigestRequest>(req)),
  }
}
