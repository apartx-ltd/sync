import { Meteor } from 'meteor/meteor'
import { check } from 'meteor/check'
import { SyncError, SyncRejected } from '@apartx/sync/server'
import { contextFor, currentConfig, server } from './state'

type Op = 'pull' | 'push' | 'digest'

async function call(method: { userId: string | null; unblock(): void }, op: Op, req: unknown): Promise<unknown> {
  check(req, Object)
  method.unblock()
  if (currentConfig().methods === false) throw new Meteor.Error('not_available', 'sync transport is off')
  const report = (err: unknown) => (currentConfig().onError ?? ((e: unknown) => console.error(e)))(err, {})
  let ctx: object | null
  try {
    ctx = await contextFor(method.userId)
  } catch (err) {
    report(err)
    throw new Meteor.Error('internal', 'internal error')
  }
  if (ctx === null) throw new Meteor.Error('unauthorized', 'unauthorized')
  try {
    // The response holds only EJSON values (plain objects, arrays, scalars, Date): DDP carries them as they are.
    return await (server()[op] as (ctx: object, req: any) => Promise<unknown>)(ctx, req)
  } catch (err) {
    if (err instanceof SyncRejected) throw new Meteor.Error('rejected', err.reason.message, { reason: err.reason } as any)
    if (err instanceof SyncError) throw new Meteor.Error(err.code, err.code === 'internal' ? 'internal error' : err.message)
    report(err)
    throw new Meteor.Error('internal', 'internal error')
  }
}

Meteor.methods({
  'apartx:sync/pull': function (this: any, req: unknown) {
    return call(this, 'pull', req)
  },
  'apartx:sync/push': function (this: any, req: unknown) {
    return call(this, 'push', req)
  },
  'apartx:sync/digest': function (this: any, req: unknown) {
    return call(this, 'digest', req)
  },
})
