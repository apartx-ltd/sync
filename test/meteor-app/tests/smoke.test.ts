import assert from 'node:assert/strict'
import { Mongo } from 'meteor/mongo'
import { Random } from 'meteor/random'
import { Sync } from 'meteor/apartx:sync'
import { mongoSyncServer, trackedCollection } from '@apartx/sync/server-mongo'
import { fetchHandler } from '@apartx/sync/server'

describe('apartx:sync package', () => {
  it('loads the library entry and subclasses Mongo.Collection', () => {
    assert.equal(typeof mongoSyncServer, 'function')
    assert.equal(typeof trackedCollection, 'function')
    assert.equal(typeof fetchHandler, 'function')
    const c = new Sync.Collection('t_' + Random.id(), { scope: true, indexes: [{ projectId: 1 }] })
    assert.ok(c instanceof Mongo.Collection)
    assert.deepEqual(c.def.indexes, [{ projectId: 1 }])
    assert.equal(c.def.scope, true)
  })
})
