import { MongoClient, type Db } from 'mongodb'
import { MongoMemoryReplSet, MongoMemoryServer } from 'mongodb-memory-server'
import { afterAll, beforeAll } from 'vitest'

/**
 * One in-memory MongoDB per test file, a one-node replica set (majority writes and reads, sessions with
 * transactions); each call of the returned function gives a fresh database. Some server versions refuse to create a
 * collection inside a transaction: create the ones a test writes to before starting it.
 */
export function useMongo(): () => Db {
  let replSet: MongoMemoryReplSet
  let client: MongoClient
  let n = 0
  beforeAll(async () => {
    replSet = await MongoMemoryReplSet.create({ replSet: { count: 1 } })
    client = await MongoClient.connect(replSet.getUri())
  }, 120_000)
  // Stopping a replica set under a loaded full run can take longer than the default hook timeout.
  afterAll(async () => {
    await client?.close()
    await replSet?.stop()
  }, 60_000)
  return () => client.db(`t${++n}`)
}

/** The same as `useMongo`; kept for the callers that name the replica set. */
export const useMongoReplSet = useMongo

/** One in-memory standalone MongoDB (no replica set) per test file, for the tests that need exactly that. */
export function useMongoStandalone(): () => Db {
  let server: MongoMemoryServer
  let client: MongoClient
  let n = 0
  beforeAll(async () => {
    server = await MongoMemoryServer.create()
    client = await MongoClient.connect(server.getUri())
  }, 120_000)
  afterAll(async () => {
    await client?.close()
    await server?.stop()
  })
  return () => client.db(`t${++n}`)
}
