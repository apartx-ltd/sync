import { MongoClient, type Db } from 'mongodb'
import { MongoMemoryReplSet, MongoMemoryServer } from 'mongodb-memory-server'
import { afterAll, beforeAll } from 'vitest'

/** One in-memory MongoDB per test file; each call of the returned function gives a fresh database. */
export function useMongo(): () => Db {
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

/**
 * Like `useMongo`, on a one-node replica set, so sessions can run transactions. Some server versions refuse to
 * create a collection inside a transaction: create the ones a test writes to before starting it.
 */
export function useMongoReplSet(): () => Db {
  let replSet: MongoMemoryReplSet
  let client: MongoClient
  let n = 0
  beforeAll(async () => {
    replSet = await MongoMemoryReplSet.create({ replSet: { count: 1 } })
    client = await MongoClient.connect(replSet.getUri())
  }, 120_000)
  afterAll(async () => {
    await client?.close()
    await replSet?.stop()
  })
  return () => client.db(`t${++n}`)
}
