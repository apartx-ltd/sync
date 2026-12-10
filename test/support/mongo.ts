import { MongoClient, type Db } from 'mongodb'
import { MongoMemoryServer } from 'mongodb-memory-server'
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
