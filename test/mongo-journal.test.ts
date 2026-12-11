import { describe, expect, it } from 'vitest'
import { mongoJournal } from '../src/server-mongo/index'
import { describeJournalContract } from './support/journal-contract'
import { useMongo } from './support/mongo'

const freshDb = useMongo()
const settings = { keep: 5, runTimeout: 1_000 }

async function setup(o: { ttlDays?: number } = {}) {
  const collection = freshDb().collection('journal')
  let t = 1_000
  const journal = mongoJournal(collection, { ...settings, ...o, now: () => t })
  await collection.createIndexes(journal.requiredIndexes())
  return { collection, journal, t: () => t, advance: (ms: number) => void (t += ms), make: (over = {}) => mongoJournal(collection, { ...settings, now: () => t, ...over }) }
}

describeJournalContract(
  'mongo',
  async () => {
    const { journal, advance } = await setup()
    return Object.assign(journal, { advance })
  },
  settings,
)

describe('mongoJournal', () => {
  it('runs exactly one of 20 parallel begins of one seq across two journal instances', async () => {
    const { journal, make } = await setup()
    const other = make()
    const results = await Promise.all(Array.from({ length: 20 }, (_, i) => (i % 2 ? journal : other).begin('c', 'o', 1)))
    expect(results.filter((r) => r.state === 'run')).toHaveLength(1)
    expect(results.filter((r) => r.state === 'busy')).toHaveLength(19)
  })

  it('declares a TTL index on seenAt of ttlDays * 86400 seconds, 90 days by default', async () => {
    const { journal } = await setup({ ttlDays: 7 })
    expect(journal.requiredIndexes()).toEqual([expect.objectContaining({ key: { seenAt: 1 }, expireAfterSeconds: 7 * 86400 })])
    const { journal: dflt } = await setup()
    expect(dflt.requiredIndexes()[0]?.expireAfterSeconds).toBe(90 * 86400)
  })

  it('stores seenAt as a date refreshed by begin and finish, and bounds outcomes in the document', async () => {
    const { collection, journal, advance } = await setup()
    await journal.begin('c', 'o', 1)
    expect((await collection.findOne({ _id: 'c' as any }))?.seenAt).toEqual(new Date(1_000))
    advance(500)
    await journal.finish('c', 1, { ok: true })
    expect((await collection.findOne({ _id: 'c' as any }))?.seenAt).toEqual(new Date(1_500))
    for (let seq = 2; seq <= 12; seq++) {
      await journal.begin('c', 'o', seq)
      await journal.finish('c', seq, { ok: true })
    }
    expect((await collection.findOne({ _id: 'c' as any }))?.outcomes).toHaveLength(settings.keep)
  })

  it('stores reasons verbatim, including text starting with a dollar sign', async () => {
    const { journal } = await setup()
    const outcome = { rejected: { code: 'denied', message: '$notes' } }
    await journal.begin('c', 'o', 1)
    await journal.finish('c', 1, outcome)
    expect(await journal.begin('c', 'o', 1)).toEqual({ state: 'done', outcome })
  })
})
