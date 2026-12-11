import type { Collection, IndexDescription } from 'mongodb'
import type { Begin, Journal, Outcome } from '../server/journal'

type Doc = {
  _id: string
  owner: string
  lastSeq: number
  running: { seq: number; at: number } | null
  outcomes: { seq: number; outcome: Outcome }[]
  seenAt: Date
}

export type MongoJournalOptions = {
  /** Outcomes retained per client (100). */
  keep?: number
  /** Claim lifetime in ms (60_000); an older claim can be taken over. */
  runTimeout?: number
  /** Days a client record survives without activity (90); backs the TTL index. */
  ttlDays?: number
  now?(): number
}

/**
 * A journal in MongoDB, one document per client; instances sharing the collection agree through
 * conditional updates. Create `requiredIndexes()` on the collection.
 */
export function mongoJournal(
  collection: Collection<any>,
  o: MongoJournalOptions = {},
): Journal & { requiredIndexes(): IndexDescription[] } {
  const keep = o.keep ?? 100
  const runTimeout = o.runTimeout ?? 60_000
  const ttlDays = o.ttlDays ?? 90
  const now = o.now ?? Date.now
  const docs = collection as Collection<Doc>

  const isDuplicateKey = (e: unknown) => (e as { code?: number })?.code === 11000

  return {
    requiredIndexes() {
      return [{ key: { seenAt: 1 }, name: 'seenAt_ttl', expireAfterSeconds: ttlDays * 86400 }]
    },

    async lastSeq(clientId, owner) {
      return (await docs.findOne({ _id: clientId, owner }, { projection: { lastSeq: 1 } }))?.lastSeq ?? 0
    },

    async running(clientId, owner) {
      const doc = await docs.findOne({ _id: clientId, owner }, { projection: { running: 1 } })
      return doc?.running && doc.running.at >= now() - runTimeout ? doc.running.seq : undefined
    },

    async begin(clientId, owner, seq): Promise<Begin> {
      // A lost race can leave a document that is claimable again by the time it is read: retry.
      for (let attempt = 0; attempt < 5; attempt++) {
        const at = now()
        try {
          await docs.findOneAndUpdate(
            {
              _id: clientId,
              owner,
              lastSeq: { $lt: seq },
              $or: [{ running: null }, { 'running.at': { $lt: at - runTimeout } }],
            },
            {
              $set: { running: { seq, at }, seenAt: new Date(at) },
              $setOnInsert: { lastSeq: 0, outcomes: [] },
            },
            { upsert: true, projection: { _id: 1 } },
          )
          return { state: 'run' }
        } catch (e) {
          if (!isDuplicateKey(e)) throw e
        }
        const doc = await docs.findOne({ _id: clientId })
        if (!doc) continue
        if (doc.owner !== owner) return { state: 'foreign' }
        if (seq <= doc.lastSeq) {
          await docs.updateOne({ _id: clientId }, { $set: { seenAt: new Date(now()) } })
          return { state: 'done', outcome: doc.outcomes.find((x) => x.seq === seq)?.outcome ?? null }
        }
        if (doc.running && doc.running.at >= now() - runTimeout) return { state: 'busy' }
      }
      return { state: 'busy' }
    },

    async finish(clientId, seq, outcome) {
      // Only a seq above lastSeq is recorded: a repeat keeps the first outcome and lastSeq never goes back.
      await docs.updateOne(
        { _id: clientId, lastSeq: { $lt: seq } },
        {
          $set: { lastSeq: seq, running: null, seenAt: new Date(now()) },
          $push: { outcomes: { $each: [{ seq, outcome }], $slice: -keep } },
        },
      )
    },

    async release(clientId, seq) {
      await docs.updateOne({ _id: clientId, 'running.seq': seq }, { $set: { running: null } })
    },
  }
}
