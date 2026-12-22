/**
 * The simulator's domain and its pure models: the notes collection with its mutations, what each mutation
 * does on the server (for Q5), and the I1 model that replays a client's queue over server truth in memory.
 */
import { defineCollection, defineMutation, type MutationTx, type TxCollection } from '../../src/define'
import { mingoEngine } from '../../src/engine-mingo'
import { SyncRejected, type Doc } from '../../src/protocol'
import type { Selector, SortSpec } from '../../src/query/engine'

/** Key-sorted JSON, so equal docs compare equal whatever their key order. */
export function canon(value: unknown): string {
  return JSON.stringify(value, (_k, v) =>
    v && typeof v === 'object' && !Array.isArray(v) ? Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) : v,
  )
}

// ---------------------------------------------------------------------------------------------------------
// The domain: notes owned by a user, each in one scope

/**
 * `title`: on MongoDB a snapshot index field, a number on half the server-written docs (see `serverTitle`).
 * `owner`: on MongoDB also a list of owners (a doc shared by `$push`/`$pull`), or a value no rule can read (a
 * write the rules refuse, see `Simulation.badWrite`); `pub`: set (`true`) on a public doc, absent otherwise.
 */
export type Note = Doc & { owner: string; scope: string; title: string | number; n: number; pub?: true }
/**
 * `owner`: who the caller is (the journal's owner, the owner of what its mutations write). `owners` and `reader`:
 * what it may see (the access rule's values, and the `public` tag), changed between rounds on MongoDB.
 */
export type Ctx = { owner: string; owners: string[]; reader?: boolean; god?: true }
/** What a caller may see: the part of `Ctx` the access rules read. */
export type Access = { owners: readonly string[]; reader?: boolean }

/**
 * The tags the sim's rules give a doc, as the model reads its fields: `owner:<v>` for each string owner and
 * `public` for a public doc. A doc whose owner no rule can read gets none from it.
 */
export function noteTags(doc: { owner?: unknown; pub?: unknown }): string[] {
  const owners = Array.isArray(doc.owner) ? doc.owner : [doc.owner]
  const tags = owners.filter((o): o is string => typeof o === 'string').map((o) => `owner:${o}`)
  if (doc.pub) tags.push('public')
  return tags
}

/** The tags a caller holds. */
export function accessTags(access: Access): string[] {
  return [...access.owners.map((o) => `owner:${o}`), ...(access.reader ? ['public'] : [])]
}

/** Whether the rules show `doc` to a caller with `access`: one of its tags is the caller's. */
export function sees(access: Access, doc: { owner?: unknown; pub?: unknown }): boolean {
  const held = new Set(accessTags(access))
  return noteTags(doc).some((t) => held.has(t))
}

export const SCOPES = ['a', 'b', 'c']
export const LEASE = 400_000
export const engine = mingoEngine()
export const notesDef = defineCollection<Note>({ name: 'notes', scope: true, writes: 'crud' })

export type Args = Record<string, any>
/** Local effects, shared by the client definitions and the I1 model. */
export const applies: Record<string, (tx: MutationTx, a: Args) => Promise<unknown>> = {
  rename: (tx, a) => tx.notes.updateAsync(a.id, { $set: { title: a.title } }),
  bump: (tx, a) => tx.notes.updateAsync(a.id, { $inc: { n: 1 } }),
  add: (tx, a) => tx.notes.insertAsync(a.doc),
  drop: (tx, a) => tx.notes.removeAsync(a.id),
  move: (tx, a) => tx.notes.updateAsync(a.id, { $set: { scope: a.scope } }),
  strict: (tx, a) => tx.notes.updateAsync(a.id, { $inc: { n: 2 } }),
  // The CRUD applies, reimplemented rather than taken from the library.
  'notes/insert': (tx, a) => tx.notes.insertAsync(a.doc),
  'notes/update': (tx, a) => tx.notes.updateAsync(a.id, a.modifier),
  'notes/remove': (tx, a) => tx.notes.removeAsync(a.id),
}

export const clientMutations = {
  rename: defineMutation<Args>({ name: 'rename', apply: (tx, a) => applies.rename(tx, a).then(() => {}) }),
  bump: defineMutation<Args>({ name: 'bump', apply: (tx, a) => applies.bump(tx, a).then(() => {}) }),
  add: defineMutation<Args>({ name: 'add', apply: (tx, a) => applies.add(tx, a).then(() => {}) }),
  drop: defineMutation<Args>({ name: 'drop', apply: (tx, a) => applies.drop(tx, a).then(() => {}) }),
  move: defineMutation<Args>({ name: 'move', apply: (tx, a) => applies.move(tx, a).then(() => {}) }),
  strict: defineMutation<Args>({ name: 'strict', apply: (tx, a) => applies.strict(tx, a).then(() => {}) }),
  claim: defineMutation<Args>({ name: 'claim', online: true }),
}
export const ONLINE = new Set(['claim'])

/**
 * What a server mutation does to the docs, as a pure function over a map. Both the server handlers and the
 * Q5 model use it; the CRUD handlers are the library's own, and `serverCrud` mirrors memorySource's rules.
 */
export function serverEffect(docs: Map<string, Note>, owner: string, name: string, a: Args, access: Access = { owners: [owner] }): void {
  const mine = (id: string) => {
    const doc = docs.get(id)
    return doc && doc.owner === owner ? doc : undefined
  }
  const odd = (code: string) => new SyncRejected({ code, message: 'n is odd' })
  switch (name) {
    case 'rename': {
      const d = mine(a.id)
      if (d) docs.set(d._id, { ...d, title: a.title })
      return
    }
    case 'bump': {
      const d = mine(a.id)
      if (d) docs.set(d._id, { ...d, n: d.n + 1 })
      return
    }
    case 'add': {
      const existing = docs.get(a.doc._id)
      if (existing) {
        if (existing.owner === owner) return
        throw new SyncRejected({ code: 'conflict', message: 'id taken' })
      }
      docs.set(a.doc._id, { ...a.doc, owner })
      return
    }
    case 'drop': {
      if (mine(a.id)) docs.delete(a.id)
      return
    }
    case 'move': {
      const d = mine(a.id)
      if (d) docs.set(d._id, { ...d, scope: a.scope })
      return
    }
    case 'strict': {
      const d = mine(a.id)
      if (!d) return
      if (d.n % 2 === 1) throw odd('odd')
      docs.set(d._id, { ...d, n: d.n + 2 })
      return
    }
    case 'claim': {
      const d = mine(a.id)
      if (!d) return
      if (d.n % 2 === 1) throw odd('odd')
      docs.set(d._id, { ...d, n: d.n + 10 })
      return
    }
    default:
      serverCrud(docs, access, name, a)
  }
}

/**
 * What an online mutation's handler answers, from the docs as its effect left them: depends on the `seq`, on the
 * doc and on the server clock, so running the handler again would answer differently. `undefined`: no result.
 */
export function serverResult(docs: Map<string, Note>, owner: string, name: string, a: Args, at: { seq: number; now: number }): unknown {
  if (name !== 'claim') return undefined
  const d = docs.get(a.id)
  return { seq: at.seq, owner, n: d && d.owner === owner ? d.n : null, at: new Date(at.now) }
}

/**
 * The CRUD rules of the sources, as a model: what an `ok` CRUD outcome must have done. A write reaches the docs
 * the caller sees (`access`; memorySource's `owns` is the same with one owner and no reader), and an update
 * never changes what decides access.
 */
export function serverCrud(docs: Map<string, Note>, access: Access, name: string, a: Args): void {
  const forbidden = () => new SyncRejected({ code: 'forbidden', message: 'forbidden' })
  if (name === 'notes/insert') {
    const existing = docs.get(a.doc._id)
    if (existing) {
      if (sees(access, existing)) return
      throw new SyncRejected({ code: 'conflict', message: 'conflict' })
    }
    if (!sees(access, a.doc)) throw forbidden()
    docs.set(a.doc._id, structuredClone(a.doc))
    return
  }
  if (name === 'notes/update') {
    const existing = docs.get(a.id)
    if (!existing || !sees(access, existing)) return
    const next = engine.modify(existing, a.modifier) as Note
    if (next._id !== a.id || canon(next.owner) !== canon(existing.owner) || next.pub !== existing.pub) throw forbidden()
    docs.set(a.id, next)
    return
  }
  if (name === 'notes/remove') {
    const existing = docs.get(a.id)
    if (existing && sees(access, existing)) docs.delete(a.id)
    return
  }
  throw new Error(`model: unknown mutation ${name}`)
}

// ---------------------------------------------------------------------------------------------------------
// The I1 model: a pure in-memory replay of the queue over server truth

/** A mutation's view of a map: reads see the map plus the buffer, writes stay buffered (like the library's tx). */
export function modelTx(docs: Map<string, Note>): { tx: MutationTx; buffer: Map<string, Note | null> } {
  const buffer = new Map<string, Note | null>()
  const current = (id: string): Note | undefined => (buffer.has(id) ? (buffer.get(id) ?? undefined) : docs.get(id))
  const all = (): Note[] => {
    const out: Note[] = []
    for (const [id, doc] of docs) if (!buffer.has(id)) out.push(doc)
    for (const doc of buffer.values()) if (doc) out.push(doc)
    return out
  }
  const select = (selector: Selector, o: { sort?: SortSpec; limit?: number; skip?: number }): Note[] => {
    const match = engine.matcher(selector)
    let result = all().filter((d) => match(d))
    if (o.sort) result = result.sort(engine.sorter(o.sort))
    const skip = o.skip ?? 0
    result = result.slice(skip, o.limit === undefined ? undefined : skip + o.limit)
    return result.map((d) => structuredClone(d))
  }
  const notes: TxCollection = {
    async findOneAsync(s) {
      if (typeof s === 'string') {
        const d = current(s)
        return d && structuredClone(d)
      }
      return select(s ?? {}, { limit: 1 })[0]
    },
    find: (selector = {}, options = {}) => ({ fetchAsync: async () => select(selector, options) }),
    async insertAsync(doc) {
      if (typeof doc?._id !== 'string' || doc._id === '') throw new Error('model: insert needs an _id')
      if (current(doc._id)) throw new Error('model: duplicate _id')
      buffer.set(doc._id, structuredClone(doc) as Note)
      return doc._id
    },
    async updateAsync(id, modifier) {
      const d = current(id)
      if (!d) return 0
      const next = engine.modify(d, modifier) as Note
      if (next._id !== id) throw new Error('model: _id changed')
      buffer.set(id, structuredClone(next))
      return 1
    },
    async removeAsync(id) {
      if (!current(id)) return 0
      buffer.set(id, null)
      return 1
    },
  }
  return { tx: { notes } as MutationTx, buffer }
}

export type Snapshot = {
  table: Map<string, Note>
  base: { collection: string; id: string; doc: Note | null }[]
  outbox: { seq: number; name: string; args: unknown; sent?: true; online?: true; cancel?: true }[]
  rejected: { seq: number; name: string; reason: { code: string } }[]
  members: { collection: string; scope: string; id: string; ack?: number }[]
  streams: { key: string; collection: string; scope: string | null; checkpoint: unknown; acked?: number; leases?: Record<string, number>; dirty?: boolean; doubts?: boolean; doubtsChecked?: boolean; gen?: number; sweepPending?: boolean }[]
  meta: Map<string, unknown>
}

/**
 * Replays the queue over server truth. `noHolder` decides whether a doc no stream holds is caught up with a
 * sent `seq`: the library takes that limit from the live streams or from `_meta` depending on which write
 * rebased last, so the caller runs the model under several limits.
 */
export async function replayModel(
  s: Snapshot,
  noHolder: (seq: number) => boolean,
  /** Also counts as caught up: the doc's server version is known to include the sent `seq` (see `checkTable`). */
  included?: (seq: number, id: string) => boolean,
): Promise<Map<string, Note>> {
  const docs = new Map(s.table)
  for (const b of s.base) {
    if (b.collection !== 'notes') continue
    if (b.doc) docs.set(b.id, b.doc)
    else docs.delete(b.id)
  }
  const ackedOf = new Map(s.streams.map((r) => [r.key, r.acked]))
  const caughtUp = (seq: number, id: string): boolean => {
    const holders = s.members.filter((m) => m.collection === 'notes' && m.id === id)
    // Held: a membership delivered on a page whose ack covers seq, or a holder stream drained past it.
    if (holders.length > 0) return holders.some((m) => (m.ack ?? 0) >= seq || (ackedOf.get(`notes|${m.scope}`) ?? 0) >= seq)
    return noHolder(seq)
  }
  for (const row of [...s.outbox].sort((a, b) => a.seq - b.seq)) {
    if (row.online || row.cancel) continue
    const apply = applies[row.name]
    if (!apply) continue
    const { tx, buffer } = modelTx(docs)
    try {
      await apply(tx, structuredClone(row.args) as Args)
    } catch {
      continue
    }
    for (const [id, doc] of buffer) {
      if (row.sent && (caughtUp(row.seq, id) || included?.(row.seq, id))) continue
      if (doc) docs.set(id, doc)
      else docs.delete(id)
    }
  }
  return docs
}

/** The `liveAcked` limit as of one clock: the lowest `acked` of live clean streams, else `_meta` `acked`. */
export function liveAckedAt(s: Snapshot, now: number): number {
  const live = s.streams.filter((r) => !r.dirty && Object.values(r.leases ?? {}).some((at) => now - at < LEASE))
  if (live.length > 0) return Math.min(...live.map((r) => r.acked ?? 0))
  return (s.meta.get('acked') as number | undefined) ?? 0
}
