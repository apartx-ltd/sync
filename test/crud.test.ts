import { describe, expect, it, vi } from 'vitest'
import { defineCollection } from '../src/define'
import { createSync } from './support/create-sync'
import { mingoEngine } from '../src/engine-mingo'
import { SyncRejected, type DigestId, type PushRequest } from '../src/protocol'
import { memoryJournal } from '../src/server/index'
import { createSyncServer, type Bare } from './support/server'
import { memorySource } from '../src/server/memory-source'
import { inProcessTransport } from './support/in-process-transport'

type Note = { _id: string; owner: string; title: string; n?: number }
type Ctx = { user: string }

let counter = 0
const uniqueName = () => `crud-${++counter}-${Math.random().toString(36).slice(2)}`

const notesDef = defineCollection<Note>({ name: 'notes', writes: 'crud' })
const plainDef = defineCollection<Note>({ name: 'plain' })
const engine = mingoEngine()

function setup() {
  const rules = { deny: new Set<string>() }
  const allow = vi.fn((_ctx: Ctx, op: 'insert' | 'update' | 'remove', _doc: Note) => !rules.deny.has(op))
  const notes = memorySource<Ctx, Note>({
    visible: (ctx, _scope, doc) => doc.owner === ctx.user,
    allow,
    modify: (doc, modifier) => engine.modify(doc, modifier),
  })
  const signals: unknown[] = []
  const server = createSyncServer<Ctx>({
    identify: (ctx) => ctx.user,
    sources: { notes, plain: memorySource<Ctx, Note>({ visible: () => true }) },
    journal: memoryJournal(),
    onError: () => {},
    signal: (s) => signals.push(s),
  })
  const transport = inProcessTransport(server, { user: 'u1' })
  const make = (name = uniqueName(), t = transport) =>
    createSync({
      name,
      collections: { notes: notesDef, plain: plainDef },
      transport: t,
      engine,
      autoStart: false,
    })
  return { notes, server, transport, make, rules, allow, signals }
}

const titles = async (sync: ReturnType<ReturnType<typeof setup>['make']>) =>
  (await sync.collections.notes.find({}, { sort: { _id: 1 } }).fetchAsync()).map((d) => `${d._id}:${d.title}`)

const serverTitles = async (server: ReturnType<typeof setup>['server'], user = 'u1') => {
  const res = await server.pull({ user }, { clientId: 'reader', limit: 100, streams: [{ collection: 'notes', scope: null, checkpoint: null }] })
  return res.streams[0].changes
    .flatMap((c) => ('doc' in c ? [c.doc as Note] : []))
    .sort((a, b) => a._id.localeCompare(b._id))
    .map((d) => `${d._id}:${d.title}`)
}

const push = (seq: number, name: string, args: unknown): Bare<PushRequest> => ({ clientId: 'direct', seq, name, args })

describe('defineCollection writes: crud', () => {
  it('no longer throws', () => {
    expect(defineCollection({ name: 'notes', writes: 'crud' }).writes).toBe('crud')
  })
})

describe('client CRUD', () => {
  it('insert, update and remove offline are visible at once and reach the server in order', async () => {
    const { transport, make, server } = setup()
    const sync = make()
    transport.failAlways(true)
    const id = sync.id()
    expect(id).toMatch(/^[0-9a-f-]{36}$/)
    expect(await sync.collections.notes.insertAsync({ _id: id, owner: 'u1', title: 'A' })).toBe(id)
    expect(await sync.collections.notes.insertAsync({ _id: 'b', owner: 'u1', title: 'B' })).toBe('b')
    expect(await sync.collections.notes.updateAsync(id, { $set: { title: 'A2' } })).toBe(1)
    expect(await sync.collections.notes.removeAsync('b')).toBe(1)
    expect(await sync.collections.notes.updateAsync('missing', { $set: { title: 'x' } })).toBe(0)
    expect(await sync.collections.notes.removeAsync('missing')).toBe(0)
    expect(await titles(sync)).toEqual([`${id}:A2`])
    expect(await sync.pending('notes', id)).toBe(true)
    expect((await sync.outbox.list()).map((r) => r.name)).toEqual([
      'notes/insert',
      'notes/insert',
      'notes/update',
      'notes/remove',
      'notes/update',
      'notes/remove',
    ])
    await expect(sync.pull()).rejects.toThrow('network')

    transport.failAlways(false)
    await sync.pull()
    expect(await sync.outbox.list()).toEqual([])
    expect(await sync.rejected.list()).toEqual([])
    expect(await serverTitles(server)).toEqual([`${id}:A2`])
    expect(await titles(sync)).toEqual([`${id}:A2`])
    await sync.close()
  })

  it('allow denies: the mutation is rejected with forbidden and its local effect is undone', async () => {
    const { make, rules, server } = setup()
    const sync = make()
    await sync.collections.notes.insertAsync({ _id: 'a', owner: 'u1', title: 'A' })
    await sync.pull()
    rules.deny.add('update')
    await sync.collections.notes.updateAsync('a', { $set: { title: 'nope' } })
    expect(await titles(sync)).toEqual(['a:nope'])
    await sync.pull()
    expect(await titles(sync)).toEqual(['a:A'])
    const [row] = await sync.rejected.list()
    expect(row).toMatchObject({ name: 'notes/update', reason: { code: 'forbidden' } })
    expect(await serverTitles(server)).toEqual(['a:A'])

    rules.deny.add('insert')
    await sync.collections.notes.insertAsync({ _id: 'b', owner: 'u1', title: 'B' })
    await sync.pull()
    expect(await titles(sync)).toEqual(['a:A'])
    expect((await sync.rejected.list()).map((r) => r.reason.code)).toEqual(['forbidden', 'forbidden'])
    await sync.close()
  })

  it('a repeated insert after a lost response leaves one doc', async () => {
    const { make, transport, notes, allow } = setup()
    const sync = make()
    await sync.collections.notes.insertAsync({ _id: 'a', owner: 'u1', title: 'A' })
    transport.hold()
    const pushing = sync.push()
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'drop-response')
    await expect(pushing).rejects.toThrow('network')
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(0))
    const insertsBefore = allow.mock.calls.filter((c) => c[1] === 'insert').length
    const again = sync.push()
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'deliver')
    await again
    expect(allow.mock.calls.filter((c) => c[1] === 'insert').length).toBe(insertsBefore)
    expect(transport.pushCalls.map((c) => c.seq)).toEqual([1, 1])
    const pulling = sync.pull()
    await vi.waitFor(() => expect(transport.pending()).toHaveLength(1))
    await transport.release(transport.pending()[0].id, 'deliver')
    await pulling
    expect(await sync.outbox.list()).toEqual([])
    expect(await sync.rejected.list()).toEqual([])
    expect([...(await toArray(notes.ids({ user: 'u1' }, { scope: null })))]).toEqual(['a'])
    await sync.close()
  })

  it('a collection without crud answers not_available', async () => {
    const { make } = setup()
    const sync = make()
    await expect(sync.collections.plain.insertAsync({ _id: 'a', owner: 'u1', title: 'A' })).rejects.toMatchObject({ code: 'not_available' })
    await expect(sync.collections.plain.updateAsync('a', { $set: { title: 'x' } })).rejects.toMatchObject({ code: 'not_available' })
    await expect(sync.collections.plain.removeAsync('a')).rejects.toMatchObject({ code: 'not_available' })
    expect(await sync.outbox.list()).toEqual([])
    await sync.close()
  })

  it('refuses bad arguments with bad_request and queues nothing', async () => {
    const { make } = setup()
    const sync = make()
    const notes = sync.collections.notes
    await expect(notes.insertAsync({ owner: 'u1', title: 'A' } as unknown as Note)).rejects.toMatchObject({ code: 'bad_request' })
    await expect(notes.insertAsync(null as unknown as Note)).rejects.toMatchObject({ code: 'bad_request' })
    await expect(notes.updateAsync({ _id: 'a' } as unknown as string, { $set: { title: 'x' } })).rejects.toMatchObject({ code: 'bad_request' })
    await expect(notes.removeAsync({ _id: 'a' } as unknown as string)).rejects.toMatchObject({ code: 'bad_request' })
    await expect(notes.updateAsync('a', { title: 'x' })).rejects.toMatchObject({ code: 'bad_request' })
    await expect(notes.updateAsync('a', { $rename: { title: 't' } })).rejects.toMatchObject({ code: 'bad_request' })
    await expect(notes.updateAsync('a', { $set: { _id: 'b' } })).rejects.toMatchObject({ code: 'bad_request' })
    await notes.insertAsync({ _id: 'a', owner: 'u1', title: 'A' })
    await expect(notes.insertAsync({ _id: 'a', owner: 'u1', title: 'A' })).rejects.toMatchObject({ code: 'bad_request' })
    expect((await sync.outbox.list()).map((r) => r.name)).toEqual(['notes/insert'])
    await sync.close()
  })

  it('a user mutation named like a CRUD mutation of a crud collection is refused', () => {
    const { transport } = setup()
    expect(() =>
      createSync({
        name: uniqueName(),
        collections: { notes: notesDef },
        mutations: { clash: { name: 'notes/insert' } },
        transport,
        engine,
      }),
    ).toThrow(/notes\/insert/)
  })
})

/** The ids a source lists, without their numbers. */
async function toArray(it: AsyncIterable<DigestId>): Promise<string[]> {
  const out: string[] = []
  for await (const x of it) out.push(typeof x === 'string' ? x : x.id)
  return out
}

describe('server CRUD over memorySource', () => {
  it('an update that hands the doc to another owner is forbidden and changes nothing', async () => {
    const { server, notes } = setup()
    notes.put({ _id: 'mine', owner: 'u1', title: 'M' })
    await expect(
      server.push({ user: 'u1' }, push(1, 'notes/update', { id: 'mine', modifier: { $set: { owner: 'u2' } } })),
    ).rejects.toMatchObject({ reason: { code: 'forbidden' } })
    await expect(
      server.push({ user: 'u1' }, push(2, 'notes/insert', { doc: { _id: 'gift', owner: 'u2', title: 'G' } })),
    ).rejects.toMatchObject({ reason: { code: 'forbidden' } })
    expect(await serverTitles(server)).toEqual(['mine:M'])
    expect(await serverTitles(server, 'u2')).toEqual([])
  })

  it('update and remove of a foreign or missing id answer ok alike and change nothing', async () => {
    const { server, notes } = setup()
    notes.put({ _id: 'theirs', owner: 'u2', title: 'T' })
    const u1 = { user: 'u1' }
    expect(await server.push(u1, push(1, 'notes/update', { id: 'theirs', modifier: { $set: { title: 'x' } } }))).toEqual({ ok: true })
    expect(await server.push(u1, push(2, 'notes/update', { id: 'none', modifier: { $set: { title: 'x' } } }))).toEqual({ ok: true })
    expect(await server.push(u1, push(3, 'notes/remove', { id: 'theirs' }))).toEqual({ ok: true })
    expect(await server.push(u1, push(4, 'notes/remove', { id: 'none' }))).toEqual({ ok: true })
    expect(await serverTitles(server, 'u2')).toEqual(['theirs:T'])
  })

  it('insert of an existing own id is a no-op success; of a foreign id a conflict; of a doc the caller cannot see forbidden', async () => {
    const { server, notes } = setup()
    notes.put({ _id: 'mine', owner: 'u1', title: 'M' })
    notes.put({ _id: 'theirs', owner: 'u2', title: 'T' })
    const u1 = { user: 'u1' }
    expect(await server.push(u1, push(1, 'notes/insert', { doc: { _id: 'mine', owner: 'u1', title: 'X' } }))).toEqual({ ok: true })
    await expect(server.push(u1, push(2, 'notes/insert', { doc: { _id: 'theirs', owner: 'u1', title: 'X' } }))).rejects.toMatchObject({
      reason: { code: 'conflict' },
    })
    await expect(server.push(u1, push(3, 'notes/insert', { doc: { _id: 'new', owner: 'u2', title: 'X' } }))).rejects.toMatchObject({
      reason: { code: 'forbidden' },
    })
    expect(await serverTitles(server)).toEqual(['mine:M'])
    expect(await serverTitles(server, 'u2')).toEqual(['theirs:T'])
  })

  it('rejects forbidden modifiers and malformed args for good', async () => {
    const { server, notes } = setup()
    notes.put({ _id: 'a', owner: 'u1', title: 'A' })
    const u1 = { user: 'u1' }
    let seq = 0
    for (const modifier of [{ $set: { _id: 'b' } }, { $where: 'true' }, { $rename: { title: 't' } }, { $set: { 'a.$b': 1 } }, { title: 'x' }]) {
      await expect(server.push(u1, push(++seq, 'notes/update', { id: 'a', modifier }))).rejects.toMatchObject({
        reason: { code: 'forbidden_field' },
      })
    }
    for (const [name, args] of [
      ['notes/update', { id: 1, modifier: { $set: { title: 'x' } } }],
      ['notes/update', { id: 'a', modifier: 'x' }],
      ['notes/remove', { id: { $ne: null } }],
      ['notes/insert', { doc: { title: 'x' } }],
      ['notes/insert', null],
    ] as const) {
      await expect(server.push(u1, push(++seq, name, args))).rejects.toBeInstanceOf(SyncRejected)
      await expect(server.push(u1, push(seq, name, args))).rejects.toMatchObject({ reason: { code: 'bad_request' } })
    }
    expect(await serverTitles(server)).toEqual(['a:A'])
  })

  it('a user mutation of the same name wins over the built-in one', async () => {
    const notes = memorySource<Ctx, Note>({ visible: () => true })
    const own = vi.fn(async () => {})
    const server = createSyncServer<Ctx>({
      identify: (ctx) => ctx.user,
      sources: { notes },
      journal: memoryJournal(),
      mutations: { 'notes/insert': own },
    })
    await server.push({ user: 'u1' }, push(1, 'notes/insert', { doc: { _id: 'a', owner: 'u1', title: 'A' } }))
    expect(own).toHaveBeenCalledOnce()
    expect(await toArray(notes.ids({ user: 'u1' }, { scope: null }))).toEqual([])
  })

  it('signals the collection after a write', async () => {
    const { server, signals } = setup()
    await server.push({ user: 'u1' }, push(1, 'notes/insert', { doc: { _id: 'a', owner: 'u1', title: 'A' } }))
    expect(signals).toEqual([{ collection: 'notes' }])
  })
})
