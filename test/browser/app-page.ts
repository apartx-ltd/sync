// App page: the built library (dist/) with its real worker file (/worker.js), synced over HTTP with serve.mjs.
import { createSync, defineCollection, defineMutation, httpTransport, type Sync } from '../../dist/index.js'
import { mingoEngine } from '../../dist/engine-mingo.js'

type Note = { _id: string; title: string; n: number }
const notes = defineCollection<Note>({ name: 'notes' })
const mutations = {
  bump: defineMutation<{ id: string }>({
    name: 'notes/bump',
    async apply(tx, { id }) {
      await tx.notes.updateAsync(id, { $inc: { n: 1 } })
    },
  }),
}
type AppSync = Sync<{ notes: typeof notes }, typeof mutations>

type Opened = { ready: boolean; error?: string; status: { error: { code: string; message: string } | null } }
declare global {
  interface Window {
    app: {
      open(space: string, o?: { worker?: string; pullLimit?: number }): Promise<Opened>
      /** Resolves with the message `pull()` rejected with, or null. */
      pull(): Promise<string | null>
      push(): Promise<void>
      find(): Promise<Note[]>
      bump(id: string): Promise<{ seq: number; docs: Note[] }>
      outbox(): Promise<number>
      loadAll(total: number): Promise<{ counts: number[]; pulls: number }>
      close(): Promise<void>
    }
  }
}

/** `promise`, or a rejection naming `what` after `ms`: no wait in this page is unbounded. */
function bounded<T>(promise: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const expired = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`${what}: no answer within ${ms} ms`)), ms)
  })
  return Promise.race([promise, expired]).finally(() => clearTimeout(timer))
}

let sync: AppSync | null = null
const current = (): AppSync => {
  if (!sync) throw new Error('open() first')
  return sync
}
const find = () => current().collections.notes.find({}, { sort: { _id: 1 } }).fetchAsync()

window.app = {
  async open(space, o = {}) {
    sync = createSync({
      name: `app-${space}`,
      collections: { notes },
      mutations,
      transport: httpTransport({ url: `${location.origin}/sync/${space}` }),
      engine: mingoEngine(),
      autoStart: false,
      worker: o.worker ?? '/worker.js',
      ...(o.pullLimit ? { pullLimit: o.pullLimit } : {}),
    })
    try {
      await bounded(sync.ready, 15_000, 'sync.ready')
      return { ready: true, status: sync.status.current }
    } catch (error) {
      return { ready: false, error: error instanceof Error ? error.message : String(error), status: sync.status.current }
    }
  },
  async pull() {
    try {
      await bounded(current().pull(), 15_000, 'pull')
      return null
    } catch (error) {
      return error instanceof Error ? error.message : String(error)
    }
  },
  push: () => bounded(current().push(), 15_000, 'push'),
  find,
  async bump(id) {
    const seq = await bounded(current().mutate.bump({ id }), 15_000, 'mutate')
    return { seq, docs: await find() }
  },
  async outbox() {
    return (await current().outbox.list()).length
  },
  /** Pulls until `total` docs are here, counting them in a loop meanwhile; every count it saw. */
  async loadAll(total) {
    const s = current()
    const counts: number[] = []
    let done = false
    const reader = (async () => {
      while (!done) counts.push(await s.collections.notes.find().countAsync())
    })()
    let pulls = 0
    try {
      while ((await s.collections.notes.find().countAsync()) < total) {
        if (++pulls > 100) throw new Error(`still short of ${total} docs after 100 rounds`)
        await bounded(s.pull(), 30_000, 'pull')
      }
    } finally {
      done = true
      await reader
    }
    return { counts, pulls }
  },
  async close() {
    await sync?.close()
    sync = null
  },
}
