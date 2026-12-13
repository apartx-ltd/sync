// Probe: a Dexie transaction opened in a worker stays alive while it waits for the page (Dexie.waitFor).
import Dexie from 'dexie'

const ctx = self as unknown as { postMessage(m: unknown): void; onmessage: ((e: MessageEvent) => void) | null }
const db = new Dexie('probe') as Dexie & { a: Dexie.Table<{ id: number }, number>; b: Dexie.Table<{ id: number }, number> }
db.version(1).stores({ a: 'id', b: 'id' })

const replies: unknown[] = []
let waiter: ((m: unknown) => void) | null = null
const nextMessage = () =>
  new Promise<unknown>((resolve) => {
    const queued = replies.shift()
    if (queued !== undefined) resolve(queued)
    else waiter = resolve
  })

async function run(abort: boolean) {
  try {
    await db.transaction('rw', db.a, db.b, async () => {
      for (let n = 1; n <= 3; n++) {
        ctx.postMessage({ type: 'need', n })
        await Dexie.waitFor(nextMessage())
        await db.a.put({ id: n })
        if (abort && n === 2) throw new Error('probe abort')
      }
      await db.b.put({ id: 1 })
    })
    ctx.postMessage({ type: 'done' })
  } catch (e) {
    ctx.postMessage({ type: 'failed', error: String(e) })
  }
}

ctx.onmessage = (e) => {
  const m = e.data as { type: string }
  if (m.type === 'run' || m.type === 'abort') void run(m.type === 'abort')
  else if (waiter) {
    const w = waiter
    waiter = null
    w(m)
  } else replies.push(m)
}
ctx.postMessage({ type: 'ready' })
