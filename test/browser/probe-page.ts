// Probe page: watches the shared database with liveQuery and answers the worker's requests after 50 ms.
import Dexie, { liveQuery } from 'dexie'

type Result = { a: { id: number }[]; b: number; emissionsAfterRun: number; error?: string }
declare global {
  interface Window {
    emissions: number[]
    runProbe(mode: 'run' | 'abort'): Promise<Result>
  }
}

const db = new Dexie('probe') as Dexie & { a: Dexie.Table<{ id: number }, number>; b: Dexie.Table<{ id: number }, number> }
db.version(1).stores({ a: 'id', b: 'id' })

window.emissions = []
liveQuery(() => db.a.toArray()).subscribe((rows) => window.emissions.push(rows.length))

const worker = new Worker('/probe-worker.js')
let finished: ((m: { type: string; error?: string }) => void) | null = null
const ready = new Promise<void>((resolve) => {
  worker.onmessage = (e) => {
    const m = e.data as { type: string; n?: number; error?: string }
    if (m.type === 'ready') resolve()
    else if (m.type === 'need') setTimeout(() => worker.postMessage({ type: 'reply', n: m.n }), 50)
    else finished?.(m)
  }
})

window.runProbe = async (mode) => {
  await ready
  while (window.emissions.length === 0) await new Promise((r) => setTimeout(r, 10))
  const before = window.emissions.length
  const end = new Promise<{ type: string; error?: string }>((resolve) => (finished = resolve))
  worker.postMessage({ type: mode })
  const outcome = await end
  await new Promise((r) => setTimeout(r, 300))
  return {
    a: await db.a.toArray(),
    b: await db.b.count(),
    emissionsAfterRun: window.emissions.length - before,
    ...(outcome.type === 'failed' ? { error: outcome.error } : {}),
  }
}
