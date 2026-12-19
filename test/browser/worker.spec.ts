// The built library with the real dist/worker.js, against serve.mjs's sync server (memorySource + fetchHandler).
import { expect, test, type Page } from '@playwright/test'

type Note = { _id: string; title: string; n: number }
type Opened = { ready: boolean; error?: string; status: { error: { code: string; message: string } | null } }
type App = {
  open(space: string, o?: { worker?: string; pullLimit?: number }): Promise<Opened>
  pull(): Promise<string | null>
  push(): Promise<void>
  find(): Promise<Note[]>
  bump(id: string): Promise<{ seq: number; docs: Note[] }>
  outbox(): Promise<number>
  loadAll(total: number): Promise<{ counts: number[]; pulls: number }>
  close(): Promise<void>
}
declare global {
  interface Window {
    app: App
  }
}

let spaces = 0
/** A server space of its own for each test and browser. */
const spaceOf = (project: string) => `${project}-${process.pid}-${++spaces}-${Date.now()}`

async function openApp(page: Page): Promise<void> {
  await page.goto('/app-page.html')
  await page.waitForFunction(() => window.app !== undefined)
}

test('the worker file loads, ready resolves, the first round brings the docs and find sees them', async ({ page, request }, info) => {
  const space = spaceOf(info.project.name)
  await request.post(`/seed/${space}?n=3`)
  await openApp(page)
  const opened = await page.evaluate((s) => window.app.open(s), space)
  expect(opened).toMatchObject({ ready: true, status: { error: null } })
  await page.evaluate(() => window.app.pull())
  const docs = await page.evaluate(() => window.app.find())
  expect(docs.map((d) => d._id)).toEqual(['n00000', 'n00001', 'n00002'])
  await page.evaluate(() => window.app.close())
})

test('a mutation with apply shows its effect at once and stays right after the server answers and the rebase', async ({ page, request }, info) => {
  const space = spaceOf(info.project.name)
  await request.post(`/seed/${space}?n=1`)
  await openApp(page)
  expect(await page.evaluate((s) => window.app.open(s), space)).toMatchObject({ ready: true })
  expect(await page.evaluate(() => window.app.pull())).toBeNull()

  const bumped = await page.evaluate(() => window.app.bump('n00000'))
  expect(bumped.docs).toMatchObject([{ _id: 'n00000', title: 'note 0', n: 1 }]) // the local effect, before any push (rows also carry the server's `_n`)
  expect(await page.evaluate(() => window.app.outbox())).toBe(1)

  // The server changes the doc and refuses the bump for now: the round brings the new version, and the worker
  // replays the queued bump on it through the page's `apply` in the same transaction.
  await request.post(`/fail/${space}?on=1`)
  await request.post(`/put/${space}`, { data: { _id: 'n00000', title: 'server', n: 0 } })
  expect(await page.evaluate(() => window.app.pull())).not.toBeNull() // the queue is stuck; the round ran
  expect(await page.evaluate(() => window.app.find())).toMatchObject([{ _id: 'n00000', title: 'server', n: 1 }])
  expect(await page.evaluate(() => window.app.outbox())).toBe(1)

  // The server runs the bump on its version; the next round brings it and the queue empties: counted once.
  await request.post(`/fail/${space}?on=0`)
  expect(await page.evaluate(() => window.app.pull())).toBeNull()
  expect(await page.evaluate(() => window.app.find())).toMatchObject([{ _id: 'n00000', title: 'server', n: 1 }])
  expect(await page.evaluate(() => window.app.outbox())).toBe(0)
  await page.evaluate(() => window.app.close())
})

test('while 5000 docs load, every count the page reads is a whole number of server pages', async ({ page, request }, info) => {
  test.setTimeout(90_000)
  const space = spaceOf(info.project.name)
  const pageSize = 500
  await request.post(`/seed/${space}?n=5000`)
  await openApp(page)
  expect(await page.evaluate(([s, limit]) => window.app.open(s, { pullLimit: limit }), [space, pageSize] as const)).toMatchObject({ ready: true })
  const { counts } = await page.evaluate(() => window.app.loadAll(5000))
  expect(counts.length).toBeGreaterThan(1)
  expect(counts.filter((n) => n % pageSize !== 0)).toEqual([]) // no half-committed page
  expect(counts.at(-1)).toBe(5000)
  // The reader saw the load in progress, not only its ends.
  expect(new Set(counts).size).toBeGreaterThan(2)
  await page.evaluate(() => window.app.close())
})

test('a wrong worker file address: ready rejects and status.error is set', async ({ page }, info) => {
  const space = spaceOf(info.project.name)
  await openApp(page)
  const opened = await page.evaluate((s) => window.app.open(s, { worker: '/no-such-worker.js' }), space)
  expect(opened.ready).toBe(false)
  expect(opened.error).not.toMatch(/no answer within/) // rejected, not timed out
  expect(opened.status.error).not.toBeNull()
  await page.evaluate(() => window.app.close())
})
