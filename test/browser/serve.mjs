// Server for the browser tests. Serves:
// - `/<page>.html`: an html page that loads the bundle `/<page>.js` (the bundles live in test/browser/dist/);
// - `/worker.js`: the library's built worker file (dist/worker.js, `npm run build`);
// - `POST /sync/<space>`: a sync server (memorySource behind fetchHandler from dist/server), one per space, so
//   tests and browsers running side by side never share data;
// - `POST /seed/<space>?n=N`: puts docs n00000..n(N-1) ({ _id, title, n: 0 }) on that server;
// - `POST /put/<space>`: puts the JSON body as a doc;
// - `POST /fail/<space>?on=1|0`: the server's `notes/bump` handler fails (a retried server error) or runs.
import { createServer } from 'node:http'
import { readFile } from 'node:fs/promises'
import { extname, join, normalize } from 'node:path'
import { fileURLToPath } from 'node:url'
import { createSyncServer, fetchHandler, memoryJournal, memorySource } from '../../dist/server/index.js'

const dist = fileURLToPath(new URL('./dist/', import.meta.url))
const workerFile = fileURLToPath(new URL('../../dist/worker.js', import.meta.url))
const types = { '.js': 'text/javascript', '.html': 'text/html', '.map': 'application/json' }
const page = (script) => `<!doctype html><meta charset="utf-8"><title>browser tests</title><script type="module" src="/${script}.js"></script>`

/** One sync server per space; `notes/bump` adds 1 to `n` on the server, or fails (to be retried) while `failing`. */
const spaces = new Map()
function space(name) {
  let s = spaces.get(name)
  if (s) return s
  const source = memorySource({ visible: () => true })
  const docs = new Map()
  const put = (doc) => {
    docs.set(doc._id, doc)
    source.put(doc)
  }
  const server = createSyncServer({
    identify: () => 'u1',
    sources: { notes: source },
    journal: memoryJournal(),
    onError: () => {},
    mutations: {
      async 'notes/bump'(_ctx, args) {
        if (s.failing) throw new Error('the server is failing on purpose')
        const doc = docs.get(args.id)
        if (doc) put({ ...doc, n: doc.n + 1 })
      },
    },
  })
  s = { put, failing: false, handle: fetchHandler(server, { authenticate: () => ({}) }) }
  spaces.set(name, s)
  return s
}

async function body(req) {
  const chunks = []
  for await (const chunk of req) chunks.push(chunk)
  return Buffer.concat(chunks).toString('utf8')
}

createServer(async (req, res) => {
  const url = new URL(req.url, 'http://localhost')
  const path = url.pathname
  try {
    if (path === '/') {
      res.writeHead(200, { 'content-type': types['.html'] }).end('<!doctype html><title>browser tests</title>')
      return
    }
    const html = /^\/([\w-]+)\.html$/.exec(path)
    if (html) {
      res.writeHead(200, { 'content-type': types['.html'] }).end(page(html[1]))
      return
    }
    if (path === '/worker.js') {
      res.writeHead(200, { 'content-type': types['.js'] }).end(await readFile(workerFile))
      return
    }
    const route = /^\/(sync|seed|put|fail)\/([\w-]+)$/.exec(path)
    if (route && req.method === 'POST') {
      const s = space(route[2])
      if (route[1] === 'sync') {
        const response = await s.handle(new Request(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: await body(req) }))
        res.writeHead(response.status, { 'content-type': 'application/json' }).end(await response.text())
        return
      }
      if (route[1] === 'fail') s.failing = url.searchParams.get('on') === '1'
      else if (route[1] === 'seed') {
        const n = Number(url.searchParams.get('n'))
        for (let i = 0; i < n; i++) s.put({ _id: `n${String(i).padStart(5, '0')}`, title: `note ${i}`, n: 0 })
      } else s.put(JSON.parse(await body(req)))
      res.writeHead(204).end()
      return
    }
    const file = join(dist, normalize(path).replace(/^(\.\.[/\\])+/, ''))
    const content = await readFile(file)
    res.writeHead(200, { 'content-type': types[extname(file)] ?? 'application/octet-stream' }).end(content)
  } catch {
    res.writeHead(404).end('not found')
  }
}).listen(Number(process.env.PORT), '127.0.0.1')
