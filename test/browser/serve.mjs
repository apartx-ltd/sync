// Static server for the browser tests: serves test/browser/dist/ and an index.html that loads one page script.
import { createServer } from 'node:http'
import { readFile } from 'node:fs/promises'
import { extname, join, normalize } from 'node:path'
import { fileURLToPath } from 'node:url'

const dist = fileURLToPath(new URL('./dist/', import.meta.url))
const types = { '.js': 'text/javascript', '.html': 'text/html', '.map': 'application/json' }
const index = '<!doctype html><meta charset="utf-8"><title>browser tests</title><script type="module" src="/probe-page.js"></script>'

createServer(async (req, res) => {
  const path = new URL(req.url, 'http://localhost').pathname
  if (path === '/') {
    res.writeHead(200, { 'content-type': types['.html'] }).end(index)
    return
  }
  try {
    const file = join(dist, normalize(path).replace(/^(\.\.[/\\])+/, ''))
    const body = await readFile(file)
    res.writeHead(200, { 'content-type': types[extname(file)] ?? 'application/octet-stream' }).end(body)
  } catch {
    res.writeHead(404).end('not found')
  }
}).listen(Number(process.env.PORT), '127.0.0.1')
