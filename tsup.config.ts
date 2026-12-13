import { readFileSync } from 'node:fs'
import { defineConfig } from 'tsup'

const { version } = JSON.parse(readFileSync('package.json', 'utf8')) as { version: string }
const client = ['src/index.ts', 'src/engine-mingo.ts', 'src/engine-minimongo.ts', 'src/tracker.ts']
const server = { 'server/index': 'src/server/index.ts', 'server-mongo/index': 'src/server-mongo/index.ts' }
const external = ['dexie', 'mingo', 'mongodb', 'svelte']
// `VERSION` (src/version.ts) is the package.json version, baked in at build time.
const define = { __VERSION__: JSON.stringify(version) }

// `npm run build` empties dist first. `src/svelte` is not bundled: its runes must reach the consumer's
// Svelte compiler untouched (see tsconfig.svelte.json).
export default defineConfig([
  // All JS in one pass, so entries share chunks (one SyncError class); client declarations without Node types.
  {
    entry: [...client, ...Object.values(server)],
    format: 'esm',
    external,
    define,
    tsconfig: 'tsconfig.json',
    dts: { entry: client },
  },
  // Server declarations, built against Node types.
  {
    entry: server,
    format: 'esm',
    external,
    define,
    tsconfig: 'tsconfig.node.json',
    dts: { only: true },
  },
  // The worker file apps copy as a static asset: one classic-worker script, Dexie inlined, no `import`, minified.
  {
    entry: { worker: 'src/worker/entry.ts' },
    format: 'iife',
    platform: 'browser',
    outExtension: () => ({ js: '.js' }),
    noExternal: [/.*/],
    minify: true,
    define,
    tsconfig: 'tsconfig.json',
  },
])
