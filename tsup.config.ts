import { defineConfig } from 'tsup'

const client = ['src/index.ts', 'src/engine-mingo.ts', 'src/engine-minimongo.ts', 'src/tracker.ts']
const server = { 'server/index': 'src/server/index.ts', 'server-mongo/index': 'src/server-mongo/index.ts' }
const external = ['dexie', 'mingo', 'mongodb', 'svelte']

// `npm run build` empties dist first. `src/svelte` is not bundled: its runes must reach the consumer's
// Svelte compiler untouched (see tsconfig.svelte.json).
export default defineConfig([
  // All JS in one pass, so entries share chunks (one SyncError class); client declarations without Node types.
  {
    entry: [...client, ...Object.values(server)],
    format: 'esm',
    external,
    tsconfig: 'tsconfig.json',
    dts: { entry: client },
  },
  // Server declarations, built against Node types.
  {
    entry: server,
    format: 'esm',
    external,
    tsconfig: 'tsconfig.node.json',
    dts: { only: true },
  },
])
