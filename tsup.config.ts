import { defineConfig } from 'tsup'

export default defineConfig({
  entry: [
    'src/index.ts',
    'src/engine-mingo.ts',
    'src/engine-minimongo.ts',
    'src/tracker.ts',
    'src/server/index.ts',
    'src/server-mongo/index.ts',
  ],
  format: 'esm',
  dts: true,
  clean: true,
  external: ['dexie', 'mingo', 'mongodb', 'svelte'],
})
