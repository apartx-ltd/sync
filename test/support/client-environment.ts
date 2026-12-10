import type { Environment } from 'vitest/runtime'

// Node globals, but modules go through Vite's client pipeline so `.svelte.ts` compiles for the browser
// (the SSR pipeline turns `$effect` into a no-op).
const environment: Environment = {
  name: 'client-node',
  viteEnvironment: 'client',
  setup: () => ({ teardown() {} }),
}
export default environment
