import { defineConfig } from 'vitest/config'
import { svelte } from '@sveltejs/vite-plugin-svelte'

export default defineConfig({
  plugins: [svelte({ configFile: false })],
  resolve: { conditions: ['browser'] },
  test: {
    setupFiles: ['fake-indexeddb/auto'],
    environment: './test/support/client-environment.ts',
  },
})
