import { readFileSync } from 'node:fs'
import { defineConfig } from 'vitest/config'
import { svelte } from '@sveltejs/vite-plugin-svelte'

const svelteTests = ['test/live.svelte.test.ts']
const { version } = JSON.parse(readFileSync('package.json', 'utf8')) as { version: string }
const define = { __VERSION__: JSON.stringify(version) }

export default defineConfig({
  test: {
    projects: [
      {
        define,
        test: {
          name: 'node',
          include: ['test/**/*.test.ts'],
          exclude: ['**/node_modules/**', 'test/meteor-app/**', ...svelteTests],
          setupFiles: ['fake-indexeddb/auto'],
        },
      },
      {
        define,
        plugins: [svelte({ configFile: false })],
        // Svelte needs its browser build and the client transform for runes to be live.
        resolve: { conditions: ['browser'] },
        test: {
          name: 'svelte',
          include: svelteTests,
          setupFiles: ['fake-indexeddb/auto'],
          environment: './test/support/client-environment.ts',
        },
      },
    ],
  },
})
