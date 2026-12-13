import { createServer } from 'node:net'
import { defineConfig, devices } from '@playwright/test'

// One free port per run; workers re-evaluate this file and reuse it through the environment.
async function freePort(): Promise<number> {
  if (process.env.BROWSER_TEST_PORT) return Number(process.env.BROWSER_TEST_PORT)
  const port = await new Promise<number>((resolve, reject) => {
    const s = createServer().listen(0, '127.0.0.1', () => {
      const p = (s.address() as { port: number }).port
      s.close(() => resolve(p))
    })
    s.on('error', reject)
  })
  process.env.BROWSER_TEST_PORT = String(port)
  return port
}

const port = await freePort()

export default defineConfig({
  testDir: 'test/browser',
  testMatch: '*.spec.ts',
  use: { baseURL: `http://127.0.0.1:${port}` },
  projects: [
    { name: 'chromium', use: devices['Desktop Chrome'] },
    { name: 'webkit', use: devices['Desktop Safari'] },
  ],
  webServer: {
    command: 'node test/browser/serve.mjs',
    url: `http://127.0.0.1:${port}/`,
    env: { PORT: String(port) },
    reuseExistingServer: false,
  },
})
