import { expect, test } from '@playwright/test'

test('a worker transaction survives waiting for the page', async ({ page }) => {
  await page.goto('/probe-page.html')
  const result = await page.evaluate(() => window.runProbe('run'))
  expect(result.error).toBeUndefined()
  expect(result.a).toHaveLength(3) // all three puts committed
  expect(result.b).toBe(1)
  expect(result.emissionsAfterRun).toBe(1) // one commit, one liveQuery emission on the page
})

test('a throw after waiting rolls everything back', async ({ page }) => {
  await page.goto('/probe-page.html')
  const result = await page.evaluate(() => window.runProbe('abort'))
  expect(result.error).toContain('probe abort')
  expect(result.a).toHaveLength(0)
  expect(result.emissionsAfterRun).toBe(0)
})
