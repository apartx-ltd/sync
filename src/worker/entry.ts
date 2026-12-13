import { hostCore } from './host'
import { portOf } from './port'

// The worker file apps copy as a static asset (`dist/worker.js`): the core behind `self`.
const scope = self as unknown as Parameters<typeof portOf>[0] & {
  addEventListener(t: 'unhandledrejection', cb: (e: { reason?: unknown; preventDefault(): void }) => void): void
  addEventListener(t: 'error', cb: (e: { message?: string; error?: unknown; preventDefault(): void }) => void): void
}

// An uncaught error in a timer or a listener must not reach the page's Worker (that would end the sync):
// it is logged here and the core keeps running.
scope.addEventListener('error', (e) => {
  console.error('@apartx/sync worker: uncaught error', e.error ?? e.message)
  e.preventDefault()
})
scope.addEventListener('unhandledrejection', (e) => {
  console.error('@apartx/sync worker: unhandled rejection', e.reason)
  e.preventDefault()
})

hostCore(portOf(scope, { watch: false }))
