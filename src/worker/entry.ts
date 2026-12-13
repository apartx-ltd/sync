import { hostCore } from './host'
import { portOf } from './port'

// The worker file apps copy as a static asset (`dist/worker.js`): the core behind `self`.
hostCore(portOf(self as unknown as Parameters<typeof portOf>[0]))
