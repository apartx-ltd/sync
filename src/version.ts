/** Set from package.json by the bundler (`define` in tsup, vitest and the browser-test build). */
declare const __VERSION__: string

/** The library version; the page and the copied worker file must agree on it. */
export const VERSION: string = __VERSION__
