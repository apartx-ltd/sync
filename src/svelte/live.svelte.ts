/// <reference types="svelte" />
import { untrack } from 'svelte'
// Types come through the root entry, so the shipped declarations resolve to `dist/index.d.ts`.
import type { Cursor, Doc } from '../index.js'

export interface Live<T> {
  readonly current: T[]
  readonly ready: boolean
  readonly error: unknown
}

/**
 * Reactive result of a collection query. Call it where `$effect` is allowed (component init or
 * `$effect.root`). Runes read inside `query()` re-subscribe; the previous rows stay in `current`
 * until the new query delivers, and `ready` is `false` meanwhile.
 */
export function live<T extends Doc>(query: () => Cursor<T>): Live<T> {
  let current = $state.raw<T[]>([])
  let ready = $state(false)
  let error = $state.raw<unknown>(undefined)
  let generation = 0

  $effect(() => {
    const cursor = query()
    const id = ++generation
    ready = false
    const handle = untrack(() => cursor.observe(
      (docs) => {
        if (id !== generation) return
        current = docs
        error = undefined
        ready = true
      },
      (failure) => {
        if (id !== generation) return
        error = failure
      },
    ))
    return () => {
      generation++
      handle.stop()
    }
  })

  return {
    get current() {
      return current
    },
    get ready() {
      return ready
    },
    get error() {
      return error
    },
  }
}
