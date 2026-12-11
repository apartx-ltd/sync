/// <reference types="svelte" />
import { afterEach, describe, expect, it } from 'vitest'
import { flushSync } from 'svelte'
import { defineCollection } from '../src/define'
import { openDatabase } from '../src/db'
import { mingoEngine } from '../src/engine-mingo'
import { Collection, type Cursor } from '../src/query/collection'
import { live } from '../src/svelte/live.svelte'

type Row = { _id: string; projectId?: string; n?: number }
let counter = 0
const cleanups: (() => void)[] = []
afterEach(() => {
  while (cleanups.length) cleanups.pop()!()
})

function root<R>(fn: () => R): R {
  let result!: R
  cleanups.push($effect.root(() => { result = fn() }))
  flushSync()
  return result
}

const until = async (check: () => boolean) => {
  for (let i = 0; i < 200 && !check(); i++) {
    await new Promise((r) => setTimeout(r, 5))
    flushSync()
  }
  expect(check()).toBe(true)
}

async function setup() {
  const def = defineCollection({ name: 'notes', indexes: [{ projectId: 1 }] })
  const db = await openDatabase(`live-${++counter}-${Math.random().toString(36).slice(2)}`, [def])
  await db.table('notes').bulkPut([
    { _id: 'a', projectId: 'p1', n: 1 },
    { _id: 'b', projectId: 'p2', n: 2 },
  ])
  return { db, notes: new Collection<Row>({ def, db: async () => db, engine: mingoEngine() }) }
}

// A cursor whose deliveries the test controls by hand.
function fakeCursor() {
  const state = { stopped: false, next: (_: Row[]) => {}, fail: (_: unknown) => {} }
  const cursor = {
    observe(cb: (docs: Row[]) => void, onError?: (e: unknown) => void) {
      state.next = cb
      state.fail = onError ?? (() => {})
      return { stop: () => { state.stopped = true } }
    },
  } as unknown as Cursor<Row>
  return { state, cursor }
}

describe('live()', () => {
  it('starts not ready with [], becomes ready with data', async () => {
    const { notes } = await setup()
    const q = root(() => live(() => notes.find({ projectId: 'p1' })))
    expect(q.current).toEqual([])
    expect(q.ready).toBe(false)
    await until(() => q.ready)
    expect(q.current.map((d) => d._id)).toEqual(['a'])
  })

  it('updates when a matching doc changes', async () => {
    const { db, notes } = await setup()
    const q = root(() => live(() => notes.find({ projectId: 'p1' })))
    await until(() => q.ready)
    await db.table('notes').put({ _id: 'c', projectId: 'p1', n: 3 })
    await until(() => q.current.length === 2)
    expect(q.current.map((d) => d._id).sort()).toEqual(['a', 'c'])
  })

  it('re-subscribes when a rune read inside query() changes, keeping the old rows until new ones arrive', async () => {
    const { notes } = await setup()
    let project = $state('p1')
    const q = root(() => live(() => notes.find({ projectId: project })))
    await until(() => q.ready)
    expect(q.current.map((d) => d._id)).toEqual(['a'])
    project = 'p2'
    flushSync()
    expect(q.ready).toBe(false)
    expect(q.current.map((d) => d._id)).toEqual(['a'])
    await until(() => q.ready)
    expect(q.current.map((d) => d._id)).toEqual(['b'])
  })

  it('stops observing when the effect root is destroyed', () => {
    const { cursor, state } = fakeCursor()
    const stop = $effect.root(() => { live(() => cursor) })
    flushSync()
    expect(state.stopped).toBe(false)
    stop()
    expect(state.stopped).toBe(true)
  })

  it('keeps current as the delivered array, without a proxy', () => {
    const { cursor, state } = fakeCursor()
    const q = root(() => live(() => cursor))
    const rows = [{ _id: 'a' }]
    state.next(rows)
    expect(q.current).toBe(rows)
  })

  it('exposes errors, keeps ready, and clears the error on the next delivery', () => {
    const { cursor, state } = fakeCursor()
    const q = root(() => live(() => cursor))
    state.next([{ _id: 'a' }])
    expect(q.ready).toBe(true)
    expect(q.error).toBeUndefined()
    const boom = new Error('boom')
    state.fail(boom)
    expect(q.error).toBe(boom)
    expect(q.ready).toBe(true)
    state.next([{ _id: 'b' }])
    expect(q.error).toBeUndefined()
    expect(q.current).toEqual([{ _id: 'b' }])
  })

  it('ignores late deliveries and errors from a stopped observer', () => {
    const first = fakeCursor()
    const second = fakeCursor()
    let which = $state(0)
    const q = root(() => live(() => (which === 0 ? first.cursor : second.cursor)))
    const staleNext = first.state.next
    const staleFail = first.state.fail
    which = 1
    flushSync()
    expect(first.state.stopped).toBe(true)
    second.state.next([{ _id: 'new' }])
    staleNext([{ _id: 'old' }])
    staleFail(new Error('old failure'))
    expect(q.current).toEqual([{ _id: 'new' }])
    expect(q.error).toBeUndefined()
  })

  it('ignores deliveries and errors after the root is destroyed', () => {
    const { cursor, state } = fakeCursor()
    let q!: ReturnType<typeof live<Row>>
    const stop = $effect.root(() => { q = live(() => cursor) })
    flushSync()
    state.next([{ _id: 'a' }])
    stop()
    state.next([{ _id: 'late' }])
    state.fail(new Error('late'))
    expect(q.current).toEqual([{ _id: 'a' }])
    expect(q.error).toBeUndefined()
  })
})
