import { Meteor } from 'meteor/meteor'
import { accessOf, bus, contextFor, currentConfig, published } from './state'
import type { SignalEvent } from './state'

const SIGNALS = 'apartx:sync/signals'

/**
 * `apartx:sync/signal`: one `{ n }` document per published collection; `n` grows when a write may concern the
 * user. The access sets are read once per subscription (Meteor reruns the publication when the user changes).
 */
Meteor.publish('apartx:sync/signal', async function (this: any) {
  if (!this.userId || currentConfig().methods === false) return this.ready()
  let ctx: object | null
  try {
    ctx = await contextFor(this.userId)
  } catch (err) {
    ;(currentConfig().onError ?? ((e: unknown) => console.error(e)))(err, {})
    return this.ready()
  }
  if (ctx === null) return this.ready()

  // Subscribed before the sets are read: events of the meantime are buffered, none is lost.
  let sets: Map<string, Set<string> | null> | undefined
  const counters = new Map<string, number>()
  const pending: SignalEvent[] = []
  const notify = (event: SignalEvent) => {
    if (!sets!.has(event.collection)) return
    const set = sets!.get(event.collection)
    if (event.keys && set && !event.keys.some((k) => set.has(k))) return
    const n = (counters.get(event.collection) ?? 0) + 1
    counters.set(event.collection, n)
    this.changed(SIGNALS, event.collection, { n })
  }
  let stopped = false
  const unsubscribe = bus().subscribe((event) => {
    if (stopped) return
    if (sets) notify(event)
    else pending.push(event)
  })
  this.onStop(() => {
    stopped = true
    unsubscribe()
  })

  const next = new Map<string, Set<string> | null>()
  try {
    for (const name of published().keys()) {
      if (stopped) return
      const access = accessOf(name)
      next.set(name, access ? new Set(await access(ctx)) : null)
    }
  } catch (err) {
    ;(currentConfig().onError ?? ((e: unknown) => console.error(e)))(err, {})
    stopped = true
    unsubscribe()
    return this.ready()
  }
  if (stopped) return
  for (const name of next.keys()) {
    this.added(SIGNALS, name, { n: 0 })
    counters.set(name, 0)
  }
  sets = next
  this.ready()
  for (const event of pending.splice(0)) notify(event)
})
