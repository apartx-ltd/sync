import { Meteor } from 'meteor/meteor'
import { bus, contextFor, currentConfig, published } from './state'
import type { Ctx, SignalEvent } from './state'

const SIGNALS = 'apartx:sync/signals'

/** Per published collection, the user's tags; null wakes on every write (a collection in filter mode). */
type Sets = Map<string, Set<string> | null>

const report = (err: unknown) => (currentConfig().onError ?? ((e: unknown) => console.error(e)))(err, {})

/** The tags of the user of `ctx` per published collection, by the collection's `userTags`; undefined once stopped. */
async function tagSets(ctx: Ctx, stopped: () => boolean): Promise<Sets | undefined> {
  const next: Sets = new Map()
  for (const [name, p] of published()) {
    if (stopped()) return undefined
    next.set(name, p.source.rules ? new Set(await p.userTags(ctx)) : null)
  }
  return next
}

/**
 * `apartx:sync/signal`: one `{ n }` document per published collection; `n` grows when a write may concern the
 * user, i.e. carries one of the user's tags. The tags are read once per subscription (Meteor reruns the publication
 * when the user changes) and again on `Sync.accessChanged` of the user, which also wakes every collection.
 */
Meteor.publish('apartx:sync/signal', async function (this: any) {
  const userId: string | null = this.userId
  if (!userId || currentConfig().methods === false) return this.ready()

  // Subscribed before the context and the tags are read: events of the meantime (an `accessChanged` of the user
  // included) are buffered, none is lost.
  let sets: Sets | undefined
  let names: string[] = []
  const counters = new Map<string, number>()
  const pending: SignalEvent[] = []
  let stopped = false
  const wake = (name: string) => {
    const n = (counters.get(name) ?? 0) + 1
    counters.set(name, n)
    this.changed(SIGNALS, name, { n })
  }

  // Reads the user's tags again from a context built anew, then wakes every collection: what the user may see now
  // is pulled, and so is a write the old tags let pass meanwhile. One at a time, in order. A context that refuses
  // the user wakes it once, then it is silent; a failure is reported and the user woken on every write from then on
  // (a wake reveals nothing, the pull checks access).
  let refreshing = Promise.resolve()
  const refresh = () => {
    refreshing = refreshing.then(async () => {
      if (stopped) return
      let next: Sets | undefined
      try {
        const fresh = await contextFor(userId)
        next = fresh === null ? new Map() : await tagSets(fresh, () => stopped)
      } catch (err) {
        report(err)
        next = new Map(names.map((name) => [name, null]))
      }
      if (stopped || !next) return
      sets = next
      for (const name of names) wake(name)
    }).catch(report)
  }

  const notify = (event: SignalEvent) => {
    if ('users' in event) {
      if (event.users.includes(userId)) refresh()
      return
    }
    if (!sets!.has(event.collection)) return
    const set = sets!.get(event.collection)
    if (event.keys && set && !event.keys.some((k) => set.has(k))) return
    wake(event.collection)
  }
  const unsubscribe = bus().subscribe((event) => {
    if (stopped) return
    if (sets) notify(event)
    else pending.push(event)
  })
  this.onStop(() => {
    stopped = true
    unsubscribe()
  })

  // No context (refused or failed) or failed tags: ready and silent.
  const silent = () => {
    stopped = true
    unsubscribe()
    return this.ready()
  }
  let first: Sets | undefined
  try {
    const ctx = await contextFor(userId)
    if (ctx === null) return silent()
    first = await tagSets(ctx, () => stopped)
  } catch (err) {
    report(err)
    return silent()
  }
  if (stopped || !first) return
  names = [...first.keys()]
  for (const name of names) {
    this.added(SIGNALS, name, { n: 0 })
    counters.set(name, 0)
  }
  sets = first
  this.ready()
  for (const event of pending.splice(0)) notify(event)
})
