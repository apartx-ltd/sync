import { Meteor } from 'meteor/meteor'
import { bus, contextFor, currentConfig, published } from './state'
import type { Ctx, SignalEvent } from './state'

const SIGNALS = 'apartx:sync/signals'

/** Per published collection, the user's tags; null wakes on every write (a collection in filter mode). */
type Sets = Map<string, Set<string> | null>

const report = (err: unknown) => (currentConfig().onError ?? ((e: unknown) => console.error(e)))(err, {})

/**
 * The tags of the user of `ctx` per collection of `names`, by the collection's `userTags`; undefined once stopped.
 * Only over `names`: a collection published after the subscription has no signal doc in it.
 */
async function tagSets(ctx: Ctx, names: readonly string[], stopped: () => boolean): Promise<Sets | undefined> {
  const next: Sets = new Map()
  for (const name of names) {
    if (stopped()) return undefined
    const p = published().get(name)
    if (!p) continue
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
  // included) are buffered, none is lost. The collections are the ones published now; the signal docs are added
  // once the user is let in (at the first read, or at the first refresh after a refusal).
  let sets: Sets | undefined
  const names = [...published().keys()]
  const counters = new Map<string, number>()
  const pending: SignalEvent[] = []
  let stopped = false
  const show = () => {
    for (const name of names) {
      if (counters.has(name)) continue
      this.added(SIGNALS, name, { n: 0 })
      counters.set(name, 0)
    }
  }
  const wake = (name: string) => {
    const n = (counters.get(name) ?? 0) + 1
    counters.set(name, n)
    this.changed(SIGNALS, name, { n })
  }

  // Reads the user's tags again from a context built anew, then wakes every collection: what the user may see now
  // is pulled, and so is a write the old tags let pass meanwhile. One at a time, in order. A context that refuses
  // the user wakes it once, then it is silent; a failure is reported and a user let in before is woken on every
  // write from then on (a wake reveals nothing, the pull checks access), while a user never let in stays silent.
  let refreshing = Promise.resolve()
  const refresh = () => {
    refreshing = refreshing.then(async () => {
      if (stopped) return
      let next: Sets | undefined
      try {
        const fresh = await contextFor(userId)
        next = fresh === null ? new Map() : await tagSets(fresh, names, () => stopped)
      } catch (err) {
        report(err)
        // Never let in: it stays out (no signal docs, no wakes) until a later refresh lets it in.
        next = counters.size === 0 ? new Map() : new Map(names.map((name) => [name, null]))
      }
      if (stopped || !next) return
      sets = next
      // Refused before and still refused: nothing shown, nothing to wake.
      if (next.size === 0 && counters.size === 0) return
      show()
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

  // No context (refused or failed) or failed tags: ready and silent, no signal docs. The listener stays: a later
  // `accessChanged` of the user reads the context again and may let it in.
  let first: Sets | undefined
  try {
    const ctx = await contextFor(userId)
    first = ctx === null ? new Map() : await tagSets(ctx, names, () => stopped)
    if (ctx !== null && first) show()
  } catch (err) {
    report(err)
    first = new Map()
  }
  if (stopped || !first) return
  sets = first
  this.ready()
  for (const event of pending.splice(0)) notify(event)
})
