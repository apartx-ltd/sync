# @apartx/sync

Offline-first sync for web apps: the client keeps a local copy of the data it may see in IndexedDB
(through [Dexie](https://dexie.org)) and queries it with a Mongo-style API; the server answers pull
requests from pluggable sources, with a ready-made one for MongoDB.

It is for apps that need fast local reads and offline access to a per-user slice of server data, split
into many small streams (one per project, thread, month...), without running a replicated database on
the client.

**Status: 0.x, read path only.** The client pulls and serves data; writes still go through your own API.
The API may change between minor versions until 1.0.

## Install

```sh
npm install @apartx/sync dexie
# plus what you use:
npm install mingo      # @apartx/sync/engine-mingo
npm install mongodb    # @apartx/sync/server-mongo
npm install svelte     # @apartx/sync/svelte
```

ESM only, Node 22 or newer on the server. `dexie` is a required peer; `mingo`, `mongodb` and `svelte`
are optional peers. `mongodb` `^6 || ^7` is accepted; the test suite runs against 7.

| Entry | Contents |
| --- | --- |
| `@apartx/sync` | `defineCollection`, `createSync`, `httpTransport`, collections and cursors, protocol types, `SyncError` |
| `@apartx/sync/engine-mingo` | `mingoEngine()` — the portable query engine, on [mingo](https://github.com/kofrasa/mingo) |
| `@apartx/sync/engine-minimongo` | `minimongoEngine({ Minimongo, LocalCollection })` — Meteor's Minimongo, passed in |
| `@apartx/sync/tracker` | `trackerReactivity(Tracker)` — reactive sync reads for Meteor's Tracker, passed in |
| `@apartx/sync/svelte` | `live()` — a Svelte 5 rune |
| `@apartx/sync/server` | `createSyncServer`, `fetchHandler`, `memorySource`, the `Source` interface, `SyncError` |
| `@apartx/sync/server-mongo` | `mongoSource`, `mongoRemovals`, `tracked` |

## Client

```ts
import { createSync, defineCollection, httpTransport } from '@apartx/sync'
import { mingoEngine } from '@apartx/sync/engine-mingo'

type Note = { _id: string; projectId: string; title: string; pinned: boolean; updatedAt: Date }

const notes = defineCollection<Note>({
  name: 'notes',
  scope: true, // streams are split by scope: one per project here
  indexes: [{ projectId: 1 }, { projectId: 1, pinned: 1 }],
})

const sync = createSync({
  name: 'my-app', // the IndexedDB database name
  collections: { notes },
  transport: httpTransport({
    url: '/sync',
    headers: async () => ({ authorization: `Bearer ${await getToken()}` }),
  }),
  engine: mingoEngine(),
})

// Which streams to keep in sync. Setting a new scope pulls it at once; dropping one keeps its data.
sync.scopes('notes').set(['project-1', 'project-2'])

// Queries run locally, against IndexedDB.
const pinned = await sync.collections.notes
  .find({ projectId: 'project-1', pinned: true }, { sort: { title: 1 }, limit: 20 })
  .fetchAsync()
const one = await sync.collections.notes.findOneAsync('note-1')

// Every change of a result, starting with the current one.
const handle = sync.collections.notes.find({ projectId: 'project-1' }).observe((docs) => render(docs))
handle.stop()

// online, syncing, lastSyncedAt, error. `status` is also a Svelte store.
sync.status.subscribe(({ syncing, error }) => showSpinner(syncing, error))
```

A scope keeps its documents while some tab syncs it. One that no tab has synced for `scopeLease` (default
15 minutes; it must exceed both `pollInterval` and the 5-minute retry backoff cap) stops pinning documents;
dropping it from the list, or closing the tab, ends that at once for this tab. Its data stays queryable, but
a document an active scope reports gone is then removed with it (there is no eviction yet). While another
tab still syncs that scope, such a document stays until that tab confirms it or stops syncing; a scope this
tab syncs itself needs no such wait. A scope that lost documents this way re-syncs fully when it is turned
back on; otherwise it continues where it stopped. A tab whose rounds stop for longer than `scopeLease`
(after `sync.stop()`, or a background tab the browser froze) stops pinning its scopes the same way and
re-syncs them as needed when it resumes. `now` (default `Date.now`) is the clock for these leases.

A collection without `scope: true` is one stream for the whole collection. `createSync` returns at once;
`sync.ready` resolves when the database is open. Rounds run on start, every `pollInterval` (default
60 s; failures back off), when the browser comes back online or the tab becomes visible, when scopes are
added, and on `sync.pull()`. A round makes at most 1000 requests; a backlog bigger than that is continued by
the next round, which a running scheduler starts at once, and `lastSyncedAt` is set when it is drained. Without a
running scheduler (`autoStart: false`, or after `stop()`), `sync.pull()` resolves with the backlog unfinished and
`lastSyncedAt` unchanged: call it again until `lastSyncedAt` moves. A round fails with `pull round did not
converge` only when no stream's checkpoint moved in its last hundred requests. While a mutation of this client
runs on the server, the server answers pulls `busy`: the round ends early without an error (`lastSyncedAt`
unchanged, `sync.pull()` resolves) and runs again once this instance's push settles, or after a second. `sync.resync(name)` checks the local copy of a collection against the server and
refetches a stream that misses server docs; a lighter check also runs on its own about once a day per stream
(`reconcileAfter`). Bumping a collection's `version` drops its local copy
and refetches it. `sync.stop()` / `sync.start()` pause and resume the scheduler; `sync.close()` shuts down.

Indexes drive local queries: a selector is served from an index only when every field of it has a usable
condition (equality on all fields, the last may be a range); otherwise the collection is scanned.

### Transport

`httpTransport({ url, headers?, fetch?, timeout? })` posts to a `fetchHandler` and aborts a request after
`timeout` (default 30 s). A transport of your own implements `Transport`: `pull`, optionally `digest` (for
reconciliation) and `onSignal` (to run a round when the server reports a change). It should time out its own
requests too: `createSync`'s `requestTimeout` (default 60 s) fails the round and frees the other tabs, but it
cannot cancel a request still in flight.

### Query engines

The engine matches selectors, sorts and projects; `createSync` has no default, pass one. `mingoEngine()` works
anywhere. In a Meteor app pass
Minimongo instead, so local queries behave exactly like Meteor's:

```ts
import { Minimongo, LocalCollection } from 'meteor/minimongo'
import { minimongoEngine } from '@apartx/sync/engine-minimongo'

createSync({ /* ... */ engine: minimongoEngine({ Minimongo, LocalCollection }) })
```

### Reactivity

**Svelte 5.** `live()` returns a reactive result; runes read inside the query function re-subscribe. Call it
where `$effect` is allowed (component init or `$effect.root`).

```svelte
<script lang="ts">
  import { live } from '@apartx/sync/svelte'
  let { projectId } = $props()
  const list = live(() => sync.collections.notes.find({ projectId }, { sort: { title: 1 } }))
</script>

{#if list.error}<p>Failed to load</p>{/if}
{#each list.current as note (note._id)}<p>{note.title}</p>{/each}
```

`list.current` keeps the previous rows while a new query loads, `list.ready` is `false` meanwhile, and
`list.error` holds the last error until the next successful delivery. The entry ships as plain JS with
runes intact (`dist/svelte/live.svelte.js`) for your Svelte compiler to process.

**Meteor Tracker.** With `trackerReactivity`, sync reads (`fetch()`, `findOne()`, `count()`, `ready()`)
work inside a computation and rerun it when the result changes; async reads started in a computation are
reactive too.

```ts
import { Tracker } from 'meteor/tracker'
import { trackerReactivity } from '@apartx/sync/tracker'

const sync = createSync({ /* ... */ reactivity: trackerReactivity(Tracker) })

Tracker.autorun(() => {
  const docs = sync.collections.notes.find({ projectId: 'project-1' }).fetch() // [] until the first result
  render(docs)
})
```

Outside a computation, sync reads throw `SyncError('reactive_context_required')`; use the async ones.

## Server

```ts
import { MongoClient } from 'mongodb'
import { createSyncServer, fetchHandler, SyncError } from '@apartx/sync/server'
import { mongoRemovals, mongoSource, tracked } from '@apartx/sync/server-mongo'

type Ctx = { userId: string; projectIds: string[] }

const db = new MongoClient(process.env.MONGO_URL!).db()
const removals = mongoRemovals(db) // a log of removals and scope moves, kept 30 days
await removals.ensureIndexes()

const notes = mongoSource<Ctx, Note>({
  collection: db.collection('notes'),
  accessField: 'projectId',          // a doc is visible when its projectId is one of access(ctx)
  access: (ctx) => ctx.projectIds,
  scope: (scope) => {                // the scope string comes from the client: validate it
    if (!/^project-\w+$/.test(scope)) throw new SyncError('invalid_scope', scope)
    return { projectId: scope }
  },
  membershipFields: ['projectId'],   // a change here moves the doc between scopes
  snapshotIndex: {},                 // the default: a scope here is a whole project, nothing after projectId
                                     // (scopes by month of a `day` field would use { day: 1 })
  fields: { title: 1, projectId: 1, pinned: 1, updatedAt: 1 }, // the client's Note shape
  removals,
})
for (const key of notes.requiredIndexes()) await db.collection('notes').createIndex(key)

const server = createSyncServer<Ctx>({
  identify: (ctx) => ctx.userId,
  sources: { notes },
})

// Writes go through `tracked`: it stamps updatedAt and logs removals and scope moves.
const notesWrites = tracked(notes, { signal: (keys) => server.changed('notes', keys) })
await notesWrites.updateOne({ _id: 'note-1' }, { $set: { title: 'Renamed' } })
await notesWrites.deleteOne({ _id: 'note-2' })

// A Fetch API handler: POST { op: 'pull' | 'digest', req } -> JSON.
export const handle = fetchHandler(server, {
  authenticate: async (request) => userFromToken(request.headers.get('authorization')), // Ctx or null
})
```

`fetchHandler` takes a `Request` and returns a `Response`; mount it under the URL the client's
`httpTransport` uses, directly (Bun, Deno, Hono...) or through your framework's Fetch adapter. Without
`accessField`/`access`, a source can use `filter: (ctx, scope) => query` together with
`accessVersion(ctx)`, a string that changes whenever what `ctx` may see changes. `enrich(docs, ctx)` adds
data to a page of docs before it is sent. `removedAt` turns a soft-removal field into deletes.

With `accessField`/`access`, a stream loads in two phases. The first load (and the one after a reset) is a
snapshot read in the order of the index `{ [accessField]: 1, ...snapshotIndex, _id: 1 }`, so the scope's
own conditions bound the index scan however many access values the caller has; name in `snapshotIndex` the
fields your scopes select on, as ranges or equalities. Then the stream goes on incrementally by `updatedAt`
from the moment the snapshot started, which picks up everything written meanwhile. Every field of
`snapshotIndex` must be present on every synced doc and hold one type there (string, number or Date); a
snapshot page that meets anything else fails the pull. The client sees `internal`; the error naming the doc
and the field goes to the server's `onError`. A client whose snapshot checkpoint holds another type than the
docs now (a field migrated from number to Date, say) is reset and loads again.

In access mode, both indexes from `requiredIndexes()` must exist before pulls are served: the queries are
hinted, so a missing index fails the pull (the client sees `internal`). Create them before deploying.

`memorySource({ visible })` is an in-memory source for tests and prototypes. A source of your own
implements `Source<Ctx>`: `pull(ctx, { scope, checkpoint, limit, memo })` returning
`{ changes, checkpoint, hasMore, reset? }`, and optionally `ids(ctx, { scope, memo })` to support
reconciliation. `memo` is one object per server request, a key for caching per-request work (a `WeakMap`
keyed by it); `mongoSource` caches `access(ctx)` that way. An unknown collection fails only its own stream.

`createSyncServer` limits a request to 500 streams, 500 changes per stream and 5000 changes in all
(`limits`); a source error other than `SyncError` is reported to `onError` and reaches the client as
`internal`. The client's `httpTransport` only polls; to push changes sooner, pass `signal` to
`createSyncServer` and deliver its events to a transport whose `onSignal` triggers a round.

### Source obligations

The client relies on these; every source must keep them.

- **Completeness.** A doc visible to `ctx` in a scope eventually arrives after any change to it.
- **Departure.** A doc that stops being visible (removed, moved to another scope, access lost) arrives as
  `deleted`, or the stream returns `reset`.
- **Repeats are harmless.** The same doc may arrive twice; a checkpoint never goes back.
- **Access is the source's job.** The source decides what `ctx` sees. The scope string comes from the
  client and is validated by the source: an invalid one is an error (`invalid_scope`), not an empty answer.
- **Client shape.** The source returns docs as the client stores them: projected fields, a string `_id`.
- **`deleted` only for what is invisible now.** A source sends `deleted` for a doc only when the doc is not
  visible in that stream now. The client ignores `deleted` for ids it does not hold and keeps a doc while any
  active stream still holds it. `memorySource` sends `deleted` only for docs that were visible in the stream
  before. `mongoSource` guarantees less, as its removal log is kept per access value: a `deleted` id never
  leaves the caller's access values, so `access` must be the visibility boundary. A narrowing `filter` will
  reveal the ids (not the contents) of docs removed within the same access value, and sibling scopes receive
  harmless `deleted` events for ids they never had.

`mongoSource` with a filter function (no `accessField`/`access`) emits no removal events, and `tracked`
sends no signals for it: a doc that leaves its view there is never sent as `deleted`. Such deletions surface only through
reconciliation (`reconcileAfter`, or `sync.resync()`), so keep `ids()` reachable for those collections.
A `removals` log keeps events `ttlDays` (default 30); a client whose checkpoint is older than `ttlDays − 1`
days is reset, so `ttlDays` must be at least 2. An unreadable checkpoint is answered with `reset` too.

## Limits

- `_id` must be a string (`mongoSource` fails a pull on any other type).
- The client store is Dexie over IndexedDB only.
- Read path only: no local writes, no write queue.
- Indexed fields must hold scalars, not arrays. Queries served from that index can miss a doc that holds an
  array there; the client warns once per collection and field.
- `mongoSource`: `updatedAt` (or the field named by the `updatedAt` option) must be a `Date` on every synced
  doc. `tracked()` writes stamp it; existing docs need a backfill, or pulls fail.
- `mongoSource`: `lagMs` (default 10 000) must exceed the largest clock skew between app servers plus the
  longest delay between stamping a write and its commit, or late commits can be missed.
- `mongoSource`: a doc whose `snapshotIndex` field breaks the type contract fails the pull only when a page
  returns it next to a doc of another type; one whose type sorts after the cursor's type is skipped by the
  snapshot without notice. Keep each of those fields one type on every doc.
- `mongoSource`: in the incremental phase, more than about 200 access values per user make MongoDB fall back
  from merging index ranges to an in-memory sort of the docs changed since the checkpoint. The snapshot phase
  (first load) is not affected.
- `fetchHandler` reads the whole request body: put a body size limit in your HTTP framework.
- `live()` keeps the last `error` until the next successful delivery.
- Types are tested with `moduleResolution: bundler`.

## License

MIT
