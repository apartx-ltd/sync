# @apartx/sync

Offline-first sync for web apps: the client keeps a local copy of the data it may see in IndexedDB
(through [Dexie](https://dexie.org)) and queries it with a Mongo-style API; the server answers pull
requests from pluggable sources, with a ready-made one for MongoDB.

It is for apps that need fast local reads and offline access to a per-user slice of server data, split
into many small streams (one per project, thread, month...), without running a replicated database on
the client. Writes work offline too: they are queued locally, shown at once, and sent to the server in
order when it can be reached.

**Status: 0.x.** The read path and the offline write path are in place. The API may change between minor
versions until 1.0.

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
| `@apartx/sync` | `defineCollection`, `defineMutation`, `createSync`, `httpTransport`, collections and cursors, protocol types, `SyncError`, `SyncRejected` |
| `@apartx/sync/engine-mingo` | `mingoEngine()` — the portable query engine, on [mingo](https://github.com/kofrasa/mingo) |
| `@apartx/sync/engine-minimongo` | `minimongoEngine({ Minimongo, LocalCollection })` — Meteor's Minimongo, passed in |
| `@apartx/sync/tracker` | `trackerReactivity(Tracker)` — reactive sync reads for Meteor's Tracker, passed in |
| `@apartx/sync/svelte` | `live()` — a Svelte 5 rune |
| `@apartx/sync/server` | `createSyncServer`, `fetchHandler`, `memorySource`, `memoryJournal`, the `Source` and `Journal` interfaces, `SyncError`, `SyncRejected` |
| `@apartx/sync/server-mongo` | `mongoSyncServer`, `mongoSource`, `mongoRemovals`, `mongoJournal`, `tracked`, `trackedCollection`, `writeHooks` |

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

// online, syncing, lastSyncedAt, error, pending, upgrade. `status` is also a Svelte store.
sync.status.subscribe(({ syncing, error }) => showSpinner(syncing, error))
```

A scope keeps its documents while some tab syncs it. One that no tab has synced for `scopeLease` (default
15 minutes; it must exceed both `pollInterval` and the 5-minute retry backoff cap) stops pinning documents;
dropping it from the list, or closing the tab, ends that at once for this tab. Its data stays queryable, but
a document an active scope reports gone is then removed with it (there is no eviction yet). A document gone
from an active scope leaves in the same round even while another tab's scope still holds it, including the
scope of a crashed or frozen tab whose lease has not lapsed: this tab pulls that scope's stream once as a
guest, from its saved checkpoint and without taking its lease, and the stream delivers either the removal
(the document leaves) or the live document (it stays). A round pulls at most 20 such streams, with at most 50
requests among them. A doubt placed on a stream that is not pulled again in the same round (a guest whose
pull already ran, one past the cap or the request budget, or one whose pull failed) is checked by a later
round. With a source that has no removal events (a `mongoSource` with a filter function) the stream cannot
report the removal: the document waits for the other tab to confirm it or for its lease to lapse. A scope
this tab syncs itself needs no such step. A scope that lost
documents this way re-syncs fully when it is turned back on; otherwise it continues where it stopped. A tab
whose rounds stop for longer than `scopeLease` (after `sync.stop()`, or a background tab the browser froze)
stops pinning its scopes the same way and re-syncs them as needed when it resumes. `now` (default
`Date.now`) is the clock for these leases; it cannot be combined with `worker`.

A collection without `scope: true` is one stream for the whole collection. `createSync` returns at once;
`sync.ready` resolves when the database is open. Rounds run on start, every `pollInterval` (default
60 s; failures back off), when the browser comes back online or the tab becomes visible, when scopes are
added, and on `sync.pull()`. A round makes at most 1000 requests; a backlog bigger than that is continued by
the next round, which a running scheduler starts at once, and `lastSyncedAt` is set when it is drained. Without a
running scheduler (`autoStart: false`, or after `stop()`), `sync.pull()` resolves with the backlog unfinished and
`lastSyncedAt` unchanged: call it again until `lastSyncedAt` moves. A round fails with `pull round did not
converge` only when no stream's checkpoint moved in its last hundred requests. While a mutation of this client
runs on the server, the server answers pulls `busy`: the round ends early without an error (`lastSyncedAt`
unchanged, `sync.pull()` resolves) and a running scheduler runs it again once this instance's push settles, or
after a second. Without a running scheduler nothing re-runs it: call `sync.pull()` again. `sync.resync(name)` checks the local copy of a collection against the server and
refetches a stream that misses server docs; a lighter check also runs on its own about once a day per stream
(`reconcileAfter`). Bumping a collection's `version` drops its local copy
and refetches it. `sync.stop()` / `sync.start()` pause and resume the scheduler; `sync.close()` shuts down.
`app` (the app's own version, sent with every request) lets the server refuse an old app: it answers
`upgrade_required`, `status.upgrade` turns true and syncing stops until the page reloads (see
[Protocol version and upgrades](#protocol-version-and-upgrades)).

Indexes drive local queries: a selector is served from an index only when every field of it has a usable
condition (equality on all fields, the last may be a range); otherwise the collection is scanned.

### Transport

`httpTransport({ url, headers?, fetch?, timeout? })` posts to a `fetchHandler` and aborts a request after
`timeout` (default 30 s). A transport of your own implements `Transport`: `pull`, optionally `push` (needed
for writes; it throws `SyncRejected` when the server rejects a mutation for good), `digest` (for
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

## Worker

Without the `worker` option everything runs in the page's thread. Rounds, writing server pages to IndexedDB,
reconciliation and sending the queue then compete with the interface; on a first load or a large
reconciliation the page stutters. With `worker` they run in a dedicated worker, and the page keeps only
what must stay there.

```ts
const sync = createSync({
  name: 'my-app',
  collections: { notes },
  mutations,
  transport: httpTransport({ url: '/sync', headers: async () => ({ authorization: `Bearer ${await getToken()}` }) }),
  engine: mingoEngine(),
  worker: '/apartx-sync-worker.js', // the copied worker file, or a Worker you created
  applyTimeout: 5000, // the default
})
```

The worker file ships built: `node_modules/@apartx/sync/dist/worker.js` (also `@apartx/sync/worker.js` in
`exports`). It is one classic script with Dexie inside and none of your code: copy it to your static files
(e.g. `cp node_modules/@apartx/sync/dist/worker.js public/apartx-sync-worker.js` in your build) and pass its
URL. Copy it again on every upgrade: at start the page and the worker compare library versions, and an
outdated copy makes `sync.ready` reject with `bad_request` naming both versions (`status.error` says the
same). A URL that does not load rejects `sync.ready` and sets `status.error` too. A worker that has not
answered the start within 30 s rejects `sync.ready` with `internal`; in every one of these cases the worker is
terminated.

You may pass a `Worker` you created instead of a URL. Hand it to `createSync` before awaiting anything: an
`error` event the worker fired before `createSync` listened (a failed load) is missed, and `ready` then
rejects only after those 30 s. A URL has no such gap.

**What runs where.**

| Where | What |
|---|---|
| Worker | rounds, writing server pages, reconciliation, the queue and its sending, rebasing, scope leases, schema changes: every write to the database |
| Page | queries (`find`, `observe`, `live`, Tracker), the query engine, `apply` functions, `status`, the queue and rejected lists |

The page opens the same database and only reads it; Dexie's `liveQuery` sees the worker's commits, so query
results never cross the channel. One server page is still one transaction and one live-query update, and
after every commit the data is server truth with the unsent mutations replayed, as in one thread.

**`apply` runs on the page, inside the worker's transaction.** `mutate` sends the name and arguments to the
worker; the worker opens the transaction, asks the page to run `apply`, and every read and write of `tx` is
a message executed inside that transaction. A rebase asks the page the same way for every queued mutation with
an `apply`. A read by selector (`tx.x.find(selector)`) sends the collection's documents (with the writes so far
applied) to the page, which matches them with its own engine: the same full pass as in one thread (which
keeps only the matching ones), now copied across. Reads by `_id` copy only that document. Arguments and documents must be structured-cloneable
(they are stored anyway); a function in a document is `bad_request`, as in one thread.

**`applyTimeout`.** The worker waits for the page at most this long (default 5000 ms, at most 2147483647) for each step of an
`apply`. A page that does not answer in time (frozen, closing, or an `apply` that awaits something slow)
rolls the transaction back: `mutate` rejects with `internal` and nothing is written; a rebase rolls back the
whole server page, which is written again by a later round. Keep `apply` fast and local: read and write
through `tx`, nothing else.

**Transport.** `httpTransport` runs in the worker: its URL and timeout are copied, and before every request
the worker asks the page for `headers()` (your token stays on the page). Responses are parsed in the worker.
A relative `url` resolves against the worker script's location, not the page's: pass an absolute path
(`/sync`) or a full URL.
Any other transport (a Meteor method, your own object) runs on the page; the worker calls it over the
channel and gets its answers copied. Writing and reconciliation stay in the worker either way. A transport's
`onSignal` stays on the page and asks the worker for a round; the page also tells the worker when the tab
becomes visible. `now` cannot be used with `worker` (a function cannot cross; `bad_request`): leases use the
worker's clock.

**Tabs and failures.** Each tab has its own worker; tabs share the work through Web Locks and IndexedDB
transactions exactly as tabs without workers do. Closing a tab kills its worker: an open transaction is
lost whole and the next round of any tab continues from the last commit. An uncaught error inside the
worker is logged there and does not stop it. An `error` event of the `Worker` after start (the worker
died) is final for this instance: `status.error` is `closed` with the event's message, calls reject with
`closed` and the worker is terminated; create a new `createSync` to recover. `sync.close()` asks the worker
to close; calls already in flight get the worker's answer (a round or a push cut short by the close ends
quietly, as in one thread), and after `applyTimeout` a call still unanswered settles as one thread would
(`pull`, `push`, `resync` and a scope change from `scopes().set` end quietly; the others reject `closed`).
The close itself waits for the worker at most `applyTimeout`, then terminates it.

## Server

`mongoSyncServer` wires one MongoDB database to the sync server: the sources, the writes that keep their
obligations (`tracked`), the removal log and the mutation journal.

```ts
import { MongoClient } from 'mongodb'
import { defineCollection } from '@apartx/sync'
import { SyncRejected } from '@apartx/sync/server'
import { mongoSyncServer } from '@apartx/sync/server-mongo'

type Ctx = { userId: string; projectIds: string[] }
type Note = { _id: string; projectId: string; title: string; pinned: boolean; updatedAt: Date }

// The collection definition the client uses too; in an app, a module both sides import.
const notesDef = defineCollection<Note>({ name: 'notes', scope: true })
// Your own authentication: the request's token to a Ctx, or null when it is not valid.
declare function userFromToken(token: string | null): Promise<Ctx | null>

const db = new MongoClient(process.env.MONGO_URL!).db()
const sync = mongoSyncServer<Ctx>({
  db,
  identify: (ctx) => ctx.userId,
  // Optional: journal: { keep, runTimeout, ttlDays, collectionName }, removals: { ttlDays, collectionName },
  // numbers: { collectionName, processesName, heartbeatMs, deadAfterMs }, minApp, limits, classify, onError,
  // signal, now.
})

const notes = sync.publish(notesDef, {
  access: [{ field: 'projectId', values: (ctx) => ctx.projectIds }], // a doc is visible when its projectId is one of these
  scope: 'projectId',                    // a scope string selects the docs whose projectId equals it
  fields: { title: 1, projectId: 1, pinned: 1, updatedAt: 1 },     // the client's Note shape
})

// Writes go to the returned object: it takes a change number, stamps `_n` and updatedAt, logs removals and scope
// moves, and signals.
await notes.updateOne({ _id: 'note-1' }, { $set: { title: 'Renamed' } })
await notes.deleteOne({ _id: 'note-2' })

sync.methods({
  // Keyed by the mutation's name; `args` come from the client: validate them.
  'notes/pin': async (ctx, args) => {
    const { id, pinned } = args as { id: string; pinned: boolean }
    if (typeof id !== 'string' || typeof pinned !== 'boolean') {
      throw new SyncRejected({ code: 'bad_request', message: 'bad arguments' })
    }
    await notes.updateOne({ _id: id, projectId: { $in: ctx.projectIds } }, { $set: { pinned } })
  },
})

await sync.ensureIndexes() // the source's indexes, the removal log's, the journal's and the change numbers'

// A Fetch API handler: POST { op: 'pull' | 'digest' | 'push', req } -> JSON.
export const handle = sync.handler({
  authenticate: async (request) => userFromToken(request.headers.get('authorization')), // Ctx or null
})
```

- **`publish(def, rules)`** registers one collection and returns a `Published`: the tracked writes (below)
  plus `source` (the `mongoSource` it built), `hooks` (`writeHooks` of that source, signalling the same way) and
  `collection` (the raw driver collection: writes through it are not tracked). `def` is `{ name, scope? }` (a
  client collection definition fits); a collection with `scope: true` needs `rules.scope` or `rules.filter`.
  Rules: the tag rules `access` (a list of `{ field, values }`), `tags` and `rulesVersion` (see
  [Access by tags](#access-by-tags)), `scope`, `allow` (turns on the built-in CRUD mutations
  `<name>/insert|update|remove`; see "CRUD on the server"), `collection` (the MongoDB collection, default the
  name) and the other `mongoSource` options as they are: `fields`, `filter`, `accessVersion`, `snapshotIndex`,
  `indexKeys`, `membershipFields`, `removedAt`, `updatedAt`, `enrich`. A repeated name throws, and so does the
  0.9 form `access: { field, values }` (an object, not a list).
- **`retag(o?)`** and **`userTags(ctx)`** on each `Published`: tag the docs again by the rules, and the caller's
  tags by them; see [Access by tags](#access-by-tags).
- **`accessChanged(userIds)`** signals that the tags of these users changed; see
  [Access by tags](#access-by-tags).
- **`methods(map)`** registers mutation handlers (`(ctx, args, info) => result`, see "Server side"); a repeated
  name throws. A method named like a built-in CRUD mutation of a published collection (`<name>/insert`,
  `<name>/update`, `<name>/remove`) overrides it. The journal exists whether or not there are mutations.
- **`start()` / `stop()`**: one set of change numbers (`options.numbers`, see `mongoNumbers`) serves every
  published collection (see [How the feed is ordered](#how-the-feed-is-ordered)). Its heartbeat starts with the
  first request or tracked write, or with `start()` (idempotent); call `stop()` on shutdown. After `stop()`
  tracked writes throw until `start()`. The numbers' `take` on an instance nobody started (the lower-level
  `mongoNumbers`) throws too.
- **`minApp(app)`** is `createSyncServer`'s: `false` answers a client's app version `upgrade_required` (see
  [Protocol version and upgrades](#protocol-version-and-upgrades)).
- **`backfill`** on each `Published` (and on a `mongoSource`): see [Existing collections](#existing-collections).
- **`ensureIndexes()`** creates the indexes of every published source, of the removal log, of the journal and of
  the change numbers.
  Run it before serving: the queries are hinted, so a missing index fails the pull.
- **`handler(options)`** is `fetchHandler` over this server; `pull`, `push`, `digest` and `changed` are the
  server's own calls, for a transport of your own. `changed(collection, keys?)` signals; it works before the
  first request too.
- **The core is built lazily**, at the first `pull`, `push` or `digest`. After that `publish` and `methods`
  throw (`publish() after the first request`): register everything at startup. For the same reason a
  configuration error of the core (for example an invalid `limits.result`) surfaces on the first request, not in
  `mongoSyncServer()`.

### Scopes

`scope` is either a field name or a function.

- **A string** is the name of the field a scope selects on: the scope `'p1'` means `{ projectId: 'p1' }`. The
  field is added to `membershipFields` for you (a field of the tag rules too); an empty string throws at
  `publish`. It is the shortest form, but the client's scope string goes into
  the filter as a value, so it cannot say anything else.
- **A function** `(scope) => filter` is for scopes that mean more than one field equal to a string (a month
  range, a prefix). Validate the scope string, which comes from the client, and throw `SyncError('invalid_scope')`
  for one you do not know. Every field the filter reads must be named in `membershipFields` yourself, as for
  `mongoSource` (a change in one of them moves a doc between scopes, and the removal log has to remember it).

### Access by tags

A doc is visible to a caller when one of the doc's **tags** is one of the caller's. A tag is a string. The rules
say how both sides are made:

```ts
const chats = sync.publish(chatsDef, {
  access: [                                                       // field rules
    { field: 'participants', values: (ctx) => [ctx.userId] },     // an array field: one tag per element
    { field: 'teamId', values: (ctx) => ctx.teamIds },
  ],
  tags: {                                                         // what a field rule cannot say
    of: (doc) => (doc.kind === 'channel' ? ['public'] : []),     // the doc's own tags
    fields: ['kind'],                                             // the fields `of` reads
    values: (ctx) => ['public'],                                  // the caller's
  },
  rulesVersion: 1,                                                // raise it whenever access or tags change
  scope: 'projectId',
})
```

- **A field rule** `{ field, values }` tags a doc `field:value` for the value of its field (for each element of
  an array), and gives the caller `field:value` for each of `values(ctx)`. A missing or null field makes no tag;
  a value that is not a string or a finite number cannot make one (`TagError`). The field is a top-level name.
- **`tags`** is a function of the doc, `of(doc)`, with the list of the `fields` it reads, and the caller's tags
  `values(ctx)`, both taken as they are (no `field:` prefix). Give `access`, `tags` or both; the tags add up.
- A tag is at most 512 characters. Tags starting with `~` are the library's: `of` may not return one (`TagError`),
  and one in `values(ctx)` is dropped. A collection has either tag rules or a filter function (see
  [Lower level](#lower-level)), not both.
- **The doc carries its tags**: every tracked write stamps `_tags` (sorted, unique) and `_tv`, the rules version
  they were made under. These two names are fixed. They never go to a client, whatever `fields` says: the
  tags would show who else sees the doc. A doc with no tags is visible to no one.
- **The caller's tags** are computed from `ctx` once per server request (`published.userTags(ctx)` gives them,
  sorted). A change of them (the user joined a team) **resets the caller's streams** of the collection, which
  load again; from 0.11 only the difference will be read. So does a new `rulesVersion`.

**Updates that change tags.** An update whose modifier touches a field of the rules (a field rule's `field`,
one of `tags.fields`, `_tags` or `_tv`), or holds an operator the library does not know, cannot know the new tags
before MongoDB applies it (nor can any update of a doc tagged under other rules, see below). It is written with the same modifier plus `_tags: ['~retag']`, which hides the doc from
everyone, then the doc is read back, tagged and stamped by a second write, all under the write's change number:
readers never pass the number before the doc is tagged. So a doc may be hidden for a moment, never visible by
tags its fields do not give. Its departure is logged with every tag it had before. When tagging fails (a field
value no tag can be made of, or the doc kept changing under 20 attempts) the doc stays hidden, the tags it had are
signalled and the call throws; `retag()` repairs it. The built-in CRUD may not change a field of the rules at all
(`forbidden_field`): change access through your own methods writing through `tracked()`.

**`rulesVersion` and `stale_rules`.** A doc tagged under another version than the source's (`_tv`, a missing
`_tv` included) may be visible by tags its fields no longer give. So a pull or digest of a collection holding
such a doc fails with `SyncError('stale_rules')` and sends nothing of it. Each server request checks once,
before its first read of the collection, through the index `{ _tv: 1, _id: 1 }` (one doc at most). A doc written
under other rules after that check, while the request still reads, is refused by the read that meets it, with the
same error. In a pull the error is that stream's (`streams[i].error`), the other collections still answer; a
digest throws it. `fetchHandler` answers it with HTTP 503 and the Meteor methods with `Meteor.Error('stale_rules')`.
The client keeps its data and tries again on its next round.

**A write over a doc tagged under other rules.** Every tracked write reads the doc's `_tv` along with its tags.
When it differs from this process's `rulesVersion`, the write treats the doc as one whose tags change: it logs the
doc's departure with every tag it had, hides it (`~retag`), writes, then tags it under this process's rules and
stamps this process's version, all under its change number. The write is conditional on the `_tv` it read, as on
the number: should the version change in between, it reads the doc again. So a process still on old rules never
leaves a doc visible by tags of newer rules that its write may have made wrong (it may change a field only the
newer rules read): the doc carries the old version instead, and readers under the newer rules refuse the
collection with `stale_rules`.

To roll out new rules, in this order:

1. raise `rulesVersion` and deploy the code to every process; from then on the collection answers `stale_rules`
   (HTTP 503) to the readers of the new processes;
2. once no process runs the old rules any more, run `await published.retag()`: every doc is tagged under the
   newest rules, and the tags it changed are signalled (`source.retag()` does the same work but signals nothing:
   devices get the fixed docs only at their next poll);
3. the streams go on: every device's stream of the collection resets and loads again under the new tags.

During a mixed-version rollout, a write from a process still on the old rules tags its doc under the old version
again: readers under the new rules answer 503 until `retag()` runs again under the newest rules. So `retag()`
belongs after the code is everywhere; run it again if an old process wrote after it.

A collection that existed before it had tag rules carries no `_tags`/`_tv`: run `backfill()`, then `retag()`,
before serving it.

**`retag({ docs, batch })`** tags the docs again by the current rules, `batch` docs (default 1000) at a time in
`_id` order, each batch under one change number, and resolves `{ checked, fixed, failed }`:

- `docs: 'stale'` (default) reads the docs tagged under another version and the hidden ones (`~retag`: a
  writer died between hiding a doc and tagging it); `docs: 'all'` reads every doc. Run `'all'` as a check after a
  migration and on a schedule: it also finds the tags a write around the library spoiled.
- `checked` counts the docs read; `fixed` those whose `_tags`/`_tv` differed and were stamped. A fixed doc gets a
  new change number (`updatedAt` stays), so a device already past its old number reads it under its new tags; the
  tags it lost are logged as its departure, and `published.retag()` signals its old and new tags
  (`source.retag()` signals nothing).
- `failed` counts the docs whose rule fields cannot be tagged (a value no tag can be made of). They stay hidden
  (`~retag`, under the current version, so they do not hold the collection back) and every `'stale'` pass checks
  them again: fix their fields, then run `retag()`.
- It is safe to repeat and to run under load: a doc a write changed meanwhile is read again (up to 20 times, then
  `SyncError('retry')`).

**`accessChanged(userIds)`.** A user's tags may change without a write to the collection (a team membership kept
elsewhere). After writing such a change, call `sync.accessChanged(userIds)` (`Sync.accessChanged` in Meteor): it
signals `{ users }` (repeats count once, an empty list signals nothing), and the devices of those users run a
round, in which the streams whose tags changed reset under the new tags. Without the call the change arrives
with the next poll. With `createSyncServer` or `mongoSyncServer` the event goes to `signal`; a transport of your
own delivers it to those users' devices.

**Indexes.** In tag mode `requiredIndexes()` are `{ ...indexKeys, _tags: 1, _n: 1, _id: 1 }` (the incremental
phase), `{ _tags: 1, ...snapshotIndex, _id: 1 }` (the first load) and `{ _tv: 1, _id: 1 }` (the version check).
The first load reads the scope one of the caller's tags at a time, so a doc holding two of them may come twice
(harmless). The removal log keeps the tags a doc left, so a `deleted` id reaches only callers who held one of
them.

### Writes through the published object

The object `publish` returns (and `tracked(source, { signal })`, which it is built from) has the driver's
write methods, each taking the driver's options last: `insertOne`, `insertMany`, `updateOne`, `updateMany`,
`replaceOne`, `deleteOne`, `deleteMany`, `findOneAndUpdate`, `findOneAndDelete`, `bulkWrite`. Every write stamps
`updatedAt`, the change number `_n` and, in tag mode, `_tags` and `_tv` (a caller's values are overwritten), logs
the removals, scope moves and lost tags it causes, and signals the tags it touched. The writes go in the order of
[How the feed is ordered](#how-the-feed-is-ordered): number, trace, conditional doc write.

- `insertOne`, `insertMany`: every `_id` must be a string. `insertMany` inserts `batch` docs (default 1000) per
  driver call and per change number (`ordered` is passed on) and signals each tag once per batch; when
  the driver fails midway (a duplicate key) the docs it did insert are signalled before the error is rethrown,
  and no later batch runs.
- `updateOne` returns 1 when a doc was updated or inserted, else 0. A modifier without operators (the form
  `Notes.updateAsync(id, doc)` takes in Meteor) is a replacement and goes to `replaceOne`.
- `replaceOne` replaces the first matching doc whole: its `_id` is kept, `updatedAt` is stamped. A move between
  scopes is found by comparing the old projection with the new doc, without another read.
- `updateMany` and `deleteMany` work in batches (`{ batch }`, default 1000); `updateMany` with `upsert: true`
  throws `updateMany: upsert is not supported`.
- `findOneAndUpdate` and `findOneAndDelete` return the doc as the driver does (`returnDocument`, `sort`,
  `upsert`, and the caller's `projection`, honoured: the tracking fields are merged into it and stripped from the
  result). The projection must not reach inside a tracked field (a sub-path, `$slice`, `$elemMatch` on it).
  `includeResultMetadata` is refused.
- `raw` and `explain` change what the driver returns and are refused by every write, before any driver call
  (`explain` whenever given: the driver explains on `false` too).
- **Upsert** (`updateOne`, `replaceOne`, `findOneAndUpdate`): a doc inserted this way must have a string `_id`,
  taken from an `_id` equality in the filter, from `$setOnInsert._id` (or the replacement doc's `_id`). Otherwise
  the call throws `SyncError('bad_request')` before any write. A doc an update upserts is inserted hidden and
  tagged before the number goes, as under "Updates that change tags" above. After the insert the doc's tags are
  signalled.
- **`bulkWrite(ops)`** runs the operations one by one, in order, through the methods above (not as one driver
  bulk): the speed of a batch is traded for one set of rules. All operations are validated before the first runs
  (an unknown key, `updateMany` with `upsert`, an upsert without a string `_id`, an inserted doc without a string
  `_id`, a replacement with an operator key, a modifier mixing operators and fields). The first failure stops the rest,
  whatever `ordered` says (`ordered: false` is not honoured), and the operations already run stay applied. The
  counts are the driver's names; `modifiedCount` equals `matchedCount`, since the `updatedAt` stamp changes every
  matched doc.
- **`session`** (and the other driver options in the option types: `writeConcern`, `maxTimeMS`, `collation`,
  `hint`...) is passed to every driver call a write makes, and `session` also to the removal log, so aborting
  a transaction aborts the log entries with the write. Two caveats. The signals are not transactional: they
  fire when the write returns, so an aborted transaction leaves an extra signal behind, which only makes
  clients pull once more. And outside a transaction the removal-log write does not take the caller's
  `writeConcern`. **A transaction needs no time limit of its own**: the change number of a write inside it is
  taken outside the session, and when the write finishes it is held in flight until the session ends (commit or
  abort; end every session with `endSession` or `withSession`). Readers stay before that number meanwhile, so
  they miss nothing; devices keep receiving other changes, and their position stands before the held number
  (the same docs may be sent again). The release on the session's end is asynchronous (the number may still be
  in flight right after `endSession()` resolves), and a session reused for many transactions holds all their
  numbers until it ends: the collection's safe mark stays before the first meanwhile, so end sessions promptly.
- The departure is logged before the doc is written, so a write that fails while logging changed nothing. A
  write that fails after the doc was changed (the signal or a later step) rejects although the write is applied.
- **Liveness.** A process declared dead (it stopped beating for `deadAfterMs`) loses its numbers in flight, and
  readers may go past them. One that wakes up in the middle of a write does not finish it: its liveness epoch
  moved on (its first beat came after a long gap, or found its process record removed), so the write fails with
  `retry` and the caller repeats it. A write may still land after its number was dropped although it started in
  time: a driver call that waits for a server or a connection, a retried write, a transaction committed late
  (no driver time limit covers all of these). So when a write's number goes, and this process may have been
  declared dead since the write's liveness check, its docs that still carry the number are stamped again under a
  fresh one and its departures logged again under it, before the number is released (for a transaction, when the
  session ends). Such a doc is missing from a device that read past its old number until that stamp lands. A
  repair that cannot finish at once (a take, a log entry, a stamp or a beat failed, as in a failover) is logged
  at warn and tried again on every heartbeat while the process lives, its oldest fresh number kept in flight
  meanwhile (for at most 12 attempts, then logged at error: a repair that keeps failing must not freeze the feed;
  its later attempts back off from 10 s, doubling up to 10 minutes, as each logs the departures again). Repairs run
  beside the heartbeat, never delaying the next beat; a
  process that stops or dies first leaves the docs as they are (`stop()` logs them at error) until written again
  or reconciled. A take whose reply is lost after it committed leaves no number in flight: it is removed at
  once, or on a later heartbeat.

**When the departure log is skipped.** An update reads the doc before the write (its tags, scope fields and
number) and gets the doc after it from the write itself (`findOneAndUpdate` returns it): there is no read after the
write. Whether the update logs a departure depends on its modifier: only one that touches a **watched field**, a
field of the tag rules (a field rule's `field`, one of `tags.fields`, `_tags`, `_tv`) or of `membershipFields`,
can take a doc out of its tags or scope. For each operator the write takes the top-level segment of each path
(`place` for `place.city`; for `$rename` both the source and the target) and compares it with those fields. When
none is there and every operator is one of `$set`, `$unset`, `$inc`, `$mul`, `$min`, `$max`, `$push`, `$pull`,
`$pullAll`, `$addToSet`, `$pop`, `$currentDate`, `$bit`, `$setOnInsert`, `$rename`, the departure log write is
skipped and the signal goes to the tags read before. An operator not in the list is treated as touching them (and
as changing tags), so the log write stays: a departure logged for a doc that did not leave is harmless, the other
way is not.

| Operation | Queries, modifier touches a watched field | Queries, modifier does not |
| --- | --- | --- |
| `insertOne` | 1 write | 1 write |
| `updateOne` | 1 read, 1 log write, `findOneAndUpdate` | 1 read, `findOneAndUpdate` |
| `updateMany` | 1 read before, then per batch 1 log write and 1 write per doc, + 1 read of the docs whose write missed (written again) | 1 read before, then per batch 1 write per doc, + 1 read of the docs whose write missed |
| `deleteOne` | 1 read, 1 log write, `findOneAndDelete` | same |
| `deleteMany` | one cursor over the filter; per batch it brings: 1 log write, 1 bulk delete, + 1 read when fewer docs were deleted than read; then fresh reads until one finds the filter empty | same |

An update whose modifier touches a field of the tag rules adds the tagging step per doc: usually 1 read and 1
write, plus a change number taken again when another write overtook the doc (see "Updates that change tags" under
[Access by tags](#access-by-tags)). A conditional write that missed (the doc changed since the read) is read and
written again. The table is for a source with tag rules. With a filter function instead there is no log and no
tagging.

**`trackedCollection(source, { signal })`** is the same writes behind the driver's `Collection` interface and
result shapes (`insertedIds`, `upsertedId`, `matchedCount`, `deletedCount`...), to put in place of a raw
collection in code that already writes through the driver. Reads (`find`, `findOne`, `aggregate`,
`countDocuments`, `distinct`, indexes...) pass through untouched. `bulkWrite` answers with the counts plus
`insertedIds` and `upsertedIds` keyed by the operation's index, nothing else of `BulkWriteResult`; a failure
rejects with the underlying error (for instance a duplicate-key `MongoServerError`), not a
`MongoBulkWriteError`. `initializeOrderedBulkOp` and `initializeUnorderedBulkOp` throw, and `findOneAndReplace`,
`drop` and `rename` reject, each with a hint to use `bulkWrite` or the untracked collection. **`aggregate` with
`$merge` or `$out` writes without tracking**: nothing guards against it.

### Lower level

`mongoSyncServer` is `mongoRemovals`, `mongoSource`, `mongoJournal`, `createSyncServer` and `tracked` put
together. Each can be used on its own, for a setup the facade does not fit:

```ts
import { MongoClient } from 'mongodb'
import { createSyncServer, fetchHandler, SyncError } from '@apartx/sync/server'
import { mongoNumbers, mongoRemovals, mongoSource, tracked } from '@apartx/sync/server-mongo'

type Ctx = { userId: string; projectIds: string[] }

const db = new MongoClient(process.env.MONGO_URL!).db()
const removals = mongoRemovals(db) // a log of removals and scope moves, kept 30 days
await removals.ensureIndexes()
const numbers = mongoNumbers(db) // the change numbers, one set for all the sources of this process
await numbers.ensureIndexes()
numbers.start() // the heartbeat; `take` (so every write) throws until it runs. `await numbers.stop()` on shutdown

const notes = mongoSource<Ctx, Note>({
  collection: db.collection('notes'),
  numbers,                           // required; `numberField` (default '_n') names the stored field
  access: [{ field: 'projectId', values: (ctx) => ctx.projectIds }], // tag rules, as for publish
  rulesVersion: 1,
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
await notes.ensureIndexes() // refuses a standalone server (a replica set is required); creates the source's indexes
await notes.backfill() // once, on a collection that existed before; see "Existing collections"

const server = createSyncServer<Ctx>({
  identify: (ctx) => ctx.userId,
  sources: { notes },
})

// Writes go through `tracked`: it takes a change number, stamps `_n` and updatedAt, and logs removals and scope moves.
const notesWrites = tracked(notes, { signal: (keys) => server.changed('notes', keys) })
await notesWrites.updateOne({ _id: 'note-1' }, { $set: { title: 'Renamed' } })
await notesWrites.deleteOne({ _id: 'note-2' })

// Bulk writes run in batches: the third argument is `{ batch }` (default 1000). Both return the count.
await notesWrites.deleteMany({ projectId: 'p1' }, { batch: 500 })
await notesWrites.updateMany({ projectId: 'p1' }, { $set: { pinned: false } }, { batch: 500 })

// A Fetch API handler: POST { op: 'pull' | 'digest', req } -> JSON.
export const handle = fetchHandler(server, {
  authenticate: async (request) => userFromToken(request.headers.get('authorization')), // Ctx or null
})
```

`fetchHandler` takes a `Request` and returns a `Response`; mount it under the URL the client's
`httpTransport` uses, directly (Bun, Deno, Hono...) or through your framework's Fetch adapter.
`enrich(docs, ctx)` adds data to a page of docs before it is sent. `removedAt` turns a soft-removal field into
deletes.

**The filter function** is the way out for access that tags cannot express (a condition comparing the doc's
fields with the user's): instead of tag rules (`access`, `tags`), a source takes `filter: (ctx, scope) => query`
together with `accessVersion(ctx)`, a string that changes whenever what `ctx` may see changes (a change resets
the stream). It has no first-load phase, no removal log (deletions surface only through reconciliation, see
below) and no built-in CRUD. Tag rules and a filter function
in one source throw at construction.

With tag rules, a stream loads in two phases. The first load (and the one after a reset) is a snapshot read one
of the caller's tags at a time, each in the order of the index `{ _tags: 1, ...snapshotIndex, _id: 1 }`, so the
scope's own conditions bound the index scan however many tags the caller has; name in `snapshotIndex` the
fields your scopes select on, as ranges or equalities. Then the stream goes on incrementally by change number
from the safe mark read before the snapshot started, which picks up everything written meanwhile. Every field of
`snapshotIndex` must hold a string, a number or a Date on every synced doc; the types may be mixed in one
field (docs arrive in index order: numbers, strings, Dates). Anything else there (no field, `null`, a boolean,
an object) fails the pull: the client sees `internal`, and the error naming the doc and the field goes to the
server's `onError`. An array there is not supported and is not reliably detected.

`membershipFields` entries are top-level field names (a dotted entry fails `mongoSource` at
construction); a scope on a dotted path is covered by naming its top-level field (`place` for `place.city`).
With `removals`, each removal event keeps the tags the doc left and its membership values, and a stream reads only
the events its scope and static `filter` match on them, so a `deleted` id does not reach sibling scopes.
Every field that `scope()` and a static `filter` read must therefore be in `membershipFields`: a static
filter that reads another fails `mongoSource` at construction, a scope (or a filter function's result) that
does fails the pull, each naming the field. An event also remembers which fields were logged when it was
written, so adding a field to `membershipFields` later is safe: older events reach every scope that reads
the new field until they expire. A condition the log cannot match (`$expr`, `$where`, `$text`, or one on
`_id`) is not narrowed: its stream reads every event of its tags, as in 0.3. Large membership
fields make the log bigger.

In tag mode, the three indexes from `requiredIndexes()` must exist before pulls are served: the queries are
hinted, so a missing index fails the pull (the client sees `internal`). Create them before deploying. The
same holds for the removal log: `removals.read` is hinted too and fails, naming `ensureIndexes()`, until
`removals.ensureIndexes()` has run.

`memorySource({ visible })` is an in-memory source for tests and prototypes. A source of your own
implements `Source<Ctx>`: `pull(ctx, { scope, checkpoint, limit, memo })` returning
`{ changes, checkpoint, hasMore, reset? }`, and optionally `ids(ctx, { scope, memo })` to support
reconciliation. `memo` is one object per server request, a key for caching per-request work (a `WeakMap`
keyed by it); `mongoSource` caches the caller's tags and the rules version check that way. An unknown collection fails only its own stream.

`createSyncServer` limits a request to 500 streams, 500 changes per stream and 5000 changes in all
(`limits`); a source error other than `SyncError` is reported to `onError` and reaches the client as
`internal`. The client's `httpTransport` only polls; to push changes sooner, pass `signal` to
`createSyncServer` and deliver its events to a transport whose `onSignal` triggers a round.

### How the feed is ordered

A device reads a collection in the order of a **change number**, not of a clock. Every write to a synced doc
takes a fresh integer from the collection's service record (`sync-numbers`, one record per collection) and
stores it in the doc as `_n`; it only grows. `updatedAt` is still stamped by the server on every write, but for
the application's screens: nothing in the sync is ordered by it, and `lagMs` is gone from `mongoSource` and
`publish`.

The service record also lists the numbers whose writes have not finished (the "in flight" list). A pull first
reads the **safe mark**, the highest number below every unfinished one, and then reads the docs and removal
events past its position. The position it stores never passes the safe mark, so a write that took a low number
and finishes late is read by the next round: no write is missed however long it takes, and no
clock-skew allowance is needed. Within one round the pages may go on past the mark; the next round starts from
the stored position again, so some docs may be sent twice (repeats are harmless).

A write goes in four steps: take a number (listed as in flight), log the departure of a doc leaving its tags
or scope under that number (before the doc is touched), write the doc conditionally (it still carries the
number it was read with, and its new number is above the old one), and release the number in `finally`. A write
inside a transaction takes its number outside the session and releases it when the session ends (see
[Writes through the published object](#writes-through-the-published-object)). A process that stops beating for
`deadAfterMs` (default 30 s) is declared dead, and the other processes drop its numbers; a process that wakes
after that fails its write with `retry` instead of finishing it, and a write that landed late anyway is stamped
again (see Liveness under [Writes through the published object](#writes-through-the-published-object)). A
reaper that was itself blind for more than two heartbeats starts every process's clock again. When a
collection's numbers record is missing (`sync-numbers`, lost or never written), the first number a process
takes for it, or `ensureIndexes()`, starts the record above the highest number its docs carry. Process records
live in `sync-processes`.
`start()` begins the heartbeat, `stop()` ends it.

- **A replica set is required.** Writes use `w: 'majority'`, pulls read by `readConcern: 'majority'` in a
  causally consistent session. `ensureIndexes()` refuses a standalone server with an error saying so.
- **Writes must go through the library**: `tracked()`, `writeHooks`, `trackedCollection`, the facade's published
  object or the Meteor `Sync.Collection`. A write made around them (a shell, another service without the
  package, a raw driver call) carries no number and is not delivered; a removal made that way leaves no event.
  Only the daily reconciliation can repair a device after such a write.
- **`numberField`** names the stored field (default `'_n'`). On the wire the field is always `_n`, whatever the
  option says; a device compares and applies docs by it.

#### Existing collections

A collection that existed before it was synced holds docs without a number. Run `backfill()` once on it
(`source.backfill()`, or `published.backfill()` on the facade) before serving: it stamps a number on every doc that
lacks a valid one, `batch` docs (default 1000) under one number each time, conditionally (a doc a tracked write
numbered meanwhile keeps its higher number), and it is safe to repeat and to run under load. It leaves `updatedAt`
alone and logs nothing. Until it has run, a first load or a by-id read that meets such a doc fails with an
`internal` error naming the collection and `backfill`; an incremental read does not look for the missing number,
so the docs are skipped there. A 0.8 client sends no protocol version and is answered `upgrade_required` (see
below); a 0.9 device still holding a stream position a 0.8 library stored is answered `reset` for that stream and
loads it again.

#### Protocol version and upgrades

Every request carries the protocol version `v` (2 since 0.9) and the app's own version, `app`, that you give to
`createSync({ app })`. A server answers `upgrade_required` to a client with a lower protocol version, and to an
app version its `minApp(app)` refuses (`createSyncServer({ minApp })` and `mongoSyncServer({ minApp })`; `app` is
`undefined` for a client that gave none). The client then sets `status.upgrade` to true and stops syncing for
good: its queue and local data stay, and it works again after the page reloads with a newer app. The
version check runs before `identify` and before any work, but **a transport's own authentication runs before the
check**: the Meteor methods need a user, and `fetchHandler`'s `authenticate` returns the context. A client that
is not logged in, however old, gets `unauthorized`, not `upgrade_required`.

On the device a doc is applied only if its `_n` is at least the one it holds, so a late older copy never
replaces a newer one. Reconciliation compares ids and numbers: a row that is behind the server's is a missing
doc, and for now the only repair for it is a stream reset (a refetch of the stream), until a fetch by id exists.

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
  before. `mongoSource` guarantees less, as its removal log is kept per tag: a `deleted` id never
  leaves the caller's tags, so the tags must be the visibility boundary. Within a tag a
  stream gets the events its scope and filter match on the logged membership values (see above); a filter
  the log cannot match, and events written by 0.3, reach every scope of the tag: there a narrowing
  `filter` reveals the ids (not the contents) of docs removed within the same tag, and sibling
  scopes receive harmless `deleted` events for ids they never had.
- **`ackCap` when paging on.** A source that continues from a position read in an earlier request (a
  checkpoint it handed out before) returns `ackCap`: the `ackedThrough` read before that earlier request (see
  `Source.pull`). Without it the stream can drain with an ack newer than its position: a write that finished
  later may sit before the position, unread, and the client stops replaying that mutation over a doc that
  lacks its effect, so the effect is missing until the doc is delivered again.
- **Current state.** A source sends a doc as it is now, never an older version of it. The write path relies
  on this: a doc delivered after a mutation was confirmed is taken to hold that mutation's effect already.

`mongoSource` with a filter function (no tag rules) emits no removal events, and `tracked`
sends no signals for it: a doc that leaves its view there is never sent as `deleted`. Such deletions surface only through
reconciliation (`reconcileAfter`, or `sync.resync()`), so keep `ids()` reachable for those collections.
A `removals` log keeps events `ttlDays` (default 30); a client whose checkpoint is older than `ttlDays − 1`
days is reset, so `ttlDays` must be at least 2. An unreadable checkpoint is answered with `reset` too.

## Meteor

`apartx:sync` is a Meteor package (3.x) that puts the server part above on a Meteor app: `Sync.Collection`
(a `Mongo.Collection` whose writes are tracked), the three transport methods and the signal publication. In
0.7 it is server-side only: on the client `Sync.Collection` is still a plain `Mongo.Collection` (the client part
comes in 0.8).

```sh
meteor add apartx:sync
npm install @apartx/sync mongodb   # mongodb: the same major as the app's Meteor driver (6.x for Meteor 3.6)
```

The package imports `@apartx/sync/server` and `@apartx/sync/server-mongo` from the app's `node_modules`. Meteor
ignores `package.json` `exports`, so the library ships a stub directory per subpath entry (`server-mongo/`,
`server/`...) that resolves them. The `mongodb` types and errors come from the app's copy, which must be
the one the library uses (errors are matched by name, so a second copy does not break the checks).

### Declaring and publishing

```ts
// imports/notes.ts (shared by client and server)
import { Sync } from 'meteor/apartx:sync'
export const Notes = new Sync.Collection('notes', { scope: true })

// server/notes.ts
Notes.publish({
  access: [{ field: 'ownerId', values: (ctx) => [ctx.userId] }],
  scope: 'projectId',
})
```

`new Sync.Collection(name, { scope, indexes, writes, version, ...options })` takes the options of
`Mongo.Collection` plus the definition fields of `defineCollection`. `publish(rules)` takes the rules of
[`mongoSyncServer().publish`](#server) without `collection` (tag rules: see [Access by tags](#access-by-tags)),
and may be called once per collection. Ids must be strings: a collection with `idGeneration: 'MONGO'` is not
synchronized. Call `await Sync.ensureIndexes()` on startup (the package creates no indexes itself; do it in a
migration) and **before the first pull**: the pull queries need them. `Notes.published` is the collection's
`Published` (`retag()`, `userTags(ctx)`, `backfill()`...), so a new rules version is rolled out with
`await Notes.published!.retag()`.

### What is tracked

After `publish()` these write through the library's tracked writes, so signals fire, the removal log is written
and `updatedAt`, the change number `_n` and the tags (`_tags`, `_tv`) are stamped:

| Call | Notes |
| --- | --- |
| `insertAsync` | the `_id` is generated (a Meteor id) when absent |
| `updateAsync` | modifier or replacement; `multi` for modifiers |
| `upsertAsync` | a string `_id`, taken from the selector or the document, or generated |
| `removeAsync` | one doc, or many |
| `rawCollection()` | the driver collection with tracked writes (see below) |

Writes through these methods run around Meteor's native ones: an update or remove first reads the docs once
(the tracked fields only), then writes. Every write is guarded on what it read: the caller's selector plus the
doc's change number and every tracked field (`_tags`, the fields of the tag rules, the membership fields), so it
applies only to a doc nobody changed in between. A single update, moving or not, that misses reads the doc again
and retries, up to 20 attempts, then throws `SyncError('retry')`. A `multi` update reads the matching docs once,
then writes them in batches of 1000 under one change number each, every doc on its own guard (16 side by side,
so a round trip per doc); the docs whose guard missed are read again under the selector and written in another
pass (up to 20 passes, then `SyncError('retry')`), and a doc that left the selector is dropped. So concurrent
claims (`updateAsync({ processed: false }, { $set: { processed: true }, $inc: ... }, { multi: true })`) stay
exact: a doc another writer took out of the selector meanwhile is not written again. `removeAsync` removes in
batches of 1000, only the docs still holding the number and tracked values read; a doc changed meanwhile is read
again by the next batch, and after 5 batches in a row that removed nothing while their docs kept changing it
throws a plain `Error` ("the docs kept changing during the removal"). When the read after a moving write fails
or finds the doc gone, the move is logged as a removal from the values before the write (safe: a pull drops an id
still in the caller's scope). A modifier that touches a field of the tag rules hides the doc and tags it before the
number goes, as under "Updates that change tags" in [Access by tags](#access-by-tags); when tagging fails the
doc stays hidden, the tags it left are signalled and the call throws.

**Upsert.** The insert attempt is pinned to its `_id`. A concurrent doc matching the selector therefore leads to
a second doc, as with MongoDB's own concurrent upserts. Residual: when the caller supplies the `_id` and the doc
is created concurrently and then moved by this upsert, that move is not logged (the daily reconciliation
repairs it).

**`rawCollection()`** is the driver collection with tracked writes (`trackedCollection`); it takes no write fence,
unlike the native methods. **`untracked()`** is the plain driver collection: its writes are invisible to sync.
`aggregate` with `$merge` or `$out` is not tracked, and the guard on an unpublished collection does not refuse it
either. **`hooks`**
(`Notes.hooks`) are the write rules of the published collection, for an application's own write layer.

Refused with an error: `dropCollectionAsync` (use `untracked().drop()`), an update with `multi` and a replacement
document, `multi` with `upsert`, and every write (through `rawCollection()` as well) to a collection that is not
published yet. A write that loses a race against a change of the doc between the read and the write reads again:
when the doc still matches the selector it is written again (as above), when it no longer does an update returns
`0` and leaves no trace, and an upsert inserts.

**collection-hooks** (`matb33:collection-hooks`, a weak dependency: used when the app has it). Its hooks run
outside the tracking and see the caller's call, as with a plain collection. `Notes.direct.*` writes are tracked and
skip the hooks. A subclass of `Sync.Collection` that overrides a write keeps its override under the hooks and in
`direct`.

**collection2** (`aldeed:collection2`) is untested with the package: its schema cleaning and validation around the
tracked writes is not covered.

**Meteor's mutation methods** (allow/deny, `insecure`) write through `_collection`, around the tracked writes, so
`publish()` refuses a collection that defined them (`defineMutationMethods: false` is the package's default) or
whose name already has them from another collection. `publish()` also refuses a dotted field in a tag rule.

**Untracked writers of the same collection.** A plain `new Mongo.Collection(sameName)` in the same process, or
another service without the package, writes the same MongoDB collection untracked: see
[Several writers on one database](#several-writers-on-one-database).

### Configuration

```ts
Sync.configure({
  context: async (userId) => ({ userId, roles: await rolesOf(userId) }), // default: { userId }; null refuses
  methods: false,             // no transport methods, no signal documents
  signal: { publish, subscribe }, // an external bus, default in-process
  limits, classify, onError, journal, removals, // as in mongoSyncServer
})
```

Call it before anything touches `Sync.server` (it throws afterwards). `Sync.accessChanged`, `Sync.ensureIndexes`,
`Sync.methods` and `publish()` touch it too: a `Sync.accessChanged` called before `Sync.configure()` builds the
server with the defaults, and the `configure()` that follows throws. Configure first, at startup. `Sync.server` is the process's
`mongoSyncServer`, created on first use: `Sync.server.pull / push / digest`, `changed(collection)`, and the rest of
[its interface](#server). `Sync.methods({ 'notes/create': handler })` registers the mutation handlers pushes run
(`handler(ctx, args)`), `Sync.ensureIndexes()` creates the indexes of the published collections. The change
numbers' heartbeat starts at server startup (`Sync.configure({ numbers })` tunes it); Meteor has no shutdown hook,
so call `await Sync.stop()` from your own (a process that does not is reaped once declared dead).

### Transport

Three Meteor methods: `apartx:sync/pull`, `apartx:sync/push` and `apartx:sync/digest`. Each takes the request
object of the protocol, calls `this.unblock()`, builds the context with `config.context(userId)` and runs the
server operation; responses hold only EJSON values (dates as `Date`). Errors are `Meteor.Error`s: `unauthorized`
(no user, or `context` returned null), `not_available` (`methods: false`), `rejected` for a `SyncRejected`
(`reason` is its message, `details.reason` the full reason), `internal` for an unexpected failure (reported to
`onError`, details hidden), and otherwise the `SyncError` code (`unknown_collection`...). A pull reports a failure
of one collection inside the stream (`streams[i].error`), the others still answer; digest throws.

With `methods: false` the three methods answer `not_available` and the signal publication is empty. A custom
transport calls `Sync.server.pull / push / digest` itself, or serves `Sync.server.handler(options)` over HTTP (see
`handler(options)` under [Server](#server)). **It must build the context with `Sync.contextFor(userId)`**, the
builder the methods use (it applies `Sync.configure({ context })` and returns null for no user or a refused one): a
context built by hand is rejected as unauthorized.

```ts
Sync.server.handler({ authenticate: async (req) => Sync.contextFor(await userIdFrom(req)) })
const res = await Sync.server.pull(await Sync.contextFor(userId), req)
```

### Signal

The publication `apartx:sync/signal` sends one document `{ _id: collection, n }` per published collection into
the client collection `apartx:sync/signals`. `n` grows when a write may concern the user: the event's keys
(the tags the write touched) meet the user's tags (`userTags(ctx)` of the collection), or the collection has a
filter function. The collections are those published when the subscription starts; one published later is not in
it. A user's tags are read once per subscription (Meteor reruns the publication when the user changes) and again
on `Sync.accessChanged([userId])`, which then wakes the user on every collection (a stream whose tags changed
resets under the new ones). The publication subscribes to the bus before reading the tags and replays the events that came in
meanwhile, an `accessChanged` of the user included, so none is lost.

When `context` returns null for the user, or `context` or a tag rule's `values` throws (reported to `onError`),
the publication is ready and silent: no signal documents, no wakes. It keeps listening, so a later
`Sync.accessChanged` of the user reads the context again, and once it lets the user in, adds the documents and
wakes the user (while it still refuses, nothing is sent). For a user let in before, a re-read whose context
returns null wakes the user once (the pull then fails `unauthorized`), then it is silent; one that throws is
reported, wakes the user once, and from then on every write to the collection wakes it (a wake reveals nothing,
the pull checks access). A re-read that throws for a user never let in is reported and changes nothing: the
user stays out, with no signal documents and no wakes. Either way a later `accessChanged` re-reads again. With several server processes, give
`Sync.configure({ signal })` a shared bus (Redis pub/sub, NATS...): `publish` gets the events of this process,
`subscribe(listener)` returns the unsubscribe function and delivers every process's events.

### Several writers on one database

1. **A service asks the server to write** (`/_service`, DDP, REST): the write goes through the server's
   `Sync.Collection`, so it is tracked and there is nothing to do. This is the recommended way.
2. **A service writes into a synced collection itself.** It adds the package, declares the same
   `Sync.Collection` with the same `publish` rules (keep the rules in a server module shared by the services) and
   turns the transport off with `Sync.configure({ methods: false })`. Its writes take numbers from the shared
   `sync-numbers` records, stamp `_n` and `updatedAt` and log removals in the shared removal log (the database
   is the same); each such process keeps its own heartbeat in `sync-processes`. Signals reach clients connected to another
   service only through a shared bus (`Sync.configure({ signal })`); without one the change arrives at the next
   poll, correctly.
3. **Code without the package** (non-Meteor code, a shell, a service not migrated yet): a write made
   around the library carries no change number, so it is **not delivered** (setting `updatedAt` or `_n` by hand
   does not help: the number must come from the service record); removals and moves are seen only after the
   daily reconciliation. The package cannot catch these, so route every write through the library.

## Writes

### The model

A write is a **mutation**: a name and arguments. `sync.mutate` puts it in a local queue (the outbox, in
IndexedDB) and runs its `apply` at once against the local tables, so the UI shows the change before the
server has seen it. The queue is sent to the server in order, one mutation at a time, whenever it can be
reached; the server runs a **handler** for each one.

**The server is always right.** What the client shows is the server's data as last pulled, with the `apply`
of every queued mutation replayed over it in order. Each round restores the server versions of the docs
the queue touched, writes what the server sent, and replays the queue again. A mutation leaves the queue
once the server has run it *and* a pull has delivered its effect, so a confirmed change does not flicker
off and back on. From then on the doc shows exactly what the handler wrote: if the handler wrote something
else than `apply` predicted (or nothing), the UI moves to the server's version. A confirmation guarantees only
what the handler itself wrote.

### Mutations

```ts
import { createSync, defineCollection, defineMutation } from '@apartx/sync'

const notes = defineCollection<Note>({ name: 'notes', scope: true, indexes: [{ projectId: 1 }] })

const pinNote = defineMutation<{ id: string; pinned: boolean; at: number }>({
  name: 'notes/pin', // the name on the wire; `a/b/c` is fine
  async apply(tx, { id, pinned, at }) {
    // tx reads and writes the local tables; reads see the writes made so far
    await tx.notes.updateAsync(id, { $set: { pinned, updatedAt: new Date(at) } })
  },
})

const sync = createSync({ /* ... */ collections: { notes }, mutations: { pinNote } })

const seq = await sync.mutate.pinNote({ id: 'note-1', pinned: true, at: Date.now() })
```

`mutate.<key>(args)` resolves with the mutation's `seq` once it is queued and applied locally; sending
happens in the background (a running scheduler starts at once; with `autoStart: false`, call `sync.push()`
or `sync.pull()`). Arguments must be structured-cloneable and encodable for the wire (plain data and `Date`s).

`tx` has, per collection, `findOneAsync`, `find(selector, { sort, limit, skip }).fetchAsync()`,
`insertAsync`, `updateAsync` and `removeAsync`. `apply` is all or nothing: it runs in one IndexedDB
transaction, and if it throws nothing is written and `mutate` rejects with that error. Rules for `apply`:

- **Await only `tx` calls** (and other Dexie work). Awaiting anything else — `fetch`, a timer, an unrelated
  promise — lets IndexedDB commit the transaction early, and the rest of `apply` fails.
- **Depend only on `args` and what `tx` reads.** `apply` is replayed over fresh server data on every round
  while the mutation is queued; put ids, timestamps and random values into the arguments, not into `apply`.
- An `apply` that fails on replay (the doc it needs is gone on the server, say) is skipped with a console
  warning, once per `seq`, and only while the mutation is unsent; once it is sent, a failing replay is skipped
  silently. The mutation stays queued and is still sent.
- A mutation without `apply` has no local effect; it is only sent.

### Built-in CRUD

`writes: 'crud'` on a collection gives it `insertAsync`, `updateAsync` and `removeAsync`, queued as the
mutations `<name>/insert`, `<name>/update` and `<name>/remove` (names ending that way are reserved).

```ts
const notes = defineCollection<Note>({ name: 'notes', scope: true, writes: 'crud' })

const id = await sync.collections.notes.insertAsync({
  _id: sync.id(), projectId: 'project-1', title: 'New', pinned: false, updatedAt: new Date(),
})
await sync.collections.notes.updateAsync(id, { $set: { title: 'Renamed', pinned: true } })
await sync.collections.notes.removeAsync(id)
```

- Each call resolves once the mutation is queued: `insertAsync` with the `_id`, the others with the number of
  local docs changed (0 or 1).
- The client chooses the `_id`. `sync.id()` returns a random v4 UUID; use it (or any id as unguessable).
- Update operators allowed: `$set`, `$unset`, `$inc`, `$push`, `$pull`, `$addToSet`; `_id` cannot change.
  Anything else is refused at the call with `bad_request`. Fields the server protects (see below) are only
  known there: such an update is applied locally and then rejected (`forbidden_field`).
- A collection without `writes: 'crud'` throws `not_available` from these methods.

### Online mutations

`online: true` marks a mutation that must not wait offline (a payment, an invite):

```ts
const shareNote = defineMutation<{ id: string; email: string }, { url: string }>({
  name: 'notes/share',
  online: true,
})

try {
  const { seq, result } = await sync.mutate.shareNote({ id: 'note-1', email })
  openLink(result?.url) // what the handler returned; `undefined` if it returned nothing
} catch (error) {
  // SyncError 'offline' | 'outcome_unknown' | 'closed', or SyncRejected with the server's reason
}
```

It has no local effect (`apply` is ignored) and never waits in the queue for the network. It is sent at once, after the
mutations queued before it, and the promise resolves with `{ seq, result }` when the server has run it; the
data it wrote arrives with the round that follows. (A queued mutation's `mutate` still resolves with the bare
`seq`.) `result` is the value the handler returned, `undefined` when it returned nothing. The second type
parameter of `defineMutation<Args, Result>` types it; the library does not check it, so validate what you
need. `Date`s arrive as `Date`s. Only online mutations get a result: a queued mutation's return value is
neither stored nor sent. It rejects:

- `offline` — offline when called, or the network went away before its turn (it was never sent);
- `SyncRejected` — the server rejected it (`error.reason`);
- `outcome_unknown` — sending stopped at it (network loss, a timeout, an `unauthorized` answer, `busy` because
  the same `seq` is still running, or a server error). It is then **cancelled**:
  the client sends a cancel for that `seq`, and the server either records it as cancelled, so the handler
  never runs for it, or, if it had already run, keeps its outcome. Which of the two happened is not reported
  back; look at the data after the next round;
- `closed` — `sync.close()` was called, or the tab went away. Its row is cancelled by the next push of any tab;
- `result_too_large` — the mutation **ran**, but its result was longer than the server's `limits.result` (16 384
  characters of the encoded value by default) or could not be encoded, so it was not stored and not sent.
  Do not retry blindly: read the data after the next round. A repeat of that `seq` gets the same answer while
  the journal still keeps its outcome (`keep`); an evicted outcome answers a bare `{ ok: true }`.

### The queue

```ts
sync.status.subscribe(({ pending }) => showUnsent(pending)) // queued mutations not sent yet
await sync.pending('notes', 'note-1')                        // has a queued apply changed this doc?

sync.outbox.subscribe((rows) => render(rows))   // { seq, name, args, at, sent?, attempts? ... }
sync.rejected.subscribe((rows) => render(rows)) // the same plus { reason: { code, message }, rejectedAt }
await sync.rejected.retry(seq)   // queue it again under a new seq, at the end of the queue; resolves with it
await sync.rejected.discard(seq) // forget it
await sync.push()                // send now; rejects with the error that stopped the queue
```

No mutation accepted into the queue is lost silently: it is either run by the server or moved to
`sync.rejected` with a reason, and its local effect is taken off at once. Reasons come from the server
(`forbidden`, `forbidden_field`, `conflict`, `bad_request`, `unknown_mutation`, `cancelled`, your handler's
own) or from the client:
`server_error` after `pushAttempts` (default 5) server errors on the same mutation. A network failure,
`unauthorized`, or a server answer `busy` is not an attempt: the queue simply waits and tries again later.
The queue stops at a mutation that cannot go now and the rest waits behind it; a rejected one does not
block, the next one is sent. Mutations sent after a rejected one were applied locally on top of it, so
handlers should cope with what they find (an update of a doc whose insert was rejected finds nothing).

`sync.pending(collection, id)` is true while a queued `apply` has changed the doc; mutations without `apply`
(online ones included) mark no doc. `status.pending` counts the mutations not sent yet.

### Server side

With `mongoSyncServer`, handlers are registered by `sync.methods` (the journal is already there); the example
is in "Server"; the rest of this section holds for both forms. Without the facade:

```ts
import { createSyncServer, SyncRejected } from '@apartx/sync/server'
import { mongoJournal } from '@apartx/sync/server-mongo'

const journal = mongoJournal(db.collection('sync-journal'))
await db.collection('sync-journal').createIndexes(journal.requiredIndexes()) // a TTL index

const server = createSyncServer<Ctx>({
  identify: (ctx) => ctx.userId,
  sources: { notes },
  journal,
  mutations: {
    // Keyed by the mutation's name; `args` come from the client: validate them.
    'notes/pin': async (ctx, args) => {
      const { id, pinned } = args as { id: string; pinned: boolean }
      if (typeof id !== 'string' || typeof pinned !== 'boolean') {
        throw new SyncRejected({ code: 'bad_request', message: 'bad arguments' })
      }
      // Only the caller's own docs; a tracked() write stamps updatedAt and signals the change.
      await notesWrites.updateOne({ _id: id, projectId: { $in: ctx.projectIds } }, { $set: { pinned } })
    },
  },
})
```

- **Handler arguments and result.** A handler is `(ctx, args, info) => result`. `info` is `{ clientId, seq }`
  (`PushInfo`; the type of a handler is `MutationHandler`): the same pair for every repeat of one mutation, so
  `` `${clientId}:${seq}` `` is an idempotency key to pass to an external service (a payment, an email). What
  the handler returns is the mutation's result: for an online push the server stores it, encoded, in the
  journal outcome and answers it, and a repeat of the `seq` answers the recorded result without running the
  handler while the journal still keeps its outcome (`keep`); an evicted outcome answers a bare `{ ok: true }`.
  For a queued push nothing is stored. `limits.result` caps the encoded result (default 16 384
  characters); a longer or unencodable one is not stored, the mutation still counts as run, the answer is
  `{ ok: true, tooLarge: true }`, and `onError` is called. `limits.result × keep` (× up to 3 bytes per
  character) must fit the journal's storage — for `mongoJournal` a 16 MB document; a result the journal fails
  to store is recorded and answered as `tooLarge` too.
- **The journal** records, per client, which `seq`s have run and how they ended, so a mutation repeated
  after a lost answer gets its recorded answer instead of running again. `mutations` require one.
  `mongoJournal(collection, { keep?, runTimeout?, ttlDays? })` keeps one document per client; create
  `requiredIndexes()` before serving pushes. `memoryJournal()` lives in process memory: for tests and a single
  server process only (a restart forgets it, and repeats then run again). `keep` (100) is how many outcomes
  per client are kept; `ttlDays` (90) how long an inactive client's record lives.
- **At least once.** A handler runs once per `seq` in the normal case, but may run again: when it threw an
  error that is retried, when its server died before recording the outcome, or when it ran longer than
  `runTimeout` (default 60 s) and a repeat took over meanwhile. **Set `runTimeout` above your slowest
  handler**, and write handlers so a second run is harmless: an insert uses the client's `_id` (a repeat finds
  the doc), an update sets values rather than blindly incrementing where that matters.
- **Order is the client's.** The server runs one client's mutations in its `seq` order and never runs a `seq`
  at or below the last finished one. It does not check for gaps: the client sends one mutation at a time from
  the head of its queue, and a skipped `seq` is one it already rejected locally.
- **Outcomes.** A handler that returns has run (`ok`). One that throws `SyncRejected({ code, message })` is
  rejected for good; the client moves it to the rejected list with that reason. Any other error is reported to
  `onError` and answered `retry`: the client sends it again later. `classify(error)` overrides this
  (`'reject'` or `'retry'`); a non-`SyncRejected` error classified `reject` gets the code `rejected`. An unknown
  name is rejected as `unknown_mutation`.
- **Signals.** A push sends no change signal by itself. A handler that writes through `tracked()` signals the
  collections it touched; one that writes another way must keep the source's obligations itself (stamp
  `updatedAt`, log removals) and call `server.changed(collection, keys?)`. An application's own write layer can use `writeHooks` instead (see
  below).
- **One user per client.** The journal ties a client id to the first user that pushed with it; the same client
  id under another user gets `unauthorized`. Use a database `name` per user.
- While a mutation of a client runs, the server answers that client's pulls `busy` (see the Client section): a
  page read meanwhile could hold the mutation's effect before it is recorded as finished.

### Delegating to an existing operation layer

If the application already has functions that do the writes (with their own validation, permissions and
errors), the `mutations` map can delegate to them instead of repeating that logic:

```ts
import { createSyncServer, type MutationHandler } from '@apartx/sync/server'

// The application's own layer: name -> function. It throws its own errors.
const operations: Record<string, (user: User, args: any, key: string) => Promise<unknown>> = {
  'notes/pin': pinNote,
  'notes/share': shareNote,
}

const delegate = (name: string): MutationHandler<Ctx> => (ctx, args, { clientId, seq }) =>
  operations[name](ctx.user, args, `${clientId}:${seq}`) // the key makes an external effect idempotent

const server = createSyncServer<Ctx>({
  /* identify, sources, journal ... */
  mutations: Object.fromEntries(Object.keys(operations).map((name) => [name, delegate(name)])),
  classify: (error) => (error instanceof NotesError && error.permanent ? 'reject' : 'retry'),
})
```

- The returned value becomes the result of an online mutation, so `online: true` mutations get the
  function's answer.
- `classify` maps the layer's errors: `'reject'` moves the mutation to the client's rejected list (with the
  code `rejected` for an error that is not a `SyncRejected`; throw `SyncRejected` from the delegate to pick
  the code and message yourself), `'retry'` sends it again later. Unclassified errors are retried, so map every
  permanent one.
- The layer's writes must still keep the source's obligations. `writeHooks(source, { signal })` from
  `@apartx/sync/server-mongo` is `tracked()` split into steps, for a write layer that makes its own driver
  calls (a `Published` object carries one as `hooks`). A write takes a **ticket** (`hooks.begin()`: a change
  number, in flight until `ticket.release()`), and the steps go in this order (see
  [How the feed is ordered](#how-the-feed-is-ordered)):

  1. `begin` takes the ticket; everything after it runs in `try`, and `release()` in `finally`, whatever
     happens (an unreleased number holds every reader back until the process is declared dead);
  2. read the doc by `hooks.projection`;
  3. `ticket.ahead([doc])`: when the doc already carries this number or a higher one (another writer overtook
     this one), takes a fresh one above it, so a doc's number only grows;
  4. when the write can take a doc out of its tags or scope (`moves(modifier, doc)`, a delete, a replace),
     `hooks.leaving([doc], ticket)` logs the departure under the ticket's number, with every tag the doc had,
     **before** the doc is written;
  5. `ticket.assertAlive([doc._id])` (the `_id`s the write may change: `release()` stamps them again should
     the write land too late), then the write, filtered by `{ ...filter, _id, ...hooks.unchanged(doc) }` (the doc
     still carries the number and the rules version it was read with) and with `maxTimeMS` no longer than the
     numbers' `writeTimeoutMs`. Nothing matched: read again and repeat from step 3;
  6. when the write can change the doc's tags (`retags(modifier, doc)`: the modifier can, or the doc was tagged
     under other rules), `hooks.update(modifier, ticket, doc)` has made the write hide the doc
     (`_tags: ['~retag']`): `await hooks.settleTags(id, ticket)` reads it, tags it by the rules and stamps the
     tags, still before `release()`. Should it throw, the doc stays hidden: signal the tags it left
     (`hooks.removed([doc])`) and let `retag()` repair it. `insert` and `replace` stamp the tags themselves
     (`hooks.tagsOf(doc)` computes them).

  A transaction's `{ session }` goes to `begin` and `leaving`: the number is taken outside the session and held
  after `release()` until the session ends.

```ts
const hooks = writeHooks(notes, { signal: (keys) => server.changed('notes', keys) })

// insert: stamp updatedAt and the number, write, then signal
const ticket = await hooks.begin()
try {
  const doc = hooks.insert({ _id: id, projectId, title }, ticket)
  ticket.assertAlive([id])
  await col.insertOne(doc)
  hooks.inserted(doc)
} finally {
  await ticket.release()
}

// update of one doc that may move (`moves` says whether the modifier can touch a field of the tag rules, a
// membership field or an unknown operator, or the doc read was tagged under other rules). The write is
// conditional on the number and the rules version the doc was read with.
const ticket = await hooks.begin()
try {
  for (;;) {
    const [before] = await col.find({ _id: id }, { projection: hooks.projection }).toArray()
    if (!before) break
    await ticket.ahead([before])
    const update = { $set: { ownerId } }
    const modifier = hooks.update(update, ticket, before)
    if (hooks.moves(update, before)) await hooks.leaving([before], ticket) // the trace first
    ticket.assertAlive([id])
    const res = await col.updateOne({ _id: id, ...hooks.unchanged(before) }, modifier)
    if (res.matchedCount === 0) continue // someone wrote it meanwhile: read again
    if (hooks.retags(update, before)) {
      try {
        await hooks.settleTags(id, ticket) // the doc was written hidden: tag it before the number goes
      } catch (e) {
        hooks.removed([before]) // it stays hidden: signal the tags it left
        throw e
      }
    }
    const [after] = await col.find({ _id: id }, { projection: hooks.projection }).toArray()
    hooks.updated([before], [after]) // signals the keys of both
    break
  }
} finally {
  await ticket.release()
}

// update that cannot move the doc: no trace, so `touched` signals what was read before.
//   hooks.touched([before])

// replace: `hooks.replace(newDoc, ticket, { id: before._id })` is the stamped replacement (`id` tags a
// replacement without an `_id`, for a rule on `_id`); log the departure first, pass the projection before and the
// new doc (with its `_id`) to `updated` after.

// delete: log the departures first, then delete the docs still unchanged, then signal.
const ticket = await hooks.begin()
try {
  const gone = await col.find({ _id: id }, { projection: hooks.projection }).toArray()
  await ticket.ahead(gone)
  await hooks.leaving(gone, ticket)
  ticket.assertAlive([id])
  const res = await col.deleteOne({ _id: id, ...hooks.unchanged(gone[0]) })
  if (res.deletedCount > 0) hooks.removed(gone)
} finally {
  await ticket.release()
}
```

  `tracked()` is built on these steps (a batch of docs shares one ticket), so the two cannot drift apart. The
  sketches above leave out the retry bounds and the batching `tracked()` adds. `leaving` logs a departure for a
  doc that may in the end not have left: harmless, a read checks the doc again. `updated`, `removed`,
  `touched` and `inserted` only signal: they log nothing.

  Bulk writes through `tracked()` work in batches of `{ batch }` docs (default 1000):

  - `deleteMany` reads the filter through one cursor and holds one batch in memory (the projections of its
    docs): under one change number it logs the batch's removals, deletes the batch and signals, then takes the
    next. When the cursor is done it
    reads the filter again until it is empty, so a doc that started matching during the run is deleted too.
    `updateMany` holds the projections of all matching docs from before the write, plus one chunk read after
    it, and writes them in chunks of `batch`.
  - A batch's ids go in one `$in`, so keep `batch` in the thousands: a value of hundreds of thousands hits
    the 16 MB BSON document limit.
  - A failure midway leaves the batches already done done, with their removals logged and signalled. A re-run
    of `deleteMany` with the same filter finishes the rest. The removals are logged before the docs are
    deleted, so a batch whose log write failed is not deleted; a trace left for a doc that survived is harmless.
  - Run bulk cleanups through the wrapper, not around it: a `deleteMany` straight on the collection removes
    docs with no removal event and no number, and only reconciliation (`resync`) repairs the clients.

### CRUD on the server

Sources with `write` serve the built-in `<collection>/insert|update|remove` mutations. The server checks the
arguments and the update operators first (`bad_request`, `forbidden_field`); then:

- `update` / `remove` of a doc that does not exist **or that the caller cannot see** succeeds without effect.
  The two answers are the same, so a foreign id is never disclosed, and a repeat after a delete is harmless.
- `insert` of an `_id` that exists and that the caller can see succeeds without effect (a repeat). An `_id`
  that exists but belongs to someone else is rejected as `conflict` — the one answer that shows a foreign id
  exists, which is why ids are random UUIDs.
- A write the source's rules forbid is rejected as `forbidden`.

`mongoSource` accepts writes only with `writes: { allow(ctx, op, doc) }`:

```ts
const notes = mongoSource<Ctx, Note>({
  /* ...as above, with tag rules... */
  writes: { allow: (ctx, op, doc) => op !== 'remove' || !doc.pinned },
})
```

- It needs tag rules: with a filter function it throws at construction, since nothing would stop a write from
  setting the fields the filter reads.
- A write reaches only `{ _id, _tags ∈ the caller's tags }` (with `removedAt`, only live docs). An insert must
  carry one of the caller's tags. `allow` sees the new doc for insert and the current doc otherwise.
- Updates may not name `_id`, a field of the tag rules, `_tags`, `_tv`, `updatedAt` or `removedAt`
  (`forbidden_field`), so an update cannot move a doc out of the caller's access.
- Writes go through `tracked()`; `remove` sets `removedAt` when the source has one, and deletes otherwise.
- A MongoDB error that will repeat (a bad value, a unique index, a schema validator) rejects the write as
  `bad_request`. One labelled retryable or transient, a known network, stepdown or timeout code, and a network
  error are retried.
- A `$pull` condition is a query: MongoDB runs it on the server, the query engine runs it locally.

`memorySource` takes `owns(ctx, doc)` (whether the caller may write the doc at all; default
`visible(ctx, null, doc)`), `allow(ctx, op, doc)` and `modify(doc, modifier)` (needed for updates, e.g.
`(doc, m) => mingoEngine().modify(doc, m)`).

### Over HTTP

`fetchHandler` serves `op: 'push'` next to `pull` and `digest`, and `httpTransport` sends it:

| Answer | Meaning |
| --- | --- |
| `200 { ok: true }` / `200 { cancelled: true }` | run (or already run) / cancelled |
| `200 { ok: true, result }` | an online mutation ran; `result` is what the handler returned (encoded for the wire) |
| `200 { ok: true, tooLarge: true }` | an online mutation ran but its result was too large to keep; the client rejects with `result_too_large` |
| `409 { error: { code: 'rejected', ... }, reason: { code, message } }` | rejected for good; the client gets `SyncRejected(reason)` |
| `503 { error: { code: 'retry' } }` | the handler failed; send it again later |
| `503 { error: { code: 'busy' } }` | this mutation (or, for a pull, one of this client) is still running |
| `401` / `400` / `500` | as for pull |

## Limits

- `_id` must be a string (`mongoSource` fails a pull on any other type).
- The client store is Dexie over IndexedDB only.
- Writes: a handler runs **at least once** (see Server side): repeats must be harmless, and `runTimeout`
  must exceed the slowest handler, or a slow run and its repeat can overlap.
- Writes: `apply` writes all or nothing, and only while it awaits nothing but `tx` and Dexie.
- Writes: the outcome of an online mutation can be unknown (`outcome_unknown`); it is cancelled if it has not
  run, and the caller is not told later which of the two happened.
- Writes: one push at a time per database, across tabs; the queue goes in `seq` order and stops at the first
  mutation that cannot go now.
- Writes: the outcome of an online mutation is kept for the tab that waits for it, found through Web Locks
  (`navigator.locks.query`). Where that is missing, a tab sees only its own locks: opening or pushing in one
  tab can cancel another tab's online mutation that is still waiting (its caller gets `outcome_unknown`).
- Writes: while a handler of this client runs, its pulls are answered `busy` and its reads pause. A hung
  handler pauses them up to `runTimeout`; back-to-back online mutations can keep them paused for as long as
  they go on. A busy pull is quiet (no error, no backoff).
- Writes: a client id belongs to one user (see Server side). `mongoJournal` forgets a client after `ttlDays`
  without activity; if a mutation ran but its answer never reached a client that then stayed away that long,
  it runs again when that client returns.
- Writes: a live stream that keeps failing keeps confirmed mutations in the outbox (still shown, correctly)
  until it recovers or its scope lease lapses (`scopeLease`, 15 minutes by default).

- Indexed fields must hold scalars, not arrays. Queries served from that index can miss a doc that holds an
  array there; the client warns once per collection and field.
- `mongoSource` needs a replica set (majority writes, majority reads in a causally consistent session): a
  standalone server fails `ensureIndexes()`.
- `mongoSource`: every synced doc needs a change number (`_n`, or the `numberField` option), a non-negative
  integer. Tracked writes stamp it; existing docs need `backfill()` once, or a first load meeting one fails
  with `internal`. A write made around the library carries none and is not delivered.
- `mongoSource`: `updatedAt` is stamped on every tracked write for the application's use; nothing in the sync
  depends on it, and the old `lagMs` option is gone.
- A process that stops beating for `deadAfterMs` (default 30 s) loses its in-flight numbers; if it wakes in the
  middle of a write, the write fails with `retry`, and a write that lands after its number was dropped is
  stamped again under a fresh one (a device that read past the old number misses the doc until then). The numbers of a live process's slow write keep the safe mark
  behind them until it finishes: devices still read, but only up to that mark.
- `mongoSource`: each `snapshotIndex` field holds a string, a number or a Date on every synced doc; the types
  may be mixed. Anything else fails the pull, naming the doc and the field. An array there is not supported
  and is not reliably detected.
- `mongoSource`: a tag is at most 512 characters; a field rule's values are strings or finite numbers (an array
  field: of those). The first load reads one query per tag of the caller, so a doc holding two of them may come
  twice.
- `mongoSource`: a change of the caller's tags, or of `rulesVersion`, resets the caller's streams of the
  collection (they load again); from 0.11 only the difference is read.
- `mongoSource`: while a doc is tagged under another `rulesVersion`, the collection is not read
  (`stale_rules`) until `retag()` ran.
- `mongoSource`: the incremental phase and the removal log run one query per 100 tags for each
  page, merged in the process (no in-memory sort). So an incremental page and a removal read each fetch up
  to one page (`limit + 1` docs or events) per 100 tags, and those queries run in parallel: a list
  of 1000 tags reads up to ten pages to return one.
- `fetchHandler` reads the whole request body: put a body size limit in your HTTP framework.
- `live()` keeps the last `error` until the next successful delivery.
- Types are tested with `moduleResolution: bundler`.

### Short-lived display effects

The tables are "server truth plus the queue". A few cases show a confirmed mutation's effect twice, or
computed from data that already holds it, until the stream involved drains — usually within the same or the
next round, seconds apart:

- A doc moved by the server from a stream that has caught up into one that has not: until the second stream
  drains, a confirmed mutation can show its effect on that doc twice (an `$inc` counted twice, say).
- A confirmed `apply` that reads one doc and writes another computes the second from the first's server
  version, which already holds the effect, until it leaves the queue.
- A stream reset by reconciliation (a missing id) can show such a double effect until it drains again.
- Bumping a collection's `version` (or changing its indexes) while confirmed mutations are still queued:
  until the refetch drains, their effects can show twice.

## Upgrading from 0.9

0.10 replaces the one access field of a collection with tags (see [Access by tags](#access-by-tags)); nothing of
0.9 is kept compatible. The protocol version stays 2: a 0.9 client keeps working, and a stream position the 0.9
library stored is answered `reset` (the device loads the stream again).

- **`access` is a list**: `access: [{ field, values }]` in `publish` and `mongoSource`; the 0.9 object form throws
  at `publish`. `mongoSource` no longer takes the 0.9 field/values pair: the same rule goes into `access`. New:
  `tags` (tags a field rule cannot say: `public`, a role) and `rulesVersion`. A field rule's field may now hold an
  array (one tag per element).
- **Docs carry `_tags` and `_tv`**, stamped by every tracked write and never sent to clients. On an existing
  collection run `backfill()` (if not done yet) and then `retag()` before serving: until every doc carries the
  current `_tv`, the collection answers `stale_rules`.
- **Run `ensureIndexes()` again**: tag mode needs `{ ...indexKeys, _tags: 1, _n: 1, _id: 1 }`,
  `{ _tags: 1, ...snapshotIndex, _id: 1 }` and `{ _tv: 1, _id: 1 }`, and the removal log reads through
  `{ collection: 1, tags: 1, n: 1, _id: 1 }` (`removals.ensureIndexes()`); the indexes on the 0.9 access field can go.
- **New error code `stale_rules`** (HTTP 503): a collection holding a doc tagged under another rules version is
  not read until `retag()` ran; a read meeting such a doc mid-request refuses it too. Roll new rules out as
  "deploy, then `retag()`".
- **New**: `retag({ docs: 'stale' | 'all', batch })` resolving `{ checked, fixed, failed }`, `userTags(ctx)` on
  each `Published`, and `accessChanged(userIds)` on `createSyncServer`, `mongoSyncServer` and Meteor's `Sync`; the
  signal events gain `{ users }` beside `{ collection, keys }`, so a custom bus carries both.
- **The removal log keeps tags**: an event carries the tags the doc left instead of its access value. Events
  written by 0.9 do not reach 0.10 readers; streams reset anyway on the upgrade.
- **Updates touching a field of the tag rules** cost a second write (the doc is hidden, then tagged), and the
  built-in CRUD refuses them (`forbidden_field`).
- **`writeHooks`**: `retags(modifier, doc)`, `settleTags(id, ticket)` and `tagsOf(doc)` are new; `projection`
  and `unchanged` include `_tv`, and `update`, `moves` and `retags` take the doc read as their last argument (a
  doc tagged under other rules is hidden and tagged anew); a write layer of its own must pass it, and call
  `settleTags` after an update `retags` says hides the doc (see
  [Delegating to an existing operation layer](#delegating-to-an-existing-operation-layer)).
- **Meteor**: a signal subscription whose context refuses the user, or fails, at its first read keeps listening,
  and a later `Sync.accessChanged` of the user can let it in.

## Upgrading from 0.8

0.9 replaces the time-based read position with change numbers; nothing of 0.8 is kept compatible. A 0.8 client
sends no protocol version and is answered `upgrade_required` until the app reloads with 0.9; a stream position
the 0.8 library stored on the device is then answered `reset` (the device loads the stream again), not an error.

- **Mongo must be a replica set**; `ensureIndexes()` refuses a standalone server.
- **`lagMs` is removed** from `mongoSource` and `publish`, and so is the transaction time limit.
- **`mongoSource` requires `numbers`** (a `mongoNumbers(db)`, shared by all the sources of a process) and takes
  `numberField` (default `'_n'`). `mongoSyncServer` and the Meteor package create it for you (`numbers` option,
  `start()` / `stop()`, `Sync.stop()`); with the lower-level pieces call `numbers.ensureIndexes()` and
  `numbers.start()` yourself. Run `ensureIndexes()` again: the indexes now lead with the change number.
- **A custom `Numbers`** (one not made by `mongoNumbers`, which does all of it) must provide, besides `take`,
  `release`, `safe`, `start`, `stop`, `ensureIndexes` and `writeTimeoutMs`, the liveness members `epoch`,
  `assertAlive(epoch?)`, `liveness`, `lost` and `beat`, `register`, and `defer(job)`: keep a `DeferredJob` and
  call its `run()` on every heartbeat tick until it resolves `true`, and its `abandon()` on `stop()` (the write
  hooks hand over the repair of a late write that could not finish at once).
- **Run `backfill()` once** on every existing collection before serving, or its first loads fail with `internal`.
- **`writeHooks` has a new contract**: `begin()` returns a ticket, `insert`, `update` and `replace` take it, and
  `leaving` logs a departure before the doc write. `updated` and `removed` only signal now (they no longer log
  and take no `{ session }`). See [Delegating to an existing operation layer](#delegating-to-an-existing-operation-layer).
- **Writes outside the library are not delivered** any more (a hand-set `updatedAt` used to be enough).
- **Protocol version 2**: requests carry `v` and `app`; `createSync({ app })`, `minApp` on the server and the
  facade, `upgrade_required` and `status.upgrade`. Old clients are refused, after the transport's own
  authentication.
- A device applies a doc only if its `_n` is at least the one it holds. A custom `Source` that numbers its docs
  sends `_n` with each change and lists `{ id, n }` from `ids()`; one that does not keeps working without it.

## Upgrading from 0.7

Nothing breaks. Without the `worker` option nothing changes: everything runs in one thread as before. New:
`worker` and `applyTimeout`, see [Worker](#worker), and the built worker file `dist/worker.js`. Internally the
write path was split into a core and its applier: `WriteDeps` changed shape and `createTx` is gone, neither
of them public.

## Upgrading from 0.6

Nothing breaks. The core did not change behaviour; the package now also ships the stub directories of the
subpath entries (`server-mongo/`, `server/`, `engine-mingo/`, `engine-minimongo/`, `tracker/`, `svelte/`) in `files`,
which Meteor needs, and driver errors in `server-mongo` are recognized by name, so a second copy of `mongodb`
(a Meteor app's) is accepted. New: the Meteor package, see [Meteor](#meteor).

## Upgrading from 0.5

Nothing breaks: `mongoSource`, `tracked`, `writeHooks`, `mongoRemovals`, `mongoJournal` and
`createSyncServer` keep their signatures and behaviour for existing calls. New:

- `mongoSyncServer` (see "Server"): sources, tracked writes, removal log, journal and `fetchHandler` from one
  call. The lower-level pieces stay as they were.
- `tracked` gained `insertMany`, `replaceOne`, `findOneAndUpdate`, `findOneAndDelete` and `bulkWrite`;
  `updateOne` accepts `upsert` and a replacement (a modifier without operators); every operation takes the
  driver's options last, `session` included, and passes it to the removal log. `trackedCollection` exposes them
  with the driver's interface.
- An update that cannot move a doc between scopes no longer re-reads it, and writes nothing to the removal
  log. The check is conservative (an unknown operator reads as before), so the only visible change is fewer queries.
- `writeHooks` gained `replace`, `touched` and `moves`, and `updated` / `removed` take `{ session }`. A
  `Removals.record` call takes the session too, as an optional last argument. A custom `Removals`
  implementation should forward that `{ session }` to its own write; otherwise its events are written outside
  the caller's transaction and survive an abort.
- `updateMany` with `upsert: true` (directly or inside `bulkWrite`) throws `updateMany: upsert is not supported`.
- With the `session` now passed through, a write can run inside a transaction (since 0.9 it needs no time limit:
  see [Writes through the published object](#writes-through-the-published-object)).
- `raw` and `explain` are refused by every tracked write (they change what the driver returns).

## Upgrading from 0.3

- `removals.read` now goes through the index `ensureIndexes()` creates and fails without it: run
  `removals.ensureIndexes()` before deploying.
- A source with `removals` in access mode whose `scope()` or `filter` reads a field outside
  `membershipFields` no longer works: a static filter fails `mongoSource` at construction, a scope fails the
  pull, naming the field. Add the field to `membershipFields`.
- Removal events now keep the doc's membership values, so the log grows with large membership fields. Events
  written by 0.3 have no values: they reach every scope of their access value, as before, until they expire
  (`ttlDays`). Events written by 0.4 remember which fields they logged, so adding a field to
  `membershipFields` later is safe.
- A dotted `membershipFields` entry, which 0.3 accepted and never logged, now fails `mongoSource` at
  construction: name the top-level field instead.
- `snapshotIndex` fields may now mix strings, numbers and Dates; a snapshot checkpoint is no longer reset when
  the type changes. A value of another kind, which 0.3 could skip without notice, now fails the pull.

## Upgrading from 0.2

- The promise of an **online** `mutate` now resolves with `{ seq, result }` instead of the bare `seq`; read
  `.seq` where you used the number. A queued `mutate` still resolves with the `seq`. A def typed `MutationDef`
  (whose `online` is not known at compile time) gives a `mutate` typed `Promise<number | { seq, result }>`:
  pass the literal to `defineMutation` so the compiler knows which one it is.
- `SyncErrorCode` gained `result_too_large`: an exhaustive `switch` over it must handle it.
- `PushResponse` (`{ ok: true, result?, tooLarge? }`) and the journal's `Outcome` gained fields. A journal of
  your own must store and return an `ok` outcome's `result` and `tooLarge`; a custom transport must pass the
  `online` flag of a push request and the extra answer fields through.
- A server handler receives a third argument, `{ clientId, seq }`. Existing two-argument handlers keep
  working, and what they return is now the result of an online mutation (it used to be ignored). An existing
  handler that returns a value (for example the result of a driver call) now sends it to its online caller:
  return `undefined` from handlers whose value is not meant for the caller, or the caller may get
  `result_too_large`.
- `createSyncServer` has a new `limits.result`.

## Upgrading from 0.1

`SyncErrorCode` gained `retry`, `busy`, `offline` and `outcome_unknown`: an exhaustive `switch` over it must
handle them. Everything else in the write path is additive.

## How it is tested

Besides unit and integration tests (Dexie through `fake-indexeddb`, MongoDB through `mongodb-memory-server`),
the write path is checked by a deterministic simulator (`test/support/sim.ts`). Several clients, each with
several tabs sharing one database, run against one server, on the in-memory source and journal and on
MongoDB. Every request waits at a gate, and a seeded random generator decides what happens next: deliver it,
lose the request, lose the response, reorder, fail a handler, write on the server directly, change scopes,
restart a tab, jump a clock. The same seed always gives the same run.

After every step it checks:

- **I1** — every client table equals server truth with the queue replayed over it, as the library defines it;
- **I2** — `seq`s only grow, and a mutation is never both queued and rejected;
- **I3** — a stream's confirmed `seq` is one the server finished, and its checkpoint covers every write up to
  that finish (**I3m**: the same, checked on the data, for MongoDB);
- **table check** — no confirmed effect is shown twice.

Once the system is quiet:

- **Q1** — the queue is empty; **Q2** — every client shows exactly the server's data for its scopes;
- **Q3** — every mutation is either run on the server or rejected on the client, never both, and every online
  caller got an answer consistent with the server's record;
- **Q4** — no handler succeeded twice for one `seq` (and ran only once where no failure was injected);
- **Q5** — the server's data equals the mutations it recorded as run, replayed in order.

- **O1** — no two queued rows share a `seq`;
- **V1** — what each open tab's `find` returns is the table I1 checked (in worker mode the page reads through
  its own connection while the worker writes).

`npm test` runs a few dozen seeds. `npm run test:sim` runs more: `SIM_SEEDS=200` by default, set it to scale
(`SIM_SEEDS=50 npm run test:sim` takes about two minutes). Seeds that once found a defect stay in every run.

**Worker mode.** Tests and the simulator run the worker in the same process: `inProcessWorker()` connects the
page side to the worker side through a pair of ports that copy every message (`structuredClone`) and deliver
it asynchronously, and can drop or delay messages or kill the worker. `npm run test:worker` (`SYNC_WORKER=1`)
runs every client test with each `createSync` in worker mode; one test that inspects the page thread's
scheduler listeners is skipped there. In the simulator even seeds run in worker mode (every seed with
`SYNC_WORKER=1`), one worker per tab, so two tabs of a client write the same database through two workers.
Worker seeds add two steps: the page stops answering a few messages of an `apply` exchange (the worker must
roll back after `applyTimeout`, nothing half-written), and a tab's worker is killed and the tab reopens with a
new one, as a reload does. The self-checks run in both modes.

**Browsers.** `npm run test:browser` builds the library and runs Playwright specs in Chromium and WebKit
against the built `dist/` and the real `dist/worker.js`, synced over HTTP with a `memorySource` behind
`fetchHandler`: the worker file loads and the first round reaches `find`; a mutation's local effect shows at
once and survives a rebase run through the page's `apply`; while 5000 documents load, every count the page
reads is a whole number of server pages; a wrong worker URL rejects `ready` and sets `status.error`. A probe
spec checks that a worker's Dexie transaction stays open while it waits for the page.

## License

MIT
