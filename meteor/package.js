Package.describe({
  name: 'apartx:sync',
  version: '0.10.0',
  summary: 'Offline-first sync for Meteor collections',
  git: 'https://github.com/apartx-ltd/sync',
  documentation: null,
})

Package.onUse((api) => {
  api.versionsFrom('3.0')
  api.use(['ecmascript', 'typescript', 'mongo', 'ddp', 'check', 'random'])
  // Loads collection-hooks (when the app has it) first, so Sync.Collection extends the constructor it wraps.
  api.use('matb33:collection-hooks@2.0.0', { weak: true })
  api.mainModule('server.ts', 'server')
  api.mainModule('client.ts', 'client')
})
