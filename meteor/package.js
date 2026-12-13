Package.describe({
  name: 'apartx:sync',
  version: '0.6.0',
  summary: 'Offline-first sync for Meteor collections',
  git: 'https://github.com/apartx-ltd/sync',
  documentation: null,
})

Package.onUse((api) => {
  api.versionsFrom('3.0')
  api.use(['ecmascript', 'typescript', 'mongo', 'ddp', 'check', 'random'])
  api.mainModule('server.ts', 'server')
  api.mainModule('client.ts', 'client')
})
