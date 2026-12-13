import { Meteor } from 'meteor/meteor'

if (Meteor.isServer) {
  await import('./smoke.test')
  await import('./publish.test')
  await import('./writes.test')
  await import('./bulk.test')
  await import('./collection-hooks.test')
  await import('./transport.test')
  await import('./signal.test')
}
