import { Meteor } from 'meteor/meteor'

if (Meteor.isServer) {
  await import('./smoke.test')
  await import('./publish.test')
  await import('./writes.test')
}
