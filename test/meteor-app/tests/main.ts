import { Meteor } from 'meteor/meteor'

if (Meteor.isServer) {
  await import('./smoke.test')
}
