import type { Db } from 'mongodb'

// MongoInternals is not declared by @types/meteor for the `meteor/mongo` module.
declare module 'meteor/mongo' {
  const MongoInternals: {
    defaultRemoteCollectionDriver(): { mongo: { db: Db } }
  }
}
