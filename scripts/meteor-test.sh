#!/bin/sh
# Runs the Meteor package tests against the library built from this checkout.
set -e
unset MONGO_URL MONGO_OPLOG_URL
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" && npm run build
tarball=$(npm pack --silent --pack-destination test/meteor-app)
cd test/meteor-app
meteor npm install --no-save "./$tarball"
meteor test --once --driver-package meteortesting:mocha --port "${METEOR_TEST_PORT:-4310}"
