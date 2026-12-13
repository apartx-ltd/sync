#!/bin/sh
# The Meteor package and the npm library ship together: their versions must match.
root=$(cd "$(dirname "$0")/.." && pwd)
npm_version=$(sed -n 's/^  "version": "\(.*\)",$/\1/p' "$root/package.json")
meteor_version=$(sed -n "s/^  version: '\(.*\)',$/\1/p" "$root/meteor/package.js")
if [ "$npm_version" != "$meteor_version" ]; then
  echo "version mismatch: package.json=$npm_version meteor/package.js=$meteor_version" >&2
  exit 1
fi
