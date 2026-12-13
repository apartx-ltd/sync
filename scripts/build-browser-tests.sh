#!/bin/sh
# Bundles the browser-test pages and workers (Dexie inlined) into test/browser/dist/.
set -e
cd "$(dirname "$0")/.."
version=$(node -p "JSON.stringify(require('./package.json').version)")
rm -rf test/browser/dist
for f in test/browser/*.ts; do
  case "$f" in *.spec.ts) continue ;; esac
  esbuild "$f" --bundle --format=esm --target=es2022 --define:__VERSION__="$version" --outdir=test/browser/dist --log-level=warning
done
