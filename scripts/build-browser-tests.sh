#!/bin/sh
# Bundles the browser-test pages and workers (Dexie inlined) into test/browser/dist/.
set -e
rm -rf test/browser/dist
for f in test/browser/*.ts; do
  case "$f" in *.spec.ts) continue ;; esac
  esbuild "$f" --bundle --format=esm --target=es2022 --outdir=test/browser/dist --log-level=warning
done
