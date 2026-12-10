#!/bin/sh
# Bundles the entries with tsup, then ships src/svelte as TS-stripped source (runes intact) for the
# consumer's Svelte compiler. tsc emits the whole program it imports; only the svelte directory is kept.
set -e
rm -rf dist
tsup
tsc -p tsconfig.svelte.json
mv dist/.svelte-tsc/svelte dist/svelte
rm -rf dist/.svelte-tsc
