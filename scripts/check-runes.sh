#!/bin/sh
# Runes are only compiled in .svelte.ts files; anywhere else they would ship as undefined globals.
bad=$(grep -rlE '\$(state|effect|derived)\b' src --include='*.ts' | grep -v '\.svelte\.ts$')
if [ -n "$bad" ]; then echo "runes outside .svelte.ts files:"; echo "$bad"; exit 1; fi
