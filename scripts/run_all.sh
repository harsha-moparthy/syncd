#!/usr/bin/env bash
# Regenerates every artifact in results/ from scratch.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== property suites (full size, writing results/) =="
RESULTS=1 bun test

echo "== sync latency =="
bun run bench/latency.ts

echo "== reconnect storm =="
bun run bench/storm.ts

echo "== done; results/ =="
ls -la results/
