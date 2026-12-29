#!/usr/bin/env bash
# PROTOTYPE, throwaway: compiles every variant from an empty cache, then prints how long each took to type check.
set -euo pipefail
cd "$(dirname "$0")/../.."
cache="$(mktemp -d)"
rm -rf target/prototype-compile-time
mkdir -p target/prototype-compile-time
sbt --server -Dsbt.global.localcache="$cache" \
  "clean; prototype-replica/compile; prototype-real/compile; prototype-builder/compile; prototype-cheap-looks/compile; prototype-nominal/compile"
python3 -I modules/prototype-compile-time/summary.py target/prototype-compile-time
