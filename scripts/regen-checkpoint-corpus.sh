#!/usr/bin/env bash
# Write the golden checkpoint corpus's current generation (docs/persistence.md, "Format compatibility").
# Run it when a persisted format's version moves: CheckpointCorpusTests fails until the new generation
# exists. A committed generation is frozen; --force rewrites it (only before it is merged).
# Usage: scripts/regen-checkpoint-corpus.sh [--force]
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
# Any DBSPNET_* variable could change what is written; the writer refuses to run with one set.
exec env $(env | sed -n 's/^\(DBSPNET_[^=]*\)=.*/-u \1/p') \
  dotnet run --project "$root/tests/DbspNet.Tests" -c Release -- write-checkpoint-corpus "$root/tests/checkpoint-corpus" "$@"
