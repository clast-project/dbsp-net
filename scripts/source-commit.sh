#!/bin/sh
# The commit this checkout builds the engine from, with "-dirty" at its end when anything the engine is
# built from differs from it: src/ or the shared build files, untracked files included, which
# `git describe --dirty` leaves out though a Docker build copies and compiles them. For the server image's
# SOURCE_COMMIT (src/DbspNet.Server/Dockerfile). The build's own check is the RecordSourceState target in
# src/DbspNet.Persistence/DbspNet.Persistence.csproj: keep the two lists of paths the same.
set -eu
cd "$(dirname "$0")/.."
commit=$(git rev-parse --verify HEAD)
changes=$(git --no-optional-locks status --porcelain --untracked-files=all -- \
  src Directory.Build.props Directory.Packages.props global.json)
if [ -n "$changes" ]; then
  commit="$commit-dirty"
fi
echo "$commit"
