#!/usr/bin/env bash
# Check MigrationHistory's list of result changes against history (docs/persistence.md, "Migrating to the
# next release"): run the same programs on the engine from before the changes and on this checkout's. Each
# program whose results differ must be flagged by a listed change; one that is not is state `migrate` would
# have let through wrong. Takes about ten seconds.
# Usage: scripts/migration-history.sh [<commit before the changes>] [<seeds per type family>]
set -euo pipefail
# Physical paths: on macOS a temporary directory is behind a symlink, which .editorconfig and project
# references do not see through.
root="$(cd "$(dirname "$0")/.." && pwd -P)"
before="${1:-fe5710b5}"   # main just before #97, #98 and #99
seeds="${2:-700}"
work="$(cd "$(mktemp -d "${TMPDIR:-/tmp}/migration-history.XXXXXX")" && pwd -P)"
cleanup() {
    git -C "$root" worktree remove --force "${work:?}/engine" 2>/dev/null || true
    rm -rf "${work:?}"
}
trap cleanup EXIT

git -C "$root" worktree add --quiet --detach "$work/engine" "$before"
build() { # <engine root> <name>: a copy of the driver each, since both builds would share its obj/
    mkdir "$work/$2"
    cp "$root/scripts/migration-history/MigrationHistory.csproj" "$root/scripts/migration-history/Program.cs" "$work/$2/"
    dotnet build "$work/$2" -c Release -p:EngineRoot="$1" -o "$work/$2/out" --nologo -v q -clp:ErrorsOnly
}
build "$work/engine" old &
old=$!
dotnet run --project "$root/tests/DbspNet.Tests" -c Release -- migration-history-cases "$work/cases" "$seeds"
build "$root" new
wait "$old"
"$work/old/out/MigrationHistory" run "$work/cases" "$work/old.txt" &
old=$!
"$work/new/out/MigrationHistory" run "$work/cases" "$work/new.txt"
wait "$old"
"$work/new/out/MigrationHistory" compare "$work/cases" "$work/old.txt" "$work/new.txt"
