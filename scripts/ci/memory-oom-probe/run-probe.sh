#!/usr/bin/env bash
# Probe for docs/design-memory-limits.md §6.5: how often a crash child under DOTNET_GCHeapHardLimit
# ends in the runtime's fail-fast ("Out of memory.", SIGABRT, exit 134) instead of the budget error
# (exit 4), by worker count and heap limit. MemoryLimitTests' step shape and config: the run layout,
# a snapshot every batch, three batches, the skewed join in the third.
#
# usage: run-probe.sh <out-dir> <runs per arm> <parallel children> <arm>...   (arm = workers:limitMiB)
# Needs a Release build of tests/DbspNet.Tests. Writes <out>/summary.tsv (arm, exit code, count) and keeps
# each aborted run's stderr and .NET crash report (<out>/aborts/<arm>-<i>/).
set -euo pipefail
out=$1 runs=$2 par=$3; shift 3
root=$(cd "$(dirname "$0")/../../.." && pwd)
dll=$root/tests/DbspNet.Tests/bin/Release/net10.0/DbspNet.Tests.dll
[ -f "$dll" ] || { echo "no Release build at $dll" >&2; exit 2; }
mkdir -p "$out/runs" "$out/aborts"

one() { # arm index
  local arm=$1 i=$2 w=${1%%:*} mib=${1##*:}
  local d=$out/runs/w$w-m$mib-$i
  rm -rf "$d"; mkdir -p "$d/store" "$d/spill"
  cat > "$d/spec.json" <<J
{"Seed":20261211,"Batches":3,"Workers":$w,"SnapshotEvery":1,"Store":"$d/store","Spill":"$d/spill","Dump":"$d/views.txt","Memory":"step","HeapLimitMiB":$mib,"ExpectBudget":true}
J
  local rc=0
  env $(env | grep -oE '^(DBSPNET_[A-Z_]*|DOTNET_gcServer|DOTNET_GCHeapHardLimit[A-Za-z]*)=' | sed 's/=$//; s/^/-u /') \
    DBSPNET_STATE_LAYOUT=runs DBSPNET_BLOCK_SPILL_DIR="$d/spill" DOTNET_gcServer=0 \
    DOTNET_GCHeapHardLimit=$(printf '0x%x' $((mib << 20))) \
    DOTNET_DbgEnableMiniDump=1 DOTNET_EnableCrashReportOnly=1 DOTNET_DbgMiniDumpName="$d/core.%p" \
    dotnet "$dll" crash-child "$d/spec.json" > "$d/out.txt" 2> "$d/err.txt" || rc=$?
  echo "$arm $rc" >> "$out/results.txt"
  if [ "$rc" != 4 ] && [ "$rc" != 0 ]; then
    mkdir -p "$out/aborts/w$w-m$mib-$i"
    cp "$d"/out.txt "$d"/err.txt "$out/aborts/w$w-m$mib-$i/"
    cp "$d"/*.crashreport.json "$out/aborts/w$w-m$mib-$i/" 2>/dev/null || true
  fi
  [ -n "${KEEP:-}" ] || rm -rf "$d"
}
export -f one; export out dll KEEP

: > "$out/results.txt"
for arm in "$@"; do
  for i in $(seq 1 "$runs"); do echo "$arm $i"; done
done | xargs -P "$par" -n 2 bash -c 'one "$0" "$1"'

sort "$out/results.txt" | uniq -c | awk '{ print $2 "\t" $3 "\t" $1 }' | sort > "$out/summary.tsv"
echo "arm	exit	count"; cat "$out/summary.tsv"
