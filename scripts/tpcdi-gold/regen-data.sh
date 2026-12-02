#!/usr/bin/env bash
# Regenerate the TPC-DI SF=3 input for the gold-output gate (docs/benchmarks-tpcdi-gate.md) with
# ivm-bench's own containers, at a pinned ivm-bench commit:
#
#   regen-data.sh <ivm-bench-commit> <out-dir>
#
# Three docker stages, as in ivm-bench: DIGen (tpc-di-gen), its conversion to Delta
# (spark-digen-delta), and the batch loader's `init` (staging/ from batch 1). Then the loader appends
# batches 2 and 3, and their commits are moved from each staging table's _delta_log/ into
# _pending/, so the gate can make one batch visible at a time. <out-dir> ends up with batch1/,
# audit/ and staging/, the layout of ivm-bench's /data/raw/delta. About 200 MiB.
#
# DIGen rejects SF < 3. Its output is deterministic per scale factor: a regeneration matches row for
# row, but not byte for byte (Spark names files at random), so the gate checks the inputs' contents,
# not file checksums. Needs docker with compose, and sudo (the containers write as root).
set -euo pipefail

commit=${1:?usage: regen-data.sh <ivm-bench-commit> <out-dir>}
out=${2:?usage: regen-data.sh <ivm-bench-commit> <out-dir>}
work=${RUNNER_TEMP:-${TMPDIR:-/tmp}}/ivm-bench-datagen
# Absolute before any cd: a relative <out-dir> is the caller's, not the checkout's.
case $out in /*) ;; *) out=$PWD/$out ;; esac

rm -rf "$work"
git init -q "$work"
git -C "$work" fetch -q --depth 1 https://github.com/openivm/ivm-bench.git "$commit"
git -C "$work" -c advice.detachedHead=false checkout -q FETCH_HEAD

# The compose files default to a 128 GiB, 32-CPU host. Size the stages to this one: the heap is
# pre-touched (-Xms = -Xmx), so leave room for the JVM's own memory and the OS.
cpus=$(nproc)
mem_gib=$(awk '/MemTotal/ { printf "%d", $2 / 1048576 }' /proc/meminfo)
export SCALE_FACTOR=3 BATCH_1_PCT=100 BATCH_2_PCT=1 BATCH_3_PCT=2
export DATAGEN_CPUS=$cpus DATAGEN_MEM=$((mem_gib - 3))g DATAGEN_HEAP=$((mem_gib * 55 / 100))g
export BATCH_LOADER_CPUS=$cpus BATCH_LOADER_MEM=$((mem_gib - 3))g BATCH_LOADER_HEAP=$((mem_gib * 55 / 100))g
export BATCH_LOADER_GC_THREADS=$cpus BATCH_LOADER_CONC_GC_THREADS=1
echo "ivm-bench $commit; $cpus CPUs, $mem_gib GiB: datagen heap $DATAGEN_HEAP, loader heap $BATCH_LOADER_HEAP"

cd "$work/docker"
stage() { echo "::group::$1"; local t=$SECONDS; "${@:2}"; echo "::endgroup::"; echo "$1: $((SECONDS - t)) s"; }
stage "DIGen" docker compose -f docker-compose.datagen.yml run -T --rm --build tpc-di-gen
stage "DIGen to Delta" docker compose -f docker-compose.datagen.yml run -T --rm --build --no-deps spark-digen-delta
stage "batch loader: init" docker compose -f docker-compose.batch-loader.yml run -T --rm --build spark-batch-loader init
stage "batch loader: append 2" docker compose -f docker-compose.batch-loader.yml run -T --rm spark-batch-loader append 2
stage "batch loader: append 3" docker compose -f docker-compose.batch-loader.yml run -T --rm spark-batch-loader append 3

delta="$work/mount/raw/3/delta"
sudo chown -R "$(id -u):$(id -g)" "$work/mount"

# Hold batches 2 and 3 back: move each staging table's version 1 and 2 commits into _pending/ and
# drop those versions' checksum sidecars, so _delta_log/ is at batch 1.
for table in "$delta"/staging/*/; do
  mkdir -p "$table/_pending"
  for v in 00000000000000000001 00000000000000000002; do
    if [ ! -f "$table/_delta_log/$v.json" ]; then
      echo "::error::$table has no commit $v: the appends did not run" >&2
      exit 1
    fi
    mv "$table/_delta_log/$v.json" "$table/_pending/"
    rm -f "$table/_delta_log/$v.crc" "$table/_delta_log/.$v.crc.crc" "$table/_delta_log/.$v.json.crc"
  done
done

rm -rf "$out"
mkdir -p "$out"
mv "$delta/batch1" "$delta/audit" "$delta/staging" "$out/"
du -sh "$out"/*
