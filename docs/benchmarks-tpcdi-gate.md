# TPC-DI gold-output gate

A correctness gate on a real workload (docs/design-robustness.md, Phase 0). It runs ivm-bench's
TPC-DI program at SF=3 over three batches and checks every output view against a pinned digest
of our own validated output. It fails if any view changes.

It runs nightly, as the `tpcdi-gold` job in `.github/workflows/nightly.yml`. It also runs on a
PR that changes the gate's own inputs: `TpcdiGate.cs`, `Baselines/tpcdi-*.json`,
`scripts/tpcdi-gold/**` or the workflow. Engine changes are caught by the nightly, not per PR.

## What it runs

`dotnet run --project src/DbspNet.Benchmarks -c Release -- tpcdigate check` (with `TPCDI_DATA`
set) deploys the program through `DbspNetEngine`, the server's own deploy, resume and wait path,
with its defaults: Feldera numeric dialect, low NULL collation, incremental Delta output, inputs
read smallest first, and broadcast joins. It runs at W=4, the runner's vCPU count. The program
is `Baselines/tpcdi-spec.json`, which ivm-bench's dbt-server would deploy: 70 statements, 18
views (16 written, 2 `+stored` only) and 20 Delta inputs. `TPCDI_SPEC` points at a different
spec file.

- **Batch 1** is the bulk load (20 ticks).
- **Batches 2 and 3** are ivm-bench's incremental batches (1% and 2% inserts, a few hundred rows),
  so they exercise the incremental path on top of batch 1's state. The data root holds them as
  each staging table's `_pending/<version>.json`. Before each batch the gate copies that batch's
  commit into `_delta_log/`, as the batch loader's `append` would. It rewinds afterwards.

After each batch it reads every written output table back through engineered-wood, with deletion
vectors applied, and digests it:

- `rows`: the row count.
- `hash`: an order-independent whole-row hash. Each cell is encoded canonically (a type tag, then
  UTF-8 bytes, a little-endian integer, IEEE bits with −0.0 folded into 0.0, or a decimal's
  mantissa). Each row's encoding is hashed with XxHash64, and the row hashes are summed mod 2^64.
- `columns`: per column, the Arrow type and the same sum over that column's cells. When a view
  fails, the report names the columns that changed.

It also digests the 20 inputs: row counts as each batch becomes visible, and the final contents.
A regenerated dataset that differs is reported as `INPUT CHANGED`, separately from the outputs.

The same program on a cluster of processes, against the same digests, is `tpcdicluster <dataRoot> [layout ...]`; it runs by hand only
([design-distributed.md](design-distributed.md) §6.5, "TPC-DI on a cluster, and Windows").

## Why the gate can be exact

The program reads no clock. On the M4 the digests were identical across repeated runs and at
W=1, 4 and 14, which also shows the serial and parallel programs agree. A check still runs at
the baseline's `workers`, because a float aggregate's result can depend on how rows are split
across workers. The baseline records the worker count the program actually deployed on. If a view
stops sharding, `DbspNetEngine` falls back to the serial program. The digests would still match,
so the gate fails on the worker count instead, and `write` refuses to pin a fallback.

`sk_*` columns are md5 strings, which depend on how timestamps are formatted, and the STDDEV and
`avg_*` columns are doubles. Both are part of the digest as they are. A change that touches
either is a real output change, and the per-column report points straight at it.

## What "gold" means here

The baseline is our own output, not Feldera's. Correctness was last established against Feldera
on 2026-11-15 (issue #6, at fdaa90a). With Feldera's change log netted (its `d` rows are deletes),
every view matched except for these known divergences:

- 7 float STDDEV values that differ in the last digit;
- `dim_customer` phones: Feldera's CONCAT_WS adds a leading `-` when the country code is NULL.
  That is a Feldera bug, and ours is correct.

The gate pins what we produce, so these stay as they are. Re-validating against Feldera is a
separate, manual step: the ivm-bench recipe and `gold_tables.py` are in the validation notes.

## The data

DIGen rejects SF < 3, so SF=3 is the smallest real run. The input (about 200 MiB) is not stored
anywhere. `scripts/tpcdi-gold/regen-data.sh <ivm-bench-commit> <out>` regenerates it with
ivm-bench's own containers at the pinned commit (the baseline's `ivmBenchCommit`), sized to the
host. It runs DIGen, converts the output to Delta, runs the batch loader's `init`, appends batches
2 and 3, and then moves those two batches' commits into `_pending/`. CI caches the result. The key
is the ivm-bench commit plus the script's hash, and only a cache miss pays for the docker stages.
DIGen is deterministic per scale factor, so a regeneration matches row for row. Files are not
byte-identical, because Spark names them at random, which is why the gate digests contents.

To run it locally against an existing ivm-bench SF=3 tree (`mount/raw/3/delta`, with the
multi-batch `staging-multi/` from the batch-loader recipe), point a data root at it:

```sh
mkdir -p ~/tpcdi-gate-data && cd ~/tpcdi-gate-data
ln -sfn ~/src/ivm-bench/mount/raw/3/delta/batch1 batch1
ln -sfn ~/src/ivm-bench/mount/raw/3/delta/audit audit
ln -sfn ~/src/ivm-bench/mount/raw/3/delta/staging-multi staging
cd ~/src/dbsp-net
dotnet build src/DbspNet.Benchmarks -c Release
TPCDI_DATA=~/tpcdi-gate-data dotnet run --project src/DbspNet.Benchmarks -c Release --no-build -- tpcdigate check
```

On the M4 a check takes about 20 s (batch 1 about 15 s at W=4). The gate rewinds `staging/` to batch 1 when it
finishes.

## When it fails

The job summary lists every difference, and each one is also an annotation:

- **`INPUT CHANGED`**: the data differs from the data the baseline was written from. Suspect the
  regeneration (an ivm-bench pin change, or a change to `regen-data.sh`), not the engine.
- **`workers`**: the program deployed on fewer workers than the baseline, usually because a
  view no longer shards. The summary gives the serial-fallback reason the engine reported.
- **`OUTPUT CHANGED`** for a view and batch: the row count before and after, and the columns
  whose values changed. If no column changed but the row hash did, the same values are paired
  into rows differently.

Then:

1. **Reproduce locally** (above). Build from clean if a stale binary is possible.
2. **Unintended:** it is a correctness bug. Fix it.
3. **Intended**, for example a dialect fix that changes a column on purpose: check the new output
   against Feldera, or against the spec, for the views that moved. Then re-baseline in the same
   PR, as described below.

## Re-baselining on purpose

Re-baselining is a deliberate, reviewed commit and never an automatic step:

```sh
dotnet build src/DbspNet.Benchmarks -c Release
TPCDI_DATA=<data root> dotnet run --project src/DbspNet.Benchmarks -c Release --no-build -- tpcdigate write
git diff src/DbspNet.Benchmarks/Baselines/tpcdi-gold.json
```

- Commit the change first, then run `write` and commit the baseline. The recorded `commit` is then
  the code the digests came from. A recorded `+dirty` means uncommitted code produced them, so
  re-run it.
- In the commit message, name the views and columns that moved and say why, for example
  "dim_customer.phone1: CONCAT_WS now skips NULL like Calcite". If you can't explain a change,
  that is the bug.
- `write` keeps the baseline's `workers` and `ivmBenchCommit`. `tpcdigate write [path] [dataRoot]
  [workers]` changes the worker count.
- Every CI run uploads its measurements in baseline format (artifact `tpcdi-gold`, file
  `tpcdi-gold-measured.json`). You can copy that file in to re-pin from a CI run.

**Moving the ivm-bench pin.** Set `ivmBenchCommit` in the baseline and run
`scripts/tpcdi-gold/regen-spec.sh` to regenerate `tpcdi-spec.json` (CI checks the spec matches the
pin). The cache key changes, so the next run regenerates the data. That run reports
`INPUT CHANGED` if the new commit generates different data, and `OUTPUT CHANGED` if the program
changed. Explain both, then re-pin from that run's artifact.

The `run` block in the baseline (seconds per batch, ticks, peak RSS) is for diagnosis only and is
never compared.
