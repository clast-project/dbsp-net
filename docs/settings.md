# Settings

DbspNet reads its configuration from `DBSPNET_*` environment variables. Every one of them is
listed here, and nothing else is read. The engine parses them once per process into
`DbspNetSettings` (`src/DbspNet.Core/Configuration/DbspNetSettings.cs`) and validates them all
at startup:

- **An unknown `DBSPNET_*` name fails**, so a typo can't be ignored silently. A name that used to
  exist and was removed fails with a pointer to [removed-settings.md](removed-settings.md).
- **A value out of range fails**, naming the values it accepts.
- **A combination that can't work fails.** For example, `DBSPNET_SPILL=on` without a block cache,
  or a profile option without `DBSPNET_PROFILE`.

Every problem is reported at once, in a `DbspNetSettingsException`. The server validates before
it starts listening. An embedding host can call `DbspNetSettings.Validate()` at startup, or pass
its own settings to `DbspNetSettings.Configure(...)` before it first uses the engine.

An empty value counts as unset. On/off settings accept `on`/`off`, `true`/`false` and `1`/`0`,
in any case. Choices are case-insensitive.

There are three classes of setting (the settings audit in
[design-robustness.md](design-robustness.md), Phase 0):

- **Supported** settings are part of the contract.
- **Test** settings exist for the nightly suites (forced spilling, random programs). They are
  validated but not part of the contract.
- **Diagnostic** settings are instruments. They cost nothing when off, and their output may
  change.

The processes of a cluster ([design-distributed.md](design-distributed.md), D13) compare the settings that
can change a row when they start, and refuse to run if one differs. The others, such as memory and spilling, may
differ between them. The registry in `DbspNetSettings.cs` says which is which.

A setting that was an experiment has either been settled and removed (see
[removed-settings.md](removed-settings.md)) or is an override that only tests can reach. Tests
change behaviour through per-thread or per-async-context hooks, never through the environment.

## Supported

### Server and deployment

| setting | default | what it does |
|---|---|---|
| `DBSPNET_WORKERS` | 1 | Worker count W; a program whose views don't all shard runs serially (logged). A W recorded in a checkpoint wins. |
| `DBSPNET_SNAPSHOT_DIR` | unset | Checkpoint directory; unset is not persistent. A deploy's own SnapshotDir wins. |
| `DBSPNET_CHECKPOINT_INTERVAL_SECS` | 60 | Seconds between snapshots (each batch still journals), or batch (a snapshot per batch) or none. |
| `DBSPNET_OUTPUT_MODE` | incremental | incremental commits each batch's net change; truncate rewrites every output view each batch. |
| `DBSPNET_BROADCAST_MAX_ROWS` | 1000 | Broadcast dimensions of at most this many rows in parallel joins; 0 or off disables. |
| `DBSPNET_BROADCAST_VIEWS` | unset | Comma-separated views to broadcast as small dimensions too. |
| `DBSPNET_SUBQUERY_PAIRS` | spread | spread compares a correlated subquery without an equality on all workers; gather on one. |
| `DBSPNET_INPUT_ORDER` | size | size reads inputs smallest first; spec keeps the spec's order. |
| `DBSPNET_CLOCK_RESOLUTION_USECS` | 1000000 | Granularity of the clock NOW() reads, in microseconds. |
| `DBSPNET_INGEST_VALIDATE` | on | Reject VARCHAR input that is not valid UTF-8. off passes the bytes through (garbage in, garbage out). |
| `DBSPNET_INGEST_ERRORS` | quarantine | What an ingest row error does: quarantine pushes the batch's good rows and logs each bad row in `error_view`; reject fails the whole batch. A batch error (a column's Arrow type) always fails the batch. A checkpoint records it, and a restore under the other is refused. |
| `DBSPNET_SIGNED_INPUTS` | off | on compiles operators that stay exact when a delete removes a row never inserted (slower); off assumes it never happens, as Feldera does. |
| `DBSPNET_STALL_TIMEOUT_SECS` | unset | Fail a parallel step (W>1) when a worker makes no progress (stays in one operator) for this many seconds (at most 31536000, a year), and abandon its thread; unset never does, as Feldera. A deadlock between workers fails at once either way. |

`INGEST_VALIDATE`, `INGEST_ERRORS` and `SIGNED_INPUTS` are the settings of the input contract
([input-contract.md](input-contract.md)); its other checks cost nothing measurable and are always
on. Changing `SIGNED_INPUTS` changes which operators compile, so a checkpoint written under one
value may be refused under the other (its circuit fingerprint changes).

`DbspNetEngine`'s constructor arguments (`workers`, `checkpointPolicy`, `broadcastMaxRows`,
`inputsBySize`, `broadcastViews`, `clock`) and a deploy's `ProgramSpec.SnapshotDir` take
precedence over these settings.

### Memory, spilling and residency

| setting | default | what it does |
|---|---|---|
| `DBSPNET_MEMORY_LIMIT_MIB` | unset | The limit memory-pressure levels are measured against; unset is the GC's available memory. |
| `DBSPNET_PRESSURE` | on | The memory-pressure monitor: on or off. The test suites also pin a level: low, moderate, high or critical. |
| `DBSPNET_SPILL` | off | Spill large unpersisted runs to files mid-batch. Needs DBSPNET_BLOCK_CACHE_MIB. |
| `DBSPNET_SPILL_MIN_MIB` | 10 | The smallest run that spills, in MiB (Feldera's min_spill_size); 0 spills every run. |
| `DBSPNET_BLOCK_CACHE_MIB` | 0 | Budget of the evicting block cache in MiB; 0 is no cache (blocks stay resident). |
| `DBSPNET_BLOCK_SPILL_DIR` | temp dir | Scratch directory for spilled runs, output-index runs and spilled exchange frames. |
| `DBSPNET_EXCHANGE_INBOX_MIB` | 256 | What one process of a cluster holds in memory of the frames it received and has yet to decode, in MiB; the rest goes to a file. off is unbounded, 0 writes them all. No effect outside a cluster. |
| `DBSPNET_STEP_SPILL_ROWS` | off | Freeze in-step deltas to blocks every this many rows (262144 on TPC-DI); off by default. 0 is the test suites' forced mode. |
| `DBSPNET_WINDOW_WRITEBACK_MIB` | 1024 | Budget of window stores' write-back caches in MiB; off is unbounded, 0 drops them every step. |
| `DBSPNET_STREAM_RELEASE` | on | Release stream values after their last reader. off is a kill switch (costs memory). |
| `DBSPNET_TRACE_BLOCKS` | on | Hold traces as reference-free blocks. off is a kill switch (managed traces; no spilling). |

Bounded-memory mode (docs/design-bounded-memory.md) is `DBSPNET_SPILL=on`,
`DBSPNET_BLOCK_CACHE_MIB` and, for a batch too large to hold, `DBSPNET_STEP_SPILL_ROWS`. The
`MEMORY_LIMIT_MIB` advice in that doc was sized for a 64 GiB machine.

### Persistence

| setting | default | what it does |
|---|---|---|
| `DBSPNET_STATE_LAYOUT` | runs | On-disk trace layout: runs (incremental checkpoints, lazy restore) or stream. Restore reads either. |
| `DBSPNET_SNAPSHOT_FSYNC` | on | fsync a checkpoint before it commits; off survives a process crash but not power loss. |
| `DBSPNET_ACCEPT_STAMP` | unset | Development only: restore a snapshot another build wrote, whose release stamp is exactly this (the refusal quotes it). Its state holds that build's results. Logged, and recorded in later snapshots; a release build ignores it. |
| `DBSPNET_CHECKPOINT_GC` | on | Use the batch GC latency mode during checkpoint and restore. It is process-wide, so an embedding host may turn it off. |
| `DBSPNET_RESTORE_PARALLEL` | clamp(cores/2, 1, 8) | Operators restored at once: restore speed against peak memory. |
| `DBSPNET_READ_HANDLES` | 512 | Read file handles kept open (LRU). |
| `DBSPNET_RUN_COMPRESSION` | zstd | Run-file block codec: zstd, lz4 (faster, larger) or none. Readers decode all three. |
| `DBSPNET_OUTPUT_NATIVE` | auto | A view's full write from its blocks builds its batches in native Arrow buffers (on) or managed ones (auto, off). Since issue #71 a full write is streamed one batch at a time, so auto is managed (docs/design-memory-limits.md §7). |

## Test

These are set by `.github/workflows/nightly.yml` and in the forced-suite recipe
(docs/design-bounded-memory.md). `DBSPNET_PRESSURE`'s pinned levels and `DBSPNET_STEP_SPILL_ROWS=0`
are test values of supported settings. The two `RANDOM_*` settings size and seed the
random-program oracles (`tests/DbspNet.Tests/EndToEnd/RandomPrograms`; docs/ci.md, "Random
programs"), and the crash loops; `DBSPNET_CRASH_SHARD` splits the crash loops across
jobs (docs/ci.md, "Crash loops"). `DBSPNET_CGROUP_TESTS` is set by `.github/workflows/ci.yml`.

| setting | default | what it does |
|---|---|---|
| `DBSPNET_STEP_SPILL_FORCED_CHUNK` | 4096 | Chunk size of the forced step-spill mode (DBSPNET_STEP_SPILL_ROWS=0); the nightly suites use 2. |
| `DBSPNET_RUN_SPAN_BLOCK_BYTES` | 80000 | Largest file block of a giant group's span; the nightly suites use 8192. |
| `DBSPNET_RUN_SPAN_BLOCK_ENTRIES` | 262144 | Most entries of one hash per compacted block; the nightly suites use 16. |
| `DBSPNET_STEP_SPILL_STATS` | unset | File the test assembly writes step-spill counts to at exit (the nightly's proof that the forced suite spilled). |
| `DBSPNET_EXCHANGE_CODEC_STATS` | unset | Run every parallel SQL circuit the test assembly compiles with its exchanges encoding and decoding each batch, and append the counts to this file at exit (the nightly's exchange-codec suite). |
| `DBSPNET_RANDOM_PROGRAMS` | unset | Random programs per type family in the random-program oracles (the nightly runs thousands); unset runs the fixed-seed PR subset. |
| `DBSPNET_RANDOM_SEED` | unset | Seed of the first random program (program i has seed + i); a failure prints its seed, and this with DBSPNET_RANDOM_PROGRAMS=1 replays it. |
| `DBSPNET_CRASH_SHARD` | unset | k/n (1 <= k <= n): run only the crash loops i of each configuration with i mod n = k - 1; the nightly crash-loops job splits its loops across n jobs this way. Unset runs every loop. |
| `DBSPNET_CGROUP_TESTS` | off | on: run the Linux cgroup memory tests (the kernel-kill gate and the deliberate-kill recovery test), which start children in a systemd-run scope with passwordless sudo; PR CI sets it on both arches. |
| `DBSPNET_CORRUPTION_FLIPS` | unset | Byte flips per configuration in the checkpoint corruption sweep (the nightly runs thousands); unset runs the PR slice. Flip i of a configuration is seeded by i, so a failure names the flip that replays it. |
| `DBSPNET_SLT_CORPUS` | unset | The extracted sqllogictest corpus's test directory, which the nightly sqllogictest gate runs (scripts/sqllogictest/fetch.sh); unset runs only the vendored PR slice. |
| `DBSPNET_SLT_FILES` | unset | Comma-separated corpus files (relative to DBSPNET_SLT_CORPUS) the nightly sqllogictest gate runs instead of the day's rotation; a failure prints the setting that replays it. |

## Diagnostic

Each instrument is off by default. When off, its checks are `static readonly` flags the JIT
removes, so it costs nothing on the hot path. Output goes to stderr, to the file the setting
names, or to a harness under `tests/DbspNet.Tests/Scratch` that reads the counters. A diagnostic
that writes a file never fails the batch it measures.

| setting | default | what it measures |
|---|---|---|
| `DBSPNET_PROFILE` | off | Per-batch phase and per-operator profile on stderr. |
| `DBSPNET_PROFILE_FILE` | off | Also append the profile to this file. |
| `DBSPNET_PROFILE_TOP` | off | Rows in the profile's operator tables (default 30). |
| `DBSPNET_PROFILE_VIEW` | off | Comma-separated views whose every operator the profile lists. |
| `DBSPNET_TICK_TIMES` | off | One stderr line per tick: ingest and step wall time, GC pauses. |
| `DBSPNET_ALLOC_CENSUS` | off | Per-operator allocation intervals and event counters (docs/design-tpcdi-batch1.md §8). |
| `DBSPNET_GC_SURVIVAL` | off | Promotion and death of tracked objects by category (docs/design-tpcdi-batch1.md §7). |
| `DBSPNET_STATE_ATTRIBUTION` | off | Retained state by view and role, in the profile. |
| `DBSPNET_TRACE_ACCESS_PROFILE` | off | Probes, scans and distinct keys per trace. |
| `DBSPNET_BLOCK_CACHE_PROFILE` | off | Where a block fault's time goes (open, read, adopt, value hash). |
| `DBSPNET_RUNS_VERIFY` | off | Read each written run chain back and throw on a mismatch. |
| `DBSPNET_BLOCK_ACCESS` | off | Stamp block reads with epoch and phase (the residency census, docs/design-bounded-memory.md §1). |
| `DBSPNET_BLOCK_ACCESS_STACKS` | off | Phase bits (-1 all) whose first block reads record the caller; needs DBSPNET_BLOCK_ACCESS. |
| `DBSPNET_STEP_SPILL_PROFILE` | off | In-step spill phase times and allocation per operator (docs/design-bounded-memory.md §5.16). |
| `DBSPNET_OUTPUT_TRACE` | off | Append per-view output-write phase times to this file. |
| `DBSPNET_TRACE_BLOCKS_PROFILE` | off | Blocked-trace freeze, merge, probe and encode time (a harness prints it). |
| `DBSPNET_EXCHANGE_CENSUS` | off | Append each exchange's rows and estimated bytes per tick (with its source-by-destination bytes), whole-run totals and the exchange dependency graph to this file (docs/design-distributed.md, I0.1 and I0.2). |
| `DBSPNET_EXCHANGE_CAPTURE` | off | Save the rows worker 0 sends through every exchange, bucket by bucket, to files in this directory, for codec and transport benchmarks (needs DBSPNET_EXCHANGE_CENSUS; docs/design-distributed.md, I3.1). |

## Not settings

- `IVM_*` variables are inputs to the `tests/DbspNet.Tests/Scratch` harnesses (data roots, spec
  paths, census switches). No engine code reads them, and they are not validated.
- `NEXMARK_*`, `FRAUD_STRINGS`, `PARALLEL_STRINGS`, `TPCDI_*` and `*GATE_MEASURED_OUT` belong to
  `src/DbspNet.Benchmarks`.
- `DOTNET_*` variables (GC mode, tiering) belong to the .NET runtime. ivm-bench sets
  `DOTNET_gcServer`, `DOTNET_gcConcurrent`, `DOTNET_GCDynamicAdaptationMode` and
  `DOTNET_TC_CallCountingDelayMs`; see docs/design-tpcdi-batch1.md.
