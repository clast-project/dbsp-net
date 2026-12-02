# Settings audit: inventory (Phase 0, step 1)

This is the step-1 inventory for the "Settings audit" in [design-robustness.md](design-robustness.md)
Phase 0: one row per `DBSPNET_*` variable that `src/` reads. Paths are relative to `src/`.
It was put to Curt for decision. The decisions and the changes from the plan are below; the
inventory after them is as proposed.

## Decisions (2026-12-01)

Curt accepted every recommendation, including the seven open decisions:

1. All the deletions.
2. Close the pre-11-12 checkpoint restore route.
3. Delete `DECODE_INTERN`.
4. Gate `STEP_SPILL_PROFILE`; leave the `BLOCK_ACCESS` stamp.
5. `TOPK_STATE`: the env var now, its legacy arms as a follow-up.
6. Add a fourth class, test.
7. `IVM_*` is out of scope.

He also asked for a guidepost to every removed switch, which is
[removed-settings.md](removed-settings.md). The result is in [settings.md](settings.md).

The build differs from the plan below in these places:

- **`STEP_RUN`, `TOPK_BULK`: env-del, not del.** `PartitionedBulkTests` and `RankSliceTests` use
  the off arms as their differential oracle, so the switches stay as test hooks.
- **`STEP_SPILL_MIB`: the setting and its `SpillSettings` API went, but the mechanism stays.**
  `ChunkBudget(chunkBytes)` in `SpillingRows`/`SpillingGroups` is still there, because tests drive
  it directly.
- **`TRACE_BLOCKS_PROFILE`: kept as a diagnostic, not deleted.** It is already inert (folded
  flags), and removing it meant 76 edits in hot freeze and merge code for no gain.
- **`STEP_SPILL_STATS` was missed by the inventory.** The test assembly reads it, not `src/`, and
  nightly.yml sets it. It is registered as a test setting.
- **`DBSPNET_ARROW_BACKING_PROBE` and `DBSPNET_HASH_PROBE`** were Scratch-only gates. They are now
  `IVM_ARROW_BACKING_PROBE` and `IVM_HASH_PROBE`.
- **On/off vocabulary.** Every on/off setting now accepts on/off, true/false and 1/0. So
  `DBSPNET_SPILL=1` means on, where step 1 said it would fail. Words outside that set fail.
- **Two Scratch harnesses** (`IvmBatchProfile`, `IvmApplyChainCensus`) turned the profiler on by
  setting `DBSPNET_PROFILE` at runtime. Settings are now read once per process, so the harnesses
  check the setting instead and say how to run them.

**Scope.** 100 distinct names, plus the bare prefix that `TpcdiGate` enumerates to print the overrides.
The 72 `IVM_*` names are all inputs to the `tests/DbspNet.Tests/Scratch` harnesses (data roots,
spec paths, census switches), and no engine code reads them. **They are proposed as out of scope**: they
are a different prefix, so unknown-name validation never sees them. Benchmark-only names (`NEXMARK_*`,
`FRAUD_STRINGS`, `PARALLEL_STRINGS`, `TPCDI_*`, `*GATE_MEASURED_OUT`) are likewise out of scope.

**Columns.**
- *Class*: **S** supported (part of the contract), **E** experimental, **D** diagnostic,
  **T** test-only (a proposed fourth class; see the decisions below).
- *Rec*:
  - **opt**: move into the options object.
  - **env-del**: delete the env read but keep the C# hook that tests use; no behaviour code goes.
  - **del**: delete the setting and its non-default code.
  - **keep**: keep as is (diagnostics are listed in the reference doc).
  - **inert**: keep, and make it cost nothing when off.

**Common defects (all fixed by the options object).**
- Every variable but three falls back silently on a bad value.
- `STATE_LAYOUT` throws `TypeInitializationException` from a static initializer outside the server.
- `BROADCAST_MAX_ROWS` and `INPUT_ORDER` throw `FormatException` from a static initializer, which leaves
  `DbspNetEngine` unusable for the rest of the process.
- The on/off vocabulary is inconsistent: `0`, `off`, `1`, `on`, `true` or `default`, sometimes
  case-sensitive.
- Some silent fallbacks change behaviour:
  - `DBSPNET_PRESSURE=true` (or any unknown word) turns the monitor **off**.
  - `DBSPNET_TRACE_BLOCKS=joins` (a typo) turns blocks off **for every kind**.
  - `DBSPNET_SPILL=1` is off.
  - `DBSPNET_INGEST_VALIDATE=true` is off.
  - `DBSPNET_OUTPUT_TRACE=` (empty) throws at the first output write.

**External contracts that must keep working.**
- nightly.yml sets `SPILL`, `SPILL_MIN_MIB`, `BLOCK_CACHE_MIB`, `STEP_SPILL_FORCED_CHUNK`,
  `STEP_SPILL_ROWS`, `PRESSURE`, `RUN_SPAN_BLOCK_BYTES` and `RUN_SPAN_BLOCK_ENTRIES`.
- ivm-bench's server container sets only `DBSPNET_WORKERS` (plus `DOTNET_*`). Its other `DBSPNET_*`
  names (`REPO`, `COMMIT`, `CPUS`, `MEM`, `GC_SERVER`, `GC_CONCURRENT`, `URL`, `PROJECT_DIR`) are
  compose or build variables, or belong to the dbt container, so the engine process never sees them.
- `scripts/measure-checkpoint.sh` and `scripts/measure-ingest-strings.sh` use some of these settings as
  A/B arms. Those arms go with the deleted settings.

Doc abbreviations: BM = design-bounded-memory.md, DS = design-durable-state.md, FTS =
design-flat-trace-state.md, SR = design-state-representation.md, TDI = design-tpcdi-batch1.md, IP =
design-incremental-persistence.md, CD = design-chunked-deltas.md, SP = design-structural-parallel.md.

## Server and deployment

| name | read at | default | class | verdict / notes | rec |
|---|---|---|---|---|---|
| WORKERS | Server/DbspNetEngine.cs:56 | 1 | S | SP §10.6. ivm-bench sets 12. A W recorded in a checkpoint wins. A bad value is silently 1 today. | opt |
| SNAPSHOT_DIR | Server/DbspNetEngine.cs:148 | unset = not persistent | S | ivm-bench leaves it unset deliberately; `ProgramSpec.SnapshotDir` wins. | opt |
| CHECKPOINT_INTERVAL_SECS | Server/DbspNetEngine.cs:169 | 60 s (`batch`, `none`, 1–3600) | S | DS §1c, Feldera's name. Already validated, but only at deploy. | opt |
| OUTPUT_MODE | Server/DbspNetEngine.cs:33 | incremental (`truncate`) | S | SR §9.14: the escape hatch for Delta tables without deletion vectors. | opt |
| BROADCAST_MAX_ROWS | Server/DbspNetEngine.cs:40 | 1000 (`0`/`off`) | S | TDI §4a. Recorded in checkpoint metadata. | opt |
| BROADCAST_VIEWS | Server/DbspNetEngine.cs:45 | none (comma list) | S | BM §5.44, −31% tick 18. Missing from the README table. | opt |
| INPUT_ORDER | Server/DbspNetEngine.cs:50 | size (`spec`) | S | TDI §4c. Missing from the README table. | opt |
| CLOCK_RESOLUTION_USECS | Server/DbspNetEngine.cs:61 | 1 s | S | design-program-temporal, Feldera's name. | opt |
| INGEST_VALIDATE | Arrow/ArrowColumns.cs:51 | off (`1`) | S | design-connectors "The contract", Curt's call: garbage in, garbage out. Feeds the Phase 0 *input contract* item. | opt |
| COMMIT | Connectors.Abstractions/ProgramRunner.cs:854 | unset | D (build stamp) | The ivm-bench Dockerfile has only `ARG`, no `ENV`, so profiles print "unset" today. Stamp from the assembly's `SourceRevisionId` instead and drop the env var. | del (replace) |

## Memory, spilling and residency

| name | read at | default | class | verdict / notes | rec |
|---|---|---|---|---|---|
| MEMORY_LIMIT_MIB | Core/…/Blocks/MemoryPressure.cs:60 | 0 = GC available memory | S | BM §5.28 (Feldera `max_rss`). | opt |
| PRESSURE | MemoryPressure.cs:35 | on (`off`; levels pin) | S + T | BM §5.28: default on, as Feldera. The pinned levels are forced-suite knobs (nightly sets `critical`). | opt (on/off) + T (pins) |
| PRESSURE_LEVELS | MemoryPressure.cs:51 | 85,90,95 | E | Feldera hardcodes these. Never varied. | env-del → const |
| PRESSURE_HIGH_FREEZE | MemoryPressure.cs:55 | 0 | E | BM §5.28, as Feldera. Never varied. | env-del → const |
| PRESSURE_CRITICAL_STEP_ROWS | MemoryPressure.cs:58 | 65,536 | E | BM §5.28. Never varied. | env-del → const |
| SPILL | Core/…/Blocks/SpillSettings.cs:120 | off (`on` only) | S | BM §5.9: opt-in. **The BM §5.5 table still says "on (flips once measured)"**; the doc is stale, and the default question (§5.4 Q2) was never closed. Needs `BLOCK_CACHE_MIB` to free anything, but nothing checks that: a conflicting-combination candidate. nightly sets it. | opt |
| SPILL_MIN_MIB | SpillSettings.cs:142 | 10 (`off`, `0`) | S (advanced) | BM §5.9, Feldera `min_spill_size`. nightly sets 0. | opt |
| BLOCK_CACHE_MIB | Core/…/Blocks/BlockAccess.cs:97,103; Persistence/Blocks/BlockCache.cs:41 | 0 = off | S | BM §3.5. Parsed in **3 places with 2 culture rules**; also drives `AlignSpans`. nightly sets 1. | opt (one field) |
| SPAN_ALIGN | BlockAccess.cs:93 | follows the cache | E | BM §3.6, settled: it follows the cache. | env-del |
| BLOCK_SPILL_DIR | Persistence/Blocks/BlockSpill.cs:19 | temp dir | S | BM §3.9, §5.5. | opt |
| STEP_SPILL_ROWS | SpillSettings.cs:31 | off (N; `0` = forced) | S + T | BM §5.15. Production uses 262,144; `0` is the forced test mode. nightly sets 0. | opt (N) + T (0) |
| STEP_SPILL_FORCED_CHUNK | SpillSettings.cs:44 | 4096 | T | BM §5.15, "a test knob". nightly sets 2. | T |
| STEP_SPILL_MIB | SpillSettings.cs:76 | 0 = no cap | E | BM §5.38, settled: "stays off by default". `UseStepSpillBytes` has no callers. | del |
| WINDOW_WRITEBACK_MIB | SpillSettings.cs:104 | 1024 (`off`, `0`) | S (advanced) | BM §5.8. Active in default mode. | opt |
| CANONICAL_FREEZE | Core/…/Blocks/BlockedIndexedTrace.cs:1828 | auto (on in bounded mode) | E | BM §5.42, settled automatic rule. | env-del |
| COPY_MERGES | BlockedIndexedTrace.cs:1843 | on | E | BM §5.36, settled. The decode path stays as the fallback. | env-del |
| VALUE_HASH_MERGES | BlockedIndexedTrace.cs:2091 | on | E | BM §5.40, settled. The decoding sum stays as the fallback. | env-del |
| GROUPED_SPLITS | Core/Circuit/Operators/ExchangeBuckets.cs:232 | on | E | BM §5.41, settled. The ungrouped path stays as the fallback. | env-del |
| STREAM_GIANT_GROUPS | Core/…/Blocks/BlockedGroups.cs:423 | on | E | BM §5.37, settled. `Resolve` stays as the fallback. | env-del |
| STEP_RUN | Core/…/Stateful/StepRunMode.cs:16 | on | E | BM §5.53, settled (TOP-Ks −32%). The mixed-hash slicing and `IntegrateEntries` branch go. | del |
| TOPK_BULK | Core/…/Stateful/PartitionedBulkMode.cs:15 | on | E | BM §5.52, settled (tick 18 978→927 s). The `_bulk` gates go; the probe path stays. | del |
| STREAM_RELEASE | Core/Circuit/StreamRelease.cs:39 | on (`0`) | S (kill switch) | BM §3e. Correctness rests on a conservative reader scan, so it's an escape hatch; off costs 1.2 s. | opt |
| STREAM_RELEASE_FIRST_TICK | StreamRelease.cs:245 | on (`0`) | E | BM §5.42 "It stays on"; TDI §5. Settled. | del |

## Trace representation

| name | read at | default | class | verdict / notes | rec |
|---|---|---|---|---|---|
| TRACE_BLOCKS | Core/…/Blocks/TraceBlocksMode.cs:23 | all (`off`, or a kind list) | S (kill switch) | FTS §3.25, default all since 11-02. `off` is a live control (TDI §7c). **An unknown kind turns blocks off everywhere.** | opt as a bool; drop the kind list |
| TRACE_BLOCKS_FREEZE | TraceBlocksMode.cs:44 | 1 | E | TDI §7c/§7d, default 1 since 11-28 (−4.3%). **BM §5.27 still says 65,536.** | env-del (hook stays) |
| TRACE_BLOCKS_BLOCK | TraceBlocksMode.cs:53 | 1024 | E | Undocumented. | env-del |
| TRACE_BLOCKS_PROMOTE | TraceBlocksMode.cs:79 | 512 | E | Undocumented (FTS §3.15 value). | env-del |
| TRACE_BLOCKS_CHUNK | TraceBlocksMode.cs:81 | 512 | E | Undocumented. | env-del |
| ZSET_MAP | Core/Collections/ChunkedMap.cs:17 | chunked (`dictionary`) | E | CD §10, default since 10-30; CD §3/§7 still say "default Dictionary". The Dictionary branches at 12 construction sites go. | del |
| TOPK_STATE | Core/…/Stateful/PartitionedTopKStateMode.cs:43 | compact (`legacy`, `compactboxedkey`) | E | SR §4A "ship". The legacy arm was kept for restoring old snapshots, but the fingerprint alias SR §4A says "has not been built" **is built** (StatefulOperators.cs:200). Deleting the arms removes PartitionedTopKOp + NarrowOp (~900 lines); the alias would then name the types by string. | del (see decision 5) |
| COLD_PROMOTE_RATIO | Core/…/Stateful/Trace.cs:385 | 64 | E | DS "worker-0 tail", settled at 1/64. | env-del |
| LAZY_VIEWS | Core/…/Stateful/IntegrateOp.cs:74 | on (`0`) | E | DS: used only as a measurement arm. | del |
| LINEAR_AGG | Sql/Compiler/TypedLinearAggregators.cs:29 | on (`off`) | E | SR §4G, settled. With the env var set to off, `Enabled=true` cannot override it (unlike every other mode switch). | env-del |
| STRUCT_MINMAX | Sql/Compiler/StructuralCompactAggregatorState.cs:17 | hybrid (`legacy`) | E | SR §4B.3/§9.5, settled. The legacy aggregator stays (batch oracle). | env-del |
| MINMAX_STATE | Benchmarks/Program.cs:15 | hybrid | E | SR §8 A/B. **Benchmarks only; the engine never reads it.** | del |
| COMPACT_DISTINCT | Benchmarks/Program.cs:24 | compact | E | SR §8 A/B. Benchmarks only. | del |

## SQL compiler plan switches

All read once into a static; only `off` changes anything; a `[ThreadStatic] Enabled` hook overrides,
and tests use it as a fused≡unfused differential oracle. All are **settled default-on**. Some change
operator types, which are not recorded in checkpoint metadata: INDEX_FUSION (§5.46),
JOIN_PROJECTION_FOLD (§5.47), STAR_JOIN (§5.48.9), RANGE_RANK (§5.50). For those, `off` is the
documented way to restore a checkpoint written before ~11-12 (see decision 2).

| name | read at | verdict | rec |
|---|---|---|---|
| EXCHANGE_FUSION | Sql/Compiler/ExchangeFusionMode.cs:17 | BM §5.55, tick 18 −7.7% | env-del |
| PLAIN_EXCHANGE_FUSION | Sql/Compiler/PlainExchangeFusionMode.cs:15 | BM §5.56.3 | env-del |
| HOT_KEY_SPLIT | Sql/Compiler/HotKeySplitMode.cs:14 | BM §5.49, −9.7% | env-del |
| INDEX_FUSION | Sql/Compiler/IndexFusionMode.cs:18 | SR §9.10/§9.13, BM §5.46; old-checkpoint route | env-del |
| INLINE_SINGLE_USE | Sql/Compiler/InlineSingleUseMode.cs:18 | SR §9.11, −2.4 GiB | env-del |
| JOIN_PROJECTION_FOLD | Sql/Compiler/JoinProjectionFoldMode.cs:14 | BM §5.47, −13%; old-checkpoint route | env-del |
| STAR_JOIN | Sql/Compiler/StarJoinMode.cs:14 | BM §5.48.9; old-checkpoint route | env-del |
| RANGE_RANK | Sql/Compiler/RangeRankMode.cs:17 | BM §5.50, −6.2%; old-checkpoint route | env-del |
| RANGE_RANK_MIN_ROWS | Sql/Compiler/RangeRankMode.cs:20 | BM §5.50.9, 65,536, never A/B'd | env-del |
| RANK_TOPK | Sql/Optimizer/RankTopK.cs:21 | BM §5.51.3 | env-del |

## Persistence, checkpoint and restore

| name | read at | default | class | verdict / notes | rec |
|---|---|---|---|---|---|
| STATE_LAYOUT | Persistence/Runs/StateLayout.cs:16; Server/DbspNetEngine.cs:176 | runs (`stream`) | S | DS "Decision: runs are the default" (11-27, #4). The stream *reader* must stay for migration. | opt |
| SNAPSHOT_FSYNC | Persistence/Snapshot.cs:234 | on (`0`) | S | persistence.md (B). A real durability trade-off, documented for users. | opt |
| CHECKPOINT_GC | Persistence/CheckpointGcMode.cs:29 | on (`default`) | S | DS §1b, first checkpoint 11.5→5.1 s. Process-wide `GCLatencyMode.Batch`, so an embedder needs the opt-out. | opt |
| RESTORE_PARALLEL | Persistence/Snapshot.cs:416 | clamp(cores/2, 1, 8) | S | IP §11.8, "still overrides it". Trades restore peak memory against speed. | opt |
| READ_HANDLES | Persistence/IO/Local/LocalReadHandles.cs:18 | 512 | S | BM §3.6. Matters under low fd limits. | opt |
| RUN_COMPRESSION | Persistence/Runs/BlockCompression.cs:40 | zstd (`none`, `lz4`) | S | BM §5.26: LZ4 "for when time matters more". Readers keep every codec. | opt |
| RUN_ZSTD_LEVEL | BlockCompression.cs:49 | 1 | E | BM §5.26, settled at 1. No bounds check. | env-del |
| RUN_SPAN_BLOCK_BYTES | Persistence/Runs/RunFile.cs:60 | 80,000 | T | BM §5.59.8, settled default. The env var exists for the forced suites; nightly sets 8192. | T |
| RUN_SPAN_BLOCK_ENTRIES | RunFile.cs:68 | 2^18 | T | "A test seam". nightly sets 16. | T |
| OUTPUT_NATIVE | Persistence/Blocks/ViewArrow.cs:116 | auto (native under a heap limit) | S (advanced) | BM §3i. Case-sensitive `on`/`off`. | opt (auto/on/off) |
| OUTPUT_BATCH_ROWS | ViewArrow.cs:45 | 1M | E | BM §3h, settled. | del → const |
| OUTPUT_BLOCKS | ProgramRunner.cs:571 | on (`0`) | E | BM §3h, settled (−18%). The row path stays. | env-del |
| CHECKPOINT_CLEANUP | Persistence/CheckpointCleanup.cs:20 | deferred (`inline`) | E | DS Increment 3, settled. | env-del |
| COMPACTION | Persistence/Runs/RunCheckpoint.cs:172 | on (`off`) | E | DS Increment 7b, settled. | env-del |
| RESTORE | Persistence/Runs/RunColdGroups.cs:63 | lazy (`eager`) | E | DS Increment 4. "A no-op for" block-held traces (re-measured). | del |
| RESTORE_GC | CheckpointGcMode.cs:46 | auto (`0`, `force`) | E | DS: "=0 only moved the pauses". Read per call. | env-del |
| RESTORE_STRINGS | Persistence/ArrowZSetTraceCodec.cs:335, ArrowIndexedZSetTraceCodec.cs:437 | arena | E | IP §11, settled (comment: "EXPERIMENT"). Undocumented by name. | del |
| INGEST_STRINGS | Arrow/ArrowExtensions.cs:31 | copy | E | design-connectors G5, settled: "for A/B runs only". | del |
| CODEC_INTERN | Persistence/CodecInterning.cs:22 | on (`off`) | E | FTS §3.32, settled. | del |
| BLOCK_PARSE | Persistence/Blocks/BlockSchema.cs:356 | direct (`arrow`) | E | BM §3.6, settled. No test uses it despite the comment. | del |
| DECODE_INTERN | Persistence/CellInterner.cs:27 | off (`1`) | E | DS "Giant groups": measured slower (1223 vs 877 ms), "worth turning on where memory matters". | decision 3 |
| DECODE_INTERN_MIN | CellInterner.cs:33 | 256 | E | Goes with DECODE_INTERN. No bounds check. | decision 3 |

## Diagnostics

Each instrument is checked for its cost when off. "Folded" means a `static readonly bool` the JIT
treats as a constant.

| name | read at | measures | cost when off | rec |
|---|---|---|---|---|
| PROFILE (+ `_FILE`, `_TOP`, `_VIEW`) | ProgramRunner.cs:38,750,910,959 | per-batch phase and operator profile | per-tick null checks only | keep |
| TICK_TIMES | ProgramRunner.cs:402 | per-tick wall and GC | folded | keep |
| ALLOC_CENSUS | Core/Circuit/AllocCensus.cs:21 | per-op allocation intervals (TDI §8) | folded | keep |
| GC_SURVIVAL | Core/Circuit/GcSurvival.cs:19 | promotion by category (TDI §7) | folded; 24 KB one-off array | keep |
| STATE_ATTRIBUTION | Sql/Compiler/StateAttribution.cs:30 | retained state by view (prints only with PROFILE) | one compile-time check per node | keep |
| TRACE_ACCESS_PROFILE | Core/Collections/TraceAccessProfile.cs:27 | probes and scans per trace | folded; side table | keep |
| BLOCK_CACHE_PROFILE | Persistence/Blocks/BlockCache.cs:56 | fault time split | folded | keep |
| RUNS_VERIFY | Persistence/Runs/RunCheckpoint.cs:22 | read-back check of each written chain (tests set it in 8 files) | folded | keep |
| BLOCK_ACCESS (+ `_STACKS`) | BlockAccess.cs:14,43 | block read stamps (BM §1 census) | **a 12-byte stamp on every TraceBlock** (~0.8 MB at SF3) | keep (decision 4) |
| STEP_SPILL_PROFILE | Core/…/Blocks/StepSpillProfile.cs:16 | in-step spill phases (BM §5.16) | **ungated `Interlocked` per enumeration and per group** (BlockedGroups.cs:393,414; contended at W>1) + a 1.2 MiB LOH array every process | inert |
| OUTPUT_TRACE | ProgramRunner.cs:567, DeltaOutputConnector.cs:158, ParallelStructuralCompiledQuery.cs:249 | per-view output write phases | per-batch timestamps + a list per Delta write; **empty value throws** | inert |
| COLD_TRACE | Core/Collections/IColdGroups.cs:65 | stacks of cold-group promoters | folded; undocumented, one Scratch reader | del |
| DELTA_SIZE_PROFILE | Core/Collections/DeltaSizeProfile.cs:18 | Z-set size histogram (ChunkedMap arc, merged) | folded | del |
| PROFILE_XPHASE | Core/Circuit/StepProfiler.cs:98 | exchange sub-phases (arc CLOSED 11-15) | folded; its timed path isn't the shipping path | del |
| RUN_PROFILE | Persistence/Runs/RunWriteProfile.cs:15 | run-writer phases (DS Increment 2, done) | folded; ProcessExit hook when on | del |
| SPINE_COMPACTION_PROFILE | Core/…/Spine/SpineCompactionProfile.cs:22 | spine merge time (SETTLED 09-01) | **unconditional `Stopwatch` per spine build/merge** | del |
| STREAM_RELEASE_WHY | StreamRelease.cs:352 | why ops were opaque (no docs; "wip" commit) | plan-time strings | del |
| TRACE_BLOCKS_PROFILE | Core/…/Blocks/BlockTraceProfile.cs:13 | freeze/merge/probe time (FTS arc, closed) | folded; ~40 call sites | del (weak: 4e176c3 still carried it) |

## Tally (by name; 100 total)

| rec | names |
|---|---|
| opt: into the options object (PRESSURE and STEP_SPILL_ROWS also carry a test-only value) | 26 |
| T: test-only env knobs (validated and listed, not part of the contract) | 3 |
| env-del: delete the env read, keep the C# hook | 31 |
| del: delete the setting and its code (incl. COMMIT, replaced by a build stamp) | 23 |
| D keep (PROFILE x4, BLOCK_ACCESS x2, and 7 others) | 13 |
| D inert: keep, but remove the cost when off | 2 |
| open (decision 3, DECODE_INTERN and its _MIN) | 2 |
