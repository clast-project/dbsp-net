# Removed settings: a guidepost

The Phase 0 settings audit ([design-robustness.md](design-robustness.md);
the inventory and decisions are in [settings-audit.md](settings-audit.md)) removed the `DBSPNET_*`
variables below. Most were A/B arms of experiments whose verdicts the design docs record. Others
were tuning constants nobody varied, or instruments from arcs that have closed. This page is for
finding one again if a question reopens. The settings that remain are in [settings.md](settings.md).

Setting a removed name now fails at startup with a pointer here.

**Where to look.** Every removed setting is still present at **`99bea16`**, the tip of `main`
when the audit started (2026-12-01). To see one, run:

```
git show 99bea16:<path>
git grep -n DBSPNET_<NAME> 99bea16 -- src tests scripts docs
```

The paths below are under `src/` at that commit.

There are three kinds of removal:

1. **Hook kept.** The environment variable is gone, but the code path it chose is still there
   behind a per-thread or per-async-context switch, because tests use it as a differential oracle
   or as a fallback. Bringing the variable back is a few lines: add a registry entry to
   `DbspNetSettings` and read it where the switch defaults.
2. **Fixed as a constant.** The value is now a constant in the code.
3. **Code deleted.** The losing arm is gone. Bringing it back means restoring its code from
   `99bea16`.

## Hook kept: the variable is gone, the switch stays

| setting | what `off` (or the value) did | the switch now | verdict |
|---|---|---|---|
| `DBSPNET_EXCHANGE_FUSION` | ran a Filter/Project chain after the exchange, not in its sender | `ExchangeFusionMode.Enabled` | design-bounded-memory.md §5.55 (tick 18 −7.7%) |
| `DBSPNET_PLAIN_EXCHANGE_FUSION` | the same for DISTINCT's and TOP-K's plain exchanges | `PlainExchangeFusionMode.Enabled` | §5.56.3 |
| `DBSPNET_HOT_KEY_SPLIT` | compiled a hashed LEFT join without splitting its hot key | `HotKeySplitMode.Enabled` | §5.49 (−9.7%) |
| `DBSPNET_INDEX_FUSION` | indexed a join/aggregate input in its own pass | `IndexFusionMode.Enabled` | design-state-representation.md §9.10/§9.13, §5.46 |
| `DBSPNET_INLINE_SINGLE_USE` | kept every single-use CTE/view as its own stream | `InlineSingleUseMode.Enabled` | design-state-representation.md §9.11 (−2.4 GiB) |
| `DBSPNET_JOIN_PROJECTION_FOLD` | built the joined row, then projected it | `JoinProjectionFoldMode.Enabled` | §5.47 (−13%) |
| `DBSPNET_STAR_JOIN` | compiled a run of LEFT joins as a chain, not one star operator | `StarJoinMode.Enabled` | §5.48.9 |
| `DBSPNET_RANGE_RANK` | gathered a global rank to worker 0 | `RangeRankMode.Enabled` | §5.50 (−6.2%) |
| `DBSPNET_RANGE_RANK_MIN_ROWS` | rows at which ranges start (65,536) | `RangeRankMode.MinRows` | §5.50.9 |
| `DBSPNET_RANK_TOPK` | kept a rank and its `rn <= k` filter instead of a TOP-K | `RankTopK.Enabled` | §5.51.3 |
| `DBSPNET_LINEAR_AGG` | typed path: trace-backed aggregate, not `LinearAggregateOp`. Now part of the supported `DBSPNET_SIGNED_INPUTS=on` ([input-contract.md](input-contract.md), row A) | `LinearAggregateMode.Enabled` | design-state-representation.md §4G |
| `DBSPNET_STRUCT_MINMAX` | `legacy`: the old structural MIN/MAX state | `StructuralCompactAggregatorStateMode.MinMax` | design-state-representation.md §4B.3, §9.5 |
| `DBSPNET_TOPK_STATE` | `legacy` / `compactboxedkey` TOP-K state arms | `PartitionedTopKStateMode.Override`. The arms' code is still there; deleting it is a follow-up (see below) | design-state-representation.md §4A |
| `DBSPNET_STEP_RUN` | `off`: mixed-hash slices, a run per slice | `StepRunMode.Enabled` | §5.53 |
| `DBSPNET_TOPK_BULK` | `off`: new partitions probed, cached and flushed, not bulk-loaded | `PartitionedBulkMode.Enabled` | §5.52 (tick 18 978 → 927 s) |
| `DBSPNET_CANONICAL_FREEZE` | `on`/`off` overrode "canonical freezes only in bounded-memory mode" | `BlockedIndexedTrace.UseCanonicalFreeze` | §5.42 |
| `DBSPNET_COPY_MERGES` | merges decoded and re-encoded instead of copying | `BlockedIndexedTrace.CopyMerges` | §5.36 |
| `DBSPNET_VALUE_HASH_MERGES` | merges decoded every entry of a tied hash | `BlockedIndexedTrace.ValueHashMerges` | §5.40 |
| `DBSPNET_GROUPED_SPLITS` | exchange-index splits listed rows instead of grouping them | `ExchangeBuckets.GroupedSplits` | §5.41 |
| `DBSPNET_STREAM_GIANT_GROUPS` | resolved giant groups into managed sets | `BlockedGroups.StreamGiantGroups` | §5.37 (hot join peak 3.91 → 1.93 GiB) |
| `DBSPNET_SPAN_ALIGN` | `on`/`off` overrode "align spans when the cache can evict" | `BlockAccess.AlignSpans` | §3.6 |
| `DBSPNET_TRACE_BLOCKS_FREEZE` | managed entries before a blocked trace freezes (1; 65,536 before 2026-11-28) | `TraceBlocksMode.Use(freezeEntries:)` | design-tpcdi-batch1.md §7c/§7d (−4.3%) |
| `DBSPNET_TRACE_BLOCKS_BLOCK` | entries per block (1,024) | `TraceBlocksMode.Use(blockEntries:)` | design-flat-trace-state.md |
| `DBSPNET_TRACE_BLOCKS_CHUNK` | rows per ordered window chunk (512) | `TraceBlocksMode.UseChunks` | design-flat-trace-state.md §3.15 |
| `DBSPNET_TRACE_BLOCKS_PROMOTE` | rows at which a window partition moves to chunks (512) | `TraceBlocksMode.UseChunks` | design-flat-trace-state.md §3.15 |
| `DBSPNET_CHECKPOINT_CLEANUP` | `inline`: prune and sweep before the checkpoint returns | `CheckpointCleanup.Inline()` | design-durable-state.md Increment 3 |
| `DBSPNET_COMPACTION` | `off`: run chains only rewritten inline at `MaxRuns` | `RunCheckpoint.UseCompaction` | design-durable-state.md Increment 7b |
| `DBSPNET_COLD_PROMOTE_RATIO` | when a cold Z-set trace promotes the rest in one pass (64) | `ColdPromotion.Use` | design-durable-state.md, "The worker-0 tail after restore" |
| `DBSPNET_OUTPUT_BLOCKS` | `0`: full output writes from rows, not blocks | `ProgramRunner.ViewBlocks` | §3h (−18%) |
| `DBSPNET_RUN_ZSTD_LEVEL` | zstd level (1) | `BlockCompression.ZstdLevel` | §5.26 |

Section numbers without a doc name are in design-bounded-memory.md.

`DBSPNET_TRACE_BLOCKS` itself remains, as an on/off kill switch. Its per-kind list
(`join,agg,distinct,view,window`) was removed; `TraceBlocksMode.Use(join, aggregate:, view:,
distinct:, window:)` still selects kinds for tests.

**Checkpoints written before about 2026-11-12.** `INDEX_FUSION`, `JOIN_PROJECTION_FOLD`,
`STAR_JOIN` and `RANGE_RANK` change operator types, and so the circuit fingerprint. Turning them
off was the documented way to restore a checkpoint written before they shipped. That route is
closed now. No production checkpoints existed, and ivm-bench writes none. If an old checkpoint
ever needs restoring, set the switch in code around the compile, or check out `99bea16`.

## Fixed as constants

| setting | constant | where | verdict |
|---|---|---|---|
| `DBSPNET_PRESSURE_LEVELS` | 85 / 90 / 95% | `MemoryPressure.Levels` | §5.28; Feldera's constants |
| `DBSPNET_PRESSURE_HIGH_FREEZE` | 0 (every insert freezes at High) | `MemoryPressure.HighFreezeEntries` | §5.28; as Feldera |
| `DBSPNET_PRESSURE_CRITICAL_STEP_ROWS` | 65,536 | `MemoryPressure.CriticalStepRows` | §5.28 |
| `DBSPNET_OUTPUT_BATCH_ROWS` | 1 << 20 | `ViewArrow.BatchRows` | §3h (64K-row batches allocated 2.3× more) |

## Code deleted

| setting | what it did | what went, at `99bea16` | verdict |
|---|---|---|---|
| `DBSPNET_ZSET_MAP` | `dictionary`: Z-sets on `Dictionary` instead of `ChunkedMap` | the `ZSetMapMode` class (`Core/Collections/ChunkedMap.cs`) and the `Dictionary` branches in `ZSet.cs`, `ZSetBuilder.cs`, `IndexedZSet.cs`, `ExchangeBuckets.cs` and `BroadcastExchangeOp.cs`. A `Dictionary`-backed Z-set is still legal through the internal constructors | design-chunked-deltas.md §10 |
| `DBSPNET_INGEST_STRINGS` | the process-wide ingest `StringDecoding` (`transcode`, `arena`) | the switch in `Arrow/ArrowExtensions.cs`. The per-call `StringDecoding` parameter remains | design-connectors.md G5, "Measured" |
| `DBSPNET_RESTORE_STRINGS` | restore decoding: `transcode`, or `alias` into retained Arrow batches (profiled loader) | the switches and `Retain` in `Persistence/ArrowZSetTraceCodec.cs` and `ArrowIndexedZSetTraceCodec.cs` | design-incremental-persistence.md §11.4b |
| `DBSPNET_CODEC_INTERN` | `off`: one snapshot codec and block format per operator | the `Enabled` flag in `Persistence/CodecInterning.cs` | design-flat-trace-state.md §3.32 |
| `DBSPNET_BLOCK_PARSE` | `arrow`: adopt every block through an Arrow reader | the legacy branch of `BlockSchema.Adopt` (`Persistence/Blocks/BlockSchema.cs`). The Arrow fallback for unusual headers remains | §3.6 |
| `DBSPNET_RESTORE` | `eager`: read run chains whole at restore | `RunColdGroups.Enabled` and its guards in `RunCheckpoint.cs`, `ArrowZSetTraceCodec.cs` and `CheckpointGcMode.cs`. `ReadIndexedAsync` remains for chains without a count | design-durable-state.md Increment 4; "a no-op for" block-held traces |
| `DBSPNET_LAZY_VIEWS` | `0`: read output views whole at restore | `IntegrateOp.LazyViews`. The eager `LoadAsync(lazy: false)` path remains | design-durable-state.md, "The first output write after a lazy restore" |
| `DBSPNET_RESTORE_GC` | `0`: no compacting GC after a lazy restore; `force`: collect at any heap size | the setting in `Persistence/CheckpointGcMode.cs` | design-durable-state.md ("=0 only moved the pauses") |
| `DBSPNET_STREAM_RELEASE_FIRST_TICK` | `0`: keep a first tick's stream values to its end | `StreamRelease.FirstTickEnabled` and its guard in `RootCircuit.cs` | §5.7, §5.42 ("It stays on") |
| `DBSPNET_STEP_SPILL_MIB` | a byte cap on the in-step delta chunk | `SpillSettings.StepSpillBytes`/`UseStepSpillBytes`/`ByteCap`. The mechanism is still there: `SpillingRows`/`SpillingGroups` take `chunkBytes`, and the tests drive it | §5.38 ("stays off by default") |
| `DBSPNET_DECODE_INTERN`, `DBSPNET_DECODE_INTERN_MIN` | intern equal boxed cells in restored columns of at least N rows (256) | `Persistence/CellInterner.cs`, its four call sites in the trace codecs, and the interning half of `RestoreDecodeSharingTests` | design-durable-state.md, "Giant groups decoded without sharing" (drain 1223 vs 877 ms) |
| `DBSPNET_MINMAX_STATE` | benchmarks only: the typed MIN/MAX state (`legacy`, `rescan`, `hybrid`) | `Benchmarks/Program.cs`. The hook `CompactAggregatorStateMode.MinMax` remains | design-state-representation.md §8 |
| `DBSPNET_COMPACT_DISTINCT` | benchmarks only: `off` for the boxed COUNT(DISTINCT) state | `Benchmarks/Program.cs`. The hook `CompactAggregatorStateMode.CompactDistinct` remains | design-state-representation.md §8 |

**Removed after the audit.** These were added after `99bea16`, so look for them at the commit named instead.

| setting | what it did | what went | verdict |
|---|---|---|---|
| `DBSPNET_OUTPUT_NATIVE_FACTOR`, `DBSPNET_OUTPUT_NATIVE_HEADROOM_MIB` | inside a cgroup, a whole view's output was built native only when its estimate × the factor (1.25) + the headroom (256 MiB) fit the cgroup's free room | at `97d75fe3`: `ViewArrow.NativeFor` and `CgroupMemory.NativeFits`, the two settings, and the margin test in `CgroupMemoryTests`. `DBSPNET_OUTPUT_NATIVE=on` still builds native batches | a full write streams one batch at a time (issue #71): design-memory-limits.md §7 |

## Instruments removed

| setting | what it measured | what went | arc |
|---|---|---|---|
| `DBSPNET_SPINE_COMPACTION_PROFILE` | spine merge vs build time on the step thread | `Core/Operators/Stateful/Spine/SpineCompactionProfile.cs`, the timestamps in `SpineZSetTrace.cs`/`SpineIndexedZSetTrace.cs` (which cost a `Stopwatch` read per build even when off), and `Scratch/SpineStepProbe`'s report | spine compaction, settled 09-01 ("don't reopen") |
| `DBSPNET_DELTA_SIZE_PROFILE` | Z-set sizes against the 85,000-byte LOH threshold, by operator | `Core/Collections/DeltaSizeProfile.cs` and its calls in `ZSet.cs`, `IndexedZSet.cs` and `RootCircuit.cs` | design-chunked-deltas.md (ChunkedMap, merged) |
| `DBSPNET_PROFILE_XPHASE` | exchange Map and Key sub-phases, timed per row | `StepProfiler.PhaseDetail`, `SplitTimed` and `GatherTimed` in `ExchangeIndexStepOp.cs`. The profile's Map/Key columns now read zero. The scripts in docs/xchange-phases/ used it | exchange decomposition, closed 11-15 |
| `DBSPNET_RUN_PROFILE` | run-writer phases (collect, sort, cut, encode, write, footer) | `Persistence/Runs/RunWriteProfile.cs` and its calls in `RunFile.cs` and the trace codecs | design-durable-state.md Increment 2 |
| `DBSPNET_STREAM_RELEASE_WHY` | why operators were opaque to the stream-release scan | `StreamRelease.OpaqueReasons` and the reason strings | bounded memory §3b (a "wip" commit, undocumented) |
| `DBSPNET_COLD_TRACE` | stack summaries of who promoted cold groups | `ColdStats.Promoters` in `Core/Collections/IColdGroups.cs` | durable state (undocumented) |
| `DBSPNET_COMMIT` | the engine commit in the profile header | replaced: the header prints the assembly's informational version, which the SDK stamps with the git commit when it builds from a clone. ivm-bench's image had only set it as a build `ARG`, so it printed "unset" | — |

## Values that changed meaning

These settings remain, but some spellings they accepted are gone:

- `DBSPNET_CHECKPOINT_GC=default` (the opt-out) is now `DBSPNET_CHECKPOINT_GC=off`.
- `DBSPNET_RUN_COMPRESSION=off` / `0` are now `none`.
- `DBSPNET_SPILL_MIN_MIB=off` / `none` are gone: use `DBSPNET_SPILL=off`.
- `DBSPNET_TRACE_BLOCKS` takes `on`/`off`, not `all`/`none` or a list of kinds.
- `DBSPNET_PRESSURE` accepts only `on`, `off` and the level names. Any other value used to turn
  the monitor off silently.
- On/off settings accept `on`/`off`, `true`/`false` and `1`/`0`. Before, each took its own
  spelling, for example `DBSPNET_SPILL=on` only, or `DBSPNET_STREAM_RELEASE=0` only.

## Follow-up

- `DBSPNET_TOPK_STATE`'s legacy arms (`PartitionedTopKOp`, `PartitionedTopKNarrowOp`, about 900
  lines) are still compiled. Only tests can reach them now, through
  `PartitionedTopKStateMode.Override`. Deleting them needs the fingerprint alias
  (`StatefulOperators.cs`, `FingerprintAliasType`) to name the old types by string.
  design-state-representation.md §4A says that alias "has not been built"; it has.
