# Bounded memory: keeping cold blocks on disk

Status: **§5.56 plain-exchange fusion BUILT (default on, `DBSPNET_PLAIN_EXCHANGE_FUSION=off`): a DISTINCT's or partitioned TOP-K's Filter/Project chain runs in its plain exchange's sender (50 of 76 exchanges in the deployed program); on issue #2's SF25 batch 1 (same-binary A/B, fseventsd pegged in both arms) tick 18 allocation −2% (the fused region −13%, 634 → 552 GiB), wall within noise (this pair: on 838 s vs off 798 s, at identical allocation elsewhere), 96 views identical. §5.55 exchange fusion BUILT (default on, `DBSPNET_EXCHANGE_FUSION=off`): at W>1 an aggregate's, an inner join's and a hashed LEFT join's Filter/Project chain runs in the exchange's sender (the LEFT join's preserved side exchanged and indexed in one operator, NULL keys padded by the join); on issue #2's SF25 batch 1 (same-binary A/B, fseventsd pegged in both arms) tick 18 991 → 915 s (−7.7%), allocation 4,963 → 4,004 GiB (−19%), batch 2,054 → 1,962 s, peak RSS 48 → 42 GiB, 96 views identical. §5.54 (design, NOT built): the bulk TOP-Ks' slicing phase is 2.15% of tick 18's worker time (239.5K of 11.15M worker-ms). It decodes every row twice and encodes it once. A spilling sort can't drop a codec pass, so it is worth ~0.5%. Routing encoded rows without decoding them is worth ~1.1%. Neither is built; the next lever is the eligibility view (~2.2M worker-ms). §5.53 one record run per step BUILT (default on, `DBSPNET_STEP_RUN=off`): a sliced bulk step cuts its slices as ranges of the record's own key hash and appends them to one run, published at the step's end; on issue #2's SF25 batch 1 (same-binary A/B) tick 18 945 → 930 s, batch 1,990 → 1,955 s, five TOP-Ks 677K → 462K worker-ms. §5.52 bulk-load fast path BUILT (default on, `DBSPNET_TOPK_BULK=off`): a blocked partitioned TOP-K or rank decides at the step's start which partitions are new, sorts their rows once and appends them to the record (no key-filter false-positive probes); tick 18 978 → 927 s, batch 2,058 → 1,992 s. §5.51 rank → TOP-K BUILT (default on, `DBSPNET_RANK_TOPK=off`): a rank read only through `rn = 1` becomes a TOP-K, and one read through `rn <= k` ranks a TOP-K; tick 18 1,078 → 978 s, batch 2,204 → 2,058 s; 96 views identical throughout. §5.50 range-partitioned global rank BUILT (default on, `DBSPNET_RANGE_RANK=off`): at W>1 a `ROW_NUMBER` / `RANK` with no `PARTITION BY` ranks in ranges of its ORDER BY keys, one per worker, offset by the rows of the ranges before it (splitters sampled when it reaches 65,536 rows and each time it doubles); on issue #2's SF25 batch 1 the 23 surrogate-key views no longer gather, `fact_engagement_status_monthly_snapshot`'s tail 101 → 15 s, tick 18 1,149 → 1,078 s (−6.2%), batch 2,252 → 2,204 s, 96 views identical. §5.49 hot-key split BUILT (default on, `DBSPNET_HOT_KEY_SPLIT=off`): a hashed LEFT join whose left key is a constant at NULL input (`LOWER(COALESCE(lookup.x, 'NOT APPLICABLE'))`) keeps those rows local against a broadcast of the right side's group; on issue #2's SF25 batch 1 (nine dimensions hinted) the head's one-worker skew is gone, tick 18 1,272 → 1,149 s (−9.7%), batch 2,375 → 2,252 s, 96 views identical; next lever a global ROW_NUMBER on one worker (~8% of tick 18 waiting). §5.48 star join BUILT (dca4350, default on, `DBSPNET_STAR_JOIN=off`): a run of LEFT joins against small dimensions is one operator (one fact trace keyed by the tuple of the run's keys, each row built once). From scratch on issue #2's SF25 batch 1 (§5.48.10), hinted as xt25fts2: tick 18 1,457 → 1,304 s (−10.5%), allocation −855 GiB, batch 2,552 → 2,416 s; with `dim_household` also hinted, one run of nine: tick 18 1,272 s (−12.7%), allocation 6,709 → 5,550 GiB (−17%), batch 2,375 s (−6.9%); 96 views identical; peak RSS unchanged (48–49 GiB). §5.48.7 stage 1 (stand-in, 3M-row fact, nine LEFT-joined dimensions, xt spill setting): the prototype star costs 14.7% of the chain's time and 8.9% of its allocation (1,854 vs 12,583 ns/row, 1,779 vs 20,038 B/row), on §5.48.3's estimate; half of the star is its one integrate. §5.48.8: the dim_household reorder is sound under side conditions but not worth building now; hint the view for stage 3. §5.48 (design, building option C): a star join for a run of broadcast LEFT joins (one fact trace keyed by the tuple of the run's keys, every dimension looked up per row, the row built once); on issue #2's SF25 tick 18 it would save an *estimated* 1.7–2.75M of 18.5M worker-ms and 760–1,135 of 6,710 GiB, and nothing of peak RSS (the chain is the tick's lowest-committed segment); in this workload no dimension changes while the fact is non-empty. §5.47: a LEFT join whose rows only a projection reads builds the projected row directly, and a blocked TOP-K steps a huge delta in partition slices; on issue #2's SF25 batch 1 (hinted) tick 18 1,683 → 1,457 s (−13%), allocation −9.6%, batch 2,792 → 2,552 s, 96 views unchanged, peak RSS still 48 GiB. §5.46: a LEFT join that does not exchange its preserved side indexes it in one pass with its chain, NULL keys padded by the operator; on issue #2's SF25 batch 1 (hinted) tick 18 1,973 → 1,683 s (−15%), allocation −16%, batch 3,065 → 2,792 s, 96 views unchanged. §5.45: a sliced rank reads its delta once instead of once per slice; on issue #2's SF25 tick 18 the two big ranks allocate 45% less (998 → 546 GiB), tick 18 −4.5%, step unchanged. §5.44: LEFT joins broadcast a small right side, and `DBSPNET_BROADCAST_VIEWS` hints dimension views small; on issue #2's SF25 batch 1, hinting eight 1–4-row dimensions cuts tick 18 by 31% (2,858 → 1,973 s) and the batch by 24%, at a peak RSS of 48 GiB (from 43). §5.43: a blocked rank steps a huge delta in partition-hash slices (D5 for rank, 11958f7); issue #2's calibrated 25 GB extended TPC-DS (201.6M source rows) batch 1 now completes and validates at W=12 in a 48 GiB heap (70.6 min), where a0196d2 runs out of memory in the rank at tick 17. §5.39: the +17% at 262,144-row chunks is mid-sized deltas going to blocks (every reader decodes them, +468 GiB; merges, encodes, probes the rest) and that setting is 22% FASTER (2,536 vs 3,268 s restored); decode for readers is 33–40% of tick 18 in both. §5.38: a giant group's file blocks are capped at 16 MiB (b50feb2); xt134–xt137 full batch 1 at 262,144-row chunks validate 4 of 4 (~3,480 s), against 5 of 7 before. §5.38: step chunks capped by bytes (`DBSPNET_STEP_SPILL_MIB`, off by default) match 262,144-row chunks (2 of 3 full runs validate; tick 18 +17% allocation either way, the cost of block-backed deltas); the one failure, now named, is a 59 MiB block load failing with 17.5 GB live in 48.9 GB committed. §5.37: a block-backed delta hands a giant group out streamed, so the giant joins (ops 1683–1703) no longer each materialize a 7.2M-row left group; xt118 restored batch 1 completes, tick 18 allocation 6,712 → 6,087 GiB. §5.36: ops 2153–2177 (a rolling eligibility view, per-row cost, no skew): merges copy entries, aggregates and joins read each spilled group once, surrogate keys (`MD5(CONCAT_WS(...))`) format and hash in one buffer; −29% allocation in a local stand-in. The restored batch 1 at W=12 completes (xt102, xt109, §5.35): ops 1680–1705, where one join key per worker carried 7.2M rows, no longer decode and re-encode in giant merges and exchange gathers (−18% allocation there, −6% for tick 18). Before that, tick 18 completed restored once (xt99, §5.34) and failed in its ops 1689–1700 in other runs; the end-of-batch view count no longer forms the views (§5.34). §5.33: stored views kept each tick's delta managed (~10 GB). S3 (pressure thresholds) BUILT 2026-11-06, default on (§5.28); xt82 reaches tick 18 op 1733 and still OOMs (§5.29). A restart point after tick 17 (§5.30) halves an iteration; it fixed a checkpoint that pinned every spilled body until commit. A census of what a restore leaves behind (§5.31) found ~4–5 GB of empty `Dictionary` capacity in the window stores; releasing it takes the live run past op 1733 to op 1994 (`ExchangeIndexOp`, live 48 GB), the same wall as the restored run, so the restart point is now a faithful stand-in for it. Phase 1 (census) done 2026-11-03. Design agreed: fixed per-worker budget, persisted blocks only; batch-1 spilling deferred (§1.4). Increment 1 BUILT 2026-11-03, opt-in (`DBSPNET_BLOCK_CACHE_MIB`), §3.5; miss cost apportioned and cut ~8× (§3.6). Increment 2 BUILT: window state backed and evictable (§3.7). The output row index is spilled too (§3.9): 0.51 GB live at 128 MiB. Mid-batch spilling: design proposed 2026-11-04 (§5); decisions §5.4, knobs §5.5; extended TPC-DS census §5.6 reorders it: R0 tick-0 release, S2 window write-back by bytes, S1, S3. R0 BUILT (§5.7), S2 BUILT (§5.8, default 1 GiB), S1a BUILT opt-in (§5.9, scratch spill), inputs released (§5.10); TOP-K state blocked (§5.12); next is tick 18's in-step peak on extended TPC-DS; S1b, S3 not built.** Follows
[design-flat-trace-state.md](design-flat-trace-state.md) §3.34. That arc made trace state
reference-free blocks: at the SF=3 W=12 checkpoint the heap is ~5.8 GB of bytes, with 1.01M
references. This arc asks how much of those bytes needs to be in memory at all.

## 1. Census (2026-11-03)

### 1.1 Instrument

- `DBSPNET_BLOCK_ACCESS=1` turns on read stamps (`BlockAccess`, `BlockStamp`). Every
  `TraceBlock` read (hashes, weights, cell reads and compares, value hashes) stamps the block
  with the current epoch and phase: drain, write, checkpoint or restore. A read made while a
  run merge is in progress records `Maintenance` instead. Each block also records the epoch it
  was built in. When the variable is unset, all of this is a static readonly flag the JIT folds
  away.
- `IVM_BLOCK_RESIDENCY=1` turns on the walker in `IvmMultiBatch` (`Scratch/BlockResidency.cs`).
  It reports after each batch's drain and after its checkpoint. It finds every
  `BlockedIndexedTrace` and `OrderedPartitionStore` reachable from an operator and classifies
  each block:
  - **persisted**: the block's run file was written by a committed checkpoint, so there is a
    durable copy.
  - **unpersisted**: no run file exists yet.
  - **chunk**: a large window partition's chunk.
  - **lazy_cold**: a restored block that has never been read.
- One walk takes 20–50 ms.
- Raw output is in that session's scratchpad (`run1/{warm,stop,resume}.txt`). The run script was
  `resid.sh`, with DOTNET_gcServer=1, `DBSPNET_STATE_LAYOUT=runs`, incremental output, and
  checkpoints after every batch.

### 1.2 Warm process (batches 1→3 in one process)

| after | block bytes resident | of which persisted | unpersisted | chunks | read this batch |
|---|---|---|---|---|---|
| batch 1 drain | 4,331 MB | 0 | 4,019 | 312 | 1,098 MB (drain) |
| batch 1 ckpt | 4,873 MB | **4,019 (82%)** | 543 | 312 | +485 write, **+2,024 ckpt** |
| batch 2 | 4,874 MB | 4,019 | 543 | 312 | **42.6 MB (0.9%)**, 1,003 of 83,900 blocks |
| batch 3 | 4,874 MB | 4,019 | 543 | 312 | **89.7 MB (1.8%)**, 1,873 of 84,033 blocks |

Blocks are ~84% of the ~5.8 GB heap measured at the checkpoint (§3.34 there). Breakdown by
operator kind after batch 3:

| kind | resident | persisted | batch-3 read |
|---|---|---|---|
| IncrementalInnerJoin | 2,524 MB | 100% | 5.8 MB |
| IncrementalAggregate | 691 MB | 100% | 8.3 MB |
| IntegratedView | 583 MB | 100% | 53.6 MB |
| WindowAggregate | 476 MB | 0 (282 record + 194 chunks) | 4.4 MB |
| WindowOffset | 363 MB | 0 (245 record + 118 chunks) | 2.7 MB |
| IncrementalLeftJoin | 158 MB | 100% | 13.8 MB |
| Distinct | 63 MB | 100% | 1.0 MB |
| PartitionedRank | 16 MB | 0 | 0 |

What the census shows:

1. **Steady-state batches read 1–2% of block bytes.** Everything else stays resident only
   because nothing drops it.
2. **82% of resident block bytes already have a durable copy** once the first checkpoint
   commits. That covers every join, aggregate, view and DISTINCT trace. Dropping those bytes
   costs no extra writes, only a re-read on a miss.
3. **Window state is the one big holder with no block-level durable copy** (839 MB). The
   small-partition record (`_cold`, a `BlockedIndexedTrace`) and the large-partition chunks are
   checkpointed through the window operator's own snapshot, not as run files.
4. **Batch 1's checkpoint reads 2.0 GB of blocks.** Batch 2's and 3's checkpoints read 0.6–0.8 MB.
   This is explained in §1.4. It is not a problem for a cache.

### 1.4 Who reads at batch 1's write and checkpoint (2026-11-03)

`DBSPNET_BLOCK_ACCESS_STACKS=6` records the caller of each block's first read in the write and
checkpoint phases, grouped by the innermost DbspNet frames (raw output: `run2/stacks.txt`).

**(a) Writing the runs.** About 3.97 GB, matching the 4.02 GB persisted afterwards:

| holder | read |
|---|---|
| joins | 2,487 MB |
| aggregates | 684 + 155 MB |
| views | 583 MB |
| DISTINCT | 63 MB |

- `BlockedTraceCheckpoint.WriteRunAsync` reads `block.Hashes` to build each run's index. The
  bytes are resident because they are unpersisted, and the checkpoint has to read them to
  persist them. No cache problem.
- The §1.2 per-kind figure was smaller for joins (295 MB) because most join blocks belong to
  **giant hashes that span blocks in memory**. The writer `Concat`s each span into one temporary
  block raw, so the read lands on that temporary block, not on the trace's blocks.
- Two consequences:
  - The first checkpoint copies ~2.5 GB of join bytes into temporary large-object-heap blocks.
    These are 7,229 written blocks averaging 344 KB, against 43,221 in memory.
  - On disk, a join run's block is often far larger than its in-memory blocks. Increment 1's
    fault-in unit is the file block, so see §3.3.

**(b) Window state snapshotted whole: 854 MB.** These are `PartitionedWindowAggregateOp`,
`PartitionedOffsetOp` and `PartitionedRankOp` `.SnapshotNow`. Each one materialises its record
(`MaterializeUncached`) and its chunks into a Z-set, then the codec re-encodes it. This is
increment 2's target. Later checkpoints write only changes, which is why batches 2 and 3 read
under 1 MB.

**(c) Output write: 485 MB in the write phase.** `ParallelProgramOutput.FormView` streams the
whole view for batch 1's full write. The resumed batch 2's 474 MB is the same path, rebuilding
after a restart.

**Batch 1 conclusion.** Batch 1's peak is the 4.3 GB of blocks built during the drain, and none of
it is persisted until the checkpoint. The checkpoint's reads are of bytes that are resident
anyway. Bounding batch 1 therefore needs spilling (runs written mid-drain, Feldera's
moderate-pressure mode), not a fix to the checkpoint. **Deferred**, as agreed. Increment 1 bounds
the state from the first checkpoint on.

### 1.3 Fresh process (restore at batch 1, then batches 2–3)

| after | resident | never read (on disk only) | read this batch |
|---|---|---|---|
| restore (152 ms) | 0 MB | 3,858 MB | 0 |
| batch 2 drain | 230 MB | 3,632 | 229 (drain) |
| batch 2 (after write+ckpt) | 704 MB | 3,159 | +474 (output write) |
| batch 3 | 943 MB | 2,923 | 372 (drain) |

**The lazy-restore machinery already behaves like a buffer cache with no eviction.** A
restored process runs batches 2–3 correctly with under 1 GB of block bytes resident, against
4.9 GB warm.

A resumed batch 3 reads 4× what a warm one does (372 vs 90 MB). The likely cause is
ColdPromotion: a delta of at least 1/64 of the cold rows triggers one whole-pass read. The
resumed batch 2's 474 MB output-write read is the output connector rebuilding its index after
a restart.

## 2. What Feldera does

Paths are under `../feldera/crates/`.

- **The buffer cache holds decoded blocks.** Data blocks, index blocks and file trailers are
  keyed by `(file_id, offset)` (`dbsp/src/storage/buffer_cache/cache.rs:40-55`). Entries are
  weighted by their size in bytes.
- **Eviction is S3-FIFO by default**, with LRU as an option (`dev_tweaks.buffer_cache_strategy`).
  One cache is shared by each worker's foreground and background threads.
- **The default capacity is 256 MiB per thread**, so 512 MiB per worker. `StorageOptions.cache_mib`
  overrides it (`dbsp/src/circuit/runtime.rs:451-462`).
- **The writer inserts the blocks it writes into the cache.**
- **Index blocks are evictable too. Per-batch filters stay resident:** a key-range filter plus a
  Bloom filter or roaring bitmap. Probes are filtered through them before any block fetch.
- **Spilling is driven by memory pressure** (RSS / `max_rss`: 0.85, 0.90, 0.95):
  - At low pressure, only merge outputs whose inputs total at least `min_storage_bytes`
    (10 MiB) go to storage.
  - At moderate pressure, every merge output spills.
  - At high pressure, inserts spill too.
  - Fallback batches are `Vec` or `File`, and a builder can switch from one to the other partway
    through (`trace/ord/fallback/utils.rs:41-139`).
- **Merges stream through the cache with readahead** (`storage/file/reader/bulk_rows.rs`) and
  run in fuel-bounded steps off the step thread.

How this differs from us: Feldera spills between checkpoints by writing new files. We already
have durable run files for 82% of the bytes, written by the checkpoint anyway.

## 3. Proposed design

### 3.1 Increment 1: evict persisted run blocks (no new writes)

- **Rebind after a checkpoint.** When a checkpoint commits (`session.OnCommit` already sets
  `Run.Persisted`), rebind each written run's in-memory blocks to their file blocks.
  - Restore already does this with the file's block index: `LazyTraceBlock` over
    `(store, path, RunBlock)`.
  - The rebound block keeps its current bytes as its loaded body, so nothing is re-read.
  - A giant hash that spans several blocks in memory is one block on disk. The rebind therefore
    replaces the whole run's block array from the run file's index, as `AdoptRun` does. It must
    not map block to block.
- **A loaded body becomes droppable.** `LazyTraceBlock._loaded` gets a byte-budgeted cache.
  - Proposed policy: per worker, a CLOCK or S3-FIFO cache over loaded bodies, with the budget in
    bytes. `DBSPNET_BLOCK_CACHE_MIB` sets it; unset means unbounded, which is today's behaviour.
  - Eviction just clears `_loaded`. The file stays pinned by `RunPins` while the run is alive.
- **What stays resident per block:** first and last hash, count, file offset and length. That
  is the run's `_first`/`_last` arrays, which already exist. Feldera's Bloom filter is a possible
  later lever if misses on absent keys show up. Joins and aggregates probe by hash range, and a
  range hit already means a block read.
- **Expected effect** at a budget of about 2× the working set (~200 MB, set by the measurement):
  - Block residency: 4.9 GB → ~1.1 GB, which is window state (839 MB, until increment 2) plus the
    cache.
  - Step: unchanged on hits. A miss costs a synchronous file read, which restore already pays
    today (resumed batch 2: 478 ms drain for 230 MB faulted).
  - This is the same code path a resumed process runs in already, so correctness risk is low.
    `RunPins` and run lifetimes are already exercised.

### 3.2 Increment 2: window state as run files

Give the window record (`OrderedPartitionStore._cold`) and the chunks a run-file checkpoint, so
they become persisted and evictable like increment 1. The record is already a
`BlockedIndexedTrace`, so it can reuse `BlockedTraceCheckpoint`. The chunks would need a run per
store, keyed by partition hash. Estimated gain: 0.84 GB.

### 3.3 Things the cache must survive

- **Scans: the full view write (`FormView`), the window snapshot, and verify.** These should read
  through the cache without promoting what they read into it.
- **Giant file blocks.** Restore already faults in file blocks whole. A join's giant hash is one
  file block, averaging 344 KB, with some much larger. An evicted giant block faults back as a
  large-object-heap allocation. Increment 1 accepts this as restore does today, and charges the
  cache the block's real size. If it shows up in GC pauses, a later run-file version can let a
  hash span file blocks, as memory already does.
- **Merges.** A merge reads both input runs. Its inputs should be read as a scan that does not
  pollute the cache. Its output is unpersisted and stays resident until the next checkpoint.
  With geometric merging, the base run is rewritten rarely. Measure how often it happens in
  batches 2–3.
- **Between checkpoints, memory is not bounded.** Unpersisted runs (new deltas, merge outputs)
  grow until the next checkpoint persists them. With the default 60 s snapshot interval, that is
  the bound. Spilling unpersisted runs early, as Feldera does under pressure, is a later
  increment that would write files outside checkpoints.
- **Concurrency.** Workers own their traces. Eviction runs on the owning worker's thread, at tick
  boundaries or when the budget is crossed, so a block is never dropped mid-probe. The only
  shared mutation is `_loaded`, which already tolerates racing loads.

### 3.5 Increment 1 built and measured (2026-11-03)

**What was built.**
- **Rebind on commit.** Each run a checkpoint wrote is swapped (`BlockedIndexedTrace.Rebind`)
  for one whose blocks are `LazyTraceBlock`s over the run file. A block that is byte for byte a
  file block keeps its body. The run file is pinned (`RunPins`).
- **`BlockCache`.** A single process-wide cache with a byte budget (`DBSPNET_BLOCK_CACHE_MIB`;
  unset means off) and CLOCK eviction. A merge's reads are admitted unreferenced.
- **`ITraceBlock.Body`.** Probes, scans and merge cursors hold a block's body while they read
  it, so an eviction can't force one file read per entry.

**Two findings fixed along the way.**
1. **Re-read blocks went through `ArrayPool.Shared`, and the pool kept them.** Live heap grew
   about 200 MB per batch under a budget, outside any operator: the pool held a large buffer per
   size per core. Lazy blocks now read straight into their own array
   (`LocalRandomAccessFile.ReadExactly`), with no pool and no copy. This fixes today's lazy
   restore too.
2. **Giant hashes shared blocks with their neighbours.** Blocks are cut at the byte budget
   regardless of hash. A giant hash's first and last blocks therefore held neighbours, and on
   disk the whole span became one multi-MB block. A probe for a neighbour faulted in the giant:
   joins read 59 MB per batch instead of 5.8.
   - First fix: re-encode the edges at write time. That cost +470 ms (+17.5%) on batch 1's
     checkpoint.
   - Final fix: the block builder cuts the neighbours off. When the byte cut falls inside a hash,
     the entries before it are flushed as their own block, and a span's last block closes when
     the hash changes. Spans are pure in memory, and the writer only concatenates.
     `BlockedTraceCheckpoint.Pieces` still slices runs from older layouts.
   - Tests: the bounded-cache test (64-entry blocks) checks purity in memory and in the file.
     Each check was verified by its mutant.

**Memory, SF=3 W=12.** Live bytes after a full compacting GC, after each batch's checkpoint:

| | unbounded | 512 MiB | 128 MiB |
|---|---|---|---|
| after batch 1, warm | 5,775 MB | 2,277 | 1,889 |
| after batch 3, warm | 5,778 | 2,274 (flat) | 1,886 (flat) |
| after batch 3, restarted process | 2,024 | 1,236 | 846 |

What remains at 128 MiB (1.89 GB) is window state with no run file (0.84 GB, increment 2), the
cache, and managed state.

**Time, 5 runs per arm, rotated** (run8). Medians against main (60aa369), with views identical in
all 15 runs:

| | main | cache off | 512 MiB |
|---|---|---|---|
| b1 drain | 17,023 ms | +3.1% (ranges overlap) | +6.3% (ranges overlap) |
| b1 checkpoint | 2,580 ms | +6.6% (ranges overlap) | +6.8% |
| b1 output | 2,294 ms | −5% | −8% |
| b2 drain | 93 ms | +5% | **+13% (+12 ms)** |
| b3 drain | 113 ms | −2% | **+21% (+24 ms)** |
| b2/b3 checkpoint | 212/258 ms | level | level |

In the earlier run6 (128 MiB), the restarted process's batch 2 was level and its batch 3 was
+26 ms.

**The remaining cost is misses after eviction.**
- Rebind admits ~4 GB unreferenced, and the hand keeps whatever it reaches last. Batches 2 and 3
  then fault in their working set (~40–90 MB).
- A fault costs a read (page cache), the `Adopt` copy, and, for traces compared by value
  (aggregates, views, DISTINCT), recomputing the block's value hashes by decoding every value.
  Value hashes are not stored in the run file.
- None of this is apportioned yet. Measure it before choosing a lever:
  - store value hashes in the block (run file v4),
  - keep value hashes resident,
  - prefer recently read blocks at rebind,
  - read ahead.

### 3.6 What a miss costs, and the fixes (2026-11-03)

**Profile.** `DBSPNET_BLOCK_CACHE_PROFILE=1` prints a `FAULTS` line per batch phase. With
`DBSPNET_BLOCK_ACCESS=1 DBSPNET_BLOCK_ACCESS_STACKS=-1` it also records the caller of each
fault.

**Batch 2 at 512 MiB, summed over the 12 workers:** 7,450 faults, 426 MB.

| part | time |
|---|---|
| file open | 319–855 ms (a handle opened per fault) |
| read | 39 ms (page cache) |
| adopt | 290 ms, of which 278 was the Arrow reader parsing the schema and building arrays, and 12 the extra copy |
| value-hash recompute | 0 (never needed) |
| merges | 13 faults |

**Where the faults come from.** About 6,500 of batch 2's faults are a full view scan:
`ParallelProgramOutput.FormView`, reached through `ViewRowCounts` (the server's `/wait` row
count), right after the rebind. That is outside `drain_ms`. The drain's own faults are about 65 MB:
the output view's `WeightOf` on the driver thread, left joins, aggregates and joins.

**Tried and reverted: admitting scans cold.** Batch 3's faults went up 615 → 823, because the
scanned view blocks serve the output view's `WeightOf` probes. A scan here is not junk.

**Fixes.**
1. **The block header read directly** (`TraceBlock.TryParseHeader`). The record-batch flatbuffer
   gives the field nodes (null counts) and buffer offsets. A VARCHAR column has 3 buffers, every
   other kind 2. Anything unusual (compression, another header type) falls back to the Arrow
   reader, and `DBSPNET_BLOCK_PARSE=arrow` forces that reader. `TraceBlockTests` holds the two
   equal over 40 random schemas and both encoders; the test is mutation-checked.
2. **Kept-open read handles** (`LocalReadHandles`). An LRU of 512 (`DBSPNET_READ_HANDLES`), with
   leases so an evicted handle closes only after its read. Every create, rename, write and delete
   through `LocalTableFileSystem` invalidates its path, which the test's mutant confirms. If
   descriptors run out ("too many open files"), the idle handles close and the open is retried (a
   missing file or directory fails at once, 2026-12-22).
   Since 2026-12-20 a handle shares its file for writing and deletion, so on Windows it no longer
   stops a file or its directory from being deleted or synced; a directory's handles can be dropped
   before it is removed, and invalidation ignores case (persistence.md, "Open read handles").

**After:** batch 2's faults cost open 41 + read 38 + adopt 19 ms summed (13 µs per fault, from
~84).

**The default path.** The span alignment of §3.5 makes ~10% more blocks (92,254 vs 83,675), and
cost the first checkpoint +8.7%. Slicing at write time instead cost +35%. Both pay only when
blocks can be evicted. `BlockAccess.AlignSpans` therefore follows the cache: on with
`DBSPNET_BLOCK_CACHE_MIB`, overridden by `DBSPNET_SPAN_ALIGN=on|off`. Without the cache, the writer
concatenates spans whole, as before.

**Final A/B** (run13, 5 runs per arm, rotated, views identical in all 15 runs). Medians against
main:

| | main | cache off | 512 MiB |
|---|---|---|---|
| b1 drain | 17,108 ms | +0.8% | +3.8% (ranges overlap) |
| b1 checkpoint | 2,647 ms | −4.6% | +4.3% (ranges overlap) |
| b1 output | 2,389 ms | +0.5% | −13% |
| b2 drain | 112 ms | −5% | −10% |
| b3 drain | 117 ms | +2.6% | **+7.7% (+9 ms)** |
| b2/b3 checkpoint | 208/255 ms | level | +5% / +2% |

The cache-off default is level with main. With the cache on, the remaining cost is batch 3's ~600
genuine misses. Some of them are serial, on the driver thread's output-view probes.

### 3.7 Increment 2: window state backed by files (2026-11-03)

Window state was the one large holder with no run file (§1.2): the small-partition record and the
large partitions' chunks, 839 MB. Each window operator's snapshot is its input rows as a Z-set
change chain, which restore reads. The store's blocks are a second, in-memory copy that nothing
on disk mirrors.

**Design.** With an evicting cache only (`BlockAccess.Evicting`, which follows the budget), each
checkpoint also writes **backing files** that only the cache reads back. Restore ignores them;
it keeps reading `trace.arrows`.
- **The record** (`record.backing`). The store's `BlockedIndexedTrace` is written through the
  ordinary blocked-run path (`IBlockedTraceCodec.SaveBackingAsync`). It is incremental: unchanged
  runs are named again. On commit it rebinds exactly like a join trace.
- **The chunks** (`runs/<snapshot>/<op>/chunks.backing`). The chunks not yet backed go into one
  block file per checkpoint (`SaveBackingBlocksAsync`). The file index lists each block under its
  ordinal, since chunks have no key hash and nothing looks them up by hash. On commit each chunk's
  block becomes a `LazyTraceBlock` that keeps its body, pinned per block (`RunPins`). The file
  isn't in the run index, so the pin is what keeps it from the sweep. A test mutant without the
  pin fails with `FileNotFoundException` after the sweep.
- **Chunk reads** take `Block.Body` once per chunk.
- **Re-shard** ignores `*.backing` files: they are never state, and the next checkpoint writes
  them again.
- The tests that set the process-wide budget now run in a collection with parallelism disabled.
  Flipping the budget beside another test made `IncrementalCheckpointTests` flaky.

**Tests.** `WindowBackingTests` runs SUM OVER, LAG and RANK by partition, with both small and large
partitions, at budgets of 1 byte and 4 KiB, checkpointing every 3 ticks with retain 1 and the
sweep awaited. It checks that the record runs and the chunks are file-backed after every
checkpoint, that outputs equal an uncheckpointed twin every tick, and that the checkpoint
restores exactly. Mutants (no backing, no chunk rebind, no pin) all fail it.

**Memory, SF=3 W=12.** Live heap after a full GC, after each batch's checkpoint, flat over batches
1–3. Views identical in every run.

| budget | inc 1 | + record | + chunks |
|---|---|---|---|
| 512 MiB | 2.27 GB | – | **1.42 GB** |
| 128 MiB | 1.89 GB | 1.34 GB | **1.04 GB** |

At 128 MiB the resident block bytes equal the budget (118 MB), and every block is persisted. The
remaining ~0.9 GB is managed state outside blocks. A restarted process is unchanged (0.85 GB at
128 MiB), because its window state is faulted from the restore chain, not rebuilt.

**Time.**

Run16, 5 runs per arm, medians against main:

| | main | 512 MiB |
|---|---|---|
| b1 checkpoint | 2,499 ms | +13.4% (it now also writes ~0.8 GB of window backing) |
| b1 drain | 16,450 ms | +2.6% |
| b2 drain | 91 ms | +8% (overlapping) |
| b3 drain | 116 ms | +15% (+17 ms; window misses add to the join and view misses) |

Run17, cache off against main, 6 runs per arm:

| | main | cache off |
|---|---|---|
| b1 checkpoint | 2,699 ms | −0.1% |
| b1 drain | 17,564 ms | +3.8% (ranges overlap: 16.6–18.6 vs 16.9–18.8 s) |
| b2/b3 drain | 98/119 ms | +5% / −7% |

The cache-off path is level.

### 3.8 What a 128 MiB budget leaves in memory (2026-11-03)

Object census (`IVM_STATE_CENSUS=1` with `IVM_LIVE_EACH_BATCH=1`), warm, after batch 3's checkpoint
at 128 MiB. Live heap is 846 MB, flat over batches 1–3; the census reaches 794 MB of it.

| holder | bytes | what it is |
|---|---|---|
| runner `_outputs` | **546 MB** | the incremental Delta connector's `OutputRowIndex` (§3.9–§3.10 of the flat-trace doc): a `BlockedIndexedTrace` of view rows → file positions |
| views' `_runs` | 95 MB | view blocks resident in the cache (within the budget), serving the output view's `WeightOf` probes |
| window `_large` | 34 MB | chunk order values (`long[]`, 8 B per row) and partials, resident by design |
| codecs, schemas, other per-op metadata | ~60 MB | thousands of small objects over ops × 12 workers |
| joins, aggregates, DISTINCT, rank | ~30 MB | run headers, caches |

**The output row index is two-thirds of what is left.** It has no file behind it, so the cache
cannot drop it. A restart rebuilds it, which is the 474 MB read in a resumed batch 2's output
write (§1.3). Feldera keeps no such index: its output is append-only, with no deletion vectors.

The options:
- **(a)** A backing file written at each checkpoint, as §3.7 does for window state. This makes
  it evictable without changing any semantics.
- **(b)** Persisting it as state. It would then also save the rebuild after a restart, but it
  must stay aligned with the Delta table's contents at the checkpoint.
- **(c)** An append-only output mode, as Feldera has. That is a connector-semantics change.

**RSS is not the live heap.** RSS stays at 7–8.7 GB at a 128 MiB budget against ~1 GB live.
Server GC keeps the heap it committed, and batch 1's peak sets it (§1.4: batch 1 is not bounded).
Bounding the process needs that peak bounded (spilling) and the GC told
(`GCHeapHardLimit`/`GCConserveMemory`). Neither is measured yet.

### 3.9 The output row index, spilled (2026-11-03)

Option (a) of §3.8. The incremental Delta connector's `OutputRowIndex` is part of no checkpoint,
so it gets its own **spill** (`BlockSpill`).
- **Where:** a private scratch directory, `DBSPNET_BLOCK_SPILL_DIR` (default the temp directory),
  one subdirectory per index, removed at process exit.
- **When:** after each batch's `Commit`, synchronously, every run without a file is written
  there (`BlockedTraceCheckpoint.SpillRun`) and rebound at once. The files are a cache, not
  state, so there is no commit point to wait for.
- **Cleanup:** files whose runs merges have retired are deleted, and `Clear` deletes them all.
- **Gating:** only with an evicting cache. With the cache off, no spill is created.

**Tests.** `OutputRowIndexSpillTests` runs the model test at a 1-byte budget, with every block
evicted, and checks that runs are file-backed with one file per live run. A mutant that never
deletes stale files fails it.

**Memory, 128 MiB**, views identical:

| | before | with spill |
|---|---|---|
| warm, after batches 1–3 (flat) | 1.04 GB | **0.51 GB** |
| restarted process | 0.85 GB | **0.33 GB** |

From the start of the arc, a 128 MiB budget takes the warm live heap 5.78 GB → 0.51 GB.

**Time.**

Run20, 5 runs per arm, medians against main:

| | main | 512 MiB |
|---|---|---|
| b1 output | 1,946 ms | **+36% (≈+700 ms)**: the index's ~0.5 GB written synchronously in the output phase |
| b1 checkpoint | 2,552 ms | +4% |
| b2 drain | 93 ms | +12% (+11 ms) |
| b3 drain | 118 ms | +5% |
| b3 checkpoint | 247 ms | +13% (overlapping) |

Run21, cache off against main, 6 runs per arm (run20's cache-off +22% on b1 output was drift; it
did not reproduce):

| | main | cache off |
|---|---|---|
| b1 output | 2,126 ms | +3% (overlapping) |
| b1 checkpoint | 2,666 ms | −4% |
| drains | | within noise |

**Not built:** moving the spill write off the output path, into the background, rebinding at the
next commit. §3.24 of the flat-trace doc found that a background write between batches only
moves the cost when there is no idle time, and ivm-bench has none.

### 3.4 Gates

These are the usual ones:
- ivm-bench SF=3 W=12, 5 runs per arm, budgets unbounded / 512 MiB / 128 MiB.
- Batch-1 drain within +3%.
- Batches 2 and 3, restart, and checkpoint times.
- Views byte-identical.
- Peak RSS and the census.
- Nexmark W=14: no regression with no budget.

## 3a. Batch 1: where its peak is (2026-11-03)

**Instrument.** `IVM_TICK_LIVE=1` (census only) samples after every batch-1 tick, through
`ProgramRunner.AfterTick`. It forces a full compacting GC, then reports the heap before, the live
bytes after, block bytes, unfrozen managed entries and window write-back rows.
`IVM_TICK_CENSUS=<tick>` adds an object census at that tick. `IVM_TICK_DROPSTREAMS=<tick>` clears
every operator stream's current value there and measures live again (an experiment, not a fix).

**Batch 1 is one huge tick, not a climb.** Ticks 0–17 stay at 1.2–5.2 GB live. Tick 18
(`trade_type`: a 4.8 s step, 18.6 GB allocated in that tick alone) peaks at **14.1 GB live and
16.6 GB RSS**. Tick 19 (`audit`, small) falls back to 7.1 GB, of which 4.3 GB is blocks. RSS then
stays at the high-water mark: server GC keeps what it committed.

**What is live after tick 18** (14.1 GB):

| part | bytes | lever |
|---|---|---|
| the tick's deltas, still referenced by operator streams (`Stream.Current` until the next tick overwrites it) | **6.3 GB** (clearing every stream value: 14.06 → 7.73 GB) | release a value once its consumers have read it. Not spilling. |
| block state | 3.8 GB | spill runs mid-batch (Feldera's moderate-pressure mode) |
| window write-back caches and chunks | ~2.4 GB (2.65 GB, 47M objects, at the drain's end) | flush by a byte cap as well as at checkpoint |
| aggregate state caches, unfrozen levels, other | ~1.5 GB | — |

**A false start: the exchange mailbox.** The tick-18 object census put 4.2 GB in the exchange
coordinators' mailboxes. Buckets stayed in the W×W grid until the next tick overwrote them.
Readers now `Take` their cell, clearing it as they gather. That is correct, and the suite passes,
but live did not move (14.32 → 14.06 GB). The same rows stay reachable through the operators'
output streams, which the census charges elsewhere or not at all. Clearing a pooled-array
suspect (freeze's `ArrayPool` scratch arrays) did not move it either.

**Order proposed.**
1. **Release consumed stream values.** It targets 6.3 GB, and helps every batch's transient
   peak, not only batch 1's. Two cuts:
   - (a) clear every stream at the end of each tick, after the runner has read the outputs. This
     is simple, and bounds what one tick keeps into the next.
   - (b) release each value after its last consumer within the tick. This also lowers the in-tick
     peak. It needs consumer counts and care with the output handles and exchanges that read
     streams after `Step`.
   - Check how Feldera's scheduler drops consumed values before choosing.
2. **Window write-back caches:** flush to the record once they pass a byte budget.
3. **Spill block runs mid-batch.** Write runs to the spill directory during the drain and rebind
   them (§3.9's mechanism). A checkpoint can then link or copy them instead of re-encoding. This
   is the Feldera-style lever, and it is the last 3.8 GB.

Process RSS also needs the GC told: `GCHeapHardLimit` or `GCConserveMemory`, once the peak is
bounded.

## 3b. Releasing consumed stream values (2026-11-03)

**Feldera** (`crates/dbsp/src/circuit/circuit_builder.rs`, `StreamValue`) counts each stream's
consumers when the circuit is built. Every consumer gives back a token after its evaluation, and
the last consumer takes or drops the value, so a delta lives only until its last reader has run.

**Ours** (`StreamRelease`; opt-in when built, on by default since §3e, `DBSPNET_STREAM_RELEASE=0` turns it off). Operators declare no inputs, so:
- **Readers:** a conservative reflection scan of each operator's fields, through wrappers,
  closures and small arrays, but never into another operator or a collection's contents. A
  superset of readers only releases later.
- **Producers:** observed on the first tick (`Stream.SetCurrent` records the stepping operator).
- **Plan:** built after the first tick. After operator *i* steps, the values of the streams whose
  last reader is *i* are set to null, so a missed reader fails loudly.
- **Only forward edges are released** (producer before every reader). Not released: feedback
  through delays, input-handle streams (written outside the step), streams no other operator
  reads, and **pinned** streams. Output handles pin their stream, and an integrated view's handle
  pins the integrate operator's input, because `LastDelta` reads it after the step. That last one
  was the only post-step reader the suite found: 14 failures, all with a loud
  `NullReferenceException`.
- Introspection's `LastOutputRows` reads are null-safe.

**Tests.** The full suite passes with release on (3,279).

**ivm-bench SF=3 W=12, batch 1.** Live after each tick, from the `IVM_TICK_LIVE` census runs:

| tick | off | release on |
|---|---|---|
| 1 | 4.33 GB | 1.56 GB |
| 14 | 5.18 GB | 2.80 GB |
| **18 (the peak)** | **14.06 GB** | **8.47 GB** |
| 19 | 7.04 GB | 7.06 GB |

**A/B**, 5 runs per arm, views identical in all of them.

Default GC (run24):
- b1 drain −13%, GC pause −25%, checkpoint −9%; batches 2 and 3 level.
- b1 output +28%, bimodal: over run23 and run24, 6 of 10 release runs sit at ~2.9 s against 1 of
  10 without.

With `DOTNET_gcConcurrent=0` (run25):
- b1 output −1%: the bimodality is background-GC timing, as in §3.31 of the flat-trace doc.
- b1 drain −2%, GC pause −18%.

**Peak RSS** (a testhost `ps` sampler, run25): 19.2 → 17.3 GB, only −10%. RSS is driven by
garbage, not live data. Tick 18 allocates 18.6 GB, and server GC's per-heap gen0 budgets let it
pile up between collections. Bounding the process needs the GC told: `GCHeapHardLimit`,
`GCConserveMemory`, or a DATAS/heap-count setting. With live data at the peak now 8.5 GB, that
is the next experiment.

## 3c. Telling the GC: limits on peak RSS (2026-11-03)

All arms below have stream release on, `DOTNET_gcServer=1` and `DOTNET_gcConcurrent=0`, 3 runs
each, with peak RSS from the testhost `ps` sampler. Views are identical in every completed run
(run26, run27).

| arm | peak RSS | b1 drain | b1 GC pause | b1 checkpoint | outcome |
|---|---|---|---|---|---|
| default | 16.8–18.0 GB | 15.0–16.2 s | 4.6–5.1 s | 2.2–2.8 s | |
| `GCConserveMemory=7` | **14.7–15.8 GB** | 15.3–16.0 s | 4.6–5.3 s | 2.2–2.9 s | level on time |
| `GCgen0size=64 MB` | 17.1–17.8 GB | level | level | level | no effect |
| `GCDynamicAdaptationMode=0` (DATAS off) | 17.7–18.4 GB | level | −6% | −8% | slightly more RSS |
| `GCHeapHardLimit=12 GiB` | 12.9 GB | 15.6 s | 7.3 s | 4.2 s | **OOM in 5 of 6 runs** |
| `GCHeapHardLimit=10 GiB` | 10.8 GB | — | — | — | **OOM in 3 of 3** |

**The drain fits.** Under either hard limit batch 1's drain completes; every OOM is in batch
1's *checkpoint*, in `BlockWriter.Concat`. Without the block cache, a hash spanning blocks is
written as one file block, concatenated in memory first (§3.6). On ivm-bench that is 2,497
concatenations per checkpoint, **2.7 GB in total**, the largest 175 MB (930k entries over 2,914
blocks, a join trace). All of it is transient: the giant's body is not kept.

**A copy removed.** The writer copied every block's message (`ReadOnlyMemory.ToArray()`) before
writing it: the whole state, once more, at every checkpoint. `AppendRawAsync` now takes the
memory. Checkpoint −7% (2.55 → 2.38 s, within noise); peak RSS unchanged, since the peak is the
drain. It moved the 12 GiB arm from 0 of 3 completions to 1 of 3.

**Reading.** Conserve-memory buys ~2.3 GB (−13%) for free. A hard limit is the real bound, and
the obstacle to it is now the checkpoint's giant concatenations, not batch 1's data. Writing a
giant straight to the file from its parts removes the 2.7 GB: §3d.

## 3d. Giant groups streamed to the file (2026-11-03)

A hash spanning blocks is one file block (§3.2). It was built in memory by `BlockWriter.Concat`
and then written: 2.7 GB of transient copies per batch-1 checkpoint on ivm-bench (§3c), and the
cause of every OOM under a hard heap limit. Now `BlockWriter.ConcatToAsync` writes the same message
(header from the layout `Concat` computes, which is now shared) straight to the run file:
- fixed widths and string heaps from the parts' own bytes;
- validity and BOOLEAN bitmaps, and rebased string offsets, through one scratch buffer of at most
  `max(n/8, 4 × largest part)` bytes.

`RunStreamWriter.AppendConcatAsync` takes the parts; `Pieces` (with the cache) and the whole-span
path (without it) hand giants over as parts. Their bodies were never kept, so nothing else changes.
A test checks the streamed bytes equal `Concat`'s for every cell kind with nulls, over 1–4 parts.
Mutating the offset rebase, the validity rule or the padding fails it.

**A/B** (run28; 3 runs per arm; release on, `gcServer=1`, `gcConcurrent=0`; views identical in all
completed runs):

| arm | peak RSS | b1 drain | b1 output | b1 GC pause | b1 checkpoint | outcome |
|---|---|---|---|---|---|---|
| previous (5e9970a) | 17.4–18.7 GB (avg 18.0) | 15.4 s | 2.29 s | 4.76 s | 2.33 s | |
| streamed | 15.7–16.7 GB (avg 16.1) | 15.2 s | 2.35 s | 4.67 s | 2.26 s | **−10% RSS, level time** |
| streamed + `GCConserveMemory=7` | 14.9–15.5 GB | 15.5 s | 2.21 s | 5.10 s | 2.42 s | |
| streamed + `GCHeapHardLimit=12 GiB` | **12.9 GB** | 15.4 s | 3.13 s | 6.30 s | 2.75 s | **3 of 3 complete** (was 1 of 3) |
| streamed + `GCHeapHardLimit=10 GiB` | 10.8 GB | — | — | — | — | OOM 3 of 3 |

So the peak RSS that §3b and §3c measured was partly the checkpoint's concatenations, not only the
drain's garbage. A 12 GiB limit now holds: drain level, GC pause +32%, output +37%, checkpoint
+18%. At 10 GiB the failures are spread out (the output's Arrow build, a window store materialised
as a Z-set for its checkpoint, a run file's Z-set write): the live floor after the drain is near.

## 3e. Defaults: stream release on; GC settings are the host's (2026-11-03)

**Stream release is on by default** (`DBSPNET_STREAM_RELEASE=0` turns it off). Before that, the
reader scan had to be made safe for operators it did not write:
- The §3b scan stopped at depth 8, at collections other than small lists, and at System types. A
  reader behind any of those would see its input released early. A first fix marked such an
  operator *opaque* (read every stream), but 386 operators per worker on ivm-bench came out opaque
  (deep SQL plan objects past depth 8) and peak RSS went back to 21–22 GB.
- **Now the scan walks the real object graph**, bounded by a visited set, and enters only objects
  whose type can hold a stream. Types that cannot (cached per type): primitives, strings, Z-set
  rows (`DbspNet.Core.Collections`), non-generic System types, System generics whose arguments
  cannot, and types from assemblies that do not reference DbspNet.Core (Arrow), except through
  their type arguments. Object, interfaces, unsealed classes and delegates may hold anything.
- Collections are walked element by element. A lazy sequence is not enumerated: its fields are
  walked, since what it yields comes from them. It stops at root operators and the circuit.
- **Opaque** is left for a collection of more than 65,536 elements or nesting past depth 200. It
  extends every later stream's life to that operator and keeps any stream produced after it.
- On ivm-bench: 0 opaque operators, 549 streams released per worker, plan built once in ~214 ms.
- Tests: release after the last reader, and readers through a dictionary, a lazy sequence and a
  70,000-element list (opaque). Removing the opaque rule or the release fails them. Suite: 3,283.

**A/B** (run30; 3 runs per arm; `gcServer=1`, `gcConcurrent=0`; §3d's streaming in all arms; views
identical in all runs):

| arm | peak RSS | b1 drain | b1 GC pause | b1 output | b1 checkpoint |
|---|---|---|---|---|---|
| release off | 19.5 GB | 16.4 s | 5.8 s | 2.32 s | 2.16 s |
| §3b scan (opt-in) | 18.0 GB | 15.9 s | 4.9 s | 2.37 s | 2.43 s |
| **default (new scan)** | **17.1 GB** | **15.2 s** | **4.8 s** | 2.35 s | 2.50 s |

Default against off: peak RSS −12%, drain −7%, GC pause −18%; batches 2–3 level.

**GC settings cannot be library defaults.** The runtime reads them once at process start, from the
host's `runtimeconfig.json` (`System.GC.ConserveMemory`, `System.GC.HeapHardLimit`) or `DOTNET_`
variables. Recommended for a host bounding memory:
- `GCConserveMemory=7`: about −1 GB peak RSS at level time (§3c, §3d).
- `GCHeapHardLimit` at 12 GiB holds on ivm-bench SF=3 W=12 (§3d), at the cost of GC pause +32% and
  output +37%. The floor is set by the places that build a whole result before writing it (§3d).

## 3f. Output and checkpoint: garbage, not transients (2026-11-03)

§3d's OOMs at 10 GiB (the output's Arrow build, a window store materialised for its checkpoint, a
Z-set run write) looked like three large transients. Measured, batch 1 (`IVM_PHASE_LIVE=1`: full
GC at each phase boundary; `IVM_ALLOC_TYPES=1`: allocation by type per phase; release on, no cache):

| boundary | live | allocated in the phase |
|---|---|---|
| end of drain | 7.06 GB (peak in tick 18: 8.5) | 54.8 GB |
| end of output | 7.60 GB | **4.7 GB** for 3.6M rows, 175 MB of Parquet |
| end of checkpoint | 5.78 GB | **8.3 GB** |

None of the three sites is a big transient by itself. The output and checkpoint phases churn
13 GB of garbage, and under a hard limit that is where the GC time goes (§3d: output +37%,
checkpoint +18%). By type:
- **Output (4.7 GB).** `byte[]` 1.5 GB (Arrow buffers, Parquet), `string` 0.9 GB, then rows:
  `object[]`, `Utf8String`, `StructuralRow`, boxed `double`/`long`/`Timestamp` (~1.3 GB) from
  decoding the blocked view into rows to build Arrow. The `string`s are engineered-wood's Delta stats
  (`StatsCollector.CollectStringMinMax`): every VARCHAR cell becomes a .NET string to find the
  column's min and max. Comparing UTF-8 bytes (code-point order, which the code already specifies)
  and decoding only the final bounds would remove them (filed as engineered-wood#661).
- **Checkpoint (8.3 GB).** `byte[]` 2.8 GB, then rows again: `object[]` 1.1 GB, `Utf8String` 0.8,
  boxed `double` 0.6, `StructuralRow` 0.4, `(row, row, long)[]` 0.2. That is state decoded into
  rows and re-encoded (window stores via `SnapshotNow` → Z-set → run file; managed levels frozen
  to blocks).

So the lever is not streaming but **not decoding**: block → Arrow for the output, and window chunks
written as blocks for the checkpoint. Both cut time as well as memory.

## 3g. Window stores checkpoint as their own files (2026-11-03)

§3f's per-operator profile (`IVM_CHECKPOINT_PROFILE=alloc`, one worker, exact): the window
operators were 6.6 of the batch-1 checkpoint's 6.9 GB allocated and 5.0 of its 6.3 s (aggregates
3.7 GB, LAG/LEAD 2.9). They kept their state as blocks and wrote it as rows: `SnapshotNow` decoded
every row into a Z-set, which `RunFile.WriteZSetAsync` sorted by partition hash and encoded again.

**Now an `OrderedPartitionStore` checkpoints as its own files**, nothing decoded:
- **Small partitions:** the shared record (a `BlockedIndexedTrace`, partition key → row) as the run
  chain a blocked trace writes (`store.record`): runs an earlier checkpoint wrote are named again.
- **Large partitions:** their chunks as a **block set** (`store.chunks`). Blocks an earlier
  checkpoint wrote (durable `LazyTraceBlock`s in the same store) are named, the rest copied raw to
  one new file. Past 16 files the set is rewritten into one, so a set cannot pin every file ever
  written.
- **Manifest:** the store's metadata (each large partition's key hash and chunk sizes, and the
  record's key filter), then each block's file and index entry. It is a file under `runs/`, first
  in the chain the snapshot's run index records, so nothing is written in the operator's directory.
  A store whose manifest is unchanged since its last commit, or since the restore that read it,
  re-records that chain and writes nothing.
- **Restore** adopts all of it lazily: the record's blocks are read on probe, and a large
  partition (known by key hash) is decoded on first touch, which recomputes its chunks' order
  values and partials. The key filter is restored with it.
- **Re-shard** (`IStoreSnapshot`) reads a worker's store files into a scratch store, takes its rows,
  and writes them in the old `trace.arrows` form at the new W. Restore reads either form, so
  snapshots from before this change still restore.
- **Restore into an operator without a store** (blocks off, or the spine family, when they were on at
  the checkpoint) reads the files the same way, through a scratch store, and keeps the rows. Until
  2026-12-30 it looked only for `trace.arrows`, found none, and went on as if the operator had seen
  no row (`WindowStoreSwitchTests`).
- **Fallback:** without the runs layout, or without block formats, the operator writes its rows as
  before.

**Tests.** `WindowStoreCheckpointTests`:
- a lazy restore (nothing read, large partitions untouched) that carries on exactly;
- an untouched restore re-checkpoints with no writes;
- unchanged chunks named again;
- the file cap;
- a checkpoint into another store.

`ParallelReshardTests` re-shards from store files (3→2, 2→4). The lazy-partition test now checks
the store's laziness, and three chain tests that used window operators to exercise Z-set chains run
with window stores off. Mutations (no fault-in, filter lost, never reuse, no cap, re-shard ignores
the store, no unchanged skip, no restore seed) each fail a test. Suite: 3,289.

**A/B** (run33; 3 runs per arm; release on, `gcServer=1`, `gcConcurrent=0`; views identical in
every run; previous = dcd9c29):

| | previous | store files |
|---|---|---|
| b1 checkpoint | 2.24 s | **1.14 s (−49%)** |
| b1 checkpoint allocated | 8.0 GB | **1.7 GB (−79%)** |
| b1 GC pause | 4.8 s | 4.1 s (−16%) |
| peak RSS | 16.1 GB | 14.9 GB (−8%) |
| b2 / b3 checkpoint | 0.22 / 0.25 s | 0.23 / 0.27 s (+6%) |
| fresh-process restore | 162 ms | 180 ms |
| b2 / b3 checkpoint after restore | 0.24 / 0.25 s | 0.27 / 0.28 s (+10%) |

Two earlier versions measured worse on the later batches:
- **First version:** a manifest file per store in the operator's directory on every checkpoint
  (468 per checkpoint) made b2/b3 +43%.
- **Second version:** after a restore, stores did not know their manifests were already on disk.

The remaining +15–25 ms on later checkpoints is manifests of stores that did change, which are
rewritten whole.

## 3h. Full output writes from the view's blocks (2026-11-03)

Batch 1's output allocated 4.7 GB to write 3.6M rows (`DBSPNET_OUTPUT_TRACE` now records bytes per
stage):

| stage | allocated |
|---|---|
| form the view: decode every block row, sum the W shards into one Z-set | 1.39 GB |
| Arrow from those rows | 0.85 GB |
| engineered-wood's Parquet write (0.9 GB of it per-cell strings for stats) | 1.46 GB |
| the connector's row index: every row added as a key, encoded again | 0.99 GB |

**engineered-wood** fixed the stats (#661, 9e4ce64: compare UTF-8 bytes, decode only the bounds);
the submodule is at that commit. Parquet write: 1.46 → 0.64 GB, 941 → 616 ms.

**The rest is built from the blocks now.** Stored blocks already hold every column in its Arrow
layout (INT, BIGINT, REAL, DOUBLE, BOOLEAN, VARCHAR, DATE, TIME, TIMESTAMP(us), DECIMAL128).
- `BlockedIndexedTrace.StreamEntries` yields each consolidated entry as (block, index, weight) in
  hash order:
  - an entry whose hash only one run holds passes through;
  - entries of a hash several runs hold are decoded only to sum equal rows;
  - rows not yet frozen are encoded into a scratch run, and the trace is left unchanged;
  - null (fall back to rows) when a run or level carries a GC floor.
- `ViewArrow.TryBuild` reads every shard's entries (a row with count n is written n times) and
  copies each column from the blocks, a run of consecutive entries at a time. It returns null
  when a count is negative on some shard (then the shards must be summed) or a type does not match.
  The shards' integrals are not summed: with no negative counts, writing each shard's rows is the
  same multiset.
- The row index takes the same entries (`OutputRowIndex.AddEntries`):
  - The blocked index sorts them by the hash their blocks carry.
  - `BlockWriter.Gather` copies each entry's key columns and writes the address as the value
    column, one run per write (`BlockedIndexedTrace.IntegrateGathered`).
  - A managed index decodes.
- The connector side is internal: `IBlockOutputConnector.ApplyViewAsync(batches, entries)`, which
  `DeltaOutputConnector` implements. `IOutputConnector` is unchanged, and other connectors keep the
  row path. Only a connector's first (full) write in a process takes it; incremental batches carry
  deltas as before. `DBSPNET_OUTPUT_BLOCKS=0` turns it off.
- **Batch size.** Batches are up to 1M rows (`DBSPNET_OUTPUT_BATCH_ROWS`). engineered-wood
  allocated 1.47 GB writing the same rows in 64K-row batches against 0.64 GB in one batch per view:
  its rolling file writer concatenates (copies) a row group's batches before encoding it
  (engineered-wood#667). *(Since engineered-wood 0.5.0 it does not, and since issue #71 the write is
  streamed: see "Streamed" below.)*

**Tests** (`OutputFromBlocksTests`): the same input written by two runners, block writes on and
off, must leave identical Delta tables after every batch:
- every column kind, nulls, multiplicities above one, tiny blocks (several runs and an unfrozen
  level at write time), W = 1 and 3;
- four incremental batches after the full write, their deletes found through the gathered index.

Mutations (string offsets, validity, multiplicity, gathered addresses, unfrozen rows ignored,
multi-run sums, boolean bits) each fail them. Suite: 3,293.

**A/B** (run34; 5 runs per arm, same binary, `DBSPNET_OUTPUT_BLOCKS=0` vs default; views identical
in all 10):

| | row path | blocks |
|---|---|---|
| b1 output | 2.18 s | **1.78 s (−18%)** |
| b1 GC pause | 4.09 s | 3.98 s |
| peak RSS | 15.9 GB | **14.3 GB (−10%)** |
| b1 drain, checkpoint | level | level |
| b2 / b3 output | 19 / 16 ms | 23 / 14 ms |

The b2 output is +4 ms. Gathered index blocks are now cut by bytes as well as entries, as a
freeze cuts rows (`ITraceBlockFormat.GatheredEntryBytes`, `GatheredRunTests`), but that did not
close the gap (run35, 5 runs against the count-cut build: b2 output 22.0 → 22.4 ms, b3 13.8 →
16.2). Block size was not the cause.

**The +4 ms is JIT** (run36, `DBSPNET_OUTPUT_TRACE`, 3 runs per arm):
- All of the difference is the runner's `mat` stage, the delta's rows to Arrow: 6.0 ms with
  blocks against 2.3 ms without. Index lookups, Parquet and commit are equal.
- It falls on the first views written (`dim_account`, `dim_customer`, ...).
- Batch 2's JIT time is higher by the same order: median 54.5 against 40.5 ms.
- By batch 3 `mat` is 3.0 against 2.0 ms.

The block write never runs the row-to-Arrow builders (`ToArrowChanges`, `ArrowColumns`) in batch
1, so batch 2 compiles them. It is a one-time cost per process, not a steady-state regression.

Per stage on the probe (one batch per view): forming 1.39 GB → 0, index 0.99 → 0.66 GB. The Arrow
build's 0.8 GB is the output's own bytes.

**engineered-wood 0.5.0 (2026-12-22, #111).** 0.5.0 encodes each batch as it arrives (#938/#939),
so the #667 concatenation above is gone and batch size no longer prices the Parquet write. That
frees the batch size for #71's streaming output. A/B (`~/tpcdi-ab/ew05-ab.sh`, TPC-DI SF=3 W=12,
5 interleaved rounds per arm, ivm-bench limits; view digests identical in all 10, 28 files each):

| batch 1, median | 0.4.0 | 0.5.0 |
|---|---|---|
| drain | 8.38 s | 8.32 s |
| output | 1278 ms | 1251 ms |
| Parquet write time (sum over views) | 490 ms | 470 ms |
| Parquet write allocation | 577 MiB | 845 MiB (+47%) |
| drain allocation | 30.0 GiB | 30.0 GiB |

Batches 2 and 3 are level (output 33 / 19 ms in both). Peak working set is within noise.
- **The #667 copy is not exercised at SF=3.** Every view is under one 1M-row batch (dim_trade is
  982k rows), so no row group spans two batches. The win shows only at larger views or smaller
  batches.
- **The extra allocation is dictionary trials.** A file's first row group has no earlier verdict to
  decide from, and a chunk under the 1 MiB first-page test is held, dictionary-encoded, until it is
  finished. Every DbspNet output file is one row group, so every column pays a full trial. That is
  the case engineered-wood#1227 left undone on purpose. A standalone probe with DbspNet's write
  options at 15k rows: 7.1 → 20.7 MiB, and 3.4 → 5.2 MiB with dictionaries off. Every
  dictionary-eligible column costs more, even a constant one; booleans don't.
- **Not acted on.** #1227 judged changes on peak heap and hard-limit passes, not allocation, and here
  time and peak are level. The extra is under 1% of the drain's allocation, and at 15k rows the
  arrays are under the LOH threshold. Reopen #1227 if a DbspNet write shows it in peak heap or a hard
  limit, e.g. once output streams under a heap limit (#71).

**Streamed (issue #71, 2026-12-22).** The full write from blocks no longer builds the view: `ViewStream`
builds one batch at a time (at most 1M rows or 64 MiB of Arrow buffers, validity included) into managed buffers reused batch after
batch, and `DeltaOutputConnector` streams it through engineered-wood 0.5.0's `DeltaDataFileWriter`, one
transaction and one commit as before. The row index gathers each batch's keys at once, so the view's
blocks are not held past their batch; batches in hash order are concatenated, not merged. A gathered run is in
canonical order (§5.24), so a row whose copies span two batches merges streaming, and that merge stays in memory so
later batches still concatenate. A sink that cannot stream (engineered-wood refuses the table) declines, and the row
path writes the view; a partitioned table is refused in Incremental mode. Design, decisions and tests:
[design-memory-limits.md](design-memory-limits.md) §7 (second to fourth reviews: §7.6).

**By rows and truncate, streamed too (issue #71's third PR, 2026-12-23).** Every truncate write now streams: from
the view's blocks (`ViewStream`, entries unused) where it can, otherwise by rows; so does an Incremental first write
by rows. The row source (`RowStream`) writes each batch's cells into the same managed buffers, at most 128K rows (a
batch also holds its decoded rows) or 64 MiB, merging a parallel view's workers in row-hash order without summing
them; the blocked row index takes each batch as a run at once. A truncate table the streamed append refuses writes
one transactional write per batch. `IOutputConnector.BeginViewWriteAsync` makes the streamed write a public contract.
Before it, both paths held the view decoded (8 to 10 times its Arrow bytes) plus the whole Arrow, natively. Design,
measurements, decisions: [design-memory-limits.md](design-memory-limits.md) §7.7.

**`PipelineRunner` too (issue #148, 2026-12-24).** The single-query runner's truncate writes stream through the same
code, moved out of `ProgramRunner` into `FullViewWriter`, which both runners hold. Before this, it built every output's
whole view as native Arrow, and its pipelined drain kept the previous tick's batches in flight while it built the
next tick's. Decided (Curt): the pipelined drain no longer writes behind the next step, because a stream reads the view
the step changes; the core is shared, not routed through `ProgramRunner`; and the runner is not deprecated. An
out-of-memory in its write is now the output write's budget error, which poisons nothing.
[design-memory-limits.md](design-memory-limits.md) §7.8.

## 3i. The GC heap hard limit, again (2026-11-04)

With release on by default, window store files (§3g) and output from blocks (§3h), on
ivm-bench SF=3 W=12 (`gcServer=1`, `gcConcurrent=0`, 3 runs per arm, peak RSS from the testhost
sampler, views identical in every completed run):

**At first it got worse** (run37):
- 12 GiB failed 1 of 3 (§3d: 3 of 3 passed), and 10 and 9 GiB failed every run.
- Nearly every failure was in engineered-wood's Parquet row-group encoding during the output.
- run38 isolated the cause: the row output path passed 12 GiB 3 of 3, and the block path failed 2
  of 3 with either engineered-wood. The block path built its Arrow buffers as managed `byte[]`,
  so under the limit the heap had to hold the output. Apache.Arrow's builders, which the row path
  uses, allocate native memory, outside the limit.

**Now `ViewArrow` allocates from Arrow's native allocator when a heap hard limit is set**
(`DOTNET_GCHeapHardLimit[Percent]` or runtimeconfig; `DBSPNET_OUTPUT_NATIVE=on|off` overrides).
*(Superseded by issue #71, 2026-12-22: a streamed write holds one batch, which fits the managed heap, so
output buffers are managed unless `DBSPNET_OUTPUT_NATIVE=on`; [design-memory-limits.md](design-memory-limits.md) §7.)*
The buffers are freed as soon as the sink has written the view. Without a limit they stay managed,
since managed garbage reuses heap the GC already holds. The harness prints `native_output`.

| batch 1 (run39, run40, run42) | default | 10 GiB | 10 GiB + conserve | 9 GiB | 8 GiB |
|---|---|---|---|---|---|
| outcome | pass | **pass 9/9** | pass | OOM 3/3 | OOM 3/3 |
| peak RSS | 14–15.5 GB | **10.76 GB** | 10.8 GB | | |
| drain | 15.1 s | 16.0 s (+6%) | 15.7 s | | |
| output | 1.57 s | 2.2 s (+40%) | 3.0 s | | |
| GC pause | 3.9 s | 5.3 s (+36%) | 6.1 s | | |

At 10 GiB the block path beats the row path (run39): output 2.36 against 3.47 s, GC pause 5.1
against 6.5 s, and 3/3 passes against 2/3. 9 and 8 GiB fail in the drain: its live peak
(~8.5 GB in tick 18, §3a) is the floor until state spills mid-batch.

**Output batch size** (run41, engineered-wood 02c97cb, which joins strings into exactly-sized
buffers, #668): 64K-row batches against 1M did not lower peak RSS, were slower (output 1.79
against 1.62 s), and failed once in 3 at 10 GiB. Batches stay at up to 1M rows.

**Peak RSS without a limit is noisy, and unexplained** (run43, one session, managed buffers
unless noted):

| | peak RSS | b1 output |
|---|---|---|
| engineered-wood 9e4ce64 | 13.5 / 14.1 / 13.9 GB | 1.64 s |
| engineered-wood 02c97cb | 15.8 / 15.6 / 13.2 GB | 1.52 s |
| 02c97cb, native buffers | 15.4 / 15.5 / 15.8 GB | 1.61 s |

The newer engineered-wood's runs are bimodal, and its change only touches concatenation, which
1M-row batches rarely reach. With 3 runs per arm this does not separate engineered-wood from GC
timing. Native buffers cost ~0.6 GB at most here, so they stay conditional.

## 4. Open questions

1. **Budget policy.** A fixed byte budget per worker, as Feldera does by default, or one driven
   by memory pressure (RSS against a limit)? Proposal: fixed first; pressure as a follow-on.
2. **Scope of increment 1.** Evict only persisted blocks, so nothing new is written, and accept
   that memory between checkpoints is bounded only by the checkpoint interval?
3. **Batch 1.** Its working set is the whole state (the bulk load), and nothing is persisted
   until its checkpoint. Bounding batch 1 itself needs spilling (Feldera's moderate-pressure
   mode). Is that in scope for this arc?

Q3 is taken up in §5.

## 5. Mid-batch spilling: design (2026-11-04)

**Why now.** Two workloads need state to leave memory *during* a batch, before any checkpoint:
- **TPC-DI SF=3 W=12.** A 9 GiB heap limit OOMs in batch 1's drain (§3i). Its floor is tick 18.
- **Extended TPC-DS SF1 (issue #2).** 88M input rows, and the 96 models total 304M output rows.
  It OOMs at W=1 under a 48 GiB cap after ~3 min, in `BlockedJoinOp` → `Freeze` →
  `BlockWriter.Write`, at RSS ~43 GB. ivm-bench sets no `DBSPNET_SNAPSHOT_DIR`, so today nothing
  in it can be evicted at all.

### 5.1 What Feldera does (re-read at origin/main 43f0d6c, November 2026; updates §2)

Paths are under `../feldera/crates/dbsp/src/`.

- **Spilling needs storage.** Every threshold is `None` without a storage backend, and then
  nothing spills. 70f60b489 (October) also stopped the merger relieving pressure without storage:
  it had merged its own in-memory output forever.
- **The limit** is `min(max_rss, memory available)` minus a reservation (capped at half). The
  available memory is the host's or the cgroup's, and is rechecked every second (b03ea8036). A
  pipeline with no `max_rss` still has a limit. ivm-bench sets `max_rss_mb: 0`.
- **Pressure** comes from a 1 s RSS monitor (`circuit/runtime.rs`): Low below 85% of the limit,
  then Moderate, High (90%) and Critical (95%). High and Critical have hysteresis: they hold until
  RSS falls two levels.
- **What spills at each level.** "Build on storage" means the batch builder writes the file
  directly. `fallback` batches are `Vec` or `File`, and a `Threshold` builder switches partway
  through (`trace/ord/fallback/utils.rs`).

| level | merge outputs | batches inserted into a spine | a step's transient batches |
|---|---|---|---|
| Low | ≥ `min_spill_size` (10 MiB) | memory | memory (`min_step_spill_size` unset) |
| Moderate | all | ≥ 10 MiB | memory |
| High | all; the merger also force-merges every in-memory batch, to move it to storage | all | memory |
| Critical | all | all | all non-empty |

- **Feldera spills even at Low.** With storage on, any merge output of 10 MiB or more goes
  straight to a file behind the buffer cache. ivm-bench's Feldera runs with storage, and its
  client notes "batches do spill to storage here". So Feldera's large state lives on disk by
  default, not only under pressure.
- **A spilled batch is a checkpoint file.** `Spine::save` names each batch's file, writing it
  first only if it is still in memory. Since 29880eec9 (September), checkpoints are written in
  the background, and the in-memory batches they write stay resident. That is our increment 1
  with the cache off.
- **Backpressure counts batches, not bytes.** The step waits when merging falls behind.

### 5.2 Where tick 18's bytes are now (run45, main f02030d)

`IVM_TICK_LIVE=1 IVM_TICK_CENSUS=18`, W=12, `gcServer=1`, `gcConcurrent=0`, stream release on
(the default since §3e). Views were identical, and all three batches passed.

- **Before stream release (§3a):** 14.1 GB live at the end of tick 18.
- **Now:** 8.47 GB live, 11.4 GB heap before the GC, 16.2 GB RSS.
- **The object census** accounts for 7.85 GB of it:

| part | bytes | what it is | lever |
|---|---|---|---|
| run blocks | **3.76 GB** (join `_left` runs alone 2.0 GB) | frozen, reference-free runs, mostly built in this batch | **S1**: spill runs as they are built |
| window write-back caches | **~2.2 GB** (`WindowOffset._small` 1.20, `WindowAggregate._small` 0.50 + `_pending` 0.27, rank 0.10) | managed partitions waiting for the cold record. The cap is a partition **count** (`CacheCap` = 2^18), not bytes | **S2**: flush by bytes into the record, which then spills by S1 |
| unfrozen managed levels | **~1.45 GB** (join left 0.81, right 0.24, aggregate 0.20, distinct 0.15) | 3.5M entries, each trace below its 64K freeze threshold, held as objects at ~230 B/entry | **S3**: freeze at the tick boundary under pressure (Feldera's High: "inserts spill") |
| aggregate `_stateCache` and the rest | ~0.5 GB | | none yet |

**This is the end-of-tick floor, not the in-tick peak.** The 9 GiB OOM is inside tick 18's step,
where the tick's deltas are also live until their last reader (§3b). Spilling cuts the state
under that peak, which the deltas then sit on top of. S1 alone reaches 3.76 of the 8.47 GB. S1–S3
together leave about 1 GB plus the cache.

**Extended TPC-DS has no census yet.** Its split (join traces, integrated views over 304M rows, the
output row index) is unknown, and its 304M view rows may make views dominate there, unlike
TPC-DI. Step 0 below measures it.

### 5.3 Proposal

**Step 0: census on extended TPC-DS.** Take the same per-tick live/blocks/managed lines from the
server path (the instrument is in the test harness today), at W=1 and W=12, under a cap that
completes or near the OOM. This decides whether views or join traces lead there.

**S1: spill on build.** When a freeze or a merge produces a run of at least `SpillMin` bytes, the
`RunBuilder` streams each block to a run file as it flushes it. This is Feldera's Low
mode. The finished run is `LazyTraceBlock`s over the file (`SpillRun`'s rebind, but done during
the build, not after it), and the blocks just written enter the cache unreferenced, so they go
first.
- **Where.** With a snapshot directory, in its store's `runs/`, pinned (`RunPins`) from creation.
  The next checkpoint then names the file instead of rewriting it (`Persisted.Store ==
  ctx.FileSystem` already skips it), which is Feldera's model, and batch 1's checkpoint shrinks
  by what was spilled. Without one, in a scratch `BlockSpill` directory, deleted when the merges
  retire it.
- **Durability.** A spilled file is not state until a checkpoint names it, so the commit must
  fsync whatever it names (check what the run writer does today), and restore must ignore
  unnamed spill files. The sweep must not race a spill: the pin goes on before the file
  appears.
- **Merges** read their inputs through the cache without promoting them, as today. Their outputs
  of `SpillMin` or more are built on storage. Batch 1 rarely merges (one freeze per trace is
  typical), so write amplification should stay small. Count it.
- **Needs an evicting cache.** Spilling without eviction only adds writes, so S1 is gated on
  `BlockCache.Enabled`.

**S2: window write-back by bytes.** Flush `_small` and `_pending` into the cold record when their
estimated bytes pass a cap, not only at `CacheCap` partitions or a checkpoint. The record is a
`BlockedIndexedTrace`, so S1 then spills it. The risk is the window path's lazy-recompute
assumptions about which partitions are hot. Measure batch-1 drain time.

**S3: pressure.** A monitor in Feldera's shape: Low / Moderate / High / Critical against a limit.
In .NET the limit is `GCMemoryInfo.TotalAvailableMemoryBytes`, which honours
`GCHeapHardLimit` and the cgroup. The measure is either the heap size or RSS, to be decided.
- **Moderate:** `SpillMin` → 0.
- **High:** freeze every managed level at the tick boundary, and spill (S3 proper), and shrink the
  cache budget.
- **Critical:** a step's transients. **Not proposed**: our deltas are managed objects, not
  blocks, so spilling them means encoding them first.
- **Cadence.** Feldera samples every second, but tick 18 allocates ~19 GB in 4.8 s. Our check is
  better taken at each freeze and merge decision, where it is cheap (`GC.GetGCMemoryInfo` is
  updated per GC).

**Order:** step 0, then S1 behind a flag with the usual 5-run A/B (TPC-DI SF=3 W=12 at no limit,
10 GiB and 9 GiB, and Nexmark for the step cost), then S2 and S3. Success: 9 GiB, then 8 GiB,
completes TPC-DI batch 1, and extended TPC-DS SF1 completes in CI's container.

### 5.4 Open questions

1. **Trigger.** A fixed `SpillMin` always, as Feldera's Low mode does, with pressure added later
   (S3)? Or pressure-only, so nothing is written unless memory is short?
2. **Default.** Feldera spills by default whenever storage exists, and our policy is to adopt
   Feldera's assumptions by default. Our "storage" would be a snapshot directory, or a default
   scratch directory under temp. ivm-bench has no snapshot directory, so only the second would
   reach it. Should S1 be default-on with an opt-out once measured, or stay with
   `DBSPNET_BLOCK_CACHE_MIB`?
3. **Spill location with a snapshot directory.** Into its `runs/`, so checkpoints reuse the files,
   or always into scratch, keeping state and spill strictly apart, at the cost of rewriting them
   at the checkpoint?

**Decided (Curt, 2026-11-04):**
- A fixed 10 MiB threshold.
- Default-on, once measured, with an opt-out.
- Spill into `runs/` when there is a snapshot directory.
- Start with step 0.
- Every policy number must be a well-defined knob, for later tuning.

### 5.5 Knobs

One settings type (`SpillSettings`) holds the knobs, with an environment variable for each
(the hosts' path) and a programmatic override (tests, embedders), the same pattern as
`TraceBlocksMode`. A host reads it once at start and logs the effective values. Feldera's
equivalent is in brackets.

| knob | default | what it sets |
|---|---|---|
| `DBSPNET_SPILL` = `on`/`off` | off (S1 landed opt-in; whether to default it on, §5.4 Q2, is still open as of 2026-12-01) | spill on build at all |
| `DBSPNET_SPILL_MIN_MIB` | 10 [`min_spill_size`] | the smallest freeze or merge output built on storage; 0 = all |
| `DBSPNET_BLOCK_SPILL_DIR` (exists, §3.9) | temp | scratch directory when there is no snapshot directory |
| `DBSPNET_BLOCK_CACHE_MIB` (exists) | off today; S1 needs a default [`cache_mib`, 256 MiB per thread] | the evicting cache that makes a spill free memory. Its default is measured in S1 |
| `DBSPNET_WINDOW_WRITEBACK_MIB` (S2) | to be measured | the byte cap on a window store's write-back partitions |
| `DBSPNET_MEMORY_LIMIT_MIB` (S3) | GC's `TotalAvailableMemoryBytes` [`max_rss`, capped by available memory] | the limit pressure is measured against |
| `DBSPNET_PRESSURE_LEVELS` (S3) | `85,90,95` [Feldera's constants] | Moderate, High and Critical, as % of the limit |
| `DBSPNET_PRESSURE` = `on`/`off` (S3) | on with S3 | pressure tiers at all. Off leaves the fixed threshold only |

### 5.6 Step 0: extended TPC-DS SF1 at W=1 (2026-11-04)

**Instrument.** `Scratch/XtServerCensus` hosts the server's endpoints in-process around an engine
the test owns, and runs ivm-bench's own `run_batch('dbspnet', …)` driver against it. The census
goes to a file, flushed per line, so an OOM loses nothing. Batch 1 never finishes a tick, so a
per-tick census sees nothing. A new diagnostic hook, `RootCircuit.AfterOperatorStep` (one null
check per operator), samples **inside** the step:
- `OPLIVE`: a forced compacting GC each time the heap grows another 4 GiB.
- A full object census each time live crosses another 8 GiB.
- `OPSLOW`: any operator over 2 s.

The run used `gcServer=1`, `gcConcurrent=0`, a 48 GiB `GCHeapHardLimit` and W=1, as CI does.

**Batch 1 OOMs inside tick 0**, at operator 172 of 1,868, after ~600 s with the instrument (~186 s
without). Peak RSS was 42–43 GB.

| after op | live | run blocks | window rows | what stepped |
|---|---|---|---|---|
| 0 (`ApplyOp`, 29 s) | 10.3 GB | 0 | 0 | the input, as the first operator's output |
| 29 (`PartitionedRankOp`, 25 s) | 17.9 GB | 0 | 14.8M | one rank over the biggest input |
| 143 | 27.8 GB | 2.7 GB | 15.0M | |
| 144 (`BlockedJoinOp`) | 30.4 GB | 5.3 GB | | |
| 172 (`IncrementalAggregateOp`) | 35.7 GB | 6.7 GB | | the OOM followed |

**The object census after op 143** (27.8 GB live) found 17.4 GB of operator state:

| holder | bytes | |
|---|---|---|
| **one `PartitionedRank` store's write-back** (`_small` 12.9 GB + `_pending` 1.5 GB) | **14.55 GB** | 14.8M rows as 307M objects: ~980 B and ~21 objects per row |
| integrated views (run blocks) | 2.83 GB | already reference-free |
| everything else | < 0.1 GB | |
| **not operator state: stream values** | **~10.4 GB** (live minus state) | the tick's deltas in flight. After op 0 alone, live was 10.3 GB with 4 MB of state |

**Three findings change the order of §5.3.**
1. **The window write-back cap only applies between ticks.** `OrderedPartitionStore.Freeze`
   drops the cache past `CacheCap` partitions on an *idle* tick, and a checkpoint does too. One
   step can therefore put a whole input into `_small` as managed objects. Here that is 14.8M rows
   and 14.5 GB, 52% of live. **S2 (flush by bytes, checked during the step) is the biggest lever
   on this workload**, and it moves ahead of S1. The rows flushed into the cold record become
   blocks, roughly 3–5× smaller (§5.2's managed-to-block ratio), and S1 then spills them.
2. **Stream release does nothing in the first tick.** The plan is built *after* tick 0, from the
   producers that tick observed (§3b), and here tick 0 is the whole batch. TPC-DI's big tick is
   18, so §3b's measurement never saw this. A forward edge's producer always writes before its
   readers run, so tick 0 can release a stream at its last reader once its producer has been
   seen in this tick. Readers come from the reflection scan, which can run before tick 0.
   **New lever R0**, about 10 GB in flight here, cheap, and no spilling.
3. **Run blocks are the smallest of the three here.** S1 matters for the join traces that the
   OOM was in. It does not get this workload under a cap alone.

**Revised order:** R0 (release in tick 0), then S2 (window write-back by bytes, during the step),
then S1 (spill on build), then S3 (pressure). Re-run this census after each one. W=12 has not
been measured. Its state is the same in total, but it is split 12 ways, and in-flight deltas are
per worker.

### 5.7 R0: stream release in the first tick (2026-11-04, c778499)

**What changed.**
- **Readers are scanned before tick 0**, not after it, as before.
- **Each stream's release point is decided at its first write.** That is when its producer
  becomes known. `StreamRelease.Readers.ReleasePoint` is the rule `Plan` already used, now
  shared by both. A forward edge's producer writes before any of its readers runs, so the point
  is always still ahead.
- **The plan for later ticks reuses the first tick's scan**, so it is still one scan per circuit.
- `DBSPNET_STREAM_RELEASE_FIRST_TICK=0` opts out.

**A bug it exposed.** Every operator's `LastOutputRows` read `_output.Current?.Count` after the
step. Release had already nulled that, so introspection reported 0 from the second tick on. Three
single-step tests now failed under R0. `Stream` now records the released value's `Count`
(`Stream.LastCount`, a compiled per-type accessor), and the 25 operators read that.

**Tests.** First-tick release, plus feedback in every tick. The feedback test needs a reader on
*each* side of the producer: a reader only before it is safe to release after, which is why the
first version of the test missed a mutant. A third test checks the count after release. Five
mutants (skip the first-tick releases; drop the feedback rule; drop the opaque extension; drop
the count; an empty first-tick scan) each fail a test. Suite: 3,449 pass.

**Extended TPC-DS SF1, W=1, 48 GiB** (xt47 against xt46):

| after op | before | R0 |
|---|---|---|
| 144 | 30.4 GB live | **23.3 GB** |
| 172/173 | 35.7 GB | **26.1 GB** (state 21.6 GB, so ~4.5 GB in flight, down from ~10.4) |
| OOM at | op 172 | **op 389** of 1,868 (live 34.2 GB: run blocks 14.9 GB, rank write-back ~14.5 GB) |

It still OOMs, and what remains is S2's target (the rank write-back) and S1's (blocks).

**TPC-DI SF=3 W=12.** Three sessions (run48–50, 14 runs per arm pooled); views identical in
every run.

| | main | R0 |
|---|---|---|
| batch 1 drain, pooled median | 15.38 s | 15.72 s (+2.2%) |
| session medians, main / R0 | 15.10 / 15.48, 15.43 / 16.16, 15.54 / 15.26 | |
| tick 0 step (run50) | ~365 ms | ~465 ms |
| batch 1 checkpoint | 1.35 s | 1.13 s (run48) |
| peak RSS | level | |

- **Drain:** the session-to-session spread (±0.7 s) is larger than the difference, and run50 had
  R0 faster. R0 with the opt-out set measured 15.13 s.
- **Tick 0 is the one consistent cost: +~100 ms.** The scan itself is unchanged (~205 ms in every
  arm). It used to overlap the wait for the slowest worker at the end of tick 0, and now runs
  before the tick. A one-off per process. TPC-DI's tick 0 is small (267 MB live), so R0 has
  nothing to release there.

### 5.8 S2: window write-back by bytes (2026-11-04, 9c51c44)

**What changed.**
- **Each cold-backed `OrderedPartitionStore` estimates its write-back cache's managed bytes:**
  `_small`'s cached partitions plus `_pending`'s queue.
  - Per row: the mean of `ManagedSize.Row` over a 32-row sample of each change, plus node and
    queue overhead.
  - Per partition: dictionary and collection overhead.
  - Values: `Utf8String` reports its bytes through a new `IManagedSize`. Strings and byte arrays
    are estimated by length, and any other boxed value as 24 bytes.
- **At `EndTick`**, after the operator's last read of the step, a store drops its cache into its
  blocked record (`DropCache`: flush the queue, clear the cache, freeze the record). It does so
  when its own estimate, or the total over all live stores, is over
  `DBSPNET_WINDOW_WRITEBACK_MIB` (default 1024; `off` = unbounded, as before). Partitions touched
  later reload from the record.
- **The total sums a weak registry of live stores.** Stores are never disposed, so a running
  counter would keep a dropped program's bytes, and every later program in the process would run
  over budget.
- **`SpillSettings`** holds the knob, the first of §5.5's.
- **The queue is summed on the way** (2026-12-28, #184). It took every change as it came, so rows that come and go in a small
  partition left all their changes there until the next flush, and a partition that had emptied read them all with the next
  change to it. Equal rows are now summed when the partition empties, and when its queue has doubled since it was last summed
  (and has more than 64 entries). So it holds at most about twice what is left, at a constant cost for each change. Sums are
  exact (#55): one past a `long` stays in parts. What is taken out of the queue, and a partition that leaves the cache, leave
  the estimate too (`OrderedPartitionStoreTests`).
- **The queue is written on its own when most of it is not cached** (2026-12-30, #221). A new partition's rows go straight to the
  record (§5.52), so when it empties, only its deletions are queued, and nothing touches it again: a TOP-K whose partitions come
  and go grew by ~430 bytes for each until a checkpoint or the budget. Once the queue has over 1,024 more partitions than the cache
  holds, and over twice as many more, a step's end writes the partitions not cached to the record, where the two cancel.
  A cached partition keeps its queue, which may be large.

**Tests.** `WindowWriteBackBudgetTests` covers LAG, RANK and a framed SUM OVER, with small and
large partitions:
- A zero budget gives every tick's outputs equal to an unbounded twin's, with an idle tick in
  between. Every store ends each step with nothing cached, while the twin keeps its caches.
- A budget above the caches keeps them.
- Four mutants each fail a test: never drop; drop without flushing; no estimate; ignore the
  budget.
- The whole suite also passes with `DBSPNET_WINDOW_WRITEBACK_MIB=0`, where every window store
  drops after every step (3,452 pass).

**Extended TPC-DS SF1, W=1, 48 GiB** (xt48 against xt47):
- **The rank's cache drops at the end of op 29.** Rank state goes from 14.5 GB of objects to
  3.9 GB of blocks.
- **Tick 0 completes for the first time:** 180 s step, 40.7 GB live at its end, 25.0 GB of it
  blocks. Ticks 1–7 complete too.
- **The OOM is now in tick 8**, in `PartitionedTopKCompactOp`'s own dictionary (another managed
  state, a new holder).
- **State at the end of tick 0** is 27.1 GB, almost all reference-free blocks:

| holder | bytes |
|---|---|
| inner joins | 10.0 GB |
| left joins | 7.4 GB |
| rank (blocks now) | 4.9 GB |
| views | 3.3 GB |
| aggregates | 1.5 GB |

  Blocks reach 32 GB by tick 7. **S1's target now dominates.**

**TPC-DI SF=3 W=12.** run52, against R0, 5 runs per arm; views identical in every run.

| | R0 | S2 |
|---|---|---|
| batch 1 drain | 15.51 s (15.30–16.16) | 15.87 s (14.84–16.17), ranges overlap fully |
| batch 1 GC pause | 3.86 s | 3.72 s |
| batch 1 checkpoint | 1.26 s | 1.16 s |
| batch 2 / 3 drain | 108 / 123 ms | 97 / 139 ms |
| **peak RSS** | **14.69 GB** | **12.77 GB (−13%)** |

The tick-18 census (run51, budget off against on):

| | off | on |
|---|---|---|
| live after tick 18 | 8.47 GB | **7.47 GB** |
| RSS after tick 18 | 15.5 GB | **12.9 GB** |
| write-back actually live | 2,061 MiB, 2.35M rows | 415 MiB, 308K rows |
| drops in batch 1 | | 166 |

**Under a heap hard limit** (run53, release + R0 + S2):
- **9 GiB passes 1 run of 3** (drain 16.4 s, views identical). It failed 3 of 3 in §3i.
- 8 GiB fails 3 of 3. All failures are in the drain: the blocks and the tick's deltas, now S1's
  part.

**The estimate is rough, in both directions.**
- **On TPC-DI it is 2.4× high:** 1,005 MiB estimated against 415 MiB measured. Rows of partitions
  that leave the cache stay counted until the next drop: promotions to chunks, emptied
  partitions, retractions. That only makes drops earlier, which is safe.
- **On TPC-DS it is ~0.64× low:** 630 B/row estimated against ~980 B/row from the census.
- So the knob holds to within a factor of about 2.5. Making the estimate decrease on removal is
  a possible refinement, if the budget's meaning needs to be tighter.

### 5.9 S1a: spill on build, to scratch (2026-11-04, 9f91ebd)

**What changed.**
- **Every run change hands the trace to a spiller.** `BlockedIndexedTrace.Compact` (every freeze
  and merge ends there) calls `BlockAccess.Spiller`.
- **`RunSpiller`** writes each run with no file and at least `DBSPNET_SPILL_MIN_MIB` (default 10,
  Feldera's `min_spill_size`) of in-memory blocks to a scratch run file, then rebinds it there
  (`SpillRun`). The scratch directory is `DBSPNET_BLOCK_SPILL_DIR`, default temp, under `runs/`.
  The blocks become `LazyTraceBlock`s, admitted to the cache unreferenced, so they leave first.
- **Files are deleted once their runs are collected**: merged away, or replaced by a checkpoint's
  rebind. They are tracked by weak reference and swept every 64 spills.
- **Opt-in** (`DBSPNET_SPILL=on`), and only when the block cache can evict. Without eviction a
  spill only adds a write.

**Not S1b yet.** A checkpoint still writes its own copy of a spilled run, so it faults each block
back from the scratch file. Naming the spilled file instead needs two things. One is the
checkpoint's exact store instance: the reuse test compares by reference, and some paths build a
new `LocalTableFileSystem` per call. The other is the run layout: Z-set traces (views, DISTINCT)
checkpoint as `Kind.ZSet`, and indexed ones as `Kind.Indexed`.

**Tests.**
- The suite passes with every run spilled and a 1 MiB cache (3,452).
- Three assertions about in-memory block shape are skipped under a spiller: a giant spanning
  blocks in memory, an index-spill file count, a residency bound. Their output and restore checks
  still run.
- `RunSpillerTests`, on a join with a giant group: outputs equal a twin's every tick; runs are
  file-backed; a checkpoint restores exactly and goes on matching; files go with their runs and
  none remain after the program; runs below the threshold stay in memory.
- Four mutants each fail a test: no hook; never delete; ignore the threshold; delete live files.

**Extended TPC-DS SF1, W=1, 48 GiB, 1 GiB cache** (xt49):
- **The run gets much further**: all of ticks 0–17 complete. Before, it died in tick 8.
- **Block residency stays at the cache, ~1 GB**, against 25–32 GB before. 123 GB was spilled in
  448 runs.
- **The OOM is now in tick 18, inside a join** (`DeltaOnLeft` decoding cells for its output delta):
  the in-step peak.

**TPC-DI SF=3 W=12** (run54, 4 runs per arm, views identical in every run; "current" is S1a plus
§5.10's input release):

| | S2 | current, spill off | current, spill on, 512 MiB cache |
|---|---|---|---|
| b1 drain | 15.50 s | 15.40 s | 16.18 s (+4.4%) |
| b1 output | 1.56 s | 1.48 s | 1.72 s |
| b1 checkpoint | 1.12 s | 1.26 s | 1.05 s |
| b2 drain | 103 ms | 100 ms | 138 ms (cache misses) |
| peak RSS | 13.01 GB | 14.05 GB (overlaps; bimodal) | **11.87 GB** |

**Under a heap hard limit, spill on** (run55):
- **9 GiB: the drain completes 3 of 3**; S2 alone completed 1 of 3. But batch 1's checkpoint then
  fails 3 of 3, in `LazyTraceBlock.Load` → `BlockSchema.Adopt` under `WriteRunAsync`. That is
  S1a's copy, faulting spilled runs back in, which S1b removes. ivm-bench takes no checkpoints, so
  its batch 1 at 9 GiB is now the drain alone.
- **8 GiB: 2 failures are the same checkpoint reads, and 1 is in the drain.**

### 5.10 Inputs released after their last reader (2026-11-04, be88d2d)

**What was holding memory.**
- **The census showed something tick-scoped.** After S1a, extended TPC-DS ended tick 0 with
  16.7 GB live but only 1 GB of blocks. The heap split showed 13.1 GB of small objects (gen2), and
  0 evicted bodies alive. One 38 ms tick later, live was 2.4 GB.
- **The view-delta pin was ruled out by experiment** (xt50: releasing all 96 views' pinned
  `IntegrateOp` inputs freed nothing).
- **`dotnet-gcdump` could not show it.** On .NET 10 it falls back to lossy buffering and stopped at
  10M objects.
- **The culprit: input-handle streams were never released** (written outside the step), so a tick's
  whole input lived until the next commit. In-step sampling had shown live at 10.3 GB right after
  op 0, with no state.

**The fix.**
- **An `InputHandle` commits its stream before every step**, with its zero when nothing was pushed.
  Such a stream is marked `CommittedEveryTick` and released after its last reader, in the first
  tick too (`FirstTick.QueueInputs`).
- **Other streams written outside the step are kept.** Example: a value set once and read every
  tick.

**Tests.** An input is released, and a quiet tick reads its zero, not null. A stream written outside
the step only once is kept. Four mutants each fail a test; the last of them (releasing any
outside-written stream) needed that second test.

**Extended TPC-DS** (xt53 against xt49): live at the end of tick 0 went 16.7 → 11.2 GB, and at ticks
6–7 9.4 → 5.4 GB. It still fails in tick 18, inside the join.

### 5.11 What extended TPC-DS holds now: TOP-K (2026-11-04)

From tick 8 on, ticks end with 10–17 GB in gen2 plus 4–5 GB of large arrays, and it persists
across tiny ticks. The census at the end of tick 12 (xt54: 15.6 GB live, 0.75 GB of blocks) found:

| holder | bytes | |
|---|---|---|
| `PartitionedTopK._parts` | **9.82 GB** | 201M objects. TOP-K state is entirely managed: it was never moved to blocks |
| `PartitionedTopK._touched` | 0.92 GB | per-tick scratch that survives the tick |
| `PartitionedRank` (store 1.76, `_accum` 0.60, `_window` 0.33) | 2.69 GB | |
| window aggregates | 0.41 GB | |
| every join, aggregate and view trace | < 1.1 GB | spilled |

**Next, for extended TPC-DS:**
1. TOP-K state as blocks. The same shape as §3.15's window store: ordered per-partition state with a
   cold record, and S2's byte budget.
2. Clear `_touched` at the end of the tick.
3. Then the in-step peak of tick 18's join.

**Next, for TPC-DI under a limit:** S1b, so the checkpoint names spilled files instead of reading
them back.

### 5.12 Partitioned TOP-K state as blocks (2026-11-04, 5155382)

**What changed.**
- **State.** `PartitionedTopKCompactOp` kept every partition's whole integrated multiset as managed
  objects. With block formats it now keeps an `OrderedPartitionStore` instead:
  - partitions ordered by the total order and read whole (`valueOf: null`, so no chunks);
  - a blocked cold record, spilled by S1;
  - the write-back cache bounded by S2's budget.
- **When.** On the rank operator's terms: a window kind, the flat family, a PARTITION BY.
- **Step.** Each touched partition's window is read from the store before the delta and after it,
  then diffed as before.
- **Checkpoints.** In the runs layout the store writes its own files; otherwise the whole state goes
  to `trace.arrows`. Re-shard reads the store through `IStoreSnapshot`.
- **Scratch.** The per-tick touched set and window buffers are replaced after a bulk tick instead
  of cleared, since `Clear` keeps capacity. That was §5.11's 0.92 GB, in both modes.

**A test trap found on the way.** `PlanToCircuit.Compile` on a single query takes the typed fast path
whenever it can, so the existing compact TOP-K PBTs' "structural compact" arm was typed all along.
Multi-view programs, ivm-bench's path, compile structurally by default. The new PBT pins the
structural compile (`ShareArrangements = true`) and asserts the operator is blocked.

**Tests.**
- **Blocked against legacy, every tick, 250 cases.** Wide domain: NULL and VARCHAR partition
  columns, growth past `SmallMax`, ROW_NUMBER, RANK and DENSE_RANK. Tiny freezes and blocks, and a
  zero write-back budget.
- **Checkpoint and restore on the program path in both layouts**, then continued ticks, equal to a
  twin.
- **Four mutants each fail a test:** no old window; ignore the store files on load; an empty whole
  write; no rank cut.
- **The suite passes** (3,459), and again with everything spilled and a zero budget.

**Extended TPC-DS SF1, W=1, 48 GiB, spill on, 1 GiB cache** (xt55 against xt53). Live at the end of
each tick:

| tick | before | blocked TOP-K |
|---|---|---|
| 8 | 17.8 GB | 13.8 GB |
| 12 | 15.6 GB | **7.3 GB** |
| 13 | 22.7 GB | 14.7 GB |
| 17 | 19.3 GB | **10.0 GB** |

It still OOMs in tick 18, now in `IncrementalLeftJoinOp` allocating a `HashSet` sized to its delta.
That is the in-step peak: tick 18's step needs more than ~38 GB above a ~10 GB baseline. Next: an
in-step census of tick 18.

**TPC-DI SF=3 W=12** (run56, 5 runs per arm, spill off, views identical):

| | before | blocked TOP-K |
|---|---|---|
| b1 drain | 15.47 s (15.12–15.79) | 15.67 s (15.01–16.00), ranges overlap fully |
| b2 / b3 drain | 106 / 126 ms | 102 / 118 ms |
| peak RSS | 13.5 GB | 14.2 GB (bimodal) |

### 5.13 Tick 18's in-step peak (2026-11-04)

**Instrument.** `XT_OP_TICK=18` samples inside that tick only: forced-GC live every 4 GiB of heap
growth, and `OPROWS` for every operator whose output delta has at least 1M rows. The output size comes
from introspection, or else from the operator's `_output` stream's `LastCount`.

The run (xt56: spill on, 1 GiB cache, blocked TOP-K, 48 GiB) ended in an OOM inside the instrument
itself. The full object census started walking the heap at ~37 GB live. The samples before that point
stand:

| ops | live | what flows |
|---|---|---|
| 0–1280 | 10–12 GB | ~2.0M-row deltas through chains of `IncrementalLeftJoinOp` → `Apply2Op` → `ApplyOp` (18 left joins); also a rank, an aggregate and a DISTINCT |
| 1281 (`IntegrateOp`) | 23 GB | |
| 1377 (`PartitionedTopKCompactOp`, blocked) | 25 GB | the step took **45.6 s**: blocked TOP-K is slow on a delta this size |
| 1380 (`BlockedJoinOp`) | **34 GB** | **21.7M-row output** from a ~2M-row input |
| 1381–1391 (`ApplyOp`, `IncrementalLeftJoinOp`, `Apply2Op`, `ApplyOp`) | 37 GB | each another 21.7M-row delta. Blocks are 1.4 GB of it |

**So the peak is not state.** One join fans a delta out about 10×, and the operators after it each
hold a delta that size at the same time, as managed rows (~400 B per row). Stream release frees each
after its last reader, but a chain of one-reader operators still has an input and an output alive
together, plus whatever readers further down still need. This is Feldera's Critical case (§5.1: a
step's transient batches).

**Options.**
1. **Bounded ticks.** The runner splits a big input version into ticks of at most N rows. An
   incremental circuit accepts its input in any number of ticks, and views are read at the end of a
   batch, so outputs are unchanged. Per-tick deltas then shrink in proportion, here about 2M → 2.2M
   per join output for ten chunks.
   - Cost: more ticks (per-tick overhead and more merges).
   - Care: the tick journal (§2 of the durable-state design) records a tick per input version and
     offset, and a split version must journal and replay correctly.
   - Feldera feeds steps in input chunks too.
2. **Spill in-step deltas.** Encode a delta past a threshold as blocks (Feldera's `min_step_spill_size`).
   This needs a block-backed delta representation that every consumer can read: a large change.
3. **Make the deltas smaller.** Narrower rows from projection pushdown, or the join's output kept as
   blocks. These help, but don't bound anything.

Option 1 is the only one that bounds the peak by a knob, and it is the cheapest. A knob
`DBSPNET_MAX_TICK_ROWS` (unset: today's one tick per version) would join §5.5.
Separately, the 45.6 s blocked TOP-K step on a ~2M-row delta needs a look. The managed operator's
time on the same delta is unmeasured.

### 5.14 Spilling in-step deltas: the pieces (2026-11-04, estimate)

Curt prefers §5.13's option 2, spilling in-step deltas, as the long-term fix. This section breaks it
into increments and sizes each one.

**What exists.**
- **Deltas are `ZSet<StructuralRow, Z64>`** (816 lines; three backings behind `object _store`:
  dictionary, `ChunkedMap`, inline) **or `IndexedZSet`** (578 lines; a dictionary of key → group
  `ZSet`). Join and aggregate inputs are `IndexedZSet`: 16 operator files take one, 8 of them spine
  variants.
- **Consumers mostly enumerate.** 15 operators load `_input.Current` into a local and loop over it.
  `WeightOf`/`Contains` are used almost only on state.
- **Producers consolidate in a hash map** (`ZSetBuilder`): 52 construction sites in 32 Core operator
  files, and 28 in the SQL layer's compiled row functions (`MapFilterRows` and friends).
- **What a step allocates is O(|delta|), beyond the delta itself.** Tick 18's OOM site was
  `IncrementalLeftJoinOp`'s `HashSet` of touched keys, sized to its inputs' group counts. Rank, TOP-K
  and window operators keep touched maps and old windows the same way.
- **Most of the machinery is already built.** `BlockedIndexedTrace` turns managed levels into
  consolidated, hash-ordered block runs and merges them; S1 spills them; the cache evicts them. A
  delta that outgrows memory needs exactly that, just for one step.

**Increments.** Production code only; tests add roughly as much again. Each increment is about one
session of work plus a measured A/B, and each lands behind a threshold knob.

| # | piece | where | size | alone it buys |
|---|---|---|---|---|
| D1 | **Block-backed `ZSet`:** a fourth backing, hash-ordered runs of `ITraceBlock`s (lazy or spilled). Enumeration decodes block by block; `Count`/`IsEmpty` are O(1); `WeightOf`/`Contains` probe by hash; set algebra materializes, as a fallback | `ZSet.cs`, the enumerator struct | ~350 lines | nothing yet: nobody builds one |
| D2 | **Spilling builder:** `ZSetBuilder` consolidates in memory up to a threshold, then freezes a sorted run to blocks (reusing `BlockedIndexedTrace`'s freeze and `RunBuilder`). `Build` returns a D1 set over the runs, merged lazily, and spills them through S1 above `min_step_spill` | `ZSetBuilder.cs`, the blocks code | ~300 lines | a producer's peak is bounded by the threshold, not by its output |
| D3 | **Format plumbing:** the compiler passes each structural stream's block format to the operators that can emit big deltas: compiled row functions (Apply), joins, union/difference (Apply2), aggregate, rank/TOP-K/window outputs, exchange gather. Typed path excluded | `PlanToCircuit`, ~10–12 operators, of the 32 + 28 builder sites | ~300 lines, mechanical | **D1–D3 bound every `ZSet` edge.** In tick 18 the 21.7M-row join output and the Apply chain after it become blocks (~4× smaller) and spillable |
| D4 | **Block-backed `IndexedZSet` deltas:** entries in key-hash order (the trace run layout), groups found by hash probe (as `BlockedGroupView`), produced by index and exchange-index operators | `IndexedZSet.cs`, index ops, ~8 flat consumers | ~500 lines | join and aggregate inputs bounded too |
| D5 | **Consumers in key-hash slices:** an operator whose own per-step structures are O(\|delta\|) processes a sorted block delta one hash range at a time, feeding D2's builder, so its working set is one slice. It is bounded ticks *inside* the operator: joins are bilinear, and aggregate, rank, TOP-K, window and DISTINCT update per key | left, full and inner joins; aggregate; DISTINCT; rank/TOP-K/window | ~6 operators × 80–150 ≈ 700 lines | **the step's peak is bounded by knobs.** Tick 18's left-join `HashSet` is a slice's size |
| D6 | **Cross-cutting:** exchange (W>1) splitting a block delta by key hash and gathering; view handles' `LastDelta`; `LastCount` and introspection; stream release over block bodies | exchange ops, handles | ~250 lines | the parallel path |
| D7 | **Verification:** a forced mode (threshold 0: every delta blocked and spilled) run over the whole suite, as for S1. PBTs against the managed path. Nexmark and TPC-DI A/B for the hot enumerator: below the threshold nothing changes, but the enumerator's switch grows | tests, bench | ~600 lines | the default-on decision |

**Total:** about 2,400 lines of production code plus about 1,500 of tests, in 6–7 measured increments.
For scale: S1a was ~250 lines, blocked TOP-K ~250, and the flat-trace-state arc several times this.

**Order and risk.**
- **Order:** D1 → D2 → D3 ship together as the first measurable step, since they bound `ZSet` edges.
  D4 and D5 are the larger half, and D5 is what bounds a step by knobs. D6 then follows the parallel
  path.
- **Biggest risk: D1's enumerator.** It is the hottest loop in the engine. The de-boxed enumerators
  (b5f90aa) were worth −13.5% on many-ticks workloads, so a fourth arm must cost nothing below the
  threshold. Nexmark is the gate.
- **Second risk: D5's per-operator slicing.** Each operator's retraction and old-window logic has to
  be right across slice boundaries. The twin PBTs cover it.

**How Feldera does it.** Its batches are always sorted and key-indexed; there is no separate Z-set and
indexed Z-set. Builders fall back from `Vec` to `File` partway through, and consumers walk cursors.
D1–D5 adopt that shape only for deltas past the threshold, and leave the small-delta path as it is.

**Bounded ticks (§5.13 option 1) still has a role.** At ~150 lines plus journal care, it is a cheap
interim. D5 makes it redundant for memory, though it may still matter for latency.

### 5.15 D1–D3 built: block-backed deltas behind a threshold (2026-11-04)

**What changed** (all behind `DBSPNET_STEP_SPILL_ROWS`, off by default; structural path only).
- **D1, a fourth `ZSet` backing.** `ZSetExternalStore` is the abstraction; `BlockedRows` is the one
  implementation: a consolidated, hash-ordered run of blocks. `Count` is exact (one run), `WeightOf`
  probes by hash, enumeration decodes a block at a time with strings copied, so a row a consumer keeps
  does not pin a block. Set algebra on a block-backed set builds through a builder of the same kind;
  a sum with one merges the runs instead of re-hashing; in-place mutation (state, never a builder's
  output in practice) moves it into a managed map first.
  - **The enumerator's hot arms are unchanged.** The external store rides the inline arm: its one
    `object` field holds either the inline set or the external store's enumerator, told apart by a
    bool. The dictionary and chunked arms test exactly what they did.
- **D2, a spilling builder.** `ZSetBuilder` takes a `SpillingRows` store in its one field. It
  consolidates in a managed `ZSetBuilder` up to the threshold, then freezes that chunk into a run of a
  private Z-set `BlockedIndexedTrace` (its ordinary freeze and geometric merge, so S1's spiller writes
  runs past `DBSPNET_SPILL_MIN_MIB` to files and the cache can evict them). `Build` merges every run into
  one (`MergeAllRuns`), so the set's count is exact. Below the threshold it builds the managed set it
  always did. A capacity hint is capped at the threshold, or pre-sizing would allocate the map this
  bounds.
- **D3, formats on streams.** `Stream.DeltaFormat` carries the stream's Z-set block format. The compiler
  sets it in `CompilePlan` (every structural plan node's stream, from `plan.Schema`) and on the outer
  joins' internal join streams, only while the knob is on. Operators build their output through
  `DeltaSpill.Rows/For(_output.DeltaFormat, …)`: map / filter / map-filter / flat-map, inner, shared-right,
  left and full joins (managed and blocked), DISTINCT, rank, TOP-K (both), window aggregate, offset.
  Union and difference need nothing: `+` and `-` follow a block-backed operand.
- **The knob.** `DBSPNET_STEP_SPILL_ROWS=N` freezes a builder's map every N rows; `0` is the forced mode
  (every delta with a format built as blocks, chunks of `DBSPNET_STEP_SPILL_FORCED_CHUNK`, default 4096,
  a test knob). `SpillSettings.UseStepSpill` overrides it in an async context.

**Tests.**
- The suite passes knob off (3,459), forced (546,857 deltas built as blocks, 3.6M rows; a stats dump,
  `DBSPNET_STEP_SPILL_STATS`, proves it is not vacuous), forced at chunk 2, and forced at chunk 2 with S1
  spilling every run into a 1 MiB cache (3,465 each).
- **That last run found a real bug.** `BlockedRows.Plus` adopts the source runs' blocks into a new trace,
  as new `Run` objects. A spilled file lives as long as its *original* run (the spiller tracks it
  weakly), and after the adopt loop neither source was reachable (the JIT ends their lifetime, and stream
  release had dropped the inputs). A sweep then deleted a file mid-merge. Fixed with `GC.KeepAlive` on
  both sources. No unit test reaches it: it needs a GC inside the merge. The forced+S1 suite run is its
  gate.
- `BlockedDeltaTests`: a property test that a block-backed set reads and derives as the managed one
  (400 cases: chunk 1–9, forced and thresholded, every operation above both ways); count and
  cancellation across chunks; knob off is the plain builder; a 600-row fan-out join emits blocks past a
  100-row threshold and a managed delta below it (blocked and managed traces); 600 random-query twins,
  forced at chunk 1–3, equal every tick.
- Four mutants each fail a test: no spilling builder; the enumerator skipping an entry; no final merge;
  the compiler attaching no format.

**Nexmark (`w1profile`, B/ev).** Byte-identical on all ten queries, main against the branch with the
knob off and with it on at 1M rows.

**TPC-DI SF=3 W=12** (di1/di2; gcServer, gcConcurrent=0; views identical in every run, bc345419):

| arm | runs | b1 drain | b1 GC pause | b2 / b3 drain | peak RSS | deltas blocked (rows) |
|---|---|---|---|---|---|---|
| main | 5 | 15.54 s | 3.38 s | 103 / 122 ms | 13.57 GB | — |
| branch, knob off | 5 | 15.48 s | 3.55 s | 90 / 121 ms | 13.30 GB | 0 |
| S1 (spill on, 512 MiB cache) | 5+3 | 16.38 s | 3.9–4.0 s | 132–135 ms | 11.8–12.0 GB | 0 |
| S1 + 1M rows | 5 | 16.75 s | 4.00 s | 147 / 130 ms | 11.44 GB | **0** |
| S1 + 64K rows | 3 | **35.23 s** | 8.38 s | 112 / 132 ms | **14.02 GB** | 606 (61.6M) |
| S1 + forced | 3 | 55.24 s | 11.70 s | 116 / 136 ms | 15.32 GB | 3,974 (82.8M) |

- **Knob off is level with main.**
- **At 1M rows nothing engages at W=12:** no worker's delta reaches 1M rows (the 1M arm is the S1 arm).
- **Where it engages, D1–D3 alone cost time AND memory on TPC-DI:** 64K doubles batch 1's drain and
  raises peak RSS 18%. Not measured yet, so candidates only: every consumer decodes the blocks into
  fresh rows (a chain of N readers decodes N times, and that garbage is what server GC's peak tracks);
  `MergeAllRuns` rewrites every multi-chunk delta once more; and the index operators that consume these
  deltas (D4, not built) still build managed `IndexedZSet`s of the same rows, so the managed copy is
  made anyway, one hop later.

**Extended TPC-DS SF1, W=1, 48 GiB heap cap, S1 on, 1 GiB cache, 1M-row threshold** (xt57; xt56 is the
same run before D1–D3):

| | xt56 (before) | xt57 (D1–D3) |
|---|---|---|
| ticks 0–17 | complete, ~2,235 s | complete, 3,308 s |
| deltas built as blocks by tick 17 | — | 437 (1.25 billion rows) |
| live at tick 18, op 1377 (blocked TOP-K) | 25 GB | **11.2 GB** |
| live after the 21.7M-row fan-out (ops 1380–1391) | 34–37 GB, then the census walk OOMs | not sampled (no 4 GiB step crossed live) |
| furthest op | 1391 | past 1404 |
| peak RSS | 40 GB | 37 GB |
| how it ended | OOM | `IncrementalLeftJoin: oversized per-key cross product 7,222,266 × 1` |

- **Tick 18's fan-out chain now fits.** The 21.7M-row deltas after `BlockedJoinOp` are block runs, and live
  memory before the chain is less than half what it was.
- **It ends on a guard, not memory.** `IncrementalLeftJoinOp.CrossProductGuardRows` (5M) refuses any one
  key's cross product past 5M rows, because materializing it used to OOM. With a spilling output builder
  that reason no longer holds. Whether to lift the guard when the output spills (Feldera has none) is
  open, and so is whether this tick finishes once it is lifted.
- **The chain is much slower:** the left join at op 1397 took 141.8 s (xt56's equivalent took 26.8 s) and
  the Apply ops after it 70–95 s (xt56: 6.6–7.8 s). Ticks 0–17 took 48% longer. The cost is the same as
  TPC-DI's 64K arm (decode per consumer, final merge, managed index copies) and is the next thing to
  apportion.
- **Disk:** S1 wrote 626 GB of spill files by tick 17, with ~92 GB live at once. Spill directories of
  killed processes are not cleaned up: 364 GB of them had piled up in temp from earlier runs.

**Next.** (1) Apportion the in-step cost (decode, `MergeAllRuns`, index copies); the obvious levers are a
k-way-merge enumeration without the final rewrite, and D4 so index ops stop rebuilding managed copies.
(2) Decide on the cross-product guard under spilling. (3) Sweep stale `dbspnet-spill-<pid>` directories
at start.

### 5.16 Where in-step spilling's cost goes, and the cross-product guard (2026-11-04)

**Instrument.** `DBSPNET_STEP_SPILL_PROFILE=1` (`StepSpillProfile`) charges each phase its wall time and the
bytes its thread allocated, exclusive of nested phases; `IvmMultiBatch` prints a `STEPPROF` line per batch.
Times below are summed over the 12 worker threads.

**TPC-DI SF=3 W=12, batch 1, 64K rows** (di3; views identical, bc345419). Knob off allocates 54.9 GiB in the
drain; 64K allocates 174.8 GiB without S1 and 188.9 with it:

| phase | thread-time | allocated | share of the extra 120 GiB |
|---|---|---|---|
| **run merges** (the builder trace's geometric merges + the final merge into one run; less 2.2 GiB of ordinary state merges) | 48 s | **76.6 GiB** | **64%** |
| enumeration (decoding rows for readers) | 26.7 s | 35.3 GiB | 29% |
| chunk freeze (sort + encode) | 25.7 s | 8.4 GiB | 7% |
| chunk adds (the managed map) | 10.2 s | 2.4 GiB | 2% |
| S1 spill writes | 11.4 s | 2.1 GiB | — |

- **Merging is most of it.** `MergeCore` decodes every entry to a `StructuralRow` (key and value) and encodes
  it again. A builder's chunks are equal-sized, so the trace's quarter rule merges them like a binary
  counter: about log2(chunks) passes per row, then one more to make a single run.
- **Re-reading is not the cost:** 68.1M rows decoded for 61.6M built (1.1×). Decoding costs ~540 B/row
  (fresh rows, cells, copied strings).
- **Disk is not the cost:** without S1 the drain is 34.4 s, against 35.2 s with it.

**Lever, in order.**
1. **No merges.** Keep a built delta as its k chunk runs: no geometric compaction in a builder's trace
   and no final merge. Enumeration k-way merges by hash and sums equal rows only on a hash shared by two
   runs, compared with `KeyEquals` (no decode). The count is one pass over the hashes alone. A probe
   checks every run. That removes ~64% of the extra allocation and ~48 s of thread time.
2. **Cheaper decode:** column-wise `KeysAliased` instead of a row-wise copy. It is cheaper, but a row a
   consumer keeps then pins its 60 KB block. Measure the retention first.
3. D4: the index operators downstream.

**The cross-product guard.** `IncrementalLeftJoinOp` threw when one key's left × right exceeded 5M rows
(7739eb8, July: a diagnostic for a TPC-DI OOM, with no test). TPC-DS tick 18 tripped it at **7,222,266 × 1**:
a dimension lookup, whose output is no larger than its input (already in memory), not the coarse-key
cross product the guard was written for. Feldera has no such guard. **Decided:** it trips only on a
*blowup*, a product past the limit and more than 4× the two groups together, and never when the output
builder spills (its memory is bounded by the threshold). The limit is now an internal test seam. A test
covers each case (a 300 × 1 lookup passes, 20 × 20 throws, 20 × 20 into a spilling builder emits 400 block
rows), and dropping either new condition fails it.

### 5.17 Merge-free deltas (2026-11-04, a2e2926)

**What changed.** A spilling builder's trace no longer compacts, and `Build` no longer merges. A built
delta keeps its chunk runs, each with its sorted key hashes beside it (4 B a row, taken before the freeze,
since a spill inside the freeze makes the blocks file-backed).
- **Count:** exact, from one k-way walk over the hash arrays. Blocks are read only for a hash two runs
  share.
- **Readers:** the same walk, decoding entries as they go; a shared hash's entries are decoded and summed.
- **A sum:** concatenates the two sets' parts.
- **Ownership:** runs are read through their owning traces (`BlockedRows.Part`), never adopted into a new
  trace. A spilled file lives as long as its original run object, and holding the owner keeps that run
  reachable and follows a spill's rebind. This removes §5.15's `KeepAlive` hazard by construction.
- `MergeAllRuns` is gone.

**Tests.** The suite passes knob off, and forced at chunk 2 with S1 spilling every run into a 1 MiB cache
(3,466 each). That forced run's exit-time stats did not get written; the SQL and end-to-end subsets in the
same mode built 365K and 104K blocked deltas. The property test now also requires multi-run sets (its
48-row domain makes shared hashes common). Mutants on the tie count and the tie's zero-weight filter
each fail it.

**TPC-DI SF=3 W=12, batch 1, 64K rows** (di4; views identical, bc345419):

| | merged (§5.16) | merge-free | S1 alone |
|---|---|---|---|
| drain | 35.2 s | **24.1 s** | 16.4 s |
| drain allocation | 188.9 GiB | **103.2 GiB** | 55.3 GiB |
| peak RSS | 14.0 GB | 13.4 GB | 11.8–12.0 GB |

The profile has the builder's merges gone (the 2.2 GiB left is ordinary state merging) and the count pass
at 0.07 GiB. **Decoding for readers is now most of what is left:** 39 GiB, ~600 B a row. Chunk sort and
encode is 8.6 GiB.

**Extended TPC-DS SF1, W=1, 48 GiB, 1M rows** (xt58):

| | xt56 (before D1) | xt57 (merged) | xt58 (merge-free) |
|---|---|---|---|
| ticks 0–17 | ~2,235 s | 3,308 s | **2,737 s** |
| allocation by tick 17 | — | 5,746 GiB | 3,589 GiB |
| live at op 1377 / after the fan-out (op 1388) | 25 / 34–37 GB | 11.2 / — GB | **11.6 / 11.4 GB** |
| left join op 1397 / Apply op 1400 | — | 141.8 / 95.4 s | 44.1 / 25.8 s |
| furthest op | 1391 (OOM) | ~1404 (guard) | **1433** |
| peak RSS | 40 GB | 37 GB | 37 GB |

- **The guard (§5.16) passed the 7.2M × 1 lookup**, and live memory stayed at ~11.5 GB through the fan-out
  chain.
- **It ends on a run-file limit:** `OverflowException` in `RunStreamWriter.AppendConcatAsync`, as S1 spilled
  the left join's left trace. Key `PREMIUM` is a giant group of 7.2M rows. A giant group goes to a run file
  as ONE block (§3d), and `RunBlock.Length` is an `int`; this group encodes past 2 GiB. The limit is old:
  a checkpoint of this state hits it too (same `WriteRunAsync`), and a loaded block is one `byte[]`, so a
  single block cannot pass ~2 GiB anyway.
- **Options.** (a) Let a hash span file blocks, as it already does in memory: the writer cuts a giant
  every ~1 GiB, and readers (block index, `Find`, Bloom filter, compaction by `__hash`, RunPins) accept
  adjacent blocks sharing a first/last hash. This is a format change, but it fixes checkpoints too.
  (b) Best effort: the spiller leaves a run with such a span in memory. That unblocks the measurement but
  not checkpoints.

### 5.18 A giant group spans file blocks (2026-11-04, fe18267)

**Why.** TPC-DS tick 18 ended (§5.17) when S1 spilled the left join's left trace: key `PREMIUM` is a giant
group of 7.2M rows, and a giant went to a run file as ONE block, with an `int` length and loaded into one
`byte[]`. In memory a giant's hash already continues from block to block; the file format now does too.

**What changed** (run file format version 4; readers open 3 and 4, and a v3 file never spans).
- **Writers.** A blocked trace's concatenated giant is cut every `RunFile.MaxSpanBlockBytes` (256 MiB; 16 MiB since §5.38), at
  part boundaries, so each file block holds only the giant's hash. Compaction cuts a hash run every
  `MaxSpanBlockEntries` (2^18). `RunStreamWriter` accepts a block that begins with the previous block's
  last hash; the run's group count counts that group once, and each block keeps its own count.
- **Readers.** `RunReader`'s point lookups (weight of a row, the entries of a hash, the group of a key)
  read the whole block range of a hash. `RunColdGroups` sums a key's parts across blocks, preloaded giant
  blocks included. The in-memory `Run.Find` already continued across blocks.
- **Compaction.** A delta entry of a spanning hash that matches nothing in the first base block is carried
  to the next ones and emitted where the span ends. Compacted runs therefore stay consolidated, a
  blocked reader's invariant, while only one base block is decoded at a time.
- **Not changed:** the managed run writer (`RunFile.Cut`) still writes a group as one block, so a managed
  trace's group past ~2 GiB would still overflow. Blocked traces are the default for that state.

**Tests.**
- The suite passes at the default caps, at 8 KB / 16-entry caps (`DBSPNET_RUN_SPAN_BLOCK_BYTES` /
  `_ENTRIES`, so every giant splits), and at those caps with forced in-step spilling and S1 (3,468 each).
  The tiny caps found a bug of mine: `Cuts` dropped the entries before a giant when the cap was below a
  block's entries.
- A new test checks that a giant past a 16 KB cap is several consecutive file blocks holding only its
  hash, that a point lookup returns the whole range, and that it restores exactly into the blocked and
  the managed join. Eight incremental checkpoints then delete giant rows and probe the whole giant; each
  restores exactly into both, and the blocked one's runs are checked consolidated.
- Three mutants each fail it: no split, no carry, a one-block lookup.

**Extended TPC-DS SF1, W=1, 48 GiB, 1M rows** (xt59):

| | xt58 | xt59 |
|---|---|---|
| ticks 0–17 | 2,737 s | 2,744 s |
| live at op 1406 / 1671 | — | 11.5 / 17.1 GB |
| furthest op in tick 18 | 1433 (run-file overflow) | **1794 of 1868** |
| peak RSS | 37 GB | 41 GB |
| how it ended | `OverflowException`, giant block | `OutOfMemoryException`, view freeze |

- **The giant spilled** and the run went 361 operators further, through all 18 left joins of the chain,
  each a 21.7M-row block-backed delta.
- **Where it ends:** the last operators sum three 21.7M-row streams into a **65M-row** delta (op 1794,
  block backed). A view's `IntegrateOp` pushes it as a managed level, and `BlockedIndexedTrace.FreezeRows`
  enumerates it into pooled arrays to sort and encode: all 65M rows decoded and live at once.
- **The lever:** the delta already IS sorted, consolidated Z-set block runs in the trace's own layout.
  Integrating a block-backed delta should adopt its runs, with no decode and no re-encode, given a format
  check (the delta's format and the trace's must encode the same schema). The same applies wherever a
  trace integrates a delta: DISTINCT, and the index operators' inputs (D4).
- Disk: this run left a 208 GB spill directory behind (removed after the run).

### 5.19 A blocked Z-set trace adopts a block-backed delta's runs (2026-11-04, 7a96ef2 + 58874ea)

**Why.** xt59 ended in a view's `IntegrateOp`. The view's blocked Z-set trace pushed a 65M-row block-backed
delta as a managed level, and its freeze decoded every row to sort and re-encode them.

**What changed.**
- **`BlockedZSetTrace.Integrate`** (views and DISTINCT) hands a block-backed delta's runs to the trace
  (`BlockedIndexedTrace.TryAdoptRuns`): no row decoded or encoded.
- **New run objects over the same blocks.** Each keeps its original reachable (`Run.AdoptedFrom`, the
  owner a spilled file lives with), so a GC floor set on the view's run never touches the delta's.
- **Layout check.** The formats must read alike (`ITraceBlockFormat.Adopts`: the same cell kinds and Arrow
  types, column names aside, and no nullable column taken into a NOT NULL one); otherwise the old level
  path.
- **One merge, not a cascade.** More than two adopted runs merge in ONE k-way pass (`MergeMany`, MergeCore's
  grouping for k runs), and the trace then compacts as usual.
  - The first version (xt60) let the trace's pairwise compaction merge a delta's ~65 chunk runs, about
    log2(k) passes, each output spilled.
  - Dead intermediate files are deleted only after a GC collects their run and a sweep runs, so they piled
    up: 518 GB of live spill files filled the disk.
  - A merge cascade inside `Compact` now also spills each output as it is made.

**Tests.**
- Property test (200 cases): a blocked Z-set trace adopting block-backed deltas reads exactly like one
  integrating the same deltas managed (`Current`, `Count`, `WeightOf`), and its runs stay consolidated.
- Layout test: refused into NOT NULL, accepted across renamed columns, and a refused delta still
  integrates correctly.
- The random-query twin must now see adoptions (its blocked DISTINCTs).
- Mutants fail it: adopting all runs but one, and a k-way merge that skips consolidation.
- Suite green knob off, and forced + S1 + 8 KB span caps (3,470 each).

**Extended TPC-DS SF1, W=1, 48 GiB, 1M rows:**

| | xt59 | xt60 (adopt, pairwise merges) | xt61 (adopt, one k-way merge) |
|---|---|---|---|
| ticks 0–17 | 2,744 s | 2,774 s | 2,684 s |
| deltas adopted by tick 17 | — | 37 (152M rows) | 37 (152M rows) |
| the 65M-row view integrate (op 1795) | OOM decoding it | disk full (518 GB of spill files) | **36.9 s** |
| furthest op in tick 18 | 1794 | 1795 | **~1808 of 1868** |
| peak RSS | 41 GB | 41 GB | 42 GB |
| how it ended | OOM, view freeze | `IOException`, no space left on device | OOM in `GroupProject` |

- **The view took the 65M-row delta without decoding it.** Live memory through the fan-out chain stayed at
  ~11.5 GB.
- **It ends in an index operator** (`StatefulOperators.GroupProject`): an `Apply` that turns a Z-set delta
  into a managed `IndexedZSet` for a join or aggregate, here over one of the large deltas after the view.
  Its builder's map pre-sizing exhausted the heap. That is **D4** (§5.14: block-backed `IndexedZSet` deltas,
  produced by the index and exchange-index operators), the next planned increment, and not a regression.
- Disk: 217 GB of spill files were left when this run died (removed). Files of merged-away runs wait for a
  GC; a deterministic delete (reference counting, as Feldera does) is worth doing alongside the startup sweep.

### 5.20 Spilled run files deleted when their last holder lets go (2026-11-05, 0461c08)

**Why.** Before this, a spilled run file was deleted only after a GC found its run object dead and a sweep
ran (every 64 spills). Large, long-lived run objects die in gen2, so on a big heap the files of merged-away
runs piled up (217 GB left by xt61, 518 GB in xt60).

**What changed.**
- **A lease per spilled file** (`RunFileLease`). A trace that lists a run over the file holds it, and
  releases it the moment the run leaves its levels: merged away (`Compact`, `PrepareCheckpoint`), rebound to a
  checkpoint's copy (`Rebind`), or the trace cleared. The file is deleted at once if no other holder is alive.
- **Readers hold it until collected.** A lazy reader that captured runs (`StreamRows`/`StreamEntries` snapshot
  arrays, the checkpoint's list) and a block-backed delta's own trace hold the lease without releasing it.
  Holds are weak references, so a trace dropped whole also frees its files at the next sweep.
- **The owner stays reachable until the reader holds.** A hold is weak, so code that takes runs out of a set and
  then holds them for a reader must keep the set alive in between (`GC.KeepAlive`): the JIT ends a local's life at
  its last use, and a sweep on another thread then deletes the files first (#230, `BlockedRows.GetEnumerator`).
- **Adopted runs hold their delta's lease** (§5.19's `Run.AdoptedFrom` is gone).
- **A tripwire.** A hold on a deleted file throws, so a missed hold fails loudly, not as a missing-file read.
- **Startup sweep.** The first spill in a process deletes the `dbspnet-spill-<pid>` roots of processes that are
  not running. It leaves its own root, roots whose pid is running, and names that don't parse.
- **StreamRelease's scan skips leases.** A lease's delete closure reaches the process-wide spiller; walking into
  it raced with other threads' prunes (18 failures in the forced suite).

**Tests.** No GC between ticks, yet on disk are exactly the files the circuit's traces list. A reader taken
before the merges still reads the merged-away files with every body evicted, and they go once it is collected.
An adopted delta's files outlive the delta. Plus lease and sweep units. Mutants fail them: no hold on adopt, no
hold for readers, no release on merge. Suite green knob off and in forced + S1 + 8 KB span caps (3,475 each).

**Extended TPC-DS (xt62, same settings as xt61):**

| | xt61 | xt62 |
|---|---|---|
| ticks 0–17 | 2,684 s | 2,721 s |
| the 65M-row view integrate (op 1795) | 36.9 s | 37.0 s |
| how it ended | OOM in `GroupProject`, ~op 1808 | the same (`BlockedRows.Merged` into a managed `IndexedZSet`) |
| spill dir left at death | 217 GB | 214 GB |
| lowest free disk | — | 351 GB of 600 (~250 GB of spill at peak) |
| files deleted on release / by sweep | — | 313 / 1,928 (by op 1444) |

- **No time cost, and no disk saving.** About 86% of the deletes still came from sweeps. Most spilled bytes in
  this workload are not runs merged away by a state trace. They are in-step delta chunks, which only a GC can
  free, because nothing yet says when a delta is dead (a sum with another set can keep it).
- **What is unknown.** How much of the ~214–250 GB is live state, live deltas, or dead deltas waiting for a GC.
  The census needs that split before choosing a fix: releasing a delta's files when its stream value is
  released, or nudging a GC under disk pressure.
- **The exit cleanup did not run** when the process died this way; the startup sweep now covers it.
- The run still ends in D4 (§5.19).

### 5.21 What the spill disk holds: a census by holder (2026-11-05, 4eed547, xt63)

**Method.** Every spilled file is classed by its strongest live holder: a state trace that lists the run, else
a block-backed delta's own trace, else a lazy reader. A file with no live holder is *dead*: a sweep deletes it.
Readings come right after a forced full GC (the census's tick-end and per-op points), so *dead* is exactly what
only a GC frees. A sweep follows each reading. xt63 used xt62's settings with a per-op point every 2 GiB; it was
stopped at op 1671 of tick 18 (~4,700 s).

| point | files | state | delta | dead (swept) |
|---|---|---|---|---|
| end of tick 0 | 84 | 24.6 GB | 3.1 GB | 6.0 GB |
| end of tick 8 | 176 | 68.0 GB | 4.9 GB | 5.1 GB |
| end of tick 11 | 237 | 89.4 GB | 2.3 GB | 2.3 GB |
| end of tick 17 | 284 | 92.8 GB | 0.9 GB | 1.6 GB |
| tick 18, op 1269 | 280 | 92.7 GB | 1.2 GB | 0.6 GB |
| tick 18, op 1388 | 396 | 106.2 GB | 8.9 GB | 14.6 GB |
| tick 18, op 1425 | 400 | 128.0 GB | 10.4 GB | 15.0 GB |
| tick 18, op 1671 | 421 | **186.6 GB** | 10.3 GB | 9.0 GB |

- **The disk is state.** Live operator traces list 87–95% of the spilled bytes at every point. Tick 18 adds
  ~94 GB of state between op 1269 and op 1671, the fan-out's joins, aggregates and views integrating 21–65M-row deltas.
- **What a GC alone frees is small.** Dead bytes peak at ~15 GB, and in-step deltas at ~10 GB, in the fan-out.
  Between ticks, a delta's files die by the next tick. Deleting delta files deterministically, or nudging a GC
  under disk pressure, would trim at most ~25 GB from a ~200 GB peak. Not worth the risk of freeing a stashed delta.
- **Next disk lever: compression.** Our run files are uncompressed. Feldera compresses storage batches by default
  (`StorageCompression::Default`; Snappy is the named option). The state's size per row is the other half of the
  question, but this census does not measure it.
- Memory held: live heap ~11–17 GB through tick 18. The run would still have ended in D4 (§5.19).

### 5.22 D4: block-backed indexed deltas (2026-11-05, f351503, xt64)

**What.** `IndexBy`, `GroupProject`, `MapFilterGroupProject` and `StepGroupProject` build their indexed output
through a spilling builder whenever the stream carries a block format. The compiler sets that format for join and
aggregate inputs. Past the step-spill row count (`DBSPNET_STEP_SPILL_ROWS`), the entries freeze into hash-ordered
`compact:false` runs (`BlockedGroups`, the indexed twin of D1's `BlockedRows`):
- The exact group count is a k-way walk over each run's in-memory key-hash array. It reads blocks only for hashes
  that several runs share.
- Readers merge the runs by hash with a priority queue, again over the hash arrays, and decode only the runs that
  hold the current hash. A `GroupFor` probe checks every run.
- A blocked indexed trace that integrates the delta adopts its runs without decoding them (`TryAdoptRuns`, rows:
  false). It takes one or two runs as they are and merges more than two (`MergeMany`).

D4 is off by default and uses the same knob as D1–D3. Nexmark w1profile B/ev is identical with D4 on and off. The
full suite passes with D4 off, and with spilling forced on (chunk 2, spill everything).

**A landmine found by the forced suite.** The first enumerator scanned every run's cursor for each hash and read
the hash from the block body. With many runs and a small block cache, that reloaded spilled blocks O(hashes × runs)
times, and a lazy-restore test ran for two hours. The fix: the in-memory hash arrays with a priority queue (as
D1 already did). Rule: **a multi-run reader must order the runs by metadata, never by block bodies.**

**xt64 (xt63's settings plus D4).**
- **It gets past op 1808.** The `GroupProject` that ran out of memory in xt61–xt62 now finishes.
- **It ends at the next aggregate.** `IncrementalAggregateOp` integrates the D4 delta, `AdoptInto` gets more than
  two runs, and `MergeMany` → `RunBuilder.Flush` runs out of memory (peak RSS 43 GB, heap limit 48 GiB). Blocks
  are bounded by bytes, so no single block is too big. `RunBuilder` holds the whole output run's blocks in memory,
  and the spiller writes them only after the merge finishes (`AfterCompact`). This applies to **every** merge,
  ordinary compaction included. The adopted delta was simply the first merge whose output was bigger than the
  free heap.
- **Cost.** Through tick 17, allocation was +45% (5,226 GiB vs 3,610) and step time +12% (2,995 s vs 2,666 s). The
  reason: indexed deltas above 1M entries now freeze and spill on ticks that fit before. In tick 18 the heap is
  lower at the same ops (25 GB vs 42 GB at op 1500).
- Spill disk peaked at ~157 GB at op 1433, a mix close to xt63's.

**Next.** The output of a merge has to stream to disk: a run builder that writes each flushed block to a spill
file once the run outgrows a budget, keeping only lazy block handles. Merge output is then bounded by a block
rather than a run, for compaction and adoption alike. Without it, any run bigger than the heap ends the batch,
whatever the deltas do. Compression (§5.21) comes after, because it shrinks bytes on disk but not resident merge
output.

### 5.23 Merge output streams to its spill file (2026-11-05, a04fed2, xt65)

**What.** A `RunBuilder` whose run goes into a trace's levels (both freezes, `MergeCore`, `MergeMany`) hands its
blocks to a spill file (`IRunSpiller.BeginRun` → `StreamedRunFile`) once they pass the spill threshold
(`DBSPNET_SPILL_MIN_MIB`, default 10, Feldera's `min_spill_size`). It hands over the blocks made so far, then each
block as it is flushed. The run comes back file-backed, with no rewrite by `AfterCompact`. A chain of blocks that
a spanning hash continues is held until the hash ends, and written as one file block, as `SpillRun` writes it. The
building trace holds the lease *before* the file is registered: otherwise a sweep, even one on another worker
thread, can delete it in between.

**xt65.** Same pace as xt64, and a lower heap through tick 18. It still ran out of memory in the op-1809
aggregate's `MergeMany`, now while decoding one hash's entries into a list. That led to §5.24.

### 5.24 Giant groups, a leak in §5.23, and tick 18 completes (2026-11-05, 08f2c7e, 786304f, 6f32916, xt66–xt70)

**Value-hash order (08f2c7e).** Runs now keep each key's entries in canonical order: together, by ascending value
hash. Freezes sort each group; a merge's small path sorts its consolidated output. `MergeCore` and `MergeMany`
share one per-hash step:
- A hash with at least `GiantGroupEntries` (64K) entries across the tied runs is counted from the hash arrays
  alone (past one block only when the hash spans blocks).
- Before merging, a check on cursor copies confirms that each run holds the hash as one key, the same in every
  run, with decoded value hashes never decreasing.
- If so, the runs are merged k-way by value hash, holding only one value hash's entries at a time. If not, the
  merge falls back to the in-memory path, and a counter records it.

The sink writes a giant chain in pieces of at most 64 MiB. Nexmark w1profile B/ev is identical on all 10 queries.
xt66 did 364 giant merges with 0 fallbacks, but still ran out of memory in op 1809, now on the *small* path.

**Finding what fills the heap (xt67, xt68).**
- `dotnet-gcdump` cannot snapshot this heap on .NET 10: it fails, or stops at a 10M-object cap (322 MB of tens of
  GB). The tool is the in-process census: `XT_CENSUS_AT_OPS=1801,1808` forces a live reading and a full
  `StateCensus` after those ops (about 40 s each).
- The census's per-op reading re-armed at `max(heap, live) + step`. The heap figure includes garbage, so after a
  70 GB reading at op 1433 no reading was taken for the rest of the tick. It now re-arms at `live + step`, and
  unforced readings come at least 30 s apart.
- xt68: live is 11–15 GB through tick 18, and 15.3 GB going into op 1809. Operator state is 10.9 GB after ops 1801
  and 1808: partitioned rank 3.6 GB, aggregates 1.4 GB, then joins and views. Op 1809 alone fills the 48 GiB heap.

**The leak (786304f).** `StreamedRunFile` kept every written block's body until `Finish`, to wrap them as cached
lazy blocks at the end. So a streamed merge still held its whole output in memory. Each written block now becomes
a `LazyTraceBlock` at once, its body admitted to the block cache, which evicts past its budget. Only the pending
chain waits. A test drives the sink with a one-byte cache: every appended block but the pending one is collectable
before `Finish`.

*Wrong turn, for the record:* I suspected that values with `string` cells hash differently from their decoded
`Utf8String` form, which would break the value-hash order. They can't: `BlockWriter` casts every VARCHAR cell to
`Utf8String`, so an encoded value never holds a `string`.

**xt69: tick 18 completes.**
- All 1,868 ops ran. The tick-18 step took 4,624 s, 616 s of it in GC pauses. Peak RSS was 42 GB, and spill disk
  went to about 330 GB (230 GB free at the low point).
- Op 1809 took 261 s, and live went from 15 to 36 GB: the aggregate's 28.6M-row output delta is a managed Z-set of
  about 21 GB. Op 1815 is the same, at 35 GB live. **That is the next pressure point:** aggregate output should go
  through a block-backed builder, as join and index outputs already do.
- The run then ran out of memory in the server's `/wait` reply. `OutputStats` asks each view for its row count,
  and `BlockedZSetTrace.Count` materialized the whole view to count it. **Fixed (6f32916):** `CountRows` streams
  the runs (consolidated by hash, floors applied) and folds in the managed levels, which a freeze bounds.

**xt70: batch 1 completes and validates.** These are xt69's settings plus the driver's validation: a fresh DuckDB
replay of the sources and a full recomputation of every model, compared by `EXCEPT ALL` with floats rounded to 10
decimals. The driver reported `status: completed` (`run_batch` sets `failed` unless validation passes) after
7,783 s: 19 ticks and 96 output views, tick 18 in 4,492 s, peak RSS 42 GB, at least 172 GB of disk free. **The
extended TPC-DS batch that motivated this arc (issue #2) now runs within a 48 GiB heap, and its result is correct.**
Next: block-backed aggregate output deltas (ops 1809/1815 hold about 21 GB live each), then run-file compression
(spill disk peaked at about 330 GB).

### 5.25 A blocked aggregate's output rows build as blocks (2026-11-06, fa7274f, xt71)

**What.** The structural aggregate emitted a managed `ZSet<(key, aggregate)>`, which a `MapRows` then flattened
into one row of group key plus every aggregate. The map's output already went through a block-backed builder
(D3), but the tuple delta in between did not. In xt69 that delta was op 1809's 28.6M rows, about 21 GB live.
With in-step spilling on and the aggregate's trace as blocks, the flatten now runs inside
`IncrementalAggregateOp`, and its rows go through the output stream's `DeltaSpill` builder.
- **The rows' format is their runtime layout** (group key, then every aggregate the plan collects), not
  `plan.Schema`, which the compiler's comment says can be narrower. A format narrower than the row fails the
  new test (mutant); on the queries tried, `plan.Schema` happened to be the full width.
- **The circuit keeps its shape.** Removing the map op shifted operator indexes and changed the snapshot's plan
  fingerprint, so a checkpoint written by a blocked aggregate no longer restored into a managed one (the forced
  suite caught it in `Checkpoint_RestoresLazily_AndContinuesExactly`). A `FusedSlotOp` now sits in the map's
  slot. It passes the rows through and fingerprints as the `ApplyOp` it replaces (`IFingerprintIdentity`).
- Knob off, nothing changes: Nexmark w1profile B/ev is identical on all 10 queries. Suites pass normal (3,484)
  and forced (3,484). Mutants caught: never fusing, a plain builder in the fused op, a narrower format, no slot.

**xt71 (xt70's settings plus fa7274f): batch 1 completes and validates**. The driver reports `status: completed`
after 7,720 s (xt70: 7,783 s).

| | xt69/xt70 | xt71 |
|---|---|---|
| live after op 1809 (aggregate) | 36.0 GB | **15.3 GB** |
| live after op 1815 (aggregate) | 35.3 GB | **15.5 GB** |
| peak live in tick 18 | 36.0 GB (op 1809) | **15.6 GB** (op 1812), the level going in |
| heap after op 1809 / 1811 (incl. garbage) | 69.6 / 78.4 GB | 33.4 / 35.8 GB |
| op 1809 / op 1810 | 261 s / 18 s (the map) | 264 s / below the log threshold (the slot) |
| ticks 0–17, tick 18 done | 3,018 s, 7,511 s | 3,020 s, 7,452 s |
| peak RSS, spill disk peak, min free | 42 GB, ~330 GB, 172 GB | 45 GB, 312 GB, 178 GB |

- **Tick 18 no longer grows live memory.** Every op after 1808 runs at the 15–15.6 GB that the state takes going
  in. The two aggregates' deltas were the last managed copies of tick 18's big outputs.
- **Peak RSS did not fall** (45 vs 42 GB). It is garbage: the highest heap readings are at ops 1433 (an `Apply`,
  70.6 GB) and 1823 (a left join, 67.8 GB), and live never passes 15.6 GB. Under server GC with a 48 GiB hard limit,
  RSS follows how much garbage the GC lets build up, not the live set. Bounding it is a GC-settings question
  (§3c, §3i), separate from what the engine holds.
- Time is unchanged. The fused aggregate saves the map's 18 s and a second pass, which is within run-to-run noise
  at this length.

**Next.** Spill disk (312 GB peak) is now the largest resource the batch uses: run-file compression (§5.21).

### 5.26 Run files compress each block whole, with zstd level 1 (2026-11-06, bff1bfd, xt72–xt73)

**What we measured.** xt72 reran batch 1 with a sampler that hard-linked random spill files as they appeared:
120 files, 40.7 GiB of blocks, every layout the batch spills. Each block's record-batch message was compressed
whole, as Feldera compresses a block. Ratios are identical in both runtimes; speeds are .NET 10 on the M4, one
thread, with tiering off so the JIT does not muddy them (`DOTNET_TieredCompilation=0`).

| codec | ratio | compress MB/s | decompress MB/s | the 312 GB peak becomes |
|---|---|---|---|---|
| Snappy (Feldera's default) | 3.01 | 2,990 | 5,801 | ~104 GB |
| LZ4 | 3.25 | 1,610 | 6,813 | ~96 GB |
| zstd −1 | 3.68 | 1,364 | 4,053 | ~85 GB |
| **zstd 1** | **4.97** | 1,050 | 2,207 | **~63 GB** |
| zstd 3 | 5.06 | 827 | 2,306 | ~62 GB |
| Brotli q0 / q1 | 4.26 / 4.62 | 1,151 / 676 | 873 / 833 | |
| Deflate (through `DeflateStream`) | 3.45 | 822 | 1,196 | |
| Arrow IPC per-buffer LZ4 / zstd | 2.40 / 4.33 | | | |

- **zstd 1 is the pick.** It keeps about 40% more off the disk than Snappy, and the disk is what we are saving.
  Level 3 costs 25% more CPU for under 2% more ratio. Brotli and Deflate lose on ratio and on decompression.
  The widest layout (a fact row, 16% of all bytes) compresses 11.6×; timestamp-heavy rows compress least (1.6×).
- **Whole blocks, not Arrow's per-buffer compression.** Per-buffer zstd compresses less (4.33×), and a compressed
  Arrow message no longer takes `TraceBlock.TryParseHeader`'s fast path.
- **zstd ships in .NET 11** (`ZstandardEncoder`/`ZstandardDecoder`, span to span). On .NET 10 we use
  ZstdSharp.Port, behind the same span-shaped calls, so the switch changes no byte on disk.

**The cost is CPU on the step thread.** The batch writes 1.15 TB of spill over its life (`spilled_mib`), almost
4× the disk peak. Compressed inline at 1,050 MB/s, that is about 1,100 s on a 7,785 s batch. Spill writes are
synchronous on the step thread (`RunSpiller.AfterCompact`, the streamed run sink), but the batch runs one worker
on a 14-core machine and blocks are independent.

**What changed.**

- **Run format 5.** Each index entry gains the block's message length and codec (36 bytes, from 28), so a block
  is stored raw or compressed block by block. A reader still opens versions 3 and 4 (every block raw). Block-set
  manifests (§3g) are version 2 for the same two fields, and still read version 1. (Superseded 2026-12-10:
  run format 6 and block sets 3 add content checksums, and older versions are refused; persistence.md,
  "Content checksums".)
- **`BlockCompression`.** zstd at `DBSPNET_RUN_ZSTD_LEVEL` (default 1) with per-thread contexts;
  `DBSPNET_RUN_COMPRESSION=none` turns it off. A block under 256 bytes, or one that does not shrink, is stored raw.
- **`RunStreamWriter` compresses in parallel and writes in order.** A block appended as its message is
  compressed on the thread pool. Up to `MaxInFlight` blocks (cores − 2) and 256 MB are in flight before an append
  waits for the oldest. Its index entry reaches the caller through a callback once it is written, so the callers
  that read `Index[^1]` after each append (the spill writer, the streamed run file, backing blocks, block sets)
  now take the entry from the callback.
- **The writer waits for a compression synchronously; it never awaits one.** Awaited, the rest of the write moved
  to a pool thread. That thread's last work item, the write's state machine, then stayed reachable while the
  thread sat idle, and it pinned the blocks the callbacks had built, and through them their files. The spiller
  test caught it as two spill files that outlived their program.
- **A giant block streams through a zstd frame** (`AppendConcatAsync`). It is never built in memory, raw or
  compressed.
- **Reads decompress straight into the block's array:** the lazy block fault, both on local files and other
  stores, and the reader's block decode. Compaction copies a stored block as stored, with no decode and no
  recompression. Blocks written from a record batch (`RunFile.WriteAsync`, `AppendAsync`: the managed traces'
  checkpoints and compaction's merged blocks) stay raw. A run with compressed blocks is no longer a plain Arrow
  IPC stream, as Feldera's files are not.

**Tests.** Seven in `RunCompressionTests`:
- a streamed run is compressed and reads back byte for byte, on local and in-memory stores;
- with compression off, blocks are stored raw;
- a giant block streams through the compressor;
- a run can mix codecs block by block, and compaction's copy keeps each block as stored;
- blocks that finish compressing out of order are still written in append order;
- a version 4 run still reads.

The streamed-run memory test now allows the compression window.

Suites pass with compression on, off (`DBSPNET_RUN_COMPRESSION=none`), and in the forced spill mode with each
(3,491 every time). Mutants caught: a decoder that ignores the codec (64 failures) and a block-set manifest that
drops the codec (8, the window stores). Nexmark does not spill, so its hot path is untouched.

**xt73 (xt71's settings plus bff1bfd): batch 1 completes and validates, with a quarter of the spill disk.**
The driver reports `status: completed`, which `run_batch` only does when validation passes.

| | xt72 (raw) | xt73 (zstd 1) | |
|---|---|---|---|
| spill disk peak (`spill_disk_peak_mib`) | 311,711 MiB | 73,588 MiB | 4.24× smaller |
| bytes written to spill (`spilled_mib`) | 1,151,926 MiB | 298,855 MiB | 3.85× smaller |
| batch duration (`duration_s`) | 7,785 s | 8,800 s | +1,015 s, +13% |
| tick 17 / tick 18 done at | 3,008 / 7,517 s | 3,299 / 8,468 s | |
| tick 18 live heap | 15,538 MiB | 15,565 MiB | unchanged |
| peak RSS | 44.8 GiB | 40.6 GiB | |

- **The disk saving is what the samples predicted.** The peak shrank 4.24×, against 4.97× on the sampled
  blocks. Blocks written from record batches (compaction's merged blocks; see What changed) stay raw, and so do blocks
  under 256 bytes. That is why the bytes written shrank less (3.85×) than the peak did.
- **The time cost is about the size the inline estimate gave (~1,100 s), even though compression now runs in
  parallel.** This is one run of each, and it is not apportioned. Candidates are decompression on block faults
  (every faulted spilled block now decodes at ~2.2 GB/s) and spill writes that do not go through
  `RunStreamWriter`'s parallel window. If the cost matters, LZ4 is a one-line change (6.8 GB/s decode) and
  would keep about 96 GB of the 312.
- xt72's minimum free disk (178 GiB) included 41 GB of sample hard links, so the two runs' free-disk minima
  (xt73: 445 GiB) are not comparable. As in xt72, the run's spill directory outlived the test host and was
  deleted by hand (80 GB).

**xt74 (xt73 with `DBSPNET_RUN_COMPRESSION=lz4`): LZ4 trades disk for time, as the samples said.** LZ4 is a
third codec: the LZ4 block format for a block, an LZ4 frame for a giant block streamed from its parts (codec 3).
Batch 1 completes and validates.

| | raw (xt72) | LZ4 (xt74) | zstd 1 (xt73) |
|---|---|---|---|
| spill disk peak | 311,711 MiB | 111,980 MiB (2.78×) | 73,588 MiB (4.24×) |
| bytes written to spill | 1,151,926 MiB | 442,828 MiB (2.60×) | 298,855 MiB (3.85×) |
| batch duration | 7,785 s | 8,155 s (+370 s, +4.8%) | 8,800 s (+1,015 s, +13%) |
| tick 17 / 18 done at | 3,008 / 7,517 s | 3,111 / 7,862 s | 3,299 / 8,468 s |
| tick 18 live heap | 15,538 MiB | 15,575 MiB | 15,565 MiB |

- Against the samples, LZ4 shrank the peak a little less than predicted (2.78× against 3.25×), as zstd did
  (4.24× against 4.97×): the raw-written blocks dilute both.
- **Per GB of disk saved, zstd's time is not much dearer.** LZ4 saves 200 GB of peak for 370 s, and zstd saves
  238 GB for 1,015 s, so zstd's last 38 GB cost about 645 s. Each arm is one run.
- **The default stays zstd 1.** Disk is the constraint this arc exists for. LZ4 is there for when time matters
  more (`DBSPNET_RUN_COMPRESSION=lz4`). Tests: the round-trip and giant-block tests now run for LZ4 too (10 in
  `RunCompressionTests`), and the suite passes with LZ4 as the default and in the forced spill mode (3,494).


### 5.27 Twelve workers: what grows with W, and three fixes (2026-11-06, xt75–xt81)

**The question.** ivm-bench runs DbspNet at `DBSPNET_WORKERS=12`. Every run so far (xt70–xt74) was W=1. xt75
reran batch 1 at W=12 with xt73's settings (48 GiB heap cap, spill on, step threshold 1M rows, zstd).

**W=12 is 3.2× faster through tick 17 (1,039 s against 3,299 s) and runs out of memory in tick 18.** Every W=12
run so far fails there (cap 48 GiB; CI's container gives .NET about 90 GB, which this 64 GB machine cannot test):

| run | change | ticks 0–17 | tick 18 |
|---|---|---|---|
| xt75 | W=12, xt73's settings | 1,039 s | OOM at 1,448 s, op 1689 |
| xt76 | step threshold ÷ 12 (83k rows) | 1,251 s | OOM at 1,536 s, same op and stack |
| xt79 | every run spills, freeze ÷ 12 | 1,062 s | OOM at 1,480 s, same op |
| xt80 | spill-aware exchange (fix 1, 2) | 1,186 s | OOM at 1,799 s, op 1691 |
| xt81 | + streamed group count (fix 3) | 1,166 s | OOM at 1,480 s, in a block load |

**What grows with W, at the end of tick 17** (state census, xt77 against xt78):

| | W=1 | W=12 |
|---|---|---|
| live state | 7.4 GB | 13.7 GB |
| blocked traces (left/inner join, view, aggregate, distinct) | ~1.1 GB | ~6.2 GB |
| ordered partition stores (TOP-K, rank) | 4.0 GB | 5.5 GB |
| resident blocks / managed entries | 0.5 GB / 0 | 4.0–4.5 GB / 2.5M |

The two thresholds that let a trace's state leave memory are per trace: a run under `DBSPNET_SPILL_MIN_MIB`
(10 MiB) never spills, and a trace keeps up to `DBSPNET_TRACE_BLOCKS_FREEZE` (65,536) managed rows. W=12 has
twelve times the traces at a twelfth of the size each, so far more stay under both. xt79 forced both down and
the baseline went back to W=1's (blocks 515 MB, managed 0), but tick 18 still failed: the baseline is real but
not what kills tick 18. Feldera's thresholds are the same per-batch kind, but it switches them by memory
pressure (RSS against `max_rss`: 0.85 moderate spills every merge, 0.90 high every insert, 0.95 critical every
step batch); that is the fix for the baseline, and is not built.

**What kills tick 18 is skew through an exchange.** An exchange (op 1687) repartitions 21.6M rows on a key with
about three values: three workers receive about 7.2M rows each. At W=1 there is no exchange and those rows are
built as blocks past the threshold.

1. **The exchange was not part of in-step spilling** (`ExchangeOp`). It listed every input row (materializing a
   block-backed input) and gathered into a plain builder. Now the output inherits the input's block format; a
   block-backed input splits into one spilling builder per destination, and the gather spills past the
   threshold. Spill off: the path is unchanged. Test: two block-backed shards all routed to worker 0 (W=4, 12)
   stay blocks and equal the union; the plain gather fails it.
2. **A block-backed delta's enumerator did not hold its files** (`BlockedRows.GetEnumerator`). Every consumer
   so far also held the set through its stream; fix 1's gather enumerates a bucket nothing else references, and
   a sweep deleted its files mid-read (the forced suite caught it: 7 parallel tests, "Could not find file").
   The enumerator now holds its runs' leases, as a trace's lazy readers do. Test: only an enumerator left, the
   set collected and swept, it still reads every row, and the files go once it is collected; without the hold
   both cases fail.
3. **Counting a group-by delta's groups built every group a key hash spans runs for** (`BlockedGroups`). The
   skewed key spans every 1M-row run, so the count materialized three 7.2M-value groups at once, with every
   block body pinned (`At` returned a list). `At` now streams, and the count reads a key whose entries all have
   one sign as non-empty without building it; only a key with both signs is summed. Test: a key cancelled
   across chunks, a one-signed giant key and a mixed key that survives; counting mixed keys as non-empty fails
   it (the randomized test did not: random adds almost never cancel a whole group across chunks).

Suites pass default and forced (3,499).

**Still open.** xt81 fails while loading a block (an allocation at the limit, not one structure): worker 0's
live heap through tick 18 is 25–30 GB against W=1's 15.5 GB, and managed entries reach 9M. Candidates: the
per-trace baseline (memory pressure, above), the downstream consumer of the skewed group-by (each worker
enumerating a 7.2M-value group), and server GC's twelve heaps under a hard cap. `BroadcastExchangeOp` and
`ExchangeIndexOp` still gather managed.

### 5.28 S3: spill thresholds that follow memory pressure (2026-11-06, design)

**Why.** §5.27 left two things at W=12: twelve times the traces, each under the per-trace thresholds
(`SPILL_MIN` 10 MiB, `FREEZE` 65,536 entries), keep ~5 GB more of baseline in memory than W=1. Tick 18 then
runs out of room on top of it. xt79 showed that forcing the thresholds down for the whole run brings the
baseline back to W=1's, but that costs every run. Feldera keeps its thresholds where they are until memory is
short, then moves them (§5.1). This section builds that S3 (§5.3), with the knobs of §5.5.

**The signal: the GC heap in use, not RSS.** Feldera measures RSS against `max_rss`. Under a .NET hard limit,
RSS and the committed heap both climb toward the cap between full collections: that headroom is what server
GC is for. Measured that way, a healthy run would read Critical half the time. The measure here is the heap
still in use after the most recent collection of any kind: `GCMemoryInfo.HeapSizeBytes - FragmentedBytes`.
After a gen0 or gen1 collection it still counts gen2 garbage, so it overstates and never understates. That
errs the same way RSS does, only less. The limit is `DBSPNET_MEMORY_LIMIT_MIB`, or else
`TotalAvailableMemoryBytes`, which is the hard limit when one is set and otherwise physical memory or the
cgroup's.

**Cadence: every collection, not a 1 s timer.** Tick 18 allocates gigabytes a second, so a 1 s sample is
stale before anyone reads it. A finalizable sentinel object re-registers itself on every collection (the
`Gen2GcCallback` pattern, minus the gen2). Its finalizer recomputes the level once per GC, on the finalizer
thread. Hot paths read one static `int`, so a per-row check costs one load.

**Levels and hysteresis are Feldera's.** Low below 85% of the limit, Moderate below 90, High below 95, then
Critical (`DBSPNET_PRESSURE_LEVELS`, default `85,90,95`). Low and Moderate follow the raw level. High holds
until the raw level falls to Low. Critical holds until it falls to Moderate or below. Each entry into High or
Critical from below bumps a **pressure epoch**.

**What each level changes.** Each row is Feldera's table (§5.1) mapped onto our three knobs:

| level | runs written to files (`RunSpiller`, merge and freeze outputs, §5.9/§5.23) | managed entries before a trace freezes (`BlockedIndexedTrace.Push`) | in-step delta chunks (`SpillingRows`/`SpillingGroups`, §5.15/§5.22) | window write-back (§5.8) |
|---|---|---|---|---|
| Low | ≥ `SPILL_MIN` (10 MiB) | `FREEZE` (1 since 2026-11-28, every insert; 65,536 before, design-tpcdi-batch1.md §7c) | `STEP_SPILL_ROWS` | ≤ `WINDOW_WRITEBACK` (1 GiB) |
| Moderate | **all** | `FREEZE` | `STEP_SPILL_ROWS` | as Low |
| High | all | **every insert** (`DBSPNET_PRESSURE_HIGH_FREEZE`, default 0), and **every managed level pushed** once per epoch | `STEP_SPILL_ROWS` | **dropped at every step end** |
| Critical | all | as High | **`DBSPNET_PRESSURE_CRITICAL_STEP_ROWS`** (default 65,536) when that is lower | as High |

- **Moderate is Feldera's "merge outputs all", widened to freezes.** We have one spill hook for both
  (`AfterCompact`), and a freeze's run is what Feldera calls an inserted batch.
- **High's push is Feldera's `memory_pressure_epoch`.** Feldera wakes its merger threads to write every
  in-memory batch. Our traces belong to their worker thread, so nobody else may freeze them. Instead, each
  `RootCircuit` keeps weak references to the state traces (`Compacts`) that took a managed level since its last
  push. At its next operator boundary, if it last pushed in an older epoch, it freezes them all on its own
  thread. Each worker has a dedicated thread (`ParallelCircuit`) and one replica per circuit, so the owner is
  the one stepping. A delta's private trace is never registered, so a dead delta is not kept alive.
- **Waiting workers relieve too** (added after xt82's first half, below). A worker parked at an exchange
  barrier, or at the end-of-step rendezvous behind a skewed peer, waits in 100 ms slices
  (`PressureRelief.WaitRelieving`) and runs its boundary check between them. A timed-out `SignalAndWait`
  withdraws its signal, so the retry is the same rendezvous. It's the worker's own thread with none of its
  operators running, so it may freeze its traces.
- **Critical has a floor, not Feldera's "all non-empty".** Feldera's unit is a whole batch. Ours is a
  builder's managed chunk, so freezing every non-empty chunk would mean a run per row. The floor is the trace
  freeze size, as a knob. It acts only where in-step spilling is on (`STEP_SPILL_ROWS` set, a format
  attached).
- **Not changed by pressure:** the block cache budget (Feldera doesn't change its cache either), the
  window promotion sizes, and backpressure (Feldera's is counted in batches, §5.1).

**Knobs** (all read once at start, overridable in an async context for tests):

| knob | default | |
|---|---|---|
| `DBSPNET_PRESSURE` | `on` | `off`: the fixed thresholds only. `low`/`moderate`/`high`/`critical`: pin the level (a forced suite run uses `high` and `critical`) |
| `DBSPNET_MEMORY_LIMIT_MIB` | `TotalAvailableMemoryBytes` | the limit |
| `DBSPNET_PRESSURE_LEVELS` | `85,90,95` | Moderate, High and Critical, in % of the limit |
| `DBSPNET_PRESSURE_HIGH_FREEZE` | 0 | managed entries a trace keeps at High or above (0: freeze every insert, as Feldera) |
| `DBSPNET_PRESSURE_CRITICAL_STEP_ROWS` | 65,536 | the in-step chunk at Critical |

**Default on.** This follows Feldera's default (policy: adopt Feldera's assumptions by default). Below 85% of
the limit nothing changes, so runs that never come near the limit (Nexmark, TPC-DI with no cap) see one int
load per insert and per delta row. The host logs the limit, the levels, and every level change (with the
used bytes), so a run's log shows when pressure acted.

**Tests.** The hysteresis table, and the raw level from used bytes and limit, as pure functions. Pinned
levels change behaviour: Moderate spills a run under `SPILL_MIN`; High freezes on one insert; an epoch bump
pushes every listed trace's managed level at the next operator boundary, once, and only at High or above
(an idle join already freezes on its empty tick, §3.2), and leaves a delta's trace alone; Critical
freezes a delta chunk at the floor. Each test fails with its threshold left at Low. A forced suite run with
`DBSPNET_PRESSURE=high`, and one with `critical`, must give the same results as default.

**Measure.** xt82 = xt81's setup (W=12, 48 GiB cap, step spill 1M, spill on, cache 1 GiB) with pressure on.
Question: does tick 18 fit? Log the level changes and the census next to xt81's.

### 5.29 xt82: pressure acts, and tick 18 still does not fit (2026-11-06)

xt82 = xt81's setup (W=12, 48 GiB `GCHeapHardLimit`, server GC, step spill 1M rows, spill on, cache 1 GiB),
with §5.28 at its defaults (98c3a7d).

| | xt81 | xt82 |
|---|---|---|
| ticks 0–17 | 1,166 s | ~1,170 s (tick 18 starts at 1,172 s) |
| furthest op in tick 18 | 1671 | **1733** |
| out of memory at | 1,480 s | **2,471 s** |
| managed entries in tick 18 | 9.06M throughout | 9.06M → **0** (op 1681 on) |
| live at the last census | 25.0 GB | 26.6 GB |
| peak RSS | 44 GiB | 44 GiB |

- **The level moved 74 times**, all within tick 18 (ticks 0–17 stayed Low). It was Moderate from about 42 GB in
  use, High from about 45 GB, and Critical four times, at 46.9–48.7 GB. Every High ended at Low within seconds:
  a collection freed garbage. The hysteresis was never what held a level.
- **The push did the work, but late.** 17 pushes froze all 9,058,761 managed entries. Until op ~1680 there were
  none, though the level reached High several times. The busy worker sat inside one long operator, and the
  other eleven were parked at an exchange barrier, so none of them reached a boundary while High lasted. Fix,
  built after xt82 and not yet measured at scale: a parked worker waits in 100 ms slices and checks between them
  (`PressureRelief.WaitRelieving`, §5.28). It would have pushed at the first High, around op 1657.
- **What still fails is not state the thresholds move.** At the last census live is 26.6 GB, nothing is managed,
  resident blocks are 3.6 GB, and the cache is 1 GiB. The last level reading is Low (29.4 GB in use). The run
  died in an allocation burst inside ApplyOps that emit ~2M-row outputs over and over. The heap swung between
  38 and 69 GB between collections (`GC.GetTotalMemory`), and an OOM came while live was half the cap. So the
  remaining gap is allocation rate against what server GC's twelve heaps can reclaim under a hard limit, not
  live bytes.

**Next candidates, not tried:** the GC configuration under the cap (`GCHeapCount` below 12, `GCConserveMemory`,
regions; CI's container gives ~90 GB, not 48); what op 1731/1733 builds per output row (a managed builder per
2M-row chunk); and whether step spill at 1M rows is too coarse at W=12, where a chunk is per worker. The barrier
fix is unlikely to move xt82's failure, since everything was pushed by op 1681.

### 5.30 A restart point before tick 18, and what a restore leaves behind (2026-11-07)

Ticks 0–17 take ~1,170 s of each ~2,470 s W=12 run. To iterate on tick 18 alone, the census harness can
checkpoint after a chosen tick and exit (`XT_CHECKPOINT_AT_TICK`, with `DBSPNET_SNAPSHOT_DIR` and
`DBSPNET_STATE_LAYOUT=runs`); a later run deploys against an APFS clone (`cp -c`) of that directory and restores
before tick 18. `ProgramRunner.AfterTick` now fires after the tick's source cursor advances, so a checkpoint
taken there resumes at the next tick; the harness offsets its tick numbers by the restored tick.

- **Smoke (checkpoint after tick 2):** 8.7 s to save 6.6 GB. The restored run resumes at `ext_account_profile`
  (xt82's tick 3), and step times match (tick 3 109 s vs 103 s, tick 6 3.5 s vs 3.1 s).
- **A bug the save found.** The first save after tick 17 ran out of memory. A checkpoint rewrites a spilled run
  into its own store by reading each block from the spill file, and `AppendChainAsync` handed each body it read
  back to be bound to the checkpoint's copy at commit. Until commit, every spilled body of the circuit was held:
  ~67 GB uncompressed at tick 17. Now only a body that was already in memory is handed back; one read from a
  file is left to the cache (`RunSpillerTests.A_checkpoint_of_spilled_runs_holds_none_of_their_bodies`, which
  fails without the fix). The fixed save takes 22.5 s and writes 19 GB. Production checkpoints with spill on
  hit the same path.
- **The control (xt83-ctl: today's code, restored after tick 17) is not faithful.** It ran out of memory at
  tick 18 op 1994/2222 (`ExchangeIndexOp`, 15.7 s, live 46.7 GB: live-bound), not at xt82's op 1733 (an
  allocation-rate failure at 26.6 GB live). At every matching op it is 10–14 GB leaner:

  | op in tick 18 | xt82 live | xt83-ctl live |
  |---|---|---|
  | start | 17.0 GB | 0.9 GB (op 436) |
  | 1528 | 20.8 GB | 10.4 GB |
  | 1669 | 27.5 GB | 19.4 GB |
  | ~1733 | 26.6 GB | 12.9 GB (op 1735) |

  Its pushes came at about the same point (managed 8.1M → 4 by op 1725; xt82: op 1681), so the barrier-wait
  relief (§5.28) does not explain the difference. Time per op is about the same (op 1733 at 1,136 s after
  restore; xt82 1,292 s after tick 17).

**What this means.** A restore keeps the state and drops ~16 GB that xt82 carries into tick 18: resident
blocks (4.5 GB), managed entries (2.5M), and ~10 GB more. (§5.31: most of that ~10 GB is state a restore
leaves lazy, not state the run does not need; ~4–5 GB of it was empty dictionary capacity, now released.)
That ~10 GB is itself the cheapest lead: whatever the restore does not rebuild, the live run could drop. Until it is identified,
the restart point answers "does this change help tick 18 after op 1733" (the control's op 1994 failure,
live-bound) but not "does tick 18 fit" in a run that did not restore. Next: a state census at the end of tick
17 (`XT_STATE_CENSUS_TICK=17`) in a save run, against the same census right after a restore.

### 5.31 What a restore leaves behind: empty window-store capacity (2026-11-07)

**Census.** `XT_STATE_CENSUS_TICK=17` (a forced compacting GC, then `StateCensus` and `BlockResidency`) at
the end of tick 17 in a save run (xt84-save), against the same census right after a restore
(`XT_CENSUS_AFTER_DEPLOY=1`, xt84-restored):

| | end of tick 17 | right after restore |
|---|---|---|
| live | 16,958 MB | 597 MB |
| reached by the walk | 13,066 MB | 322 MB |
| block cache | 1,024 MB | — |

Charged by the walk at the end of tick 17:

- `PartitionedRank` 4.2 GB: `_accum` (managed rank state, 1.2 GB in 32.8M objects; a restore leaves it lazy),
  `_window` 0.5 GB, `_store` 2.5 GB.
- `PartitionedTopK` `_store` 3.0 GB.
- Blocked traces' resident in-memory runs ~4.9 GB, managed levels ~1 GB, window aggregates' `_small` 0.3 GB.
- ~2.9 GB beyond the cache that the walk does not reach (statics), not yet identified.

So most of the gap is residency, state the live run holds in memory and a restore reads back on demand, not
garbage. The exception was in the two stores: `Entry<StructuralRow, SortedDictionary>[]` and
`Entry<StructuralRow, List>[]` arrays of 1,092 MB each under TOP-K, 901 MB each under rank, and
`Int32[]` buckets of 369 and 306 MB. Each had zero entries. `OrderedPartitionStore` keeps a write-back
cache (`_small`) and a queue (`_pending`) of partitions, bounded by `WindowWriteBackBytes` (§5.8). It
empties both with `Dictionary.Clear()`, which keeps the capacity, so one huge tick leaves arrays sized for
it in every replica's store for the rest of the run. The byte estimate the budget reads counts entries, not
capacity, so it saw none of the ~4–5 GB.

**Fix.** Emptying either dictionary now trims it when its capacity is above 1,024
(`OrderedPartitionStore.Release`). Test: `WindowWriteBackBudgetTests.A_dropped_cache_releases_a_huge_ticks_capacity`
(20,000 partitions in one tick, budget 0: both capacities must be ≤ 1,024 afterwards and the unbounded twin's
≥ 20,000, then five more ticks with matching digests); without the trim it fails with capacity 36,353.
Suites pass default and forced.

**xt85 (a full W=12 batch 1, xt82's setup, with the fix).**

- At the end of tick 17, live is 11,989 MB, against 16,958 MB: −5.0 GB. Walked is 8,081 MB, against 13,066 MB.
- In tick 18 it passes op 1733, where xt82 failed (live there 20.8 GB, against 26.6 GB), and runs out of
  memory after op 1994/2222 (`ExchangeIndexOp`, 40.5 s, live 48.0 GB, pressure Critical). That is where the
  restored control xt83-ctl failed (46.7 GB). Wall 3,350 s, peak RSS 43 GiB, spill on disk 35 GB.

**What this means.** The live run and the restored run now hit the same wall, so the tick-17 restart point
stands in for tick 18 from here (~27 min to op 1994 instead of ~54). Op 1994 is live-bound: ~27 GB more live
appears during one exchange. Next: a census right after ops 1984, 1993 and 1994 in a restored run
(`XT_CENSUS_AT_OPS`) to see what holds it.

### 5.32 The fused exchange-and-index gathered managed (2026-11-07)

**Why.** Op 1994 is an `ExchangeIndexOp`: a W>1 shuffle fused with the re-index a join or aggregate reads.
At W=1 the same plan is a `GroupProject`, whose index is D4's spilling builder (`DeltaSpillGroups`, §5.22).
The compiler attaches the consumer's block format to the indexed stream either way, but `ExchangeIndexOp`
ignored it: it split a block-backed input by listing every row into managed buckets, then gathered its
column into a plain `IndexedZSetBuilder`. A skewed key puts most of a large delta on one worker, all managed.
§5.27 made the plain `ExchangeOp` spill-aware; its fused siblings were left (§5.27 "still open").

**Fix.**
- `ExchangeIndexOp` splits a block-backed input into one spilling builder per destination
  (`ExchangeBuckets.SplitSpilling`, now shared with `ExchangeOp`; each builder comes from the delta's own
  store, `NewBuilder`, so it needs no stream format), and gathers through `DeltaSpillGroups.For(output format)`.
  A spilled bucket (`ExchangeBuckets.SetBucket`) is enumerated as a set; `Items` reads only list buckets.
- `ExchangeIndexStepOp` (the W>1 `StepGroupProject`) gathers through the same builder. Its split stays
  managed: mapped rows have no block format.
- Not changed: `ExchangeIndexJoinOp` (its indexes are internal to the join) and `BroadcastExchangeOp`.

Test: `BlockedDeltaTests.An_exchange_index_keeps_a_block_backed_delta_as_blocks` (W=4 and 12, with and
without a pre-step): two block-backed shards all routed to worker 0, past a 100-row threshold, must come out
as a `BlockedGroups` delta equal to the managed index of their union. With the plain builder back, the
`ExchangeIndexOp` cases fail, and so do the `ExchangeIndexStepOp` cases.
Suites pass default, forced, and forced at Critical (3,535).

**The census that pointed here (xt86, restored, `XT_CENSUS_AT_OPS=1984,1993,1994`).** Right after op 1984
(also an `ExchangeIndexOp`, feeding an aggregate) live is 27.2 GB, but the state walk reaches 4.4 GB: ~22 GB
is in flight (deltas and exchange buckets), not operator state. (That run's forced census fired once per
replica, twelve walks under the hook's lock, and stalled op 1993 for ~20 min; the hook now fires once per op.)


**xt87 (restored after tick 17, with the fix).** Op 1994 takes 22.2 s (40.5 s in xt85) and no longer holds
the heap; tick 18 runs on to op 2064/2222, the next `ExchangeIndexOp` (63.5 s, live 26.4 GB), then out of
memory during op 2068 (an `ApplyOp` emitting ~1.5M-row chunks, heap 60–76 GB between collections, RSS at the
48 GiB cap). Wall 1,836 s; peak RSS 47 GiB. The harness logged only the outer stack; it now logs each distinct
inner stack (`INNER xN`).

**xt88 (the same restored run, inner stacks and a census after ops 2064 and 2067).** It gets further than
xt87: past op 2068 to op 2152 (`IntegrateOp`, live 43.3 GB), then out of memory in a later `ExchangeIndexOp`
while its split's spilling builder freezes a chunk (`SharedArrayPool.Rent` in `FreezeRows`, three workers),
the allocation that happened to fail, not the holder. The census is the finding: after op 2064, live is
28.8 GB and the walk reaches 5.9 GB; after op 2067, 27.8 GB against 6.1 GB. The walk covers operators and the runner
but, it turned out, not the streams' current deltas: its streams pass counted each `Stream` object and never
entered it. Nor closures (delegates) or statics. So ~22 GB is in-flight deltas, closures or statics.

- **xt89** (a whole-heap `dotnet-gcdump` after op 2064, `XT_GCDUMP_AT_OPS`, `XT_GCDUMP_EXIT=1`) failed in op
  2064 before the dump, again in the split's spilling builders. That was a flaw of this section's split: one
  builder per destination, each holding up to a whole step chunk (1M rows) managed before it freezes, so up to
  W chunks per worker where D2 promises one. Each split builder now freezes at its share
  (`ZSetExternalStore.NewBuilder(capacity, parts)`, `DeltaSpill.Rows(…, parts)`): test
  `BlockedDeltaTests.An_exchange_split_shares_one_step_chunk_across_its_destinations` (400 rows over four
  destinations under a 120-row threshold: every 100-row bucket must be block backed; without the share all four
  stay managed).
- **xt90** dumped after op 2016, but on .NET 10 `dotnet-gcdump` falls back to lossy buffering and stopped at
  10M objects (270 MB of a ~25 GB heap): no use at this size.
- The census then entered each stream's current delta (xt91, xt92): with hundreds of millions of rows in
  flight, its visited set ran out of memory itself, at 48 and at 56 GiB. It now walks closures (delegates'
  targets, `(closures)`) and the static fields of the engine's assemblies (`(statics)`), and *estimates*
  the streams instead (`StateCensus.Streams`): each distinct stream's current value, its entry count, whether
  it is block backed, and a deep size sampled over 256 entries and extrapolated.

### 5.33 Stored views kept each tick's delta managed (2026-11-07)

**xt93 (restored, census after ops 2016 and 2063).** Closures hold 7 MB and statics 1.1 GB (the block
cache's ring, which is accounted). The streams hold the rest: 26,892 streams, 162M entries after op 2063,
only 53 block backed. Every large one is a stored view's delta, in pairs: the `ApplyOp` that produces a
view's rows and the view's `IntegrateOp` (`IntegratedView`), with equal counts. The integrate op passes the
delta through, so each pair is one set counted twice; halved, the estimate is ~20 GB, the gap the census
could not account for. The largest are views finished long before op 2063 (op 1863 5.8M rows ~2.6 GB, op
2015 6.2M ~2.1 GB, op 1552 5.8M ~1.0 GB, then ops 1018, 732, 2038, 845…): each lives to the end of the tick
because the view handle pins its integrate op's input (§3b) for the sink, which reads `LastDelta` after the
step. The pin keeps a *managed* set: a view's producer is a pointwise `ApplyOp`, which never builds through
D2, so a view's whole tick of output stays in memory. xt93 itself went on to op 2174 of 2222 before running out
of memory (wall 3,688 s; at 56 GiB it had headroom the 48 GiB runs do not).

**Fix.** The integrate op keeps the delta itself instead of pinning the stream (the input's managed value is
released like any other). Past a threshold (below), with a blocked view, it re-stores the delta as block runs
(`DeltaSpill.Rows` over the view's format) before integrating; the view adopts the runs (§5.19), so the rows
are encoded once either way, and the kept delta is spillable. Below the threshold, and with the knob off, the
delta is the managed set it was. Test `BlockedDeltaTests.A_stored_views_kept_delta_is_block_backed_past_the_threshold`
(300 rows under a 100-row threshold must be kept block backed and read as the delta, the view as the sum; 50
rows and the knob off stay managed); without the re-store it fails.

**xt94 (restored, the fix at the step chunk's threshold).** Live after op 2064 fell only from 28.8 GB (xt88)
to 24.9 GB, and the run ran out of memory in op 2082 (`IncrementalLeftJoinOp`, a `HashSet` sized for its
delta). The threshold was wrong: the census sums twelve replicas, so op 1863's 5.8M rows are ~480k a worker,
under the 1M-row step chunk, and most views never re-stored. The step chunk bounds one builder's managed
peak; kept deltas add up over the tick, so their floor is now the Critical chunk (65,536 rows). The runner
logs `kept_spilled` (deltas re-stored, and their rows) on each `OPLIVE` line.

**xt96, xt97 (the 65,536-row floor).** 167 deltas (57.7M rows) re-stored and xt96 reached op 2146, but live
*rose* (op 1994: 25.3 GB against ~19–21 GB). xt97's census after op 1994 says why: every view stream is still
managed (`external=0/12`), and the integrate ops' own state is 13.6 GB. The re-store built through the
ordinary spilling builder, which freezes only a full step chunk, so a delta under 1M rows came back as a
managed *copy*: each kept delta was held twice until the original was released. The re-store now builds always
blocked (the remainder freezes on build). Test
`BlockedDeltaTests.A_kept_delta_under_one_step_chunk_is_still_block_backed` (65,546 rows under a 1M-row step
chunk must be kept block backed); with `alwaysBlocked: false` it fails, and the first test did not see it
because its rows were past its own chunk.

**xt98 (restored, kept deltas block backed).** 173 deltas (59.0M rows) re-stored. Live after op 1994 is 14.3 GB
(19–25 GB before), after op 2064 16.5 GB (25–29 GB). Tick 18 runs to op 2171 of 2222, the furthest under the
48 GiB cap, and runs out of memory there: six workers in `IncrementalLeftJoinOp.Step`, allocating the set of
touched keys (`HashSet(dl.GroupCount + dr.GroupCount)`). Live there is 24.3 GB but the heap before the
collection is 82.6 GB at Low pressure: what is left is allocation between collections, not held state.
Wall 2,781 s.

### 5.34 Outer joins' touched-key set, and a parallel view's first count (2026-11-07)

**The outer joins' touched keys.** `IncrementalLeftJoinOp` and `IncrementalFullJoinOp` collected every key
of both deltas into a `HashSet` sized for both before visiting them: xt98's six failing workers were
allocating it. They now visit the left delta's keys, then the right's not on the left
(`TouchedKeys.Of`): each key once, no set. Without the test (a key on both sides visited twice), 65 join
tests fail. The first version tested membership with `ContainsKey` and then probed the left group again:
on a block-backed left delta that doubled the probes, and op 1693 (a left join) took 81 s and 68 s in xt99
and xt100 against 34.6 s in xt98. `TouchedKeys.Of` now yields each key with its left group: a left key's
group as the enumeration gives it (no probe), a right key's one probe as both the test and the group.

**xt99 (restored, the above).** Tick 18 completes: op 2222 at 3,087 s, live 9.6 GB at the end of the tick,
peak RSS 47 GiB. Live after the busiest ops stays 16–27 GB; the heap between collections reaches 62–84 GB.
Then, still in batch 1, the run runs out of memory *after* the step: the engine's statistics
(`DbspNetEngine.OutputStats`) read each view's `RowCount`, and a parallel view's first count formed the whole
view (every shard's rows decoded into lists, then summed into one set) to count it. A count is kept current
from each tick's delta only once it has been read, and batch 1's ticks run under one wait, so a full run
reads it for the first time here too: this is the end of batch 1 at W > 1, not a restore artifact (W = 1
counts its one shard's trace in place, §5.24).

**Fix.** `BlockedIndexedTrace.CountRowsAcross(traces)` counts the rows whose weight summed over the shards
is non-zero, by one hash-ordered merge of every shard's runs (the shards are replicas of one operator, so
their runs share one layout and order), plus a dictionary of rows not yet frozen (which a freeze bounds).
A row split across workers counts once, a row that cancels across them not at all. `RowCount` uses it
whenever every shard is held as blocks. Test
`BlockedDeltaTests.A_count_across_shards_sums_each_rows_weight_without_forming_the_view` (three shards with
overlapping, cancelling and pending rows, against the sum's count); it fails if the pending rows are dropped,
and if each shard is streamed by itself (a split row counted twice).

**xt100 (restored, the count fixed, the doubled probe still in).** Out of memory at 635 s, just past op 1693,
in `ZSet.Plus` (a key's left group plus its delta, `IncrementalLeftJoinOp`), with 7.7 GB live but RSS 45 GiB:
the heap between collections swings up to ~44 GB at ops 1689–1696, and whether a run survives this stretch
varies (xt98 and xt99 did).

**xt101 (restored, one probe per key).** Op 1693 takes 43.9 s (xt98 34.6 s). Out of memory at 665 s, again just
past op 1693, in that left join's trace adopting its delta's runs (`MergeMany` loading lazily restored blocks).
Through ops 1650–1700 live stays 8–10 GB in all four runs; what differs is RSS at op 1693: 35–39 GiB in xt98
and xt99, which went on, and 42–45 GiB in xt100 and xt101, which did not. The failure here is the heap's swing
between collections, not held state, and it is not deterministic from run to run.

### 5.35 Ops 1680–1705: one join key per worker, decoded and encoded again at every step (2026-11-07)

**Lazy left groups (xt102).** The left join read each touched key's old left group from its trace and
formed the new one (`oldL + dlK`) before choosing a branch. On a coarse key that is millions of rows
decoded from blocks and copied again, and the common branch (still matched, no right-side change) uses
neither. Each branch now reads `oldL` only where it needs it (matched with a right delta, gained a match,
lost one). `IncrementalFullJoinOp` is unchanged: its case analysis needs the emptiness of both left
groups. Test `IncrementalLeftJoinTests.A_matched_key_with_no_right_change_does_not_copy_its_left_group`
(a 100k-row group, one new row: the step allocates under 8 B a row of the group; the eager version
allocated 3.46 MB and fails). Fourteen join tests fail if `oldL ⋈ drK` is skipped on the wrong condition.
xt102 (restored) **completed tick 18 and batch 1**: 3,246 s, live 9.2 GB at the end of the tick,
peak RSS 47 GiB. Op 1693 took 47 s.

**Per-op allocation.** The census harness now logs `OPALLOC` (each worker's allocated bytes per
operator, ≥ 512 MiB) and, with `XT_DESCRIBE_OPS=from-to`, `OPDESC` (each operator's streams and
delegates). Tick 18 allocates 7,138 GiB. Ops 1680–1700 come to ~560 GiB summed over workers. Their shape
repeats every ten ops: an exchange (1687, 1697) hashes on the next join's key, which has three values, so
three workers take 7.2M rows each and the other nine none. Two filters (1688, 1689) read the exchange's
output, a `GroupProject` (1691) indexes it, and a left join (1693, 1703) finds one key with 7.2M left rows
and one right row. The left delta is block backed (`BlockedGroups`). A temporary probe in the join gave
each phase's allocation on a hot worker:

| op 1693, one hot worker | xt103 | xt107 | xt108 |
|---|---|---|---|
| per-key loop (combine, output builder) | 19.5–20.7 GiB | same | same |
| output `Build` | 0.6 GiB | same | same |
| left trace `Integrate(dl)` | 16.6–17.8 GiB | 11.7–12.5 GiB | 5.2–5.5 GiB |
| whole op | 37.5–39.9 GiB | 31.8–33.8 GiB | 25.3–26.7 GiB |

**The integrate is a giant merge.** The trace adopts the delta's runs (§5.19), and with more than two
runs it merges them in one k-way pass (`MergeMany`), which for one key is `TryMergeGiant`. That pass
decoded every value twice: once to check that each run is in value-hash order, and once to merge by
value hash. Then it encoded every value again. Three changes:

1. The order check reads each entry's stored value hash (`ITraceBlock.ValueHash`), not its decoded row.
2. The merge copies entries whole. A new `ITraceBlockFormat.Copy` (`BlockWriter.Copy`, the key-only
   `Gather` of §3h generalised to every column) builds a block from (source block, index) pairs without
   decoding, carrying the value hashes over. `RunBuilder` gains a copy mode for one hash, so that hash's
   blocks hold only it, as before. A value is decoded only where entries from two runs share its value
   hash, to sum equal rows; the survivor is copied from one of its entries with the summed weight.
3. A delta's spilled blocks keep their value hashes. The bodies of a 7.2M-row delta are written to files
   and evicted long before the merge reads them, and a body reloaded from a file had no value hashes, so
   the first `ValueHash` decoded the whole block to compute them. `LazyTraceBlock.KeepValueHashes` holds
   them (4 B an entry) when the cache drops the body, for a block-backed delta's own runs only (a trace
   that does not compact; a delta dies with its tick). A giant group's chain, written to the file from
   its parts and never concatenated in memory, is seeded with the parts' hashes.

Change 1 alone moved nothing on xt105 (17.4 GiB): change 3 was the reason. Tests:

- `BlockedDeltaTests.A_giant_groups_merge_checks_value_order_without_decoding_values`: merging one key's
  60k values across six runs allocates 0.44× one decode of every value. It was 1.24× with only change 1,
  and 2.08× before; the test requires under 1×.
- `A_giant_group_merges_streaming_and_runs_stay_in_canonical_order` (the property test of §5.24) now runs
  the copying merge. It fails if tied entries are copied without summing, or if a sum's weight is dropped.
- `RunSpillerTests.A_spilled_deltas_blocks_keep_their_value_hashes_when_evicted`: every body is evicted
  as it is admitted; adopting the delta recomputes no value hash. With the kept hashes ignored, it
  recomputes 14.

The giant joins earlier in the tick gain too: a 2M-row giant integrate at t ≈ 51 s went from 8.9 GiB to
5.9 GiB. Those merge the adopted run into the trace's older run pairwise, and the trace's own runs
(which compact) keep no hashes, so their reloaded blocks are still hashed by decoding.

**The skewed exchange's gather.** Each source splits its block-backed share into one spilling builder
per destination (§5.32), so a hot worker receives twelve block-backed buckets. It then decoded every row
into one more builder and encoded it again: 13 GiB on each hot worker at op 1687. `ExchangeOp` now sums
block-backed buckets of its format as the union of their runs (`ExchangeBuckets.GatherBlocked`,
`BlockedRows.Union`), merged only when read, and adds any managed buckets through a builder. Op 1687 on a
hot worker went from 13 GiB to 3 GiB (most of that is now its own split). Test
`BlockedDeltaTests.An_exchange_gathers_spilled_buckets_without_decoding_them` (two overlapping block-backed
shards, with cancelling rows, and a managed one, at W = 4 and 12); it fails with the union disabled.

**What is left.** The join's per-key loop is ~2.8 KB a row: each left row is decoded, combined with the
right row into a new structural row, hashed into the output builder and encoded at its freeze. The
filters and projections in this stretch (1688, 1689, 1691, 1696) cost 10–13 GiB each on a hot worker for
the same reason. A filter over a block-backed delta could copy its surviving entries instead of building
them again (its input is consolidated, so its output needs no dictionary). That and the loop are general
structural-row costs, not specific to this stretch.

**xt109: the whole restored batch 1 on 8b2470c.** It completes again with all 21 views reported (wall
3,278 s against xt102's 3,246 s, inside noise; peak RSS 47 GiB both). Tick 18 allocates 6,712 GiB against
xt102's 7,138 GiB (−6%), and ops 1680–1705 together 581 GiB against 706 GiB (−18%). Op 1693 takes 38.8 s
against 47.2 s. The rest of the tick is unchanged, and the largest allocators are now at its end (ops
2153–2177: aggregates, a left join and an exchange-index of 80–385 GiB each), which this section did not
touch.

### 5.36 Ops 2153–2177: a rolling eligibility view, decoded and built again row by row (2026-11-08)

After §5.35, the largest allocators of the restored tick 18 (xt109) are at its end: ops 2153–2175 are
one view, `fact_engagement_status_channel_eligibility_28d_rolling_hist_12m` (ops 2176 on are its 7-day
twin). It reads `int_hist_unpivoted_28d`, a three-way `UNION ALL` of ~65M rows in tick 18. It aggregates
them twice (`COUNT(DISTINCT)` and two `SUM`s by eleven columns; `SUM`s over a `SELECT DISTINCT`), left-joins
the two on eleven columns (three by `COALESCE`, a residual), and keys each row by
`MD5(CONCAT_WS('-', COALESCE(TRY_CAST(c AS TEXT), ''), ...))` over eleven columns. There is no skew:
each worker holds ~2.4M rows. The cost is per row, ~36 KB per unpivoted row across the stretch, with
2154 (aggregate, 385 GiB), 2171 (left join, 359 GiB), 2153 (exchange-index, 252 GiB) and 2174 (the MD5
projection, 157 GiB) the largest.

**The instrument.** The census hook now prints each op's view (`OPDESC ... view=`; operators keep the
view they were built for) at the first step, so a restored run names a stretch in seconds.
`Scratch/RollingEligibilityRepro` compiles the two views as a W = 12 program over synthetic rows of the
same columns, with the xt run's spill settings (`XT_MICRO=1`, step spill 100k). It allocates ~39 KB per
unpivoted row, and its ops rank as production's; an allocation trace (EventPipe `AllocationTick` with
stacks) totalled by leaf frame apportions it. About 40% was `TraceBlock.Cell`: decoding cells into boxed
values and `Utf8String`s. By mechanism: trace merges decoding and encoding rows (~19% of the step),
operators decoding a spilled delta row by row (~19%), a spilled delta's groups resolved to name their
keys (~13%), probes of old groups (~8%).

**Each group read once.** The aggregate walked `delta.Keys`, which for a block-backed delta resolves
every group (values and all) to name its key, then probed `delta.GroupFor(key)`, decoding the group
again. It now enumerates (key, group) pairs. `TouchedKeys` (the left and full joins, §5.34) also
hands back each key's right group: probed for a left key, as enumerated for a right-only one (the join
probed the right delta again for it). Tests `An_aggregate_reads_a_block_backed_deltas_groups_once`,
`A_left_join_reads_a_block_backed_right_deltas_groups_once` (no probe of the delta;
`BlockedGroups.ThreadProbes`).

**Merges copy entries.** §5.35's copying merge was for a giant group only; every other hash was decoded,
consolidated and encoded again. `MergeHash` now copies (`BlockedIndexedTrace.CopyMerges`, on): a hash one
run holds is consolidated and canonical there, so its entries are copied as they are, no row read unless
a floor needs the key; entries of a hash several runs hold are decoded to sum equal (key, value) entries,
and each survivor is copied from its first entry with the summed weight, in canonical order. `RunBuilder`
cuts copied entries into blocks by the same rules as decoded ones (block entries at a hash change, byte
budget, spanning hashes), and keeps its mode across a flush. `BlockWriter.Copy` carries value hashes only
when every source holds them: a trace block reloaded from a file has none, and computing them would decode
the block. Tests `A_merge_copies_entries_rather_than_decoding_and_encoding_them` (30k keys over six runs:
0.28× the decoding merge's allocation), `A_copying_merge_sums_entries_several_runs_hold` (property test,
cancelling entries, canonical order); the floored path is covered by `BlockedTrace_BehavesLikeTheManagedTrace`.

**Surrogate keys in one buffer.** Each `CAST(x AS TEXT)` built a .NET string, its UTF-8 copy and a
`Utf8String`; `CONCAT_WS` took them in an `object[]` and copied them into its result, which `MD5` hashed.
A `CONCAT_WS` with a literal separator now compiles each argument to write its text into a per-thread
`Utf8TextBuffer` (`BuiltinScalarFunctions.FusedConcatWs`, on): a cast to text of an integer, float, date,
boolean or string formats into it as the cast formats (invariant culture; `yyyy-MM-dd`; `True`/`False`),
a failing `TRY_CAST` rolls back to NULL, a `COALESCE` writes its first non-NULL argument, anything else
is evaluated and copied. `MD5` of such a `CONCAT_WS` hashes the buffer, allocating only the digest.
Decimals and timestamps keep their cast and are copied. Tests `FusedConcatWsTests`: the same rows as the
runtime form over every argument shape and edge values (NaN, infinities, −0.0, extreme dates and
integers, empty and non-ASCII strings, nested `CONCAT_WS`, a column separator), a failing `TRY_CAST`,
and the eleven-column key at 0.08× the runtime form's allocation.

**In the stand-in** (W = 12, 2.85M unpivoted rows; per-op allocation):

| op | before | after |
|---|---|---|
| first aggregate (2154) | 17.6 GiB | 12.0 GiB |
| second aggregate (2162) | 8.8 GiB | 5.2 GiB |
| left join (2171) | 21.0 GiB | 16.1 GiB |
| MD5 projection (2174) | 10.2 GiB | 5.1 GiB |
| the two views' integrals | 5.7 GiB | 1.7 GiB |
| step (less the harness's own profile reads, ~20 GiB) | ~83 GiB | ~59 GiB (−29%) |

Each change was mutation-checked: its test fails with it undone.

**What is left** is the general structural-row cost: each operator decodes its spilled input row by row
into boxed cells and builds its output rows again (the exchanges' splits, the projections and filters, the
join's per-group lists and builders for groups of one or two rows), and a probe of an old group decodes it.

**The restored run on 9c98731 (xt111, xt112) did not complete.** Up to where it failed, the changes held:
op 2140 81.0 → 24.3 GiB, 2154 385 → 288 GiB, 2162 162 → 81 GiB, 2159 113 → 100 GiB (2153, 2157, 2158 are
the operators' own row-by-row decoding, unchanged). xt111 then ran out of memory at op 2170 (an exchange
index freezing a chunk), xt112 at op 1693 (the giant left join's integrate loading a spilled block). A
census hook now measures live bytes after chosen operators, once every worker has stepped them
(`XT_LIVE_AT_OPS`, a forced compacting GC; `XT_LIVE_EXIT`), and `DBSPNET_COPY_MERGES=off` turns the
copying merge off. With it off and on (xt114), and on the pre-§5.36 engine (2d50551, xt115), the restored
run holds 20–23 GB live after op 1683 and runs out of memory in op 1693 alike. So §5.36 did not cause
this: the giant joins at ops 1683–1703 are fragile at 48 GiB on the old engine too, and xt102 and xt109
completing was luck. (xt109's 8.9 GB at op 1693 was sampled when the first worker finished it, not the
last; the samples are not comparable to the fixed-point measure.) What holds the 20 GB at op 1683 is
the next question.

### 5.37 The giant joins' peak: a skewed key's left group, streamed (2026-11-08)

§5.36's restored runs fail at the giant left joins (ops 1683–1703) on the old engine as well. The
in-process census after op 1683 (§5.36 probes) settles where the memory is: operator state 7.1 GB and
stream deltas 3.1 GB, ~10 GB as before; but live once all twelve workers have stepped the next operator
is 18–23 GB. The difference is the working memory of operators still running on other workers, chiefly
the three hot workers' joins running at once. (A full `dotnet-dump` after op 1683, 42 GB, cannot be read
on macOS: ClrMD's Mach-O reader fails on it; nor can ClrMD snapshot its own process there.)

`Scratch/GiantJoinPeakProbe` measures one hot join: a W = 2 program, 2M left rows of one key and one
right row, with the xt run's spill settings (set through the environment: a test's `AsyncLocal`
overrides do not reach worker threads started before them). Sampling live with forced GCs every ~100 ms,
the hot worker's join rose ~2.7 GB above where it started; the left delta's group, resolved into a
managed Z-set as `TouchedKeys` enumerates it, is 2.1 GB of that (1,130 B a row, measured alone). At 7.2M
rows a hot worker held ~8 GB of it, three workers at once.

**The change.** Enumerating a block-backed delta (`BlockedGroups`) hands out a giant group streamed
(`StreamedGroup`; `DBSPNET_STREAM_GIANT_GROUPS=off` to A/B): a hash whose entries, counted from block
metadata alone (the blocks it fills whole), reach `GiantGroupEntries`. Every run holds the hash as one
key, its values in ascending stored value hash (as freezes and merges write them), so a k-way walk by
value hash yields the group's rows in order, decoding only the entries it yields and summing entries of
equal value hash (decoded) where several share one. The exact count is one such walk at creation that
decodes only those ties; the walk also checks the key and the order, and a group that fails is resolved
as before. A point lookup (the residual join's `WeightOf`) materializes the group once. The join's
common branches only enumerate it.

In the probe, the hot join's peak live went from 3.91 to 1.93 GiB (its rise from ~2.7 to ~0.7 GB).

Tests: `A_streamed_giant_group_reads_as_the_managed_one` (property test over skewed adds in 4-entry
blocks: rows, count, lookups, sums, negation), `A_streamed_giant_group_decodes_none_of_its_rows_until_read` (60k rows, this thread's allocation: 2 KB against 15.7 MB; was
8.9 KB held against 30.8 MB materialized by GC.GetTotalMemory, which other tests disturb), `A_left_join_over_a_streamed_giant_group_matches_its_twin`
(W = 2, plain and residual: unmatched, gaining a match, cancellations, losing it, against an unspilled
twin), `A_giant_group_out_of_value_order_is_resolved_not_streamed` (an adopted run in descending value
hash). Mutants caught: ties not summed, lookups wrong, count off by one, streaming off, order check off.

**xt118 (296f18a, restored from `ckpt-xt83-save`, W = 12, 48 GiB heap): batch 1 completes.** Tick 18
allocates 6,087 GiB against xt109's 6,712 (−9.3%), most of it §5.36's cuts now measured whole: ops
2135–2190 2,559 → 2,111 GiB (op 2171, the eligibility left join, 359 → 288; op 2174 157 → 80; op 2177
96 → 68; op 2162 162 → 98). Wall 3,328 s against 3,279 (noise). Ops 1680–1705 allocate as before (577
against 581 GiB): streaming the giant group saves its ~1.1 KB/row materialization in flight, not much
allocation. Live sampled *between* ops is about unchanged (21.6, 19.1, 19.0 GB after ops 1684, 1694,
1704, against 18–23 GB in xt114/xt115), as expected: the group is transient within the join's step, so
the probe cannot see the peak it removes. What changed is that the three hot workers' joins no longer
each hold a materialized 7.2M-row group at once (~8 GB each), and the run passed op 1693, where
xt114/xt115 ran out of memory. One completion is not proof against a nondeterministic failure (xt99 and
xt109 completed before it too), but the margin it removes is the one measured. End-of-batch live 11.7 GB
(xt109 10.5).

**xt119 (296f18a, full batch 1 from scratch, W = 12, 48 GiB heap): out of memory late in tick 18.**
It passed everything that had stopped full runs before: the giant joins (ops 1683–1703), op 1994 (xt85's
wall) and ops 2153–2170, and it allocated like xt118 up to there (ops 1680–1705 577 GiB, op 2171 261 GiB
against xt109's 359). It failed at t = 3,732 s in op 2171, the eligibility left join
(`ResidualOuterJoin.Pairs` → `ZSetBuilder.Add` → `SpillingRows.FreezeChunk` → `BlockedIndexedTrace.FreezeRows`),
on the one worker of twelve that had not finished it. That op is not skewed: every worker emits ~2.39M rows
and allocates ~24 GiB in it. The full run carries more between ops than the restored one (live 29.8–33.4 GB
after ops 2168–2170, against 26.2–29.9 GB in xt118; cf. §5.30), so twelve workers' concurrent working memory
in op 2171, including each worker's managed output chunk (up to `DBSPNET_STEP_SPILL_ROWS` = 1M rows,
held while it freezes), no longer fits. Wall to the failure 3,733 s, peak RSS 46 GiB, spill 65 GB.

**The step-spill chunk, A/B (xt120, xt121; restored, same binaries, `XT_GC_TIMELINE=30000`).** A new
census hook, `XT_GC_TIMELINE=MIB`, logs every collection that leaves at least MIB in use (heap less
fragmentation, the pressure monitor's measure), and every gen-2 one, as a `GCUSED` line.

| | xt120: 1M rows (default) | xt121: 262,144 rows |
|---|---|---|
| Batch 1 | out of memory, op 2170, t ≈ 2,170 s | completes, 2,276 s (xt118: 3,326 s) |
| Most in use after a full GC | 34.3 GB | 30.7 GB |
| Most in use after any GC | 48.1 GB (t = 1,741 s, Critical) | 45.4 GB (t = 225 s, High) |
| Collections leaving ≥ 30 GB | 660, 190 of them gen 1 | 406, 30 of them gen 1 |
| Tick 18 allocation | — | 7,139 GiB (xt118: 6,087) |
| Peak RSS | 47 GiB | 44 GiB |

xt120 failed where xt118 (same settings) passed, in an exchange-index's chunk freeze
(`SpillingGroups.FreezeChunk` → `BlockedIndexedTrace.Freeze` → `ArrayPool.Rent`). Live after full GCs
was 24–26 GB just before it, and the pressure monitor read Low: between full collections each gen-1 GC
promoted 4–6 GB of chunk-lived data into gen 2, and the heap filled in seconds, faster than a level
measured once per collection moves. A quarter-size chunk makes far fewer such collections, and the run
completed 31% faster than xt118 (the gen-2 work saved), but it allocates 17% more: more, smaller runs per
delta, so readers decode and sum more entries that several runs share (ops reading those deltas, e.g. the
left joins 2012, 2082 and 2194, 10–14 → 52–76 GiB). One run each, under a failure that is nondeterministic.

**xt122 (full batch 1 from scratch, `DBSPNET_STEP_SPILL_ROWS=262144`): out of memory at t = 1,814 s, op
~1724 of tick 18,** with little live. The throw came from `LazyTraceBlock.Load`, reading a block for a
streamed giant group's walk (`StreamedGroup.TryCreate` → `TouchedKeys.Of` → `IncrementalLeftJoinOp.Step`;
ops 1719–1721 carry 21.7M rows a worker). For its last ~10 s the GC ran a full collection about every
second, each leaving ~12.5 GB in use (the most after any full collection in the run was 30.5 GB, at t =
1,462 s). A failure with three quarters of the 48 GiB limit not holding live data is not working memory:
it is committed memory the heap cannot use (fragmentation, free regions kept committed, pinned blocks).
The census line did not record which; `GCUSED` now adds committed bytes, fragmentation by generation
(gen 2, LOH, POH), LOH and POH sizes, the pinned-object count and whether the collection compacted.

**xt123 (xt122 again, with the wider `GCUSED` line): out of memory at t = 1,624 s, op ~1696, the same
throw** (`LazyTraceBlock.Load` ← `StreamedGroup.TryCreate`'s counting walk ← `TouchedKeys.Of` ← a left join).
The last collections before it: 14–18 GB in use, 39–40 GB committed (limit 48 GiB), fragmentation ~0, LOH
under 1 GB, nothing pinned, every collection compacting. So it is not fragmentation or a full heap. The
failing allocation is the block's message buffer (`new byte[MessageLength]`, inlined into `Load`); an
out-of-memory there now throws `InsufficientMemoryException` naming the block's size, entries, groups,
codec and file, and the heap's state, so the next failure says whether one block is outsized.

**xt124 (xt123's settings and binaries plus that message): batch 1 completes and validates.** The driver
reports `status: completed` (DuckDB replay and full recomputation, `EXCEPT ALL`) after 3,492 s (xt70, W = 1:
7,783 s), every model `success`. Tick 18 (t ≈ 1,300–2,900 s) allocates 7,125 GiB (restored xt121: 7,139);
live after it 17.1 GB; spill disk peak 72.7 GB. The most in use after any collection was 44.9 GB, and
committed peaked at 48,871 MiB, 281 MiB under the limit; the most after a full collection 31.9 GB (with
7.8 GB fragmentation, 4.2 GB of it gen 2). It passed ops 1696–1724, where xt122 and xt123 failed, so that
failure is nondeterministic too: **one full run of three at 262,144 rows validated, and the margin is a
few hundred MiB.** Open: what `TryCreate`'s block read failed on with ~9 GB of commit headroom.

**xt125, xt126 (xt124's settings, run until one fails).** xt125 completes and validates (3,521 s, no
out-of-memory). xt126 passed ops 1696–1724 and reached op 2180 at t = 2,922 s with no out-of-memory, when
the host stopped it for low system memory (not a failure of the run). Full runs at 262,144 rows so far: two
validate (xt124, xt125), two fail in `StreamedGroup.TryCreate`'s block read (xt122, xt123), one stopped
past that point (xt126). The named-block message has not fired yet.

**xt127–xt129 (xt124's settings, run outside the Claude Code host so its memory reaper cannot stop them):
all three complete and validate** (3,560, 3,469 and 3,496 s; peak RSS 44–47 GiB). Tally of full batch-1 runs
at 262,144-row step chunks: **five validate (xt124, xt125, xt127, xt128, xt129), two fail in
`StreamedGroup.TryCreate`'s block read (xt122, xt123), one was stopped past that point by the host (xt126).**
Committed memory peaks at exactly 48,871 MiB in every one of them, so that figure is where the GC holds
the heap at its hard limit, not a margin; xt124's "281 MiB under the limit" above measured nothing. The
two failures were the two runs before `LazyTraceBlock.Load`'s out-of-memory handler went in (it moves the
load body into `LoadCore`, behind a try/catch); every run since has passed. Five straight passes at a 5-in-7
rate has a probability of about 0.19, so that is not evidence the change matters, and the named-block
message has still never fired. Open: the cause of those two failures.

### 5.38 The step chunk capped by bytes (2026-11-09)

At 262,144 rows a step chunk keeps wide rows' joins inside the heap (§5.37: five of seven full runs
validate, against none of the 1M-row full runs that reached tick 18's late joins), but every delta pays for
it, narrow ones included: more, smaller runs, more entries that several runs share to decode and sum,
+17% allocation in the restored tick 18. What matters is the chunk's bytes, not its rows.

`DBSPNET_STEP_SPILL_MIB` (off by default until measured) caps the in-step chunk of both delta builders
(`SpillingRows`, `SpillingGroups`) by estimated managed bytes, beside `DBSPNET_STEP_SPILL_ROWS`, whichever
comes first. `ChunkBudget` sizes every 256th entry added (`ManagedSize.Row` of the row, and of the group key
for an indexed builder, plus 48 B of map entry) and sets the chunk's entry limit to the cap over the running
mean, never above the row cap. A builder filled as one of several side by side gets its share of the cap, as
of the rows. The forced test mode (rows 0) ignores it. The census tick line counts chunks the byte cap froze
(`byte_freezes`, `byte_freeze_mrows`).

Tests: wide rows freeze under the byte cap where narrow ones stay managed (and both read as their managed
twins), the row cap still bounds a chunk under a huge byte cap, an indexed builder freezes wide groups by
bytes, and the setting parses. Mutants caught: the limit never lowered, no row ceiling, groups ignoring the
budget. Suites: default, forced and forced+critical, 3,569 each.

**Measured (xt130–xt133, `DBSPNET_STEP_SPILL_ROWS=1000000`, `DBSPNET_STEP_SPILL_MIB=256`, 48 GiB heap).**
The restored run xt130 completed batch 1 in 2,173 s. Tick 18 allocated 7,131.7 GiB, the same as xt121 at
262,144 rows (7,139) and 17% above xt118 at 1M rows (6,087). So the cap did not give narrow deltas their
large chunks back for free: the byte cap froze 34,466 chunks (2,815M rows, ~82k rows a chunk), so 256 MiB is
tighter than 262,144 rows for most deltas, not looser. The +17% is not narrow deltas paying for wide ones'
chunk count; it is the cost of a delta being block-backed at all, its readers decoding runs instead of
walking a managed map. The GC timeline (xt130, gen-1 collections at ≥30,000 MiB): used peaked at 45.9 GB,
at most 29.2 GB after a full collection.

Full runs: xt131 and xt132 completed and validated against DuckDB (3,415 s and 3,395 s; cumulative
allocation 11,006 and 10,991 GiB; 43,624 byte freezes each). xt133 failed at 1,622 s, in tick 18 past
op 1696 (the giant joins, ops 1683–1703), the same place and stack as xt122/xt123:
`IncrementalLeftJoinOp` → `TouchedKeys.Of` → `StreamedGroup.TryCreate` → `LazyTraceBlock.Load`. The
named-block message fired for the first time: *loading a 61,617,408-byte block (18,161,356 stored,
239,460 entries, 1 groups, codec Zstd); heap 17,517 MiB in use, 48,850 MiB committed, limit 49,152 MiB*.
The last census line before it read live 14.8 GB, heap before the collection 43.7 GB, pressure Low.
So the block is ordinary (one 59 MiB group), and the heap at the last collection held 17.5 GB of live data
inside 48.9 GB committed: the 59 MiB large-object allocation failed with ~30 GB of the committed heap
collectable garbage. The failure is the GC, at its hard limit, not making room for a large object while
twelve workers allocate, not live state.

Tally: 2 of 3 full runs validate at 1M + 256 MiB, 5 of 7 at 262,144 rows; every failure is this one.
The byte cap matches 262,144 rows on speed and reliability but does not recover the allocation; it stays
off by default. Next: (1) on an out-of-memory in a block load, collect (blocking, compacting, the large
object heap included) and retry once, which both tests the diagnosis and would turn these failures into a
pause; (2) cut the cost of reading block-backed deltas, which is where the 17% went.

**Correction, and what the GC timeline shows.** The runtime already makes a full compacting collection
(large object heap included) before it throws `OutOfMemoryException`, so collect-and-retry is dropped as a
fix. Native memory is not the cause either: `GCHeapHardLimit` counts only the managed heap's commit, native
allocations do not stop compaction (only pinning does, and the timeline shows ≤1 pinned object), and the
process allocates almost nothing natively (ZstdSharp is a managed port). xt133's last collections before the
failure at ~1,621 s: gen 0/1 every ~0.8 s promoting 0.7–3.5 GB; between gen 2s the large object heap grows to
6.4 GB, almost all garbage (gc 2222, gen 2 at 1,616 s, takes it to 0.67 GB); committed sits at 47.9–48.2 GB
with 21–24 GB in use before that gen 2, and even right after it holds 42.0 GB committed for 14.8 GB in use.
The last logged collection (gc 2228, gen 1, 1,620.3 s) left 18.3 GB in use and 41.3 GB committed; the
exception reports 17.5 GB in use and 48.9 GB committed, so committed rose 7.5 GB within about a second while
in use fell. The GC keeps ~25 GB of committed-but-free space (gen 0 budgets across 14 server heaps, free
regions not yet decommitted), and a block message of 59 MiB is larger than a large-object region (32 MiB),
so it needs a fresh region of its own and fresh commit at the limit. That, not live state, is the leading
explanation; it is unverified. A standalone repro (server GC, hard limit 8 and 24 GiB, 12 threads, 59 MiB
arrays into a 1 GiB queue, 2–6 GB live, chunk-lived garbage) did not fail in any shape tried: its live set
was a large share of the limit, so every collection was gen 2. The block-load message now records the last
collection's index, generation, compaction and pinning and the last full blocking collection's (90530f1),
so the next failure says whether the numbers follow a full compacting collection. Candidate fix, needing no
GC setting: keep every block-read allocation under the large-object region size (read and decode a big
block in pieces, or bound a block's message size when it is written, giant groups included).

**The fix: file blocks of at most 16 MiB.** The failing block was a giant group's in-memory blocks
(60,000 bytes each) concatenated into one file block, which `RunFile.MaxSpanBlockBytes` allowed up to
256 MiB. A block is adopted zero-copy over one `byte[]`, so reading it in pieces would change `TraceBlock`;
cutting it smaller when written needs nothing new, since a giant's hash already continues from file block to
file block (§5.18) and every reader follows it (the suite has passed with the cap at 8 KB). The default is
now 16 MiB, half a large-object region: the 59 MiB block becomes four. This also fixes the problem if the
diagnosis is only partly right, since no block load asks for more than 16 MiB at once. Not covered: the
checkpoint compactor (`RunCompactor`, managed traces' checkpoints, not the in-step path) still cuts a giant
by entries (2^18) only. The block-load message stays, so a failure that recurs says which collection
preceded it.
Suites: default and forced+critical pass (3,569); forced had one failure, the timing-bound
`Read_RunsTheWorkersConcurrently_OverASynchronousFileSystem` rendezvous, which passed 5 of 5 alone.

**Measured with the cap (xt134–xt137, full batch 1, 262,144-row chunks, 48 GiB heap).** All four completed
and validated against DuckDB, with no out-of-memory error:

| runs | validated | wall (s) | cumulative alloc (GiB) | spill disk peak (GB) |
|---|---|---|---|---|
| xt124–xt129, 256 MiB cap | 5 of 7 (xt122/xt123 failed) | 3,469–3,560, mean 3,508 | 11,867–11,953 | 72.4–73.0 |
| xt134–xt137, 16 MiB cap | 4 of 4 | 3,430–3,554, mean 3,480 | 11,894–11,943 | 72.2–72.9 |

The cap costs nothing measurable. The GC behaves as before: committed still peaks at 48,871 MiB in every
run, in use at 46.0–46.8 GB, the large object heap at 10.6–11.3 GB between gen 2s, ~400 gen 2 collections a
run. So the fix removed the allocation that failed, not the pressure. Four clean runs are encouraging, not
proof: before the cap, 3 of 10 full runs at these two settings failed (xt122, xt123, xt133), and at that
rate four in a row come out clean about a quarter of the time by chance. The new message has not fired, so
the diagnosis (a fresh large region needing commit at the limit) is still unconfirmed, but no block load
now asks for more than 16 MiB.

### 5.39 Where block-backed deltas' extra allocation goes (2026-11-09)

**The question.** At 262,144-row step chunks the restored tick 18 allocates 7,139 GiB (xt121), against
6,087 GiB at 1M rows (xt118): +17%. The 256 MiB byte cap gives the same (xt130, §5.38), so the cost is a
delta being block-backed at all, not how many chunks it has.

**What the census already shows.** Per operator (OPALLOC, tick 18, summed over workers) the extra is spread
over every operator type that reads deltas, 15–30% each, not concentrated in a few:

| type | ops | xt118 GiB | xt121 GiB | Δ |
|---|---|---|---|---|
| `ApplyOp` (map/filter) | 165 | 2,229 | 2,621 | +393 |
| `IncrementalLeftJoinOp` | 39 | 1,194 | 1,539 | +344 |
| `ExchangeIndexOp` | 18 | 685 | 867 | +182 |
| `IncrementalAggregateOp` | 13 | 711 | 822 | +111 |
| `ExchangeOp` | 43 | 563 | 637 | +74 |

The census counters: xt121 built 7,705 block-backed deltas (3,050M rows) against xt118's 3,630 (2,399M),
so ~4,075 more deltas and ~650M more rows went to blocks. 1,052 GiB over 650M rows is ~1,700 bytes per
extra block-backed row, several times one row's decode. A block-backed delta decodes every row into a new
`StructuralRow` (strings copied, so a kept row does not pin a block) on every enumeration, where a managed
delta hands out the rows it holds; each one also pays for encoding when its chunk freezes. Chains of maps
pay both per operator. Which of these dominates is not known yet.

**Instrument.** `DBSPNET_STEP_SPILL_PROFILE=1` (§5.16's `StepSpillProfile`) now also charges each phase to
the operator running it (the circuit sets `StepSpillProfile.CurrentOp` while profiling), and the xt census
prints a `STEPPROF` line per tick and a `STEPOP` line per operator whose phases allocated ≥1 GiB: GiB and
calls for chunk add, freeze, count, enumerate, probe, plus, copy, spill and run merge, and rows decoded.
Next: two restored runs with the profile, at 262,144 and 1M rows (`~/xtpcds/scripts/profile.sh`).

**Measured (xt138 at 262,144 rows, xt139 at 1M; restored tick 18, profile on).** Profiling costs no
allocation: tick 18 allocates 7,133.5 GiB in xt138 (xt121: 7,139) and 6,076.4 in xt139 (xt118: 6,087).
The gap, 1,057 GiB, by phase (GiB, thread allocation, exclusive of nested phases):

| phase | xt139 (1M) | xt138 (262,144) | Δ |
|---|---|---|---|
| enumerate (decode rows for readers) | 2,376 | 2,844 | **+468** |
| run merge | 721 | 857 | +135 |
| chunk freeze (sort, encode) | 609 | 741 | +131 |
| probe (weight lookups across runs) | 186 | 284 | +97 |
| build count (hash walk, tied hashes decoded) | 275 | 339 | +64 |
| chunk add | 93 | 101 | +8 |
| all phases | 4,262 | 5,167 | +905 |

The other ~150 GiB lies outside the phases (consumers handling the decoded rows). Rows decoded:
2,748M → 3,554M (+806M); enumerations 2,288 → 5,294. By operator type the gap is `ApplyOp` +320 GiB
(+210 of it decode), `IncrementalLeftJoinOp` +213 (probes across 4x the runs +98, giant merges +70),
`ExchangeIndexOp` +143 (+100 decode: it reads its input twice, decoding 2x the rows it adds),
`ExchangeOp` +74, `IncrementalAggregateOp` +58 (merges +52; also reads its input twice).

So the +17% is mid-sized deltas (262,144 to 1M rows) going to blocks: each reader then decodes every row,
~600–1,000 B a row for TPC-DS's wide rows (an `object[]`, every numeric cell boxed, every string a new
`Utf8String` over a copied array), and each pays an encode, more runs to probe and merge. Not a defect
in one place.

**And it is the faster setting.** xt138 took 2,536 s, xt139 3,268 s: the 1M-row chunks spend 10,673 s of
thread time freezing against 3,394 s at 262,144 (bigger sorts, large-object builder arrays), and their
wall is worse though they allocate less. Allocation here does not track time, so the +17% alone is not
worth a fix that keeps mid-sized deltas managed.

**Where the prize is.** Decoding for readers is the largest single cost in both arms: 2,376–2,844 GiB,
33–40% of tick 18's allocation, `ApplyOp` 1,765 GiB of it. Candidates, cheapest first:
1. Read once: `ExchangeIndexOp` and `IncrementalAggregateOp` enumerate a block-backed input twice. One
   pass, or decode once into the first pass's output, saves half their decode: ~230 + ~180 GiB at
   262,144 rows.
2. Decode only the columns a projection reads. Plan-level column liveness exists
   (`PlanColumnLiveness`); a map over a block-backed delta could ask the reader for those columns. Worth it
   only where projections narrow wide rows; a filter keeping the row needs every column. Measure the share
   first.
3. Cheaper strings: a block's string heap copied once per block and the rows' strings aliasing that copy,
   not one array per string. A kept row then pins its block's string bytes (tens of KB), not just its own.

### 5.40 Merges sum a key several runs hold by value hash (2026-11-10)

**The aggregate's second read was its merge.** §5.39 counted `IncrementalAggregateOp` as reading its
input twice. Its STEPOP lines show one decode of the delta (`rows_decoded` = its input's rows) and a
large `run_merge`: 270 GiB in tick 18 (op 2154 alone 109 GiB for 65M input rows, ~1.7 KB a row). The
cause is in `BlockedIndexedTrace.MergeHashCopying`. A hash one run holds is copied whole (§5.36), but a
hash several runs hold had every entry decoded, key and value, to sum equal rows. An aggregate's or a
join's group touched by one delta row was decoded whole at every merge. Only giant groups (≥ 2^16
entries) avoided it, by the value-hash walk of §5.24/§5.35. Merges across operators cost 857 GiB of tick
18 (left joins 401, aggregates 270, distinct 78, integrate 56).

**Fix** (d905105): when each tied run holds the hash as one key, the same in every run, its values in
ascending stored value hash (canonical order, checked with `KeyEquals` and `ValueHash`, no row decoded),
`TryMergeTiedByValueHash` walks the runs k-way by value hash. Entries are copied whole, and values are
decoded only where entries share a value hash, to sum equal rows. It is the giant merge's walk without
its `BeginCopy`/`EndCopy` flushes, which would give every small hash blocks of its own. Anything else (a
hash collision holding two keys, a run out of order) falls back to the decoding sum. Default on;
`DBSPNET_VALUE_HASH_MERGES=off` for A/B. A test with 200 keys of 150 rows over six runs allocates 0.28x
the decoding merge (0.52x under the forced suites' reloaded blocks). Suites: default, forced and
forced+critical pass.

**Measured** (xt140: xt138's settings, restored tick 18 at 262,144-row chunks, profiled; completes):

| | xt138 | xt140 | Δ |
|---|---|---|---|
| tick-18 allocation (GiB) | 7,133.5 | 6,828.4 | −305 (−4.3%) |
| `run_merge` (GiB) | 857 | 553 | −304 (−35%) |
| `run_merge` thread time (s) | 1,259 | 1,005 | −254 |
| batch wall (s) | 2,536 | 2,564 | +1% (noise) |

By type: aggregates 270 → 133, left joins 401 → 286, distinct 78 → 33; `IntegrateOp` unchanged at 56
(its merges are row traces). Every other phase is unchanged, so the cut is exactly the merge. Wall time
did not move: allocation is not the wall's bottleneck here (as §5.39 found for chunk size). The 553 GiB
left is mostly encoding the merged output and the decoding fallback.

Next: `ExchangeIndexOp`'s double read (455 GiB of decode): group rows at the split, so the gather unions
grouped blocks without decoding them.

### 5.41 The exchange-index reads once; its split's runs spill (2026-11-10)

**Grouped splits** (f60b0dc). `ExchangeIndexOp` decoded a block-backed delta twice: once to split it by
destination (`SplitSpilling`), and again at the gather to key every row into the index (§5.39: 455 GiB of
tick 18, `rows_decoded` = 2x its rows). The split now keys and groups each row where it already decodes
it (`ExchangeBuckets.SplitGrouping`: one spilling grouping builder per destination, each at its share of
the step chunk), and the gather sums the grouped buckets as the union of their runs
(`GatherGrouped`; `BlockedGroups` holds several parts, as `BlockedRows` does for the plain exchange,
§5.35). Rows a managed split sent are keyed into one blocked builder and unioned too.
`DBSPNET_GROUPED_SPLITS=off` for A/B.

**Probes allocated per run** (8c034ef). The union holds a run from every source, ~12x the runs, and
xt141's left joins' probe allocation doubled (284 → 568 GiB): `BlockedGroups.GroupFor` walked each run
through a `yield` iterator, ~80 B a run a probe (4,136 B a probe of 50 runs in a test). Inline, a probe
allocates nothing per run, and the probe fell below where it started (221 GiB).

**The split's runs never spilled** (2e1fc90). With both fixes xt142 allocated 6,371 GiB, but the live
heap rose: after gen 2s around op 2153 (65M rows grouped for an aggregate) it reached 30.2 GB against
xt140's 23.9. Each split builder freezes runs at 1/W of the step chunk (~2 MB at 262,144 rows, W=12),
below the spiller's 10 MiB floor (`DBSPNET_SPILL_MIN_MIB`), so at Low pressure none spilled and the
gather's union stayed in memory whole. Before, the gather re-encoded into full-chunk runs, which did spill.
The plain exchange's split (§5.32) had the same gap. A delta builder that is one of N side by side now
spills at 1/N of the floor (`BlockedIndexedTrace.SpillFloorDivisor`, set by `SpillingRows` and
`SpillingGroups` from their `parts`).

**Measured** (restored tick 18, 262,144-row chunks, profiled, each run completes):

| | xt140 (§5.40) | xt141 grouped | xt142 + probe | xt143 + spill floor |
|---|---|---|---|---|
| tick-18 allocation (GiB) | 6,828 | 6,718 | 6,371 | 6,801 |
| `ExchangeIndexOp` (GiB) | 677 | 386 | 384 | 473 |
| left-join probe (GiB) | 284 | 568 | 221 | 230 |
| batch wall (s) | 2,564 | 2,366 | 2,349 | 2,458 |
| tick-18 live after gen 2, p50 / p95 / max (MiB) | 10,547 / 17,559 / 23,906 | 10,078 / 19,625 / 29,626 | 10,623 / 20,141 / 30,227 | 9,781 / 15,988 / 19,738 |

Live is taken from tick 18's gen-2 GCs past the restore (t > 300 s). Earlier restored runs, all before
these changes: xt121 11,421 / 17,929 / 22,713; xt138 11,251 / 18,083 / 25,225. xt143 is the lowest on
every percentile. The output phase after the tick (the driver reading 15M-row views) peaks anywhere from
23 to 31 GB in runs before any of this (xt121 30.7), so its 28.9 is noise.

Spilling the small runs costs back most of the allocation the grouped split saved: reading them reloads
blocks from files. Group counts at the union +104 GiB, reader decode +150, merges +60, the spill itself
+23. Against xt140, xt143 allocates the same, takes 4% less wall, and holds ~2 GB less at p95 and ~4 GB
less at the peak. Kept for headroom. If allocation matters later, the gather could count groups before
the bodies are evicted, or the floor could be lowered only past Low pressure.

**Full runs** (xt144–xt147, `repeat.sh`, 262,144-row chunks, 1273934): 4 of 4 complete and validate
(21 of 21 outputs), none out of memory. Against xt134–xt137 (b50feb2, the same settings before §5.40–§5.41),
tick 18's live heap after gen 2s, from its first operator to its end, and the batch:

| | xt134–xt137 mean | xt144–xt147 mean | Δ |
|---|---|---|---|
| tick-18 live p50 (MiB) | 14,488 | 13,159 | −9% |
| tick-18 live p95 (MiB) | 21,493 | 18,499 | −14% |
| tick-18 live max (MiB) | 29,937 | 27,824 | −7% |
| tick-18 allocation (GiB) | 11,928 | 11,514 | −3.5% |
| batch wall (s) | 3,480 | 3,512 | +1% (noise) |

Per run, p95 (MiB): 19,360 / 22,936 / 22,175 / 21,500 before, 16,571 / 20,454 / 16,591 / 20,381 after.
The highest live heap of the whole run, outside tick 18, stays noisy in both sets (27–41 GB).

### 5.42 Canonical freezes only in bounded-memory mode (2026-11-10)

**ivm-bench had slowed.** Before pinning a new engine in ivm-bench, a local A/B of its TPC-DI SF=3 batch 1
(W=12, server GC with background GC off, incremental output; `IvmMultiBatch`) found HEAD 92081a5 12%
slower than the pinned f02030d: 16.8 s against 15.0 s over five runs each, every HEAD run slower than every
f02030d run, outputs identical (16 views by row count and digest). A sweep of all 43 commits touching
`src/` between them, three runs each, put most of it on one commit, 08f2c7e (§5.24): batch 1 went from
15.5 to 16.7 s (+0.8 GiB) and stayed there. The earlier commits drift 15.0 → ~15.6 s within the noise.

**The cost was the canonical order at freeze.** Since §5.24 every freeze sorted each multi-value group into
ascending value hash. A/B switches on HEAD: no freeze sort −1.5 s (17.0 → 15.4 s) and −0.6 GiB; no sort
in merges, and no giant-group check, made no difference. A cheaper sort (one key, so only value hashes, in
reused arrays) took back the allocation but only 0.5 s. The rest follows the order itself. Per-operator
CPU fell with the sort off in the operators that read frozen groups (inner joins −4.6 s, window offsets
−3.8, aggregates −3.2, integrated views −1.4, summed over workers). A group enumerated in insertion order
is near the data's own order (dates, for TPC-DI); in value-hash order it is effectively random.

**Fix.** A freeze writes canonical order only in bounded-memory mode (`DBSPNET_SPILL` on or
`DBSPNET_STEP_SPILL_ROWS` set), where giant streaming merges (§5.24) and value-hash merges (§5.40) use it;
`DBSPNET_CANONICAL_FREEZE=on/off` overrides. Merges check the order and fall back to decoding a hash whose
runs are not in it, so both settings are correct (`Plain_freezes_merge_to_the_same_trace_as_canonical_ones`).
When it does sort, it uses `MergeScratch.SortByValueHash`. Extended TPC-DS runs set
`DBSPNET_STEP_SPILL_ROWS`, so they keep canonical freezes.

| SF=3 batch 1, W=12 (3 runs each) | f02030d | HEAD before | HEAD after |
|---|---|---|---|
| drain (s) | 15.21 / 14.81 / 15.13 | 16.85 / 16.91 / 17.15 | 15.61 / 15.73 / 15.65 |
| allocation (GiB) | 53.92 | 54.51 | 53.74 |

What is left (~0.6 s, ~4%) is mostly the first tick's stream release (§5.6):
`DBSPNET_STREAM_RELEASE_FIRST_TICK=0` takes 0.35 s off (15.9 → 15.6 s). It stays on, since it is what
cut extended TPC-DS's first-tick memory (§5.7), and turning stream release off altogether is 1.2 s
slower.

**Lesson.** Bounded-memory work changed default paths that ivm-bench exercises, and nothing re-measured
ivm-bench across 78 commits. Before re-pinning, run the local A/B against the current pin.

### 5.43 D5 for rank: a huge step in partition slices (2026-11-11, 11958f7)

**The report.** Issue #2's reporter ran a larger population than §5.24's SF1: the *calibrated* extended
TPC-DS profile at a 25 GB source target (base SF 2.0, 201.6M source rows against SF1's ~88M; the largest
input, `ext_engagement_status_events`, 36.2M rows), with this doc's settings (W=12, 48 GiB heap,
`DBSPNET_SPILL=on`, `DBSPNET_STEP_SPILL_ROWS=262144`, 1 GiB block cache). On b580b7f batch 1 ran out of
memory after ~1h45m with all twelve workers in `PartitionedRankOp.Step` → `OrderedPartitionStore.Integrate`
(`Load`, `ApplySmall`), memory going Low → Critical in six seconds.

**Why spilling did not reach it.** S1–S3 bound state between steps and D1–D4 bound the deltas between
operators; nothing bounded an operator's own working set *inside* a step (D5 in the table above, never
built). A rank step held, for the whole delta at once: every touched partition's old rows (`touched`), the
delta as one integrate list, the same grouped by key (`byKey`), and every touched partition loaded into the
write-back cache, which the budget (§5.8) only drops at `EndTick`.

**Fix.** With step spilling on and blocked state, a delta past the step chunk (`DBSPNET_STEP_SPILL_ROWS`;
the forced chunk in forced mode) is stepped in partition-hash slices, at most 256 of them. One pass hashes
each row's partition key into its slice (the hash is mixed first: workers already split by `hash % W`); each
slice then takes one pass over the delta for its rows and runs the old step on them, `EndTick` included, so
the cache can drop between slices. Partitions rank independently, so the output is the slices' sum. Off
with step spilling off, so TPC-DI and Nexmark are untouched. TOP-K and the window operators share the
store and the same shape; they are not sliced yet.

**Tests.** `RankSliceTests`: sliced and forced-sliced runs equal an unsliced twin every tick (ROW_NUMBER,
RANK, DENSE_RANK; inserts, deletes, weights above one); a 20,000-partition step caches at most about a
slice's partitions (≤ 1,500 at 1,000-row slices) where the unsliced twin caches all 20,000
(`OrderedPartitionStore.PeakCachedPartitions`). Mutants caught: no slicing, a slice's rows repeated, no
cache drop per slice. Suites: default, forced and forced+critical, 3,629 each.

**Measured, natively** (the reporter's ivm-bench commit b228f90, data generated with DuckDB 1.2.1 at base
SF 2.0: 201,620,651 source rows, as theirs; their settings; ~/xtpcds/scripts/xtrun25.sh):

| batch 1 | a0196d2 (before) | 11958f7 (after) |
|---|---|---|
| outcome | **out of memory**, tick 17 (`ext_entity_registry`), rank `Integrate` → `Load` | **completed, validates against DuckDB** |
| wall | 476 s to the failure | 4,233 s (drain 3,895 s) |
| tick 17 step | — | 410 s |
| tick 18 step (36.2M rows) | — | 2,858 s, GC pauses 875 s |
| peak RSS | 49 GiB | 43 GiB |
| spill disk peak | — | 84 GB |

Both runs read inputs smallest first (bb7a0ac), so the 36.2M-row source is the last tick; the reporter's
b580b7f read them in spec order. The before run fails with the reporter's stack, so slicing is the
difference.

*Instrument landmine:* the xt harness's per-op census (`XT_OP_TICK`) walks every replica's state from one
worker's thread while the others step; with rank caches now changing mid-step it threw "Collection was
modified" in `SmallManaged`. xtrun25.sh leaves it off (`XT_OP_TICK=999`).

**Next.** Tick 18 is now the cost: 48 minutes, 31% of it GC pauses. Slice TOP-K and the window operators
the same way, then profile tick 18.

### 5.44 Broadcast LEFT joins, and dimension views hinted small (2026-11-11)

**Profile.** `XT_OP_PROFILE=1` (xt harness: per-op wall, allocation and calls per tick, all workers summed;
an exchange's time includes its barrier wait) on tick 18 restored from a tick-17 checkpoint of 11958f7
(step 2,825 s against 2,858 s live, so the restore stands in for the time, though not the memory: peak RSS
49 GiB restored, 43 live). Exchanges were ~49% of 9.4 worker-hours; one view, `int_engagement_status_transaction`,
53%. That view left-joins the 36.2M-row status fact to eight dimension views on keys with one to four values
(`dim_product_tier`, `dim_engagement_mode`, `dim_customer_platform`, …), and each join re-sharded the fact by
its key: the whole delta on one to four workers, the rest waiting (exchange-index ops with no allocation at
1.3M worker-ms each). TPC-DI's `trades_history` had the same shape; b580b7f's broadcast did not reach this
one twice over: it only broadcast INNER joins, and it sizes views from their inputs (a DISTINCT over a 19M-row
staging table estimates 19M), since a view has no size at deploy.

**Fix.** A LEFT join broadcasts its right side under the same gate as an INNER join: the preserved side stays
on its incoming partition (its output inherits that partition), the right is replicated, and each worker
holds every right row, so a left row's matches and NULL pad are the serial ones. `DBSPNET_BROADCAST_VIEWS=a,b`
names relations (in practice views) to count as small: the deploy adds them to the row counts at
`BroadcastJoins.HintedRows` (1), the compiler keeps a supplied view count instead of estimating it, and the
counts are recorded in the checkpoint as before, so a restore rebuilds the same plan with or without the
setting. The hint needs `DBSPNET_BROADCAST_MAX_ROWS` on (default 1,000). Feldera solves this adaptively
(`dbsp/src/operator/dynamic/balance`: per-step shard/broadcast/balance policies from observed key
distributions, state moved when the policy changes); the hint measures what that would be worth here.

**Tests.** `BroadcastLeftJoinTests` (W=2/4/8 against serial, three ticks): two chained LEFT joins with NULL
keys, keys with no dimension row, weight 2, dimension rows deleted and relabelled; a GROUP BY on the
broadcast join's own key (wrong if the output claimed that partition); broadcast counts asserted, and a hinted
view adds one. `BroadcastJoinsTests`: the setting parses; a hinted input over the threshold is broadcast,
recorded at 1, and a restore at another W without the hint keeps it. Mutants caught: right side not
replicated (with the exchange kept, so the count is unchanged), the broadcast output claiming the left-key
partition, a view's supplied count overwritten, no LEFT broadcast. Suites: default, forced and
forced+critical, 3,641 each.

**Measured** (§5.43's setup, from scratch, hinting the eight dimensions, 1 to 4 rows each at SF25):

| batch 1 | 11958f7 | + hint (xt25bv) |
|---|---|---|
| batch duration | 4,053 s | **3,065 s (−24%)** |
| drain | 3,895 s | 2,907 s |
| tick 18 step | 2,858 s | **1,973 s (−31%)** |
| tick 18 GC pauses | 875 s | 1,023 s (52% of the step) |
| tick 17 step | 410 s | 367 s |
| peak RSS | 43 GiB | **48 GiB** |
| spill disk peak | 84 GB | 98 GB |

All 96 views report the same row counts as 11958f7 and every output succeeds. Tick 18's summed worker time
fell 33.9M → 23.7M ms; exchanges went from ~49% of it to ~14%. What is left: `ApplyOp` and
`IncrementalLeftJoinOp` (now doing the work in parallel), the rank in `fact_engagement_status_monthly_snapshot`
(640 GiB allocated), and two waits, op 895 (the view's first re-shard) and op 1541 (`int_hist_active_candidates_28d`,
1.1M worker-ms with no allocation: another skewed key).

**The cost.** Twelve workers now run the left-join chain at once instead of one to four, and peak RSS rose
to 48 GiB in the 48 GiB heap, with GC pauses at half of tick 18. The time won is real, but the margin to the
reporter's failure is gone; the next step is tick 18's allocation (8.8 TiB), not more parallelism.


### 5.45 A sliced rank reads its delta once (2026-11-11)

Tick 18's allocation, by operator (§5.44's profile): the rank in `fact_engagement_status_monthly_snapshot`
(op 1528, `ROW_NUMBER() OVER (PARTITION BY engagement_path, dim_date_key ORDER BY event_time DESC)` over the
36.1M-row status delta) allocated 640–670 GiB, ~18 KB a row; op 183 (`int_engagement_assessment_key_latest`)
329 GiB. Stand-ins of the shape showed 3–8 KB a row, so `PartitionedRankOp` now counts its allocation by
phase (`Phase`, printed by the xt harness as `RANKPHASE`). Restored from §5.30's tick-17 point:

| tick 18, GiB | slicing | old rows | integrate | new rows | emit | end tick | total |
|---|---|---|---|---|---|---|---|
| op 1528, 11958f7 | **323** | 127 | 136 | 9 | 14 | 60 | 669 |
| op 1528, one pass, slices spilled | 35 | 154 | 162 | 9 | 14 | 53 | 427 |
| op 1528, one pass, slices decoded once | 60 | 122 | 129 | 9 | 14 | 53 | **388** |
| op 183, 11958f7 | **223** | 29 | 28 | 3 | 11 | 34 | 329 |
| op 183, slices decoded once | 44 | 30 | 29 | 3 | 11 | 40 | **158** |

The cost was §5.43's slicing itself: 144 slices, each one pass over the whole delta, and a block-backed
delta decodes every row on every pass, so each row was decoded 144 times. The stand-ins reached only a few
slices. Now one pass splits the delta into per-slice builders in the delta's own format (each spills its
share of the step chunk, so the split holds no more than the delta did), and each slice is decoded once into
a reused list for its step: a spilled slice handed to the step directly decoded again on each of the step's
passes (the middle row). A slice no row reaches costs nothing.

| tick 18, restored | 11958f7 + phases | slices decoded once |
|---|---|---|
| step | 2,828 s | 2,812 s |
| GC pauses | 841 s | 836 s |
| allocation | 9,355 GiB | **8,931 GiB (−4.5%)** |
| peak RSS | 48 GiB | 47 GiB |

The two ranks lose 452 GiB (−45%); the step does not move, because tick 18's time is the
`int_engagement_status_transaction` exchanges and left-join chain (§5.44), not the rank. Tests:
`RankSliceTests.A_step_runs_only_the_slices_its_rows_reach` (two partitions reach at most two slices, the
output equals the unsliced op's on every tick). Suites: default, forced and forced+critical, 3,642 each.

### 5.46 A LEFT join that does not exchange its preserved side indexes it in one pass (2026-11-11)

With the dimensions hinted (§5.44), `int_engagement_status_transaction` is 15 LEFT joins in a chain, each over
the full 36.1M-row status delta, and the view is ~29% of tick 18's allocation. `IncrementalLeftJoinOp` now
counts allocation by phase (`Phase`, printed by the xt harness as `LJPHASE`), and `XT_DESCRIBE_OPS=a-b` names
each operator's delegates. Restored from a hinted tick-17 point (xt25lj): the 15 joins allocate 1,192 GiB
(output rows 464, left-trace integrate 319, the touched-key walk 263), and the `ApplyOp`s between them at
least as much again (≥1,176 GiB, 5.0M worker-ms). One step of the chain was a projection (`MapRows`, 66 GiB),
a NULL-key filter and a valid-key filter (44 GiB; it passes every row), the index (`GroupProject`), the join,
then a NULL pad and a union for the bypass. At 3M rows a worker every one of those is a spilled delta, so
each pass decodes and re-encodes all of it.

**Built.** Where the preserved side is not exchanged (W≤1, or a broadcast right side), `CompileLeftOuterJoin`
indexes it with `CompileIndexInputCore` (§9.9's fusion, until now inner joins and aggregates at W≤1 only): its
Filter/Project chain runs inside the indexing pass, and NULL-keyed rows are indexed with the rest. The right
side still drops its NULL keys, so a NULL left key never matches and the operator pads it in its
stayed-unmatched branch, which reads no old state: the same rows the bypass produced. The cost is that
NULL-keyed preserved rows now sit in the join's left trace (none here: every join sees all 36,091,821 rows).
Not with join-key GC (a monotone key need not accept a NULL), and `DBSPNET_INDEX_FUSION=off` restores the old
layout. A fused chain that projects drops the output's partition claim, as the unfused chain did. The plan
shape changes, so checkpoints from before do not restore.

**Tests.** `IndexFusionTests`: six LEFT JOIN queries (NULLable keys both sides, a projecting chain, a computed
key, a chain keyed on a padded column, a pair residual, an aggregate over pads), fused ≡ unfused ≡ batch over
200 signed streams each, and the split is gone from the circuit. `LeftJoinNullKeyStateTests`: fused ≡ unfused
every tick, managed and blocked; NULL-keyed left groups survive a checkpoint in all four write/read layouts
and continue as an unfused twin. `BroadcastLeftJoinTests`: unfused serial oracle, a projected, partitioned
preserved side grouped on the columns now at its old key indices, fewer operators fused. Mutants caught:
the fused pass dropping NULL keys (18 fail), the right side keeping them (12), never fusing (2). Not caught:
claiming the stale partition after a projection; an aggregate's input projection clears it first in every
plan tried, so the rule is kept as the safe one. Suites: default, forced and forced+critical, 3,656 each.

**Measured** live, from scratch, hinted (§5.44's setup):

| batch 1 | xt25bv (62d8b6f) | xt25fuse |
|---|---|---|
| batch duration | 3,065 s | **2,792 s (−9%)** |
| tick 18 step | 1,973 s | **1,683 s (−15%)** |
| tick 18 GC pauses | 1,023 s | 810 s |
| tick 18 allocation | 8,834 GiB | **7,419 GiB (−16%)** |
| tick 18 worker time | 23.7M ms | 20.2M ms |
| operators | 2,221 | 2,037 |
| peak RSS | 48 GiB | 48 GiB |
| spill disk | 98 GB | 99 GB |

All 96 views have the same row counts as xt25bv. (xt25fuse also carries §5.45's rank change, worth ~0.4 TiB
of the allocation and none of the time.) What is left in the chain: the joins themselves (1.2 TiB, 3.0M
worker-ms: the joined row, built by `MergeRows`, and each join's own left trace, a copy of the fact delta
per join), the indexing passes that now carry the projections (~0.9 TiB), and op 895's re-shard of the fact
(1.29M worker-ms, an exchange wait, before the broadcast joins). Peak RSS is still at the cap.

### 5.47 A LEFT join builds its consumer's projection; a TOP-K slices its delta (2026-11-12)

The 15-join chain of §5.46 builds each joined row twice: the join's `MergeRows` makes a row as wide as
both sides, then the next join's index pass (or the view's `MapRows`) projects it, through join column
pruning, to the few columns that go on. The wide row is read once and dropped.

**Built: the fold.** A LEFT join whose rows only a projection reads builds the projected row straight from
its two input rows (`TryFoldJoinProjection`, `CompileLeftOuterJoin(post:)`). The projection's expressions
read a `JoinedRowView` (the left row's columns, then the right row's, NULL for a pad) instead of a built
row; the matched, operator-padded and NULL-key bypass rows all take the projection. It folds only when the
chain's first stage is that projection (no filter between) and no node from the consumer down to the join
has another parent (`SharedPlanNodes`, by reference, over the view and its inlined bodies), so a join is
never compiled twice. A folded output claims no partition (it may move the key columns), as a projection
never did. The residual rewrite folds by projecting after it. `DBSPNET_JOIN_PROJECTION_FOLD=off` restores
the two-row build. The plan shape changes, so checkpoints from before do not restore.

**Corrected: its errors are held.** The fold runs the projection on every pair the join's terms form, before
their weights cancel. A left row deleted in the tick that inserts a right row pairs with it at +1 and −1, and
`12 / (o.amt + i.id - 4)` could fail a valid step on that pair. Such an error is now held with its weights
(`DeferredResidualErrors`), as a residual's is, in the flat, blocked, residual, spine and star (§5.48) joins. The
star also held none for its residuals. Tests: `FoldedProjectionErrorTests`.

**A landmine found on the way.** The first build put `ctx.Codec` inside a lambda in
`CompileLeftOuterJoin`. C# keeps one closure per scope, so every delegate the method made (the join's
combine and pad among them) carried the compile context. The release planner (§5.10, `StreamRelease.
ScanReaders`) walks operators' closures for the streams they read, and the context reaches every stream
compiled so far: each LEFT join in the program appeared to read all of them, and held them all until it
stepped. Live, from scratch, tick 17 ended with 12.3 GB live (from 9.1), and tick 18 ran out of memory
twice, in a TOP-K at ~1,070 s; with the TOP-K sliced (below), in an index pass at 1,362 s. Saves to a
checkpoint failed one time in two with a `NullReferenceException` in `Stream.Release`: two replicas
releasing the same stream. A test now holds each LEFT join to exactly its three streams, serial and in
every replica; with the capture restored it reaches 12, folded or not. Rule: never capture `ctx` in an
operator's delegate.

**Built: D5 for TOP-K.** The OOM showed `PartitionedTopKCompactOp.StepBlocked` had §5.43's old shape: the
whole delta collected into one list and every touched partition loaded at once. It now slices as rank does
(the slice count and hash are shared, `Blocks.PartitionSlicing`): one pass splits the delta into per-slice
builders that spill, each slice is decoded once, integrated, emitted and ends with the store's `EndTick`,
which may drop the cache. The slicing counters are per operator now (static ones were bumped by every
concurrent test's rank and failed `RankSliceTests` in the forced suites).

**Tests.** `JoinProjectionFoldTests`: folded ≡ unfolded every tick (managed and blocked, index fusion on and
off; a chain projecting expressions over both sides and padded columns, a filter between join and
projection, a residual, a join two projections share, an aggregate over the chain, a group on the column a
projection moves into the old key's index); parallel W=4/8, broadcast and hashed, ≡ serial unfolded; a
folded program across a checkpoint in four layouts ≡ an unfolded twin; the fold drops projection passes and
adds no join; the shared join is not folded; each LEFT join reaches only its own streams. Mutants caught:
matched rows built as pads (11 fail), no sharing guard (2), the stale partition claim (1), the `ctx`
capture (2). `TopKSliceTests`: sliced ≡ unsliced (ROW_NUMBER, RANK, DENSE_RANK cuts; inserts, deletes,
multiplicities; forced spill), slicing really happens, a step runs only the slices its rows reach. Mutants
caught: never slicing (3), skipping a slice (2), scratch kept across slices (3). Suites: default, forced and
forced+critical, 3,674 each (the TOP-K twin is pinned unsliced: the forced environment slices every
step).

**Measured** live, from scratch, hinted (§5.44's setup), against §5.46:

| batch 1 | xt25fuse (774e66c) | xt25fts2 |
|---|---|---|
| batch duration | 2,792 s | **2,552 s (−8.6%)** |
| tick 18 step | 1,683 s | **1,457 s (−13%)** |
| tick 18 GC pauses | 810 s | 659 s |
| tick 18 allocation | 7,419 GiB | **6,709 GiB (−9.6%)** |
| tick 18 worker time | 20.2M ms | 17.5M ms |
| `int_engagement_status_transaction`, tick 18 | 7.15M ms, 2,172 GiB | 5.83M ms, 1,879 GiB |
| operators | 2,037 | 1,968 |
| peak RSS | 48 GiB | 48 GiB |
| tick 18 end live / pressure peak | 22.4 / 47.0 GB | 22.1 / 46.5 GB |
| spill disk | 99 GB | 99 GB |

All 96 views have the same row counts as xt25fuse and xt25bv. Peak RSS is still at the cap: the fold
removes allocation, not what the step holds at its worst moment.

### 5.48 A star join for a run of broadcast LEFT joins (2026-11-12, design, not built)

§5.46 and §5.47 made each of `int_engagement_status_transaction`'s 15 LEFT joins cheaper; this section
asks whether a run of them should be one operator: one trace of the fact, every dimension looked up per
fact row, the output row built once. Everything below is measured at b587769 on issue #2's SF25 batch 1,
hinted as in §5.44, unless it says *estimate*.

**Instrument.** `XT_PROF_OPS=a-b` (xt harness, `XtServerCensus`): every operator in the range on every
tick, not only the top 40 by time and by allocation, with the wall span from its first start to its last
end on any worker (`OPRANGE` lines). A fold-era tick-17 checkpoint now exists, `~/xtpcds/ckpt-xt25sjsave`
(24 GB, saved in 686 s, peak RSS 44 GiB); restored, tick 18 steps in 1,540 s (713 s GC) against 1,457 s
live (xt25fts2). The full per-operator count puts the view at **8.25M worker-ms and 2,813 GiB** of tick
18's 18.47M ms / 6,710 GiB; §5.47's 5.83M ms summed only the operators the top-40 lists printed.

#### 5.48.1 The chain's real shape

`XT_DESCRIBE_OPS=0-1999` on a short hinted run (xt25sjdesc, killed after tick 0), each operator's input
streams resolved to the views that produce them:

| op | right side | rows | placement | key from |
|---|---|---|---|---|
| 787 | (INNER) `stg_entity_registry` | | hashed | fact |
| 795 | `int_engagement_customer_lookup` | 2,017,788 | hashed (789), NULL bypass | fact (`entity_path`) |
| 804 | `int_engagement_dimension_lookup` | 9,682,972 | hashed (798) | fact (`entity_path`, re-exchanged) |
| 814 | `int_customer_profile` | 144,001 | hashed (808) | 795's column (`customer_path`) |
| 824 | `int_household_best_match` | 288,002 | hashed (818) | fact (`account_id`) |
| 833 | `int_account` | 288,003 | hashed (827) | fact (`account_id`, re-exchanged) |
| 840 | `dim_customer_platform` | 1 | **broadcast** | 814's column |
| 846 | `dim_customer_preference` | 3 | **broadcast** | 814's columns (two-column key) |
| 851 | `dim_product_tier` | 4 | **broadcast** | 804's column |
| 856 | `dim_product_version` | 4 | **broadcast** | 804's column |
| 861 | `dim_engagement_mode` | 3 | **broadcast** | 804's column |
| 866 | `dim_engagement_type` | 2 | **broadcast** | 804's column |
| 874 | `dim_household` | 72,002 | hashed (868), not hinted | 824's column |
| 882 | `dim_account_offer` | 3 | **broadcast** | 833's column |
| 887 | `dim_account_usage` | 2 | **broadcast** | 833's column |
| 895 | `int_engagement_effective_units` | 8,910,148 | hashed (889) | fact (`engagement_path`) |

The broadcast joins come in two runs, 840–866 (six) and 882–887 (two), split by `dim_household`. Every
broadcast join's key is computed from columns its run's *input* row already carries: each one is a
`COALESCE` over a column an earlier, hashed join padded (`mhmv`, `idlmv`, `smv`). None reads a column
another broadcast dimension produced. `dim_household`'s key (`tilmv.household_id`) does not read 882's or
887's dimensions, nor they its, so the identity `(L ⟕p A) ⟕q B = (L ⟕q B) ⟕p A` (p over L and A, q over L
and B) would let it move out of the way. Hinting it as well (72,002 rows, replicated ×12) is simpler and
also removes exchange 868. Either way the eight, or all nine, become one run.

#### 5.48.2 When the dimensions change

Batch 1 is one tick per source table, smallest first (`TICK` lines). The dimensions' sources load at ticks
4, 5, 7, 12, 14 and 16, the registry at 17, the fact (`ext_engagement_status_events`) at 18 alone. Every
chain join has `dl_rows=0` at every tick before 18 (`LJPHASE`) and 36,091,821 at tick 18. Batches 2 and 3
are insert-only into five event tables (`ext_customer_status_events`, `ext_engagement_observation_events`,
`ext_engagement_status_events`, `ext_purchase_receipt_events`, `ext_purchase_usage_events`; `plan/batch2`,
`plan/batch3`). Traced through the models, the nine dimensions derive only from history and profile tables
those batches never touch. Of the chain's right sides only `int_engagement_customer_lookup` (receipts)
and `int_engagement_effective_units` (observations, receipts) move after batch 1, and both are hashed
members, outside any star run.

So **in this workload a dimension never changes while the fact trace is non-empty.** Each broadcast join's
left trace (a copy of the fact keyed by that join's key) is written, checkpointed and never probed for the
case it exists for. It still costs, every tick that the fact moves (tick 18, from xt25fts2's `LJPHASE`,
eight broadcast joins summed): **179 GiB and 357K worker-ms of left-trace integrate**, plus roughly
8/15 of the chain's ~16 GB of cold left traces on disk (§5.46's census).

It must still be correct when a dimension does change. Each option below is costed at SF25. A key of a
1–4-row dimension covers about a third of the fact (2–3 keys per worker, `keys=24–36` summed over 12).

| option | state | steady tick (fact moves) | a dimension key changes |
|---|---|---|---|
| A. rescan one fact trace (unindexed) | 1 trace | 1 integrate (~45K ms, ~23 GiB) | read and re-evaluate all 36M rows, whatever changed: *estimate* one input pass + two builds, ~0.4–0.5M worker-ms (~40 s at W=12) |
| B. per-dimension index of the fact (today) | k traces | k integrates (179 GiB, 357K ms for k = 8) | read the rows with that key (~12M) |
| C. **one trace keyed by the tuple of the run's keys** | 1 trace + a small key directory | 1 integrate | read only the groups whose tuple holds a changed key: the same rows as B |

C is the in-between. The fact trace's key is the tuple (key₁, …, keyₖ) of every member's join key,
evaluated on the run's input row. With 1–4-row dimensions there are at most a few thousand distinct tuples
per worker (here ≤ 1·3·4·4·3·2·3·2 = 3,456, fewer in fact). A per-worker directory of the tuples present
(tuple → row count, managed, persisted) answers "which groups hold key v in position j" without touching
the trace. Then `GroupFor` reads exactly those groups, streamed if giant (§5.37). A member with many
keys (`dim_household`'s 72,002) would make the tuples nearly unique. Such a member stays out of the
tuple and keeps a per-key index of its own, option B for that member only. The rule: a member joins the
tuple when its dimension is broadcast-small (`BroadcastMaxRows`, default 1,000, or hinted). Otherwise it
gets an index, priced by how selective a change is.

**Feldera** has no operator for this. `CalciteToDBSPCompiler` (~l.1761) lowers each LEFT join without a
post-join filter to a `DBSPLeftJoinOperator`. In `crates/dbsp/src/operator/dynamic/outer_join.rs`
(`dyn_left_join`) that is an inner join against the "saturated" right side, which stands in a NULL row for a
missing key, with its own sharded left trace keyed by the join key: per join, what we do now (option B).
Its star join (`DBSPStarJoinIndexOperator`, `CreateStarJoins`, `multijoin/star_join.rs`) is inner-only
and needs every join in the tree on the same key. It combines aggregates (`combineAggregateList`) and trees
of inner joins on one key, not a fact with many dimensions on different keys.

#### 5.48.3 What it would save on tick 18

Restored tick 18 (xt25sjr), every operator of the segment:

| ops (restored tick 18) | worker-ms | GiB | wall (t_s) |
|---|---|---|---|
| whole view, 781–898 | 8.25M | 2,813 | 143–831 |
| hashed head, 781–835 | 4.58M | 1,304 | 143–525 |
| run A, 836–866 (6 broadcast joins + their index passes) | 2.05M | 815 | 524–697 |
| `dim_household`, 867–876 | 0.50M | 216 | 694–738 |
| run B, 877–887 (2 + index passes) | 0.47M | 227 | 736–776 |
| **836–887** | **3.01M** | **1,258** | 524–776 |
| of which the 8 broadcast joins | 1.78M | 635 | |
| of which the 8 index passes | 0.70M | 407 | |
| tail, 888–898 | 0.66M | 252 | 775–831 |

Per broadcast join (xt25fts2 `LJPHASE`, tick 18): touched-key walk 6–8 GiB, output rows 44–57 GiB
(840 pads instead: 44 GiB), left integrate 18–27 GiB / 33–53K ms, output build ~1.5 GiB. Between two
joins, an index pass decodes the spilled 36M-row delta, projects, groups and encodes it: 77–99K ms,
44–62 GiB each. The segment is balanced: 3.01M worker-ms / 12 ≈ 251 s against 252 s of wall.

A star run does one pass over its input, the input chain fused in as §5.46 fuses it. Per row it
evaluates k keys, makes k lookups in per-worker dictionaries of the decoded dimensions (rebuilt only on a
tick that changes one), builds the output row once (the §5.47 fold), and integrates the one trace. There
is no touched-key walk, since no group is formed to probe a dimension, and no intermediate 36M-row delta.
*Estimate*, from the parts above: one index pass (~95K ms, ~58 GiB) + one join's row build (~100–250K ms,
~45–57 GiB) + one integrate (~45K ms, ~23 GiB) ≈ **0.25–0.4M worker-ms and 125–140 GiB per run.**

| tick 18 (*estimate*) | worker-ms saved | GiB saved | wall |
|---|---|---|---|
| two runs (A, B), `dim_household` as today | 1.7–2.0M (9–11%) | 760–840 (11–12%) | ~−150 s |
| one run of nine, `dim_household` hinted | 2.6–2.75M (14–15%) | 1,120–1,135 (17%) | ~−220 s, and exchange 868 gone |

Wall follows worker-ms here, since the segment is balanced, less what GC already overlaps: 155 of the
tick's gen-2 collections fall in this segment. The estimate's weak point is the row build: building a row
from nine sources per fact row is not yet measured, so stage 1 below is a stand-in that checks it before
the compiler work.

**Peak RSS: no.** `XT_GC_TIMELINE` over the restored tick, by segment:

| segment | gen-2 GCs | max live after gen 2 | max committed |
|---|---|---|---|
| hashed head (143–525 s) | 100 | 5.4 GB | 39.0 GB |
| **broadcast runs (525–776 s)** | 155 | 7.2 GB | **23.8 GB** |
| tail (776–831 s) | 17 | 6.1 GB | 17.8 GB |
| rest of tick 18 (831–1,600 s) | 97 | 24.7 GB | 46.6 GB |
| output after the tick | 16 | 25.8 GB | **48.9 GB** |

(The restore itself, before the view's first operator, also reaches 48.9 GB committed. The restored
tick's memory is not faithful, §5.30, but the live run's peaks are also outside the chain, §5.47.) The
star segment is the lowest-committed part of the tick. The peak belongs to the operators after the view
(the rank in `fact_engagement_status_monthly_snapshot` and what follows) and to the output phase. A star
join lowers allocation, GC time and wall, and frees ~8 GB of cold trace disk. It does not move peak RSS,
and it does not restore the margin §5.44 gave up.

The larger items in the view are in the hashed head: exchange 818 (947K worker-ms, a skew wait before
`int_household_best_match`) and exchange-index 813 (547K, no allocation) are 1.5M ms of waiting. Exchange
827 re-shuffles by `account_id` straight after 824 had done so, because the fold drops the output's
partition claim (61K ms, 45 GiB). `int_customer_profile`, `int_household_best_match` and `int_account`
are 144–288K rows. Broadcasting them would remove 808, 818 and 827, and a star run could then start at
814. But 840 and 846 key on 814's output, so that needs members whose keys read an earlier member's
columns (below, not v1).

#### 5.48.4 The operator

`StarLeftJoinOp` (Core), per worker, for members j = 1..k:

- **Inputs:** the run's input delta ΔF (a Z-set, not indexed, on its incoming partition), and each
  member's right delta ΔDⱼ, indexed by its key (NULL keys dropped, broadcast at W>1, as now).
- **State:** the fact trace F, a `BlockedIndexedTrace` keyed by the tuple of the tuple-members' keys
  (value = the run's input row, already pruned to the columns the run and its consumer read); the tuple
  directory; and per member, its dimension trace Dⱼ (as each join's right trace now). It also holds a
  per-worker decoded dictionary of each small Dⱼ, rebuilt on a tick with ΔDⱼ ≠ 0. A large member also
  has its own per-key index of F.
- **Semantics.** Every member's key is a function of the input row r, so the chain's output is
  Σ_r w(r)·g(r, D₁…Dₖ), where g expands r against each member's matches (all rows of its key, weights
  multiplied; one NULL pad when none match or the key is NULL, the residual if any applied per candidate).
  That is linear in F for fixed D. The step is
  `ΔO = Σ_{r∈ΔF} g(r, D′) + Σ_{r∈F, r affected} (g(r, D′) − g(r, D))`, where D′ = D + ΔD and r is affected
  when some member's key of r is a key ΔDⱼ touches. Affected rows come from the directory plus `GroupFor`,
  or from the large member's index. With no ΔD (every fact tick here) the step is a streaming map plus
  one integrate, and never reads F.
- **Output:** built once, through the folded consumer projection when there is one (`JoinedRowView`
  generalised to k+1 segments), into `DeltaSpill.For` as now.

#### 5.48.5 The rest

- **Compiler.** Match in `CompileLeftOuterJoin` / `TryFoldJoinProjection`: walk down the left spine from
  the top LEFT join, through `Unwrap` and projection-only linear stages, collecting members. A member must
  be LEFT with `ResidualInOperator`, have no join-key GC frontier, have a small right side (a W-independent
  form of `ShouldBroadcastRight`: hint or estimate ≤ `BroadcastMaxRows`; at W>1 the same answer), and have
  no node shared with another consumer (`SharedPlanNodes`, the §5.47 guard). Its key and residual must
  rewrite, through the projections between, into expressions over the run's input row and, for a
  residual, its own dimension's columns. Stop at a filter, a hashed member, a shared node, or a key that
  reads an earlier member's columns. A run needs at least two members. The intermediate projections are
  composed at compile time by substituting column references, so no intermediate row is ever built. The
  bottom member's input chain is fused as in `CompileIndexInputCore`. `DBSPNET_STAR_JOIN=off` compiles
  today's chain. **Never capture `ctx` in the op's delegates** (§5.47): the test that holds each LEFT
  join to its own streams gets a star twin (each star op reads exactly its k+1 input streams).
- **W>1.** Broadcast: the fact stays where it arrived; every member is replicated; each worker's star is
  the serial one over its rows. Output claims no partition when a projection folds, otherwise the input's
  partition with `ShardDisjoint=false`, as a broadcast join now. Hashed members end a run in v1. At W=1 the
  same op, with no exchanges.
- **NULL keys.** A NULL key component never matches: that member pads. The tuple carries the NULL, and
  no ΔD can touch it, since right NULL keys are dropped.
- **Residuals.** A pair residual over the input row and the member's dimension is evaluated per candidate
  dimension row inside g. Match presence is then per (row, member), which per-row re-evaluation gives
  for free (no `ResidualOuterJoin` case split). A member that needs the anti-join rewrite
  (`CompileOuterJoinWithResidual`) ends the run.
- **The §5.47 fold.** The top member's consumer projection folds into the star's output build. The
  projections inside the run are absorbed by the compile-time substitution above.
- **Snapshot / checkpoint.** The op saves `fact.arrows` (the tuple-keyed trace, run layout, spanning giant
  groups as §5.18), `dimN.arrows` per member, `tuples.arrows` (the directory, so a restore does not scan
  the trace) and any large member's index. On re-shard, the fact is `ReshardPlacement.Anywhere` and the
  dimensions `OnEveryWorker` (the broadcast join's placements). It is a new operator type, so checkpoints
  from before do not restore (as with §5.46 and §5.47). With `DBSPNET_STAR_JOIN=off` they do.
- **Later (not v1):** members whose keys read an earlier member's columns, which would let a run absorb
  814–833 once those are broadcast. The tuple then holds the keys as evaluated at insert, and an affected
  row's re-evaluation moves it between groups. Also the `dim_household` reorder by the identity in
  §5.48.1, if hinting it is not wanted.

#### 5.48.6 Proposed stages

1. **Stand-in first:** the op over a synthetic 36M-row fact with nine 1–4-row dimensions (one 72K-row)
   against the chain, measuring B/row and ms/row. This checks §5.48.3's row-build estimate before any
   compiler work.
2. Op + compiler for runs of broadcast-small members whose keys come from the run's input, with the tuple
   directory (option C) and per-key indexes for large members. Tests: star ≡ chain ≡ batch PBT over signed
   streams in which **dimensions change while the fact is non-empty** (inserts, deletes, a key gaining and
   losing its only row, multiplicities, NULL keys both sides, a pair residual), W=2/4/8 ≡ serial, four
   checkpoint layouts ≡ the unstarred twin, the stream-reach test. Mutants: affected rows not
   re-evaluated, old dimensions used for ΔF, the directory not updated on a delete, a NULL key matching.
   Suites: default, forced and forced+critical.
3. Measure from scratch, hinted (xt25fts2's setup): the eight dimensions, then with `dim_household` added.
   Views identical, tick 18 step, allocation, the view's `OPRANGE` total, peak RSS (expected unchanged).

Size, *estimate*: op ~500 lines, compiler ~400, tests ~800.

**Decided (2026-11-12, Curt):** build option C (stages 1–3 above); in parallel, a feasibility study of
the `dim_household` reorder (soundness of `(L ⟕p A) ⟕q B = (L ⟕q B) ⟕p A` under multiplicities, NULLs and
residuals; where it would go in the planner; cost against simply hinting the view), as a short note here.
The two are independent: the reorder is a logical-plan rewrite before compilation, the star match runs in
`CompileLeftOuterJoin`, and without the reorder the star just gets two runs. The hashed-head question (3)
is deferred: those operators (781–835) are upstream and independent of v1; revisit if stage 1 comes in
under estimate, since they are as large as the star's whole saving.

**Was open for review:** (1) option C as described, or plain A (one unindexed trace, full rescan on a
dimension change, simpler and free on this workload); (2) whether hinting `dim_household` is acceptable or
the reorder should be built; (3) whether this is worth doing before the items in the hashed head (the
818/813 skew waits, 1.5M ms, and the redundant `account_id` re-exchange), which are as large and
untouched.

#### 5.48.7 Stage 1: the stand-in

`dotnet run -c Release -- starjoin [factRows] [runs] [arms]` (`StarJoinStandIn`, DbspNet.Benchmarks, which
now references DbspNet.Persistence so block formats load). A fact of 3M rows, one worker's share of tick 18,
LEFT-joins the nine dimensions of runs A and B in the view's order (`dim_household`, 72,002 rows, 7th), with
every key a `COALESCE` over a fact column and the view's 12 output columns. The arms run one after another
in one process (Mac mini M4, server GC), with tick 0 loading the dimensions and tick 1 the fact:

- **chain**: the compiled program at W=1, as the real broadcast joins run (fused index passes, §5.46;
  folded projections, §5.47; blocked traces);
- **base**: the same source and output with no joins (`1 AS ..._key`), which a star pays too;
- **star**: a prototype pass. Per fact row it computes nine keys and makes nine dictionary lookups, then
  builds the output row once into the output's delta builder (spilling when on). After that it does one
  integrate of the fact into a `BlockedGroupTrace` keyed by the tuple of the nine keys;
- **star8**: the same, with `dim_household` out of the tuple and in a per-key index of its own (option B for
  a large member), so two integrates.

Chain cost is the chain step minus the base step. The star's cost is its pass measured directly. Medians of 3:

| 3M-row fact | chain − base | star | star / chain | star8 | star8 / chain |
|---|---|---|---|---|---|
| managed deltas, ns/row | 7,510 | 1,731 | 23% | 2,078 | 28% |
| managed deltas, B/row | 5,562 | 1,664 | 30% | 1,701 | 31% |
| **`STEP_SPILL_ROWS=262144` + spill (xt), ns/row** | **12,583** | **1,854** | **14.7%** | 2,166 | 17.2% |
| **same, B/row** | **20,038** | **1,779** | **8.9%** | 1,812 | 9.0% |

In the xt setting every intermediate delta of the chain is block backed. Each of its nine joins then costs
2.3–4.3 s and 3.2–4.5 GiB, and each index pass between two joins 1.3–2.1 s and 2.5–3.5 GiB. The star's
costs barely move with spilling, because it has no intermediate deltas. §5.48.3 estimated the star at 8–13%
of the segment's worker-ms and ~10% of its allocation. The stand-in gives 14.7% and 8.9%: allocation is on
the estimate, time a little over it. Applied to the restored tick's 836–887 (3.01M worker-ms, 1,258 GiB),
one run of nine would save about **2.57M worker-ms and 1,145 GiB** (*estimate*, from these ratios), close to
§5.48.3's 2.6–2.75M and 1,120–1,135 GiB. The stage passes, so stage 2 is justified as estimated.

Where the star's own cost goes (xt setting, per run): the row build is 2.7 s and 2.9 GiB (0.9 µs, ~1 KB a
row), and the integrate 2.9 s and 2.2 GiB. **The integrate is half the star.** The prototype keys the trace by
the tuple and stores the whole fact row as the value, so every key column is encoded twice. It also builds
the indexed delta managed and lets the trace freeze it, where a real index pass gives the trace block runs to
adopt (D4, §5.22). Stage 2 should store the value without the tuple's columns, or build the indexed delta
with the trace's format.

Two findings for stage 2's design:

- **A 72K-key member is cheaper inside the tuple on the steady tick.** star (1 integrate, 2.68M distinct
  tuples of 3M rows) beats star8 (2 integrates, 3,600 tuples) by 0.3 µs a row. The price is the tuple
  directory: with `dim_household` in the tuple it holds ~2.7M entries a worker instead of a few thousand,
  and a household change reads its groups through the directory, not an index. v1 keeps §5.48.2's rule (a
  large member gets its own index). Its cost on the steady tick is the 17% vs 15% above.
- **The input arrives managed here.** In the real run the star's input is a block-backed delta from the
  hashed head, decoded once. That costs about one index pass, ~0.8 µs and 0.6 KB a row by the chain's
  first `ApplyOp` here, which §5.48.3's estimate already counted.

Not measured: dimensions changing (the affected-row path), W>1, and the real fact's width.

#### 5.48.8 The dim_household reorder (feasibility)

The question from §5.48.1: move `dim_household` (op 874) out of the broadcast runs with
`(L ⟕p A) ⟕q B = (L ⟕q B) ⟕p A`, so that 840–866 and 882–887 become one run of eight, or hint it
(`DBSPNET_BROADCAST_VIEWS`) and make one run of nine. Code read at b41830f; anything not read is marked.

**Soundness.** Write a LEFT join's output for one left row l as
`g_A(l) = Σ_a w_A(a)·[p(l,a)]·(l,a) + [¬m_A(l)]·(l,⊥_A)`, where the sum runs over A's support,
`m_A(l)` is "some row of A with l's key passes p" (presence; NULL left key: false, NULL right keys dropped),
and ⊥_A is A's NULL pad. Then `L ⟕p A = Σ_l w_L(l)·g_A(l)`, linear in L for fixed A. For the chain,
`(L ⟕p A) ⟕q B = Σ_l w_L(l) Σ_{x ∈ g_A(l)} w_x·g_B(x)`. If q reads only x's L-part (and B), `g_B(x)` is
`g_B(l)` with x's A-part carried along, so the whole is `Σ_l w_L(l)·(g_A(l) ⊗ g_B(l))`: every pair of one
A-outcome and one B-outcome, weights multiplied. ⊗ is symmetric up to column order, so the other order
gives the same rows with `[L|B|A]` instead of `[L|A|B]`. Duplicates: if l matches a₁..aₘ (weights αᵢ) and
b₁..bₙ (βⱼ), both orders emit the m·n rows `(l,aᵢ,bⱼ)` with weight `w_L(l)·αᵢ·βⱼ`; one side unmatched
replaces its factor with the single pad of coefficient 1, in either order. Nothing in the argument uses
positive weights, so it holds for any signed Z-sets L, A, B. The operators are incremental, but each
computes the delta of this function of its integrated inputs (what the incremental ≡ batch PBTs check), so
two plans that agree on the integrated relations at every tick agree on every output delta. The presence
test for A is evaluated against A and l in both orders, so a key whose A-rows sum to zero weight behaves
identically in both (the cancellation caveat on padded-side narrowing in `PruneJoinInputs` is orthogonal).

The rewrite is valid when all of these hold:

1. Both joins are `JoinPlan { JoinType: LeftOuter }` (an INNER p also commutes with a LEFT q under the
   same conditions; RIGHT/FULL do not, since they pad the L side).
2. q's left equi-key columns and q's residual, traced through any projections between the joins, read
   only L's columns (and, for the residual, B's). This is the one real condition. A key or residual that
   reads any A column, **including inside `COALESCE(a.x, l.y)` or `a.x IS NULL`**, depends on whether A
   padded and does not commute. p never reads B (B is not below it in the original). A `COALESCE` over a
   column an *earlier* join padded is fine: that column is part of L, unchanged by the swap. Here every
   broadcast key is such a `COALESCE` (`mhmv`, `idlmv`, `smv`, §5.48.1), and 874's key
   (`tilmv.household_id`) reads 824's column, so the condition holds for 874 against all eight.
3. Keys and residuals are deterministic (no `NOW()`; temporal filters are their own plan node anyway).
4. Only projections between the two joins (no filter, aggregate, TOP-K). A filter on L-only columns could
   be pushed below first; v1 stops instead.
5. The intermediate `L ⟕p A` has no other parent (`SharedPlanNodes`/`PlanCse` sharing), or the rewrite
   would compile it twice.
6. Each join keeps its own `AllowNullKeys` and residual; the residuals are re-indexed: p's from `[L|A]` to
   `[L|B|A]` (A columns +|B|), q's from `[L|A|B]` to `[L|B]` (B columns −|A|).
7. A projection on top restores `[L|A|B]` order. Nullability needs no fix: A's and B's columns are
   nullable in both orders (`MakeSideNullable`, Resolver.cs:2472).

**Where it would go.** Logical plans are built in `Resolver.ResolveJoin` (src/DbspNet.Sql/Plan/Resolver.cs
~l.2372–2500). A computed key such as a `COALESCE` is hoisted into a synthetic `__jkl` column by a
widening `ProjectPlan` on the left input, and a stripping projection goes above the join (l.2418–2499), so
after `PlanOptimizer` composes projections each link is `Project(Join(Project(prev), dim))`; join keys are
column indices only (`JoinEquality(int LeftIndex, int RightIndex, SqlType)`, LogicalPlan.cs:428). The pass
therefore matches `Join_B(π(Join_A(L', A)), B)`, substitutes π into B's key columns and residual
(`ExpressionRewriter.CollectColumnIndices` for the check, the substitution the projection composition
already uses), and emits `σ(Join_A'(Join_B'(Widen_eB(L'), B), A))`, with `Widen` hoisting B's key
expressions over L' as the Resolver does and σ the restoring projection. Repeated, it carries 874 past
the six joins of run A, to just after 833.

It cannot live inside `PlanOptimizer.Optimize` (Optimizer/PlanOptimizer.cs:52): that runs without sizes
(its own doc lists join reordering as not applied), and which joins are "small" decides the rewrite. The
sizes exist only in `TryCompileProgramParallel` (Compiler/PlanToCircuit.cs:579): base counts from
`CompileOptions.RelationRowCounts` (the deploy's Delta-log counts, plus hinted views at 1 row,
`BroadcastJoins.WithHints`, Server/BroadcastJoins.cs), and view estimates from
`CardinalityEstimator.Estimate` (max of a join's sides, `Unknown` when any input is unknown), filled in
dependency order at PlanToCircuit.cs:649–659. The pass would sit right there: after `Optimize` and the
view's estimate, classify each LEFT join's right side with the same test as `ShouldBroadcastRight`
(PlanToCircuit.cs:1133, leaf relation and estimate ≤ `BroadcastMaxRows`), reorder so small members are
contiguous, then run `Optimize` again so `PruneJoinInputs` (PlanOptimizer.cs:554, LEFT joins without a
residual included) narrows the new join inputs and the projections compose. The serial `CompileProgram`
(l.338, Optimize at l.476) has no counts, and `DbspNetEngine` passes `CompileOptions` only at W>1
(Server/DbspNetEngine.cs:~202), so the rewrite is parallel-only unless the star's W-independent size test
(§5.48.5) gets counts at W=1 too.

So the planner never knows `dim_household` is 72K rows; it knows only "not ≤ 1,000 or unknown" (which of
the two on issue #2's deploy is not verified). The reorder needs no more than that: it moves the joins
the broadcast test calls large out of the way of the ones it calls small.

Interactions: `PruneJoinInputs` is re-run, as above. The §5.47 fold (`TryFoldJoinProjection`,
PlanToCircuit.cs:3490) and `SharedPlanNodes` (l.2006) are computed per view at compile, after the pass,
so they see the new plan; σ is the top join's consumer projection and folds like any other. Broadcast is
unchanged per join (the same right sides, the same test). Checkpoints: the broadcast choice is recorded
in checkpoint metadata (`compile.broadcast`) and a restore compiles with it, so a deterministic rewrite
of plan + recorded counts reproduces on restore. A checkpoint from before the rewrite has a different
operator sequence and schemas (each join's left row is now a different width) and will not restore
(operators carry a `SchemaFingerprint`; matching by build position is my reading, not verified); a
`DBSPNET_JOIN_REORDER=off` switch, recorded in the same metadata, keeps old checkpoints restorable.

**Cost against hinting.** From §5.48.3 (restored tick 18): runs A and B are 2.05M + 0.47M worker-ms and
815 + 227 GiB; the `dim_household` segment 867–876 is 0.50M / 216 GiB; a star run is *estimated* at
0.25–0.4M / 125–140 GiB.

| tick 18 (*estimate*) | worker-ms saved | GiB saved |
|---|---|---|
| two runs, no reorder, no hint | 1.7–2.0M | 760–840 |
| reorder: one run of eight, 874 hashed (868 stays) | 2.1–2.3M | ~900–920 |
| hint: one run of nine | 2.6–2.75M, less one per-key index integrate (~45K ms, ~23 GiB) | ~1,100 |

The reorder recovers about half of what the hint adds over two runs (~0.4M of ~0.9M worker-ms,
~35 s of wall at W=12). The hint's remainder is exchange 868 and 874's own left trace, which a hashed
874 keeps wherever it sits. Moving 874 to just after 833 rather than after 887 means 868 ships the
narrower pre-dimension row; that it is then cheaper than today's 0.50M is not measured.

What the hint costs: `dim_household` replicated, 72,002 × 12 = 864K rows, pruned to the columns the view
reads. At 100–300 B a row that is ~0.1–0.25 GB in all (*estimate*, width not measured), held and
checkpointed once per worker, against a 48.9 GB peak that sits elsewhere (§5.48.3). Inside the star a
72K-key member makes tuples nearly unique, so it needs its own per-key index of the fact (§5.48.2,
option B for that member). That index is already in stage 2's scope (§5.48.4 "a large member also has its
own per-key index of F"), so the hint adds no build work beyond what is decided.

What the reorder buys that the hint does not: no hint to maintain (one goes stale if the view grows),
no replicated 72K dimension, and, if it is built *instead of* the large-member index, a v1 star whose
members are all tuple members. How general: it applies wherever a chain of LEFT joins interleaves small
and large right sides and the later keys come from the chain's input, the common shape of a dbt-style
staging view. But it has no cost model; it only sorts by the broadcast test, which an unknown count turns
off. Size, *estimate*: the rewrite ~200–250 lines (match, the condition-2 check through projections,
substitution, residual re-indexing, σ), wiring and a recorded switch ~50, tests ~300–400 (reordered ≡
original ≡ batch PBT over signed streams with duplicates both sides, NULL keys both sides, pair
residuals, and refusal mutants: a `COALESCE` over A's column in q, a filter between, a shared
intermediate).

**Recommendation.** Hint `dim_household` for the stage 3 measurement: no code, the largest saving, and the
large-member index it needs is already in stage 2. Do not build the reorder now. Build it only if stage 2
drops the large-member index to shrink the op, or if another workload shows interleaved runs with no
view to hint. The soundness argument above stands either way, and side condition 2 is the check any
future join reordering here has to make.

#### 5.48.9 Stage 2: the operator and the compiler

**Built.** `StarLeftJoinOp` (Core) and `TryCompileStarJoin` (`PlanToCircuit.StarJoin.cs`), on by default,
`DBSPNET_STAR_JOIN=off` (or `StarJoinMode.Enabled`) compiles the chain.

*The match.* `CompileLeftOuterJoin` first tries the star. From the join it was called for, the compiler walks
down the left spine through projections and inlined references, collecting members. A member is a LEFT join
with an equi-key, no null-safe keys, a residual the operator takes (`ResidualInOperator`), no join-key GC,
and a leaf right side that is small: broadcast at W>1 (`ShouldBroadcastRight`), or at W=1 the same size test
on `RelationRowCounts`. No node on the way may be shared (`SharedPlanNodes`) or already compiled. Every
expression of the run is then rewritten, by `SubstituteViaProjection` through the projections between the
members, over one *combined row*: the run's input row, then each member's dimension row, bottom member
first. A member's key must read only the input row; its residual, the input row and its own dimension. A
member whose key reads an earlier member's column (`split` in the tests) cuts the run. The run restarts
above it, and the joins up to it become the run's input, where a run of their own may form. A run needs two
members. The top member's consumer projection (the §5.47 fold) is the output. It reads the top join's left
columns lazily, as expressions over the combined row, so a projection that drops most columns never
evaluates them. Without a projection, the output is the top join's row. No intermediate row is built.

*The operator.* Its state is one fact trace keyed by the tuple of every member's key (nullable columns, a
NULL component pads that member), valued by the run's input row, and one trace per dimension, as a join's
right trace. Its input is the run's input stream with its Filter/Project chain fused in, and each member's
right side, NULL keys dropped and broadcast at W>1. The step implements §5.48.4's
`Σ_{ΔF} g(r, D′) + Σ_{F affected} (g(r, D′) − g(r, D))`. A residual decides match presence per (row,
member): some row of the key passes it, as `ResidualOuterJoin` decides. A dimension's groups are cached per
key, kept while the dimension does not change, and reset past 2¹⁷ entries, because unmatched keys cache too.
The fact's indexed delta is built in the trace's block format (`DeltaSpillGroups.For`), so a huge one spills
as it is built and the trace adopts its runs, as an index pass's does.

*The directory, changed from §5.48.2.* Stage 1 showed the 72K-key `dim_household` is cheaper *inside* the
tuple than as a per-key index, so v1 has no per-key indexes: every member joins the tuple. The directory is
then a set of the tuples the trace may hold, a superset filled as rows arrive. It is capped at 2¹⁶ tuples a
worker (with `dim_household` in the tuple, ~2.7M would be a managed set of GBs), and it is not persisted. With
no directory (past the cap, or after a restore), a dimension change scans the fact trace's keys (blocked:
`StreamEntries`, keys only), re-evaluates the affected groups, and rebuilds the directory if it fits. That tick
also adds its own delta's tuples, which the scan of the old fact cannot see: the checkpoint test caught that
case. In this workload no dimension changes while the fact is non-empty, so the scan never runs.

*Placement and snapshot.* At W>1 the fact never moves; every member is replicated. `fact.arrows` is
`ReshardPlacement.Anywhere` and each `dimN.arrows` is `OnEveryWorker`. The output claims no partition. A new
operator type, so checkpoints from before do not restore unless `DBSPNET_STAR_JOIN=off`. Each op's delegates
are made in methods of their own: a lambda in `TryCompileStarJoin` would share a closure with the one that
captures the builder (the §5.47 landmine).

**Tests** (`StarJoinTests`, 14, plus a conformance exemption: the conformance shapes compile without row
counts, so no star forms there). Over 16 ticks of signed streams in which every dimension changes while the
fact holds rows (a key gaining and losing its only row, a key with two rows, NULL keys on both sides,
duplicate fact rows, deletes, a pair residual `f.amt >= d3.lo`, two-column and computed `COALESCE` keys):
- star ≡ chain on every tick, managed and blocked, and ≡ a from-scratch recompute of all inputs in one tick;
- the runs form where they should: four members; two with no consumer projection; the `split` view as two
  runs of two around the join whose key reads a member's column; none across a filter on the padded side;
  none without row counts;
- W=2/4/8 ≡ the serial chain;
- the four checkpoint write/read layouts continue ≡ the chain, through the directory-less key scan;
- past a directory cap of 3, dimension changes scan the keys and stay right;
- each star reaches exactly its k+2 streams, serial and in every replica.

**Mutants**, each run against `StarJoinTests`:

| mutant | result |
|---|---|
| affected rows not re-evaluated | 11 fail |
| old dimensions used for ΔF | 11 fail |
| ΔF tuples not added to the directory | 11 fail |
| a dimension's cache not renewed after it changes | 11 fail |
| the residual ignored | 11 fail |
| a rebuilt directory missing its tick's delta (the bug above) | 4 fail (the checkpoint tests) |
| a NULL fact key looked up; or the right side keeping NULL keys | 0 fail each: equivalent, either guard alone keeps a NULL from matching. Both removed: 11 fail |

**Suites:** default, forced and forced+critical, 3,689 each (3,688 pass, 1 skipped as before).

#### 5.48.10 Stage 3: measured from scratch

Live, from scratch, as xt25fts2 (§5.47): W=12, 48 GiB heap, `DBSPNET_STEP_SPILL_ROWS=262144`, spill on,
`XT_OP_PROFILE=1`; the binary is dca4350 (`~/xtpcds/bin-star`). xt25star8 hints the same eight dimensions,
xt25star9 adds `dim_household`:

| batch 1 | xt25fts2 (b587769) | xt25star8 | xt25star9 |
|---|---|---|---|
| star operators (members) | — | 2 (6 + 2) | 1 (9), plus one in `int_hist_active_28d` |
| operators | 1,968 | 1,918 | 1,868 |
| batch duration | 2,552 s | **2,416 s (−5.3%)** | **2,375 s (−6.9%)** |
| tick 18 step | 1,457 s | **1,304 s (−10.5%)** | **1,272 s (−12.7%)** |
| tick 18 GC pauses | 659 s | 576 s | 570 s |
| tick 18 worker time | 17.46M ms | 15.63M (−1.82M) | 15.24M (−2.22M) |
| tick 18 allocation | 6,709 GiB | 5,854 (−855) | **5,550 (−1,159, −17%)** |
| the star operators, tick 18 | — | 375K + 225K ms, 137 + 90 GiB | 432K ms, 159 GiB (+139K, 24 GiB) |
| tick 18 end live / pressure peak | 22.1 / 46.5 GB | 22.7 / 45.5 GB | 22.6 / 47.1 GB |
| spill disk peak | 85 GB | 76 GB | 73 GB |
| peak RSS | 48 GiB | 48 GiB | 49 GiB |

All 96 views have the same row counts as xt25fts2 in both runs (`work/batch1.json`, `model_rows`).

**Against the estimate.** §5.48.3 put two runs at 1.7–2.0M worker-ms and 760–840 GiB saved, and one run of
nine at 2.6–2.75M and 1,120–1,135 GiB. Measured: 1.82M / 855 GiB, and 2.22M / 1,159 GiB. Allocation is on the
estimate or a little better. Time is on it for two runs and ~15% under it for nine. The nine-member star costs
432K ms where a six-member one costs 375K. Its tuple holds `dim_household`'s 72K keys, so the integrate groups
~3M nearly unique tuples a worker (stage 1's star arm, §5.48.7), and the hinted `dim_household` broadcast
replaces exchange 868. Each star operator lands inside §5.48.3's per-run estimate of 0.25–0.4M ms and
125–140 GiB.

**Peak RSS** is unchanged, as §5.48.3 said: the chain was the tick's lowest-committed segment. xt25star9's
pressure peak is 0.6 GB higher than xt25fts2's, with `dim_household` replicated ×12. Hinting it buys 32 s of
tick 18 over star8 and a second star in `int_hist_active_28d`. Whether that is worth recommending to the
reporter turns on the same margin as §5.44's hint.

**What is left in the view.** The hashed head (781–835: the 818/813 skew waits and the redundant 827
re-exchange, §5.48.3) is now most of `int_engagement_status_transaction`. That is the deferred item (3).

### 5.49 A hashed LEFT join split on its hot key (2026-11-12)

§5.48.3 left the hashed head of `int_engagement_status_transaction` (781–835 then, renumbered since) as the
deferred item: 1.5M worker-ms of exchange waits and a redundant re-exchange.

**Instrument.** `XT_PROF_OPS=a-b` now also prints `OPWORKER` lines: each in-range operator's time on each
worker (replicas numbered as first seen). An exchange that only waits shows near-equal times on eleven
workers and ~0 on one; the operator before it shows the reverse.

**The skew.** xt25headdiag (xt25star9's setup, from scratch):

| op (tick 18) | worker 4 | the other eleven |
|---|---|---|
| 780 `ApplyOp` after the exchange by `customer_path` | 24.8 s | ~2 s |
| 782 `ExchangeIndexOp` | 0 | ~50 s waiting |
| 783 LEFT join `int_customer_profile` | 68 s | ~9 s |
| 787 `ExchangeOp` | 23 s | ~83 s waiting |

`base_filtered_fact` computes `customer_path = LOWER(COALESCE(imlmv.customer_path, 'NOT APPLICABLE'))`, and
most fact rows miss the lookup: `int_engagement_customer_lookup` has 2.0M rows for 9.68M distinct
engagements. The join on `customer_path` is hashed (`int_customer_profile`, 144,001 rows, is over
`BroadcastMaxRows` = 1,000), so every padded row lands on the worker `'not applicable'` hashes to. In DuckDB
over the SF25 sources, `account_id` and `entity_path` are balanced (top account 0.13% of the fact, 12 hash
buckets within 4%). The skew is the derived key alone.

**Built.** `CompileLeftOuterJoin`, hashed at W>1 (not broadcast, no join-key GC): `HotLeftKey` traces each
left key column down through projections, inlined views and CTE bodies to the expression that computes it.
If that expression reads a nullable column and is a non-NULL constant when its inputs are NULL, the constant
is the hot key. Every row the lookup padded has that value. `CompileHotSplitLeftJoin` then emits two LEFT joins:
- **hot:** left rows whose key is the hot value, not exchanged, against the right side's rows of that key,
  broadcast. The left trace is `Anywhere` and the right `OnEveryWorker`.
- **cold:** everything else, through the usual hashed join, with NULL keys bypassing it and padded.

Equality on the key partitions the join, so the union of the two is the join. The output claims no partition.
`DBSPNET_HOT_KEY_SPLIT=off` restores the plain join. It is a static rule: the split is right for *any*
constant, and it only pays when the padded rows are many. The cost when they are few is two filters, one
more join operator and a broadcast of one right group.

**The landmine on the way.** The first measured run (xt25split9) did not split: the parallel program compile
does not inline CTEs, and the walk stopped at the `CteScanPlan`. The tests used an inline subquery, so they
passed. `ColumnSource` now reads CTE bodies (analysis only; a CTE seen twice ends the walk), and a `cte` test
view pins it; without the step it fails. A second near-miss: the run's binary directory
`~/xtpcds/bin-split` already existed from an older arc, so the first launch ran a stale binary. It was
caught and killed. Check the directory first.

**Tests** (`HotKeySplitTests`, 13): parallel W=2/4/8 ≡ serial on every tick while the right side's hot group
comes and goes (gains a row, changes it, loses it), with deletes, NULL lookup keys, a pair residual, an
aggregate over the join, a key NULL on some rows (`CASE`) that still has a hot default, and the key computed
in a CTE. The split forms on those views and not on `LOWER(lk.cp)`, whose value is NULL at NULL input. The
detected hot values are `'not applicable'` and `'none'`. A checkpoint continues, re-sharded W=4→3 and W=4→4.
`StarJoinTests` gains a re-sharded parallel checkpoint (W=4→3, 2→5). `BroadcastLeftJoinTests` counts
size-based broadcasts with the split off. Mutants caught: the hot right group hashed instead of broadcast (5
fail), the cold side keeping the hot rows (5), the cold right holding only the hot group (5), NULL-key pads
dropped (5, after the `nullk` view closed the gap that let it survive), a wrong hot value (2, by the
hot-value test; correctness alone cannot see it), no CTE step (1). Suites: default, forced and
forced+critical, 3,702 of 3,704 pass before the `BroadcastLeftJoinTests` fix (that test only), 1 skipped.

**Measured** live, from scratch, xt25star9's setup (nine dimensions hinted):

| batch 1 | xt25star9 | xt25hot9 |
|---|---|---|
| batch duration | 2,375 s | **2,252 s (−5.2%)** |
| tick 18 step | 1,272 s | **1,149 s (−9.7%)** |
| tick 18 GC pauses | 570 s | 562 s |
| tick 18 worker time | 15.24M ms | 13.76M ms (−1.48M) |
| tick 18 allocation | 5,550 GiB | 5,496 GiB |
| operators | 1,868 | 1,888 |
| tick 18 end live / pressure peak | 22.6 / 47.1 GB | 24.2 / 47.6 GB |
| peak RSS | 49 GiB | 49 GiB |

All 96 views have the same row counts as xt25fts2. In the head every operator is now balanced (op 783, the
`int_customer_profile` join: 16.0–16.8 s on every worker), and the two waiting exchanges are gone from the
slow list. Since b587769 (xt25fts2) the batch is 2,552 → 2,252 s (−11.8%) and tick 18 1,457 → 1,149 s (−21%).

**Not built: the re-exchange.** Old 827 (now 796, ~60K worker-ms, 45 GiB, 0.4%) re-shuffles by `account_id`
straight after a join keyed by it. The §5.47 fold drops the output's partition claim. But joins never elide
their exchange, only aggregates do, so restoring the claim alone would not remove it. Both together are a
small, separate change.

**The next lever: a global rank on one worker.** The largest wait on tick 18 is now op 1304
(`ExchangeIndexOp` in `int_hist_active_candidates_28d`, 1.15M worker-ms, 8.3%, no allocation).
`OPWORKER` (xt25split9) shows what it waits for: in `fact_engagement_status_monthly_snapshot`, the
`PartitionedRankOp` after exchange 1277 runs 79.7 s on worker 8 and 0 on every other, then its `ApplyOp`
11.7 s on worker 8 alone. The view ends in `ROW_NUMBER() OVER (ORDER BY dim_date_key, household_key, …)`
with no `PARTITION BY`, over 15.2M rows: one partition, so one worker, by construction. Neither a hint nor
a key split helps. It needs a range-partitioned rank: workers own ranges of the order key (boundaries
sampled on the first large tick), rank locally, and offset by the row counts of the ranges before them,
exchanged each tick. A change in range w shifts every rank after it, so the output stays O(rows after the
change) as the serial rank's does. Worth ~80–90 s of tick 18 wall (~7%), at a size like §5.48's. Not
started.

### 5.50 A global rank in ranges of its order key (2026-11-12, design)

§5.49 ends on the largest wait left on tick 18. `fact_engagement_status_monthly_snapshot` ends in
`ROW_NUMBER() OVER (ORDER BY dim_date_key, household_key, …)` with no `PARTITION BY`. A rank like that has
one partition, so it runs on one worker. This section designs a rank that splits the work by ranges of the
order key, then checks it with a stand-in before any compiler work.

#### 5.50.1 What it costs now

From xt25split9 (§5.49's setup, `XT_PROF_OPS` over the view), tick 18:

| op | what | worker 8 | the other eleven |
|---|---|---|---|
| 1277 `ExchangeOp` | gather to worker 0 (`GatherToWorkerZero`) | 8.4 s | ~1.1 s each (sending) |
| 1278 `PartitionedRankOp` | the global rank, 15,159,841 rows in, 1 partition | **79.7 s**, 24.7 GiB | 0 |
| 1279 `ApplyOp` | `TRY_CAST(ROW_NUMBER() …)`, the output projection | 11.7 s, 16.3 GiB | 0 |
| 1280 `IntegrateOp` | the view's integrated output | 2.7 s | 0 |

The view's tail spans 1,358.8 → 1,459.9 s, 101 s of wall. For that whole time the other eleven workers
wait in the next exchange: op 1304, 1.15M worker-ms (8.3% of the tick). The rank's `RANKPHASE`: one
partition touched, 15.16M rows read. Its allocation is 8.4 GiB old rows, 9.2 integrate, 0.5 new, and 5.4
emit. The partition was empty before the tick, so "old" is the delta decoded by the touched-partition
pass. The time has no phase split. Most of it, *estimate*, is 15.2M `SortedDictionary` inserts at ~24
comparisons each, every comparison a boxed ten-column `SortKeyComparer`.

The global rank's state is deliberately managed. `CompilePartitionedRank` gives a rank with no
`PARTITION BY` no block format, because "its one partition is touched every tick on worker 0". The
operator also keeps the widened output of a partition larger than `PromoteRows` (`_window`). So worker 0
holds two managed copies of 15.2M rows, one sorted and one widened. Every tick that touches the partition
recomputes the whole ranking (`ComputeWindow` over all of it) on that one worker.

**It is a pattern, not one view.** 23 of the 96 models use `ROW_NUMBER() OVER (ORDER BY …)` with no
`PARTITION BY`, the dbt surrogate-key idiom (`primary_key`). Their outputs total 18.15M rows at SF25. This
view has 15.16M of them. The others are `fact_purchase_quantity_monthly_snapshot` 1.95M,
`fact_purchase_activity_monthly_snapshot` 0.67M and `fact_customer_status_monthly_snapshot` 0.17M, and the
rest are at most 72K (`dim_household`). All 23 are `ROW_NUMBER`. In this view the ORDER BY columns are
exactly the `GROUP BY` columns, so its rows are distinct in the order key. The design must not depend on
that.

**Other engines.** Feldera's `row_number_custom_order` (`crates/dbsp/src/operator/dynamic/group/row_number.rs`)
shards by the partition key (`dyn_shard_accumulate`). `RankAggregate` indexes the input by the `PARTITION
BY` keys, so with none there is one key and one worker. Its trace stores `(value, (row_number, num_rows))`
and walks the delta and trace together, the same per-group shape as ours. Spark moves an unpartitioned
window to a single partition and logs a warning that it does so. Neither engine has a range-partitioned
rank, so there is no Feldera assumption to adopt here.
The closest precedent is Spark RDD's `sortBy` followed by `zipWithIndex`. `sortBy` range-partitions on
sampled splitters. `zipWithIndex` first counts every partition, then numbers each one from the sum of the
counts before it. This design does the same thing incrementally.

#### 5.50.2 The idea

Number the rows by ranges of the order key. Every worker owns one range. For a row r in range w:

    rank(r) = local rank of r within range w + (rows in ranges 0 … w−1)

The first term is today's single-partition rank over 1/W of the rows. The second is a prefix sum of W
counts that every worker can hold, because each tick's change to every range's count is known when the
delta is routed. **The result is correct for any choice of boundaries.** Boundaries affect only how evenly
the work is spread, so choosing them is a performance decision that can be revisited at any tick.

- **Boundaries compare the ORDER BY keys only** (`sortKeyOnly`, not the total order with its whole-row
  tie-break). A tie group then never straddles two ranges, which makes `RANK` correct with the same offset
  (1 + the rows strictly before). `ROW_NUMBER` breaks ties by the total order inside the range, as it does
  today. `DENSE_RANK` would need a count of each range's distinct tie groups. The routing pass cannot know
  that count without the state, so `DENSE_RANK` keeps the gather in v1. A giant tie group stays on one
  worker, which is inherent.
- **Range of a row:** the number of splitters `s` with `sortKeyOnly(s, r) ≤ 0`, by binary search. That is
  ⌈log₂ W⌉ = 4 comparisons at W = 12, against the ~24 a `SortedDictionary` insert makes into 15.2M rows.
  Multiplicities count as rows: a weight-w row takes w positions, as `Ranker.Next` gives them.

#### 5.50.3 The per-tick protocol

One operator, `RangeRankOp`, replaces the `GatherToWorkerZero` exchange and the rank. It owns its
exchanges (`ParallelBuildContext.OpenExchange`, like `ExchangeOp`). Every replica holds the
same splitters and the same vector of W range counts.

1. **Count barrier** (every tick, W longs). Each worker publishes its delta's net weight. Every replica
   now has the new total N′ and applies the same rule. It re-splits when `N′ ≥ T_min` and
   `N′ ≥ 2·N_split`, where `N_split` is the total at the last split.
2. **Sample barrier** (only on a re-split tick). Each worker samples k rows from its delta's inserts and
   its own state, each weighted by its count / k (k = 1,024, *to be set by the stand-in*). Every replica
   merges the samples in worker order, sorts them with the total order and takes the same W−1 weighted
   quantiles. The merge and pick after the all-gather must be deterministic. The sampling itself need not
   be, since every replica reads the same gathered sample. Every worker then hands its whole state to the
   routing step and retracts its whole old output.
3. **Route barrier** (every tick). Delta rows go to their range's owner, and on a re-split tick so do the
   moved state rows. Each cell of the W×W grid also carries the sender's net weight for that destination.
   Every worker reads all W² counts (with `Read`, not `Take`) and its own column of rows. So each replica
   learns every range's count change without a fourth barrier.
4. **Local step.** Integrate. `offset_old` = Σ count_old over v < w, and `offset_new` from the new
   counts. Emit the diff of (local rank + offset):
   - offsets equal: today's `EmitDiff` / window diff, only the rows whose local rank changed;
   - offsets differ by d: every row of the range changes rank and re-emits. The serial rank emits those
     same rows, since they sit after the change in the global order. Output volume is the serial rank's,
     and the work is spread across the workers.

Before the first split the splitters are empty (`N_split = 0`, one range on worker 0), which is today's
behaviour exactly. `T_min` (*default 65,536, to be set by the stand-in*) keeps small global ranks gathered.
That includes most of the 23 above: below it, one worker ranking costs less than moving the rows. On issue
#2's tick 18, N goes from 0 to 15.2M in one tick. The rule splits on that tick, on a sample of the delta,
and has nothing to move.

**Re-split cost.** Every row moves and every output row is retracted and re-emitted, 2N output rows that
tick. The doubling rule bounds the total across all re-splits to under 2× the final N, the same amortized
argument as a growing array. It also handles drift. Here the leading key is a month and new data lands at
the end of the order, so the last range grows. Its growth is still part of N, so a later doubling
re-balances it. A rank that only shrinks never re-splits. Its ranges get emptier and stay correct.

**Barriers.** A steady tick takes two barriers (counts, route) where today's gather takes one. The route
barrier follows the count barrier almost at once, with no work between them, so the extra cost is one
barrier latency, not a second wait for stragglers. The count barrier exists only so the re-split rule can
see this tick's N′. Deciding a tick late would drop it, but it would also send tick 18's 15.2M rows to
worker 0 first.

#### 5.50.4 State, checkpoints and placement

- **State per worker:** its range's rows, managed as today's global rank is, in 1/W of the size: ~1.26M
  rows each on tick 18 instead of 15.2M on one. The view's tick-end live set is the same in total, but
  worker 0's share of the in-step peak is spread. Partition slicing (§5.43) does not apply, since a range
  is one partition. The managed `SortedDictionary` and `_window` stay as they are.
- **Checkpoint:** `trace.arrows` (the range's rows, same codec), plus a small file holding W, the
  splitters (input rows, same codec), the W range counts and `N_split`. A restore at the same W is exact.
- **Re-sharding** (§1d): `trace.arrows` is placed `Worker0`. On load the operator sees a different W and
  resets: splitters empty, `N_split = 0`. That is a valid state (one range on worker 0), and the next tick
  with any delta re-splits it. The worker that ends up retracting an output row is often not the replica
  whose view holds it. This is fine because views are `Anywhere` (`Linear`): consumers read the sum over
  workers.
- **Partition claim:** none in v1. Today's `MarkGathered` claim (empty key, `Gathered`) lets a downstream
  aggregate skip its shuffle. Range output loses that, so such a consumer adds an exchange. `ShardDisjoint`
  would hold at tick boundaries, but a re-split tick moves a row from one worker to another within the
  tick. Claiming it is left for when a consumer needs it.
- **Off switch:** `DBSPNET_RANGE_RANK=off` restores the gather. W = 1 is untouched.

#### 5.50.5 What it would save on tick 18 (*estimate*)

Per worker: 1.26M rows. If the local rank costs n log n, its time is 79.7 s × 1/12 × (log 1.26M / log
15.2M ≈ 0.85) ≈ **5.6 s**. The projection would take ~1.0 s and the integrate ~0.2 s. Routing costs about
what a hash exchange of the same rows does, ~1–1.5 s per worker by op 1277's senders. The tail's span
would fall from 101 s to ~8–10 s: **~90 s off tick 18** (1,149 → ~1,060 s, −8%). The ~1.1M worker-ms
of waiting in op 1304 goes with it. Allocation stays about 25 GiB plus the projection's 16 GiB, spread
over the workers rather than reduced. Peak RSS is not expected to move: the rows are the same, only on
more workers.

The view's later batches (2 and 3 insert into `ext_engagement_status_events`) were not measured. There
the change is from O(N) per touched tick on one worker (today's `ComputeWindow`) to O(N/W) per touched
range. Ranges whose offset is unchanged and that saw no delta do no work.

#### 5.50.6 Out of scope for v1

- `DENSE_RANK` (§5.50.2), global TOP-K (`ORDER BY … LIMIT`, cheap with a small limit) and global window
  aggregates, which gather the same way.
- A **partitioned** rank with a few huge partitions: the key would become (partition, range). The same
  operator would do it, but nothing measured needs it.
- Re-splitting for imbalance alone (re-split on growth only); Feldera's adaptive balancer
  (`operator/dynamic/balance`) is the reference if it matters.

#### 5.50.7 Proposed stages

1. **Stand-in** (`globalrank [rows] [runs] [arms]`, DbspNet.Benchmarks), at W = 12. The source is
   N = 15.16M rows shaped like the view's aggregate output: ten integer keys, distinct as tuples, with the
   leading key ~13 months and the second ~72K households, plus two value columns. They arrive hash-sharded
   as the aggregate's output does. Both arms are hand-built circuits from the same pieces, with the same
   `PartitionedRank`, the same projection and an integrated output:
   - **gather**: `Exchange(_ => 0)` → rank → projection → integrate, today's plan;
   - **range**: `Exchange(range)` on splitters sampled from the data → rank of the range → an offset
     operator (count all-gather through its own coordinator; on an offset change it re-emits its range)
     → projection → integrate.

   The prototype keeps its own integrated copy of the local output to re-emit from. The real operator would
   use the rank's `_window`, so the prototype overstates the range arm's cost. Sampling for the splitters is
   not timed. Ticks: (1) the bulk load; (2) 1,000 value updates, each a retraction and an insert at the same
   key (net count 0, no offsets move); (3) 1,000 inserts at the front of the order, which shift every range.
   Each tick's summed output must equal the gather arm's. Report per-tick wall, allocation and per-worker
   busy time (`CollectOperatorProfilePerWorker`). A `sql` arm compiles the real view at W = 12 to check
   that the hand-built gather matches today's plan. **Pass:** tick 1's wall at least 5× better than gather.
2. Operator + compiler (§5.50.3–4). Tests: range ≡ serial on every tick at W = 2/3/4/8 for `ROW_NUMBER`
   and `RANK`. Cases: a bulk first tick; inserts at the front, middle and end; deletes; weights above one;
   tie groups larger than a range; NULLs first and last; DESC keys; a tiny first tick followed by a large
   one (a re-split that moves state); a shrinking rank. Also checkpoints at the same W and re-sharded
   (W = 4→3, 2→5), and the off switch. Mutants: the offset taken from the wrong range (an off-by-one
   prefix), splitters compared with the total order (a tie group split, caught by `RANK`), no retraction on
   a re-split, counts not updated from the grid, and a re-split decided from local counts (divergent
   splitters). Suites: default, forced, and forced+critical.
3. Measure from scratch, xt25hot9's setup: tick 18, the view's `OPRANGE` span and `OPWORKER` balance,
   op 1304's wait, batch wall, peak RSS, and the 96 views identical.

Size, *estimate*: operator ~450 lines (the single-partition ranker extracted from `PartitionedRankOp` and
given an offset, plus routing, the protocol and the snapshot), compiler ~80, tests ~600.

#### 5.50.8 Stage 1: the stand-in, measured

`dotnet run -c Release -- globalrank [rows] [runs] [arms] [workers]` (`GlobalRankStandIn`; it needs the new
internal hook `CircuitBuilder.OpenExchange<T>()`, a port of a shared exchange for an operator that does its
own all-gather). 15,159,841 rows, W = 12, Mac mini M4, server GC, one run per arm. **All three arms have
identical output checksums on every tick**, in both settings below. A 200K-row W = 4 smoke run agreed too.

| | gather (today, hand built) | range (prototype) | range / gather | `sql` (the real view at W = 12) |
|---|---|---|---|---|
| tick 1, bulk 15.2M, managed | 71.9 s, 10.1 GiB | **10.5 s**, 14.7 GiB | **6.8×** | 86.2 s, 15.4 GiB |
| tick 2, 1,000 value updates | 9.8 s | **1.2 s** | 8.3× | 10.0 s |
| tick 3, 1,000 inserts at the front | 26.3 s, 13.0 GiB | **5.6 s**, 14.3 GiB | 4.7× | 55.1 s, 29.7 GiB |
| tick 1, xt spill env | 73.1 s | 10.5 s | 6.9× | 100.6 s, 53.8 GiB |

**The stage passes** (≥ 5× on the bulk tick).

**Fidelity.** In the xt setting the `sql` arm's operators reproduce production's tick 18 closely. The rank
takes 75.2 s and 23.7 GiB (production 79.7 s and 24.7 GiB), the projection 17.7 s and 16.0 GiB (11.7 s,
16.3 GiB), and the integrate 2.8 s (2.7 s). The hand-built arms' streams carry no delta format, so the
spill env does not reach them (gather's numbers are the same in both settings). Their rank therefore
reads managed rows, at 4.99 GiB where `sql` pays 23.7 for decoding block-backed deltas. That decode is
per row and spreads across workers like the rest, so the ratio should carry over. The hand-built gather
is ~15–25% cheaper than the real plan, which lowers both arms alike.

**Where the range arm's tick 1 goes** (per worker, max / median):

| op | gather (one worker) | range |
|---|---|---|
| exchange | 1.9 s | 0.49 / 0.48 s |
| rank | 63.9 s | **6.7 / 6.4 s** |
| prototype offset op | — | 2.9 / 2.6 s |
| projection | 5.0 s | 2.0 / 0.9 s |
| integrate | 1.1 s | 0.21 / 0.10 s |

The splitters (1,024 samples per worker) balance the rank within 4%. Its per-worker time, 6.4–6.7 s, is
§5.50.5's n log n estimate (5.6 s) plus ~15%. Summed over the workers it is 77 s against gather's 64 s, so
the range costs little extra work. The offset op's 2.6–2.9 s and most of the +45% allocation (it allocates
3.8 GiB) are the prototype's own: a second integrated copy of the local ranking, and a row copy per output
row to shift its rank. The real operator widens with the offset in `Ranker`/`ComputeWindow` and keeps no
second copy. Tick 1 would then be ~7.5–8 s, ~9× gather.

Tick 3 is the shift case. Every range after the first re-emits, 30.3M output rows in both arms (the serial
rank's volume, as §5.50.3 says). In gather that is 10.0 s of rank on one worker, then 11.8 s of projection
and 4.5 s of integrate on that same worker. In range the per-worker cost is 2.8 s of offset op (the prototype
re-emitting from its copy), 2.5 s of projection and ≤ 1.1 s of integrate. Tick 2, value updates with no
count change, is today's whole-window recompute on one worker (9.8 s) against 1.1–1.2 s on each.

**Applied to tick 18** (*estimate*, from the xt `sql` arm's operators divided by 12 and the measured
balance): rank ~6–7 s, projection ~1.5 s, integrate ~0.3 s and the range exchange ~1.5–2.5 s. The view's
tail would take ~10 s instead of 101 s, **~90 s off tick 18 (−8%)**, as §5.50.5 estimated.

Not measured: the count and sample barriers' latency (one W-long all-gather here), a re-split that moves
state, block-backed deltas in the range arm, and W ≠ 12.

**Next:** stage 2 (§5.50.7).

#### 5.50.9 Stage 2: the operator and the compiler

Built as §5.50.3–4 describe, default on. `DBSPNET_RANGE_RANK=off` gathers; `DBSPNET_RANGE_RANK_MIN_ROWS`
(default 65,536) is `T_min`.

- **`RangeRankOp`** (Core) does the routing and the three rendezvous itself. It gets its coordinators from
  `CircuitBuilder.OpenExchange<T>()`: sizes every tick, samples on a re-split, route every tick. It steps a
  private single-partition `PartitionedRankOp`, which is not registered with the circuit, with the
  gathered rank's constant key. Ranks are offset inside that operator: `SetOffsets(old, new)` shifts the
  old and new rankings in `EmitDiff` and `ComputeWindow`. A changed offset touches every partition, delta
  or not. `Evict` retracts the whole output and hands the rows over for a re-split. `Rows` feeds the
  sample, and `TotalWeight` recounts after a re-shard.
- **The sizes barrier also carries `_rowsAtSplit` and the splitter count.** If replicas disagree, the
  operator throws instead of deadlocking. That disagreement is the failure mode the mutants below expose: a
  replica that re-splits alone waits at the sample barrier while the rest wait at the route barrier. The
  re-split decision reads only values every replica has from the sizes barrier, so a decision made from
  local counts is a hang, not a wrong answer (see the mutants).
- **Old counts come from the sizes barrier every tick, not from persisted state.** Each worker publishes
  its own row count, so a restore needs only the splitters, `_rowsAtSplit` and W (`range.meta`,
  `splitters.arrows`).
- **Re-shard:** `trace.arrows` uses a new placement, `ReshardPlacement.Gather` (every worker's rows to
  worker 0, wherever they were). The other two files are a new `DroppedReshardFile` that the rewrite skips.
  Without `range.meta` the operator restores to one range on worker 0, recounts, and re-splits on the next
  step. A `range.meta` for another W is refused.
- **Compiler** (`CompilePartitionedRank`): W > 1, no `PARTITION BY`, not `DENSE_RANK` → `builder.RangeRank`,
  with no partition claim. Everything else is unchanged.

**Tests** (`RangeRankTests`, 12). Parallel W = 2/3/4/8 ≡ serial on every tick over 18 ticks. The ticks:
a 5-row first tick (below the threshold: one range, asserted), a first split, the table doubling twice
(re-splits that move rows), a shrink to six rows and regrowth. Inserts at the front, middle and end,
deletes, weights of two, NULLs first and last, DESC keys, RANK with tie groups larger than a range, an
aggregate over a range rank, and DENSE_RANK gathered. Every replica records the same number of re-splits
(≥ 3), and rows spread to more than one worker. Checkpoints: same W (4→4 at ticks 3 and 8) and re-sharded
(4→3, 2→5, 3→2). The off switch matches. Each range rank reaches exactly four streams (`ScanReaders`).
`PersistenceConformanceTests` exempts `RangeRankOp` with its reason (it forms only at W > 1).

Mutants caught: the offset summed one range too far (9 fail), routing by the total order rather than the
ORDER BY keys (9, by RANK's ties), no retraction on a re-split (9), range counts not taken from the route
grid (9), no re-emit on an offset change (4). The re-split decided from local counts hangs the suite (a
replica alone at the sample barrier), as above. A decision skewed by one row survives: it diverges only when
the total lands exactly on a threshold, which no test reaches.

Suites: default, forced and forced+critical, 3,716 of 3,717 pass, 1 skipped. The one failure was the
conformance guard's missing exemption, fixed and re-run with the rank, snapshot and conformance tests
(91 of 91).

#### 5.50.10 Stage 3: measured from scratch

xt25range9: xt25hot9's setup (nine dimensions hinted, 262,144-row step chunk, W = 12, 48 GiB cap) on
fad2fab (`~/xtpcds/bin-range`), from scratch, with `XT_PROF_OPS=1230-1320`.

| batch 1 | xt25hot9 (gathered rank) | xt25range9 (range rank) |
|---|---|---|
| batch duration | 2,252 s | **2,204 s (−2.2%)** |
| tick 17 step | 352 s | 357 s |
| tick 18 step | 1,149 s | **1,078 s (−71 s, −6.2%)** |
| tick 18 GC pauses | 562 s | 556 s |
| tick 18 worker time | 13.76M ms | 12.92M ms (−0.85M) |
| tick 18 allocation | 5,496 GiB | 5,466 GiB |
| operators | 1,888 | 1,865 |
| tick 18 end live / pressure peak | 24.2 / 47.6 GB | 24.7 / 47.2 GB |
| peak RSS | 49 GiB | 43 GiB |

All 96 views have the same row counts. The operator count falls by 23: the gather exchange of each of the
23 global `ROW_NUMBER`s (§5.50.1) is gone, so all of them compile as range ranks. The ones under 65,536 rows
keep one range on worker 0.

**The view's tail** (`OPWORKER`, tick 18):

| op | xt25split9 (gather) | xt25range9 (range), per worker |
|---|---|---|
| rank | 79.7 s on worker 8, 0 elsewhere | **10.2–13.0 s** (median 11.8) |
| projection | 11.7 s on one worker | 1.5–2.9 s |
| integrate | 2.7 s on one worker | 0.3–0.7 s |
| op 1304 (`IntegrateOp`, `int_hist_active_candidates_daily`) | the exchange 11 workers wait in, 1.15M ms | 0 on every worker |
| span, rank start → integrate end | 1,358.8 → 1,459.9 s (101 s) | 1,263.4 → 1,278.2 s (**15 s**) |

The saving is 71 s of tick 18 where §5.50.5 estimated ~90 s. The rank costs 10–13 s per worker where the
stand-in's managed rows predicted ~6.5 s. Its worker time is 140K ms against the gather's 80K. The operator's
time includes its three barriers' waits and the routing pass, and the routing pass decodes the block-backed
delta that the stand-in's hand-built arm never had (§5.50.8). Allocation is flat: 24.1 GiB against 24.7.

Peak RSS by the sampler is 6 GiB lower (43 vs 49 GiB). The pressure peak barely moves (47.2 vs 47.6 GB),
so treat that as one run's reading, not a result: worker 0 no longer holds the global rank's two managed
copies of 15.2M rows, but the in-step peak is elsewhere.

Since b587769 (xt25fts2): batch 2,552 → 2,204 s (−13.6%), tick 18 1,457 → 1,078 s (−26%).

### 5.51 A rank read only through `rn = 1` is a TOP-K (2026-11-12, design)

xt25range9's tick 18 has two full `PartitionedRankOp`s as its largest single operators. Each one ranks
every row of its input, but the query keeps only the first row of each partition:

| op | view | where the rank is | where `rn = 1` is | tick 18 |
|---|---|---|---|---|
| 1272 | `fact_engagement_status_monthly_snapshot` | CTE `latest` | CTE `deduped`, `FROM latest WHERE rn = 1` | 605K worker-ms, 408 GiB |
| 175 | `int_engagement_assessment_key_latest` | derived table `isf` | the `WHERE` after `isf INNER JOIN acd` | 362K worker-ms, 157 GiB |

`PartitionedTopKPlan` keeps only the first k rows of each partition. Its operator stores the same input
rows as the rank does, but it emits only the rows that enter or leave the first k. The rank re-emits every
row whose position moved. The resolver lowers a rank to a TOP-K only in one spelling: a `WHERE` directly over
the derived table that holds the rank (`TryResolvePartitionedTopK`, Resolver.cs ~l.969–1140). Both views
spell it differently, so both compile `PartitionedRankPlan` → `FilterPlan`.

#### 5.51.1 The rewrite rules

Let R = `PartitionedRankPlan(X, P, O, f)` with schema X ⧺ [rn], and let r be the index of rn. A conjunct
*bounds the rank* when it is `rn = 1`, `rn <= k`, `rn < k` (limit k−1), or the reversed `1 = rn`, `k >= rn`,
`k > rn`, with k an integer literal and the resulting limit ≥ 1. `rn` here is the bare `ResolvedColumn(r)`.
Literal casts are looked through, column casts are not.

    (1)  σ[rn = 1 ∧ q](R)   ≡  σ[q'](π[X, 1 AS rn](TopK(X, P, O, f, 1)))
    (2)  σ[rn ≤ k ∧ q](R)   ≡  σ[q](Rank(TopK(X, P, O, f, k), P, O, f))        k > 1

Here q' is q with rn replaced by 1, which the projection does. **Neither rule needs to know who else reads
rn.** Every row the filter passes has rn = 1 in (1), so the projection puts that same value back into the
row. In (2) the rank is recomputed over the kept rows, and it gives the same values:

- `ROW_NUMBER`: TOP-K keeps positions 1..k under the same total order the rank uses (`SortKeyComparer` over
  O, tie-broken by `StructuralRowComparer` on the whole X row, in both compilers and in the batch
  evaluator). A row with weight w covers w positions in both operators. Ranking positions 1..k again
  gives 1..k.
- `RANK` / `DENSE_RANK`: TOP-K keeps whole tie groups with rank ≤ k. A kept row's rank counts only the rows
  strictly before it (or the distinct groups before it), and all of those rows have smaller ranks, so they
  are kept too.

So the rewrite is a local equivalence. It is sound wherever it matches, and "the rank is read otherwise"
is covered by the projection in (1) and the re-rank in (2). What a match does need is that the filter sits
directly on the rank. Getting it there is the job of the existing predicate pushdown, which already
handles the soundness questions. A filter moves past a projection by substitution and into the preserved
side of an outer join only. It never moves across a TOP-K, a window or a rank, because each of those is a
pushdown barrier.

Rule (2) costs a rank over at most k rows per partition. Both xt views and 27 of the 96 models that filter a
rank use k = 1. `rn >= k`, `rn BETWEEN` and `rn <> 1` stay as they are.

Added for #160, `rn = k` for k > 1:

    (3)  σ[rn = k ∧ q](R)   ≡  σ[rn = k ∧ q](Rank(TopK(X, P, O, f, k), P, O, f))

It is (2) with the equality kept, since the first k ranks hold the k-th. The kept filter would match again on
the next pass, so a rank already over a cut of the same ranking at k or less is left alone, and one over a
larger cut has that cut replaced.

A rank that nothing reads is dropped: π(R) and π(σ(R)) read X instead (`DropUnreadRank`, #231 review), which
also spares a ROW_NUMBER numbering each copy of a heavy row. A rank leaves out rows of negative weight, so under
`DBSPNET_SIGNED_INPUTS` it stays unless X is known to have none. It also stays where something other than a
projection, a filter or a join is directly above it, such as a semi-join.

#### 5.51.2 Getting the filter onto the rank

**Below an INNER JOIN (op 175).** The resolver gives σ[isf.rn = 1](isf ⋈ acd). `PushFilterPastJoin` sends
the left-only conjunct into the left input, and `SimplifyFilter` substitutes it through `isf`'s projection
until it reaches the rank. There it stops today (`default: return filter`). Rule (1)/(2) becomes a new
`SimplifyFilter` case for `PartitionedRankPlan`. Above a LEFT JOIN, a filter on the nullable side is not
pushed (it would drop padded rows), so it never reaches a rank there, and the rewrite does not form.

**Across a CTE (op 1272).** `deduped` is `π(σ[rn = 1](CteScan(latest)))`. A CTE scan is a leaf to the
optimizer: the compiler optimizes each CTE body separately and inlines a single-use CTE only at compile time
(`Unwrap`), which is after pushdown. So the filter cannot reach the rank. The fix is a pass,
`RankTopK.InlineRankCtes`, that runs inside `PlanOptimizer.Optimize` after the fixpoint. When it finds
σ[c](CteScan(cte)) it inlines that one scan of the CTE body, if all of these hold:

1. the CTE is referenced once in the whole plan being optimized (`PlanToCircuit.CountReferences`, which
   counts a nested CTE's references once per body, the same counting the compiler's single-use inlining
   uses) and is not recursive;
2. some conjunct of c bounds a column that traces through the body's projections and filters to the rank
   column of a `PartitionedRankPlan` (a `ResolvedColumn` at every step).

The scan becomes `π[scan schema](body)`. The projection keeps the scan's column qualifiers. The fixpoint
then runs again and pushes the filter down to the rank. The pass walks into CTE bodies, which is how it
finds `deduped`'s filter on `latest` inside the body of `agg`. It optimizes a body before looking at it,
which the compiler would do anyway. A rewritten body gets a new `CteRef`, and every scan of the old ref is
pointed at the new one. A body with no match keeps its original ref.

**Why this is sound.** A non-recursive CTE scan equals its body. Inlining it is what `Unwrap` does at
compile time for the same single-use CTEs. Condition 1 only keeps the rank from being computed twice; it is
not needed for soundness. That matters because the compiler re-optimizes CTE bodies one at a time
(`Unwrap`, `CteCache`), and there a body-local count would be wrong. So those two call sites use
`PlanOptimizer.OptimizeCteBody`, which skips the inlining pass. By then, the top-level pass has already
inlined every scan it should.

**Not covered:**

- A rank in another *view*. `stg_entity_registry` outputs `rn`, and eight models read it as `acd.rn = 1`.
  The view is itself an output, so its rank must exist anyway.
- A CTE referenced more than once.
- A predicate that wraps rn (`TRY_CAST(rn AS INT) = 1`).
- The resolver's own pattern is left in place, because it already produces the TOP-K.

#### 5.51.3 Switch and tests

`RankTopKMode`: on by default, `DBSPNET_RANK_TOPK=off`, and a thread-static override for tests. Tests
(`RankTopKTests`):

- **Equivalence.** Serial with the rewrite on equals serial with it off on every tick. Both equal a batch
  recompute of the *unoptimized* plan (`BatchPlanEvaluator`) over the integrated inputs. Parallel at W = 4
  equals serial.
- **Shapes covered:** the CTE pair; below an INNER JOIN; rn selected after `rn = 1`; `rn <= 2` with rn
  selected (rule 2); `RANK` / `DENSE_RANK` with ties; a global rank; a CTE scanned twice (no inline); a
  filter above a LEFT JOIN on the ranked nullable side (no rewrite); `rn = 2` (rule 3).
- **The data:** inserts, deletes, weight-2 rows, NULL keys, and ties that differ only in the tie-break
  columns.
- **Structure:** `PartitionedRankOp` count per view with the rewrite on and off.
- **Mutants:** (a) rule (1) without the projected 1, i.e. rn read as NULL; (b) rule (2) dropping the
  re-rank, i.e. rn read as 1 for k > 1; (c) inlining a CTE scanned twice and dropping the second scan's rank.
  Each one applies the rewrite where rn is read otherwise, and each must fail tests.

#### 5.51.4 Built (e013536) and measured from scratch

**Built as designed.** The new code is `RankTopK.TryRewrite`, a `SimplifyFilter` case, and
`RankTopK.InlineRankCtes`, which runs after `PlanOptimizer.Optimize`'s fixpoint and is followed by a
second fixpoint. The compiler's two optimizes of a single CTE body now call `OptimizeCteBody`.

**Tests** (`RankTopKTests`, 5, over 11 view shapes) are as §5.51.3 lists. Every view is non-empty on some
tick, so none is equal vacuously. Mutants:

| mutant | failing tests |
|---|---|
| (a) rule (1) projects NULL for rn | 3 (both equivalence tests, both W) |
| (b) rule (2) without the re-rank (rn read as 1 for k > 1) | 4 |
| (c) a filter on one scan of a twice-scanned CTE pushed into the shared body | 4 |
| (d) `rn = k` read as `rn <= k` | 4 |

Each mutant fails the equivalence tests themselves, not only the shape test. Suites: default, forced and
forced+critical each pass 3,721 of 3,722, with 1 skipped.

**What it rewrites in the SF25 program** (`XtRankTopKCensus` over xt25range9's `program.json`): 8
rewrites in 6 views. Ranks 35 → 27, TOP-Ks 24 → 32. The six views are both targets,
`fact_customer_status_monthly_snapshot`, `int_account` (two), `int_engagement_effective_units` (two) and
`int_household_best_match`. Each of the two monthly snapshots keeps one rank: its global `primary_key`
`ROW_NUMBER`.

**xt25ranktopk9**: xt25range9's setup (nine dimensions hinted, 262,144-row step chunk, W = 12, 48 GiB cap,
`XT_OP_PROFILE=1`) on e013536 (`~/xtpcds/bin-ranktopk`), from scratch, with `XT_PROF_OPS=0-2000` so that
every operator is listed.

| batch 1 | xt25range9 | xt25ranktopk9 |
|---|---|---|
| batch duration | 2,204 s | **2,058 s (−6.6%)** |
| tick 17 step | 357 s | 347 s |
| tick 18 step | 1,078 s | **978 s (−100 s, −9.3%)** |
| tick 18 GC pauses | 556 s | 488 s |
| tick 18 worker time | 12.92M ms | 11.71M ms (−1.20M) |
| tick 18 allocation | 5,466 GiB | 5,389 GiB (−1.4%) |
| operators | 1,865 | 1,858 |
| tick 18 end live / RSS | 24.1 / 42.1 GB | 22.7 / 39.6 GB |
| peak RSS (sampler) | 43 GiB | 48 GiB |

All 96 views have the same row counts.

**The two operators.** On tick 18 the TOP-K costs almost what the rank did:

| op | xt25range9 (rank) | xt25ranktopk9 (TOP-K) |
|---|---|---|
| `fact_engagement_status_monthly_snapshot` | op 1272, 605K ms, 398 GiB | op 1266, 551K ms (−9%), 385 GiB (−3%) |
| `int_engagement_assessment_key_latest` | op 175, 362K ms, 153 GiB | op 171, 286K ms (−21%), 141 GiB (−8%) |

Tick 18 is the fact table's bulk load. All 36.1M rows arrive in one delta, so every partition is new.
TOP-K and rank both have to slice that delta and integrate every row into the partition stores, because
a later retraction can promote any row. The rank's own split (`RANKPHASE`, §5.45) was slicing 59 GiB,
old 124 GiB and integrate 132 GiB out of 398. Its emit was only 14 GiB. So the cost that §5.51 removes, the
re-emitting of every moved row, was never most of the rank on this tick. The design's premise that "the
rank re-emits every row" holds, but the stored input dominates when everything is new.

**Where the rest of the 1.2M worker-ms went.** Part of it is downstream of the ranks, which no longer
carry 36M widened rows:

- In the assessment view, the exchange after the inner rank (op 174 → 180) fell from 124K to 18K ms.
- In the monthly snapshot, the projection over the rank's output (op 1273, 89K ms, 42 GiB) is gone.
- The monthly snapshot's full view is now 1.26M ms. Before, the 11 of its operators inside op range
  1230–1320 alone came to 1.41M ms.

GC pauses fell by 68 s. The rest is spread across views the rewrite did not touch, in both directions:
`int_engagement_status_transaction` rose 228K ms in the top-40 sums, and the 28-day eligibility view fell
by 328K. Treat that part as run-to-run spread, not as a result. The sampler's peak RSS (48 vs 43 GiB) is one
reading, like §5.50.10's. RSS and live heap at the end of tick 18 are both lower.

**Next for these two operators** is the bulk case itself. When a partition is empty before the tick, the
TOP-K could sort that partition's slice of the delta once and keep its rows as a sorted run, instead of
integrating them row by row. That applies to rank and TOP-K alike. It is the same item as the "bulk-load
fast path" in the batch-1 plan. Not started.

Since b587769 (xt25fts2): batch 2,552 → 2,058 s (−19.4%), tick 18 1,457 → 978 s (−33%).

### 5.52 A bulk-load fast path for partitioned TOP-K and rank (2026-11-12, built)

On xt25ranktopk9's tick 18 the two largest single operators are `PartitionedTopKCompactOp`s whose
partitions are all new that tick: op 1266 (`fact_engagement_status_monthly_snapshot`, 551K worker-ms,
385 GiB) and op 171 (`int_engagement_assessment_key_latest`, 286K ms, 141 GiB). Three more TOP-Ks
(1390, 181, 1466) add 157K ms. Together that is about 994K worker-ms and 597 GiB. No blocked
`PartitionedRankOp` costs anything on tick 18 any more: §5.50 made the global ranks `RangeRankOp`s, and
those hold managed state. So rank is covered below for generality, not for this tick.

#### 5.52.1 Where a bulk tick's TOP-K goes

**Counters.** `PartitionedTopKCompactOp.Phase` (20 longs) is the TOP-K's `RANKPHASE`. For each phase
(0 slicing passes, 1 old windows, 2 integrate, 3 new windows, 4 emit, 5 end tick) it counts allocated
bytes and stopwatch ticks. It also counts delta rows, slices, touched partitions, rows read, and the
store's cold-record probes, the probes that found nothing, write-back flushes and flushed entries. The
xt harness prints it as `TOPKPHASE` (any op past 1 GiB on a tick). It covers blocked state only.

**Stand-in, not a restore.** Every checkpoint since §5.51 has a stale plan shape, so a restore would need a
new save run first. The stand-in `topkbulk [rows] [runs] [workers]` (Benchmarks) compiles op 1266's own SQL
(`ROW_NUMBER() OVER (PARTITION BY engagement_path, dim_date_key ORDER BY event_time DESC)`, `rn = 1`) at W
and feeds it rows of the view's 13 columns. They have tick 18's density, 36.09M rows over 32.22M partitions
(1.12 rows per partition). The rank's tick-18 `RANKPHASE` gave those counts. W = 4 with 12M rows gives one
worker prod's share: 3M rows in 12 slices of the 262,144-row step chunk. Ticks: 1 the bulk load; 2 about
2,000 retractions of partitions' first rows, 2,000 inserts into existing partitions and 2,000 new
partitions; 3 a second bulk of 3M rows into new partitions, onto the now non-empty store.

The xt spill env (`DBSPNET_SPILL=on`, step spill 262,144, 48 GiB cap, server GC) is used, with the
write-back budget scaled to 4 of 12 workers (341 MiB). The block cache has to be scaled too. With xt's
1 GiB the stand-in costs a third of prod per row. At 128 MiB it matches prod, because in prod the cache
is shared by every operator and the record's blocks are evicted:

| | prod op 1266 (12 workers) | stand-in, 1 GiB cache | stand-in, 128 MiB cache |
|---|---|---|---|
| rows | 36.09M | 12M | 12M |
| per worker | 43–49 s | 18.5 s | 40.0 s |
| per row | 11.2 KB, 15.3 µs | 3.9 KB, 6.1 µs | 13.0 KB, 13.1 µs |

**The split** (stand-in, 128 MiB cache, tick 1, summed over 4 workers):

| phase | MiB | worker-ms |
|---|---|---|
| slicing (split the delta, decode each slice) | 17,403 | 12,646 |
| old windows | **55,856** | **49,969** |
| integrate | **62,924** | **67,366** |
| new windows | 1,828 | 2,258 |
| emit | 1,743 | 8,499 |
| end tick (write-back flush, record merges) | 11,977 | 15,288 |
| total | 151,731 | 156,026 |

Old windows and integrate are 78% of the bytes and 75% of the time, and almost all of it is one thing:
**2,227,500 probes of the cold record, all of which find nothing.** Every partition is new, so there is
nothing to find. The probes come from the record's key filter (`OrderedPartitionStore.KeyFilter`, a
scalable Bloom filter) and are false positives against the keys that *earlier slices of the same tick*
added. The filter has about 12 stages at about 1.2% each, which measures as 10.4% per probe. A new
partition is probed twice: once when its old window is read (`Read` → `RecordOf`), and again in
`Integrate` (`Load` → `RecordOf`). A probe is expensive because `Run.Find` routes by each block's
first and last hash only. With random keys every run covers every hash, so a probe loads one block body per
run to look at its `Hashes`. With the blocks evicted that is a read and a decode, about 49 KB per probe.
The 1 GiB-cache arm makes the same 2.2M probes, but against resident blocks, and its old+integrate is
15.8 GiB.

The rest of the cost is the cache path itself. Each new partition gets a `SortedDictionary` in the cache
and a queued list in `_pending`, then is flushed into the record. The record has a new run per slice
and merges them, factor-4 geometric (`Compact`). That is the end-tick phase.

The rank op that op 1266 replaced had the same shape: old 128 GiB, integrate 138 GiB out of 409, with
touched = 32.2M and rows read = delta rows. Its "old" was this same probe path.

#### 5.52.2 The fast path

**A partition is *new* if the store held nothing for it when the step began.** The operator decides this
once per step, before any slice is integrated, from one of:

- **N1, an empty store.** The store holds no row at all: no record entries, no queued changes, no cache,
  no large or unloaded partition. Then every partition of the delta is new. That is tick 18 for all five
  TOP-Ks, and any first load.
- **N2, a definite miss.** Otherwise a key is new when the key filter, as it was at the step's start,
  says no, and the key is not in the cache, the queue, the large partitions or the unloaded hashes. A Bloom
  filter has no false negatives. Its false positives (about 10%) take today's path, which is correct, only
  slower. "As it was at the step's start" is a snapshot: the stage count and a copy of the newest stage's
  bits (older stages no longer change). Without it, the keys earlier slices add would make the misses
  false positives again.

**A slice's new partitions are sorted once.** Within each slice, or the whole delta when it is not sliced,
the rows of new partitions are separated out. Today's path takes the others. The new partitions' rows
are put in one array, sorted by (partition-key hash, partition key, row order). Each partition is then a
contiguous run, already in the order its window is cut in. For each run:

- **TOP-K:** `WindowCut` over the run gives the new window. The old window is empty, so the run's whole
  window is emitted with + weights (`EmitDiff(∅, window)`).
- **Rank:** the run is the partition's new ranking, and `EmitDiff(∅, after)` gives the widened rows. The
  emit code is the existing code in both operators, so output is identical by construction.

**They go to the record directly, as one run.** The slice's new-partition entries become one run of the
record (`BlockedIndexedTrace.IntegrateEntries`, which sorts by hash and encodes once), and their keys
go into the key filter. They skip the cache and the queue, so they cost the write-back budget nothing, and
`EndTick` has nothing of theirs to flush.

**Not in this stage: one run per step.** Slices are cut by a mixed hash (`PartitionSlicing.Of`), so each
slice's run covers the whole hash range, and the record merges them as it does today. If slices were
contiguous ranges of the record's own key hash, the step's bulk runs could be concatenated into one run
with no merge, as `IntegrateEntries` already does with its parallel hash buckets. That needs the slice
boundaries and the record's hash to agree, and the run held unpublished until the step ends. Whether
that is worth doing depends on what end tick costs once the probes are gone, so it is measured first
(§5.52.4).

#### 5.52.3 What must hold

The fast path changes how rows get into the store, not what the store holds. After a bulk step the record
must hold exactly what today's path would leave once its cache is flushed. Five things follow from that:

1. **Newness is exact in one direction.** A partition classified new has no entry in the record, the
   queue, the cache or the large/unloaded sets. N1 checks all of them. N2 relies on the filter having
   no false negatives, which holds only if every key that ever reached the record went into the filter.
   Today that is `Integrate` (cache path), `PromoteWith` and restore (`KeyFilter.Read`). The fast path
   adds its keys too (point 3). A wrong "new" would drop the partition's old window from the diff, and
   leave the record with two unmerged halves that a later read still sums correctly. So the output would be
   wrong while the state stayed right. The tests must catch it on output.
2. **The entries are the delta's rows, weights unchanged.** A delta is consolidated, so a partition's rows
   are distinct, but weights can be negative. A partition whose first rows retract (an upstream that
   briefly overshoots) stores −1. Today's cache path stores it the same way. `WindowCut` skips weight ≤ 0,
   so the window is the same, and a later +1 cancels it in the record merge (weights summed, zeros
   dropped). The fast path writes negative entries as they are, and does not filter them.
3. **The keys are in the filter before the step ends.** A later tick's retraction of a bulk-loaded row
   reaches the partition only through `RecordOf`, which probes only when `MayContain` says yes. The keys
   are added when the slice's run is written. The step-start snapshot keeps them from turning this
   step's later misses into false positives.
4. **Nothing of a new partition is in the cache.** A later read of the partition must go to the record,
   which `Read` does when the key is not cached. The fast path never caches, so this holds. If the
   partition is touched again in the same step, the cache path would load it from the record. That cannot
   happen, because a delta touches a key once and the slices are disjoint by key hash.
5. **Checkpoints see the record.** `SaveAsync` drops the cache and writes the record's runs and the
   key filter. The bulk runs are ordinary runs and their keys are in the filter, so a checkpoint taken
   right after a bulk tick restores them, and its filter routes later probes to them. The whole-row write
   (`CanSave` false) reads `All()`, which includes them. Restore by rows goes through `Integrate` into an
   empty store. That is N1, so the fast path can serve restore too. That is optional, and the tests
   cover it either way. The rank's incremental-checkpoint tracker (`_changes`) records the delta before
   either path runs, so it is unaffected.

Managed (non-blocked) state is out of scope. The fast path needs the record, and managed ranks have
neither the probe nor the flush.

#### 5.52.4 Plan and estimate

**Stage 1 (stand-in, before tests).** Build the fast path in both operators behind `TopKBulkMode`
(`DBSPNET_TOPK_BULK=off`, read when the operator is built so arms can switch it). Then A/B on `topkbulk`
at 128 MiB and 1 GiB caches, with tick-for-tick checksums equal across arms. Expected on tick 1: old windows
and the probes go to ~0, and integrate becomes a sort and a run write, so roughly 150 → 35 GiB and 156 →
40 s of worker time. Slicing (17 GiB) and the record merges are left. Tick 3 (bulk onto a non-empty store)
shows what N2 keeps. If end tick is then the largest phase, one-run-per-step comes next.

**Stage 2 (tests).** `TopKBulkTests`, at W = 1 and W = 4, with the fast path on and off:

- **≡ serial:** parallel equals serial on every tick, and fast path on equals fast path off.
- **A recompute:** a batch recompute of each view over the integrated inputs equals the integrated output.
- **A checkpoint after a bulk tick:** save after tick 1 (store's own files, and the rows write), restore
  into a fresh program, then run retractions of partitions' first rows, inserts into bulk-loaded
  partitions and a second bulk tick. It must equal the un-restored run.
- **Data:** forced slicing (the forced suite env), a bulk tick into an empty store (N1), a bulk tick into a
  non-empty store with a mix of new and existing partitions (N2), negative weights in new partitions,
  weight-2 rows, NULL partition keys, ties under RANK / DENSE_RANK, k = 1 and k > 1, ROW_NUMBER / RANK /
  DENSE_RANK ranks.
- **Mutants:** (a) N2 against the live filter instead of the snapshot; (b) N2 ignoring the filter (every
  key new when the store is non-empty); (c) keys not added to the filter; (d) negative entries dropped.
  (b) and (c) must fail on output. (a) only costs speed. That is its point: the snapshot is a speed
  requirement, not a correctness one.

**Stage 3 (from scratch).** xt25ranktopk9's setup on the new build, compared tick for tick: tick 18 step,
the five TOP-Ks' `OPPROF` and `TOPKPHASE`, and the 96 views' row counts.

#### 5.52.5 Stage 1: measured in the stand-in

Built as designed (`PartitionedBulkMode`, `OrderedPartitionStore.BeginStep` / `NewPartitions` /
`AppendNew`, `Blocks.PartitionRuns.Sort`). Two additions came out of the code:

- The newness snapshot is `KeyFilter.Snapshot()`: the older stages shared, the newest copied.
- A rank skips the fast path while partitions are still lazily restored (`_lazy`). Those partitions are
  not in the store yet, so N1/N2 cannot see them.

The sort orders by key hash with one primitive sort, then by key equality and row order within a stretch
of equal hashes, so two colliding keys stay apart.

`topkbulk 12000000 1 4 base,bulk` uses the xt env, write-back 341 MiB, server GC. Summed over the 4 workers.
The checksums are equal on every tick in both runs:

| | 128 MiB cache, base | 128 MiB, **bulk** | 1 GiB cache, base | 1 GiB, **bulk** |
|---|---|---|---|---|
| tick 1 TOP-K worker-ms | 162,096 | **38,115 (−76%)** | 74,422 | **42,816 (−42%)** |
| tick 1 TOP-K MiB | 158,259 | **34,225 (−78%)** | 46,023 | **34,114 (−26%)** |
| tick 1 per worker | 41.9 s | 9.9 s | 18.9 s | 12.4 s |
| tick 3 TOP-K worker-ms | 50,858 | 48,447 (−5%) | 18,258 | 13,986 (−23%) |

Tick 1 with the fast path (128 MiB): slicing 17,403 MiB / 12,354 ms, classification 1,098 / 344, the sort
and the record writes 13,651 / 19,909, emit 1,743 / 4,937. There are no probes, no cache and no flush.
Slicing is now half the bytes, and the record writes, with their merges, are half the time. The 1 GiB
arm's "base" had cheap probes to begin with, so it gains less. Prod behaves like the 128 MiB arm.

**Tick 3 (N2) keeps most of its cost.** 2,349,341 of the 2,678,375 touched partitions take the fast path.
The other 12.3% are key-filter false positives and take today's path: 658,068 probes, two per partition,
all empty. Each probe now crosses the bulk tick's runs, so those 12% still cost almost what all of tick 1
did. Prod's bulk ticks are N1, so this does not matter for xt. Two follow-ups would fix it, both outside this
stage:

- A tighter filter: more bits per key in later stages. That costs about 3% instead of about 12%,
  and the checkpoint format is unchanged, since each stage stores its own size.
- One probe per false positive instead of two, by remembering a miss between `Read` and `Load`.

The general fix is a probe that can rule a block out without loading its body. That is a change to the
trace, not to the store.

**Expected on SF25 tick 18.** Op 1266 is 551K worker-ms. At the stand-in's 128 MiB ratio that becomes about
130K (−420K). Op 171 becomes about 67K (−220K). Ops 1390 and 181 are not attributed yet. So roughly 0.6M
of tick 18's 11.71M worker-ms and about 450 GiB of its 5,389 GiB, and about 18 s of the two operators'
wall spans (49 s and 24 s).

#### 5.52.6 Stage 2: tests

`PartitionedBulkTests` covers 4 TOP-K views (ROW_NUMBER k = 1 and 2, RANK, DENSE_RANK over a nullable
VARCHAR key) and 3 rank views (ROW_NUMBER, RANK, DENSE_RANK), over 10 ticks. Tick 0 is N1, tick 2 is N2.
Both carry negative weights in new partitions, weight-2 rows, a NULL partition, and ties. Ticks 1 and 3
retract the bulk ticks' first rows and cancel the negative rows. Ticks 4–9 are churn. Every view is
non-empty on some tick.

- **Fast path ≡ off ≡ unsliced ≡ managed ≡ a batch recompute** on every tick, forced (7-row chunks) and
  sliced past 64 rows. The recompute is `BatchPlanEvaluator` over the live inputs, unoptimized. A TOP-K
  view is read there as the same query in a CTE, because the resolver lowers the derived-table spelling
  straight to a TOP-K plan, which the evaluator has no case for. Both bulk ticks must take the fast path.
- **Parallel (W = 4, fast path on) ≡ serial (off)** on every tick.
- **A checkpoint right after each bulk tick**, in both state layouts. The restored program then retracts
  bulk-loaded rows and matches an uninterrupted twin on every tick, and a recompute at the end.
- `RankSliceTests.A_huge_step_holds_only_a_slices_partitions` measures the cache path on a first load,
  which the fast path no longer caches. It now pins the fast path off, and adds a third program with the
  fast path on that must cache nothing (peak 0) and must write bulk partitions.

Mutants (the four test classes `PartitionedBulkTests`, `TopKSliceTests`, `RankSliceTests`,
`TopKBlockedCheckpointTests`):

| mutant | result |
|---|---|
| (a) N2 against the live filter, not the snapshot | passes, as designed: speed only |
| (b) N2 ignores the filter (every key new) | 5 of 5 bulk tests fail |
| (c) bulk keys not added to the filter | 5 of 5 fail, plus `TopKBlockedCheckpointTests` (rows layout) |
| (d) negative entries dropped from the run | 5 of 5 fail |

Suites: default, forced and forced+critical each pass 3,727 of 3,728, with 1 skipped.

#### 5.52.7 Stage 3: measured from scratch

**xt25bulk9**: xt25ranktopk9's setup (nine dimensions hinted, 262,144-row step chunk, W = 12, 48 GiB cap,
`XT_OP_PROFILE=1`, `XT_PROF_OPS=0-2000`) on 57f40c1 (`~/xtpcds/bin-bulk`), from scratch.

| batch 1 | xt25ranktopk9 | xt25bulk9 |
|---|---|---|
| batch duration | 2,058 s | **1,992 s (−3.2%)** |
| tick 17 step | 347 s | 330 s |
| tick 18 step | 978 s | **927 s (−51 s, −5.2%)** |
| tick 18 GC pauses | 488 s | 458 s |
| tick 18 worker time | 11.71M ms | 11.12M ms (−0.60M) |
| tick 18 allocation | 5,389 GiB | 5,063 GiB (−6.0%) |
| tick 18 end live / RSS | 22.7 / 39.6 GB | 23.0 / 43.2 GB |
| peak RSS (sampler) | 48 GiB | 48 GiB |

All 96 views have the same row counts. Tick 17's 17 s is spread across operators the fast path does not
touch (its TOP-Ks have empty deltas there), so it is run-to-run spread.

**The five TOP-Ks on tick 18.** Every one of them is N1. The store was empty, so every partition took
the fast path, with no probes and no flushes:

| op | view | rows / partitions | before | after | wall span |
|---|---|---|---|---|---|
| 1266 | `fact_engagement_status_monthly_snapshot` | 36.1M / 32.2M | 551K ms, 385 GiB | **330K ms (−40%), 132 GiB (−66%)** | 49.1 → 28.6 s |
| 171 | `int_engagement_assessment_key_latest` | 36.1M / 9.7M | 286K, 141 GiB | 225K (−21%), 95 GiB (−33%) | 24.3 → 19.4 s |
| 1390 | `int_hist_active_28d` | 8.9M / 8.0M | 81K, 23 GiB | 44K (−46%), 16 GiB | 7.0 → 3.9 s |
| 181 | `int_engagement_assessment_key_latest` | 9.7M / 9.7M | 72K, 32 GiB | 56K (−22%), 22 GiB | 6.5 → 5.0 s |
| 1466 | `int_hist_active_7d` | 2.3M / 2.2M | 4.7K, 3.8 GiB | 3.4K, 1.5 GiB | |
| | total | | 994K ms, 585 GiB | **658K ms (−34%), 267 GiB (−54%)** | |

That is −337K worker-ms, about half the −0.6M that §5.52.5 estimated from the stand-in. **What is left
(op 1266's `TOPKPHASE`):** integrate 174.7K ms / 64 GiB (the sort and the record's run writes and
merges), slicing 103.6K / 59 GiB, emit 39.6K / 7 GiB, classification 8.9K / 3 GiB. In the stand-in,
integrate was 1.6× slicing. In prod it is 1.7×, and 53% of the operator. With 144 slices the record
gets 12 runs per worker and merges them factor-4 geometrically. That is the one-run-per-step item of
§5.52.2 (contiguous hash-range slices whose runs concatenate), now measured to be the largest piece.
Op 171 has 3.7 rows per partition and the same split (integrate 128.7K ms, slicing 80.6K).

**Next for these operators**, by size:

1. One record run per step (integrate ~175K + 129K ms on the two big ops).
2. Slicing's encode, spill and decode (~104K + 81K ms). The fast path holds no partitions across a slice,
   so the slice size only bounds the sort's working set.

The N2 follow-ups of §5.52.5 (a tighter filter, one probe per false positive) don't matter for xt, where
every bulk tick is N1.

Since b587769 (xt25fts2): batch 2,552 → 1,992 s (−21.9%), tick 18 1,457 → 927 s (−36%).

### 5.53 One record run per step for the bulk-load fast path (2026-11-12, built, measured)

§5.52.7 left op 1266's integrate phase at 53% of the operator (174.7K worker-ms, 64 GiB): the sort, the
record's run writes, and the merges of those runs. A sliced step (144 slices, 12 per worker) gave the
record a run per slice. Slices are cut by a mixed hash (`PartitionSlicing.Of`), so every run covered the
whole hash range, and the factor-4 policy (`Compact`) merged nearly every new run into the one before it.
On an N1 tick that rewrote the step's rows about four times over.

#### 5.53.1 The change

- **Slices are hash ranges.** With step runs on, a partition's slice is `PartitionSlicing.Range`: the
  record's own key hash (`StructuralRow.GetHashCode` of the partition key, which the record orders by) times
  the slice count, top 32 bits. That is monotone in the hash as unsigned, so slice *s* holds only hashes in
  [*s*·2³²/*S*, (*s*+1)·2³²/*S*). Workers split by hash mod W, so the top bits are still uniform within a
  worker. Slices are stepped in index order, as before.
- **The step run.** `BlockedIndexedTrace.AppendStepRun` sorts and encodes a piece as `IntegrateEntries`
  does (the shared `BuildEntries`) and appends its blocks to the trace's pending step run instead of
  inserting a run. Past the spiller's threshold the pending blocks stream to one run file
  (`IRunSpiller.BeginRun`, the switch a merge's `RunBuilder` makes, §5.23), so a step's bulk rows never sit
  in memory whole. `PublishStepRun` inserts the run as the newest and compacts once. On an N1 tick there is
  nothing to merge it with.
- **The store.** `OrderedPartitionStore.AppendNew` appends to the step run, and `EndStep` publishes it. Both
  operators call `EndStep` once the step's slices are done. TOP-K counts it in the end-tick phase.
- **A guard, not an assumption.** If a piece's first hash is not above the pending run's last hash, the
  pending run is published first and the piece starts a new one (`StepRunBreaks`). That is correct, only
  one more run. Hash-range slices never take it.
- `DBSPNET_STEP_RUN=off` (`StepRunMode`, read when the operator and its store are built) restores the
  mixed-hash slices and a run per slice.

**Why holding the run back is safe.** Until `EndStep` the pieces are not in the record. Three things read
the record during a step: a later slice's existing partitions (old windows and `Integrate` loads), the
probes of key-filter false positives, and the write-back flush. A step touches a partition in one slice
only, and a fast-path partition was new at the step's start, so none of them is looking for a pending
key. The fast path emits a new partition's window from its sorted rows, not from the record. A checkpoint
runs between steps, after `EndStep`. `Clear` (a restore) retires an abandoned pending run and its file.

#### 5.53.2 Stage 1: measured in the stand-in

`topkbulk 12000000 2 4 bulk,steprun` (new arm `steprun`: fast path on, step runs on; `bulk` is §5.52 with
step runs off), xt spill env, write-back 341 MiB, server GC. TOP-K operator, summed over the 4 workers, two
runs per arm. Checksums are equal on every tick across arms:

| | 128 MiB, bulk | 128 MiB, **steprun** | 1 GiB, bulk | 1 GiB, **steprun** |
|---|---|---|---|---|
| tick 1 TOP-K worker-ms | 50,699 / 38,679 | **25,850 / 25,347** | 50,136 / 39,161 | **26,648 / 27,300** |
| tick 1 TOP-K MiB | 34,213 | **23,035 (−33%)** | 33,422 | **22,982 (−31%)** |
| tick 1 integrate MiB / ms | 13,645 / 17,959–29,807 | **2,438 / 4,570–5,360** | 13,620 / 20,245–27,226 | **2,458 / 4,312–5,152** |
| record runs after tick 1 | 6 | **4 (one per worker)** | 6 | 4 |
| tick 3 (N2) TOP-K worker-ms | 49,090 / 50,362 | 33,869 / 30,934 | 14,267 / 14,470 | 9,124 / 9,608 |
| step, tick 1 (median) | 16.9 s | 9.6 s | 16.7 s | 9.7 s |

Integrate is now the sort and one encode: −82% of its bytes, −70–80% of its time. Slicing (17.4 GiB,
13–15 s) is the largest phase left, then emit (~5–6 s). Tick 3 gains too. Its key-filter false positives
(12%) still probe twice, but now through one bulk run instead of a run per slice (old windows 25.5 → 14.5
GiB at 128 MiB). The run-to-run spread of `bulk` (39–51 s) is in its merges. `steprun` is stable to 3%.

**Expected on SF25 tick 18.** Op 1266's integrate is 174.7K ms and op 171's 128.7K. At the stand-in's ratio
(integrate −75%) that is about −230K worker-ms on the two, plus ~−40K on ops 1390/181. That is about 2.4%
of tick 18's 11.12M worker-ms, and perhaps 10–15 s of wall.

#### 5.53.3 Stage 2: tests

- `StepRunTests` (trace level): ascending pieces publish as exactly one run onto an empty trace (1, 12 and
  200 pieces, and a forced-collision hash with several keys per hash), invisible until published, and
  consolidated (`CheckRuns`) and equal to the summed entries; a step run onto existing state sums with it
  (including entries that cancel old ones); pieces in descending order break into four runs, still equal;
  `Clear` abandons a pending run; past the spiller's threshold (min 0) the step run is one file, held by
  the run's lease and deleted with it.
- `PartitionedBulkTests`: a fifth program, fast path on with step runs off, joins the per-tick equality
  (on ≡ per-slice ≡ off ≡ unsliced ≡ managed ≡ recompute). After the N1 tick every blocked TOP-K and rank
  holds exactly one record run, and no step run breaks across the ten ticks. The parallel and checkpoint
  tests run with step runs on (the default).

Mutants (`StepRunTests`, `PartitionedBulkTests`, `RankSliceTests`, `TopKSliceTests`,
`TopKBlockedCheckpointTests`):

| mutant | result |
|---|---|
| (a) `EndStep` publishes nothing | 5 bulk tests fail on output |
| (b) range slices replaced by the mixed hash | 7 fail (one-run and no-break assertions) |
| (c) no break on a piece out of hash order | `A_piece_out_of_hash_order_starts_another_run` fails |

**A test that assumed one-run chains.** Under forced+critical, `IncrementalCheckpointTests.ARestoredChain_IsExtended_NotRewritten`
failed with step runs on and passed with them off, deterministically. A rank store's record held two runs
at the base checkpoint (`store.record`, `store.record.1`). In the resumed tick the store's newest run merged
with them (factor-4 `Compact`), so the next checkpoint rewrote the chain whole, still two files. The test
took every two-file chain to be "extended" (it assumed base chains have one file) and asserted its first
file unchanged. With mixed slices the same tick left small runs that never reached the base. With step
runs off the chain is also rewritten under forced+critical, as three files, which the test's
length-two filter happened to skip. The test now says what it means: some chain grows with its base
as an unchanged prefix, and every chain is either that or rewritten whole (no base file kept out of
place). The restore and digest checks after it are unchanged. It passes in all six settings (default,
forced, forced+critical; step runs on and off).

Lesson re-learned: a zsh `env $F` does not split `$F`, so a "forced" run that finishes in 1.5 min ran the
default env. The first reruns of this test in isolation "passed" that way.

Suites: default, forced and forced+critical each pass 3,735 of 3,736, with 1 skipped.

#### 5.53.4 Stage 3: measured from scratch

xt25bulk9's setup (nine dimensions hinted, 262,144-row step chunk, W = 12, 48 GiB cap, `XT_OP_PROFILE=1`,
`XT_PROF_OPS=0-2000`) on 2760520 (`~/xtpcds/bin-steprun`). The off arm is the same binary with
`DBSPNET_STEP_RUN=off`, so it is the control:

| batch 1 | xt25bulk9 (57f40c1) | **off** (xt25steprunoff9) | on, 1st (xt25steprun9) | **on** (xt25steprun9b) |
|---|---|---|---|---|
| batch duration | 1,992 s | 1,990 s | 2,130 s | **1,955 s (−35 s)** |
| tick 17 step | 330 s | 333 s | 332 s | 319 s |
| tick 18 step | 927 s | 945 s | 1,023 s | **930 s (−15 s, −1.6%)** |
| tick 18 GC pauses | 458 s | 472 s | 542 s | 473 s |
| tick 18 worker time | 11.12M ms | 11.33M | 12.26M | **11.15M (−0.18M)** |
| tick 18 allocation | 5,063 GiB | 5,067 GiB | 4,962 GiB | **4,964 GiB (−2.0%)** |
| five TOP-Ks | 658K ms, 266 GiB | 677K ms, 266 GiB | 465K, 166 | **462K ms (−32%), 166 GiB (−38%)** |
| peak RSS | 48 GiB | 48 GiB | 46 GiB | 48 GiB |

All 96 views have the same row counts in every run (`work/batch1.json`, `model_rows`).

**The first "on" run was disturbed, not slower.** Its tick 18 came in 96 s over the baseline, but the time
was in operators the change does not touch. The `stg_engagement_status_events` ApplyOp, the left joins of
`int_engagement_status_transaction` and the eligibility view's aggregate were each 20–110 s slower at
byte-identical allocation. Meanwhile the TOP-Ks it does touch came in at the stand-in's ratio. Right
after the run, `fseventsd` was using ~1.1 cores, and it dropped to 0 a few minutes later. Spill traffic
was lower than the baseline's (382 vs 408 GiB spilled), so the change did not cause it. The off arm and
the second on arm ran with a 30 s `fseventsd` sampler (`~/xtpcds/runs/fsevents-*.txt`): 0 of 71 samples
over 20% in the on rerun. **Lesson:** when untouched operators move at identical allocation, suspect the
machine. Record `fseventsd` (or the top CPU process) alongside an xt run.

**Per operator (on vs off, TOP-K phases):**

| op | worker-ms | MiB | integrate ms / MiB |
|---|---|---|---|
| 1266 | 330K → 214K | 135,303 → 80,019 | 174,726 / 64,402 → 52,705 / 9,023 |
| 171 | 225K → 180K | 97,045 → 60,353 | 128,684 / 48,673 → 54,428 / 11,954 |
| 1390 | 44K → 32K | 16,699 → 13,056 | 17,383 / 5,124 → 6,219 / 1,459 |
| 181 | 56K → 35K | 22,490 → 15,159 | 24,587 / 8,992 → 6,544 / 1,626 |

(Before: xt25bulk9's `TOPKPHASE`. After: xt25steprun9's, the same code as 9b.) The wall gain is 15 s of tick
18 and 35 s of the batch, the low end of the §5.53.2 estimate. The worker-time saving (−215K ms on the
TOP-Ks) is spread over 12 workers and partly hidden by the operators running beside them.

**What is left in these operators:** slicing (1266: 118K ms, 59.9 GiB; 171: 102K ms, 43.5 GiB) is now the
largest phase, more than integrate and emit together. It splits the delta into spilling slice builders and
decodes each slice once (§5.45). That is the next item for them. The fast path keeps no partition across
slices, so a slice only needs to bound the sort's working set. A bulk (N1) step could sort the whole
worker's delta by hash in one pass of the decoded rows, with no slice builders at all, if the sort itself
spills.

Since b587769 (xt25fts2): batch 2,552 → 1,955 s (−23.4%), tick 18 1,457 → 930 s (−36%).

### 5.54 The bulk TOP-K's slicing phase (2026-11-13, design, not built)

§5.53.4 left slicing as the largest phase of the bulk TOP-Ks. The proposal was that an N1 step (onto an empty
store) sorts the worker's whole delta by the record's key hash in one spilling sort, with no slice builders,
and feeds the sorted pieces straight into `AppendStepRun`. This section measures where slicing goes before
building that. In short, the proposal can't remove the costly part, and the variant that could is worth about
1% of tick 18. Neither is built.

#### 5.54.1 Where the slicing phase goes

Tick 18 of xt25steprun9b (`TOPKPHASE`, 2760520):

| op | delta rows | slices | slicing ms | slicing MiB | operator ms (all phases) |
|---|---|---|---|---|---|
| 1266 | 36.09M | 144 | 114,360 | 59,940 | 204,781 |
| 171 | 36.09M | 144 | 92,386 | 43,505 | 168,673 |
| 181 | 9.68M | 48 | 20,104 | 10,734 | 32,444 |
| 1390 | 8.91M | 36 | 12,674 | 9,324 | 31,973 |
| 1466 | 2.29M | 12 | 0 | 0 | 14,659 |
| **sum** | | | **239,524** | **123,503** | |

That is 2.15% of tick 18's 11.15M worker-ms. Op 1266's slicing is 1.70 KB a row.

**Sub-phases.** A temporary patch split the slicing loop into separate timed passes (kept as
`~/xtpcds/scripts/topk-subprof.patch`, `TOPK_SUBPROF=1`, printed as `SUBPHASE` by `topkbulk`). The passes
are enumerating the input delta into a list, projecting partition keys, computing slice indexes, the slice
builders' adds, `Build`, and decoding each built slice into the step's list. The first four passes were
fused into one loop before the patch split them. The stand-in is `topkbulk.sh` (xt spill env, 128 MiB
cache), tick 1 = the N1 bulk load:

| pass | W = 4, 12M rows: MiB | W = 1, 3M rows: MiB | W = 1: ms (2nd run) |
|---|---|---|---|
| enumerate the input delta | **7,662** | 128 (the list only) | 16 |
| project partition keys | 915 | 228 | 183 |
| slice index (key hash) | 45 | 11 | 7 |
| builder `Add` (map, freeze: sort + encode, spill) | 2,178 | 544 | 906 |
| `Build` | 66 | 26 | 97 |
| decode each slice | **7,183** | 1,785 | 825 |

At W = 1 the input delta is a managed set (no exchange), so enumerating it is free. At W > 1 the TOP-K's
input is an exchange's block-backed gather, and enumerating it decodes every row: 640 B a row, as much as
decoding the slices again (600 B a row). Prod is W = 12, so its slicing is the W = 4 column. The W = 4
pass *times* are not used: another worker's GC lands in whichever pass this one is in, and holding the
whole delta in the patch's list doubled the slicing time (13.2 → 28.0 s). At W = 1 the GC charge follows
the pass's own allocation. The W = 1 slicing total (2,038 ms) is 54% of its TOP-K (3,765 ms).

**Per row, a sliced N1 step is five codec passes.** It decodes the input, encodes the slice, decodes the
slice, encodes the record run, and encodes the output delta. Slicing is the first three. About 80% of its
bytes are the two decodes. The rest is the builder: a consolidating map (a whole-row hash and an insert
per row), a hash-array sort, the freeze's sort and encode, and at decode a k-way merge of a slice's ~11
frozen chunks.

#### 5.54.2 What each option removes

- **A. One spilling sort (§5.53.4's proposal).** The rows can't be held decoded: 3M rows × ~600 B is
  ~1.8 GB a worker, ~21 GB at W = 12, on a tick that already peaks at the 48 GiB cap. That is §5.47's
  TOP-K OOM. So the sort spills sorted runs and merges them back, an encode and a decode per row, the
  same two passes the slice builders make. It removes the builder map, the hash-array sort, the slice's
  run merge and `PartitionRuns.Sort` (its order becomes the external sort's). Its upper bound is the add
  phase (~44% of W = 1 slicing time) minus the encode it keeps. Estimate: −25% of slicing, ~−60K worker-ms
  (0.5% of tick 18).
- **B. A smaller step, same savings.** Enumerating a block-backed delta merges its runs by row hash. So each
  slice receives its rows in ascending row hash, already consolidated. An append-only slice spool needs no
  map and no sort, and its chunks concatenate into one run (no merge on decode). This saves about what A
  does with a far smaller change, but only for block-backed input.
- **C. Route encoded rows (the only option that drops a codec pass).** Decode only each input entry's
  partition-key cells (a new `ITraceBlock` method), hash them, and copy the entry's encoded bytes into its
  slice's blocks with `ITraceBlockFormat.Copy` (§5.35). The routed entries stay in ascending row hash, so
  each slice is a valid Z-set run with no sort. This removes the input decode and the slice encode, ~50% of
  slicing bytes and an estimated ~50% of its time: ~−120K worker-ms (1.1% of tick 18). It needs a
  Persistence block API, a block-level merge cursor over the delta's runs that consolidates equal rows,
  and either a key-cell hash that must equal `StructuralRow.GetHashCode` of the projected key (row-hash
  landmine: every implementation must agree, or lookups silently miss) or a small key-only decode.
- **D. Fewer, larger slices.** Not an option. The codec passes are per row, not per slice.

#### 5.54.3 Verdict: not worth building now

At §5.53's measured ratio (−215K worker-ms → −15 s of tick 18), C is worth about −8 s of tick 18 (0.4% of
the batch), and A and B about −4 s, which is inside the run-to-run spread of an xt from-scratch run. None
justifies a new cross-assembly block API, a merge cursor and a hash path for 1% of the tick. Compare
§5.51.4's next item: `fact_engagement_status_channel_eligibility_28d_rolling_hist_12m` costs ~2.2M
worker-ms of tick 18 (measured at §5.51.4), about a fifth of the tick. That is the next lever.

Option C is worth coming back to if a sliced consumer of an exchange ever dominates a tick. It applies
equally to rank slicing (§5.45) and to any operator that splits a block-backed delta by a key other
than its row hash. If the remaining TOP-K phases are revisited, op 1266's emit (36.2K ms, 6.6 GiB:
the output builder's map and encode) is as large as integrate (50.9K ms).

### 5.55 Exchange fusion: a pointwise chain runs in the exchange's sender (2026-11-13, built)

§5.54 named `fact_engagement_status_channel_eligibility_28d_rolling_hist_12m` as the next lever: 2.27M of tick 18's
11.15M worker-ms (20%), 947 GiB, and 190 s of the tick's wall (it runs alone from 1,332 to 1,522 s).

#### 5.55.1 The view, and the tick

The view aggregates `int_hist_unpivoted_28d` (24.1M rows at SF25) twice by the same 11 columns G: `a` (a
`COUNT(DISTINCT)` and two sums) and `m` (sums over a `SELECT DISTINCT` of G and 3 more columns), then LEFT joins
`a` to `m` on G (eight `=` / `IS NOT DISTINCT FROM` columns, three `COALESCE(x, '') =`). G is nearly unique
(23.3M output rows), so every operator boundary moves ~24M rows through a block-backed (spilled) delta. Its 22
operators (xt25steprun9b, `XT_PROF_OPS`): five exchanges 583K worker-ms; nine `ApplyOp`s 759K (the join's
left side alone: Exchange 68K → Filter (NULL key) 14K + Filter (valid key) 70K → GroupProject 188K; the right:
Filter 81K → ExchangeIndex 136K); two aggregates 417K; the join 410K; the DISTINCT 85K. The same shape (`7d`,
`active_28d`) costs another 1.06M on tick 18.

The cost is not this view's. Across tick 18 `ApplyOp`s (filters, projections, index passes) are **36% of all
worker time** (4.05M ms, 1.9 TiB) and exchanges 20.6%. Each is a decode, a delta build and an encode of its whole
input. A local parallel compile of the deployed program (new scratch test `XtViewOps`: `XT_PROGRAM_JSON`,
`XT_VIEW` a view or `*`) matched op-for-op to the prod profile for views carrying 6.07M of the 11.15M (the star
join's views compile differently without row counts). In them:

| | worker-ms |
|---|---|
| single-consumer Apply chains feeding an exchange: LEFT join right side 288K, inner join 168K, DISTINCT 153K, LEFT join left side 151K, TOP-K 149K, aggregate 128K | 1,037K |
| a hashed LEFT join's left side after its exchange (two filters, the GroupProject, the NULL-pad branch) | 407K |

#### 5.55.2 The change

§9.9 of the state-representation design already runs an indexed input's Filter/Project chain and NULL-key check
inside the index pass (`CompileIndexInput`), and §5.46 does it for an unexchanged LEFT join preserved side, but
only at W ≤ 1: "the exchange must see the mapped rows and the partition tracking reads the operator layout".
Both are answerable:

- **The sender maps.** `ExchangeIndexStep` (the typed compiler's fused exchange-index) takes the chain as its
  step. Each row is decoded in the sender anyway; it is mapped (or dropped), then partitioned, keyed and grouped
  by its mapped form. Two rows the step maps to one land in the same bucket and merge. It now splits a
  block-backed input with the §5.41 grouped spilling split (`ExchangeBuckets.SplitGrouping` with a step) and
  unions the grouped runs at the gather (`GatherGrouped`): before, it listed every mapped row managed.
- **The partition is the unfused one.** An aggregate's elision reads the partition the chain's output would
  have carried: its input's through filters only, none past a projection (`CompileLinearChain`'s rule).
- **Sites.** At W > 1 (`ExchangeFusionMode`, `DBSPNET_EXCHANGE_FUSION=off`; needs `DBSPNET_INDEX_FUSION` on): an
  aggregate's exchange; an inner join's two sides (not broadcast, not coalesced barriers); a hashed LEFT join's
  right side (chain and NULL-key drop) and its preserved side, exchanged and indexed in one operator with NULL
  keys indexed and padded by the join (§5.46's form, now for a hashed join: a NULL key hashes to the sentinel the
  plain exchange sent it to, so placement and the output's partition claim are unchanged). Not a hot-key split
  (§5.49), a broadcast, or join-key GC. Plain exchanges (DISTINCT, TOP-K, rank) are not fused yet.
- **A latent bug, fixed.** When every bucket of a grouped split's column is small enough to stay managed,
  `GatherGrouped` returns null and the fallback loop read a `GroupedBucket` through `Items` (which reinterprets
  it as a `ChunkedList`). A fused filter that drops most rows makes that likely; it was reachable before in
  `ExchangeIndexOp` too (a test with 16-row step chunks, unfused, fails without the fix). Both operators now
  enumerate a managed grouped bucket's groups.

The eligibility view goes from 22 operators to 13 (one `ApplyOp` left, before the DISTINCT's plain exchange).
The whole deployed program, compiled at W = 12 under the xt spill env: 2,517 → 1,868 operators, `ApplyOp`s
1,349 → 778, unions 223 → 145, exchanges unchanged (422).

#### 5.55.3 Measured: issue #2's SF25 batch 1, same binary

One binary (81171cf), the xt spill env (262,144-row step chunks, nine dimensions hinted), `XT_OP_PROFILE=1`, on
then off (`DBSPNET_EXCHANGE_FUSION=off`) back to back. **`fseventsd` sat at ~100% of a core through both arms**
(71 and 75 samples, all > 20%; still pegged after the runs, and it was idle for xt25steprun9b), so both arms are
~50–90 s slower than §5.53's record run; they are comparable with each other, not with it.

| | off | on | |
|---|---|---|---|
| batch `duration_s` | 2,054 s | 1,962 s | −4.5% |
| tick 18 wall | 991 s | 915 s | −7.7% |
| tick 18 worker-ms (`OPPROFTOTAL`) | 11.79M | 10.85M | −8.0% |
| tick 18 allocation | 4,963 GiB | 4,004 GiB | −19.3% |
| tick 18 profiled operators | 1,858 | 1,240 | |
| peak RSS | 48 GiB | 42 GiB | |
| views | 96, row counts identical (and to xt25steprun9b) | | |

Tick 18 by operator type (worker-ms / GiB):

| | off | on |
|---|---|---|
| `ApplyOp` | 4,143K / 1,877 (929 ops) | 1,367K / 501 (384) |
| `ExchangeOp` | 1,000K / 410 (149) | 419K / 133 (76) |
| `ExchangeIndexOp` | 1,412K / 507 (181) | 1,452K / 545 (81) |
| `ExchangeIndexStepOp` | — | 1,630K / 655 (173) |
| unions (`Apply2Op`) | 11K / 5 (136) | 12K / 5 (63) |
| **the fused region** | **6,566K / 2,799** | **4,880K / 1,839** |
| everything else | 5,223K | 5,970K |

The fused region saves 1.69M worker-ms and 960 GiB; the rest of the tick reads +0.75M (LEFT joins +406K, the star
join +135K, TOP-Ks +68K, aggregates +44K, DISTINCTs +37K) with its allocation unchanged. That is time, not work:
per-operator times carry GC pauses and contention (§3.34's lesson), and the operators now run beside heavier
senders. The eligibility view itself is only −4% in time (2.36M → 2.27M worker-ms) and −19% in allocation
(948 → 766 GiB): its senders now do the mapping its `ApplyOp`s did, and the win is the delta each one no longer
builds and encodes.

#### 5.55.4 Tests

`ExchangeFusionTests` (11): seven views (aggregate after a projection; an aggregate inside a view, since a view
boundary drops partition claims; a stale-claim trap; inner join; LEFT join; the eligibility shape; rare keys)
equal serial at W = 2/4/8 fused and W = 4 unfused, and with block-backed deltas
(`SpillSettings.UseStepSpill(16, 4096)` both ways, `(0, 2)` fused); the fused layout is built; a filter-only
chain keeps its partition (one exchange); a checkpoint restores 4 → 4 and reshards 4 → 3.

Mutants, all caught: the step's keep ignored in the sender; a projection keeps its input's partition claim; `ExchangeIndexStepOp` without the managed grouped-bucket branch; NULL-keyed left rows dropped; the right side's NULL-key drop removed; the aggregate never elides; `ExchangeIndexOp` without the managed grouped-bucket branch.

Suites: default, forced and forced+critical (`forced-suite-env`) each 3,747 passed, 1 skipped.

Older checkpoints do not restore into a fused program: the operator layout changed. Not fused yet: plain
`Exchange` senders (DISTINCT 153K and TOP-K 149K of chain in the matched views), and the eligibility view's five
exchanges could be one with a coarser partition key chosen from what consumers need (a skew risk).

### 5.56 Plain-exchange fusion: DISTINCT and TOP-K chains run in the sender (2026-11-13, built)

§5.55 left the plain exchanges unfused. A DISTINCT or a partitioned TOP-K has no indexed exchange: its
Filter/Project chain still builds a delta that the plain `ExchangeOp` then decodes.

#### 5.56.1 The prize, from the fused run

`XtViewOps` now takes `XT_ROW_COUNTS` (the deploy's "relations that small" line). With it, the scratch
compile reproduces the hinted run's plan op for op: 1,240 of 1,240 ops match xt25xfuse9's census. On tick 18
of that run, the single-consumer `ApplyOp` chains feeding the 76 plain exchanges cost:

| consumer | chains | chain worker-ms / GiB | exchange worker-ms / GiB |
|---|---|---|---|
| DISTINCT | 32 | 218K / 70 | 193K / 46 |
| partitioned TOP-K | 32 | 182K / 88 | 201K / 79 |
| hot-key split (§5.49) | 2 | 45K / 34 | 20K / 6 |
| rank, window, semi-join | 10 | ~0 | 5K |

Together they are about 4% of tick 18's 10.85M worker-ms. The largest chains are the eligibility view's
projection before its `SELECT DISTINCT` (155K ms / 40 GiB, over `int_hist_unpivoted_28d`'s 24M rows) and
`fact_engagement_status_monthly_snapshot`'s map+filter of the star-join output before its TOP-K
(140K / 72 GiB).

#### 5.56.2 The change

- **`ExchangeStepOp`** (`CircuitBuilder.ExchangeStep`) is `ExchangeOp` with a pre-step. The sender maps or
  drops each row, then partitions it by its mapped form. Two rows the step maps to one reach the same
  destination. The gather already sums duplicate keys, because a column-dropping map upstream of a plain
  exchange could always place one row on two source workers. A block-backed input splits into one spilling
  builder per destination in the *output's* layout (`ExchangeBuckets.SplitSpilling` with a step). The
  output stream gets the mapped schema's delta format from the compiler.
- **Sites.** `CompileExchangedInput` serves the DISTINCT and the partitioned TOP-K (W > 1, a PARTITION BY).
  It compiles the input with `CompileIndexInputCore`, which also lets a LEFT join fold the chain's leading
  projection (§5.47). Neither consumer elides its exchange from the input's partition, so the §5.55
  stale-claim trap does not arise. The output's placement is the exchange's own.
- **Knob.** On by default, `DBSPNET_PLAIN_EXCHANGE_FUSION=off`. It needs §5.55's `DBSPNET_EXCHANGE_FUSION`
  (and index fusion) on. Not fused: the hot-key split's exchange, rank, and global (gathered) TOP-K.

In the deployed program at W = 12, 50 of the 76 plain exchanges fuse and `ApplyOp`s go from 431 to 381
(1,241 → 1,191 operators).

#### 5.56.3 Measured: issue #2's SF25 batch 1, same binary

One binary (d914c83, `~/xtpcds/bin-pxfuse`), §5.55's setup (xt spill env, nine dimensions hinted,
`XT_OP_PROFILE=1`). The runs were on (xt25pxfuse9), then off (xt25pxfuseoff9), back to back. **`fseventsd`
was above 20% in every sample of both arms (mean ~107% of a core)**, as in §5.55.

| | off | on | |
|---|---|---|---|
| batch `duration_s` | 1,802 s | 1,903 s | +5.6% |
| tick 18 step | 798 s | 838 s | +5.0% |
| tick 18 worker-ms | 9.56M | 10.03M | +4.9% |
| tick 18 allocation (`OPPROFTOTAL`) | 4,005 GiB | 3,926 GiB | −2.0% |
| tick 18 GC pause | 365 s | 388 s | |
| peak RSS | 48 GiB | 44 GiB | |
| views | 96, row counts identical (and to xt25xfuse9) | | |

Tick 18 by operator type (worker-ms / GiB):

| | off | on |
|---|---|---|
| `ApplyOp` | 1,199K / 499 | 912K / 344 |
| `ExchangeOp` | 367K / 135 | 104K / 36 |
| `ExchangeStepOp` | — | 489K / 172 |
| **the fused region** | **1,566K / 634** | **1,505K / 552** |
| `IncrementalAggregateOp` | 832K / 462 | 994K / 461 |
| `IncrementalLeftJoinOp` | 2,511K / 1,035 | 2,608K / 1,035 |
| `ExchangeIndexOp` + `ExchangeIndexStepOp` | 2,736K / 1,199 | 2,934K / 1,199 |

The fused region saves 82 GiB (−13%) and 61K worker-ms. The two largest targets carry it:
`fact_engagement_status_monthly_snapshot` 269K → 202K ms and 125 → 93 GiB; the eligibility view
201K → 162K ms and 70 → 46 GiB. The rest of the tick is slower in the "on" arm by ~0.5M worker-ms at
**identical** allocation (aggregates +162K, exchange-indexes +198K, LEFT joins +97K). That is the machine,
not the code (§5.53's lesson). The noise is large: the "off" arm compiles the same plan as xt25xfuse9 and
allocates the same (4,005 vs 4,004 GiB), yet ran 160 s faster (1,802 vs 1,962 s).

Verdict: a small, deterministic allocation win (−2% of tick 18, −13% of the region it touches). Its time
effect is below this machine's run-to-run noise, and this pair's wall cannot show it. It stays on by
default. It is not a lever for tick 18's wall.

#### 5.56.4 Tests

`PlainExchangeFusionTests` (10 tests) cover nine views:
- DISTINCTs over a many-to-one projection, a widening projection, a bare table, a near-empty filter, and an
  aggregate's filter + projection.
- TOP-Ks over a filter + projection, RANK = 1 (§5.51), a LEFT join's folded projection, and an inner join's
  filter + projection.

Each view equals serial at W = 2/4/8 fused and at W = 4 unfused. The same holds with block-backed deltas
(`UseStepSpill(16, 4096)` both ways, `(0, 2)` fused). The test also pins the fused layout: which views fuse,
fewer `ApplyOp`s, the same exchange count. Checkpoints restore 4 → 4 and reshard 4 → 3. The two views over
operator outputs exist because table scans are never block backed: without them the spilling split was
untested, and a mutant there survived.

Mutants, all caught:
- the sender ignores keep;
- the sender partitions the unmapped row;
- the spilling split ignores keep;
- the spilling split partitions the unmapped row;
- the spilling split builds in the input's layout;
- the output is given the input's delta format.

Suites: default, forced and forced+critical (`forced-suite-env`) each 3,757 passed, 1 skipped.

### 5.57 Co-partitioning: one exchange per eligibility view (2026-11-13, measured, not adopted)

A pre-pass asked the aggregate / DISTINCT under each hashed LEFT join to partition on the join's bare key
columns. The join then elided both exchanges, and the operators over one input shared one exchange. In
issue #2's program, 18 views went from 5 exchanges to 1 each, and all 96 views stayed identical. The full
design, tests and measurements are on branch `copartition-5.57` (4eb9afa code, c22a35c doc).

Measured on SF25 batch 1, two clean interleaved pairs (fseventsd idle): batch 1 on 1,886 s vs off 1,862 s
(mean), tick 18 757 vs 760 s, allocation +0.5%. Neutral: the local index passes that replaced the
exchanges cost what the fused exchange-indexes did, and the transport itself was cheap. It would pay only
with consumer-fused indexing (an aggregate or join building its trace straight from row deltas), which is
not started. Reverted from main.

#### 5.57.6 What landed: an elided aggregate's claim

One fix from that work is on main, unconditionally. An aggregate that elides its exchange sits where its
input's exchange hashed it, but it claimed `Iota(groupCount)` over its own group key. That is true as
co-location but false as a hash. An aggregate elided below it took its re-shard placement from that claim,
so a checkpoint restored at a different worker count put its state on the wrong workers. It now claims its
input's partition columns at their group-key positions (`ElidedAggregatePartition`).

`ElidedAggregateClaimTests`: three stacked aggregates (one exchange, two elisions) equal serial after a
checkpoint at 4 → 3, 3 → 5 and 4 → 4. Mutant (the old Iota claim) fails both resharded cases.
Suites: default, forced and forced+critical (`forced-suite-env`) each 3,761 passed, 1 skipped.

### 5.58 Batches 2 and 3: output row counts kept as COUNT(*) (2026-11-14, built)

Issue #2's reporter runs all three batches (100% / 1% / 0.01%), which no local run had done at SF25. With
the reporter's exact compose settings (no broadcast-view hints, `DBSPNET_STEP_SPILL_ROWS=262144`,
`DBSPNET_MEMORY_LIMIT_MIB=49152`, 48 GiB heap, W = 12) on 86d0ce1, every batch validated, but batch 2 took
472–481 s for ~362K new status events, and one tick of it (`ext_engagement_status_events`) 448 s.

The per-operator profile put that tick's operators inside 12 s of wall time (144K worker-ms in all).
Instrumented, the tick split into circuit 12.7 s and **output row-count upkeep 439.5 s**.
`/wait` reports each view's row count, and since 9c092d9 the parallel program kept it as a distinct count
from each tick's delta: each delta row looked up in all W shard integrals, serially on the driver thread.
Batch 1 never paid it, because a count is untracked until first read, and the first read is batch 1's
`/wait`. In batch 2 three 36M-row views, `stg_engagement_status_events`, `int_hist_raw_engagement_status`
and `int_engagement_status_transaction`, took 362,370 delta rows × 12 lookups each into spilled integrals
(~33 µs a lookup), ~145 s apiece. Batch 3: 23.0 s of upkeep against a 2.0 s step.

**The change.** The count is now the view's weights summed, SQL `COUNT(*)`, not its distinct rows. Each
output's `IntegrateOp` keeps `TotalWeight` once it is first read: the first read sums the view, each later
step adds its delta's weights (O(|delta|), beside the integrate), and a snapshot load resets it. A parallel
view's count is the sum of its W shards' totals, so it needs no lookups at all. The first read sums the
shards on the workers in parallel. Serial programs report the same quantity. This changes the reported
figure for views with duplicate rows, and it is now the figure ivm-bench's own `count(*)` over the written
output gives: at SF25 batch 2 the old distinct counts disagreed with it on 13 of 96 views
(`stg_customer_status_events` 209,771 against 1,974,862), the new ones on none. It also accounts for the
TPC-DI `fact_watches` discrepancy (373,251 reported against 456,028 rows).

Measured (xt25tws, segments GC, see below): batch 2 478 → 33.8 s, its slow tick 452 → 12.1 s, validated.

Tests: `ViewRowCountTests` (a duplicate counts twice; serial and W = 1/2/4/7 counts equal the view's
weights after every tick, read from tick 0 or later; a restore at 4 → 4 and 4 → 3, read once before the
load). `ParallelOuterSemiJoinTests` and `ParallelArrowIngestTests` now compare against the weight sum.
Mutants caught: a step not adding its delta, a load keeping a stale total, a parallel count reading one
shard. Suites: default, forced and forced+critical each 3,768 passed, 1 skipped.

#### 5.58.1 The batch-1 out-of-memory, again

Under the reporter's settings, 2 of 5 full runs failed in batch 1's tick 18 at ~1,976 s, both at one site:
three workers in `GroupProject` → `IndexedZSetBuilder.Build` → `BlockedGroups.Create` → `CountTied` → `At`
→ `LazyTraceBlock.Load`, loading ~16.4 MB blocks (63,842 entries, one giant group), with 27.8–29.3 GiB in
use and 48.9 GiB committed right after a compacting gen-2 collection. These are §5.38's failure, and the
blocks are at the 16 MiB cap §5.38 introduced, so a block above a large-object region was not the whole
cause. Leading explanation, unverified: under the regions GC the free space sits in small-object regions
that cannot be handed to a 32 MiB large-object region without fresh commit, which the hard limit refuses.
(Raising the limit would not obviously help: committed memory pins at whatever the limit is.) One run with
the segments GC (`DOTNET_GCName=libclrgc.dylib`, `libclrgc.so` on Linux) passed that point and completed
batch 1 in 2,612 s (regions runs 2,712–2,768 s). One pass at a 3-in-5 base rate is suggestive only.

### 5.59 Block read buffers: pool them, or make no large block reads (2026-11-14, built: option C)

§5.58.1's out-of-memory has a fix that is a GC setting (the segments GC). This section asks whether the
engine can stop needing it, starting with pooling the arrays block loads read into. Every run below used
the reporter's settings (§5.58.1), the regions GC, and batch 1 only.

#### 5.59.1 What one block load allocates

From the code (`LazyTraceBlock.LoadCore` → `BlockSchema.Adopt` → `TraceBlock.TryParseHeader`), a load makes:

| allocation | size at the failing site | heap |
|---|---|---|
| the message, `new byte[MessageLength]`, adopted zero-copy by the `TraceBlock` | 16.4 MB | large object |
| the stored (compressed) bytes, `ArrayPool<byte>.Shared.Rent(Length)` | ~3.1 MB (zstd ~5.3:1) | large object on a pool miss |
| column offsets and header arrays | < 1 KB | small |
| zstd: a per-thread `Decompressor`, one-shot into the message | none per load | — |

Some readers then allocate more per loaded block: value hashes (`int[Count]`, 255 KB at 63,842 entries,
large) when a merge or a streamed group needs them, and `KeysAliased` (`StructuralRow[]` and
`object[][]`, 510 KB each, large) for the output stream. `CountTied`, the failing frame, needs neither: it
reads keys and weights one entry at a time. The write side builds no large message: a giant span goes to
its file through the codec in a stream (`RunStreamWriter.AppendConcatAsync`). Only a giant group's span
makes a large block. An ordinary block is cut at 60,000 bytes (`BlockedIndexedTrace.BlockBytes`), under
the 85,000-byte large-object threshold, and only a hash that fills whole blocks is concatenated, up to
`RunFile.MaxSpanBlockBytes`, into one file block.

**Measured** (xt25loh1, `XT_LOH_PROFILE=10`: the runtime's `GCAllocationTick` events, which carry each
heap's large-object bytes since the last event, by the type that tipped it; plus a count of loads whose
message is ≥ 85,000 bytes):

xt25loh1 failed at §5.58.1's site at 2,060 s: a 16,438,648-byte block of 63,842 entries (one group),
28,673 MiB in use and 48,865 MiB committed after a compacting gen 2. That makes 3 failures in 6 runs at
these settings.

| | ticks 0–17 (0–1,025 s) | tick 18 to the failure (1,025–2,060 s) |
|---|---|---|
| large-object allocation | 175 GiB, 179 MiB/s | 231 GiB, 231 MiB/s |
| of which block messages ≥ 85,000 B | 97 GiB (55%), 8,106 loads | 205 GiB (**89%**), 47,240 loads, 4.4 MiB each on average |
| next largest type | `UInt32[]` 30 GiB (17%) | `UInt32[]` 12 GiB (5%) |
| busiest 10 s | 15.8 GiB | 19.3 GiB (4,968 block loads) |

Block loads come in bursts of up to ~2 GiB/s and stop for minutes in between. The failure itself is not
a burst: over the last 30 s the large object heap took only 40–60 MiB/s. The GC timeline shows what
happened instead. Live memory rose from 11 GiB at 1,981 s to 28.7 GiB at 2,041 s. Then seven gen-2
collections ran back to back, one every ~2 s, each compacting and promoting everything, each leaving
28.6–28.8 GiB in use, 48.4–48.9 GiB committed and a large object heap of only 1.7–2.2 GiB. The run
then threw. Each retry found ~20 GiB committed and free, and still could not place a 16 MB array.
This is the regions explanation of §5.58.1, now seen happening rather than inferred: free space in
small-object regions does not become a large-object region at the commit limit. The live set was not
the limit. Two consequences for the design:

- The failing request is always a block message. Other large-object allocations (5% of tick 18's
  bytes: `UInt32[]`, `ValueTuple` builder arrays, under 1 MiB per allocation event on average; the profile
  records sums, not object sizes) never failed in six runs, nor in §5.38's. Likely reason, not verified
  in the GC source: a 16 MB array needs 16 MB free in one large-object region or a new region, while a
  small one fits in what is left of the current one.
- What is needed is no *large* request at the limit, not fewer large-object bytes. A pool helps only if
  it always has a buffer ready at that moment.

#### 5.59.2 Who can still read a block's bytes after eviction

The block cache's safety rule today is reachability (`BlockCache` remarks): eviction clears
`LazyTraceBlock._loaded` and nothing else, and whoever still holds the body keeps it alive. A pooled
buffer is handed to the next load, so returning it while anything can still read it means a reader sees
another block's bytes. Nothing would detect that: the rows would decode as valid rows of the wrong block.
Holders of a body, or of memory inside it, after the cache drops it:

1. **Enumerators that yield `(block, i)`.** `BlockedGroups.At` (used by `CountTied`, `Resolve` and the
   streamed giant group's k-way walk, whose enumerators live across yields to the consuming join), the
   trace's run cursors, merges and compaction. The consumer runs arbitrary code between `MoveNext` calls,
   including loads that make this thread evict.
2. **Spans.** `Hashes` is a `ReadOnlySpan<uint>` over the message. So are the `At(column, i, w)` reads
   inside `TraceBlock`. A span keeps the array alive, but not the `TraceBlock`. The JIT may treat the
   block as dead while a span taken from it is still in use.
3. **Aliased strings.** `Utf8String` cells decoded with `aliasStrings: true` hold `ReadOnlyMemory<byte>`
   over the message. They come from `KeysAliased` in `BlockedIndexedTrace.StreamRunsCore`, the output view's
   row stream (`BlockedZSetTrace`), which yields them to the Arrow output writer, so they leave the trace
   for as long as the consumer keeps them, and from the value-hash computation (transient).
4. **Async writes.** `BlockWriter.ConcatToAsync` writes `part.Bytes.AsMemory(...)` across `await`s. Its
   parts can be `LazyTraceBlock` bodies (`Materialized`), which another thread can evict mid-write.
5. **Other workers.** An exchange gather's `BlockedGroups` reads other workers' runs (§5.41), so one
   `LazyTraceBlock` has readers on several threads. Two threads can load it at once, and the loser of
   `Install`'s compare-exchange holds a body that was never published. That body alone is safe to return
   at once.

**An explicit reference count** would need a lease around every use of a body: 192 references to
`ITraceBlock` across Core and Persistence, every enumerator's lifetime (an iterator's `finally` runs only
when it is disposed), and every aliased string, which cannot be leased at all without copying it or tying
it to its consumer's lifetime. A single missed lease is a silent wrong answer. I don't think this can be
made safe at a cost worth paying.

**A reachability-owned buffer** keeps the existing rule. The message belongs to an owner object (a
`MemoryManager<byte>`) whose finalizer returns the array to the pool. The `TraceBlock` holds the owner,
aliased strings and async writes take their `Memory<byte>` from it (so they keep it alive), and the
buffer goes back to the pool only once the GC has proved nothing references the owner. That is safe by
construction for (1), (3), (4) and (5). It is not safe for (2): a span into the array does not keep the
owner alive, so every span-returning member and every caller that holds a span would need a
`GC.KeepAlive` of the block after its last use. That rule is easy to break and no test checks it.
(A debug mode that poisons returned buffers would catch most breaks in the forced suites.) The buffer
also returns late: an owner that has reached gen 2 is finalized only after a gen-2 collection, and the
collection the runtime runs just before it throws `OutOfMemoryException` queues finalizers without
running them. So the pool is emptiest exactly when it is needed, and the arrays it keeps are live memory
the pressure monitor counts.

#### 5.59.3 Alternatives

| option | removes the failing request? | cost | risk |
|---|---|---|---|
| **A. Pooled message buffers** (reachability-owned, §5.59.2) | only when the pool holds a free buffer; refills lag a gen 2 | `TraceBlock._bytes` behind an owner in `TraceBlock`, `BlockSchema`, `BlockWriter`, `ViewArrow`, aliased strings; `KeepAlive` discipline on spans; the pool's arrays are live memory | silent wrong rows on a missed `KeepAlive`; does not touch the other 11% |
| **B. Native message memory** (`NativeMemory.Alloc`, owner frees) | yes, no managed request at all | the same ownership change as A; the pressure monitor must add native bytes (block cache budget + loads in flight), because `GCHeapHardLimit` stops counting them and the limit then means "managed heap", not "process" | a missed `KeepAlive` becomes a use-after-free: garbage or a crash |
| **C. File blocks under 85,000 bytes** (`MaxSpanBlockBytes` default 80,000: a giant's span is written as its 60,000-byte in-memory blocks, one per file block) | yes, every block load is a small-object allocation | a default; no reader changes (the suites already pass at an 8 KB cap, §5.18). Giant groups get ~270× more file blocks: ~36 B of index + one `LazyTraceBlock` (~80 B) per 60 KB, ~0.2%; more `pread`s; zstd on 60 KB frames compresses somewhat worse | measured below; the other large-object allocations stay |
| **C′. Chunked block arrays** (one block over several sub-85,000-byte arrays) | yes | `TraceBlock` cell access, spans and aliasing across chunk boundaries; the whole zero-copy layout | large rewrite for what C gets from a default |
| **D. Recommend the segments GC** (`DOTNET_GCName=libclrgc.so`) | yes, empirically (1 pass in 1) | none in code; ships in the .NET 10 runtime | a legacy GC the runtime may drop; changes every allocation's behaviour, not one site; leaves the engine's reliability depending on a setting |

`GCHeapHardLimitLOH` (a separate large-object commit budget) is another setting of the same kind as D and
is not pursued for the same reason. The checkpoint compactor still cuts a giant by entries (2^18,
§5.38), so a compacted giant can be up to ~67 MB at these row widths; ivm-bench writes no checkpoints, but
C should cap it by bytes too.

#### 5.59.4 Reproducing it cheaply

Not cheaply. §5.38's standalone repro never failed, and this one depends on the whole run's heap
history: live climbing to ~29 GiB within a minute of the giant group's loads. A restore just before the site
would save ticks 0–17 (~1,025 s of the ~2,060 s to the failure), but there is no checkpoint at the
current plan shape (every saved one predates §5.48 or later, so none restores). Saving one costs a run,
and §5.44 found restored tick 18 faithful for time but not for memory (49 against 43 GiB peak). That is
the wrong trade for a memory failure. Two things make the full run enough:

- **A deterministic check per run.** `large_block_loads` in the LOHALLOC lines counts the failing class
  of request exactly. Under C it should be 0 for the whole batch, whether or not the run would have
  failed, so one run shows that the request is gone.
- **Reliability needs several runs.** At 3 failures in 6, five clean runs in a row would happen by
  chance about 8% of the time (0.5^5 = 3%, or 0.6^5 = 8% at the earlier 2-in-5 rate). Five runs of
  ~45 min (batch 1 only) are the minimum for a claim, and three batches are not
  needed for it.

#### 5.59.5 Proposal

**C measured once** (xt25loh2: same binary as xt25loh1, `DBSPNET_RUN_SPAN_BLOCK_BYTES=80000`, regions GC):

| | regions passes at the 16 MiB cap (xt25ila3, xt25ila3q, xt25upk) | xt25loh2, 80,000 B cap |
|---|---|---|
| batch 1 | completed, 2,711–2,767 s | completed, 2,741 s; 96 views' `model_rows` identical to xt25tws |
| tick 18 step | 1,751–1,781 s | 1,856 s (+4–6%, one sample) |
| cumulative allocation at tick 18's end | 8,356–8,360 GiB | 8,426 GiB (+0.8%) |
| large block loads, whole batch | 55,346 (xt25loh1) | **0** |
| large-object allocation, tick 18 | 231 MiB/s (xt25loh1) | 85 MiB/s |
| spill disk | 86–89 GB | 100 GB (+12%) |
| peak RSS | 47–48 GiB | 49 GiB |

The failing class of request is gone, deterministically. The 89% of large-object bytes that block messages
were is gone too. What is left (`UInt32[]`, builder arrays) is what never failed. The cost is the extra
spill disk and possibly some tick-18 time; one run cannot separate +4–6% from noise on this host. One pass
says nothing yet about reliability (§5.59.4).

**Proposal: build C, not A or B.**

1. `RunFile.MaxSpanBlockBytes` defaults to 80,000. A giant's span is then written as its in-memory blocks,
   one per file block, and every block load is a small-object allocation. `DBSPNET_RUN_SPAN_BLOCK_BYTES`
   stays as the override. The doc comment says why (this section): the 16 MiB "half a region" reasoning
   of §5.38 was not enough.
2. The checkpoint compactor (`RunCompactor`) cuts a hash run by bytes as well as by entries, so a
   compacted giant obeys the same bound.
3. A test that, at the default caps, every file block a giant group spills to (in-step spill, merge
   output and compaction) has a message under 85,000 bytes, i.e. `LazyTraceBlock` records no large loads.
   Mutants: the old 16 MiB default; compaction by entries only.
4. Suites: default, forced and forced+critical. The forced caps (8 KB) are unchanged, so they already
   cover small span blocks.
5. Reliability: five batch-1 runs at the reporter's settings on the regions GC (~45 min each), each
   checked for `large_block_loads=0`, views against xt25tws, tick-18 time against the three passes above.
   Then the reply on issue #2 can drop the GC setting, or keep it as an option only.

Not proposed:
- **A (pooling).** It fixes only block messages and depends on a `KeepAlive` rule nothing checks; its
  arrays come back latest exactly when the heap is at the limit.
- **B (native).** It has the same ownership work and turns a mistake into a use-after-free.
- **C′ (chunked arrays).** It is the rewrite C avoids.
- **D (segments GC) as the fix.** It stays as advice until step 5 is done.

The remaining large-object allocations (5% of tick 18) are left alone until one of them fails.

Two side findings, not pursued here. `CountTied` loads every block of a giant group to learn each key's
signs, and the streamed group then walks the same blocks again. A per-block "all weights one sign" bit
in the run index would let the count skip them on a bulk insert. Separately, live memory rose 17.6 GiB
in the minute before the failure (1,981 → 2,041 s), and nothing yet says which operator holds it.

#### 5.59.6 Built

`RunFile.MaxSpanBlockBytes` defaults to 80,000 (`RunFile.DefaultMaxSpanBlockBytes`), proposal step 1. The
override and the forced suites' 8 KB cap are unchanged.

Step 2 is dropped, deliberately. `RunCompactor` serves only managed traces' checkpoints
(`RunCheckpoint`). It cuts *every* block at `RunFile.DefaultBlockEntries` (1,024) entries, ~260 KB at this
site's row width, not only giants. A byte cut on its giant runs alone would not give the bound. A byte
cut on all its blocks would change managed checkpoints' layout (restore, cold-group probes) for state the
in-step path never writes. ivm-bench writes no checkpoints, and blocked traces, the default for large
state, write through the capped path. So the bound this section establishes is: **no block a blocked
trace writes (freeze spill, merge, checkpoint) is a large-object load.** A managed trace's checkpoint
can still be one.

Test: `At_the_default_span_cap_no_file_block_is_a_large_object` (RunSpillerTests) runs a join whose giant
group (~160 KB) spills at every freeze and merges for 12 ticks, against a twin that never spills. Every
file block must be under 85,000 bytes and the giant must span several, before and after a checkpoint
restore. Mutants caught: the 16 MiB default (a 108,992-byte block at tick 1), and the writer ignoring
the cap (`Capped` passing every piece whole).
Suites: default, forced and forced+critical, 3,769 passed each.

#### 5.59.7 Measured: five reliability runs (2026-11-14)

xt25cap1–5: a clean build of 81d352f (`~/xtpcds/bin-spancap`), batch 1 at the reporter's settings
(STEP_SPILL_ROWS 262,144, MEMORY_LIMIT_MIB 49,152, W=12, 48 GiB heap), **regions GC**, no cap override,
with the GC timeline and `XT_LOH_PROFILE=10` on. Run back to back.

| | old cap (16 MiB), regions | xt25cap1–5 (80,000 B), regions |
|---|---|---|
| batch 1 completed | 3 of 6 (ila3, ila3q, upk; ila3p, tw, loh1 failed at the site) | **5 of 5** |
| large block loads | 47,240 in tick 18 (loh1) | **0** in every run |
| 96 views' `model_rows` | — | identical to xt25tws in all five |
| drain (ticks 0–18) | 2,550–2,606 s | 2,683–2,692 s (+3–5%) |
| tick 18 step | 1,751–1,781 s (GC pause 452–471 s) | 1,836–1,857 s (GC pause 428–448 s) |
| ticks 0–17 step | 514–532 s | 543–555 s |
| spill at the end | 86–89 GB | 99–101 GB |

At a 50% failure rate, five passes in a row would happen by chance 3% of the time. The deterministic
check, zero large block loads, held in all five.

**These are this Mac's settings, not the reporter's hardware.** The 48 GiB `DOTNET_GCHeapHardLimit`,
`DBSPNET_MEMORY_LIMIT_MIB=49152` and `DBSPNET_WORKERS=12` were sized for the 64 GiB M4 Mac mini. They went to the
reporter in issue #2 on 2026-11-11 as "the settings my local runs use", and the reporter's SF25 compose file
copied them verbatim into a container with `cpus: 32` and `mem_limit: 120g`. The original SF1 report set no
heap limit and ran serially. "Mirroring the reporter's run" here therefore mirrors our own advice. The
failure rates (3 of 6 old, 0 of 5 new) were measured at a heap pinned at 48 GiB on 64 GiB of RAM. The fix
removes the failure at any limit, but how often the old build failed with a ~90 GiB heap (the .NET default
for a 120 GiB container) is unmeasured. Their last reported failure was a different one (`PartitionedRankOp`
on b580b7f). Neither a heap above 48 GiB nor more than 12 workers has been tested at SF25.

**The batch totals are not comparable.** The old passes ran on 86d0ce1, before §5.58. There the first `/wait`
read at the end of batch 1 also did the distinct row-count upkeep, ~120 s after the drain. The new runs'
`duration_s` (2,718–2,767 s) therefore matches the old ones' (2,711–2,767) only by that coincidence. The drain
is the fair figure, and it is 3–5% slower.

Two things confound that +3–5%. The new runs had the LOH-profile EventListener (Verbose GC events) on and the
old ones didn't, and the binaries differ (86d0ce1 vs 81d352f). §5.59.8 separates them: the cap itself costs
nothing measurable.

#### 5.59.8 Measured: paired A/B (2026-11-14)

xt25abo1/abn1/abo2/abn2, interleaved, same binary (bin-spancap, 81d352f), reporter env, **segments GC**
(so the old-cap arm doesn't hit the regions OOM), no LOH profile or GC timeline. Only
`DBSPNET_RUN_SPAN_BLOCK_BYTES` differs: o = 16,777,216 (the old default), n = unset (80,000).

| run | cap | drain | tick 18 (GC pause) | ticks 0–17 | spill |
|---|---|---|---|---|---|
| abo1 | 16 MiB | 2,625 s | 1,775 s (474) | 525 s | 99 GB |
| abn1 | 80,000 | 2,591 s | 1,790 s (461) | 509 s | 99 GB |
| abo2 | 16 MiB | 2,566 s | 1,765 s (460) | 511 s | 99 GB |
| abn2 | 80,000 | 2,568 s | 1,761 s (435) | 516 s | 99 GB |

All four completed, and all four match xt25tws on the 96 views' `model_rows`. The arms overlap. Mean drain is
2,596 s for the old cap and 2,580 s for the new, within noise, and spill is the same. So §5.59.7's +3–5%
drain and +12% spill are **not the cap**. They come from the profiling instrument and from what changed
between 86d0ce1 and 81d352f. The explanation offered there, that more, smaller blocks cost mutator time and
per-block headers cost spill, is falsified. Option C stands at no measured cost.

