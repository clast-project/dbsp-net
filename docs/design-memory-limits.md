# Memory limits: survey and proposed decisions

Phase 3 of [design-robustness.md](design-robustness.md), "Memory limits". The bar: under a hard
container memory limit, the engine either stays inside the budget by spilling, or fails cleanly
with a "memory budget exceeded" error that names the largest operators. It must never be
OOM-killed mid-checkpoint. Validate at TPC-DI SF100 and on the extended TPC-DS cases of issue #2.

Status: **decided, except D9** ("Decision", below: D1, D3, D7 on 2026-12-17; D2's residual window
accepted and D4, D5, D8 confirmed on 2026-12-18). **PR 1 built (2026-12-18): D1, D3, D4** (§6). **PR 2
built (2026-12-18): D2, D5 and the output-write budget error** (§6.4). **PR 3 built (2026-12-19): D8's tests**
(§6.5): a real out-of-memory in a step, a checkpoint and a restore under a heap limit, the Linux cgroup gate and
the deliberate-kill recovery test in PR CI, and the mutants. **D2's window, issue #71 (§7):** decided 2026-12-21;
engineered-wood 0.5.0 (PR #111, merged 2026-12-22) and a view's first write from its blocks streamed one batch at
a time, managed, with `NativeFor` and its knobs deleted after the A/B (PR 2, 2026-12-22, §7.4). Survey taken 2026-12-17 on `main` @ `1610d4a`; Feldera read at
`origin/main` @ `78afc9077`. §1 describes the code before the build, with corrections the build made
marked as such.

The survey is read from the code, with the runs already recorded in
[design-bounded-memory.md](design-bounded-memory.md) (xt runs, §3c–§5.59) as the run evidence. No
new runs were made for it. The probes this needs (a cgroup on a CI runner, an OOM in a checkpoint)
are part of the build, below.

Every heap or limit figure below was measured on, or is advice sized for, **the 64 GiB M4 Mac
mini**. None of it is advice for another machine.

## 1. What we have

### 1.1 Bounded-memory mode

- **A pressure monitor** (`MemoryPressure.cs`, §5.28). Its measure is the GC heap still in use
  after the most recent collection (`HeapSizeBytes - FragmentedBytes`). The limit is
  `DBSPNET_MEMORY_LIMIT_MIB`, or else the GC's `TotalAvailableMemoryBytes`. That is the heap hard
  limit when one is set. In a container with no explicit limit, .NET sets the hard limit itself,
  to 75% of the cgroup's. Otherwise it is physical memory. The level is recomputed once per GC by a
  sentinel finalizer. The levels (85/90/95%) and their hysteresis are Feldera's. It is on by default.
- **What pressure changes** (§5.28 table). At Moderate, every run goes to a file. At High, every
  insert freezes, each circuit pushes its managed levels once per epoch at an operator boundary
  (`PressureRelief.AtBoundary`), workers waiting at a barrier do the same between 100 ms slices
  (`WaitRelieving`), and window caches drop. At Critical, in-step delta chunks freeze at 65,536
  rows.
- **What pressure never does:** fail, refuse input, throttle, or report. There is no "budget
  exceeded" anywhere. Past the limit, what happens is whatever the runtime does (§1.3).
- **Spilling is off by default.** It needs `DBSPNET_SPILL=on`, a `DBSPNET_BLOCK_CACHE_MIB` (default
  0, which means no cache, so blocks stay resident) and, for a batch too big to hold,
  `DBSPNET_STEP_SPILL_ROWS` (default off). Without them, pressure can freeze managed levels into
  blocks, but nothing leaves memory. **Out of the box, the engine does not stay within budget by
  spilling.** Whether to turn spilling on by default (§5.4 Q2) is still open. Every validating
  extended TPC-DS run set all three settings by hand (memory note of 2026-11-10).

### 1.2 What stays unbounded with spilling on

| allocation | bounded by | evidence |
|---|---|---|
| **Allocation rate under a hard limit** | nothing | The biggest one. xt82 (§5.29) ran out of memory with 26.6 GB live under a 48 GiB cap, with nothing managed left. The heap swung between 38 and 69 GB between collections. In §5.58.1, an OOM came right after a compacting gen 2, with 28–29 GiB in use and 48.9 GiB committed (likely the regions GC's large-object commit). **A managed OOM does not mean live ≥ limit**, so no live-bytes threshold predicts it. |
| In-step deltas | partly. `STEP_SPILL_ROWS` freezes `SpillingRows`/`SpillingGroups` chunks; rank (D5) and TOP-K slice | Not every operator's output is block-backed: xt82 died in ApplyOps emitting ~2M-row managed outputs over and over. Giant-group block loads are up to 16 MiB each (§5.38). |
| Exchanges | partly. §5.41 split runs spill | Gather and shard builders are managed and exact-sized; each worker holds its tick's share in flight. |
| Ingest | not by memory | A source version is one tick. Its Arrow batches are decoded before the push. |
| Output | nothing: **whole-view-sized** on a view's first write, and on every truncate write *(since #71's PR 2 a first write from blocks holds one batch, §7; the row path's first write and truncate writes still hold the whole view)* | The 1M-row batch size does not bound it. `ViewArrow.TryBuild` builds every batch of the view, plus its entry list, before `ProgramRunner` hands them to the sink (`ApplyViewAsync`). Truncate mode builds the whole view each batch (`ToArrowView`). Later incremental writes are deltas. Under an **explicit** heap hard limit the buffers are native (§3i), so they are outside the GC limit but inside a container's: a whole view's worth of native memory. *(Since PR 2, inside a cgroup each build is native only if the view fits the free room with a margin, D2; §6.4.)* |
| Checkpoint | not by pressure | SF3 batch 1's checkpoint churns 8.3 GB (§3f). `ParallelSnapshot.WriteAsync` writes all W workers at once (one `Task.Run` each). `RunStreamWriter` compresses on a task. §5.30 fixed a save that held every spilled body until commit (~67 GB at tick 17). |
| Restore | `DBSPNET_RESTORE_PARALLEL` (clamp(cores/2, 1, 8) operators at once) | Not by pressure. A restore then replays the journal, re-running ticks. |
| WAL / journal | one batch | `_pendingTicks` holds the batch's `JournalTick`s until the append at its commit. |
| Server requests | small | There is no data plane over HTTP: `/deploy` and `/compile` take JSON specs (Kestrel caps bodies at 30 MB by default). Data enters only through connectors. |
| Caches | budgets | Block cache (`BLOCK_CACHE_MIB`), window write-back (1 GiB), read handles (512). |
| Native, outside the GC | nothing | Arrow native output (above, the only large one). Small ones: ZstdSharp's per-thread contexts (the port is managed code, but its `ZSTD_customMalloc` allocates with `NativeMemory`; §5.39's "almost nothing natively" is about volume) and thread stacks. The page cache from spill writes. The page cache counts toward a cgroup's `memory.current`, but the kernel can reclaim it. |

### 1.3 What happens at the limit today

Memory runs out in one of three ways:

- **(a) Managed OOM.** The GC cannot satisfy an allocation within the heap hard limit. That limit is
  explicit, or 75% of a container's limit by default. The allocating thread gets an
  `OutOfMemoryException`.
  - In a step, `RootCircuit` and the parallel worker loop catch it like any exception. The circuit
    and the runner are poisoned, and the server answers 409 until `POST /recover`. So it already
    routes into fail-stop.
  - The message is opaque: a stack. The one exception is a block load, which rethrows as
    `InsufficientMemoryException` with the block's size and the heap figures (§5.37/§5.38). Nothing
    names an operator. A parallel step's `AggregateException` holds the OOM of whichever workers
    hit it. *(Since PR 1: a `DbspMemoryBudgetException` with the D4 report, one per step at any W;
    §6.)*
  - Recovery recompiles and replays, so it will usually fail the same way.
  - An OOM inside a static constructor leaves that type broken for the life of the process, so
    in-process recovery after a real OOM is not fully trustworthy. The monitor's sentinel finalizer
    catches everything.
- **(b) Kernel OOM kill.** RSS (heap plus native plus unreclaimable page cache) passes the cgroup's
  `memory.max`. The process gets SIGKILL, exits 137, and leaves no message.
  - With .NET's default 75% heap limit this needs native memory beyond the other 25%.
  - It also happens when a host sets the heap limit close to the container's limit.
  - Issue #2's reporter copied our 48 GiB setting into a 120 GiB container, which is safe from
    (b). The reverse, a 48 GiB heap in a 50 GiB container, is not.
- **(c) No limit at all** (macOS, or no container). The heap grows until the OS swaps or kills the
  process.

**During a checkpoint:**

- **A kill (b) is safe on disk.** The commit protocol (persistence.md, "Commit protocol") writes
  under a fresh prefix, fsyncs it, writes the manifest, and commits by renaming `current.txt`.
  - *The argument:* the on-disk state changes only at file mutations, so a kill anywhere leaves one
    of the states that a kill just before some mutation leaves.
  - *The evidence is narrower:*
    - The simulated tests (`CrashSafeCheckpointTests`, `ParallelCrashSafeCheckpointTests`) crash
      before every mutation a checkpoint performs.
    - The real-process SIGKILL loops (`CrashLoopTests`) sample six seeded mutation points per loop,
      plus timed kills in the nightly.
    - Neither enumerates partial writes within a mutation, or every interleaving of a parallel
      checkpoint's concurrent writers. The protocol is designed for those (temp-then-rename,
      fsync before the pointer); the tests do not prove it for every one.
  - **The gap is liveness, not corruption.** Suppose the checkpoint (or the restore and replay
    before it) is what crosses the limit. Then every restart restores, replays, checkpoints and is
    killed again. That is a silent crash loop, and nothing tells the operator why. *(Since PR 2 each
    restart logs and counts the checkpoint or restore the last process ended in, cause unknown: D5,
    §6.4.)*
  - No test runs under a real memory cap.
- **A managed OOM (a) thrown mid-checkpoint does not poison.** `CheckpointAsync` has no catch, and
  the next commit retries, as Feldera does ("checkpoint failures are not fatal"). That retry rule
  is tested for `IOException` at file-mutation points (ENOSPC) only. *(Since PR 1 it poisons, per
  D3; an `IOException` still retries. §6 records what a poisoned checkpoint leaves.)*
  - A checkpoint also mutates in-memory state: it freezes managed levels, flushes window write-back
    into records, binds spilled bodies to the checkpoint's copies at commit, and pins runs. An OOM
    can strike between any two allocations, not only at I/O. Whether each of those mutations is
    atomic under an arbitrary throw is **unverified**.
- **During a restore,** a managed OOM poisons the runner (a restore that fails part-way already
  does), and `RecoverAsync` retries it. It did not poison the circuit itself; since PR 1 it does. A
  kill during restore loops like a kill during a checkpoint.

### 1.4 Getting into fail-stop, and naming operators

- **The route exists.** Any exception from a step poisons, so a new exception type thrown at an
  operator boundary goes through fail-stop unchanged, as `DbspHangException` did.
  - Detection cannot throw from the monitor, which runs on the finalizer thread. It would set a
    flag that the step threads read at operator boundaries (`PressureRelief.AtBoundary`) and in
    barrier wait slices (`WaitRelieving`), the two places pressure already acts.
- **What we can name today:**
  - **`WorkerProgress`** (hang detection): each worker's operator in flight (kind and view). Free.
  - **`CollectStats` / `OperatorStat`**: retained **rows** per stateful operator, not bytes. ~~Cheap
    to read.~~ **Corrected by the build:** not for every operator. A blocked trace's `GroupCount`
    materializes the trace, a blocked Z-set trace counts its rows by streaming every block, and a
    spine trace merges its batches to count. None can run at an OOM. The D4 estimate therefore reads
    counts the state already keeps (each run's entries, each block's byte length, a spine's batch
    sizes) and never `RetainedRows`.
  - **The per-operator profiler** (`DBSPNET_PROFILE`): wall time and bytes allocated per operator.
    Only when profiling is on.
  - **`CollectStateFootprint`** (`DBSPNET_STATE_ATTRIBUTION`): bytes by operator, view and role. It
    walks the object graph after forced full GCs, so it costs seconds and memory, and **cannot run
    at an OOM**.
  - **Blocks** know their byte lengths (`ResidentBytes` on block-backed deltas, `FlushedBytes`, the
    cache's accounting), and traces know their managed entry counts. Nothing rolls these up per
    operator yet. *(Since PR 1: `IIntrospectable.Memory`, §6.)*

### 1.5 Testing without Docker

| cap | GitHub Linux runners | GitHub macOS runners | models |
|---|---|---|---|
| **cgroup v2 `memory.max`**, via `sudo systemd-run --scope -p MemoryMax=… -p MemorySwapMax=0 -- dotnet …` | expected to work: hosted runners run systemd with passwordless sudo, and the crash loops already use `sudo -n` for the tmpfs. **Verified on both arches (Probe, below).** | none (no cgroups) | **(b), faithfully**: a container limit is a cgroup. .NET reads it too, so (a) appears at 75% unless the heap limit is set higher. |
| `DOTNET_GCHeapHardLimit` on a child process | yes | yes | **(a) only**. Native memory is outside it, and the process is never killed. |
| `ulimit -v` (RLIMIT_AS) | enforced, but .NET reserves a large address range (regions) at startup, so it fails at start or needs `GCRegionRange`. A failed mmap surfaces as a managed OOM. | not enforced | neither. Unfaithful; don't use. |
| A parent RSS watchdog that SIGKILLs the child over a cap (the crash harness already has `KilledByParent`) | yes | yes | (b) approximately, with sampling lag |

A crash-loop-style child (`dotnet DbspNet.Tests.dll crash-child <spec>`) under a cgroup scope is
the faithful test. The runner memory (16 GiB on public Linux runners) leaves room for a scope of a
few hundred MiB to a few GiB.

#### Probe (2026-12-17)

**The cgroup cap works on both hosted Linux runners.** Run of record:
<https://github.com/clast-project/dbsp-net/actions/runs/50217008127>; the first run,
<https://github.com/clast-project/dbsp-net/actions/runs/50215464861>, agreed but read the unwrapped
`--user` kill count from the wrong slice (PR #73 review), so it showed kills only by exit status and
the kernel log (PR #73,
`.github/workflows/cgroup-probe.yml`, `scripts/ci/cgroup-probe/`; retired in PR 3, whose gate re-checks the same
facts on every run, §6.5). Every case below came out as
expected, on every launcher tried, on both arches.

The child is a trivial console app, not the engine. Cap `MemoryMax=512M`, `MemorySwapMax=0`, and
the heap limit in case 5 (1 GiB) are **probe-sized**, chosen to fail fast on a 16 GiB runner. They
are not advice.

| | `ubuntu-latest` (x64) | `ubuntu-24.04-arm` (arm64) |
|---|---|---|
| image | ubuntu-26.04 (20261207.648) | ubuntu-24.04-arm (20261207.648) |
| systemd | 259 (259.9-0ubuntu0.1) | 255 (255.4-1ubuntu8.19) |
| `stat -fc %T /sys/fs/cgroup` | `cgroup2fs` | `cgroup2fs` |
| swap | **on**: 3 GiB `/swapfile`; the scope's `memory.swap.max` read 0 | same |
| memory controller in `system.slice` | yes | yes |
| .NET | runtime 10.0.16, workstation GC | same |
| launchers that work | `sudo systemd-run --scope`; with `--uid/--gid` (child runs as `runner`); with `-p OOMPolicy=continue`; `systemd-run --user --scope` (the runner has a user manager, no linger needed) | same, all four |

Per case, the same on both arches and on all four launchers:

| case | expected | result |
|---|---|---|
| 2. `info`: what the child sees | available ≈ 75% of the cap | `TotalAvailableMemoryBytes` = 384 MiB (exactly 75% of 512 MiB), no `GCHeapHardLimit` set. `/proc/self/cgroup` names the scope, and its `memory.max` reads 536870912. |
| 3. managed arrays past the cap, default heap limit | `OutOfMemoryException`, exit 3 | `OutOfMemoryException` after 376 MiB held, exit 3. Scope `memory.peak` 385 MiB, `oom_kill 0`. |
| 4. native (`NativeMemory.Alloc`, every page touched) | SIGKILL, 137, `oom_kill` | exit 137 and one `oom_kill`: in the scope's `memory.events` when wrapped (with `oom 1`, `memory.peak` = 512 MiB), as a +1 in the parent slice's otherwise. Kernel log: `CONSTRAINT_MEMCG`, `oom_memcg=<the scope>`. |
| 5. managed, `DOTNET_GCHeapHardLimit=0x40000000` (above the cap; D2's misconfiguration) | SIGKILL, not an exception | available = 1024 MiB; exit 137, one `oom_kill` (counted as in case 4), no exception printed. |

What D8 can take from it:

- **The gate can be built on `systemd-run --scope`** on both arches. Use
  `sudo -n systemd-run --scope --uid=$(id -u) --gid=$(id -g) -p MemoryMax=… -p MemorySwapMax=0 --`,
  so the child runs as the runner user, as the crash loops' children do. `MemorySwapMax=0` matters:
  both images have swap on.
- **A kill is visible two ways.** The scope's exit status is 137 when `systemd-run` execs the child
  directly. The `oom_kill` count needs care, because the scope is gone once the child dies. Either
  read the parent slice's `memory.events` before and after (it is hierarchical: `system.slice`, or
  `app.slice` under `user@<uid>.service` for `--user`), or read the scope's own from a shell inside
  it that outlives the child, with `-p OOMPolicy=continue` so systemd doesn't stop the scope on the
  kill (the probe's `wrap.sh`; since PR 3, `CrashHarness`'s scope wrapper). The slice delta counts any concurrent kill in the slice,
  so the in-scope read is the exact one. The gate's "never a SIGKILL" should check both the exit
  status and a count.
- **The 25% headroom held only for a trivial process.** Case 3 peaked at 385 of 512 MiB. The
  engine's native share (thread stacks, Arrow buffers, page cache) is larger, and whether it fits is
  what the gate measures.
- **The two images differ** (26.04 with systemd 259 on x64, 24.04 with 255 on arm64), so
  `ubuntu-latest` has moved ahead of the arm label. Nothing here depended on it.

### 1.6 What SF100 and issue #2 need that this machine can't give

- **A container memory limit.** I don't invoke Docker, and macOS has no cgroups. So no local run
  shows (b), the kernel kill, at any scale. Native runs here show (a) under `GCHeapHardLimit` only.
- **TPC-DI SF100 data.** Datagen is three Docker stages (DIGen plus the batch-loader `init`). You'd
  run them; the commands go in the validation plan once the cases are decided.
- **Scale (an estimate: linear scaling from SF3 on this Mac, not measured).** SF3 batch 1 holds about
  5.3 GiB of state and allocates about 49 GiB (Shared-arrangements Phase 0, 11-27). At ~33× that is
  ~175 GiB of state, so SF100 batch 1 cannot fit in 64 GiB without spilling, which is the point of the
  test. Disk is the question: 379 GiB free, against source data, spilled runs, and two retained
  checkpoints. I'd expect it to be tight. Batch 1 would take hours.
- **No Feldera reference at SF100.** Per ivm-bench notes, Feldera wedged at SF=100, so there is no
  comparison point.
- **Issue #2's cases run here.** SF1 and SF25 run natively from `~/xtpcds` (162 GB). SF25 batch 1 ran
  ~70 min under a 48 GiB heap. Those settings were ours, sized for this Mac, not the reporter's.

## 2. What Feldera does

Paths are under `../feldera/` at `78afc9077`.

- **A soft budget, RSS-based.** `max_rss_mb`, or else `resources.memory_mb_max` (the Kubernetes pod
  limit) (`crates/feldera-types/src/config.rs:1224-1226`). With neither, the pipeline uses the host's
  memory or the cgroup's, whichever is smaller (`crates/adapters/src/server.rs:1150-1158`, via the
  `sysinfo` crate) and logs a warning. DataFusion gets 5% off the top. A 1 s thread samples RSS
  (`crates/dbsp/src/circuit/runtime.rs:738-803`). The levels are ours (85/90/95, with hysteresis).
- **Spilling needs storage, which is on by default** (`config.rs:1184`). At Low, merge outputs of
  10 MiB or more spill. At Moderate, all merges spill, plus inserts of 10 MiB or more. At High,
  every insert spills, and the merger relieves pressure. At Critical, a step's transient batches
  spill too (`runtime.rs:1156-1242`). Backpressure counts loose batches (128), not bytes. The buffer
  cache is 512 MiB per worker by default.
- **Not bounded, by its own docs** (`docs.feldera.com/docs/operations/memory.md:147-149`): input and
  output buffers (counted in records), Bloom filters, in-step batches below Critical, connector
  memory. There is no limit on exchange, checkpoint or restore memory.
- **At the limit: nothing but the kernel.**
  - No memory error text: the only one is a config check, `DatafusionMemoryExceedsBudget`.
  - No input pause, and no allocation-error hook. Rust's default on a failed allocation is to abort
    the process.
  - Pressure is only reported, as `memory_pressure` and `memory_pressure_epoch` in the stats.
  - Per-operator `USED_MEMORY_BYTES`/`ALLOCATED_MEMORY_BYTES` exist, but only in profiles
    (`/dump_profile`, `/heap_profile` for jemalloc), never in an error.
- **A kill mid-checkpoint is safe.**
  - Each file is written as `.mut`, fsynced and renamed.
  - The commit order is: the `CHECKPOINT` marker, `dependencies.json`, a directory fsync, then the
    `checkpoints.feldera` list (`crates/dbsp/src/circuit/checkpointer.rs:348-428`), then
    `state.json`.
  - At startup, `gc_startup` deletes whatever the catalog doesn't name, and the pipeline replays the
    journal.
- **No OOM detection.** The open-source manager reports "Pipeline process exited prematurely with
  {status}", with no check for exit 137 or OOMKilled, and does not restart. Its docs' "likely caused
  by an Out-Of-Memory crash" message is not in the open-source code.

**So Feldera does not meet our bar either.** It spills under pressure, as we do with spilling on.
At the limit it is killed, with no message and no operator named. Our managed runtime gives us
something it lacks: an OOM is an exception we can catch, attribute, and route into fail-stop.

## 3. Proposed decisions

**D1. What "budget exceeded" is: a caught managed OOM, not a threshold.** In a step, a checkpoint or a
restore, any `OutOfMemoryException` (or our `InsufficientMemoryException`) is rethrown as
`DbspMemoryBudgetException`, with the report of D4 in its message and the original inside. It poisons
as any step fault does. We'd add **no soft trip on live bytes**, because:
- §5.29 and §5.58.1 failed at about half the cap live, so a live-bytes trip would not have fired;
- xt82 reached Critical four times and kept going, so a trip at Critical would kill runs that
  survive;
- Feldera has none.

*Alternative:* a trip when used ≥ 100% of `DBSPNET_MEMORY_LIMIT_MIB` after a full blocking GC, for
hosts that set that setting below the heap limit. It would be opt-in. I'd leave it out.

**D2. Keep the kernel kill (b) away by keeping the managed limit under the container.**
- **Docs:** leave the heap limit to .NET's 75% default in a container; never set `GCHeapHardLimit`
  or `DBSPNET_MEMORY_LIMIT_MIB` near the container's limit.
- **A startup check:** read the cgroup's `memory.max` on Linux, and **warn** (not fail) if an explicit
  heap hard limit is above 85% of it. *Differs from Feldera* (no such check). This is issue #2's exact
  failure mode the other way round, and it costs one file read. *(Built: two, since finding the
  process's cgroup reads `/proc/self/cgroup` first; §6.4.)*
- **Native output inside a cgroup.** A first or truncate write puts a whole view's Arrow buffers in
  native memory under an explicit limit (§1.2), so no fixed headroom covers it. The static gap
  between `memory.max` and the heap limit is not free memory: the cgroup's usage already includes
  the heap's commit, other native allocations, thread stacks and page cache. The proposal, in a
  cgroup:
  - **decide at write time, from current usage.** Before each native view build, read
    `memory.current` and `memory.stat`, and take the free room as `memory.max` minus the working set
    (`memory.current` minus `inactive_file`, the page cache the kernel reclaims first; kubelet's
    measure);
  - **write native only with a margin.** The view's estimated size (its D4 estimate, resident plus spilled,
    D4) times 1.25, plus 256 MiB, must fit in that free room. Otherwise build it managed. Managed
    output that does not fit is a managed OOM, which fails cleanly (D1), instead of a kill;
  - **what the margin is for.** The check is racy: other workers and the heap's commit can grow
    while the view builds. The margin covers that and the estimate's error. It narrows the window
    for a kill; it does not close it. The two numbers are knobs, and only a measurement can set
    them.
  - **The fix that closes the window** is to stop building a whole view before writing it: stream
    the batches to the sink, so native output is one batch (≤ 1M rows) at a time. The block sink's
    `ApplyViewAsync` takes every batch and the entry list at once (it builds the position index from
    them), so this changes the sink contract. Proposed as a follow-on, not part of this item: #71.

  Outside a cgroup, as today (§3i).

**D3. A managed OOM during a checkpoint poisons.** An `IOException` stays retryable. *Differs from
Feldera* ("checkpoint failures are not fatal") and from our own ENOSPC rule, because a checkpoint
mutates in-memory state at points an OOM can reach and we haven't shown those mutations atomic
(§1.3).

*Alternative:* audit each mutation (freeze, window flush, body binding, pins) and keep the OOM
retryable, proven by an OOM injected at each. That is more work for a rare case. I'd poison.

**D4. The report names operators from cheap data, and must survive its own allocation.** It lists:
- each worker's operator in flight (kind, view, tick). This is **captured when the worker catches
  the fault**, not read afterwards: at W>1, `ParallelCircuit.WorkerLoop` calls `progress.End()` after
  the done barrier, which resets the operator to -1. A serial step records its position in its own
  catch the same way;
- the top 5 operators by **resident bytes**, from a new cheap estimate on `IIntrospectable`: resident
  block bytes plus managed entries × a per-trace average, with spilled bytes listed separately;
- the heap figures at the failure;
- the pressure history: peak used, level changes, and pushes done.

The same estimate goes into `OperatorStat` and `/stats` (Feldera's `USED_MEMORY_BYTES`). The report
never uses the heap walker.

**There may be no headroom after the unwind.** `RootCircuit.StepOperatorsCore` releases a consumed
stream only after its reader steps, so a failed step leaves its deltas rooted through
`Stream<T>.Current` until the circuit is disposed. The report therefore:
- first drops the failed step's stream values (the circuit is poisoned, so nothing reads them
  again), which frees the deltas;
- builds from fixed-size data: positions captured into preallocated slots, and the top-N kept in
  arrays sized at compile time;
- falls back if formatting still throws an OOM. The fallback is a preformatted message with
  operator indices and the captured numbers, and allocates nothing further. The exception keeps the
  original OOM inside either way.

**D5. A kill mid-checkpoint: no protocol change, but make it visible.**
- **A marker:** write `checkpoint-in-progress` (tick, time, pid) before a checkpoint, and remove it
  when the checkpoint ends, **in a `finally`**, whether it committed or failed in process (an
  `IOException` retried, or an OOM that poisons). A leftover marker then means only that a process
  ended during a checkpoint.
- **What it reports: an incomplete operation, cause unknown.** A restore that finds a leftover
  marker logs "the process (pid P) ended during the checkpoint of tick T; cause unknown". An OOM
  kill is one possible cause; so are a SIGKILL from an operator, a crash, or a power loss. The count
  goes in `/stats`. The marker does not claim a kill without independent evidence (none is
  available in process; a host can match the pid against its container's exit status).
- **A restore marker** the same way. A failed restore retried in process rewrites it.
- These are file mutations, so the crash loops cover them.
- No automatic back-off, as Feldera. *Differs from Feldera* only in diagnosis, which it lacks.

**D6. Recovery after a budget error: allowed, not automatic.** `POST /recover` and `RecoverAsync`
work as for any fault. The 409 body says the same settings will likely fail again, and that a
process restart is the safe recovery after a real OOM (§1.3). No new setting.

**D7. Default-on spilling stays out of this item.** The bar's "stays within budget by spilling"
holds only with spilling on, which is still §5.4 Q2 and costs TPC-DI the canonical freeze (§5.42).
This item makes the failure clean under any setting. The gate and the validation runs use
bounded-memory mode. Turning it on by default needs its own A/B and its own decision.

**D8. Tests.**
- **Managed (a), every OS in CI:** crash-child processes under `GCHeapHardLimit`, sized to fail:
  - in a step (serial and W=2), a checkpoint, and a restore;
  - each one is held to "a `DbspMemoryBudgetException` naming an operator, then poisoned, then
    recovered under a larger limit to the oracle".
- **Kernel kill (b), Linux CI only:**
  - first, a probe job confirming `systemd-run --scope -p MemoryMax` works on `ubuntu-latest` and
    `ubuntu-24.04-arm` (done 2026-12-17: it does; §1.5, "Probe");
  - **the gate:** a child in a cgroup with the heap limit left at .NET's default (75% of the cgroup)
    and a workload too big for it. It must end in completion or a `DbspMemoryBudgetException`,
    **never a SIGKILL**: a kill fails the test;
  - **a recovery test, separately:** a child whose heap limit is set above the cgroup (D2's
    misconfiguration, deliberately), so that the kernel kills it mid-checkpoint. It is held to the
    recovery contract, and the D5 marker must be reported on restart. This shows a kill does no
    damage; it does not meet the bar, which forbids the kill.
- **Not used:** `ulimit -v`, which is unfaithful; and on macOS, a parent RSS watchdog. The simulated
  tests already crash before every checkpoint mutation (§1.3); the cgroup loop adds the memory
  trigger.
- **Unit tests:** the OOM mapping at each site, the report's content, the marker life cycle, and the
  startup check.
- **Mutants:** in `tests/mutants/memory.toml`.

**D9. Validation (who runs what).**
- **Issue #2 SF1, natively on this Mac** (bounded-memory mode, sized for 64 GiB):
  - at a heap limit that fits, it completes;
  - at one that cannot, it ends in a `DbspMemoryBudgetException` naming operators, never a hang or a
    wrong answer.
- **SF25** at one limit that fits.
- **In a Linux container, run by you:**
  - TPC-DI SF100 batch 1 under a hard limit, in bounded-memory mode;
  - SF100 at a limit set low enough to fail. **Passing means a clean `DbspMemoryBudgetException`.**
    A kill fails the validation, whatever the restart shows. The D5 marker then only diagnoses it;
  - issue #2 SF1 under a container limit.
- I'd hand you the Docker commands (datagen plus the runs), with every limit labelled as sized for
  this Mac's 64 GiB or derived from the container's own limit.
- **SF100 local is optional** (§1.6, mostly disk). It would show (a) only.

## 4. Decision

Curt, 2026-12-17:

- **D1: yes.** A caught managed OOM is the budget error, with no soft trip on live bytes.
- **D3: yes, for now.** A managed OOM in a checkpoint poisons the circuit. This may be
  reconsidered, in which case the alternative in D3 applies: audit each in-memory mutation and keep
  the OOM retryable.
- **D7: yes.** Default-on spilling stays out of this item.
- **D9: open.** Whether SF100 datagen and the container runs can be done, and the disk budget, are
  to be revisited. The build can proceed without it. Validation then rests on issue #2's cases run
  natively, and on the Linux CI cgroup loop.
- D6 was not questioned and stands as proposed. D2, D4, D5 and D8 were not questioned either, but
  were revised after review (§5). Confirm them when the build starts.

Curt, 2026-12-18:

- **D2: the residual kernel-kill window is accepted** until the output-streaming follow-on (#71)
  lands. The write-time margin narrows the window; it does not close it.
- **D4, D5 and D8: confirmed as written.**
- Every decision but D9 is now settled. D9 stays open, and the build does not wait for it.

## 5. Review (PR #70, 2026-12-17)

Copilot's comments (seven in round 1, one in round 2), each checked against the code:

- **Output is whole-view-sized (accepted).** `ViewArrow.TryBuild` builds every batch before the sink
  sees any, and truncate rebuilds the whole view. §1.2 corrected. D2 gained the native-output rule.
- **ZstdSharp is not native (rejected in part).** The port is managed code, but its allocator
  (`ZSTD_customMalloc`) uses `NativeMemory`, so its contexts are native. They are small, which is
  what §5.39 meant. §1.2 now says that.
- **Crash-loop coverage was overstated (accepted).** The SIGKILL loops sample six points per loop;
  only the simulated tests visit every mutation. §1.3 and D8 now separate the argument from the
  evidence.
- **The report may have no headroom (accepted).** Consumed streams are released only after a
  successful operator step, so a failed step keeps its deltas. D4 now drops them first, builds from
  fixed-size data, and has an allocation-free fallback.
- **Worker positions are reset before the report (accepted).** `progress.End()` runs after the done
  barrier. D4 now captures each position in the worker's catch.
- **A marker does not prove a kill (accepted).** D5's marker is removed in a `finally` on in-process
  failure, and a leftover one reports an incomplete operation, cause unknown.
- **Native headroom from the static gap (round 2, accepted).** `memory.current` already holds the
  heap, other native memory and page cache, so the gap between `memory.max` and the heap limit is
  not free. D2 now decides at write time from the working set, with a margin, and names streaming
  output to the sink as the follow-on that removes the whole-view build.
- **A kill must not pass the gate (accepted).** D8 and D9 now fail on any kill under default
  settings. The deliberate-kill test is a recovery test, not acceptance.

## 6. Build

The build is three PRs: **PR 1**, D1, D3 and D4 (built 2026-12-18); **PR 2**, D2 and D5 (built 2026-12-18);
**PR 3**, D8's crash-child matrix, the Linux cgroup gate and the mutants (built 2026-12-19).

### 6.1 PR 1: the budget error, poison, the report

**Where an OOM becomes `DbspMemoryBudgetException`** (`OutOfMemoryException`, and
`InsufficientMemoryException`, which derives from it):

| site | phase | how it poisons |
|---|---|---|
| `RootCircuit.Step` (a serial circuit) | Step | its catch sets the fault, as for any step fault |
| `ParallelCircuit.Step` and `RunDataParallel`, W=1 (inline) | Step / DataParallelJob | the same catch |
| `ParallelCircuit` W>1: `WorkerLoop`'s catch records each worker's position; `ThrowOnFailures` maps | Step / DataParallelJob | one budget error for the step (not an `AggregateException`), unless a hang is the root |
| `Snapshot.WriteAsync`, `ParallelSnapshot.WriteAsync` (every checkpoint store goes through them) | Checkpoint | poisons the circuit (D3); `ProgramRunner.CheckpointAsync` poisons the runner |
| `Snapshot.ReadAsync`, `ParallelSnapshot.ReadAsync` | Restore | poisons the circuit; `RestoreAsync`/`RecoverAsync` poison the runner |
| `ProgramRunner`: a serial push (outside any step), input-less steps' accumulation, the runner's own checkpoint and restore work | Ingest / Step / Checkpoint / Restore | `PoisonWith`: an OOM the circuit did not map is mapped here |

A replica's own `Step` does not map: its `ParallelCircuit` does, over every worker. An `IOException`
in a checkpoint is not caught, and stays retryable (tested beside the OOM case).

Three rules hold at every site (added in review):

- **An OOM may be wrapped.** It counts when it is inside an `AggregateException` (a `Parallel.For`
  inside an operator) or is another exception's inner exception, as well as when it is thrown
  directly. A budget error, a poisoned refusal or a hang is never searched. `MemoryBudget.FindOutOfMemory`
  is the one test, and it allocates nothing.
- **A join of concurrent work checks every task.** An `await` of `Task.WhenAll` or
  `Parallel.ForEachAsync` rethrows only one task's exception. The tasks are inspected in the catch's
  body, not its filter: reading `Task.Exception` allocates, and an exception in a filter is swallowed. If a worker's save hit an `IOException`
  and another's an OOM, the OOM is what surfaces, so the checkpoint poisons rather than staying
  retryable.
- **A parallel step poisons before it allocates.** `ThrowOnFailures` sets the fault from the
  preallocated per-worker error slots first. Only then does it build the report or the
  `AggregateException`, so a step that cannot allocate either is still poisoned, with the original
  OOM.
- **A hang wins.** A hung step's failure also holds its other workers' faults, and one may be an OOM.
  `FindOutOfMemory` finds no OOM in a tree that holds a hang, and a parallel circuit that has hung
  builds no report. An abandoned worker may still be running in its replica, so the report must not
  read or release that replica's state.
- **The report is best effort.** Building it never throws: if anything fails, an OOM or any other
  exception, the caller poisons with the original OOM and rethrows it.

**The report** (D4). Each circuit allocates its slots when it is built: one position per worker, and
the top five operators in arrays of fixed size. At the failure:

1. each worker's position (operator, tick, whether it ran out of memory, failed otherwise, or was
   stopped by the abort) is captured in its own catch, before `progress.End()` resets it. A checkpoint
   or restore records which operator's save or load threw.
2. the heap figures are read: the last collection's `GCMemoryInfo`, the pressure monitor's limit
   (kept since PR 1 so it can be read without allocating), its last and peak use, level changes,
   pushes and the entries they froze.
3. every replica's forward stream values are dropped: the release plan's streams, or on a failed
   first tick its readers' streams except handles. That frees the failed step's deltas. With stream
   release off there is no plan, and they stay.
4. the top five operators are summed over the workers from `IIntrospectable.Memory` (below).
5. the message is formatted. If that runs out of memory, the fallback writes the phase, indices and
   numbers into a buffer allocated with the first circuit; only the returned string is allocated, and
   if even that fails, a constant. The original OOM is the inner exception either way.

If even the exception cannot be allocated, the original OOM is rethrown and poisons instead.

**The resident-bytes estimate.** `MemoryEstimate`: blocks in memory, plus managed entries times a
per-trace average, with spilled bytes apart. The per-trace average is the trace's own blocks' encoded
bytes per entry; a trace with no blocks uses 128 bytes per entry. That default is for ranking
operators, not a measurement, and encoded bytes understate managed objects, so the managed term is
low. A block reports its bytes in memory and, for a file block whose body is not loaded, its message
length as spilled: what loading it allocates, not its compressed length in the file (#90). A spine trace counts its staging memtable and its resident batches as managed
entries. A spilled spine batch keeps only its bloom filter and count in memory and does not record its
file's length, so it counts as spilled bytes: its entries times the default. `Entries` counts every
entry held, in memory or spilled, for every kind of trace. The estimate is O(runs + blocks) and allocates nothing (tested). It is in
`OperatorStat` (`ResidentBytes`, `SpilledBytes`, `View`), in `RootCircuit.CollectMemory` /
`ParallelCircuit.CollectMemory` / `ProgramRunner.OperatorMemory`, and in `/stats` as `memory`: the
top ten, between batches only (it reads state the step changes).

**D6's text** is in every budget error's message, and so in the 409 that refuses the next batch (it
embeds the fault's message): the same settings will likely fail again; raise the limit or turn on
spilling first; after a real OOM a process restart is the safe recovery.

### 6.2 What a poisoned checkpoint leaves (D3)

`CheckpointAsync` had no catch, so the question was which in-memory changes a checkpoint makes before
it fails. Poisoning makes their atomicity moot in process: the program is discarded, and recovery
compiles a fresh one and restores from disk. What outlives the program:

- **On disk:** the failed checkpoint's files are under a fresh prefix that no pointer names, so they
  are orphans the next commit prunes, exactly as after an `IOException`.
- **An OOM after the pointer moved** (the commit is on disk, but `CheckpointSession.Commit` has not
  rebound the spilled bodies, and the runner has not truncated its journal): recovery restores the
  committed snapshot, and the journal's older ticks are skipped (`ReadAfterAsync(tick)`). That is
  consistent.
- **Process-wide state:** the GC latency mode is restored by its scope. A pending cleanup task is keyed
  by the store and awaited by the next checkpoint. The discarded program's block-cache entries and
  spill leases are left as after any recovery; PR 1 does not change that, and did not examine it.

### 6.3 Not in PR 1

- **Output writes.** An OOM while building a view's output (`WriteOutputsAsync`) is not mapped in
  PR 1. It leaves state unchanged and retries, as before. **Decided (Curt, 2026-12-18), built in
  PR 2 with D2's write-time decision:** it becomes the budget error **without poisoning**, under its
  own phase (`OutputWrite`). Its report names the view being written and its estimated size, plus the
  largest operators. Its message says the engine's state is intact and the write is retried in place,
  that a retry under the same limit will likely fail again (a first or truncate write is
  whole-view-sized), and that the way forward is a larger limit, or streaming output once #71 lands.
  It does not send the operator to `/recover`. So a budget error poisons in a step, checkpoint or
  restore, and not in an output write; a caller tells them apart by `Phase`. *(Built in PR 2, with one
  exception the build found: a parallel program's output decode at W>1 is a data-parallel job, which
  poisons; §6.4.)*
  - *Why not poison:* the write changed no state, and recovery would not help. Recovery resets the
    outputs, so the next write is whole-view-sized again and fails the same way, after a restore and
    a replay.
  - *Why not leave it unmapped:* the bar asks for a clean error naming what is large, and D2 promises
    that an output which does not fit "fails cleanly (D1)".
- **A crash-child test under `GCHeapHardLimit`.** A real OOM is not reliably inside a step: the
  child's own pushes allocate too. PR 3's matrix decides how to place it. PR 1's tests inject the OOM
  at each site instead (`MemoryBudgetTests`). *(Built in PR 3: each phase's shape makes it the one big
  allocation, and the limit sits in the measured window; §6.5.)*

### 6.4 PR 2: D2, D5 and the output-write budget error

Built 2026-12-18. Decided at the build's start (Curt): where the startup warning surfaces, the knobs'
names, where the markers live, and that a W>1 output decode's out-of-memory poisons.

**D2, the startup check** (`CgroupMemory`, in `DbspNet.Core.Configuration`).

- The process's cgroup is the `0::` line of `/proc/self/cgroup`, resolved against the cgroup2 mount in
  `/proc/self/mountinfo` (its root stripped, its octal escapes decoded; review rounds 1 and 2). Only that cgroup is read, not its ancestors: a limit
  set only on a parent slice is not seen. cgroup v1 is not read. Linux only.
- An **explicit** limit is `GCHeapHardLimit` or `GCHeapHardLimitPercent` (as `DOTNET_`/`COMPlus_`
  variables or runtimeconfig, the same test `ViewArrow` used, now `CgroupMemory.HeapHardLimitSet`), whose
  value is the GC's `TotalAvailableMemoryBytes`. `DBSPNET_MEMORY_LIMIT_MIB` is checked too, against
  the same edge, but warned about in its own words: it is the memory-pressure threshold, and caps nothing
  (review round 2).
- Above 85% of a numeric `memory.max` it warns; at or below, with `max`, without a cgroup or without an
  explicit limit it says nothing. 85% is fixed, not a knob. Computed once per process.
- **Where it surfaces:** one `dbspnet: warning: …` line on stderr when the server starts, and `/stats`
  `memoryLimitWarning` (null when there is none). An embedding host reads `CgroupMemory.StartupWarning`.

**D2, the write-time decision** (`ViewArrow.NativeFor`, called by `ProgramRunner.WriteIncrementalAsync`
before each `ViewArrow.TryBuild`). *(Deleted by issue #71's PR 2, 2026-12-22, with its two knobs: a full write
from blocks streams one batch at a time into managed buffers, so there is no whole-view native build left to
size. §7.4.)*

- In order: a test override, then `DBSPNET_OUTPUT_NATIVE=on|off` (an explicit choice is not
  second-guessed), then managed without a heap hard limit (as before), then, inside a cgroup with a
  numeric `memory.max`, native only if estimate × factor + headroom ≤ `memory.max` − (`memory.current` −
  `inactive_file`); outside one, native (as before).
- The estimate is the view's bytes from the D4 estimate, resident **plus spilled** (`IntegrateOp.Memory`
  `.TotalBytes`, summed over a parallel program's shards: `RunnerOutput.ViewBytes`), never `RetainedRows`.
  `TryBuild` loads every spilled block, so a spilled view is no smaller to write. Counting only resident
  bytes, as first shipped, sized a fully spilled view at 0 and chose native with no room for it: the forced
  nightly lanes caught it (#89). A spilled block counts its message length, what loading it allocates; its
  compressed length in the file (zstd by default) would understate it several times over (#90). A loaded block
  adds its per-column offsets, so the same small test view's figure moved by up to ~6% with what the block
  cache held, well inside the 1.25 factor.
- The output-write budget error's view size is the same figure.
- **Knobs** (docs/settings.md): `DBSPNET_OUTPUT_NATIVE_FACTOR` (default 1.25, 1 to 100) and
  `DBSPNET_OUTPUT_NATIVE_HEADROOM_MIB` (default 256, **sized for the 64 GiB Mac**, not measured). Only a
  measurement in a container can set them (D9).
- Three file reads per decision (`memory.max`, `memory.current`, `memory.stat`), only for a first or
  truncate write from blocks under a heap limit in a cgroup. Unreadable files mean no decision (native, as
  before).
- Only the write from blocks is native, so it is the only one decided. The managed paths
  (`ToArrowChanges`, `ToArrowView`) are unchanged. *(Corrected 2026-12-19, §7: those paths are not managed.
  Apache.Arrow's builders copy their buffers into `MemoryAllocator.Default`, a native allocator, at `Build()`, so
  the row path's first write and every truncate write are whole-view native with or without a heap limit, and no
  cgroup check sees them.)*

**The output-write budget error** (§6.3; `ProgramRunner.WriteOutputsAsync`).

| what ran out of memory | becomes | poisons |
|---|---|---|
| anything in the loop over the outputs on the runner's thread: the Arrow build (blocks or rows), the sink's write, a changelog batch's | `DbspMemoryBudgetException`, `Phase` `OutputWrite`, `View`, `ViewBytes` | no |
| a budget error the circuit raised during the write: a parallel program's output decode is a data-parallel job (`DisjointOutputGather`), which maps and poisons as `DataParallelJob` | rethrown as is | **yes**, the runner too |

- *Why the second poisons:* a failed W>1 dispatch cancels the circuit's abort token, which is never
  reset, so the circuit cannot run again in any case. At W=1 the job runs inline and poisons the same
  way (PR 1).
- The report (`MemoryBudget.OutputExceeded`, the circuit's `OutputBudgetExceeded`) reads the heap
  figures, names the view and its estimate, and fills the top five from the preallocated slots. It does
  not drop stream values (the circuit is between steps and stays in use; a successful step has released
  its planned streams already, so dropping would change nothing) and lists no worker positions. As every
  report, it never throws; after a hang it is not built.
- The message ends with `OutputWriteAdvice` in place of D6's: the state is intact, the next batch
  retries the write in place, no commit or checkpoint runs until a write succeeds, a retry under the same
  limit will likely fail again (whole-view-sized writes), raise the limit, streaming output (#71) removes
  the whole-view build. It never names `/recover`. The fallback message carries the same advice.
- `_outputsBehind` stays set, as for any failed write: commits and checkpoints are refused until a
  write succeeds.
- **Callers that assumed "budget error ⇒ poisoned":** `CheckpointAsync`'s catch sees only checkpoint
  errors; `FindOutOfMemory` never searches a budget error of any phase; the server's 409 keys on
  `DbspPoisonedException`, so an output-write budget error is the failed `/wait`'s 500 with the report,
  and the next `/resume` runs (and retries the write); `PipelineRunner` maps no out-of-memory and has no
  output-write path of this kind. PR 1's tests assert phases they inject, so none needed changing.

**D5, the markers** (`OperationMarkers`, in `DbspNet.Persistence`; written by `SnapshotCheckpointStore`).

- `checkpoint-in-progress` and `restore-in-progress` at the store's root, beside `current.txt`. JSON:
  `Tick`, `Time` (UTC, ISO 8601), `Pid`. The restore marker's tick is the pointer's snapshot (-1 if it
  cannot be read; the restore then fails on its own).
- Written with the store's small-file write (temp-then-rename on a local store), **not fsynced**: a kill
  keeps it, a power loss may not, and it is diagnosis only.
- **Best effort, found by the crash loops:** a hard marker write made a restore from a read-only store
  fail (`CrashStorageTests.ReadOnlyStore_FailsTheCommit_AndRecovers`), so an `IOException` or
  `UnauthorizedAccessException` writing a marker is logged and the operation goes ahead unmarked. An
  out-of-memory there propagates and is mapped like any in the operation.
- Removal is in a `finally` and never throws (it could otherwise replace an out-of-memory, which must
  poison, or an `IOException`, which must stay retryable). A marker that cannot be removed stays, and is
  reported by the next restore.
- A restore, before it looks for the pointer, reads both markers; each one found is logged on stderr
  ("the process (pid P) ended during the checkpoint of tick T (started …); cause unknown"), counted
  (`SnapshotCheckpointStore.LeftoverMarkers`, `/stats` `leftoverMarkers` and `lastLeftoverMarker`, for
  the deployed store) and removed, so it is reported once. An unreadable marker is reported as such. It
  never claims an out-of-memory kill.
- `verify` notes a leftover marker (not a problem). Prune lists only snapshot directories, runs and the
  journal, so it never removes one.
- **Not marked:** the WAL recorder's snapshots (it calls `Snapshot.WriteAsync` directly) and a re-shard
  (`ReshardAsync`).
- **Crash loops:** the markers are store-root files, so they classify as `Checkpoint` mutations; the
  loops' counts come from a clean run, so their writes and deletes are in the sample space of every
  configuration. `CrashStorageTests.Kill_AtTheCheckpointMarker_RestartReportsIt` kills at the marker's
  write (nothing reported: the kill lands before it), at the next mutation and at its removal (both
  reported once).

**Tests** (`CgroupMemoryTests`, `MemoryBudgetTests`, `OutputFromBlocksTests`, `CrashLoopTests`): the 85%
edge and the no-cgroup cases from a fake directory; free room with and without `memory.stat`; the
native/managed choice exactly at the margin and a byte past it; a runner whose full writes choose from
the view's estimate (room for the headroom alone is managed); the output-write budget error, serial and
W=2, not poisoned, no "recover" in it, commit refused, the retry reaching the oracle; a circuit-raised
budget error during a write poisoning the runner; the markers present during a checkpoint and a restore
and gone after success, an `IOException` and an out-of-memory, serial and W=2; a leftover reported once
and counted, by the store and by the server's `/stats`. Every fix was mutated by hand and a test failed,
except one equivalent mutant: dropping stream values in the output-write report changes nothing, for the
reason above.

**Review round 1 (Copilot on #84).** Nine findings, all real; each fix below has a test that fails when the
fix is mutated, except where noted.

- *The guard came after the changelog setup.* `_outputsBehind` is now set before the changelog resume,
  the journal append and the queueing of pending changes, so a failure there blocks commits too
  (`FailStopTests.ChangelogSetup_Fails_BlocksTheCommit_UntilAWriteSucceeds`). An out-of-memory in that
  setup (no view named yet) propagates as itself, not as the budget error, and does not poison.
- *The queue could lose a change.* Queueing a changelog output's pending change reserves the queue slot
  and allocates the fresh builder before `Build` consumes the old one. No test can inject an out-of-memory
  between them.
- *The circuit's fault decides, not the exception type.* A circuit that faulted during the write (W>1
  decode) but could not build its report rethrows the raw out-of-memory. The runner now checks
  `CircuitFault` and poisons on it, not only on a budget error with a step phase
  (`OutputWrite_BudgetErrorTheCircuitRaised_PoisonsTheRunner(raw: true)`).
- *An out-of-memory before the sink was called lost the delta.* Building the Arrow change consumed the
  pending builder, and the failure handler then reset the output to a whole-view write. The sink had seen
  no call, so it would have taken the whole view as a delta and held duplicate rows. Now only a failure
  after the sink was called resets. One before it keeps the taken change in `Unsent`, and the retry sends
  it merged with what came since (`OutputWrite_OutOfMemoryBeforeTheSinkCall_KeepsTheChange`, two failures
  in a row, serial and W=2).
- *The estimate ignored weights.* A block build writes an entry of weight w as w rows, so the native
  decision is given the estimate times the build's expansion (output rows ÷ stored entries, ≥ 1). The
  test gives the bag view room for its estimate counted once, not for its expanded rows, and checks that
  it is built managed.
- *A failed build leaked native buffers.* `ViewArrow.TryBuild` frees the buffers it already took when
  building a column throws. No test can inject that failure.
- *A marker that cannot be removed was recounted.* The store reports and counts a given marker once
  (same key and contents), however many restores find it again.
- *An unreadable marker blocked the restore.* An I/O or access error reading a marker reports it as
  unreadable and the restore goes on. `verify` notes it, and skips a marker that vanished since the
  listing (`LeftoverMarker_UnreadableOrUnremovable_NeitherBlocksNorRecounts`).
- *The cgroup path ignored the mount's root.* The process's `0::` path is now resolved against the
  cgroup2 mount in `/proc/self/mountinfo`, stripping the mount's root (field 4). This covers a container
  that shares the host's cgroup namespace but mounts only its own subtree. A path under no cgroup2 mount
  is unknown, and nothing is decided from it (`ResolveDirectory_IsThePathUnderTheCgroup2MountsRoot`).

**Review round 2 (Copilot on 14c4c09).** Four findings, all real.

- *The expansion was an average count, not bytes.* It is now byte-weighted: each stored entry's Arrow
  bytes (fixed widths plus its string lengths, read from the block's offsets) weighted by its count, over
  the same unweighted. A wide row of a large weight counts for what it writes. The test checks the bag
  view's expansion against the one computed from its rows, and that it differs from the plain average.
- *Decode mountinfo's octal escapes* (`\040` and the like) in its root and mount-point fields.
- *`DBSPNET_MEMORY_LIMIT_MIB` is not a heap limit.* It now has its own warning, which says it is the
  pressure threshold and caps nothing. The heap warning names only `GCHeapHardLimit`/`Percent`. Hand
  mutants are killed, except the startup wiring: the warning is a process-wide `Lazy` read from the real
  settings, with no test seam, as before.
- *`ViewBatches` built outside the protected region.* It is now built inside, so its own allocation
  failing frees the buffers too. No test can inject that.

**Review round 3 (Copilot on fa2bb42; summary only).** Marker diagnostics went to stderr unguarded in two
places: logging a failed marker write, and the leftover line. A stderr that is closed or full (redirected to
a full disk) would then fail the checkpoint or restore they describe. All marker lines now go through
`OperationMarkers.Log`, which never throws, though an out-of-memory still propagates
(`MarkerLogging_StderrFailing_FailsNeitherCheckpointNorRestore`; both sites mutated, both killed).

### 6.5 PR 3: D8's tests

Built 2026-12-19. Decided at the build's start (Curt): the cgroup tests run in PR CI on both arches; the
scope is 1 GiB (sized for the 16 GiB CI runner); the probe (§1.5) is retired, since the gate re-checks what it
found on every run; and the deliberate kill is placed by a managed ballast (below). There is no macOS runner in
CI, so the managed tests run in PR CI on Linux x64 and arm64, and on macOS locally (and on Windows locally
since 2026-12-20, where they passed at the same limits: design-robustness.md, crash loops, "Windows").

**Managed (a): a real out-of-memory in each phase** (`MemoryLimitTests`, on the crash-loop harness:
`dotnet DbspNet.Tests.dll crash-child <spec>`). Nothing is injected: the GC refuses an allocation under
`DOTNET_GCHeapHardLimit`.

- *Where the out-of-memory lands* (§6.3 left it open: the child's own pushes allocate too). The workload's shape
  decides it, not the limit alone. Each shape gives one phase a need far beyond anything the child does before
  it, and the limit sits inside the window between the two, measured. `MemoryWorkload`: tables `a` and `b`; views
  `jg` (a join of the two, summed per key), `g` (grouped `a`) and `av` (every row of `a`).
- *The parent* sets `DOTNET_GCHeapHardLimit` from the spec, removes any inherited heap limit, and sets the
  workstation GC (the server GC divides a hard limit among its heaps). The child reports a planned budget error
  (`budget PHASE poisoned=… inner=… workers=… top=…` and the message) and exits 4.

The "fails in the phase" windows were measured on the 64 GiB Mac (M4, arm64) only. On the 16 GiB CI runners
(x64 and arm64) only the chosen limit was run: it failed in its phase every time (run of record, below). A
heap limit here is sized for the workload's shape, not for the machine: each sits inside its window and far
below either machine's memory, so the same limit serves both. None is advice for a real deployment.

| phase | shape | why that phase is the big one | fails in the phase (Mac, arm64) | limit | recovery |
|---|---|---|---|---|---|
| step, W=1 and W=2 | 4,000 rows, then a batch joining 1,500 × 1,500 rows on one key | the join's 2.25M pairs are transient (summed to one row): ~1.4 GB allocated at skew 2,000, 19 MiB promoted | 24–512 MiB; finishes at 768 | 128 MiB | 1,536 MiB |
| checkpoint | 200,000 rows over 20 journaled batches, one snapshot at batch 20; stream layout | each step is a twentieth of the state; the snapshot encodes all of it at once | 152–256 MiB (144 fails in a step; 264 gets past the snapshot) | 200 MiB | 1,536 MiB |
| restore | 200,000 rows in one batch, committed with room; restored under less; stream layout | a restore decodes the whole state before anything else runs | 96–384 MiB; finishes at 512 | 192 MiB | 1,536 MiB |

What the sizing found:

- *A join aggregated over pruned columns does not blow up.* The first step shape (`COUNT(*)`, `SUM(a.x)`) narrowed
  the join's output to `(k, x)`, and the Z-set consolidated 4M pairs into a few thousand: 5 MiB allocated. Unique
  ids per row, in the sum, make every pair distinct.
- *The run layout restores lazily.* Restoring the 200,000-row state allocated ~2 MiB at any limit, managed traces
  included: runs stay on disk until read. So the restore and checkpoint shapes use the stream layout.
- *A checkpoint is never the peak when the state arrives in one batch:* that step needs more than the snapshot,
  so every limit failed in the step or finished. Spread over journaled batches with one snapshot, it is.

Each test holds the launch that fails to: the budget error of that phase, the runner poisoned, the inner
exception an `OutOfMemoryException`, every worker's position with one at a named operator (the message says "out
of memory in operator", "saving operator" or "loading operator"), the top operators, and D6's advice. A W=2 step
names the worker that ran out of memory and the other as stopped. Then a fresh child under the recovery limit
restores and finishes, its views equal the uninterrupted run's, and the store verifies. The checkpoint test's
recovery runs on to the next snapshot (batch 40): a failed first snapshot leaves its prefix until a snapshot
commits (a journal commit prunes nothing), and `verify` reports it as "snapshot directories exist but nothing is
committed" until then. That is as after an `IOException` (§6.2), not new. The four take ~25 s locally.

**Kernel kill (b)** (`CgroupMemoryLimitTests`). Linux only, and only with `DBSPNET_CGROUP_TESTS=on`, which
`ci.yml`'s Test step and `mutation.yml` set. With it set, a scope that cannot be made fails the test.

- *Launch.* `sudo -n systemd-run --scope --quiet --uid=… --gid=… -p MemoryMax=1024M -p MemorySwapMax=0
  -p OOMPolicy=continue -- /bin/bash -c <wrapper> scope /usr/bin/env K=V… dotnet DbspNet.Tests.dll crash-child
  <spec>`. sudo resets the environment, so the child's (its DBSPNET_, DOTNET_ and COMPlus_ settings; HOME, PATH,
  TMPDIR, LANG) goes through `env`. The wrapper, a shell inside the scope that outlives the child, prints the
  scope's `oom_kill`, `memory.peak` and `memory.max` after it (§1.5's in-scope read, which counts only this
  scope's kills).
- *A kill fails any launch that did not plan one*, seen both ways: exit 137, or an `oom_kill` above 0
  (`CrashHarness`). A missing count fails too.
- *The gate.* The heap limit left at .NET's default (75% of the scope: 768 MiB), in bounded-memory mode as a host
  would run it: `DBSPNET_SPILL=on`, `DBSPNET_SPILL_MIN_MIB=1`, `DBSPNET_BLOCK_CACHE_MIB=64`,
  `DBSPNET_STEP_SPILL_ROWS=65536` (sized for the 1 GiB scope). Cases, each too big to hold in the heap:
  - the skewed step at 3,000 × 3,000 (9M transient pairs), W=1 and W=2;
  - 600,000 rows over 20 journaled batches with one snapshot (run layout);
  - 600,000 rows in one batch, committed in a 4 GiB scope (setup, sized for the 16 GiB CI runner), then
    restored in the 1 GiB one (stream layout).

  Each launch must end done or in a budget error (poisoned, with its report), never killed, and without D2's
  warning. At least one must reach 70% of the cap in `memory.peak`, or the gate pressed nothing.
- *The recovery test.* A 4 GiB heap limit in the 1 GiB scope (D2's misconfiguration). 200,000 rows over four
  journaled batches, then small ones to batch 9 (the restart's snapshot at batch 8 prunes the killed one's
  uncommitted directory, which verify otherwise refuses); inside the snapshot at tick 8, at its first file mutation after the D5 marker (the crash child's
  mutation hook), the child fills the scope with managed arrays, touching every page, until its free room (D2's
  measure: `memory.max` less `memory.current` less `inactive_file`) is at most 32 MiB, then keeps allocating
  until the kernel kills it, there.
  *Why a ballast:* under a limit above the cgroup the GC lets garbage pile up toward its own limit, so by sizing
  alone the kill lands in whichever step first crosses the cap. *Why inside the checkpoint:* the first version
  filled before the snapshot and left the last few MiB to the snapshot's own allocations. Once in five CI runs
  (run 50490319622, arm64) the snapshot fit in memory the GC had already freed, and the kill landed batches
  later. The kill is still the kernel's, of a process in the middle of a checkpoint, which is all D5 needs. Held to: exit 137 and `oom_kill` ≥ 1; ticks 2, 4 and 6 committed (journaled),
  tick 8 not; the restart, with the default heap limit, reports "ended during the checkpoint of tick 8 …; cause
  unknown" once, never "out of memory", and finishes to the oracle; the start after it reports nothing.
- *D2's startup warning* fires in the misconfigured child and in no gate child (each child prints it).

**Run of record** (PR #85 CI, run 50455983999 at e42ef97, 2026-12-19; GitHub-hosted runners, 16 GiB, 1 GiB
scope). Outcome, `oom_kill`, `memory.peak`, the child's wall time:

| case | x64 | arm64 |
|---|---|---|
| skewed step, W=1 | budget Step, 0, 922 MiB, 40 s | budget Step, 0, 922 MiB, 33 s |
| skewed step, W=2 | budget Step, 0, 925 MiB, 41 s | budget Step, 0, 925 MiB, 37 s |
| 600k rows, one snapshot | done, 0, 875 MiB, 34 s | done, 0, 901 MiB, 30 s |
| 600k rows, restore (setup commit in 4 GiB peaked 1623 / 1455 MiB) | budget Restore, 0, 761 MiB, 6 s | budget Restore, 0, 771 MiB, 4.5 s |
| gate in all | 2 min 22 s | 2 min 3 s |
| recovery test (kill) | exit 137, `oom_kill` 1, 1024 MiB, ballast 678 MiB; recovered; 27 s | exit 137, `oom_kill` 1, 1024 MiB, ballast 678 MiB; recovered; 24 s |

No launch was killed except the planned one. The managed matrix passed on both arches at the macOS-measured limits
(x64's first measurement), and the Test step's time stayed within main's own spread (348–693 s per job over its
last three runs, against 580–606 s on this PR). The mutation job (x64, with the cgroup tests on): 40 of 40 killed,
14 minutes.

Three things the first CI runs found, fixed before this one:

- *The recovery test's store failed verify*: with five batches nothing committed after the killed snapshot (see
  above).
- *A gate budget error wrapped `InsufficientMemoryException`*: a block read that runs out of memory in bounded
  mode rethrows as that `OutOfMemoryException` subtype, naming the block (design-bounded-memory.md §5.37). The gate
  takes either.
- *arm64's restore case once never restored*: its commit in 1 GiB ended in a Checkpoint budget error (allowed: no
  kill, `memory.peak` 1000 MiB), so the restore phase went untested; x64's commit in 1 GiB finished, at 1024 MiB of
  page cache. The commit is setup, so it now runs in a 4 GiB scope and the restore always runs in the 1 GiB one.

**The hang watch could run out of memory over running workers (#144, fixed).** In run 50488577707 (arm64) the W=2
step child's budget error had both workers done ("finished its part", no operator). It was first put down to the
runner's accumulation after the step, and the test was made to take it. The stack says otherwise: while the driver
waited at "done", the hang watch's look allocated an array (`HangWatch.Deadlock`), and with the heap full that threw
out of the wait. The driver then reported over workers still running and still holding the heap (22 of 300 children
on Windows x64, 2026-12-27). That fits #144, a bare out-of-memory from a report that could not be allocated either,
though #144 itself was not reproduced. The driver was also one rendezvous off its workers, so disposing the program
in process (`/recover` does) could wait for ever. A look now needs no memory: one that finds a hang tries to
allocate its dump, but fails the step and releases the workers without it, since hung workers may hold the heap for
good. The test requires a worker in an operator again.

**A fourth way out: the runtime's own abort.** Once, in PR #85's sixth CI run (arm64, run 50457639830), the W=2
step child at 128 MiB died with exit 134 (SIGABRT) and the runtime's bare "Out of memory." on stderr, after
committing batch 2. No exception reached the engine, so there was no budget error to map. It is not in §1.3's list:
the runtime fails fast when it cannot allocate somewhere it cannot throw from. On restart it is a crash like a
kill: the process restores the last commit (and D5 reports a marker only if it died in a checkpoint or restore).

- *In isolation it did not recur.* A probe (`memory-oom-probe.yml`, since removed) ran the step child directly, 40 per
  arm and three at a time, two jobs per arch (run 50487396585): W=1 at 128 MiB and W=2 at 128, 192, 256, 384 and 512
  MiB. That is 960 children, every one the budget error, none an abort. Locally (macOS) 50 of 50 also passed. So
  the heap limit's size is not what decides it, and there was no evidence to resize on.
- *Inside the suite it did, once in about six arm64 runs.* Each memory child now writes a .NET crash report
  (`DOTNET_EnableCrashReportOnly`), and a failed launch's log prints the aborting and managed threads'
  stacks, so the next in-suite abort shows where.

: PR 1 and PR 2's sites, listed in the file's header. 39 are killed
by the injected-fault unit tests or the managed crash children; locally (macOS, 2026-12-19) every one of them by its
own filter. The first local run found two gaps, both closed:

- *A W=1 parallel step's phase was never checked* (`memory-parallel-w1-step-wrong-phase` survived the whole suite):
  `ParallelStep_OutOfMemory_…` now asserts `Step`.
- *A data-parallel job's phase had no direct test*: only a random join test happened to fail on the mutant.
  `DataParallelJob_OutOfMemory_IsTheBudgetError_AndPoisons` (W=1 and W=2) now checks it, and the poison.

The 40th, the startup check's wiring (it reads the real process settings, with no seam: §6.4, review round 2), is
killed only by the cgroup recovery test, so the mutation job sets `DBSPNET_CGROUP_TESTS=on`. The harness's own rule
(a kill fails an unplanned launch, by exit status or by count; a planned one must show both) has an oracle test
that runs on every OS (`CgroupHarnessOracleTests`), mutated by hand: loosening the count check fails two of its
cases.

**Not done here:** D9 (validation in Linux containers and at SF100) stays open.

## 7. D2's window: streaming output (issue #71)

D2 accepted a residual kernel-kill window (§4, 2026-12-18): a view's first write built the whole view as native
Arrow before calling the sink, and the write-time margin only narrowed the chance that it would not fit. This
section records how issue #71 closes it for the write from blocks.

### 7.1 What held a whole view (read from the code, 2026-12-19, main `134a4ed`)

A first write from blocks (`ViewArrow.TryBuild` → `IBlockOutputConnector.ApplyViewAsync` →
`DeltaOutputConnector`) held four things the size of the view, not one:
- **the Arrow batches**, all built before the sink was called (native under an explicit heap limit: D2's window);
- **the entry list** (`ViewEntries`, a block reference and an index per output row, weight-expanded, 12 B a row),
  built in a first pass that also computed D2's expansion. It referenced every block of the view, so a spilled
  view's blocks all came back during the write, whatever the block cache's budget;
- **the row index's input**: `OutputRowIndex.Blocked.AddEntries` kept `(entries, addresses)` until `Commit`, which
  copied the keys after every file was written, so the entry list stayed reachable through the index too;
- **engineered-wood's single write call** (0.4.0): a row group spanning two batches was concatenated (#667).

Two more whole-view paths D2 does not decide: the **row path's first write** (when blocks cannot be read:
`ToArrowChanges`) and **truncate writes** (`ToArrowView`). Their Arrow is native too (§6.4, corrected). And a
failed first write **leaked its files**: `StageDataFiles` hands the transaction files it did not write, which its
abort leaves, and nothing called `DiscardDataFilesAsync`.

### 7.2 Decisions (Curt, 2026-12-21)

1. **engineered-wood 0.5.0 as its own PR first** (PR #111, merged 2026-12-22; its A/B is in
   [design-bounded-memory.md](design-bounded-memory.md) §3h). 0.5.0 encodes each batch as it arrives (#938/#939),
   so batch size no longer prices the Parquet write, and it adds `DeltaTransaction.OpenDataFileWriter`
   (engineered-wood #1232/#1234), a streamed append the transaction owns.
2. **Stream through `DeltaDataFileWriter`, with a push session** (Begin, Add per batch, Complete). Push, not a
   sequence the connector pulls, so the runner always knows whether the sink has been called (#84's Handed), and an
   out-of-memory is raised on the runner's frame, inside the output write's budget mapping.
3. **Managed output if it works**: one set of managed batch buffers reused for the whole write, no native buffers,
   and `NativeFor` and its knobs deleted once an A/B under a heap limit agrees (GC pause especially).
4. **arrow-dotnet #504** (managed and caller-owned allocators) is not released: nothing depends on it.
5. **The output row index spills at commit**, as before, not per batch; revisit only if its measured peak is a
   large share.

Scope (2026-12-22): **the write from blocks only.** The row path's first write and truncate writes need a chunked
row-to-Arrow source, which is separate work (a later PR; they can stream through the same writer, and don't need
#504 to). `PipelineRunner` is out.

### 7.3 Built (PR 2)

- **`ViewStream`** merges the workers' `StreamEntries` in hash order and builds one batch at a time: at most
  `ViewArrow.BatchRows` (1M) rows or `ViewArrow.BatchBytes` (64 MiB) of Arrow bytes, whichever comes first; only a
  row larger than the byte limit makes a larger batch, of that one row. An entry of count n is n rows, which may span
  batches. Hash order is for the row index (below): read worker by worker, each
  batch's keys spanned the whole hash range, so every batch was a run of its own and the trace merged them as they
  came, the binary-counter way (log2 of the batches in extra copies of every key). The first A/B (§7.4) showed it:
  the two SF=3 views of more than one batch took 2.6× and 3.4× main's index time. Whether a worker can stream (a managed level, a GC floor) is decided for every worker
  before any batch is built. A negative count, or a block of another layout, can only be found part way: the
  stream reports it as refused. (Since issue #150 a negative count no longer refuses: the workers' entries of one hash
  are summed, §7.9.)
- **Buffers** (`ViewArrow.OutputBuffers`): managed arrays reused batch after batch, best fit by size whatever the
  view's shape. No request takes an array more than twice its size, and arrays a batch did not use are let go when
  the next starts, so what is held is bounded by bytes: what the last batch used (within twice what it asked for)
  and the current batch's own. A write allocates about one batch, once. The entries (a block and an index per row) are kept with
  them, grown to the largest batch, not allocated at the row limit per view. One set serves every full write of one
  `WriteOutputsAsync` and is let go after it, so delta writes hold none. `DBSPNET_OUTPUT_NATIVE=on` takes native
  buffers per batch instead, freed when the next batch starts.
- **The session** (`IBlockOutputConnector.BeginViewAsync` → `IViewWriteSession`). In `DeltaOutputConnector`:
  Begin refreshes the table, starts a transaction, stages the truncate, and opens the transaction's
  `DeltaDataFileWriter`; Add writes the batch and turns its placements (file, first position, rows) into the
  rows' addresses for the index; Complete stages the files, commits the index, and commits truncate and files as
  one version, as before (exactly-once, #39). Disposed without Complete, or after any call failed, the writer
  and the transaction delete the files written (the leak is gone), and the connector forgets its writes, so the
  next write is a first one.
- **The row index** gathers each batch's keys at once (`IntegrateGathered` copies them out of the view's blocks).
  Each batch is a run; where two runs' hashes do not overlap (the newer above the older, as hash order makes them)
  the trace's compaction concatenates them instead of merging, at the same levels as a merge (the newer at least a
  quarter of the older), so nothing is merged and each block reference is copied a few times (about 6.5 times at 64
  batches), not once per later batch. Copies of one entry across a batch boundary make the rare exception, a run
  merged as before. A gathered run is not handed to the mid-batch spiller (with spilling on it was spilled after every batch, so the next
  batch had a spilled run to merge with and read back; the forced suites found it): the index spills at `Commit`. Nothing then references a batch's blocks after it is written, so a spilled view's blocks
  can leave memory again during the write. The runs stay in memory until `Commit`, which spills them as before
  (decision 5).
- **A refusal part way** abandons the session (nothing committed, its files deleted) and writes the view by rows,
  as a first write. A refusal at the first batch calls no sink.
- **#84's Handed and Unsent are unchanged.** Handed is set before Begin. A first write's failure leaves Written
  false either way, so the retry is a first write again, onto a sink whose commit never happened; Unsent does not
  apply to a first write.
- **The output-write budget error** names the batch in flight (its number, rows and Arrow bytes) when a streamed
  write fails part way, and its advice says what a write now holds: one batch and the row index it builds for a
  write from blocks; still the whole view for a write by rows and for truncate writes. It still poisons nothing.
- **Tests** (`OutputFromBlocksTests`, `GatheredRunTests`): a stream over three workers comes out in hash order
  with every copy, each batch within the byte limit, no entry past a shorter batch naming a block; batches in hash
  order are concatenated into one run, an overlapping one merges, and 64 batches copy each block reference at most
  10 times; buffers come back best fit, zeroed and bounded by bytes. A failure after the commit but before the
  write counts as done (an out-of-memory error writing the output trace) leaves it to redo. The oracle is still the row path, now with batch limits of 1 and 7 rows (an
  entry's copies cut across batches, batches ending mid-run) and of 1 byte (every row its own batch by bytes),
  managed and native, W=1 and W=3, through incremental batches after the full write; buffers reused (a 3-row
  stream holds a small fraction of a one-batch write); a refusal at the second batch (the row path's table, no
  uncommitted file left); an out-of-memory at the third batch (the budget error names it, no poison, no file left,
  the retry writes the view); an empty view (a write of no batches commits the truncate alone). Mutants in
  `tests/mutants/memory.toml` (`stream-*`).

**Not built here:** the row path's first write and truncate writes (whole-view native still, §7.1).

### 7.4 The A/B (2026-12-22)

TPC-DI SF=3 W=12 in a Linux container on the M4 (ivm-bench's harness limits: 12 CPUs, 26 GB, DATAS off; server GC,
`gcConcurrent=0`) with an explicit `GCHeapHardLimit` of 10 GiB, three batches, five rounds of three arms
interleaved (`~/tpcdi-ab/stream71-ab.sh`). main is `97d75fe3` (whole-view build, native under the limit); managed
and native are this branch, native with `DBSPNET_OUTPUT_NATIVE=on`. Peak RSS is the test host's, sampled every
~150 ms by a loop in the container, cut to batch 1's output write by the harness's `PHASES` timestamps. Every run
of every arm wrote 28 files and the same digests.

**First run: streaming cost 26% of output time,** in both branch arms (b1 output 1493 ms on main against 1884
managed and 1899 native), so it was the stream, not the buffers. The output trace put it in the row index of the
two views written in more than one batch (dim_trade 2 batches, 122 → 436 ms; fact_holdings 4, 128 → 439 ms;
every one-batch view unchanged): workers read in turn gave every batch the whole hash range, so each batch was a
run of its own and the index compacted them as they came. Also, each stream allocated its entry arrays at the 1M-row
limit, 12 MiB a view (Arrow-side allocation 356 → 592 MiB). Fixed in `f89a4511`: the stream merges the workers in
hash order and each batch's keys extend one run (§7.3); the entries and buffers are shared across views.

**Second run** (median of 5):

| batch 1 | main | managed | native |
|---|---|---|---|
| output | 1282 ms | 1344 ms | 1374 ms |
| output's row index | 348 ms / 668 MiB | 289 ms / 660 MiB | 290 ms / 660 MiB |
| Arrow + entries allocated | 356 MiB | 410 MiB | 269 MiB managed |
| GC pause (whole batch) | 1927 ms | 1836 ms | 1794 ms |
| peak RSS in the output write | 10.78 GB | **10.60 GB** | 10.65 GB |
| peak RSS, the whole run | 11.00 GB | 10.68 GB | 10.65 GB |
| drain | 8.37 s | 8.29 s | 8.12 s |

- Output time is within noise of main (main 1239–1378 ms, managed 1159–1363 ms), and managed is a little faster
  than native.
- Peak RSS is set by the heap limit in every arm. Streaming takes ~180 MiB off the output write's peak, and managed
  is lower than native.
- At SF=3 only two views exceed one batch, so the whole-view memory streaming removes is small here; it grows with
  the largest view.

**Decision 3 applied:** output is managed. `ViewArrow.NativeFor`, `CgroupMemory.NativeFits`,
`DBSPNET_OUTPUT_NATIVE_FACTOR` and `DBSPNET_OUTPUT_NATIVE_HEADROOM_MIB` are deleted (docs/removed-settings.md);
`DBSPNET_OUTPUT_NATIVE=on` stays, for native batches.

### 7.5 Review fixes (#135, 2026-12-22)

Copilot's review of #135 found six defects; all six were real and are fixed, each with a test and a mutant:

- **The session counted as done before its trace line was written.** An out-of-memory error there left the
  connector started while the runner saw a failure, so every retry's `BeginViewAsync` refused. The flags are now set
  last, as `ApplyChangesAsync` already did.
- **Extending one run per batch copied every earlier block reference at every batch** (quadratic in batches,
  `Run` rebuilding its hash arrays each time), and **the run it extended stayed referenced after a spill or a merge
  retired it**. Both are gone with the extension itself: compaction concatenates disjoint runs (§7.3).
- **Entries past a shorter batch** kept an earlier batch's blocks alive, across views too (the entries are shared).
  They are cleared.
- **The byte limit was rounded up** (seven copies of a 10 MiB row made a 70 MiB batch under 64 MiB). It is now a
  limit, except for one row larger than it.
- **Buffers were bounded by count, not bytes:** a large string array could serve a small offsets request, and the
  next string column take a second large array. Fits are now at most twice the request, and unused arrays go.

### 7.6 Second review (#135, 2026-12-23, after merging main)

Copilot's second review, of `0d128088`, found seven more. All seven were real; each fix has a test and a mutant.

- **A runner failure after the sink committed left the sink ahead of it.** The runner's bookkeeping after a
  successful `CompleteAsync` or `ApplyChangesAsync` (a trace line, say) can run out of memory. The runner then marks
  the view unwritten and sends the whole view next, but the sink counted the write done: the streamed path's
  `BeginViewAsync` refused every retry, and the row path, which predates this PR, would have appended the whole view
  to what the table held. **Decision:** the runner, which knows the sink's call returned, resets the sink
  (`ResetAsync`) before rethrowing, so the retry is a first write. An Incremental connector that cannot reset poisons
  the runner instead, as `RecoverAsync` already fails loudly for one. `BeginViewAsync` is now defined as a first write
  whatever came before (it truncates), so the Delta sink no longer refuses one on a started connector.
- **engineered-wood's streamed append refuses some tables** (partitioned, IcebergCompat, identity columns), so the
  first write to such an existing table failed. **Decision:** `BeginViewAsync` may return null, with nothing staged,
  and the runner writes the view by rows (`ViewBlockDeclines`). Copilot suggested opening the writer lazily so an
  empty view could still commit; declining covers every view, empty or not.
- **Partitioned Incremental tables were already wrong.** The decline's test found that the row path corrupts a
  partitioned table, and has since before this PR: `WriteDataFilesAsync` splits rows by partition, so the positions
  the connector records (row i at file position i − rows in earlier files) name other rows, and deletes remove them.
  **Decision (Curt, 2026-12-23):** an existing partitioned table is refused at bind in Incremental mode, as one
  without deletion vectors is ("remove it, or use Truncate mode"). Real support needs each row's file and position
  after the split (#146; engineered-wood#1275 asks `DeltaDataFileWriter` for partitioned tables with bounded memory).
- **The budget error named the wrong batch** when building batch N+1 ran out of memory: it reported batch N, already
  written, with its sizes. The runner now records the batch it is building, sizes unknown, and the report says it was
  being built.
- **A row whose copies span two gathered batches** put its hash in both runs, in address order, so their merge fell
  back to decoding the whole group (`TryMergeGiant` needs a key's entries in value-hash order). `IntegrateGathered`
  now puts each hash's entries in canonical order: a key's entries together (told apart by source entry, and by key
  where two source entries share a hash), sorted by value hash (`StructuralRowHash.OneInt64`, held to the row's own
  hash by a test). Gathered runs are canonical now.
- **That overlapping merge could stream its output to a file** (`RunBuilder(stream: true)`), and a persisted run
  cannot be concatenated, so every later batch merged with it and read it back. A merge in a gathered batch's
  compaction (`Compact(spill: false)`) now keeps its output in memory; the index spills at `Commit` as before.
- **The call that finds a view's end rotated the buffers**, so the next view's first batch freed them and allocated
  its own. A rotation that used nothing now keeps the free arrays. Also fixed: the tests' parallel runners were never
  disposed, which left their worker threads running for the rest of the test process.

A third review, of `2d35290d`, found two gaps in the first fix. Both were real:

- **The reset came after the catch's cleanup allocated** a new pending builder: an out-of-memory there skipped the
  reset and left the runner unpoisoned. The reset now comes first.
- **A reset that failed poisoned the runner, but the output write's budget error still said nothing was poisoned**,
  and suggested a retry in place that would be refused. A poisoned write is no longer mapped to that error: the
  original propagates, and `Poisoned` is true (test `AFailureAfterTheCommit_WithASinkThatCannotReset_PoisonsTheRunner`).

A fourth review, of `ed640433`, left no comments, but its summary named two concerns: skipped transaction cleanup
and understated Arrow buffer sizes. Both were real:

- **The session's disposal could skip the transaction's abort.** It disposed the writer, then the transaction, in
  one `try`. The writer's own disposal can throw (closing its open file), which skipped the abort. It runs in the
  runner's `finally`, so the throw also replaced the error being unwound (an out-of-memory error, say, which would
  then not become the budget error). The session now disposes only the transaction: engineered-wood's abort disposes
  its open writer first, deletes the files, and never throws.
- **A batch's size left out its validity bitmaps.** The cut used a per-row estimate without them, so a batch could
  exceed `BatchBytes` (by at most a bit per column per row), and the budget error reported that estimate as the
  batch's Arrow bytes. The estimate now bounds the buffers from above (a validity bit per column per row, rounded up
  to whole bytes, plus 5 bytes per column per batch for a bitmap's last byte and a string column's last offset). The
  batch's reported size is now the bytes its buffers hold. `ABatchsByteCut_CountsItsValidityBitmaps` checks both, eight nullable columns with nulls in every batch
  (mutants `stream-batch-bytes-estimated`, `stream-batch-cut-ignores-validity`). The arrays held for reuse can be
  larger than a batch asks for (at most twice, plus the last batch's): the runner records them in `LastOutputBufferBytes`.

A fifth review, of `ffdd6b6d`, raised two findings. Neither was a bug; each now has a test that shows it:

- **"A failure after the write returns (the runner's trace line) skips the reset."** The reset is needed only when
  the runner counts a view unwritten while the sink holds its write. Once the write returns, the runner counts it
  written (`Written`, with the change consumed), as the sink does: the retry sends only the changes since, which is
  right. Test `AFailureAfterAViewsWriteReturned_LeavesThatViewWritten`: a later view's out-of-memory (the same state),
  then a retry with no reset and no duplicates.
- **"The stream's cursors keep every spilled body alive."** A cursor holds its run, as the trace itself does for
  the view's life, but a spilled run holds file blocks (handles) whose bodies the cache evicts, and a cursor holds
  only its current block's body. Test `AStreamOverSpilledRuns_LetsThePassedBodiesGo`: with every body evicted at
  once, at most 4 of the 100 bodies a stream has passed are still alive after a GC (all 100, when a cursor keeps
  the bodies it loads).

### 7.7 PR 3: streaming the row path's first write and truncate writes (design, 2026-12-23, main `9f661f62`)

§7.2 scoped two whole-view writes out of PR 2. This is their design, with the decisions at its end.

**When each path runs.** Read from the code:

- **The row path's first write** (`WriteIncrementalAsync` → `output.EnumerateView()` → `ToArrowChanges` →
  `ApplyChangesAsync`) runs for an Incremental output whenever the write from blocks does not: a sink that is not an
  `IBlockOutputConnector` (every connector outside this repo, and the tests' sinks), `ProgramRunner.ViewBlocks` off (tests; the setting was removed), a view
  not held as blocks (`DBSPNET_TRACE_BLOCKS` without `view`), a worker's view trace with a GC floor (a view under
  LATENESS: `StreamEntries` refuses it), a negative count on a worker (found part way, the session abandoned; summed
  instead since #150, §7.9), and a
  table the streamed append refuses (identity columns, IcebergCompat: `BeginViewAsync` declines). With the server's
  defaults it is a fallback; for a third-party sink it is the only path.
- **Truncate writes** (`ToArrowView(output.CurrentView)` → `WriteViewAsync` → engineered-wood
  `DeltaTable.WriteAsync(Overwrite)`) run for every Truncate output at every batch: `DBSPNET_OUTPUT_MODE=truncate` in
  the server, and `PipelineRunner` (out of scope, §7.2).

**What each holds today.** Measured by a throwaway probe (a 400k-row view of 7 columns, BIGINT, BIGINT, VARCHAR(~22),
DOUBLE, BOOLEAN, DECIMAL, DATE; views as blocks; live managed bytes after a forced compacting GC, against the live
heap before the write; Arrow bytes summed from the batch's buffers; Release, the M4):

| | W=1 | W=4 |
|---|---|---|
| Arrow, the whole view (native: Apache.Arrow's builders copy into `MemoryAllocator.Default` at `Build`) | 66 B/row | 66 B/row |
| **row path:** live while the sink is called (`InsertKeys`: every row, decoded) | +521 B/row | +590 B/row |
| row path: managed allocation building the change | 455 B/row | 540 B/row |
| **truncate:** the formed view (`CurrentView`), live while the Arrow is built | +675 B/row | +661 B/row |
| truncate: managed allocation of `ToArrowView` (expanded row list, builders' growth buffers) | 128 B/row | 128 B/row |
| truncate: still live after the write | 0 (W=1 caches the formed view through a weak reference) | **+661 B/row** (cached until the next step) |

So both paths hold the view decoded, about 8 to 10 times its Arrow bytes, plus the Arrow itself, native and outside a
heap hard limit; and at W>1 a truncate write leaves the formed view cached past the write
(`ParallelProgramOutput._cached`, dropped only at the next step). Then the sink adds its own:

- **Row path, `DeltaOutputConnector`:** a blocked `OutputRowIndex` stages every `(row, address)` in lists until
  `Commit` (`Blocked.Add`), so the decoded rows stay reachable through the index until the commit, whatever the Arrow
  side does. A managed index keys a dictionary on the row objects for the view's life, by design (it exists only
  beside a managed view, which holds those rows anyway).
- **Truncate, `DeltaOutputConnector`:** one `WriteAsync` with the whole batch. engineered-wood 0.5.0 encodes it a row
  group at a time (§7.2), so its own working set is the open row group's pages; the input batch is the whole view.

And where the rows come from:
- **W=1:** `EnumerateWhole` streams a blocked view's runs (`StreamRows`, decoding as it goes, in hash order) unless a
  managed level waits, when it materializes the whole view (`Current`). Truncate always materializes (`CurrentView`).
- **W>1:** `FormView` decodes every shard (into lists, since a blocked shard's enumeration decodes) and sums them
  into one Z-set, both paths. A row can sit on several workers, with counts that sum.

**Options: the row source.**
- **R1, truncate from blocks.** A Truncate output whose view is held as blocks streams through `ViewStream`, as
  PR 2's first write does, ignoring the entries (a truncate sink keeps no index). No row is decoded, the buffers are
  PR 2's managed ones, and a refusal (GC floor up front, a negative count part way) falls to R2. This covers the server's
  truncate mode with its defaults. **Recommended.**
- **R2, a chunked row-to-Arrow source** for everything else. It enumerates the view and cuts it into batches by
  `ViewArrow.BatchRows` rows or `BatchBytes` bytes (a row's bytes estimated from its cells, validity included, as
  §7.6 made the block cut), building each batch's columns from that batch's rows only. It holds one batch's rows and
  Arrow. Two ways to build the columns:
  - *R2a:* Apache.Arrow's builders per batch, as `ArrowColumns.Build` does now (managed growth buffers, then a native
    copy, freed when the next batch starts). Least code.
  - *R2b:* write the cells straight into PR 2's managed `OutputBuffers`, one writer per column kind. Decision 3's
    "managed if it works" for this path too, no native copy, a second column writer to keep in step with the first.
  **Recommended: R2b**, since every output then honours `DBSPNET_OUTPUT_NATIVE` the same way and nothing view-sized
  leaves the GC's limit, but R2a is the smaller PR.
- **Where R2's rows come from.**
  - *W=1:* `EnumerateWhole`, with `StreamRows` extended to merge a waiting managed level (as `StreamEntries` does
    with a scratch run), so it no longer materializes. Truncate uses it too, not `CurrentView`.
  - *W>1:* the shards' enumerations **concatenated**, not summed. With no negative count, each shard's rows written
    as they are make the same multiset (the argument §3h made for blocks), and an Incremental index takes each
    copy's address whichever shard wrote it. A negative count found part way refuses the stream (as PR 2's do): the
    session is abandoned and the write forms the view and writes it whole, as now. In hash order (a merge across the
    shards, as `ViewStream` does) when every shard enumerates in hash order, so the blocked index can concatenate
    runs (below); otherwise in shard order.
  - Truncate stops using `CurrentView` at W>1, so the formed view is no longer cached past the write.

**Options: the sink side.**
- **S1, reuse `IViewWriteSession`.** Its `AddAsync` takes the batch with its keys as either the view's entries (PR 2)
  or the batch's rows (R2), and `BeginViewAsync` serves both modes: for Incremental it is a first write, as now; for
  Truncate it is a replacement, staged as the table's truncate and the batches in one transaction. One begin, add,
  complete protocol for all four combinations (blocks or rows, Incremental or Truncate), and the runner's `Handed`,
  `Committed`, budget error and reset code is shared. Internal, like PR 2's. **Recommended.**
- **S2, a separate internal truncate session.** Same shape, no shared code; nothing gained over S1.
- **S3, a public streaming contract on `IOutputConnector`**, with default methods that gather the batches and call
  today's whole-view methods, so a connector outside this repo can opt in. The default would still hold the whole
  view, so it removes nothing until a third-party sink implements it, and it adds public surface. **Not now
  (recommended):** a sink outside this repo keeps the whole-view calls, so its write still builds the view in one
  batch. See the decision asked below.

**The Delta sink in Truncate mode.** Begin refreshes, starts a transaction and stages `DeleteAsync(True)` (every
active file removed, as `Overwrite` does; the Incremental first write already relies on it). Then either:
- *T1, the streamed append* (`OpenDataFileWriter`, files rolled at the target size across batches), on an
  unpartitioned table without IcebergCompat or identity columns; or
- *T2, `DeltaTransaction.WriteAsync` once per batch* on the same transaction, which engineered-wood allows for any
  table: partitioned and IcebergCompat tables included, and identity columns, whose high-water marks it chains across
  the calls (`ChainIdentityMarks`). Each call cuts its own files, so a large view writes more, smaller files than one
  call would (at most one more file per partition per batch).
- **Recommended:** T1 where it is accepted, T2 where it is refused, so **every Truncate table streams**; no Truncate
  write falls back to the whole view. The alternative is to fall back to today's whole `WriteViewAsync` where T1 is
  refused.

**The Delta sink in Incremental mode, rows (R2).** The session as PR 2's, with the rows as keys: each batch goes to
the streamed append, and its placements give the rows' addresses. The blocked index must not stage the rows until
`Commit` (that would keep the whole view decoded): each batch's rows are integrated at once as a run of their own,
not handed to the mid-batch spiller, as PR 2's gathered runs are (`AddRows`, the rows' counterpart of
`AddEntries`). In hash order, consecutive runs are disjoint and concatenate; out of order (managed views never get
here with a blocked index) they merge as ordinary runs. Tables the streamed append refuses (identity columns,
IcebergCompat) decline, as in PR 2, and are written whole by `ApplyChangesAsync`, as now: T2's per-call files give
no positions for an index, and a partitioned table is refused at bind (#146).

**How the guarantees carry over.**
- **Truncate's commit.** One transaction, one commit: the truncate and every batch's files, as `Overwrite` is now. A
  session abandoned (a failure, a refusal part way) aborts the transaction, which deletes the files written; nothing
  becomes visible. A kill mid-write leaves files no commit names, as a kill inside `WriteAsync` does now.
- **Exactly-once (#39).** A truncate write replaces the table whole and commits once, so it stays idempotent: the crash
  loops' truncate sinks need no change. The Incremental row write is PR 2's protocol with other keys, so its
  exactly-once argument is PR 2's.
- **The budget error (§6.4).** An out-of-memory in a streamed write, either mode, is the output-write budget error
  naming the batch in flight (`_writingBatch`, as PR 2), and poisons nothing; the session is abandoned. Its advice
  changes: no write holds the whole view any more, except the fallbacks below.
- **The post-commit reset (§7.6).** Incremental, rows: as PR 2's (`Committed` set after `CompleteAsync`, the reset
  before the cleanup). Truncate: nothing to reset, since a Truncate sink keeps nothing between writes and every
  write replaces the table; a failure after its commit only fails the batch, whose retry rewrites the view.

**What still holds a whole view after this PR.**
- At W>1, a view with a negative count on some worker: formed and written whole (rare; the same row's counts must
  disagree in sign across workers). Corrected by issue #150 (§7.9): routine under `DBSPNET_SIGNED_INPUTS`, and now
  summed in both streams; only views not held as blocks still write whole.
- Incremental tables the streamed append refuses (identity columns, IcebergCompat), written whole by
  `ApplyChangesAsync`. With S1, the rows are still enumerated in batches up to the sink call; only the sink call is
  whole.
- Sinks outside this repo (unless S3): their rows are built in one batch for their single call.
- `PipelineRunner` (§7.2).
- Changelog writes and later Incremental writes are delta-sized and unchanged.

**Decisions (Curt, 2026-12-23).**
1. **R2b:** the row source writes each batch's cells into PR 2's managed `OutputBuffers`, one writer per column kind.
2. **T2:** a Truncate table the streamed append refuses streams through one `DeltaTransaction.WriteAsync` per batch,
   so every Truncate table streams.
3. **S3, a public contract, in this PR.** `IOutputConnector.BeginViewWriteAsync` starts a streamed full write (a
   Truncate replacement, or an Incremental first write) and returns a public `IViewWriteSession` (`AddAsync(batch,
   keys)`, `CompleteAsync`). Its default returns null, meaning "not supported": the runner then makes the whole-view
   call, as now. Null rather than a default that gathers the batches and calls the old method: both hold the whole
   view, but gathering would also copy every batch into one. PR 2's internal session becomes the block-entries
   extension of the public one (`IBlockViewWriteSession.AddEntriesAsync`). With it, R1 (truncate from blocks) serves
   any connector that implements the contract, not only Delta.
4. **#71 closes with this PR;** the remaining whole-view cases above get follow-up issues.

**Decided while building (obvious, recorded):**
- **The row stream cuts batches smaller than the block stream:** at most 128K rows (and the same 64 MiB of Arrow).
  A row stream's batch also holds its decoded rows (the keys, and the cells the columns are written from), about 8
  to 10 times its Arrow bytes by the probe above: at the block stream's 1M rows that would be ~0.5 GiB a batch.
- **At W>1 the row stream merges the shards in row-hash order** (the order the blocked index and a blocked view's
  `StreamRows` both use), so each batch's run concatenates with the last, as PR 2's do.
- **At W=1 a negative count is dropped**, as `ToArrowView` and the first write's ignored deletes did; at W>1 it
  refuses the stream (another worker's count for the same row may cancel it). Since #150 (§7.9) the workers' rows of
  one hash are summed when every worker is read in hash order, and a sum that is not positive is dropped.

**Built (PR 3, 2026-12-23).**
- **The contract.** `IOutputConnector.BeginViewWriteAsync(tick)` → `IViewWriteSession` (public: `AddAsync(batch, keys)`,
  `CompleteAsync`; keys are the rows in Incremental mode, null in Truncate mode; the batch's buffers and the key list are
  reused once `AddAsync` returns). PR 2's internal session is now `IBlockViewWriteSession.AddEntriesAsync`. The runner
  tells a connector that does not implement the method from its interface map (once per type) and builds no batch for
  it: it gets the whole-view call.
- **The runner** (`WriteFullStreamedAsync`, one core for both sources and both modes, `StreamFullAsync`): blocks first
  (Truncate: any streaming connector; Incremental: an `IBlockOutputConnector`), then rows, then the whole-view call. A
  source refused before its first batch touches no sink; one refused part way is abandoned (`ViewBlockFallbacks`,
  `ViewRowFallbacks`) and the next source starts a new session. `Handed`, `Committed`, `_writingBatch` and the reset
  after a commit (§7.6) are PR 2's, shared. The whole truncate write enumerates the view (`EnumerateView`) instead of
  `CurrentView`, so a parallel view is no longer left formed until the next step.
- **The row source** (`RowStream`, `RowArrow`): the managed column writers (§7.7 decision 1) for every kind the row
  builders take; a batch cut by an upper bound on its buffers, validity included, as PR 2's; the last batch's rows let
  go at the next; sources merged in row-hash order. Rows come from `RunnerOutput.EnumerateShards` (a parallel view's
  `ShardViews`: each worker's integral, enumerated). `BlockedIndexedTrace.StreamRows` now encodes a waiting managed
  level into a scratch run (as `StreamEntries` does) instead of returning null, which materialized the view.
- **The index** (`OutputRowIndex.AddRows`): a blocked index integrates each batch at once (`IntegrateEntries(...,
  batchRun: true)`: compacted as a gathered run, concatenated where disjoint, not spilled mid-write); a managed one adds
  each row.
- **Delta** (`DeltaOutputConnector.BeginViewWriteAsync`): Truncate, a `TruncateSession` (T1, or T2 where the streamed
  append refuses: decision 2); Incremental, PR 2's session with rows as keys, declined where the streamed append refuses.
- **Tests** (`OutputByRowsTests`, 34): the oracle is a wrapper sink that hides the contract (the whole-view calls).
  Incremental and Truncate, W=1 and W=3, views as blocks and managed, batch limits of 1 and 7 rows and 1 byte, four
  batches; truncate from blocks too. T2 on a refusing table and on a partitioned one. A refusal part way (written
  whole), an out-of-memory part way (the budget error names the batch, no poison, no file left, the retry writes the
  view), a failure after a truncate commit, both modes. A third-party sink through the contract (batches within the
  limit, keys only in Incremental mode, the same rows as its whole call) and one without it (one whole call, no batch
  built). A parallel truncate write leaves no formed view cached. The row stream: every column kind as Arrow's builders
  make it; hash order, counts and the byte cut over three sources; a negative count dropped alone and refused merged.
  The index's row batches; `StreamRows` over an unfrozen level. `OutputFromBlocksTests`' refusal test now sees the
  refusal reach the row stream too (blocks, rows, whole). Mutants `rows-*` in `tests/mutants/memory.toml`.
- **The first mutant run** (19 `rows-*` mutants, `--only` in a separate worktree): 17 killed. Two survived, and each now
  has a test. `rows-cut-ignores-validity`: no test cut tightly enough with nulls in every column
  (`ARowStreamsByteCut_CountsItsValidityBitmaps`, eight nullable BIGINT columns, a limit one row's validity apart).
  `rows-contract-not-detected`: a runner that took every sink for a streaming one still wrote the whole view (the
  default declines), only after building a batch for nothing; `ViewRowDeclines` now counts it, and a sink without the
  contract must show none.
- **Copilot's review** (at `2f599ec6`) found two real issues:
  - *A pending-run overflow.* The rows not yet frozen were summed on their own (`WithPendingRun`), which overflowed
    when their subtotal passed a long but the total over the frozen runs fit. `ZSetBuilder` requires only the total
    to fit, and `MaterializeRows` sums everything at once. This came into `StreamRows` with this PR, and was already
    in PR 2's `StreamEntries`. Both now decline (null) on that overflow, and their callers read the trace whole,
    exactly. Test: `StreamRows_WhenTheUnfrozenRowsAloneOverflow_Declines`; mutant: `rows-pending-overflow-thrown`.
  - *A test read a batch after the next `Next()`,* which frees native buffers under `DBSPNET_OUTPUT_NATIVE=on`. It now
    checks the batch first.
- **Linux A/B** (TPC-DI SF=3 W=12, harness limits, DATAS off, 10 GiB heap hard limit, 5 interleaved rounds, medians;
  main `9f661f62` vs branch `2f599ec6`; `~/tpcdi-ab/stream71r-ab.sh`). Truncate mode: output 1367 → 1061 ms (−22%),
  output GC 357 → 191 ms, output peak RSS 10883 → 10613 MiB (−270 MiB, every branch round below every main round),
  run peak 11284 → 10700 MiB, now level with Incremental mode's. Incremental mode unchanged within noise (output
  1408 vs 1385 ms, output peak 10615 vs 10602 MiB). Drain flat in both modes.
- **CI's mutant run** (the whole of `memory.toml`) found two of PR 2's mutants this PR had blinded.
  `stream-session-done-before-trace` survived, and `stream-sink-not-reset-after-commit` was killed only outside its
  filter. Their tests retried a failed write "by rows", which meant the whole-view call before this PR. That call
  truncates only if the connector forgot the failed write. Now every first write after a failure goes to
  `BeginViewWriteAsync` first. There a Delta connector either streams, and the begin truncates whatever the table holds,
  or declines, and disposing the unbegun session forgets its writes. So a Delta connector that counts a failed write
  done, or that the runner leaves unreset, is reset before it matters. `stream-session-done-before-trace` is therefore
  equivalent and retired. `CompleteAsync` still marks the write done last, as a second guard.
  `stream-sink-not-reset-after-commit` now also runs `FailStopTests`' sink that cannot reset, which neither streams
  nor forgets. Both tests also gained an arm whose retry is whole (`RefuseStreamedAppend`, now settable after the
  failure), so the decline path is covered.
- **`rows-last-batch-kept`** was killed in CI only by its 600 s timeout. With `_rows` never cleared, a full list makes
  every later `Next()` return the same batch, and the runner tests write it without end. Its filter is now the row
  stream's own tests. Their loops are bounded by the rows streamed, so a repeated batch fails in seconds.

### 7.8 Issue #148: `PipelineRunner`'s truncate writes (design, 2026-12-24, main `1f46b530`)

§7.2 left `PipelineRunner` out of #71. This is its design, with the questions at its end.

**Who uses it.** Nothing in `src/` but its own file. Its users are tests: `PipelineRunnerTests`, `MiniPipelineE2ETests`,
`FailStopTests`, `QuarantineRunnerTests`, `IngestRejectionRunnerTests`, `DeltaConnectorTests`,
`ProgramRunnerCheckpointTests`, `NestedDeltaDeletionVectorTests`, and seven mutants in `failstop.toml`, `exactlyonce.toml`
and `dataerrors.toml`. The server (`DbspNetEngine`, and so ivm-bench) runs `ProgramRunner`; the demo and benchmarks run neither.
No sibling repository under `~/src` uses it either. README and ARCHITECTURE mention it as the single-query runner. It is
public API, but no package is published.

**What it holds today** (read from the code; the per-row sizes are §7.7's W=1 probe, which measured the same calls). It
runs one `CompiledQuery`, serial only, and accepts Truncate outputs only. Both write sites call `_query.ToArrowView()`,
which is `BuildArrow(CurrentView, expandByWeight: true)`, once per output:
- **`WriteOutputsAsync`** (`DrainAsync`, and the catch-up before a drain or checkpoint): for each output, the formed view
  (`CurrentView`: for a view held as blocks, every row decoded, about 675 B/row; IntegrateOp caches it through a weak
  reference, so the outputs share it), then the whole view as Arrow (66 B/row, native: Apache.Arrow's builders copy into
  `MemoryAllocator.Default` at `Build`) plus 128 B/row of managed growth buffers. Each output's batch is dropped after
  its write, but nothing disposes it, so its native buffers stay until the batch is finalized. Under a heap hard limit
  they are outside the limit. N outputs can leave N whole-view batches waiting for finalization.
- **`MaterialiseOutputs`** (`DrainPipelinedAsync`): builds all N batches at once on the engine thread, then waits for
  the previous tick's write and starts this tick's on a background task. So while tick t+1 is materialized, tick t's N
  batches are still being written: **up to 2N whole-view Arrow batches** live at once, plus the formed view. It has to
  build them on the engine thread because `CurrentView` is live and the next `Step` changes it.
- **No budget error.** An out-of-memory in either site propagates as itself (§6.4's last bullet). The write does not
  poison the runner, which is right: `_outputsBehind` stays set, and the next drain or checkpoint writes the view first.
  But the error does not name the view or say a retry is safe.

**Streaming and the overlap conflict.** A streamed write builds each batch from the view as the batch goes to the sink,
so the view must stay unchanged until the write ends. The pipelined drain's write-behind runs the write while the next
step changes the view. Options:
- **O1, drop write-behind.** `DrainPipelinedAsync` writes each tick's outputs on the engine thread after its step, as
  `DrainAsync` does. Read-ahead (source read and decode on a background task) stays. The sink's I/O is no longer hidden
  behind the next step. Simplest, and the write holds one batch. **Recommended**, because nothing outside the tests uses
  this path, so nothing measured loses the overlap.
- **O2, a captured snapshot.** On the engine thread, open the stream before the next step: `ViewStream.Open` /
  `StreamRows` capture the runs (each spilled file leased, §5.20; leases are locked) and encode the unfrozen level into
  a scratch run. Then drain the stream on the background task while the step runs. Costs:
  - It works only for a view held as blocks with no GC floor (no LATENESS). A managed view, or one with a floor, has no
    snapshot short of copying it whole, so those still need O1's synchronous write.
  - The captured runs stay alive until the write ends. If the next step merges or spills them, two versions of the
    view's runs are held at once, up to twice the view's state at the worst moment.
  - A second thread reads the block cache and loads spilled bodies while the step runs. This concurrency is new for a
    view trace: today only W>1 workers read the cache concurrently, and those are separate traces.
  - `IntegrateOp.EnumerateView` is lazy (`EnumerateWhole`), so the rows path would have to capture on the engine thread
    explicitly. An out-of-memory on the background task would be mapped there.
  More code than the rest of this PR, for a path with no measured user.
- **O3, one stream feeding every output.** Build each batch once and hand it to every output's session. This saves
  N−1 builds of CPU but no memory: with streaming, N outputs written one after another hold one batch at a time. N
  sessions would be open at once, and a failure or decline in one output leaves the others part way. **Not now**: every
  `PipelineRunner` test has one output, and a query has one view, so N sinks get the same rows.

**Shared core, a route through `ProgramRunner`, or deprecation.**
- **Share the streamed core (recommended).** Move `WriteFullStreamedAsync`, `StreamFullAsync`, `IOutputBatches` /
  `BlockBatches` / `RowBatches`, `StreamsFullWrites`, the batch buffers and `_writingBatch` out of `ProgramRunner` into
  an internal class (`FullViewWriter`) that both runners hold. `ProgramRunner` keeps its counters and test hooks by
  forwarding them. `PipelineRunner` wraps its query as a `RunnerOutput` (`QueryOutput`, `SerialOutput`'s shape over
  the query's `IntegratedViewHandle`: `EnumerateView`, `ViewTraces`, `ViewBytes`; `CompiledQuery` gains an internal
  `View`). It then gets truncate from blocks (R1), the row stream (R2b) and the public contract (S3) unchanged. The 13
  memory mutants on `ProgramRunner.cs` that sit in the moved code change their `file`.
- **Route `PipelineRunner` through `ProgramRunner`.** Not a small change. `ProgramRunner` drives a `CompiledProgram`
  with journaled batch commits (`CommitBatchAsync`). `PipelineRunner` drives a `CompiledQuery`, checkpoints by tick
  count, and has the pipelined drain. Making one a wrapper of the other changes the semantics of one of them.
- **Deprecate it** (`[Obsolete]`, pointing to `ProgramRunner` with a one-view program). Nothing outside the tests would
  notice. But it is also the tests' small fixture for fail-stop, quarantine and rejection, and deprecation does not
  remove the whole-view write until it is deleted. Separate from streaming either way.

**How the guarantees carry over.**
- **Truncate's one commit (exactly-once, #39).** Unchanged. A streamed write is one session: one transaction, one
  commit of the truncate and every batch's files (Delta: `TruncateSession`, T1 or T2). An abandoned session (a failure
  part way) aborts and deletes its files. A checkpoint still waits for the write (O1 makes that trivial), so no
  checkpoint records cursors past what the sinks hold. A truncate replaces the table whole, so a retry is idempotent.
- **The budget error (§6.4).** New for this runner. An out-of-memory in the output write becomes
  `DbspMemoryBudgetException` (`OutputWrite`, the view, its estimate, the batch in flight) through
  `Circuit.OutputBudgetExceeded`, as `ProgramRunner.WriteOutputsAsync` does. It poisons nothing; `_outputsBehind`
  stays set, and the next drain or checkpoint retries the write. If the circuit itself faulted during the write
  (`Circuit.Fault`; at W=1 nothing in the stream runs as a circuit job, so this is symmetry, not a known path), the
  runner is poisoned, as `ProgramRunner` does. The advice text is `ProgramRunner`'s (`OutputWriteAdvice`), which names
  no `/recover`.
- **Fail-stop poison.** Unchanged: only a push or step, or a restore, poisons. A failed write never poisons.
- **The post-commit reset (§7.6).** Not needed. A Truncate sink keeps nothing between writes (§7.7), so a failure after
  its commit only fails the batch.

**What stays whole after this.**
- A connector that does not implement `BeginViewWriteAsync` (the tests' `FakeOutputConnector`, any third-party sink)
  gets the whole-view `WriteViewAsync`, as in `ProgramRunner`. It is built from `EnumerateView` (not `CurrentView`) one
  output at a time, inside the loop. It is not disposed after the call: `WriteViewAsync`'s contract lets a sink keep the
  batch (the tests' fake does), so, as in `ProgramRunner`, its native buffers go when it is finalized. With O1 there is
  no longer a second tick's set of batches in flight.
- At W=1 the row stream drops a negative count (§7.7), so it never refuses part way. The block stream refuses (a GC
  floor) before its first batch, and the row stream takes over. So only a connector without the contract writes whole.
- With O2 instead of O1: a managed view, or one with a GC floor, in the pipelined drain.

**Questions (Curt).**
1. The overlap: **O1** (drop write-behind; recommended) or O2 (a captured snapshot, blocked views only)?
2. Share the streamed core (**recommended**), and do not route through `ProgramRunner`?
3. Deprecate `PipelineRunner`: **no, not in this PR** (recommended; a separate issue if wanted), or mark it `[Obsolete]`
   now?

**Decisions (Curt, 2026-12-24).**
1. **O1:** the pipelined drain drops write-behind; read-ahead stays.
2. **Share the streamed core;** `PipelineRunner` is not routed through `ProgramRunner`.
3. **No deprecation** in this PR.

**Built (2026-12-24).**
- **`FullViewWriter`** (Connectors.Abstractions) is `ProgramRunner`'s streamed full write, moved unchanged:
  `WriteFullStreamedAsync`, `StreamFullAsync`, the block and row batch sources, the contract check, the batch buffers
  (`BeginOutputWrite`, `EndOutputWrite`), the batch in flight (`WritingBatch`), the counters and test hooks. An Incremental
  output's state reaches it through `IStreamedFirstWrite` (`Handed`, `Committed`, `MarkWritten`), and the profile through
  a callback. `ProgramRunner` forwards its counters and hooks, so its tests are unchanged. Its four moved mutants
  (`stream-refusal-commits-part-of-the-view`, `stream-building-batch-unnamed`, `rows-refused-counted-written`,
  `rows-contract-not-detected`) now name `FullViewWriter.cs`.
- **`PipelineRunner`** wraps its query's stored view as a `RunnerOutput` (`QueryOutput`, over `CompiledQuery.View`, now
  internal) and writes each output through the writer: from blocks, else by rows, else one whole-view call built from
  `EnumerateView`. The pipelined drain writes on the engine thread after each step; `MaterialiseOutputs` and the
  background write are gone. The output-write budget error is mapped as in `ProgramRunner`, through
  `RootCircuit.OutputBudgetExceeded`. It does not check for a circuit fault, since the circuit is serial and nothing in
  the write runs on it. `OutputWriteAdvice` now also names `PipelineRunner`'s retry (its next drain or checkpoint).
- **Tests** (`PipelineRunnerStreamingTests`, 12): the oracle is the same Delta sink wrapped so it does not stream. A bag
  view and an aggregate, both drains, views as blocks and managed, batch limits of 1 to 7 rows, two outputs: the same
  tables, one streamed write per output per tick from the expected source, more batches than writes, no buffers held
  afterwards. A streaming sink that yields between batches sees the engine at the write's tick for every batch and
  commit (it would see later ticks with write-behind). An out-of-memory at the third batch, both drains, retried by a
  drain with no new input or by a checkpoint: the budget error names the view, its size and the batch, and names
  `PipelineRunner`'s retry and not `/recover`. The runner is not poisoned, no buffers or files are left, the table is
  unchanged, and the retry and the rest of the input reach the oracle. Mutants `pipeline-*` in `tests/mutants/memory.toml`.
- **No A/B.** No measured path changed. ivm-bench and the server run `ProgramRunner`, whose output write is the same
  code behind one more object (a forwarded property, an interface call to `MarkWritten`, a profile delegate). No
  benchmark runs `PipelineRunner`.
- **Verified.** Default suite and forced suite (6405 passed each); `run_mutants.py --check`. The mutant run in a
  separate worktree took the seven `pipeline-*` mutants, every `stream-*`, `rows-*` and `memory-output-*` mutant (the moved
  core and `ProgramRunner`'s output write), and every mutant on `PipelineRunner.cs` or `ProgramRunner`'s write
  bookkeeping in `failstop.toml`, `dataerrors.toml` and `exactlyonce.toml`: 68 mutants, 67 killed. The other,
  `pipeline-output-oom-not-mapped`, did not build as first written (the nullable analysis rejected its
  `writing is null`). Rewritten to drop the out-of-memory test instead, it is killed.

### 7.9 Issue #150: a negative count on a worker (2026-12-25, main `854506ad`)

**What happens.** A parallel view's full write streams each worker's view without summing them (§7.7). A row with a
negative count on some worker refused both streams part way: the block stream after it may have handed batches to the
sink, then the row stream, and the view was formed (`FormView`) and written in one call: three passes and the
whole-view peak #71 removed.

**How often.** §7.7 called it rare. That holds in the default mode only:
- **Default:** a table is sharded by its whole row's hash (`ShardedTableInput`), so a delete reaches the worker its
  insert did. Each worker's input integral is non-negative, and every operator keeps it so per worker (linear operators
  of a non-negative input; joins, aggregates and `DISTINCT` after an exchange see each key whole on its worker). A
  negative count needs an input that breaks the contract (a delete of a row never inserted).
- **`DBSPNET_SIGNED_INPUTS`:** a row at +1 and a never-inserted row at -1 that differ only in a column the view drops
  sit on different workers (W-1)/W of the time, and only their sum cancels. A probe at W=4 (`SELECT k, y FROM a`, 200
  such pairs) found 31 to 43 negative rows on every worker and an empty summed view; with the same rows inserted only,
  none.

**The fix.** Both streams sum equal rows across the workers inside their hash-order merge, where the rows of one hash
are adjacent:
- **`RowStream`:** when every source enumerates in hash order (`hashOrdered`), a row whose hash the next queued head
  shares starts a group: every queued head of that hash is taken (each source's next row is queued, so a colliding row
  of the same source joins too), equal rows summed (found by a lookup, so a hash many rows collide on costs one pass,
  not one per pair; a source holds each row once). The group's rows are taken
  in turn. A sum past a long either way refuses first, leaving it to the whole write, whose sum (`ZSetBuilder`) rejects
  it too (review: a sum below `long.MinValue` must not be dropped as merely not positive). Otherwise a sum that is not
  positive is dropped (as W=1 drops a negative count). A row no other head shares passes as before: one compare per row.
- **The sources.** `EnumerateView` is not hash-ordered: a blocked view returns its cached set when one is held, and a
  managed view its dictionary. `ParallelProgramOutput.ShardViewsInHashOrder` reads each worker's runs
  (`BlockedIndexedTrace.StreamRows`, the order the trace sorts by, `row.GetHashCode()`), or is null unless every worker's
  view is held as blocks and can stream. `FullViewWriter` passes it with `hashOrdered: true`; otherwise the old merge,
  which still refuses a negative count.
- **`ViewStream`:** the same group over block entries, as `StreamEntries` sums a worker's runs: the entries of a shared
  hash are decoded (`Key`) only to compare, and the first entry of each equal set stands for its sum. A negative count no
  longer refuses; a block of another layout and a sum past a long either way still do.
- **A worker's own sums.** `StreamEntries` summed a worker's runs as longs: a frozen `long.MaxValue` and a pending `+1`
  wrapped to `long.MinValue` before the stream's bounds check saw it, and the row was dropped (review, round 2; the
  wrap predates #150, at W=1 too). It now yields exact `Int128` sums, so the stream's one check covers the runs and the
  workers alike, and it finds equal rows by a lookup as `StreamRows` (`ConsolidateExact`) already did. The row path
  already summed exactly: `StreamRows` narrows a worker's sum with a checked cast, which throws as the whole write,
  reading the same rows, does.
- **What a group holds.** The rows of one hash, buffered whole, as each worker's own stream (`StreamEntries`,
  `StreamRows`) already buffers them: the batch limits do not bound a group, but a group is as large as the rows
  sharing a 32-bit hash.

**Cost.** The default mode pays one priority-queue peek and compare per row; a group (a hash collision, or the same row
on several workers) also decodes and compares its few rows. The block stream decodes nothing for unshared hashes. No
A/B: no default workload has a negative count on a worker, so no measured path changes beyond the peek.

**What still holds a whole view.** At W>1 under signed inputs, a view not held as blocks (`DBSPNET_TRACE_BLOCKS`
without `view`), or one whose worker cannot stream its rows (a GC floor on a waiting level): its row stream refuses as
before.

**Tests.** `ARowStream_OverSourcesInHashOrder_SumsEqualRowsAcrossThem` and `AStream_SumsEqualRowsAcrossTheWorkers` (three
sources: rows cancelled across two, +2 and -1, one worker only, only negative, two rows colliding on the hash; batches of
7; hash order kept; a sum past a long refuses, above or below, across workers or, for blocks, across a worker's run
and its rows not yet frozen; a worker's `StreamEntries` consolidated on its own; 3,000 rows on one hash across three workers' runs; the same sources not in hash order
still refuse).
`AParallelViewWithANegativeCountOnAWorker_StreamsItsFullWrites` (W=3, Incremental and Truncate, three batches): a view
whose workers hold negative counts streams from blocks and by rows with no refusal, managed views still refuse at their
first batch, and every arm leaves the whole-view call's table. Mutants `rows-hash-group-*`, `rows-sum-overflow-*`,
`rows-negative-overflow-dropped`, `rows-writer-not-hash-ordered`, `stream-hash-group-*`, `stream-sum-overflow-*`,
`stream-negative-overflow-dropped`, `entries-run-sum-wraps`, `entries-equal-runs-apart` in `tests/mutants/memory.toml`.

**Verified.** Default suite and forced suite (6784 passed each, 1 skipped); `run_mutants.py --check`. The mutant run
took every mutant on `RowStream.cs`, `ViewArrow.cs` and `FullViewWriter.cs` (the 11 new ones, and the old ones on the
code they share, `rows-merged-negative-not-refused`'s anchor updated): 36 mutants, 36 killed.
