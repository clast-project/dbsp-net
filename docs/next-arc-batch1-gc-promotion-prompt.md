# Starting prompt — next arc: what batch 1's GC is copying

> Kickoff written 2026-11-28, after the batch-1 re-profile (`docs/design-tpcdi-batch1.md` §6,
> commits e97e273 and d954af4). Paste the block below into a new session.

---

**TPC-DI batch 1: attribute the bytes the GC promotes, then scope the lever that removes the most of
them. Measure first; build nothing in this arc until a lever's ceiling is sized.**

**Goal.** GC pause is now the largest single cost of batch 1. Find out what the GC is copying, and
pick the structural lever that removes the most of it, with a ceiling. GC settings are already ruled
out (§6c). The arc's output is a design section, not code.

**What is known (measured 2026-11-28, SF=3, W=12, pin `76dbce8`; `docs/design-tpcdi-batch1.md` §6).**
1. **GC is about 40% of the drain.** The batch-1 drain is 8.8 s with the server image's
   `DOTNET_TC_CallCountingDelayMs=0`, and ~3.5 s of it is GC pause, with every worker stopped.
2. **Operator work has no hot spot (§6d).** `DBSPNET_PROFILE` now ranks operators by own work, with
   GC and exchange wait taken out. Summed over workers, the step is 51.7 s of work, 53.0 s of GC and
   11.9 s of wait (from a profiled run, which inflates GC). The top operator is 4.4% of all work.
3. **GC settings do not move it (§6c).** A 1 GiB gen0 budget takes 18% off GC pause but only 1.7%
   off the drain, for +2.2 GiB of peak RSS. DATAS off is neutral.
4. **The pause is copying survivors.** Every arm promotes 14–18 GB in batch 1:

   | arm | collections | promoted |
   |---|---|--:|
   | baseline | 10 gen0, 4 gen1, 5 blocking gen2 (4 of them LOH-triggered) | 18.2 GB |
   | 1 GiB gen0 | 3 gen1, 6 blocking gen2 | 14.4 GB |

   Batch 1 allocates 43.5 GiB, and the GC heap after it is ~6.9 GiB.
5. **Final state is ~5.3 GiB** (shared-arrangements Phase 0, measured at W=1):
   - intermediate join traces 34.6%;
   - windows ~21%, the only state still held as managed objects (0.83 objects per entry);
   - most traces are byte blocks (flat-trace-state arc).

   Since `81d352f` (the extended TPC-DS OOM fix) span blocks are **80,000-byte arrays, deliberately
   under the 85,000-byte LOH threshold**. So they live in the young heap and are copied like any
   other object.

**The question.** 14–18 GB promoted against a ~7 GiB final heap. Where does it come from?
Three hypotheses; they point to different levers:
- **H1: state, copied twice.** Final state goes gen0 → gen1 → gen2, so every surviving byte is
  copied up to twice. That includes the block `byte[]`s.
  - Lever: keep block memory off the GC's copying path: pinned (POH) or native buffers, a pool, or
    allocating directly into an older generation.
  - Check first why 81d352f chose 80,000 bytes, and what LOH or POH placement would cost.
- **H2: windows' managed objects.** They cost more to mark than their bytes suggest.
  - Lever: a block representation for window state.
  - Ceiling: windows' share of promoted bytes and of mark work, which is at most ~21% of state.
- **H3: in-flight deltas.** A bulk-load tick builds Z-sets with a million rows that are alive when a
  GC hits mid-tick, so they are promoted, and then they die.
  - Lever: smaller or reused delta buffers, or chunking a tick's delta.
  - Check what the bounded-memory arc's mid-batch spilling already does to a tick's delta before
    designing anything here (`docs/design-bounded-memory.md`).

These can all be partly true. The deliverable is the split between them.

**Instruments (in `tests/DbspNet.Tests/Scratch/IvmMultiBatch.cs` unless noted).**
- `IVM_GC_EVENTS=1`: each GC's generation, trigger, pause and promoted bytes.
- `IVM_TICK_LIVE=1`: per tick, the heap before a forced full GC, the live bytes after it, and the
  block state in it.
  - So promoted bytes per tick minus growth in live bytes per tick ≈ transient survivors (H3).
  - It perturbs timing; use it for bytes only.
- `IVM_STATE_CENSUS=1` and `IVM_TICK_CENSUS=<t>`: retained state by operator kind and structure
  (`StateCensus`). `IVM_CENSUS_DEPTH` sets the depth.
- `IVM_MEASURE_LIVE=1` / `IVM_HEAP_CENSUS=1`: retained bytes after batch 1, and what holds them.
- `IVM_ALLOC_TYPES=1` (allocation by type), `IVM_LOH_ALLOC=1` (LOH allocations by type).
- `DBSPNET_STATE_ATTRIBUTION=1`: retained state by view and role.
- None of these attributes **promoted** bytes by type. If the split needs that, the runtime's
  GC-survival events can (`GCHeapSurvivalAndMovement` keyword, via an EventListener or
  `dotnet-trace`). Building that small instrument is in scope.

**Harness.** `~/tpcdi-ab/rp.sh` (re-profile modes) and `~/tpcdi-ab/gc.sh` (GC A/B; it samples peak
RSS, because `PeakWorkingSet64` is 0 on macOS).
- Both run the ivm-bench server's settings: incremental output, broadcast ≤1000, server GC,
  background GC off, no snapshot dir, `spec-main2.json`.
- `BIN=<name>` picks `~/tpcdi-ab/bin-<name>`. Build one with
  `dotnet build tests/DbspNet.Tests -c Release -o ~/tpcdi-ab/bin-<name>`.
- Data is `~/src/ivm-bench/mount/raw/3/delta` (see memory `ivm-bench-local-datagen`).

**Rules (`docs/design-tpcdi-batch1.md` §3, plus this arc's lessons).**
- **Set `DOTNET_TC_CallCountingDelayMs=0`** in every local run. The server image sets it; without it
  the drain is 28% slower and the shares are wrong.
- Allocation and promoted bytes are close to deterministic, so trust them. Wall time needs ≥5
  interleaved runs per arm, and census or forced-GC runs say nothing about wall time.
- View row counts (and digests when comparing builds) must match on every run.
- Before trusting a memory number, check it isn't measuring a decoded cache (memory
  `shared-arrangements-phase0`).

**Questions the design must answer.**
1. **The split.** Of the bytes promoted in batch 1, how many are:
   - final state, by kind: block bytes, window objects, other managed;
   - and how many die later (in-flight)?

   Give it per tick for the two heavy ticks, and in total.
2. **Pause vs bytes.** Does pause track bytes copied or objects marked? Compare a block-heavy tick
   with a window-heavy one.
3. **A ceiling for each lever**, in GC pause and in drain time, at W=12.
4. **What a lever costs elsewhere.** Check each of:
   - restore and checkpoint (blocks are persisted);
   - bounded-memory mode and spilling;
   - peak RSS;
   - the extended TPC-DS OOM case that 81d352f fixed.

**Acceptance.**
- A new section in `docs/design-tpcdi-batch1.md`: the measured split, a ranked lever list with
  ceilings, and a recommendation.
- Build only if the top lever's ceiling is at least ~1 s of the ~3.5 s GC pause. Otherwise say so
  and stop.
- Any new instrument is committed with a gated test. Scratch probes stay local, per the Scratch
  convention.
- Update memory: what the split was, and which hypotheses were ruled out.
