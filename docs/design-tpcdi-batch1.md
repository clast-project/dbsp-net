# TPC-DI batch 1 at twelve workers: where the time goes, and the plan

Status: **goal met — parity in CI on 2026-11-14.** §1–§2 were measured at `2798958`. The levers that
shipped were broadcast joins (§4a), smallest-first input order (§4c) and byte-level string functions
(§4d). Further batch-1 work would be for a lead, not for parity.

**Result (ivm-bench PR #98, GCI SF10 preset, twelve workers, pin `86d0ce1`, run
[43549008875](https://github.com/mdrakiburrahman/ivm-bench/actions/runs/43549008875)).** Every
engine completed every batch.

| Engine | Batch 1 | Batch 2 | Batch 3 |
|---|--:|--:|--:|
| DbspNet | **1:31** | 0:01 | 0:01 |
| Feldera | 1:31 | 0:07 | 0:08 |

Batch 1 was 1:59 vs 1:34 on #96 and 1:52 vs 1:33 on #95 (§0).

**Since then (§6, 2026-11-28).** ivm-bench PR #119 (pin `76dbce8`, which adds ReadyToRun and
`DOTNET_TC_CallCountingDelayMs=0` to the server image) ran batch 1 in **0:54**, with only DbspNet in
that run. Locally the tiered-compilation setting alone cuts the SF=3 drain by 28%. After it, GC pause
is ~40% of the drain, and GC settings do not move it.

**Same-run Feldera number (ivm-bench `main` post-merge run
[46099555531](https://github.com/openivm/ivm-bench/actions/runs/46099555531), SF10, every local engine,
pin `76dbce8`).**
- Batch 1: DbspNet **0:53**, Feldera **0:43**. Feldera also moved: it was 1:31 on #98, the same CI
  preset. So batch 1 is ~1.23× behind again.
- Batches 2 and 3: DbspNet 0:00 / 0:00, Feldera 0:02 / 0:01.
- Why Feldera halved: two things changed at once, and neither was in ivm-bench's code.
  - **Hardware.** ivm-bench #118 moved the runner pool from `Standard_E32as_v4` (2 runners, Zen 2/3:
    EPYC 7452 or 7763v) to `Standard_E32as_v7` (3 runners, Zen 5 EPYC 9V45). Both have 16 physical
    cores with SMT, so the core count did not change; the per-core speed did. The 11-23 main run (pin
    86d0ce1) ran on `runner000000` (v4). This run and #119's dbspnet-only run (0:54) ran on
    `runner000002`, which exists only in the v7 pool. The next main run (46131505493, `runner000001`,
    v7) repeated it: feldera 0:42, dbspnet 0:53.
  - **Feldera's release.** ivm-bench runs `pipeline-manager:latest`. On 11-23 that was v0.388.0; both
    11-28 runs record v0.391.0. The range includes `c43087ca8` "[SQL] Optimize the RowNumber and Rank
    operators" (unused-field and key analysis now see through them; TPC-DI ranks heavily) and
    `484798976` (storage writes batched again past a file's first MiB).
  - **Batch-1 CPU-seconds** (container samples every 15 s, so ±15 s windows): Feldera 797 → 386 / 330
    at the same ~8 average cores; DbspNet 881 → 491 / 483 at ~10–11 cores. Feldera did less work per
    row (the release, or Zen 5 helping it more). Our drop mixes the new pin with the new hardware.
  - **The release is not it (M4, same hardware, 2026-11-28, `~/tpcdi-ab/feldera-ver.sh`, SF=3, 3 runs
    each, input checked at 4,539,963 batch-1 rows):**

    | | batch 1 | mean | CPU-s |
    |---|---|--:|--:|
    | Feldera v0.388.0 | 14.7, 12.6, 13.1 s | 13.45 s | 117 |
    | Feldera v0.391.0 | 13.3, 12.6, 13.6 s | 13.19 s | 112 |
    | Feldera, 11-11 (§4b) | 14.7, 13.7, 13.4 s | 13.9 s | 113–132 |
    | DbspNet, drain + output (5 runs) | | 10.07 s | |

    v0.391 is −2%, inside the noise. So CI's 1:29 → 0:43 is the v4 → v7 hardware.
  - **But the gap reproduces on the M4 inside ivm-bench's containers** (`~/tpcdi-ab/h2h.sh`:
    ivm-bench's `dbspnet.json`, both engines, same generated data, 3 runs each):

    | | batch 1 | mean | CPU-s |
    |---|---|--:|--:|
    | Feldera 0.391.0 | 13.3, 13.7, 13.3 s | 13.45 s | 112 |
    | DbspNet server, pin 76dbce8 | 15.6, 16.1, 16.0 s | 15.91 s (server's own `duration_s` 14.08) | 111 |

    That is 1.18× behind, against CI's 1.23×. So the comparison to chase is ours against ours:
    10.07 s native (IvmMultiBatch on macOS) against ~14.1 s for the server in a Linux container,
    with equal CPU-seconds to Feldera but fewer cores busy (~7 against ~8.3). The split, Linux and
    Docker or the server's code path, is `~/tpcdi-ab/ivm-linux.sh`: IvmMultiBatch in a Linux
    container, with data bind-mounted and copied locally.
  - **Where the container gap goes (M4, 2026-11-28).** IvmMultiBatch in a Linux container, arms
    interleaved, 3 rounds each, views identical to native in every run, allocation 43.4 GiB in all:

    | | drain + output | GC pause | gen2 |
    |---|--:|--:|--:|
    | native macOS | 10.07 s | 3.50 s | ~7 |
    | Linux, 14 CPUs, data on local disk or bind mount | 12.35 s | 4.4 s | 10–13 |
    | Linux, ivm-bench's limits (12 CPUs, 26 GB) | 13.28–13.51 s | 4.9 s | 12–13 |
    | **Linux, ivm-bench's limits, `DOTNET_GCDynamicAdaptationMode=0`** | **11.90 s** | 2.94 s | 5–7 |
    | the server through ivm-bench's harness | 13.76 s (its timer) | | |

    - Bind-mount I/O, the 26 GB limit, the spec, checkpointing and R2R (`DOTNET_ReadyToRun=0`:
      13.59 vs 13.76 s) each cost ≤ 0.26 s.
    - The 12-CPU limit (ivm-bench's resource_calc: main = cores − max(2, cores/6)) costs ~0.6 s.
    - **DATAS is the lever.** On Linux it doubles gen2 (the .NET 11 signature from the 11-17 tests).
      Turning it off saves 1.61 s under both CPU settings, in every round. On native macOS .NET 10 it
      had no effect, which is why it never showed up before. Under the harness limits, 11.90 s is
      1.13× ahead of Feldera's 13.45 s in the same harness.
    - **Confirmed through the real harness** (`srv-ab.sh`, our server image, 2 rounds × 2 runs, input
      checked): batch-1 processing 13.67 s (13.44–13.78) → **11.89 s** (11.74–12.19); batches 2/3
      unchanged at ~0.4 s.
    - **The harness also times us differently from Feldera.** Feldera's batch is its own
      resume→drained time (`_measured_duration_s`). DbspNet never set it, so its batch fell back to
      wall-clock from *before deploy*: program translation, compile (1.65 s), connector wiring and
      HTTP. That is ~2 s at SF=3 (harness 15.7 s against the server's 13.7 s) and ~3 s at SF10 in
      CI (0:53 against `duration_s` 50.3). The docstring says deploy is excluded "like Feldera's
      compile"; the code never did it (since ivm-bench #56). The CPU window opened before deploy too.
    - Both fixes are on ivm-bench branch `dbspnet-measured-duration` (local, not pushed): ef96d3c
      times DbspNet batches by the engine's duration and measures CPU from resume to wait, as for
      Feldera (4 unit tests, all failing without the fix). c5b3f38 adds
      `ENV DOTNET_GCDynamicAdaptationMode=0` to the server image. Locally together they should give
      ~11.9 s against Feldera's 13.45 s.
    - **CI confirms it** (draft PR openivm/ivm-bench#120, dispatched run 46166959424, SF10,
      `dbspnet,feldera`, runner000001 = v7, 15,980,434 batch-1 rows like every earlier run):

      | SF10, v7 | DbspNet b1 | Feldera b1 | DbspNet CPU-s |
      |---|--:|--:|--:|
      | main runs 11-28 (as shipped) | 53.2 / 53.4 s (server timer 50.3) | 42.7 / 41.7 s | 615 / 609 |
      | PR #120 | **43.4 s** (= server timer) | 42.3 s | 532 |

      DATAS off takes the server's own batch 1 from 50.3 to 43.4 s (−14%, as on the M4). The timing
      fix removes the other ~2.9 s. Batch 1 is 1.03× behind Feldera, not 1.25×; batches 2/3 are
      0.3 s against 2.2 s.
    - **Nexmark gate** (`~/tpcdi-ab/nx-linux.sh`: Linux container on the M4, 3M events, the benchmark's
      own GC config, 3 interleaved rounds): DATAS off / on geomean **1.061 at W=1** (17 queries,
      lowest q18 0.98) and **1.017 at W=14** (16 queries). No query is slower beyond the ±7% noise in
      all three rounds. Watch q0 at W=14: 0.96 / 0.96 / 0.84, median 0.95. PR #120 marked ready.
    - **GC settings re-checked on Linux** (they were native-only before; `ivm-knobs.sh`, ivm-bench's
      limits + DATAS off, 3 interleaved rounds, views identical, effective env recorded per run):
      reference 11.74 s; `DBSPNET_TRACE_BLOCKS_FREEZE=1` **11.24 s (−4.3%, 3/3 rounds, drain 10.0
      against 10.4 s)**; `GCgen0size` 1 GiB 11.64 s (noise); 256 MiB 11.86 s; `gcConcurrent=1` 12.44 s
      (+6%, so keeping background GC off is right). FREEZE=1 is the only one left.
    - **FREEZE=1 MADE DEFAULT 2026-11-28** (Curt's decision): `TraceBlocksMode.DefaultFreezeEntries = 1`;
      `DBSPNET_TRACE_BLOCKS_FREEZE=65536` restores the old behaviour. At every pressure level a trace now
      freezes every insert (bounded-memory §5.28's High rule, applied always). Tests:
      TraceBlocksModeTests.FreezeSetting_DefaultsToEveryInsert (a 65,536 mutant fails 5 cases). Default
      suite 3,934 passed. Forced and forced+critical fail 2 each: StateAttributionTests'
      `Footprint_SplitsAJoinsTracesBySide` and `ReadingABlockedJoinsMetrics_KeepsNoDecodedCopy`. Both fail
      at FREEZE=65536 under forced too, and pass in the default env, so they are not this change. The tests
      came in on 11-27 (7f7c269, 02c4114), after the forced suites last ran, and their byte and object
      counts don't hold under forced's 8 KiB span blocks. A third forced failure in one run did not
      reproduce.
    - Nexmark-in-Linux gate for the new default (`nx-linux.sh`, DATAS off, 65,536 against 1, 3
      interleaved rounds): geomean **1.009 at W=1**, 0.996 at W=14. W=14 doesn't use blocked traces,
      so 0.996 is the noise level. No query is slower beyond −7% in all three rounds. Not measured: the extended TPC-DS SF25 batch (hours long). Freezing earlier
      should lower its managed state, not raise it.
    - **CI with the new default doesn't show the local −4.3%.** #120 re-pinned to da8f827 (58123c9). The
      push's GCI run 46185635885 (runner000001 = v7, 15,980,434 rows, all engines) gave DbspNet **44.3 s**
      (550 CPU-s) against Feldera 41.8 s, 1.06× behind. The FREEZE=65536 run above gave 43.4 s / 532 CPU-s
      against 42.3 s. That's one run per arm, and the 11-28 main runs show ~±1 s run-to-run, so the
      +0.9 s is within noise: no measured CI gain from freezing every insert, and no shown loss. The
      dispatched comparison run (46185652935) landed on runner000000 and died on port 9000 again.
    - **Why we lead locally but trail on CI: the CI hardware, not the data size.** Both engines run a
      fixed 12 workers everywhere (Feldera's `workers: 12`, our `DBSPNET_WORKERS:-12`). A local SF10 run
      (`~/tpcdi-ab/h2h-sf10.sh`, the #120 worktree at da8f827, Docker VM 14 CPUs / 46 GiB, 2 runs, 15,980,434
      rows):

      | batch 1 | DbspNet wall | Feldera wall | DbspNet CPU-s | Feldera CPU-s |
      |---|--:|--:|--:|--:|
      | M4 local SF10 | 46.1 / 44.7 s | 49.2 / 49.0 s | 392 / 385 | 470 / 472 |
      | CI SF10 (v7, ~27 CPUs) | 44.3 s | 41.8 s | 550 | 493 |

      Feldera does the same CPU work on both machines (471 against 493), and the faster CI cores cut its
      wall time by 15%. We burn 41% more CPU on CI (389 → 550) and our wall time doesn't improve at all.
      The extra ~160 CPU-s with no speedup looks like spinning or contention that grows with the core count:
      server GC sizes itself to the CPUs it sees (~27 heaps and GC threads on CI, 12 locally), and the Zen 5
      VM spans several CCDs. Next: a CI A/B with `DOTNET_GCHeapCount=12`.
    - **CI A/B, server GC capped at 12 heaps (`DOTNET_GCHeapCount=0xC`): rejected.** Throwaway branch
      `dbspnet-gcheap12` (#120 plus that one env line), `dbspnet,feldera` SF10 dispatches. Two of three
      landed on runner000000 (one port 9000, one cancelled after 19 s).

      | CI SF10, runner000001 | DbspNet b1 | DbspNet CPU-s | Feldera b1 |
      |---|--:|--:|--:|
      | controls (#120 branch; 3 runs) | 43.4 / 44.3 / 41.9 s | 532 / 550 / 515 | 42.3 / 41.8 / 41.9 s |
      | 12 heaps (run 46204043553) | **54.2 s** | 526 | 41.6 s |

      CPU-s didn't move, so the extra heaps aren't burning the extra CPU. Fewer heaps just mean fewer GC
      threads and longer pauses (+10 s of wall time). The ~+35% CPU against the M4 (389 CPU-s) is in the
      work itself on x64/Zen 5, not in heap-count spinning. Our CI batch 1 also varies ±1.2 s between
      runs against Feldera's ±0.3 s; the control that tied (41.9 s each) shows the gap is 0–6%, not a
      steady 6%.
    - **Where CI's extra CPU goes: GC threads, not our code.** dbsp-net f5f9525 reports each batch's GC
      work in `/wait` (`BatchGcStats`); ivm-bench throwaway branch `dbspnet-gcstats` prints it. Same pin
      on both machines, SF10, 15,980,434 rows:

      | batch 1 | wall | CPU-s | GCs (0/1/2) | pause | heaps | GC CPU ≤ pause×heaps | rest of CPU ≥ | wall outside pauses |
      |---|--:|--:|--:|--:|--:|--:|--:|--:|
      | M4 local (2 runs) | 45.8 / 45.1 s | 388 / 387 | 41/14/14 | 15.4 / 14.6 s | 12 | ≤ 184 / 175 | ≥ 204 / 212 | 30.4 / 30.5 s |
      | CI (run 46205596564) | 41.7 s | 497 | 19/5/7 | 10.5 s | 27 | ≤ 283 | ≥ 214 | 31.2 s |

      Allocation is identical (158 GiB). Feldera: 41.9 s / 500 CPU-s on CI, 48.8 s / 464 locally. Outside GC
      pauses, our engine does the same CPU work on both machines (≥ ~210 CPU-s) in the same wall time (~31 s).
      The extra ~110 CPU-s on CI is 27 GC threads running through each pause instead of 12. That buys
      shorter pauses (10.5 against 15 s; fewer, bigger gen0s), so it isn't waste, and it explains why
      capping heaps at 12 cost +10 s. What CI doesn't give us is what it gives Feldera: Feldera's wall time
      drops 15% on Zen 5, but our non-GC time doesn't drop at all. A guess, not measured: our 158 GiB of
      allocation makes us memory-bound, and the M4's memory system is as good as the v7's. Either way, the
      CI-side levers are the known ones: allocation volume (the pauses and the mutator's memory traffic). No
      runtime setting is left to try.
  - Landmine: ivm-bench's datagen once silently produced a short SF=3 set (trade tables at 7–13%,
    2.73M batch-1 rows, Feldera 7.5 s). Check the "Batch 1 loaded source insert rows=" line before
    trusting a local harness number; the script now does.

**What the GC copies (§7, 2026-11-28).**
- 63% of batch 1's promoted bytes die later. 53 points of that are deltas in flight inside the heavy
  ticks, and 10 points are managed trace levels waiting to freeze.
- Blocks are 31% of promoted bytes but nearly free to copy. Pause tracks objects, not bytes.
- Freezing every insert is −0.73 s of drain. Nothing buildable clears the 1 s bar, so this arc built
  nothing.

**Where batch 1 allocates (§8, 2026-11-28).**
- SF=3 at W=12 allocates 45.8 GiB in its drain and output, about 700M objects. The census accounts for
  all of it: sampled bytes come to within 0.6% of the exact total, and each operator kind to within
  0.03 GiB.
- Two mechanisms waste ~8 GiB without touching the row model:
  - Every projected or keyed row is built twice: a fresh array, then a copy of it (4.6 GiB).
  - A blocked join decodes and boxes a trace entry's cells once per matching delta row, not once per
    entry (3.6 GiB).
- Nine candidates that keep the shared `object[]` row total ~15 GiB (~33%). Recommended first: decode
  once per entry (§8d).
- **Cut 2 shipped (§8e):** decode once per entry, default-on. SF=3 batch 1 allocates 3.05 GiB less
  (45.67 → 42.62). The Linux timing A/B: drain −9.8%, GC pause −14%. Views identical, Nexmark flat.
- **Cut 1 shipped (§8f):** projected and keyed rows adopt their freshly built arrays instead of
  copying them, default-on. SF=3 batch 1 allocates 4.64 GiB less (42.60 → 37.96; 74.5M copies → 0).
  The Linux timing A/B: drain −5.9%, GC pause −14%. Views identical, Nexmark flat. Together the two
  cuts are −17% of batch 1's allocation.
- **CI (ivm-bench #123, pin `d794222`, merged 2026-11-29):** batch 1 **36.0 s** against Feldera's 42 s.
  #120 at `da8f827` was 43.4 / 44.3 s, so −19%. Locally, pin against pin, the drain is −16%, so the
  local A/B tracks CI (§8f).
- **Cut 3 shipped (§8g):** the window operators' per-partition scratch, widened beyond §8c's two sites,
  default-on. SF=3 batch 1 allocates 2.69 GiB less (37.95 → 35.26). The Linux timing A/B: drain −1.8%,
  GC pause −11%. Views identical, Nexmark flat. The three cuts together are −23% of batch 1's
  allocation (45.76 → 35.26).
- **Cut 4 shipped (§8h):** `md5` over a `||` chain (dbt's surrogate keys) writes each part's text into
  one UTF-8 buffer and hashes it there, default-on. SF=3 batch 1 allocates 1.46 GiB less
  (35.26 → 33.80); `dim_trade`'s key projection goes 1,686 → 237 MiB and its 12 `System.String`s per
  row go to none. The Linux timing A/B: drain −2.3%, GC pause −12%. Views identical, Nexmark flat. The
  four cuts together are −26% of batch 1's allocation (45.76 → 33.80).
- **Cut 5 shipped (§8i):** an index operator whose key is bare columns probes its builder with the
  source row and builds a key row only for a new group (19.8M of 25.0M keys were garbage on arrival),
  default-on. One generic loop now computes every boxed row hash, the probe's included. SF=3 batch 1
  allocates 1.50 GiB less (33.80 → 32.30). The Linux timing A/B, 5 rounds: drain −2.8%, ex-GC −1.7%,
  GC pause −5%. The first 3 rounds were flat. Views identical, Nexmark flat. The five cuts together
  are −29% of batch 1's allocation (45.76 → 32.30).
- **Measured, not built (§8j):** cut 7 (single-row groups) stopped at its first measurement: 0.86 GiB,
  ~78% of it dies young. A survivor census by type found rows and their arrays are 53% of what the GC
  promotes outside blocks; boxed Booleans none, so cut 9 is dead. Next: one object per row
  (~1.95 GiB, 24 B and one object per row), probed in §8j and not yet designed.
- **Stopped at step 0 (§8k):** cut 10 (one object per row). An inline-cells row reads as fast as
  today's at a call site that sees one row class. At a site that sees several widths, or a mix of
  array and inline rows, it is 2–3.6× slower per cell, because the JIT can no longer inline the read.
  Nothing built. A revival needs a per-row span path in the shared readers, and every producer of a
  stream converted together.
- **Measured, not built (§8l):** boxed `Utf8String` cells. Strings are now ~1.4 GiB of batch 1's
  32.3 GiB (20.7M values, after cuts 2 and 4) and 1.22 GB of its 18 GB promoted. The largest lever,
  interning repeats at ingest and block decode, removes 0.81 GiB and at most 0.06 s of pause. Decode
  aliasing removes 0.30 GiB, one object per cell 0.6 GiB, and `SUBSTRING`/`TRIM` slicing and the cast
  fixes nearly nothing. Nothing built. No cut that keeps today's row and Z-set representation is left
  above the 1 GiB bar.

## 0. Why, and the target

ivm-bench's GCI run (SF10 TPC-DI, twelve workers each) has DbspNet's batch 1 at 1:59 against
Feldera's 1:34, so we take 1.27× as long. On #95 (`f02030d`) it was 1:52 against 1:33. Batches 2 and 3
are already 5–8× faster than Feldera's. Batch 1 is the bulk historical load: it builds every
operator's state from nothing.

The goal is parity on batch 1, which means cutting about 21% of our time. Locally (SF=3, M4 Mac mini,
the `IvmMultiBatch` recipe in the ivm-bench-multicore notes) batch 1 drains in **~15.7 s**, so the
target is **~12.4 s**, provided the SF10 ratio carries over to SF=3. That is unverified, and §4 step 1
checks it.

What is ruled out before starting:

- **Representation alone.** docs/design-columnar-batch1.md §8–§9 found serial batch 1 at about
  parity with Feldera's single core. The gap is in how the parallel step uses twelve cores.
- **GC settings.** They are the host's choice; ivm-bench sets server GC with background GC off.
  Only changes to what the engine allocates or keeps alive count.
- **Reverting bounded-memory work.** The ~5% that batch 1 lost since `f02030d` is spread across
  §5.4–§5.41 and has no single cause (design-bounded-memory.md §5.42; the commit and tick sweeps of
  2026-11-10). It comes back through the levers below or not at all.

## 1. The decomposition (SF=3, W=12, three runs)

New instrument: `IVM_STEP_PROFILE=1` in `IvmMultiBatch` prints each worker's step split into
exchange split, barrier wait, gather, and everything else (`StepProfiler`). `IVM_GC_EVENTS=1` now
also names each GC's trigger.

| | per worker (mean) | share of step |
|---|---|---|
| step | 14.2–14.5 s | |
| operator work ("other") | 8.6–9.6 s | 61–67% |
| **barrier wait** | **2.9–3.1 s** | **21%** |
| exchange gather | 1.0–2.3 s | 7–16% |
| exchange split | 0.5–0.6 s | 4% |

- **Drain = ingest + step.** Ingest is ~1.4 s (Arrow read + decode ~0.3–0.5 s, push ~0.7–1.0 s).
  Output writes come after the drain.
- **Busy time (step − wait):** the fastest worker is at 10.7–10.9 s and the slowest at 12.8–13.1 s,
  a 2.2 s spread. Workers are imbalanced, but no single worker is the bottleneck.
- **GC pause, 3.3 s of the drain, stops every worker at once.** It lands in all four buckets above:

| GC | count | pause | what triggers it |
|---|---|---|---|
| gen0 | 11–13 | 1.3–1.6 s | small-object allocation |
| gen1 | 3–5 | 0.3–1.0 s | small-object allocation |
| gen2, blocking | 2–4 | 0.65–1.06 s | heap growth (alloc_soh) |
| gen2, blocking | 4 | 0.17–0.51 s | **large-object allocation** (alloc_loh): 2.3 GB, 0.9 GB of it block `byte[]` |

  The young GCs copy 18.5 GB from gen0 to gen1 and 7–9 GB from gen1 to gen2. A bulk load keeps most
  of what it builds, so it is copied up about twice (state-representation §9.15). Gen2 GCs are
  blocking because ivm-bench turns background GC off. In October gen2 was background and ~0 ms.
  Now it is about a third of all GC pause.

**By tick** (step time, medians of five runs, `DBSPNET_TICK_TIMES=1`). Each tick ingests one source.

| tick | source | step | GC pause inside |
|---|---|---|---|
| 18 | batch1_trade_type | ~4.5 s | ~1.6 s |
| 1 | staging_daily_market | ~3.7–4.1 s | ~0.6 s |
| 11 | batch1_finwire | ~1.8 s | ~0.36 s |
| 14 | batch1_status_type | ~1.7 s | ~0.5 s |
| other 16 | | ~2.4 s | |

Two ticks account for 60% of the step. Tick 18 is the trade fan-out: dim_trade, fact_holdings, the
trades_history joins. Tick 1 is daily_market's windows: the 52-week running MIN/MAX and
market_volatility's offsets over 1.28M rows.

**By operator kind** (CPU summed over workers, `DBSPNET_PROFILE=1`). This includes GC pauses and,
for exchanges, barrier wait. Per-operator times move between neighbours from run to run as pauses
land differently (§5 lessons), so only the kind totals are reliable.

| kind | CPU-s | | kind | CPU-s |
|---|---|---|---|---|
| ExchangeIndexOp ×81 + ExchangeOp ×67 | ~67 | | IncrementalAggregate ×13 | ~18.6 |
| WindowAggregate ×30 | ~23.6 | | WindowOffset ×8 | ~7.0 |
| ApplyOp ×280 | ~21.4 | | everything else | ~5 |
| IncrementalInnerJoin ×37 | ~19.4 | | **total** | **~162** |

The single heaviest operators are daily_market's two WindowAggregates (ops 383 and 386, ~17 s summed,
~1.4 s of wall per worker in tick 1). That is ~8–13 µs of CPU per row for a running window over a
bulk load.

## 2. Where 3.3 s could come from

Each candidate below is sized from §1, as an upper bound for the bucket it attacks.

| # | lever | bucket | ceiling | confidence |
|---|---|---|---|---|
| A | Reduce barrier wait: find the exchanges that wait, then fix skew or co-partition so those exchanges disappear | wait 3.0 s | ~1.5–2 s | unknown until attributed (step 2) |
| B | Bulk-load path for running window aggregates (daily_market) | tick 1 ~1.4 s/worker | ~0.7–1 s | medium: 8–13 µs/row looks algorithmic, not per-row |
| C | Fewer blocking gen2s: pool block buffers so they stop triggering LOH gen2s; check what grows gen2 | GC ~1.2 s gen2 | ~0.3–0.7 s | medium: only the LOH part is direct |
| D | Overlap source k+1's read and decode with tick k's step | ingest 0.3–0.5 s | ~0.3–0.5 s | high, small |
| E | Cheaper exchange gather: hand buckets on without a second hash and insert | gather 1.0–2.3 s | ~0.5 s | low: some of the range is GC |
| F | Per-row work in the tick-18 fan-out (joins, ApplyOp row rebuilds) | operator work | open | low until tick 18 is profiled alone |

A and B are the two that could each cover a third of the target. C and D are cheap and
independent. E and F wait on measurement.

Feldera's structure is the reference (feldera-source-comparison): one LSM trace per operator, no hash
map on the row path, and merging off the step thread. On a bulk load that means sorted batches built
once. Our hash-indexed Z-sets build the same state through a hash table and then freeze it. That is
the long-run per-row difference. A–D work inside the current design.

## 3. Rules for every step

- Every lever is an **interleaved A/B, at least five runs per arm**. The same binary moved ±0.8 s
  between sessions on 2026-11-10. Sequential sweeps with three runs did not resolve 0.5 s.
- **Views must be identical** (`VIEW` digests) on every run. Batches 2 and 3 must not regress
  (~0.1 s each).
- **Allocation (`drain_alloc_gib`) is deterministic.** A lever that claims an allocation or GC win
  must show it there first.
- Spilling stays off by default. Nothing here may change bounded-memory mode's behaviour. Run the
  forced suites for anything that touches blocks.

## 4. Plan, in order

1. **A local reference point.** Run Feldera's SF=3 batch 1 on the M4 at twelve workers, so we have a
   local ratio and not just CI's. It runs in ivm-bench's Docker setup, so Curt runs the commands.
   Record Feldera's own batch-1 duration. If it's practical, also find out whether Feldera steps
   once per source or once per batch. If once per batch, our 20 ticks are a structural difference
   worth costing.
2. **Attribute the wait (lever A).** Record barrier wait per exchange operator (per worker, per
   tick) in `StepProfiler`, keyed by the operator index the profile already prints. Rank exchanges by
   total wait. Then, for the top ones, check whether the upstream operator is skewed (one worker's
   share of rows, from `split_rows` and `gather_rows`) or evenly spread (per-barrier fixed cost).
   This decides between skew handling and fewer exchanges.
3. **Window bulk-load (lever B).** Microbenchmark ops 383 and 386 alone on the daily_market input:
   per-row CPU, and how much of it is affected-range recomputation that a first load doesn't need.
   Compare with what a load that sorts once per partition costs. Build only if the microbenchmark
   shows ≥2× on the operator.
4. **Cheap wins (C, D), in parallel with 2–3.** Pool block `byte[]` buffers, and confirm with
   `IVM_LOH_ALLOC=1` that alloc_loh gen2s drop. Prefetch the next source's read and decode while the
   current tick steps.
5. **Profile tick 18 alone (lever F)** once A–D have landed, then re-rank what's left.
6. **Re-pin ivm-bench** when the local A/B shows a net gain against `f02030d`, the current upstream
   pin. Drop the Dockerfile's `git submodule update --init` step in the same commit.

## 4d. The finwire parse: byte-level TRIM, SUBSTRING and casts (2026-11-11)

§4c's guess, a regex compiled per row, was wrong: a constant `RLIKE` pattern is already compiled
once. The cost was in the string functions. `finwire_financial` cuts ~17 fields out of each
~550-byte line with `TRIM(SUBSTRING(line, …))`, then `CAST`s most of them.

- **`TRIM`** built a `HashSet<Rune>` and two lists holding every code point of its input on every
  call. Now it trims ASCII characters (plain `TRIM`, or an all-ASCII list) on the bytes. That's exact
  for any input: in UTF-8 a byte below 0x80 is always a whole code point, and every byte of a
  multi-byte code point is 0x80 or above.
- **`SUBSTRING`** walked the line from the start to count code points, three times per call. On
  all-ASCII strings (checked vectorised) positions are now byte offsets.
- **VARCHAR → INT/BIGINT/REAL/DOUBLE/DATE casts** decoded the bytes into a .NET `string` first. They now
  parse the UTF-8 bytes with the same `NumberStyles`. DATE reads the strict `yyyy-MM-dd` form, and
  anything the fast parse rejects falls back to the string path, so every accepted value and every
  error stays the same.

The parse operator went from 4.9 CPU-s and 1,536 MiB to 1.6 CPU-s and 273 MiB. `StringFastPathTests`
checks each fast path against the path it skips on random input, including multi-byte and malformed
UTF-8; four mutants each fail it.

The rows are spread evenly across workers, so the wall-clock gain is small. Three arms over five
rotated rounds, all three batches, views identical in all 15 runs (broadcast ≤ 1,000 and smallest
first wherever the build has them):

| | batch-1 drain | output | drain + output | alloc | batches 2 / 3 (with output) |
|---|---|---|---|---|---|
| `f02030d` (ivm-bench pin) | 15.42 s | 1.43 s | 16.85 s | 54.87 GiB | 0.12 / 0.13 s |
| `bb7a0ac` (§4c) | 13.04 s | 1.67 s | 14.72 s | 46.56 GiB | 0.13 / 0.13 s |
| **string fixes** | **12.92 s** | 1.63 s | **14.61 s** | **45.31 GiB** | 0.12 / 0.11 s |

Against the pin: drain −16%, drain + output −13%, allocation −17%. An earlier two-arm A/B that always
ran the string build second showed it 1.3% slower. With the order rotated it's level or ahead, so
read sub-2% wall differences from fixed-order pairs as noise.

**Follow-up pass (2026-11-11): the other per-row string conversions.**
- **Typed compiler:** its VARCHAR → number/DATE casts now use the same byte parsers. The first pass had missed them.
- **Number and boolean → VARCHAR (both compilers):** these format straight to UTF-8.
- **VARCHAR → DECIMAL:** decodes into a stack buffer, because the decimal library only parses `char` spans.
- **`JSON_EXTRACT_STRING`:** parses valid UTF-8 from the bytes and returns unescaped strings as their raw bytes.
- **`LIKE`:** a constant, case-sensitive pattern of literals and `%` matches on bytes as prefix, suffix and in-order middle pieces. Every other regex match (`ILIKE`, `_`, `SIMILAR TO`, `REGEXP_LIKE`) decodes into a stack or pooled buffer and matches the span. Byte matching is exact even for malformed values, because the decoder restarts at every non-continuation byte. The one exception is a pattern containing U+FFFD, which falls back to the regex for malformed values.

Each fast path has a property test against the path it replaces; 8 more mutants each fail them.

Left as they are:
- **Decimal → VARCHAR:** the library's UTF-8 formatter isn't public.
- **`STRPTIME` and TIME/TIMESTAMP/INTERVAL casts:** never seen in a profile.
- **Compile-time decodes:** these run once per query.
- **`LIKE` in typed views:** it still has no typed path, so a view using it falls back to the structural pipeline.

Measured on TPC-DI (5 rotated rounds, views identical): allocation 45.30 → 45.16 GiB, with drain within noise. Nexmark w1profile is byte-identical on all ten queries, because none of them use these functions. As expected, this pass is cleanup for workloads that use these functions, not a TPC-DI lever.

## 4c. Input order: load the dimensions first (2026-11-11)

Chasing the financials skew left over from §4a turned up a different cause. `financials` left-joins
`finwire_financial` to `companies` twice: on CIK for half the FIN records, and on company name for
the other half. Each half has a NULL key in the other join, and the CIK join never matches anyway
(`CAST(81 AS VARCHAR)` is `'81'`, the company IDs are `'0000000081'`). So ~49k rows get a NULL
`company_id`. That is the same SQL Feldera runs. But per-op tracing showed the window ops getting all
98,576 rows in **one** partition on one tick, then 102k rows of retractions and re-inserts on the
next. `companies` was still empty when `finwire` arrived.

That's the input order. Batch 1 ingests one source version per tick, in spec order. ivm-bench's spec
lists `staging_*` first and then `batch1_*` alphabetically, so `industry`, `status_type`, and the
five-row `trade_type` arrive at ticks 13, 14 and 18, after 2.3M fact rows. Until a dimension arrives,
every left join pads the facts and every inner join builds fact-sized state. When it lands, all of
that is retracted and recomputed, along with the windows and aggregates downstream. Ticks 14 and 18
(1.9 s and 3.1 s) were mostly this.

**Built (server, default on).** `DbspNetEngine` reads inputs smallest first, by the same Delta-log
counts broadcast uses (now read once). Inputs of unknown or zero size go last, in spec order.
`DBSPNET_INPUT_ORDER=spec` keeps the spec's order (`InputOrder`). The order isn't recorded with a
checkpoint: it changes no result and no state layout, and the tick journal replays by source name.
`DeployResult.InputOrder` reports it, and `IvmMultiBatch` follows the same default
(`IVM_INPUT_ORDER=spec` to compare).

Interleaved A/B, five runs per arm, broadcast ≤ 1,000 in both, all three batches, views identical in
all ten runs and to §4a's:

| | batch-1 drain median | output | drain + output | alloc | batches 2 / 3 |
|---|---|---|---|---|---|
| spec order | 14.30 s | 1.48 s | 15.76 s | 53.74 GiB | ~0.10 / 0.11 s |
| **smallest first** | **12.92 s (−9.7%; 5 of 5 pairs)** | 1.66 s | **14.43 s (−8.4%)** | **46.58 GiB (−13%)** | unchanged |

Against Feldera's 13.9 s (§4b), batch 1 is now 1.04× locally, down from 1.24× before §4a. Output
writes went up ~0.2 s; that's unexplained.

**Tried, not built: one engine step per batch.** Pushing every source and then stepping once gave a
drain of 11.74 s and 42.3 GiB in one run, with identical views. Drain plus output (13.9 s) was about
the same as smallest first, though, because output rose to 2.2 s. Batches 2 and 3 doubled to ~0.25 s.
And one tick holding the whole batch works against the bounded-memory work, whose spilling assumes a
tick per source. Smallest first gets most of the gain and keeps the per-source ticks.

**Still open in financials:** the NULL-`company_id` window partition (~0.3 s, once, on one worker)
comes from the SQL itself. Op 470, the `finwire_financial` parse, takes 4.9 CPU-s and 1.5 GiB for
102k lines (~48 µs and ~15 KB per line). It's balanced across workers, but that much per row looks
like a per-call cost, such as compiling the `RLIKE` regex on every call.

## 4b. Step 1 result: Feldera at SF=3 on the M4 (2026-11-11)

Feldera alone through ivm-bench's harness (`BENCHMARK_RUNS=3`, batches 100/1/1, the Feldera profile's
twelve workers with `adaptive_joins`, `pipeline-manager:latest`, inside Docker Desktop's Linux VM).
Its batch time runs from `/resume` until every output connector has finished writing, so it includes
output writes. Our `drain_ms` does not; the comparable figure for us is `drain_ms + output_ms`.

| | batch 1 | batches 2 / 3 |
|---|---|---|
| Feldera (3 runs) | 14.7, 13.7, 13.4 s (mean **13.9 s**); 113–132 CPU-s | 2.07 / 2.04 s |
| DbspNet, no broadcast (§4a, 5 runs) | 15.7 + 1.5 output = **~17.2 s** (1.24×) | ~0.1 + ~0.03 s |
| DbspNet, broadcast ≤ 1,000 (5 runs) | 14.4 + 1.4 output = **~15.9 s** (1.14×) | unchanged |

- **The SF10 ratio carries over.** Without broadcast we are 1.24× locally against 1.27× in CI, so the
  local loop is a fair proxy for GCI.
- **Broadcast closes about a third of the gap.** What's left is ~2.0 s at SF=3, so the target is
  ~13.9 s end to end, or ~12.5 s drain at our current 1.4 s of output writes.
- **Caveats.** The arms ran natively on macOS versus in a Linux VM, and Feldera's end time comes from
  polling, so read differences under ~0.5 s as noise. Batches 2/3 are dominated by Feldera's per-batch
  overhead, not its operator work.
- **Ticks per batch is still open.** The harness log doesn't show whether Feldera steps once per
  source or once per batch.

## 4a. Step 2 result: the wait is skew from tiny dimensions (2026-11-10)

New instrument: under `DBSPNET_PROFILE=1` the batch profile now prints **exchanges by barrier wait**.
That is each exchange's wait summed over workers, plus the max/mean of rows it sent and received per
worker (`OperatorProfile.WaitMs` / `SplitRows` / `GatherRows`, recorded by `StepProfiler` for whichever
operator a profiled circuit is stepping).

Total wait: 36.2 s summed over workers (3.0 s each), concentrated in two places:

- **trades_history: ~16.2 s, 45%.** The view joins 982k trades to `reference_trade_type` (5 rows) on
  `t_tt_id` and to `reference_status_type` (6 rows) twice. Hash-sharding the fact side on a key with 5–6
  values puts it on at most 5–6 workers. Exchange 218 lands its 982k rows at 11.37× the mean on one
  worker.
- **financials: ~25%.** Exchanges receive 6.5–9.8× the mean, and wrk_company_financials then waits
  4.6 s on 49k balanced rows.

**The broadcast join already existed** (`CompileOptions.BroadcastMaxRows` with `RelationRowCounts`, and
`DeltaRowCounts` to read sizes from Delta-log stats), but nothing set it. `IvmMultiBatch` now takes
`IVM_BCAST_MAXROWS=N`. Interleaved A/B, five runs per arm, all three batches, views identical in all 15:

| | batch-1 drain median | alloc | batches 2 / 3 |
|---|---|---|---|
| no broadcast | 15.59 s | 53.76 GiB | ~0.10 / 0.10 s |
| **≤ 1,000 rows** (trade_type, status_type, industry, tax_rate, audit) | **14.53 s (−6.8%; 5 of 5 pairs)** | 53.74 | unchanged |
| ≤ 30,000 rows (adds hr, date, prospect, customer_mgmt) | 14.83 s (−4.9%) | 55.65 (+1.9) | unchanged |

With broadcast on, total wait falls to 26.0 s. What's left is led by financials' skew (exchanges 484, 494,
496 at 6.5–9.8×) and by fact_trade exchange 245. That exchange's own rows are balanced, so it is waiting
on an upstream operator, the trades Distinct.

Feldera handles the same problem at runtime. ivm-bench's Feldera profile sets `adaptive_joins: true`,
and its `Balancer` (`crates/dbsp/src/operator/dynamic/balance/`) picks shard, broadcast, or balance per
join stream each step from observed key distributions, redistributing the integral when the policy
changes.

**Built (server, default on).** `DbspNetEngine` broadcasts dimensions of at most
`DBSPNET_BROADCAST_MAX_ROWS` rows (default 1,000; `0` or `off` disables) in a parallel deploy
(`BroadcastJoins`). Sizes come from the inputs' Delta-log row counts at deploy. A zero or unreadable
count counts as large, so an empty table, or a fact table staged after deploy, is never broadcast.
ivm-bench stages batch 1 before it starts the engine, so deploy sees the real sizes.

The choice is part of the plan's state layout, so a persistent deploy records `{max_rows, row_counts}`
under `compile.broadcast` in every snapshot's metadata. A restore compiles with the recorded values.
Without them, a dimension grown past the threshold compiles a hash join, and the restore fails with
"snapshot plan fingerprint mismatch". That is a loud failure, not wrong results, but the deploy is
blocked. `DeployResult` reports `BroadcastMaxRows` and `BroadcastInputs`. Tests are in
`BroadcastJoinsTests`; four mutants (ignore the recorded choice, count empty tables as small, drop the
metadata, drop the compile options) each fail them.

## 5. Lessons this pass rests on

- Per-operator wall time in a parallel run follows where GC pauses land. Two IntegratedViews went
  from ~55 ms to ~550 ms in two of three runs with no code change. Use kind totals, allocation, or
  per-tick wall.
- `DBSPNET_STREAM_RELEASE_FIRST_TICK=0` does not recover the 5% since `f02030d`. R0's real cost is
  ~110 ms in tick 0, the reader scan (§5.7).
- The engineered-wood 0.4.0 package (Release, 70 commits past the old submodule) costs ~1% of
  batch 1 against the submodule build.

## 6. Re-profile at `76dbce8`, and a GC-settings A/B (2026-11-28)

**Setup.** `~/tpcdi-ab/bin-76dbce8`: the pin ivm-bench now runs. At `c4e674e` the TPC-DI circuit is
identical, operator for operator. SF=3, W=12, as the ivm-bench server runs it: incremental output,
broadcast ≤1000, smallest-first input order, server GC, background GC off, no snapshot dir. The spec
is regenerated from ivm-bench main (`spec-main2.json`). Scripts: `~/tpcdi-ab/rp.sh` (re-profile) and
`~/tpcdi-ab/gc.sh` (GC A/B). Raw data: `~/tpcdi-ab/runs/rp/` and `~/tpcdi-ab/runs/gc/`. Every run
produced the same 43,272,656 view rows.

### 6a. The tiered-compilation setting, measured locally

The 11-27 re-pin A/B ran without `DOTNET_TC_CallCountingDelayMs=0`, which the server image sets
since #8. With it (3 interleaved runs per arm, medians):

| | without the setting | with it (as the image) |
|---|--:|--:|
| batch-1 drain | 12.23 s | **8.84 s** (−28%) |
| output | 1.50 s | 1.05 s |
| GC pause in the drain | 3.38 s | 3.48 s |
| drain allocation | 43.65 GiB | 43.48 GiB |

- The setting lets the runtime promote hot methods to optimized code at once, instead of after a
  delay. GC is unchanged, so the time outside GC fell from ~8.85 s to ~5.35 s.
- The image also has ReadyToRun, which a test-host run does not reproduce.
- These two together plausibly explain most of CI's 1:31 → 0:54. A same-run Feldera number comes
  from the post-merge "every local engine" run on ivm-bench main.
- **`jit_ms` in the RESULT line is CPU summed over threads, not wall.** `IVM_JIT_EVENTS=1` shows
  2.6 CPU-s of JIT in the drain, on 31 threads: mostly tier-1 recompiles (1.5 s) and on-stack
  replacement (0.6 s). That work runs alongside the step, not in front of it.

### 6b. Where the 8.8 s goes

From one profiled run (`DBSPNET_PROFILE`, `IVM_STEP_PROFILE`, `IVM_GC_EVENTS`, DATAS off). The
profiler inflates GC (6.0 s vs 3.5 s), so the shares below are indicative.

- **GC is the largest single cost: ~3.5 s of the 8.8 s drain, all workers stopped.** It was ~3.3 s of
  ~14 s on 11-10 (§1). The work around it shrank and GC did not.
- **Barrier wait is ~1.0 s per worker**, down from ~3.0 s (§1). Busy time is 7.75–8.59 s per worker,
  so the workers are balanced.
- **No exchange's own work stands out.** Exchange op 334 (`fact_holdings`) shows 10.6 CPU-s, but
  9.9 s of that is GC pause that landed inside it. All exchanges' own work, ex-GC, is ~10.4 CPU-s
  (~0.9 s per worker).
- **Operator kinds**, CPU summed over workers, GC included:

  | kind | CPU-s | | kind | CPU-s |
  |---|--:|---|---|--:|
  | IncrementalInnerJoin ×37 | 25.1 | | IncrementalAggregate ×13 | 9.0 |
  | ApplyOp ×142 | 11.9 | | WindowOffset ×8 | 9.0 |
  | WindowAggregate ×30 | 9.8 | | | |

  The heaviest single operators are:
  - `trades_history`'s WindowOffset (op 163), 6.2 s;
  - `daily_market_pulse`'s aggregate (op 289), 5.8 s for 1.28M rows into 732 groups;
  - `fact_watches`' join (op 241), 5.4 s.

  Per-operator time follows where GC lands (§5), so these are leads, not findings, until per-operator
  time is reported with GC subtracted, as it already is for exchanges. **Done in §6d:** with GC taken
  out, `fact_watches`' join is 0.6 s of work, not 5.4 s.

### 6c. GC settings: no lever

§0 ruled GC settings out as the host's choice. Since #8, though, the server image sets runtime `ENV`s
of its own, so a GC setting in our Dockerfile would be ours (unless ivm-bench's compose file
overrides it). So it was worth measuring.

Four arms, 5 rotated rounds (20 runs), all with the image's tiered-compilation setting and
`IVM_GC_EVENTS=1`. Peak RSS is the test host's, sampled every 0.25 s; `PeakWorkingSet64` is 0 on
macOS. Medians:

| arm | drain | GC pause | peak RSS | b2 / b3 drain |
|---|--:|--:|--:|--:|
| A: baseline (DATAS default) | 9.00 s | 3.62 s | 14.8 GiB | 102 / 104 ms |
| B: DATAS off | 9.09 s | 3.74 s | 14.8 GiB | 101 / 101 ms |
| C: B + `GCgen0size` 256 MiB | 8.96 s | 3.49 s | 12.9 GiB | 109 / 105 ms |
| D: B + `GCgen0size` 1 GiB | **8.85 s** | **2.97 s** | **17.0 GiB** | 111 / 109 ms |

- **D is the only arm that moves, and the gain is small.** It takes 18% off GC pause but only 1.7%
  off the drain (D beats A in 4 of 5 rounds, and the ranges overlap). It costs about +2.2 GiB of
  peak RSS. Not worth shipping.
- **DATAS off is neutral here**, unlike Nexmark at W>1 (datas-gc notes).
- **Why gen0 size barely matters** (GC events, one run per arm):

  | arm | collections | promoted |
  |---|---|--:|
  | A | 10 gen0, 4 gen1, 5 blocking gen2 | 18.2 GB |
  | D | no gen0 at all; 3 gen1, 6 blocking gen2 | 14.4 GB |

  The pause is the cost of copying what survives. On a bulk load that is the state being built, and
  no young-generation budget avoids copying it. Four of the gen2s in every arm are LOH-triggered.

**What this leaves.** Batch 1's biggest cost is now structural: managed state that is built on the
young heap and then copied up. The levers are building less of it as managed objects (the trace
blocks of flat-trace-state already do this for most traces; windows are the managed holdout,
shared-arrangements Phase 0), or allocating less in the first place (43.5 GiB per batch). Before
choosing between them, report per-operator time with GC subtracted (6b), so the operator ranking can
be trusted (done: §6d).

### 6d. Per-operator time with GC taken out

`DBSPNET_PROFILE` now reports every operator's **own work**: its step time less the GC pause that
landed inside it and, for an exchange, less its barrier wait. The barrier wait is taken from the
exchange's phases with its own GC already removed, so a pause during the wait is subtracted once.
This is `OperatorProfile.WorkMs`; `ExGcMs` is the GC-only version.
- A new table, "top operators by own work", ranks operators by it. Its header splits the summed step
  into work, GC and wait.
- The view, kind and per-worker tables gain `work` and `gc` columns.
- The imbalance table ranks by own work, so a GC pause on one worker no longer reads as skew.
- Tests are in `OperatorProfileWorkTests`. They cover the arithmetic, and a real circuit where a GC
  forced inside one operator is charged to that operator only.

**Sanity check.** Every worker is charged the same GC: 4,416 ms each in the profiled run. A
stop-the-world pause should produce exactly that, so the attribution adds up.

**The ranking, re-read.** From one profiled run; the profiler inflates GC. Summed over workers, the
step is **51.7 s of work, 53.0 s of GC, 11.9 s of wait**. Per worker, own work is 4.1–4.5 s, so the
workers are balanced.

| kind | work, CPU-s | GC charged to it | raw (as in 6b) |
|---|--:|--:|--:|
| IncrementalInnerJoin ×37 | 12.8 | 13.7 | 26.6 |
| all exchanges (×138) | 11.0 | 21.1 | 44.1 |
| ApplyOp ×142 | 9.3 | 2.9 | 12.2 |
| WindowAggregate ×30 | 6.3 | 4.3 | 10.6 |
| IncrementalAggregate ×13 | 4.9 | 3.9 | 8.8 |
| WindowOffset ×8 | 3.7 | 7.0 | 10.6 |

- **There is no hot operator.** The costliest one by own work is `trades_history`'s WindowOffset
  (op 163), at 2.3 s of work, 4.4% of all work. Next come two window aggregates (`trades` op 168,
  `daily_market` op 283) at 2.1 s each, then `daily_market_pulse`'s aggregate (op 289) at 1.6 s.
- **6b's leads mostly dissolve:**
  - `fact_watches`' join (op 241): 5.8 s raw, 0.6 s work;
  - exchange op 334: 10.1 s raw, 0.7 s work;
  - `daily_market_pulse`'s aggregate (op 289): 5.5 s raw, 1.6 s work.
- **So per-operator tuning has no single target.** Batch 1's cost is GC, about as large as all
  operator work combined, plus work spread thinly over ~400 operators. That points back to the
  structural levers in §6c, less managed state and less allocation, rather than to any one operator.

## 7. What the GC promotes in batch 1, and which lever removes it (2026-11-28)

**Setup.** As §6: `bin-76dbce8`'s circuit (`main` + this section's instrument), SF=3, W=12, the server's
settings with `DOTNET_TC_CallCountingDelayMs=0`, no snapshot dir unless stated. Scripts:
`~/tpcdi-ab/gs.sh` (modes `ev`, `surv`, `live`, `wall`), `gsjoin.py` (each GC joined to its block
bytes) and `gsfit.py` (pause against bytes). Raw data: `~/tpcdi-ab/runs/gs/`. Every run produced the
same 43,272,656 view rows.

**The instrument.** `GcSurvival` (Core; `DBSPNET_GC_SURVIVAL=1`, off and folded away by default):
- A site tracks the objects it allocates under a category through weak handles.
- A finalizer sentinel re-reads each one's generation after every GC. A rise out of gen0 is bytes that GC
  promoted out of gen0, and a rise to gen2 is bytes promoted out of gen1.
- A dead object is charged to the oldest generation it reached.
- `TraceBlock` tracks its message bytes (`block.bytes`) and its own object (`block.meta`). So every GC's
  promoted bytes split exactly into block bytes and the rest.
- `IVM_GC_EVENTS=1` now tags each GC with its number and the tick it fell in, without forcing any GC
  (`GC #n [drain t=15]`, `TICKGC`, `GCSURV` lines).
- Tests: `GcSurvivalTests`. A mutant that charges gen2 deaths to gen1 fails them.

A correction to the kickoff: 81d352f's 80,000-byte cap is for **file** span blocks (spill runs). In-memory
blocks are cut at 60,000 bytes (`BlockedIndexedTrace.BlockBytes`), below the LOH threshold, because LOH
blocks made a 12-worker freeze six times slower (flat-trace §3.1). Either way they are young-heap
objects.

### 7a. The split

**Batch 1's two heavy ticks** are tick 15 (`batch1_trade_history`: 21.3 GiB allocated, a 4.2 s
step, 8 GCs, 2.0 s pause) and tick 16 (`staging_daily_market`: 11.5 GiB, 1.9 s, 4 GCs, 0.9 s). Ticks
14–16 hold 92% of the drain's GC pause.

**Final state** (`IVM_TICK_LIVE`, after the drain) is 5.62 GiB, and 4.77 GiB of it is blocks. Non-block
state is only **0.85 GiB**: window write-back caches (~0.61 GiB, already built by tick 10), aggregate
caches and maps.

**Block bytes never die in batch 1.** Of the 4.6 GiB allocated, none is freed: there are no merges on a
bulk load (spine-compaction note), and every block byte is promoted exactly twice.

**The split of promoted bytes** (P0 + P1, the drain). Batch totals are means over 5 runs; the per-tick
columns are from one run, with the unfrozen-level share scaled to the 5-run total:

| | tick 15 | tick 16 | batch 1 |
|---|--:|--:|--:|
| promoted, out of gen0 + out of gen1 | 15.2 GB | 9.1 GB | **27.7 GB** |
| block bytes (final state) | 4.1 | 3.3 | **8.6 (31%)** |
| non-block final state (windows, caches, maps) | ≲ 0.3 | ≲ 0.3 | **≤ 1.8 (6%)** |
| unfrozen managed trace levels (die at freeze) | ≈ 1.6 | ≈ 0.7 | **2.7 (10%)** |
| in-flight deltas (the rest) | ≈ 9.2 | ≈ 4.9 | **≈ 14.6 (53%)** |

The rows are measured as follows:
- **Block bytes:** exact, from the tracker.
- **Non-block final state:** an upper bound, its final bytes promoted twice.
- **Unfrozen levels:** the counterfactual in 7c, freezing every insert (25.0 against 27.7 GB, means over
  5 runs each).
- **In-flight deltas:** the remainder.

**The unfrozen levels.** A blocked trace keeps a tick's delta as a managed level until 65,536 entries
wait, or until an idle tick freezes it. A managed level *is* the delta object ("integrating copies
nothing"). So a delta smaller than the threshold stays reachable from the trace after stream release
has dropped it, and lives on into the next tick.
- At the end of tick 15, 3.4M such entries (~2.1 GiB) are live.
- They are promoted to gen2 there, and die in tick 16 or 17, when each trace's next idle step freezes
  them.

**In-flight deltas** are the bulk. Operators step one at a time, each over the whole tick's delta, and a
delta lives from its producer to its last reader (§3b of bounded-memory). A 4.2 s tick with a GC every
~0.5 s catches 1–1.7 GB of them alive at each GC. Most are reached through old objects: `cards` roots are
0.55–1.58 GB per gen0, stacks 0.02–0.5 GB.

### 7b. Pause tracks objects, not bytes

Fitting each GC's pause against its promoted block bytes and promoted non-block bytes, pooled over 3
runs:

| GCs | fit | residual |
|---|---|--:|
| gen0 (n=27) | **52 ms + 2 ms/GB block + 118 ms/GB non-block** | 23 ms |
| gen1 (13), gen2 (17) | the two terms are collinear; not separable | 49 / 74 ms |

- **A block-heavy GC is the cheap one.** GC #16 (tick 15) promoted 1.59 GB, 0.99 GB of it blocks: 102 ms.
  GC #15 promoted 1.67 GB, 0.12 GB of it blocks: 206 ms. Block bytes are few large reference-free
  arrays, and copying them is close to a memcpy.
- **Ticks agree.** Per GB of non-block survivors, tick 15 (join- and block-heavy) pays 181 ms and tick 16
  (window-heavy) 158 ms. Window objects cost no more per byte than any other managed survivor.
- **The counterfactual agrees (7c, POH).** With block bytes promoted not at all (28.6 → 19.0 GB), young
  pause falls only ~0.19 s.

### 7c. The levers, measured

Two arms were timed in 5 rotated rounds against the baseline (wall mode, `IVM_GC_EVENTS=1` in every arm
as in §6c); the rest are single or 3-run byte runs. Medians:

| arm | b1 drain | GC pause | output | b2 / b3 drain |
|---|--:|--:|--:|--:|
| baseline | 9.04 s | 3.46 s | 1.10 s | 113 / 110 ms |
| `DBSPNET_TRACE_BLOCKS_FREEZE=1` (freeze every insert) | **8.31 s** (−8%) | **2.94 s** | 1.22 s | 100 / 96 ms |
| `DBSPNET_TRACE_BLOCKS_FREEZE=4096` | 8.48 s | 3.10 s | 1.22 s | 108 / 102 ms |

The output differences are GC landing in it, not work. Output is bimodal on whether a gen2 falls in the
output phase (0 vs 150–250 ms of GC), and ex-GC it is ~1.05 s in every arm.

**Freezing every insert.**
- What it removes: the unfrozen levels. Promoted bytes fall 27.7 → 25.0 GB, and allocation is
  unchanged (43.5 GiB).
- Pause −0.52 s, drain −0.73 s. The ranges barely overlap: baseline 8.42–9.33 s, freeze 8.19–8.52 s.
- It is the `High`-pressure behaviour (`HighFreezeEntries` = 0), already exercised by the bounded-memory
  suites.
- Its costs, one or two runs each:
  - Peak RSS is level: baseline 14.2 and 14.7 GiB, freeze 13.0 and 15.4 GiB.
  - The batch-1 checkpoint is 1.61 → 1.38 s, since there are no managed levels left to freeze.
  - Restore is level (156 vs 168 ms; view rows match).
  - Snapshots are the same size in every batch (1,435.5 / 1,438.1 / 1,438.6 MiB).
  - Batches 2 and 3 are level or faster.
- **The Nexmark gate (2026-11-28), passed.** `nexmark 3000000 10000 3 1` (W=1, 10,000-event ticks),
  alternating base, freeze, base, freeze, then a `DBSPNET_TRACE_BLOCKS=off` control:
  - Freeze ÷ base is 0.97–1.06 on every query, which is within this box's noise. The stateless q0 and
    q2, which have no traces at all, read 0.93 and 0.94.
  - The blocks-off control matches base too, so Nexmark's small ticks barely exercise blocked traces.
  - W=14 cannot move: the parallel Nexmark path compiles typed (`TypedPlanCompiler`), with no blocked
    traces.
  - `w1profile` B/ev is byte-identical in all three arms, since it is typed too, so it is no gate for
    this.
  - Raw data: `~/tpcdi-ab/runs/nx/`.
- **The suite passes with `DBSPNET_TRACE_BLOCKS_FREEZE=1`**: 3,927, twice.

**Bounded ticks** (a local probe: step whenever a record batch leaves ≥ 1 row pending, so a big version
becomes 7–10 ticks, at parquet-file granularity). Rejected: drain 18.2 s (+101%), allocation 87.6 GiB
(2×), GC pause up.
- `staging_daily_market` alone goes 11.5 → 46.5 GiB and 1.9 → 8.6 s. Its windows recompute affected
  ranges every sub-tick, and traces now hold several runs, so merges kill 3.8 GB of blocks.
- `batch1_trade_history`: −0.24 s of GC for +0.6 s of step.
- A bulk tick is the engine's efficient case.

**Block-backed deltas** (bounded-memory §5.15, `DBSPNET_STEP_SPILL_ROWS`): already measured there.
At 64K rows the drain doubles and GC pause rises 3.4 → 8.4 s, because every consumer decodes the blocks
back into fresh rows. Rejected for this purpose.

**Blocks on the pinned object heap** (a local probe, `GC.AllocateArray(pinned: true)` for every block
message; 3 runs). Rejected: GC pause 4.25–4.76 s against 3.58–4.02 s.
- Block promotion goes to zero (28.6 → 19.0 GB promoted).
- But young pause falls only ~0.19 s (gen0 + gen1 medians 2,062 vs 2,250 ms).
- And POH allocations count against the UOH budget, so gen2s rise to 7 (vs 5–6), each costlier.
- A native or pooled block store that escapes the budget is bounded by the young saving, ~0.2 s. It
  would also touch every block reader: restore, checkpoint `AppendRawAsync`, `LazyTraceBlock` loads.

**LOH-triggered gen2s.** 3–4 of the drain's gen2s are `alloc_loh` (0.4–0.6 s). `IVM_LOH_ALLOC=1` shows
2.2 GB of LOH allocation in batch 1:
- `byte[]` 0.93 GB (input side);
- `(row, row, long)[]` 0.32 GB;
- `int[]` 0.30 GB;
- then a tail.

Removing it would at best save those gen2s, and some would come back as `alloc_soh` gen2s. Not
measured further.

### 7d. Ranked levers, ceilings at W=12

| lever | ceiling, GC pause | drain | status |
|---|--:|--:|---|
| in-flight deltas reference-free or smaller (row / columnar representation, §24's Layer A) | ≈ 1.8 s (53% of promoted bytes, ~3/4 of non-block) | ≈ 1.8 s | no cheap form: bounded ticks +101% drain, block deltas ≈ 2× |
| freeze managed levels at once | **−0.52 s, measured** | **−0.73 s, measured** | an existing knob; below the bar |
| LOH-triggered gen2s | ≤ 0.4–0.6 s | ≤ same | not tried |
| window state as blocks (H2) | ≤ 0.2 s | ≤ 0.2 s | final non-block state is 0.85 GiB, mostly built by tick 10 |
| blocks off the copying path (H1) | ≤ 0.2 s | ≤ 0.2 s | POH: +0.6 s net |
| GC budget (§6c) | −0.65 s | −0.15 s | +2.2 GiB RSS |

**The hypotheses.**
- **H1 is ruled out.** Blocks are 31% of promoted bytes but almost nothing of the pause.
- **H2 is ruled out.** Windows' final managed state is too small, and it is built before the heavy ticks.
- **H3 is the answer:** 63% of promoted bytes are transient. 10 points of that are unfrozen trace levels,
  which one knob removes, and 53 points are deltas in flight inside the heavy ticks.

**Recommendation: build nothing in this arc.**
- No lever that can be built here clears the ~1 s bar. Freezing every insert is the best, at −0.52 s of
  pause (−0.73 s of drain).
- The one lever whose ceiling clears the bar, in-flight deltas, has no cheap form. Both cheap forms were
  measured as losses (bounded ticks, and block deltas in §5.15). What remains is making a delta row
  cost the GC less: fewer, smaller or reference-free objects per row. That is the row-representation
  arc (§24), not a GC change.
- **A separate, small decision:** `DBSPNET_TRACE_BLOCKS_FREEZE=1` as the default. It is −8% of
  batch-1 drain, neutral on RSS, restore and snapshot size, and faster on checkpoint and batches 2 and
  3. A better shape may be "freeze after the step that pushed the level", which keeps the same-step
  probes on managed rows. That gate is now passed (7c).

## 8. Where batch 1 allocates, and what to cut (2026-11-28)

**Why.** With ivm-bench #120, CI's SF10 batch 1 ties Feldera (~42 s each). Outside GC pauses our engine
does the same work on the M4 and on CI (~210 CPU-s, ~31 s of wall time), and no runtime GC setting is
left (status note). Batch 1 allocates 158 GiB at SF10, 3.64× the SF=3 figure. That volume drives the
pauses (§7) and the mutator's memory traffic. This section counts it by operator and type, and ranks
the cuts. Nothing in the engine changed: the instrument is diagnostic only and off by default.

**Setup.** HEAD (`fdc7b99`) plus the instrument, SF=3, W=12, as `rp.sh` runs the ivm-bench server:
incremental output, broadcast ≤1000, smallest-first input order, server GC, background GC off, no
snapshot directory, `spec-main2.json`, `DOTNET_TC_CallCountingDelayMs=0` and
`DOTNET_GCDynamicAdaptationMode=0`. Native macOS, because allocation is deterministic and
host-independent (`w1profile` note); no timing is claimed here. Scripts: `~/tpcdi-ab/census.sh` (modes
`plain`, `prof`, `census`), `census.py` (the join and the tables), `census2.py` (mechanism categories),
`census3.py` (counters), `census4.py` (per-kind detail). Raw data: `~/tpcdi-ab/runs/census/`. Every run
produced 43,272,656 view rows.

### 8a. The instrument, and whether it adds up

- **Per-operator bytes are exact and already existed.** `DBSPNET_PROFILE` charges each operator
  `GC.GetAllocatedBytesForCurrentThread` across its step on its worker thread (16e7d76).
- **Types come from sampling.** `IVM_ALLOC_TYPES=1` (an existing listener) samples
  `GCAllocationTick`: one event per ~100 KB allocated, giving thread, time, type and object size.
  Objects are estimated as bytes ÷ sampled object size. That is unbiased, because a sample is drawn in
  proportion to size.
- **New: `DBSPNET_ALLOC_CENSUS=1`** (`AllocCensus`, Core; with `IVM_ALLOC_CENSUS_DIR`). It records:
  - every operator step's Stopwatch interval, by OS thread;
  - the runner's phases (ingest read, push, step, output, checkpoint), each with its exact bytes from
    `GC.GetTotalAllocatedBytes`;
  - one 256 KiB marker allocation per thread. Its sampled event pins the event clock and thread id
    to ours: 14 markers agree to within 51 µs.
  - `census.py` puts each sample in the operator interval running on its thread at that time, or else
    in the phase running at that time.
- **New counters** (same switch): block-entry visits against output rows decoded from them, per join;
  groups, single-row groups and rows per indexed delta; and `StructuralRow.Of` copies and their bytes.
- **Excluded:** the profile report's own allocation (32.4 GiB: counting retained rows decodes every
  block), and the event listener's own thread (0.43 GiB).

**The check.**

| | exact | sampled |
|---|--:|--:|
| batch 1, drain + output | 45.75 GiB | 46.02 GiB (+0.6%: the listener) |
| inside operator steps | 39.92–39.98 GiB | 39.97–40.05 GiB |
| any operator kind | | within ±0.03 GiB of exact |

- Three census runs agree to 0.01 GiB, and the per-op totals to 0.06 GiB.
- The uninstrumented run (`plain`) allocates 43.51 GiB in its drain. The census drain is 43.74 GiB, so
  the instrument adds 0.23 GiB.

### 8b. The census

**By phase** (exact, GiB):

| ingest read | ingest push | engine step | of which operators | output | checkpoint |
|--:|--:|--:|--:|--:|--:|
| 0.41 | 2.50 | 40.83 | 39.95 | 2.02 | 0 (no snapshot dir) |

The step's 0.9 GiB outside operators splits into two parts:
- other threads during the step, 0.55 GiB, including 0.2 GiB of the listener's events;
- workers between operators, 0.16 GiB.

**By mechanism** (drain + output, GiB / objects):

| mechanism | GiB | objects |
|---|--:|--:|
| `object[]` (row cells, key rows, copies) | 13.29 | 195M |
| Z-set containers (ChunkedMap, entry and bucket arrays, ZSet, builders) | 9.23 | 56M |
| `byte[]` ≥ 32 KB (trace blocks ≈ 4.4, output buffers 1.2) | 6.10 | 0.1M |
| other arrays and lists (window sort buffers, exchange buckets) | 4.10 | 27M |
| boxed scalars (Timestamp 50M, Boolean 38M, Double 35M, Int64, Int32, Date32, Decimal128) | 3.71 | 165M |
| `StructuralRow` | 3.40 | 114M |
| `byte[]` < 32 KB (mostly `Utf8String` payloads) | 2.29 | 56M |
| `Utf8String` | 1.52 | 51M |
| `System.String` | 0.98 | 17M |
| other objects | 0.98 | 19M |

**By operator kind** (exact GiB, with the top types from sampling):

| kind | GiB | what it is |
|---|--:|---|
| IncrementalInnerJoin ×37 | 9.87 | block bytes 2.5; **trace-side cells decoded into output rows 4.2** (Timestamp 47M, Boolean 27M, Utf8String 29M + payloads); output rows 2.4 |
| ApplyOp ×142 | 7.79 | `object[]` 3.64 (2.1 per output row); containers 1.28; `System.String` 0.81 (`dim_trade`) |
| ExchangeIndexStepOp ×62 | 7.17 | `object[]` 3.31 (2 per row: the mapped row and its copy, the key and its copy); containers 2.38 |
| WindowAggregate ×30 | 4.98 | output rows 1.6; per-partition lists, arrays and LINQ iterators 1.8; containers 0.9 |
| IncrementalAggregate ×13 | 3.10 | blocks 0.7; containers 1.2 |
| WindowOffset ×8 | 3.00 | output rows 1.0; per-partition lists and arrays 0.9; containers 0.55 |
| ExchangeIndexOp ×11 | 1.55 | as ExchangeIndexStepOp |
| ExchangeOp ×50, ExchangeStepOp ×1 | 1.14 | split buckets, rows |
| IntegratedView ×18 | 0.63 | blocks |
| IncrementalLeftJoin ×6, the rest | 0.75 | |

**Ingest push** (2.50 GiB) is the rows built from Arrow, including a copy of each one (0.34 GiB, below).
**Output** (2.02 GiB) is 1.24 GiB of Parquet encode buffers ≥ 32 KB, plus Arrow arrays.

**The top operators** (exact MiB):

| op | view | MiB | what dominates |
|---|---|--:|---|
| 165 ApplyOp | dim_trade | 1,780 | `md5(cast(...) \|\| '-' \|\| ...)` through .NET strings: 12 `String`s per row |
| 336 join | fact_holdings | 1,725 | a 13.6K-row trace decoded 3.79M times |
| 168 WindowAggregate | trades | 1,685 | whole-partition recompute through two Z-sets per partition |
| 286 / 283 WindowAggregate | daily_market | 1,555 / 1,388 | sort buffers, output rows |
| 367 WindowOffset | market_volatility | 1,525 | as above |
| 163 WindowOffset | trades_history | 1,393 | as above |
| 334 ExchangeIndexStepOp | fact_holdings | 1,062 | rows and keys, each copied |

### 8c. Candidate cuts, ranked by GiB removed

GiB are at SF=3; ×3.64 gives SF10. Each figure is after the cuts ranked above it. "Measured" means
computed from exact counters; "estimated" means computed from sampled types and the code.

**Keep the shared `object[]` row model:**

1. **Stop copying freshly built rows: 4.6 GiB, 75M arrays (measured; an upper bound).**
   - Mechanism: `ApplyMap`, `ExtractKey` and ~20 other `PlanToCircuit` sites fill a new `object?[]` and
     pass it to `IRowCodec.BuildRow(schema, ReadOnlySpan)`. `StructuralRowCodec` then copies it
     (`StructuralRow.Of`).
   - Counted copies: ApplyOp 1.85, ExchangeIndexStepOp 1.67, ExchangeIndexOp 0.32, ingest push 0.34,
     the rest 0.42 GiB.
   - Fix: an owning overload (`BuildRow(schema, object?[])`) that adopts the array, as `BlockedJoinSpec`
     already does (`static cells => new StructuralRow(cells)`), at every site whose array is fresh and
     untouched afterwards.
   - Cost: S. One codec method; audit each site.
   - Risks:
     - A site that reuses its scratch array must keep the copy. Push may be one; the audit decides.
     - The copy dies at once, so this cuts GC count and memory traffic, not survivors.
     - Nexmark compiles typed and does not take these paths, so its gate can't fail here.
2. **Decode a blocked trace entry once per probe: 3.6 GiB of 4.2 GiB, ~130M objects (measured).**
   - Mechanism: `BlockedJoinOp`'s `DeltaOnLeft.Entry` / `DeltaOnRight.Entry` call `Emit` for each
     matching delta row, and `Emit` boxes the block entry's cells again (`ValueCellsInto`).
   - Fan-in is high, because blocked traces are mostly dimension-side:

     | ops | fan-in |
     |---|--:|
     | `trades_history` 149 / 155 / 161 (status and type lookups) | 20,000–26,000× |
     | `fact_holdings` 336 / 339, `fact_market_history` 361, `watches_history` 232 | 550–890× |
     | `trades_history` 143, `fact_holdings` 333 | 2.5–5× |

   - Fix: decode the entry's value cells once into a scratch array, then copy the references into each
     output row. That is what the managed-row path (`Copy(right, ...)`) already does, so boxed cells are
     shared across rows as they are today for managed traces.
   - These cells live in the join's output delta until its last reader, so they are part of §7's
     in-flight bucket (53% of promoted bytes). This cuts survivors as well as garbage, and the decode CPU
     too.
   - Cost: S. Two visitor methods, the `Left` output mode, and pointing the residual's `Candidate` at
     the decoded cells.
   - Risks:
     - Correctness is low-risk: cells are immutable, and sharing is the managed semantics.
     - Bounded memory: one scratch row per probe, nothing retained.
     - Nexmark: not on its typed path.
3. **Window per-partition scratch: ~1–2 GiB (estimated; the ceiling is 2.7).**
   - Mechanism:
     - `PartitionedWindowAggregateOp`'s whole-partition recompute (lines 526–527) builds two Z-sets per
       partition through LINQ, only to aggregate them (`trades` op 168).
     - `OrderedPartitionStore` builds a new `List<(row, weight, value)>` per partition read, grown by
       doubling (lines 946, 1073, 1097, …).
   - Fix: aggregate over the entries directly, and reuse per-operator buffers across partitions.
   - Cost: M. Several sites, and the write-back caches (0.61 GiB of final state) must stay as they are.
   - Risk: bounded memory. `OrderedPartitionStore` is the window spill and residency path, and its
     suites must pass.
4. **Hash md5 surrogate keys over `||` in the UTF-8 buffer: ~1.3 GiB, ~12M strings (estimated).**
   - Mechanism: `md5(concat_ws(...))` is already fused (§5.36). dbt's surrogate key is spelled
     `md5(cast(coalesce(cast(x as varchar), '…') || '-' || … as varchar))`, which goes through .NET
     strings. Only `dim_trade` (982K rows) is large; the other five dims are <20K rows.
   - Fix: recognise the `||` / `COALESCE` / `CAST AS VARCHAR` chain under `md5`. Write each cast's text
     into the buffer as bytes, and build only the final `Utf8String`.
   - Cost: S–M.
   - Risk: `sk_trade_id` is an output column, so each cast's text must be byte-identical. Watch
     timestamp formatting under `NumericDialect.Feldera`.
5. **Allocate a key row only for a new group: ~1.2 GiB, ~39M objects (estimated, after 1).**
   - Mechanism: indexed deltas take 24.8M rows into 5.17M groups, so 19.6M key rows are garbage on
     arrival.
   - Fix: probe the builder's map with (row, key indices) and build the key only on a miss.
   - Cost: M.
   - Risk: the probe's hash must equal `StructuralRowHash` of the key row. Three implementations must
     already agree (row-hash note), and this makes a fourth.
6. **Fewer hash buckets in `ChunkedMap`: ~0.7 GiB (estimated).**
   - Mechanism: `Initialize` allocates two buckets per entry slot (`AllocateBuckets(size * 2)`), 8 of
     every 32 bytes per slot. That is ~1.3 GiB under the 4.0 GiB of `Entry[row, Z64]` arrays alone.
   - Fix: one bucket per slot, as `Dictionary` uses.
   - Cost: S.
   - Risks:
     - Chains get longer (CPU).
     - Every Z-set uses it, Nexmark included, so this is the one candidate the Nexmark gate really tests.
     - Enumeration order and digests are unchanged, since entry order doesn't depend on buckets.
7. **Single-row groups without a map: 0.53 GiB, 16M objects (measured).**
   - Mechanism: 3.10M of 5.17M indexed groups (60%) hold one row. Each costs a builder, a `ChunkedMap`,
     `Entry[1]`, `int[2]` and a `ZSet`: 184 bytes and 5 objects.
   - Fix: a single-entry `ZSet` form with no map.
   - Cost: M–L. Every reader of `ZSet` meets the new form.
   - Risk: broad, and Nexmark exercises it.
8. **Output Parquet buffers pooled per writer: ~1 GiB (estimated).** Outside the step. Cost M
   (EngineeredWood).
9. **Cache the two boxed Booleans: ~0.3 GiB after 2** (0.86 GiB and 38M objects before it). Cost S.
   Risk: any `ReferenceEquals` on a box (none known).
10. **Exchange split buckets: ≤ 0.3 GiB.** They are already `ChunkedList`s, so growth copies little. Not
    worth a slot.

Together, 1–9 are ~15 GiB of 45.8 (~33%), ~13 GiB of it in the step. At SF10 that is ~50 GiB of 158.

**Change the model:**

11. **Typed or columnar cells (§24's Layer B):** what remains of `object[]`, `StructuralRow`, boxes and
    strings after 1, 2 and 9, ~16 GiB. Size XL, and §23 found that typing views costs live state.
12. **Sorted-batch deltas instead of a hash map per operator per tick (Feldera's model; Layer A):** most
    of the 9.2 GiB of Z-set containers. This keeps the row but replaces the container. Size XL, and the
    spine-versus-flat history applies.

### 8d. Recommendation: build 2 first, then 1

- **Why 2 first, although 1 is bigger.** Both are small, and both are exact counts rather than
  estimates. Three things favour 2:
  - Its objects survive. The cells live in join output deltas through the heavy ticks (§7's 53%),
    where 1's copies die at once.
  - It removes decode work too, not just allocation.
  - It touches one file and no API.
- **1 follows at once**, after the per-site audit.
- **The two are independent**, so their savings add: ~8.2 GiB together, 19% of batch 1.

**A/B plan for 2.**
1. **Arm switch.** Build it behind a temporary `DBSPNET_JOIN_DECODE_ONCE` (on, with `=0` restoring
   per-row decode), so one binary runs both arms. Retire the switch when the change is accepted.
2. **Tests.**
   - A unit test where one block entry matches N delta rows: the output is identical, and the
     `JoinBlockDecodes` counter reads one per entry. A mutant that decodes per row fails it.
   - The default suite, and the forced and forced+critical bounded-memory suites. Two
     `StateAttributionTests` already fail under forced (§6, status note).
3. **Allocation, native.** One census run per arm. Pass if join trace-side cells go 4.2 → ~0.6 GiB and
   the drain 43.5 → ~39.9 GiB, with every view's row count and digest identical.
4. **Timing, in the Linux container.** `~/tpcdi-ab/ivm-knobs.sh` with ivm-bench's limits (12 CPUs,
   26 GB), DATAS off, `DOTNET_TC_CallCountingDelayMs=0`:
   - ≥ 3 interleaved rounds (5 if the difference is under 5%), arms as env;
   - record drain + output, GC pause, gen0/1/2 and promoted bytes;
   - views identical in every run.
5. **Nexmark gate.** `~/tpcdi-ab/nx-linux.sh`, W=1 and W=14, 3 interleaved rounds, no query slower
   beyond the −7% noise in all three. Nexmark compiles typed and barely uses blocked joins, so this is a
   no-regression check, not a test of the change.
6. **Ship bar.** Allocation −3 GiB or more, drain not slower, every gate passed. Then CI SF10 through an
   ivm-bench re-pin (Curt's to dispatch).

### 8e. Cut 2 built: decode once per entry (2026-11-28)

**What changed (`BlockedJoinOp`).**
- When a block entry meets more than one delta row, it is decoded once into a per-operator scratch row.
  Every output row it joins then copies the references, so the boxed cells are shared, as a managed
  trace row's are. A residual reads the decoded cells.
- With one delta row the entry is read as before: straight into the output row, and lazily for a
  residual, which boxes only the cells it reads. Sharing gains nothing at fan-in 1, and decoding the
  whole entry would cost the residual-heavy SCD shape cells it never reads.
- Left-mode semi-joins (`L ⋈ dr` with a residual) build the entry's row once and share it.
- The A/B switch `DBSPNET_JOIN_DECODE_ONCE` is gone. The census counter `JoinBlockDecodes` now reads
  one per decoded entry.

**Tests.**
- `BlockedJoinTests.BlockEntry_MatchingManyDeltaRows_IsDecodedOnce`, with and without a residual. One
  block entry matches 40 delta rows on each side of the join. The output must equal the managed
  twin's, and the 40 output rows must share the entry's boxed cells (`Assert.Same`).
  - The counter could not be the check, because `AllocCensus.Enabled` is fixed per process.
  - The test turns step spill off: a spilled output delta decodes its cells again on read.
- Mutants:
  - per-row decode (the switch at `=0`, re-decoding inside either side's loop, `DecodeOnce` → false)
    fails it;
  - decoding at fan-in 1 too (the measured arm) passes, as it should, since that is also correct.
- Suites on the final code:
  - default: 3937 passed;
  - forced: only the two `StateAttributionTests` that fail on HEAD under forced (checked on HEAD);
  - forced+critical: those two, plus one `GcSurvivalTests` flake. A GC from a parallel test landed in
    its window, and the test passes 5/5 alone under the same env.

**Allocation (native census, SF=3, W=12, as §8a; GiB).**

| | per-row (`=0`) | measured arm | final |
|---|--:|--:|--:|
| batch 1, drain + output | 45.67 | 42.63 | **42.62** |
| step | 40.75 | 37.69 | 37.69 |
| IncrementalInnerJoin ×37 | 9.87 (181M obj) | 6.82 (76M) | 6.78 (76M) |

- **−3.05 GiB, 105M objects.** The trace-side cells collapsed:
  - Timestamp 1.06 → 0.05 GiB;
  - Utf8String 0.86 → 0.15, plus 1.0 GiB of its payload `byte[]`s;
  - Int64 / Double / Int32 0.43 → 0.16.
- **Not the 3.6 predicted.** §8b counted the joins' 27M `Boolean`s (0.61 GiB) as trace-side cells,
  but they stay at 0.62. They are not decodes: op 336 (`fact_holdings`) allocates 264 MiB of them, ~3
  per candidate pair, from its residual's boxed intermediates. Cut 9 (cache the two boxed Booleans)
  removes them.
- Every view's row count and digest are identical across all three runs and the §8a baseline.

**Timing (`ivm-knobs.sh`: Linux container, 12 CPUs, 26 GB, DATAS off, `CallCountingDelayMs=0`,
per-GC lines in both arms, 3 interleaved rounds).** The measured arm.

| | drain s (r1 / r2 / r3) | drain + output s | GC pause s | GCs gen0 / 1 / 2 | promoted GB |
|---|---|--:|--:|--:|--:|
| per-row | 10.65 / 9.99 / 10.16 | 11.53 | 2.74 | 11.7 / 3.7 / 5.3 | 26.3 |
| decode once | 9.59 / 8.98 / 9.21 | **10.43** | **2.36** | 10.3 / 3.3 / 5.7 | 23.3 |

- Drain −9.8%, faster in every round; drain + output −9.5%.
- GC pause −14% and promoted bytes −12%. That fits §7: the shared cells were in-flight survivors, not
  just garbage.
- Views identical in all six runs. With a gain over 5%, three rounds meet §8d's bar.

**Nexmark gate (`nx-linux.sh`, 3M events, W=1 and W=14, 3 interleaved rounds, measured arm).**
- Geomean decode-once / per-row: 1.004 at W=1 (17 queries), 1.001 at W=14 (16).
- No query is below −7% in all three rounds. The nearest is W=14 q5, at 0.93 / 0.92 / 0.99.

**After measuring.** The final code keeps the per-pair read at fan-in 1 (above). Allocation was
re-measured on it (final column), and it is never more work than either arm, so timing was not
re-run.

**Next.**
- CI SF10 through an ivm-bench re-pin (Curt's to dispatch). The SF=3 ratio predicts ~11 GiB fewer at
  SF10.
- Then cut 1 (row copies): built in §8f.

### 8f. Cut 1 built: rows adopt their freshly built arrays (2026-11-29)

**What changed.**
- `IRowCodec` gains `AdoptRow(schema, object?[])`. It may keep the array as the row's storage, so the
  caller must not touch the array afterwards. The interface's default copies (`BuildRow`), so a codec
  that cannot adopt stays correct. `StructuralRowCodec` adopts (`new StructuralRow(values)`).
  `EmittedEqualityCodec` passes the array to its emitted constructor, which unpacks it into fields.
- It is a separate name rather than the `BuildRow(schema, object?[])` overload §8c proposed. Overload
  resolution would bind every array-typed call to it, and that includes the caller-owned arrays below,
  which must keep the copy.
- Every site the audit marks "adopt" calls `AdoptRow`. The temporary A/B switch `DBSPNET_ROW_ADOPT` is
  gone.

**The audit.** Every `BuildRow(schema, span)` call in `src/` at `beb65c0`, 41 in all: 37 adopt and 4
keep the copy. "Fresh" means the method allocates the array, fills it, and returns the row it
built, with no other reference to it.

| site | what it builds | decision | why |
|---|---|---|---|
| `PlanToCircuit.ApplyMap` | a projection's output row | adopt | fresh; returned at once |
| `PlanToCircuit.ApplyMapJoined` | a projection fused into a join | adopt | fresh |
| `PlanToCircuit.ExtractKey` | join, exchange and index key rows | adopt | fresh |
| `PlanToCircuit.MergeRows` | a join's concatenated row | adopt | fresh |
| `PlanToCircuit.NullPadLeft` / `NullPadRight` | outer-join padded rows | adopt | fresh |
| `PlanToCircuit.AppendColumn` | scalar-subquery / IN result column | adopt | fresh |
| `PlanToCircuit` aggregate `KeyRowOf`, `Flatten` | group key, key + aggregates | adopt | fresh |
| `PlanToCircuit` semi-join key rows (×4: subquery projection, `ProbeKeyOf`, correlated outer/inner) | key tuples | adopt | fresh |
| `PlanToCircuit` outer-join side projection (`π_S(matchedPairs)`) | the preserved side's row | adopt | fresh |
| `PlanToCircuit` recursive-CTE projection | body rows | adopt | fresh |
| `PlanToCircuit` blocked-join row builder (×2, non-default codec only) | join output | adopt | the default codec already adopted (`new StructuralRow(cells)`); `BlockedJoinOp` hands each call a new array |
| `PlanToCircuit.StarJoin` `StarTupleOf`, `StarKeyOfTuple`, `StarBuild` | star-join tuple, key, output | adopt | fresh (`StarKeyOfTuple` returns null part-filled, never the array) |
| `PlanToCircuit.HotKey` `HotLeftKey`, `hotRight` | one constant key per join, at compile time | adopt | fresh; not per row |
| `SqlAggregators` `CompositeAggregator` `Result` / `Compute` / `Update` | the aggregate output row | adopt | fresh `results`; `Update`'s per-group state is a separate array |
| `BatchPlanEvaluator` (×9: project, group key, aggregate, scalar subquery ×2, key, merge, pads) | the batch evaluator's rows | adopt | fresh |
| `TypedPlanCompiler.BuildStructuralRowFromArray` | typed → structural boundary, non-default codec only | adopt | the expression tree's `NewArrayInit` is fresh per row |
| `ShardedTableInput.PushColumns` / `PushColumnBlocks` | ingest rows from columns (the bulk path) | adopt | the array is built per row from the columns; `BoundaryEncoder.Encode` returns it or a fresh clone |
| `TableInput.Push` / `Insert` / `Delete`, `ShardedTableInput.Push` / `Insert` / `Delete` | rows from a caller's arrays | **keep the copy** | the caller owns the array and may refill it for the next row (`Encode` returns it unchanged when it holds no strings) |

The suspected scratch site, ingest push, splits in two. The bulk column path builds its own arrays and
adopts. The row-array API takes the caller's and keeps copying. No engine site reuses a scratch array.

**Tests (`RowAdoptionTests`, 17 cases).**
- A recording codec delegates to `StructuralRowCodec`. It counts `BuildRow` copies and remembers each
  adopted array by reference, with a snapshot of its cells. Seven queries run through it:
  projection, inner join, a projection fused into a join, GROUP BY, LEFT and FULL OUTER JOIN, and an
  IN-subquery. Each runs serially (`Insert` / `Delete`) and at W=2 (`PushColumns` /
  `PushColumnBlocks`) over three ticks. Step spill is off.
  - **No copies.** Every output row's backing array is, by reference, one the codec adopted. The
    copies counted equal the rows pushed through `Insert` / `Delete` serially, and zero through
    column ingest.
  - **No aliasing.** No array is adopted twice, and none changes after adoption. Two tests push
    through `Push` and `Insert` with one refilled scratch array, serially and at W=2.
- Mutants:
  - adopting at the caller-owned `Push` / `Insert` (the scratch-reusing site) fails both scratch
    tests ("arrays adopted twice") and the serial copy counts;
  - `ApplyMap` copying again fails every query whose last step is a projection;
  - `StructuralRowCodec.AdoptRow` copying (the switch at `=0`, and again on the final code) fails 15
    of 17.
- The recording codec keeps its record in a static side table. The stream-release planner walks the
  compiled delegates' closures, on every worker, while other workers build rows. A `List` reachable
  from the codec failed ~1 in 15 runs with "Collection was modified". `StructuralRowCodec` has no
  state, so this was the test's own problem. 100 runs since then have been clean.
- Suites on the final code:
  - default: 3954 passed;
  - forced, and forced+critical: only the two `StateAttributionTests` that fail on HEAD under forced
    (§8e). The same held on the measured binary.

**Allocation (native census, SF=3, W=12, as §8a; GiB).**

| | copy (`=0`) | adopt | final |
|---|--:|--:|--:|
| batch 1, drain + output | 42.60 | 37.96 | **37.95** |
| step | 37.68 | 33.38 | 33.38 |
| ingest push | 2.50 | 2.16 | 2.16 |
| `StructuralRow.Of` copies (counter) | 74.5M (4.59 GiB) | 0 | 0 |
| `object[]` | 13.34 (195M) | 8.67 (118M) | |

- **−4.64 GiB, 77M arrays.** That is all of §8c's upper bound (4.6). The copy arm reproduces §8e's
  final (42.62) to 0.02 GiB.
- By kind: ApplyOp 7.77 → 5.93, ExchangeIndexStepOp 7.17 → 5.50, ExchangeIndexOp 1.55 → 1.24,
  ExchangeStepOp 0.42 → 0.29, IncrementalLeftJoin 0.54 → 0.42, ingest push −0.34.
- Every view's row count and digest are identical across all three runs and `c3` (§8a).

**Timing (`ivm-knobs.sh` arms `adopt1` / `adopt0`: Linux container, 12 CPUs, 26 GB, DATAS off,
`CallCountingDelayMs=0`, `IVM_GC_EVENTS=1` in both, 5 interleaved rounds).**

| | drain s (r1–r5) | drain | drain + output | GC pause | GCs gen0 / 1 / 2 | promoted GB |
|---|---|--:|--:|--:|--:|--:|
| copy | 9.33 / 9.27 / 8.98 / 9.25 / 9.21 | 9.21 | 10.43 | 2.31 | 10.4 / 3.0 / 5.2 | 22.5 |
| adopt | 8.87 / 8.38 / 8.64 / 8.67 / 8.76 | **8.66** | **9.89** | **1.99** | 9.0 / 2.8 / 5.2 | 21.2 |

- Drain −5.9%, faster in every round. Drain + output −5.2%. Output is noise (1.09–1.39 s in both).
- GC pause −14%, from fewer gen0 GCs (−13%), as §8c expected: the copies died young. Promoted bytes
  fell only 5.5%.
- Views identical in all ten runs.

**Nexmark gate (`nx-linux.sh`, 3M events, W=1 and W=14, 3 interleaved rounds).**
- Geomean copy / adopt: 0.994 at W=1 (17 queries) and 0.994 at W=14 (16).
- No query is slower beyond −7% in all three rounds. The nearest is W=1 q2, at 1.01 / 1.05 / 1.12
  (adopt slower).
- Nexmark compiles typed and does not reach these sites, so this is a no-regression check.

**After measuring.** The only change since the measured arms is removing the switch, so `AdoptRow`
adopts unconditionally. The census and all three suites were re-run on the final code (above).
Timing and Nexmark were not, because the final code is the measured `adopt` arm minus one static
branch.

**CI result (ivm-bench PR #123, pin `d794222`, GCI SF10, run
[46277901502](https://github.com/openivm/ivm-bench/actions/runs/46277901502)).**
- PR #120 (pin `da8f827`, the same harness and DATAS-off setup) is the baseline.

  | | DbspNet batch 1 | Feldera batch 1 |
  |---|--:|--:|
  | #120 (two runs) | 43.4 / 44.3 s | ~42 s |
  | #123 | **36.0 s** | 42 s |

- Batch 1 is −19% on one run, the first CI run where DbspNet leads Feldera on batch 1. Totals are 37 s
  against Feldera's 46 s.
- Container stats sample every 15 s, too coarse to split the gain. dbspnet CPU fell about as much as
  wall time (~555 → ~422 core-s), and peak memory went 42.2 → 39.1 GB.
- Neither run's artifacts keep the `/wait` GC fields (`f5f9525`), so CI can't split the gain between
  GC and other work. Capturing them would need an ivm-bench change.

**Pin against pin, locally (`~/tpcdi-ab/ivm-pins.sh` + `pinsum.py`).**
- Setup: `da8f827` against `d794222`, each built from a clean `git archive` of its commit. Linux
  container, 12 CPUs, 26 GB, DATAS off, `CallCountingDelayMs=0`, `IVM_GC_EVENTS=1`, 5 interleaved
  rounds.
- The question was whether CI's −19% exceeds what the local A/Bs predict.

| | drain + output | drain | drain ex-GC | GC pause | gen0 / gen1 GCs | promoted GB | alloc GiB |
|---|--:|--:|--:|--:|--:|--:|--:|
| `da8f827`, 12 heaps | 11.29 | 10.15 | 7.39 | 2.76 | 11 / 4 | 26.7 | 43.4 |
| `d794222`, 12 heaps | **9.67** | **8.53** | 6.65 | 1.87 | 9 / 3 | 21.1 | 35.8 |
| `da8f827`, 6 heaps | 13.59 | 12.47 | 7.71 | 4.81 | 25 / 8 | 31.3 | 43.4 |
| `d794222`, 6 heaps | 11.30 | 10.08 | 6.73 | 3.29 | 21 / 5 | 26.2 | 35.8 |

- **It doesn't.**
  - At 12 heaps the drain is −16.0% (drain + output −14.4%), with every round between 0.80 and 0.88.
  - The two cuts' separate A/Bs compound to −15.1% (0.902 × 0.941), and CI's −19% is one SF10 run.
  - The local Linux A/B tracks CI, so later cuts can be judged locally against the live pin.
- **Where the gain goes.** About half is outside GC (−0.74 s: less allocation and decoding), half is
  GC pause (−0.89 s). Promoted bytes −21%.
- **More GC heaps do not explain CI's gain.** The cuts gain more with fewer heaps (−16.8% at 6),
  because GC is then a larger share of the drain.
  - CI's server GC runs 27 heaps. A local container cannot go past the Docker VM's 14 cores:
    `DOTNET_GCHeapCount` and `DOTNET_PROCESSOR_COUNT` do not raise the cap.
  - So this is a trend between 6 and 12 heaps, not a measurement at 27.
- Views identical in all 20 runs.

**Next.**
- The rest of §8c: window scratch (3), md5 over `||` (4), key row per new group (5). GiB removed stays
  the ranking. The heap-count result gives no reason to re-rank by object count.

### 8g. Cut 3 built: window per-partition scratch (2026-11-29)

**Measured first.** Exact counters at the two sites §8c named (a measurement-only instrument in
`AllocCensus`, never committed; `~/tpcdi-ab/census5.py`, runs `w0` / `w0b`). Z-set bytes are the
thread's allocation across their construction. List bytes are the list and every array it grew
through, worked out from its capacity; they agree with the sampled `(row, weight, value)[]` arrays
(0.84 GiB counted, 0.82 sampled).

| site | GiB | objects |
|---|--:|--:|
| whole-partition LINQ Z-sets (`PartitionedWindowAggregateOp`) | 0.42 | 1.05M sets (782K in op 168, `trades`) |
| `OrderedPartitionStore` read lists | 0.37 | 1.89M lists |
| **the two named sites** | **0.79** | |
| store `Integrate`'s per-partition lists | 0.38 | 0.94M lists |
| window aggregate's union scratch after the read | 0.37 | |
| window offset's union and slot scratch after the read | 0.36 | |
| store merge lists (`ApplyLarge`, `PromoteWith`) | 0.09 | |
| framed per-row Z-sets (`FrameFor`, running singletons) | 0 | batch 1 has none |

- The two named sites came in under the 1 GiB bar. The cut was widened to all of the scratch above
  (~2.0 GiB), with the same bar over the wider set.
- Even op 168 has only 541 MiB of scratch in its 1,618 MiB. The rest is output rows, delta grouping
  lists and boxed enumerators.

**What changed.**
- **The delta is grouped once** (`PartitionSlices`). Both window operators group a tick's delta by
  partition into one flat buffer the operator keeps across ticks: two passes over the delta, no list
  per partition. Groups come in order of first appearance and keep the delta's row order, as the
  dictionary of lists did. The store integrates from the groups (`Integrate(PartitionSlices)`), so the
  two flat copies of the delta the operators built for it are gone, and so is the second
  partition-key row per delta row. The buffer drops every reference at the step's end, and any part
  of it past 65,536 rows.
- **A store read's list is the caller's** until it hands it back (`Recycle`). The store reuses only a
  list handed back, emptied. A reader that keeps a list never calls `Recycle`, so no later read
  touches it. All four readers hand theirs back: window aggregate, offset, rank and TOP-K. The store's
  own probe and retraction buffers are reused and emptied after each use.
- **Union scratch is reused** in both operators (the delta-weight map, old weights, removed rows,
  the union, slots and marks), emptied when each partition is done.
- **A whole-partition aggregate reads the rows in place.** `Compute` is handed a view of one side of
  the union (`SideView`): the rows of non-zero weight on that side, in the union's order, which is the
  order the Z-set built from them enumerated, so floating-point folds are unchanged. The view is valid
  only during the call, as `Update`'s `afterMultiset` already was. No in-tree aggregator keeps it.
- Left as they were: the write-back caches (0.61 GiB of final state), frame Z-sets for bounded and
  non-partial running frames (none in batch 1), and the managed (non-blocked) state's own lists.
- The temporary switch `DBSPNET_WINDOW_SCRATCH` is gone.

**Tests (`WindowScratchTests`, 25 cases).**
- Identity, nine window shapes, serially and at W=2, 30 ticks of inserts, deletes, partial
  retractions and emptied partitions, on blocked state with tiny chunks (promote at 4, chunks of 3) and
  a cold record:
  - whole-partition SUM / COUNT / COUNT(*) / AVG / MIN / MAX, integer and floating;
  - running RANGE frames with and without partials, ascending and descending;
  - bounded RANGE frames;
  - LAG / LEAD and FIRST_VALUE / LAST_VALUE (positional: the engine rejects ROWS frames for
    aggregates);
  - ROW_NUMBER, and RANK under a TOP-K filter.
- While the switch existed, the identity check compared scratch on against off. On the final code it
  compares blocked state, where all the scratch lives, against managed state.
- Escape: a list a read handed out and the reader kept keeps its rows while every partition is read
  and recycled after it, through `Read` and `ReadAround`. A recycled list is emptied, then reused for
  every later read with no new list allocated.
- No intermediate Z-set: an aggregator that records what it was handed, on managed and blocked state,
  is never handed a `ZSet`.
- Grouping order, and `Release` dropping every reference.
- Mutants, run on the measured code and again on the final code (9 there), all caught:
  - restoring the LINQ Z-sets;
  - `Recycle` not emptying the list;
  - a read reusing a list it handed out;
  - not emptying the union, the reused partition delta, the offset entries, the store's change buffer
    or its probe buffer;
  - `Release` keeping references.
- Step spill is off, since a spilled delta re-reads its rows.
- Suites on the final code:
  - default: 3979 passed;
  - forced: the two `StateAttributionTests` that fail on HEAD under forced (§8e), plus one
    `GcSurvivalTests` flake, which passes 10/10 alone under the same env (as in §8e);
  - forced+critical: only the two `StateAttributionTests`.
  - The measured binary passed the same: forced and forced+critical failed only those two.

**Allocation (native census, SF=3, W=12, as §8a; GiB).**

| | before (`d794222`) | measured arm, instrument on | final |
|---|--:|--:|--:|
| batch 1, drain + output | 37.95 | 35.26 (off arm 38.00) | **35.26** |
| step | 33.38 | 30.68 | 30.68 |
| WindowAggregate ×30 | 4.79 | 3.00 | 3.00 |
| WindowOffset ×8 | 2.91 | 2.08 | 2.10 |
| sampled objects in operator steps | 455M | | 425M |

- **−2.69 GiB, −30M objects**, more than the 2.0 GiB of scratch measured, because the delta is no
  longer copied twice for the store and each delta row's partition key is built once.
- Every view's row count and digest are identical to `c3` in every run.

**Timing (`ivm-knobs.sh` arms `win1` / `win0`: Linux container, 12 CPUs, 26 GB, DATAS off,
`CallCountingDelayMs=0`, `IVM_GC_EVENTS=1` in both, 5 interleaved rounds; medians).**

| | drain s (r1–r5) | drain | drain + output | ex-GC | GC pause | GCs gen0 / 1 / 2 | promoted GB | alloc GiB |
|---|---|--:|--:|--:|--:|--:|--:|--:|
| per-partition lists | 8.73 / 8.56 / 8.50 / 8.48 / 8.87 | 8.56 | 9.84 | 6.77 | 1.95 | 9 / 3 / 5 | 21.6 | 35.75 |
| scratch | 8.58 / 8.25 / 8.16 / 8.41 / 8.48 | **8.41** | **9.55** | 6.59 | **1.74** | 8 / 3 / 5 | 20.1 | 32.98 |

- Drain −1.8%, faster in every round; drain + output −2.9%; ex-GC −2.7%; GC pause −11%; promoted −7%.
- Smaller than cuts 1 and 2 per GiB. The scratch was short-lived and mostly died in gen0.
- Views identical in all ten runs.

**Nexmark gate (`nx-linux.sh`, 3M events, W=1 and W=14, 3 interleaved rounds).**
- Geomean lists / scratch: 1.004 at W=1 (17 queries) and 1.012 at W=14 (16).
- No query is slower beyond −7% in all three rounds. The nearest are W=14 q1 (1.12 / 1.08 / 1.01)
  and q16 (1.10 / 1.08 / 0.98), neither with a window operator.
- The window queries are flat: q5 1.01 / 0.96, q7 1.02, q8 0.99 / 1.04, q12 0.98 / 1.00 (W=1 / W=14).
  Nexmark compiles typed, so only the whole-partition view reaches it.

**After measuring.** The final code removes the switch, the old paths and the census counters (with
reused buffers they would over-count; the per-operator profile measures the same thing). Allocation
and all three suites were re-run on it. Timing and Nexmark were not: the final code is the measured
arm minus the switch's branches.

**Next.** §8c's cut 4 (md5 over `||`, ~1.3 GiB) and cut 5 (a key row only for a new group, ~1.2 GiB).

### 8h. Cut 4 built: md5 surrogate keys over `||` in one UTF-8 buffer (2026-11-29)

**Measured first.** §8c's ~1.3 GiB was an estimate, so a measurement-only `AllocCensus` counter (never
committed; run `m0`) wrapped every `md5` over a `||` chain. It read
`GC.GetAllocatedBytesForCurrentThread` around each evaluation.

| op | view | evaluations | MiB | B / row |
|---|---|--:|--:|--:|
| 165 ApplyOp | `dim_trade` | 982,180 | 1,536 | 1,640 |
| 85, 93, 119, 138 | the four smaller dims with a two-part key | 20,222 | 31 | ~1,600 |
| **all** | | | **1.53 GiB** | |

- Sampled types in op 165 (1,692 MiB in all):
  - `System.String`: 11.9M (785 MiB), 12 per row as §8c said;
  - `byte[]`: 10.8M (450 MiB);
  - `Utf8String`: 7.1M (216 MiB);
  - the `||` argument arrays (`object[]`): 2.8M (168 MiB).
- Each row's `cast(timestamp as varchar)` builds `DateTime.ToString`'s string and `TrimEnd`'s copies,
  then a UTF-8 copy and a `Utf8String`. Each `||` builds its argument array, the joined bytes and a
  `Utf8String`, and `md5` hashes the result.
- The total was over the 1 GiB bar.

**What changed.**
- `md5(x)` is fused when `x`, under any number of casts from text to text, is a `||` chain. It rents a
  `Utf8TextBuffer` (§5.36), writes each part's text into it, and hashes the buffer, so only the
  32-character digest is allocated.
  - A `CAST(text AS VARCHAR)` is the identity (`BuildCastValue` returns its operand), so it is looked
    through anywhere in the chain.
  - A `||` writes all of its parts, or rolls back to its mark when one is NULL. It can sit under a
    `COALESCE`, in a `CONCAT_WS` or nested, and its rolled-back bytes never reach the fallback.
  - Every part is evaluated (a non-short-circuit AND), as the string path evaluates its argument
    array, so a NULL part does not hide a later part's error.
- The buffer now formats three more casts itself, byte-identical to the cast's text:
  - `TIMESTAMP`: `yyyy-MM-dd HH:mm:ss.ffffff`, then trailing zeros and a bare point trimmed, as
    `Timestamp.ToString` does;
  - `TIME`: `HH:mm:ss.ffffff`;
  - `DECIMAL(p, s)`: `DecimalText.TryFormat` into the buffer, as `DecimalRuntime.ToUtf8`.
  - `CONCAT_WS`'s buffer gains the same three.
  - Anything else, such as an interval or a function result, is still evaluated and its bytes copied.
- Text casts do not depend on `NumericDialect`. The dialect changes values that reach a cast, such as
  `CAST(bigint AS TIMESTAMP)`, but not how the cast formats them. The tests run both dialects anyway.
- The temporary switch `DBSPNET_MD5_CONCAT` is gone. `BuiltinScalarFunctions.FusedMd5Concat`, an
  internal property that is always on, stays as the tests' route to the string path, as
  `FusedConcatWs` does for §5.36.
- Not covered: `dim_broker`'s one-column key, `md5(cast(coalesce(cast(employee_id as varchar), '…') as
  varchar))`, has no `||`. It still takes the string path, for 2.8K rows (not counted above).

**Tests (`FusedMd5ConcatTests`, 13 cases).**
- Identity, string path against fused, under `NumericDialect.Default` and `Feldera`: 1,500 random rows
  through seven query shapes.
  - Types: INT, BIGINT, DOUBLE, REAL, BOOLEAN, DATE, VARCHAR, TIMESTAMP, TIME, DECIMAL(10, 2) and
    DECIMAL(38, 10).
  - Values: NULLs through COALESCE, empty and non-ASCII strings (`héllo`, `日本語`, an emoji),
    NaN / ±∞ / −0 / ε floats, and decimals with trailing zeros.
  - Timestamps: whole seconds ending in 0, every field zero, one microsecond, years 1 and 9999, and
    before the epoch.
  - Shapes: dbt's key over every type and the `dim_trade` key; a bare chain with NULL parts;
    `TRY_CAST`, `VARCHAR(3)`, TEXT and no outer cast; `||` under COALESCE, nested, and literals only;
    parts the buffer does not format (an interval, `UPPER`, `CAST(bigint AS TIMESTAMP)`); and
    `CONCAT_WS` over timestamps, times and decimals.
- Anchors:
  - an independently computed digest of the joined text, in both arms;
  - a NULL chain under COALESCE leaves no text;
  - a NULL part gives a NULL digest;
  - an out-of-range timestamp is NULL under `TRY_CAST`, and throws under `CAST`. It throws too when an
    earlier part is NULL.
- The counter: the bytes per row `ExpressionCompiler` allocates for the `dim_trade` key, over 20,000
  rows. The string path takes 1,204 B, fused 88 B (the digest), and the test asserts at most 96.
- Mutants, all caught:
  - falling back to the string path (the counter test);
  - no timestamp trim (8 tests);
  - a decimal formatted at the wrong scale (6);
  - a no-op rollback (2). The first version of the test missed it, because that query's trailing
    `|| s` made the whole digest NULL whenever `s` was; fixed, and a direct case added;
  - a short-circuit AND (the error-after-NULL case).
- Suites, on both the measured binary and the final code:
  - default: 3992 passed;
  - forced: the two `StateAttributionTests` that fail on HEAD under forced (§8e), plus the
    `GcSurvivalTests` flake (§8e, §8g), which passes 5/5 alone under the same env both times;
  - forced+critical: only the two `StateAttributionTests`.

**Allocation (native census, SF=3, W=12, as §8a; GiB).**

| | before (`=0`) | fused | final |
|---|--:|--:|--:|
| batch 1, drain + output | 35.26 | 33.80 | **33.80** |
| step | 30.68 | 29.22 | 29.22 |
| op 165 (`dim_trade`), MiB / sampled objects | 1,686 / 33.3M | 237 / 3.9M | |
| ops 85, 93, 119, 138, MiB | 35.2 | 5.7 | |
| sampled objects in operator steps | 429M | 396M | |

- **−1.46 GiB, −33M objects.** The `=0` arm reproduces `4e176c3`'s 35.26 exactly. Op 165 allocates no
  `System.String` now; what is left is its output rows and one digest per row.
- Every view's row count and digest are identical to `c3` in every run.

**Timing (`ivm-knobs.sh` arms `md51` / `md50`: Linux container, 12 CPUs, 26 GB, DATAS off,
`CallCountingDelayMs=0`, `IVM_GC_EVENTS=1` in both, 5 interleaved rounds; medians).**

| | drain s (r1–r5) | drain | drain + output | ex-GC | GC pause | GCs gen0 / 1 / 2 | promoted GB | alloc GiB |
|---|---|--:|--:|--:|--:|--:|--:|--:|
| string path | 8.11 / 8.39 / 8.25 / 8.40 / 8.49 | 8.39 | 9.69 | 6.66 | 1.73 | 8 / 3 / 5 | 20.8 | 33.01 |
| fused | 8.59 / 7.93 / 7.96 / 8.31 / 8.20 | **8.20** | **9.58** | 6.55 | **1.53** | 8 / 2 / 5 | 20.3 | 31.59 |

- Drain −2.3%, faster in four rounds of five (round 1 was slower, 8.59 against 8.11). Drain + output
  −1.1%, ex-GC −1.7%, GC pause −12%, promoted −2.4%.
- Views identical in all ten runs.

**Nexmark gate (`nx-linux.sh`, 3M events, W=1 and W=14, 3 interleaved rounds).**
- Geomean string path / fused: 0.996 at W=1 (17 queries) and 1.005 at W=14 (16).
- No query is slower beyond −7% in all three rounds. The nearest is W=14 q17, at 1.15 / 0.91 / 1.06.
- Nexmark has no `md5`, so this is a no-regression check.

**After measuring.** The final code only drops the env read from the switch, so the property is always
on. The census and all three suites were re-run on it (final column, suites above). Timing and Nexmark
were not, because the compiled expressions are the measured arm's.

**Next.** §8c's cut 5 (a key row only for a new group, ~1.2 GiB): built in §8i.

### 8i. Cut 5 built: a key row only for a new group (2026-11-29)

**Measured first.** §8c's ~1.2 GiB was estimated before cut 1, so a measurement-only `AllocCensus`
counter (never committed; `~/tpcdi-ab/keyprobe-census.diff`, `census6.py`, run `k0`) wrapped every
indexed builder's `Add(keyOf(row), …)`. It read `GC.GetAllocatedBytesForCurrentThread` around the key
build and asked the builder whether the key's group already existed.

| site | keys built | of them, group already existed | GiB garbage on arrival |
|---|--:|--:|--:|
| exchange-index gathers (`ExchangeIndexStepOp`, `ExchangeIndexOp`) | 21.74M | 16.74M | 1.009 |
| serial index ops (`GroupProject` family; in `ApplyOp`, e.g. broadcast-join sides) | 3.24M | 3.08M | 0.186 |
| exchange split grouping, grouped gather, `ExchangeIndexJoinOp` | 0 | 0 | 0 (step spill only / unused) |
| **all** | **24.98M** | **19.81M** | **1.195** |

- Every key is 64 B: a `StructuralRow` and a one-cell `object[]`, the cells shared with the row.
- Top ops: `fact_holdings` 334 / 337 (2.48M / 1.57M keys, every one for an existing group),
  `daily_market_pulse` 288, `market_volatility` 370, `fact_market_history` 359 (1.28M each).
- Every site the cut reaches is a key of bare columns built by `PlanToCircuit.ExtractKey` (joins,
  exchanges, hot-key and star-join sides) or an aggregate's bare-column group key.
- 1.195 GiB was over the 1 GiB bar.

**What changed.**
- `StructuralKeyColumns` (Core): a key of some of a structural row's columns. Its `Of(row)` *is* the
  key function the compiler hands an index operator (`PlanToCircuit.KeyOf`, under the default codec
  only, whose `AdoptRow` is `new StructuralRow(values)`). So an operator learns that it may probe from
  `keyOf.Target`, with no signature changes.
- `IndexedZSetBuilder.Add(StructuralKeyColumns, row, …)` probes its `ChunkedMap` with the source row
  (`ChunkedMap.TryGetValue<TProbe>`). It builds the key row only on a miss, handing it the hash it
  already computed. Spilling and `Dictionary` stores take the built key, as before.
- The sites: both exchange-index gathers, `ExchangeIndexJoinOp`, and `GroupProject`,
  `MapFilterGroupProject` and `StepGroupProject`.
- **The hash is not a fourth implementation.** The boxed row hash is now one generic loop,
  `StructuralRowHash.Of<TCells>`, specialised per cell source:
  - `ArrayCells` is a row's backing array (`StructuralRow.ComputeHash(object?[])`);
  - `ListCells` is any list (`StructuralRowHash.Of(IReadOnlyList)`);
  - `ProjectedCells` is the probe: a source row's key columns, read in place.

  The typed expression-tree and IL hashes stay as they were, held to it by
  `TypedRowHashAgreementTests`.
- **Equality** is `StructuralRow.Equals`'s cell walk over the same cells in the same order:
  `Equals(stored[i], row[col[i]])`. That is the same `object.Equals(a, b)` call the built key would
  make, so NULLs, ±0.0, NaN, decimals, `Utf8String` and boxed numeric types of different CLR types
  compare exactly as before. A stored key that is not a plain `StructuralRow` falls back to comparing
  the built key.
- **An aggregate's bare-column group key** now takes the same path. Its partition hash reads the key
  columns in place (`StablePartitionHash.OfRow(row, cols, keySchema)`) instead of building a key row
  only to hash it (`OfWholeRow(KeyRowOf(row))`). For bare columns the two are the same hash over the
  same values and types, so placement is unchanged.
- **The shared loop's cost.** `ArrayCells` reads the array unchecked: through a struct field the JIT
  kept a bounds check the hand-written loop did not have. Microbenchmark (`rowhash`, d029757 against
  this, 5 interleaved rounds, medians):
  - first cut: wide row 19.1 → 20.0 ns (+5%);
  - unchecked: 19.0 → 19.3 ns (+1.6%, ~0.3 ns a row);
  - narrow rows are bimodal in both binaries (15–24 ns), so no difference shows.

  This is outside the A/B switch, so the TPC-DI and Nexmark A/Bs below do not see it.
- The temporary switch `DBSPNET_KEY_PROBE` (it gated both the probe and the aggregate partition hash) is
  gone. The tests' off arm is `StructuralKeyColumns.UseProbe(false)`, an `AsyncLocal` read when an
  operator is built.

**Tests (`KeyProbeTests`, 49 cases).**
- **Identity, probe on against off:**
  - 24 ticks of inserts, deletes, doubled rows and emptied groups, serially and at W=2;
  - 23 query shapes: GROUP BY and inner join on each key type (INT, BIGINT, DOUBLE, VARCHAR,
    DECIMAL(10, 2), TIMESTAMP, BOOLEAN); multi-column group and join keys of mixed types; a LEFT JOIN;
    a join feeding an aggregate.
  - Values: NULLs, 0.0 / −0.0, NaN, −∞, non-ASCII text and an emoji, `1.20` against `1.2`, timestamps
    at the extremes.
  - Serial runs pin the structural compile (`ShareArrangements`). Otherwise the typed pipeline takes
    most of them, and the serial identity test would never reach the probe.
- **Agreement (property):** 20,000 random rows of every cell type and 1–6 key columns, in any order,
  repeats allowed (crossing every hash lane).
  - The cell types: NULL, `int`, `long`, `double` (±0, ±NaN), `float`, `short`, `byte`, `bool`,
    `string`, `Utf8String`, `Decimal128` (12 and 120: one value at two scales), `Timestamp`, `Date32`.
  - Checks: the probe hash equals `GetHashCode` and `ComputeHash` of the built key; the probe's match
    equals the built keys' `Equals` for a perturbed second row (both outcomes are exercised, ≥2,000
    each).
  - Also: the probed builder's groups, keys, rows and enumeration order equal the plain builder's.
- **No key row per row:**
  - 20,000 rows into existing groups allocate under 1 KB in the builder;
  - serially, a delta of 20,000 rows in three groups allocates ≥ 56 B a row less with the probe on, for
    GROUP BY on one and on two columns and for a join. Each arm takes the least of three runs: under
    forced+critical, a parallel test's pressure once added ~1 MB of spill work to one step (it failed
    once in-suite, and passed 3/3 alone).
- **Mutants, all caught:**
  - a probe hash differing from `StructuralRowHash` (`^ 1`) fails the property, agreement and builder
    tests. The SQL identity tests pass under it, because a consistently wrong hash is self-consistent
    when every key comes through the probe. That is why the property test exists.
  - a match ignoring the last column fails the multi-column identity queries (serial and W=2) and the
    property tests;
  - always building the key, or building it before probing, fails the counter tests.
- **Suites.**
  - Measured binary:
    - default: 4041 passed;
    - forced: only the two `StateAttributionTests` that fail on HEAD under forced (§8e);
    - forced+critical: those two, plus the counter test above, fixed since.
  - Final code:
    - default: the `GcSurvivalTests` flake (§8e, §8g), which passes 5/5 alone; a rerun passed all 4041;
    - forced and forced+critical: only the two `StateAttributionTests`.

**Allocation (native census, SF=3, W=12, as §8a; GiB).**

| | before (`d029757`) | probe off (`=0`) | probe on | final |
|---|--:|--:|--:|--:|
| batch 1, drain + output | 33.80 | 33.77 | 32.24 | **32.30** |
| step | 29.22 | 29.19 | 27.65 | 27.72 |
| ExchangeIndexStepOp ×62 | 5.50 | 5.50 | 4.65 | 4.65 |
| ExchangeIndexOp ×11 | 1.24 | 1.24 | 0.78 | 0.78 |
| ApplyOp ×142 | 4.49 | 4.49 | 4.30 | 4.30 |
| `object[]` / `StructuralRow`, sampled M objects | | 110 / 104 | 88 / 83 | 89 / 83 |

- **−1.50 GiB, −21M arrays and −21M rows.** That is more than the 1.195 GiB measured, because the
  aggregate partition keys (built only to be hashed, never counted at a builder) went too. Without
  gating that partition change, the off arm measured 33.36, so it accounts for ~0.41 GiB.
- The off arm reproduces `d029757` to 0.03 GiB.
- The final run is 0.06 above the measured arm, in WindowAggregate (2.95 → 2.99), which this cut does
  not touch.
- Every view's row count and digest are identical to `c3` in every run.

**Timing (`ivm-knobs.sh` arms `kp1` / `kp0`: Linux container, 12 CPUs, 26 GB, DATAS off,
`CallCountingDelayMs=0`, `IVM_GC_EVENTS=1` in both; medians).** Two sets. The first 3 rounds came
under 5%, so 5 fresh rounds followed; the 3-round set is kept in `runs/ivm-knobs-kp3`.

| | rounds | drain s (per round) | drain | drain + output | ex-GC | GC pause | GCs gen0 / 1 / 2 | promoted GB | alloc GiB |
|---|--:|---|--:|--:|--:|--:|--:|--:|--:|
| probe off | 3 | 8.22 / 8.02 / 7.96 | 8.02 | 9.38 | 6.49 | 1.52 | 8 / 2 / 5 | 20.1 | 31.60 |
| probe on | 3 | 8.27 / 8.14 / 7.93 | 8.14 | 9.31 | 6.62 | 1.53 | 8 / 2 / 5 | 20.4 | 30.10 |
| probe off | 5 | 8.12 / 8.29 / 8.08 / 8.40 / 8.25 | 8.24 | 9.45 | 6.51 | 1.66 | 8 / 3 / 5 | 20.6 | 31.59 |
| probe on | 5 | 7.83 / 8.02 / 7.96 / 8.06 / 8.01 | **8.01** | **9.15** | **6.40** | **1.57** | 8 / 2 / 5 | 20.1 | 30.09 |

- 5 rounds: drain −2.8%, faster in every round. Drain + output −3.2%, ex-GC −1.7%, GC pause −5%.
- 3 rounds: flat (per round +0.6%, +1.5%, −0.4%), with ex-GC +2% at the median.
- Over all 8 rounds the drain medians are 8.17 (off) against 8.01 s (on), −1.9%.
- The ex-GC worry (probing adds a hash and a compare to every row) does not show. Rather, it is a
  wash: the probe's hash replaces the built key's hash, and building a key costs more than the cell
  compares.
- The gain per GiB is the smallest yet, as expected: the keys died in gen0, and the GC count did not
  change.
- Views identical in all 16 runs.

**Nexmark gate (`nx-linux.sh`, 3M events, W=1 and W=14, 3 interleaved rounds).**
- Geomean off / on: 0.985 at W=1 (17 queries) and 0.989 at W=14 (16).
- No query is slower with the probe beyond −7% in all three rounds. The largest single-round slowdowns
  are W=1 q15 (1.24 in one round, ~1.01 in the others) and q20 (1.13 once).
- **Nexmark barely reaches the changed code.**
  - W=14 compiles through `TypedPlanCompiler.TryCompileParallel`, typed only, so no structural key
    function exists to probe.
  - W=1 goes through `PlanToCircuit.Compile`, typed first, and reaches the probe only for a query the
    typed compiler rejects.
  - What every Nexmark run does reach is the shared hash loop, on every boundary `StructuralRow`, and
    both arms have it (microbenchmark above).
  - So this is a no-regression check.

**After measuring.** The final code drops the env read: the probe is always on, except under the
tests' `UseProbe(false)`. The census (final column) and all three suites were re-run on it. Timing and
Nexmark were not: the final code is the measured `kp1` arm minus one static read.

**Next.** The rest of §8c, re-measured first as cuts 3–5 were: cut 6 (`ChunkedMap`'s two buckets per
slot, ~0.7 GiB), cut 7 (single-row groups, 0.53 GiB), cut 9 (the two boxed Booleans, ~0.3 GiB plus the
joins' 0.62 GiB of residual Booleans, §8e). Also seen here: `StablePartitionHash.OfRow` and `OfWholeRow`
allocate an `int[]` per row for a multi-column key.

### 8j. Measured, not built: single-row groups, what survives, one object per row (2026-11-29)

Nothing in the engine changed. Each instrument below was measurement-only, saved as a diff and
reverted. SF=3, W=12, batch 1, `gs.sh`'s server config, native macOS. Every run produced 43,272,656
view rows.

**Cut 7 (single-row groups) stopped at step 0.**
- Volume (`AllocCensus` counter over every `IndexedZSetBuilder` path, `SpillingGroups` included;
  `~/tpcdi-ab/singlegroup-census.diff`, `census7.py`, run `sg0`): 3.10M of 5.17M groups hold one row,
  296 B each (272 B built, 24 B for the final `ZSet`). **0.855 GiB** in all: `ExchangeIndexStepOp` 0.62,
  `ExchangeIndexOp` 0.19, `ApplyOp` 0.044, `StarLeftJoin` 0.003; the spill store none.
- Survival (`GcSurvival` over the groups, 3 runs `gs/sgsurv1–3`): promoted 0 / 361 / 0 MiB of 781 MiB
  tracked. Survival depends on where a GC lands against `Build`; on average ~78% dies young. That is
  ~1% of the drain's promoted bytes, ~20 ms of pause.
- The build's stop rule (most of it dies young) fired, and the fix is M–L across every `ZSet`
  reader. If it is ever built, the small form is an inline mode inside the inner builder that
  `Build` hands over (~80 B per group), not a new `ZSet` form.

**What the GC promotes, by type** (`~/tpcdi-ab/survrows-instrument.diff`, `survsum.py`, runs
`surv/r1–3`). 1 in 64 distinct rows, cells and Z-sets are tracked, sampled by object identity so a cell
shared by many rows counts once. Tracked objects plus blocks are 93–97% of the runtime's drain promoted
bytes (16.3–19.1 GB). Blocks are ~8 GB of it and nearly free (§7b). The rest, mean of 3 runs:

| type | promoted | share |
|---|--:|--:|
| `StructuralRow` + its `object[]` | 4.4 GB | 53% |
| `Utf8String` (box + bytes) | 1.35 GB | 16% |
| boxed scalars (`Double` 0.63, `Date32` 0.23, `Int32` 0.21, `Int64` 0.15, `Timestamp` 0.14) | 1.35 GB | 16% |
| Z-set containers | 1.15 GB | 14% |
| `Boolean` | ~0 | 0% |

- 2.3–3.0 GB of the rows die after promotion: in-flight deltas, as §7 found.
- By operator no site dominates: the top 22 hold 84%. Ingest-push rows are 1.33 GB (16%); the largest
  operators are `daily_market`'s windows (0.9 GB, mostly state alive at the last GC), the
  `trades_history` join (0.57), and the exchange-index gathers (0.2–0.4 each, all transient).
- So cut 9 (cache the boxed Booleans) has no survivor value. Cut 6 (buckets) reaches ~0.25 GB of
  survivors. At §7b's 118 ms per GB of non-block survivors, each GB removed is ~0.12 s of pause.

**One object per row, probed** (`~/tpcdi-ab/rowprobe-instrument.diff`, `rowprobe.py`, runs
`rowprobe/r1–2`). The same sampler, plus each sampled row's width, constructor, whether its array
already backs another row, and 1 in 4096 rows' call site.
- 87.4M rows; rows plus arrays allocate 9.95 GiB, of which 4.70 GB (31.6M rows) is promoted.
- Widths: 1 is 19% of rows (16.8M, mostly keys) and little of the promotion; ≤32 is ~99.5% of rows.
  Promotion is concentrated at widths 9–25 (10 and 12 alone: 2.0 GB).
- 96% of row bytes come from the public constructor around an array the caller just built; the
  adopt-with-hash constructor is 3%. No array backs two rows.
- Builder sites, share of row allocation: projections through `ZSet.MapKeys` (the expression
  compiler's `NewArrayInit` row, `ExpressionCompiler.cs:110`) 23%; join output via `DeltaOnLeft.Entry`
  → `Emit` 21.5%; exchange-index `RunStages` 15%; window `Recompute` / `Widen` ~12%; ingest
  `PushColumnBlocks` 4%; `StructuralKeyColumns.Of` 3.4%. The top six are ~75%.
- Readers already go through the virtual indexer and `Count` only (the expression compiler, the
  emitted equality IL, the typed compiler); `BackingCells` is read by one test. So a row that holds
  its cells in its own fields (an `[InlineArray]` per width, the base `_values` left null) is invisible
  to readers, and the existing constructor keeps working, so sites convert one at a time.
- Size: today 32 B + (24 + 8n) B in two objects; inline, 32 + 8n in one. **24 B and one object per
  row: ~1.95 GiB if every site converts, ~1.5 for the top six; ~0.76 GB and 31.6M objects fewer
  promoted** (≥0.1 s of pause by §7b's byte fit; more if the object count dominates).
- Costs: builders write into the row and then seal its hash (the hash field is set after
  construction; the row hash needs a span form); the projection compiler needs a constructor per
  width; the indexer becomes a bounds-checked field read, which Nexmark's B/ev gate must clear.

**Next.** Design and build one object per row as cut 10, measured the same way as cuts 1–5.

### 8k. Stopped at step 0: one object per row (cut 10) (2026-11-29)

Nothing in the engine changed. The plan was §8j's: fixed-width sealed row classes holding their cells
in an `[InlineArray]` (one per width, 1–32), the base `_values` null, and the shared indexer and `Count`
unchanged for readers. Step 0's rule was to stop if an inline read is measurably slower per cell. It
is, at every call site that sees more than one row class.

**0a, the probe at HEAD.** `rowprobe.py` over `runs/rowprobe/r1–2` reproduces §8j: 87.4M rows,
9.95 GiB, 4.70 GB promoted, 96% of row bytes through the public constructor, and the same sites. Those
runs are on this engine (only §8j's text has changed since), so the probe was not re-run.
- Two corrections to §8j's site list:
  - `ExpressionCompiler.cs:110` is the IN-list's value array, not a row. The projection row is built in
    `PlanToCircuit.ApplyMap`.
  - About 40 sites in `PlanToCircuit` share one pattern: a new array, filled, then `AdoptRow`.
- No reader tests a row with `is object?[]`. `BackingCells` is read only by `RowAdoptionTests`. The
  typed rows (`TypedStructuralRow`, the emitted-equality and typed-row subclasses) build their own
  subclasses through `base(hash)` and would be unaffected. Persistence reads rows through the indexer.

**0b, the indexer microbenchmark** (`~/tpcdi-ab/idxbench`, `DOTNET_TC_CallCountingDelayMs=0`, Release,
7 timed rounds, medians in ns per cell, M4). Each arm runs its own generic instantiation of the reading
loop, so each is a separate call site with its own PGO profile. The 1M-row set (shown) and a
cache-resident 4,000-row set agree.

| reader | today (array) | inline, virtual indexer |
|---|--:|--:|
| one row class at the site, width 10, `StructuralRow` indexer | 0.41 | 0.43 |
| same, `IReadOnlyList<object?>.Item` | 0.41 | 0.41 |
| same, an expression-compiled lambda | 1.02 | 1.06 |
| nine widths at the site, `StructuralRow` indexer | 0.91 | **1.79** |
| same, `IReadOnlyList` | 0.91 | **2.46** |
| same, an expression-compiled lambda | 1.02 | **3.67** |
| array and inline rows 50/50, expression-compiled lambda | 1.02 | **2.65** |
| nine widths, one virtual call per row for a span of its cells | 0.99 | 1.11 |
| a non-virtual base indexer reading the cells at a fixed field offset, one class | 0.49 | 0.97 |

- **Why.** Today every row is one class, so PGO's guarded devirtualization inlines the array read at
  every site. With ~30 row classes, a site that sees several makes a real virtual call per cell.
  Expression-compiled lambdas (dynamic methods) get no PGO, so a lambda pays interface dispatch either
  way, and a polymorphic dispatch when its input mixes classes.
- **Which sites would see several classes.** The shared readers see every width: block encoding,
  `Equals`, the partition hashes. So would any lambda whose input mixes converted and unconverted
  producers. Block decode is such a producer and is not among the top six sites, so converting only the
  top six would create the mixed case.
- **Rough size, an estimate, not measured.** If 1–3 billion of batch 1's cell reads pass through shared
  or mixed sites at +0.9–1.5 ns, that is 1–4 s of CPU, ~0.1–0.3 s of wall at W=12: the size of the
  expected GC gain (≥0.1 s of pause, §8j).
- **Benchmark landmine.** With a fresh box per cell, allocated between rows, the large set made the
  inline row look 1.5–2.5× slower even at one class. That was heap layout, not the read. The arms above
  share their cell boxes.

**If revived**, two changes to the design:
1. The shared hot readers take a per-row span of cells (`TryGetCells(out ReadOnlySpan<object?>)`: the
   array, or one virtual call on an inline row). That recovers most of the loss (1.11 against
   0.91–0.99), still ~12–20% slower than today at a nine-width site.
2. Every producer of a stream converts together, block decode included, so no lambda sees a mix. That
   is wider than §8j's top six.

The TPC-DI timing and Nexmark gates would then decide what is left.

### 8l. Measured, not built: boxed `Utf8String` cells (2026-11-29)

Nothing in the engine changed. The instrument was measurement-only, saved as
`~/tpcdi-ab/utf8-census.diff` and reverted. SF=3, W=12, batch 1, `gs.sh`'s server config, native
macOS, HEAD `1363c1d` (cuts 1–5 in). Runs: `runs/utf8/u1–3` + `g1–3` (census + `GcSurvival`, `surv`
mode) and `ulive` + `glive` (the same with a forced full GC per tick, for retention); summary
`utf8sum.py`. Every run produced 43,272,656 view rows.

**Why.** §8j's survivor census put `Utf8String` box + payload at 1.35 GB promoted, 16% of non-block
promoted bytes. §8b had counted 51M boxes (1.52 GiB) and 56M small `byte[]`s (2.29 GiB), before cuts 2
and 4. Five string levers were proposed; this section sizes them against each other.

**The instrument.**
- Every `Utf8String` producer (~40 call sites: ingest, block decode, each scalar function, casts, the
  `||`/md5 buffer, aggregates, JSON, literals) sets a thread-static site tag that the struct's
  constructor reads. So every construction is counted exactly, by (operator or runner phase, site), with:
  - its byte length and payload shape (own exact-size array, slice, empty);
  - distinct values, from a 1-in-64 value-hash sample plus an exact set up to 1,024 values.
- No construction went untagged: the fallback's sampled stacks recorded none.
- A row hook sees each boxed cell the first time a new `StructuralRow` holds it, by (operator, column).
  It samples 1 in 64 boxes by identity, for counts and for `GcSurvival` (as `survrows-instrument.diff`
  does), and 1 in 64 by value hash, for distinct values per column.
- A box is linked to its producer through a per-thread ring of the last 64 constructions' payloads.
  Ingest boxes miss the ring (a whole column is built before its rows). Every unlinked box is at
  ingest push, so they are charged to ingest.

**Whether it adds up.** 20.7M constructions and 0.79 GiB of payloads. The runtime's own type sampling at
cut 5 (`runs/census/kpf`) shows 20M `Utf8String` boxes (0.58 GiB) and 21M small `byte[]`s (0.84 GiB). So
**strings are now ~1.4 GiB of the 32.3 GiB drain (4.4%)**: cut 2 (decode once) and cut 4 (md5 buffer)
removed most of §8b's 51M. Allocation is identical in all three runs. Promotion varies ±5%.

**By site** (allocation exact; promoted is the mean of 3 runs; "died young" is the share of tracked bytes
never promoted):

| site | constructions | box + payload | avg bytes | ≤ 16 B | distinct / total | promoted | died young |
|---|--:|--:|--:|--:|--:|--:|--:|
| block decode (`TraceBlock.Cell`, copy) | 7.70M | 0.53 GiB | 16.9 | 75% | 24.6% | **0.66 GB** | 12% |
| ingest (`ExtractStringCopy`) | 7.21M | 0.48 GiB | 14.2 | 93% | 11.2% | **0.38 GB** | ~40% |
| `SUBSTRING` | 3.16M | 0.11 GiB payload (0.47M boxed) | 10.7 | 79% | 23.7% | 0.002 GB | 97% |
| `TRIM` (ASCII) | 1.16M | 0.08 GiB | 13.3 | 87% | 61.8% | 0.003 GB | 98% |
| `md5` hex (`dim_trade` keys) | 1.02M | 0.08 GiB | 32.0 | 0% | 100% | 0.17 GB | 2% |
| `CONCAT` (finwire dates) | 0.41M | 0.03 GiB | 10.0 | 100% | 5.9% | ~0 | |
| casts (all `cast.long`), text buffer, rest | 0.06M | 0.004 GiB | | | | ~0.01 GB | |
| **all** | **20.7M** | **~1.4 GiB** | | | | **1.22 GB** (6.8% of 18.0) | 30% |

- **Decode, by operator.** These operators account for nearly all of it:

  | operator | decodes | distinct |
  |---|--:|--:|
  | `trades_history` join (143) | 1.56M | 0.4% |
  | `daily_market`'s windows (283, 286) | 1.27M each | 0.2% (one security-symbol column, three times) |
  | `market_volatility` window (367) | 1.27M | 0.2% |
  | `fact_trade` join (173) | 0.78M | 50% |
  | `fact_holdings` joins (330, 333) | 1.40M | ~100% (md5 keys) |

- **What is promoted is half codes, half unique keys.** Columns under 10% distinct are 0.52 GB of the
  1.22 GB. These are ingest codes and the windows' and `trades_history`'s decoded symbols and status
  codes. Columns over 50% distinct are 0.60 GB: md5 surrogate keys (`dim_trade` 0.17,
  `fact_holdings`'s decoded keys 0.17), ingest dates and times, phone numbers.
- **How long decoded strings live** (`glive`, forced GC at every tick end):
  - Two thirds die inside the tick that decoded them.
  - Of tick 15's (0.27 GiB), 32% are alive at that tick's end and 2.2% at the next.
  - Of tick 16's (0.26 GiB, mostly `daily_market`'s windows), 33% are alive at batch end (0.09 GB):
    window state.

**The levers.** "Promoted" is GB removed, and pause is §7b's 118 ms per GB of non-block survivors (an
object-count model would roughly double it):

| lever | GiB removed | promoted removed | pause | verdict |
|---|--:|--:|--:|---|
| 1. intern repeats at ingest and decode | **0.81** (ingest 0.43: 6.4M of 7.2M repeat; decode 0.38: windows 0.26, `trades_history` 0.09) | ≤ 0.5 GB (the < 10%-distinct columns) | ≤ 0.06 s | below the bar; adds a hash probe per cell to ~15M cells |
| 2. decode aliases instead of copying | 0.30 (7.7M payloads) | ≤ 0.38 GB (payload is 57% of decode's bytes) | ≤ 0.05 s | below the bar; overlaps lever 1 on decode |
| 3. `SUBSTRING` / `TRIM` slice | 0.15 | ~0.005 GB (97–98% die young) | ~0 | nothing |
| 4. one object per string cell | 0.58–0.62 (20M boxes) | ~0.5 GB (the box's share of 1.22) and ~16M fewer object promotions | ~0.06 s | below the bar, with the largest blast radius |
| 5. `BoolToUtf8`, casts | 0.003 (no `BoolToUtf8` call in batch 1; 0.05M cast constructions) | 0 | 0 | nothing |

- **Lever 2's retention risk.** About a third of what a tick decodes outlives it, mostly in window state.
  In batch 1 that would cost nothing: blocks never die there (§7a), so a pinned block is alive anyway.
  Under residency or spill, each surviving cell would keep an evicted 60 KB block message in memory.
- **The ceiling.** If every string object vanished, the drain would allocate 1.4 GiB less and promote
  1.22 GB less, ≤0.15 s of pause by the byte fit. Only levers 1 and 4 together reach ~1.1 GiB, and they
  pay both costs: a probe per cell, and `byte[]`-as-cell's equality and three-hash blast radius.

**Recommendation: build none of the five.** Each is below the 1 GiB / measurable-pause bar. Strings
are no longer where batch 1 allocates. The current mix (`kpf` sampling):
- Z-set containers 8.3 GiB;
- `object[]` 7.7;
- blocks and buffers 6.2;
- other arrays 2.6;
- boxed scalars 2.5;
- `StructuralRow` 2.5;
- strings ~1.4.

With cuts 7, 9, 10 and now the string levers measured out, no cut that keeps the shared row and Z-set
representation is left above the bar. Two next steps remain:
- **Bank cuts 3–5 in CI.** Re-pin ivm-bench past `d794222` (#123 has cuts 1–2 only), with the
  local-A/B-before-re-pin recipe.
- **Change the representation.** Containers or the row itself: the cut-10 revival with span readers
  (§8k), or Layer A of §24.
