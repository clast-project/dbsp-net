# Starting prompt — next arc: shared arrangements / delta joins, Phase 0 (measure)

> Kickoff for Phase 0 of `docs/research-shared-arrangements-delta-joins.md` (6ededb9), written
> 2026-11-27 on the Windows box for a session on the M4 Mac. Paste the block below into a new
> session.

---

**Phase 0: measure where batch-1's retained state lives, before building any sharing or
delta-join machinery. Analysis and instrumentation only — no optimizer or operator changes.**

**Read first.** `docs/research-shared-arrangements-delta-joins.md` is the plan and the source of
truth; §5 Phase 0 is this arc. Then `docs/design-row-representation.md` §9 (the intra-view
sharing that already landed, opt-in, and its guards) and `docs/design-cross-view-cse.md` §7 (the
plan-level cross-view census, which wants the same corpus — do both censuses in one pass if
cheap).

**The three questions Phase 0 must answer, with numbers.**
1. On ivm-bench batch-1 at SF=3, how much retained state is in **intermediate join traces**
   (the integrated output of a binary join feeding another join) versus **input arrangements**,
   and how much input-arrangement state is **duplicated** — the same relation arranged by the same
   key for ≥2 readers — within a view and across views?
2. How many **n-way (k ≥ 3) inner-join** sites exist after flattening binary-join trees through
   projections? Of those, how many have every probe key already arranged elsewhere (a delta join
   would be free), and how many are blocked by an outer join, a residual (temporal SCD
   predicates), or mismatched LATENESS frontiers?
3. Does the existing intra-view `CompileOptions.ShareArrangements` move **memory**? It was only
   ever timed (`docs/shared-arrangement-bench.md`, `docs/shared-arrangement-sql-bench.md`).

**Instruments to build (all measurement-only, default-off).**
- **State attribution.** `RootCircuit.CollectStats()` → `OperatorStat` gives `RetainedRows` per
  operator but no view and no role. Add, behind a flag, a way to tag each stateful operator at
  compile time with (view, role ∈ {input arrangement, intermediate join trace, aggregate,
  distinct, top-k, window, other}, relation identity, key signature) and dump per-view and
  per-program totals. Rows are not bytes — add an approximate byte estimate (row count × measured
  average row width, or sampled `GC.GetAllocatedBytesForCurrentThread` deltas) and say in the doc
  which you used. Check how `ProgramRunner` (`DBSPNET_PROFILE`, `DBSPNET_PROFILE_VIEW`) reaches
  per-operator data on the program path; extend it rather than duplicating it.
- **Census detectors** in `src/DbspNet.Benchmarks/CalciteRuleCensus.cs` (`dotnet run -c Release
  -- rulecensus`, results in `docs/calcite-rule-census.md`): `NWAY_INNER_JOIN`,
  `DELTA_JOIN_FREE`, `SHAREABLE_ARRANGEMENT` (intra- and cross-view), plus blocker counts.
  Cross-view detectors need the whole program, so they must also run over the batch-1 spec, not
  only the Nexmark + fraud corpus.
- **Memory on the sharing benches**: add retained-state and managed-heap (or RSS) columns to
  `sharedarr` / `sharedarrsql` (`src/DbspNet.Benchmarks/Program.cs`).

**Corpus and how to get it.**
- Nexmark + fraud are in the repo. Expect near-zero delta-join sites (their joins are binary);
  record the number anyway.
- Batch-1 is the deciding corpus and **nothing exists locally yet** — SF=3 data must be
  regenerated. Clone `https://github.com/CurtHagenlocher/ivm-bench.git`, branch
  **`dbspnet-engine-experiments`** (not `main`). The deploy spec comes from `dbt_to_program.py`;
  the data from the `spark-batch-loader` datagen. **Docker: hand Curt the exact commands, do not
  run them yourself.** ivm-bench edits only reach a run once committed *and* pushed.
- The docker-free inner loop is `tests/DbspNet.Tests/Scratch/IvmBatchProfile.cs`:
  `IVM_DATA_ROOT=<raw/3/delta copy> IVM_SPEC=<spec.json> dotnet test --filter
  FullyQualifiedName~IvmBatchProfile`, with `DOTNET_gcServer=1`. Batch-1 runs the **structural,
  single-threaded `CompileProgram` path** (100% structural; the typed program path was stopped in
  `design-row-representation.md` §23), so the structural-only limit on sharing is not a factor
  here. Keep the 16-output byte-identical check as a sanity gate whenever you touch the harness.

**Measurement discipline on the Mac.**
- Declare a **Mac baseline** first: one clean batch-1 run at HEAD, with wall time, allocation and
  peak memory, recorded in the research doc. Do not compare against any i9 number in `docs/`
  (`docs/handoff-machine-migration.md`: unified memory moves exactly the allocation term).
- Lead with retained-state numbers (rows and estimated bytes); they are far less hardware-sensitive
  than throughput. Use ≥5 runs for anything timed.
- No Feldera comparison is needed in Phase 0. If you do one, first check the pipeline-manager image
  has an arm64 manifest.
- Clean-rebuild before trusting test results (`DbspNet.Sql.dll` incremental builds are flaky).

**Deliverable and gate.**
- Fill in §5 Phase 0 of the research doc with a results subsection: the state attribution table
  (per program and per top-N view), the census counts with examples, the sharing-bench memory
  numbers, and the Mac baseline.
- Apply the provisional gates and **revise them in the doc** in light of the data: go to Phase 1
  if duplicated input-arrangement state is a material share of batch-1 retained state (provisional
  ≥15%); keep Phase 3 alive only if intermediate join traces are material (≥15%, or the term behind
  the SF=3 OOMs). If both are small, **retire the arc** with the numbers recorded — that is a valid
  outcome.
- Also answer research-doc §6 Q3 cheaply if time allows: read Feldera's
  `crates/dbsp/src/operator/dynamic/multijoin/star_join.rs` and `CreateStarJoins.java` (MIT) and
  record what its star join requires in `docs/research-feldera/`.

**Licensing reminder.** Materialize source is BSL: use its ideas, never translate its code. The
Shared Arrangements paper is CC BY-NC-ND: cite it, don't paste its text into the repo.

**Working style.** Small commits straight to `main`, pushed. Instrumentation stays behind flags
and off by default; no behaviour change on any default path. Update the research doc as numbers
arrive rather than at the end.
