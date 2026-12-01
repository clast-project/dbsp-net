# Research: shared arrangements, delta joins, and arrangement-aware join planning

Status: **Phase 0 DONE, corrected (2026-11-27, §5 Phase 0 results).** The first pass measured a
profiler artifact: reading `RetainedRows` decoded every blocked trace and cached the copy, so
batch-1's state looked like 20 GiB. Fixed, it is **5.3 GiB**: intermediate join traces 1.85 GiB
(34.6%), duplicated arrangements 1.5% (4.0% with lifting). **Phase 1 retired; Phase 3 parked**
(net delta-join prize ≈ 1.3 GiB, 0.83 of it behind residual and computed-key blockers). The
"cell-aliasing lever" was the same artifact and does not exist. Measurement-first, phase-gated,
retire-if-absent.
The deciding corpus (ivm-bench batch-1, SF=3) is not on the Windows box this was written on;
the work is expected to run on the M4 Mac (see §7 on what that does to measurement).

This doc studies three things Materialize (and, it turns out, Feldera) do that DbspNet does
not, and asks which of them pay on our workloads:

1. **Shared arrangements** — one indexed trace read by many operators, across views.
2. **Delta joins** (delta queries / star joins) — an n-way inner join that keeps *no*
   intermediate join results.
3. **Arrangement-aware join planning** — the transform ordering that lets an optimizer choose
   (2) when (1) makes it cheap.

Predecessors: `docs/design-row-representation.md` §6.2 / §9 (intra-view shared arrangements,
landed opt-in), `docs/design-cross-view-cse.md` (plan-level cross-view CSE, design-only),
`docs/research-calcite-rules.md` (the rule census this extends), `docs/research-feldera/`
(where Feldera's equivalents are recorded).

## 0. TL;DR

- **They are layers, not alternatives.** Sharing is the substrate and pays on its own. Delta
  joins are a planning choice whose cost is "arrangements needed minus arrangements that
  already exist" — so they are nearly free *only* on top of sharing. The transform ordering
  (fuse joins → push/prune → CSE → arrangement-aware join implementation) is what makes that
  choice possible.
- **This is a Feldera-parity gap, not just a Materialize idea.** Feldera's compiler collapses
  binary-join trees into an n-ary `DBSPStarJoinOperator` (`CreateStarJoins` /
  `BalancedJoins`, "intermediate join results are never materialised") and shares
  arrangements across all views by construction (one `RootCircuit`, a build-time memo keyed by
  `StreamId`) — `docs/research-feldera/rowrep.md` §7, `docs/comparison-feldera-decisions.md`.
  Feldera is the ivm-bench comparison engine.
- **The expected prize is memory, then allocation, then throughput.** The Shared Arrangements
  paper reports 2–4× memory reduction (proportional to reuse count) and 1.3–3× update latency;
  our own intra-view measurement was throughput-only, 1–6% (`docs/shared-arrangement-sql-bench.md`).
  Memory matters because SF=3 temporal SCD joins have OOM'd before, and an intermediate join
  arrangement is pure allocation on an allocation-bound engine.
- **Nexmark will not show it.** Its joins are almost all binary; Materialize never plans a
  2-input join as a delta join. The shape that pays is the star/snowflake join of a fact to
  several dimensions on different keys — TPC-DI batch-1.
- **Plan:** Phase 0 measure (gate) → Phase 1 cross-view sharing on spine → Phase 2 n-ary join
  node + arrangement-aware join stage → Phase 3 delta-join operator. Each phase is gated on
  the previous one's numbers.

## 1. Sources and how they may be used

| source | licence | use |
|:--|:--|:--|
| McSherry, Lattuada, Schwarzkopf, Roscoe, *Shared Arrangements: practical inter-query sharing for streaming dataflows*, PVLDB 13(10) 2020 | CC BY-NC-ND 4.0 | read and cite; do not copy text into the repo |
| Materialize blog: [*Delta Joins and Late Materialization*](https://materialize.com/blog/delta-joins/) (2023), [*Joins in Materialize*](https://materialize.com/joins-in-materialize) (2020) | blog prose | ideas, cite |
| Materialize source: [`mz_transform/lib.rs`](https://dev.materialize.com/api/rust/src/mz_transform/lib.rs.html), [`join_implementation.rs`](https://dev.materialize.com/api/rust/src/mz_transform/join_implementation.rs.html) | BSL 1.1 | **ideas only** — describe in our own words, never translate code (DbspNet is MIT) |
| Differential / Timely Dataflow | MIT | free to study |
| Feldera (our notes in `docs/research-feldera/`) | MIT | free to study |

## 2. What each idea is

### 2.1 Shared arrangements (paper §3–§5)

- An *arrangement* is a key-indexed, integrated trace of a collection. **Single writer, many
  readers.** The trace is an append-only list of immutable, key-sorted, columnar batches,
  merged in the background (amortized, log-many batches) — structurally our **spine**.
- **Multiversioning** exists because DD readers run at different logical times. Each reader
  holds a *trace handle* with a frontier; the trace compacts only to the meet of its readers'
  frontiers; the arrange operator holds a *weak* reference and stops maintaining the trace when
  every handle is dropped.
- **Sharing is bounded by keying.** State is hard-partitioned by key across workers; sharing
  ends at an exchange, a key-altering map, or a new materialization. Key-preserving operators
  (filter) can *wrap* an arrangement instead of re-arranging — with the caveat that a very
  selective filter may be better off with its own small index.
- A reduce's **output** arrangement is shareable with a downstream join on the group key.
- The arrangement-aware join gallops ("alternating seeks") so work is proportional to the
  smaller side — we already have this (merge/gallop spine probe).
- Measured: 2–3× RSS and ~2× update latency on streaming TPC-H (dimension tables arranged by
  PK, `lineitem` unarranged); ~4× RSS on a graph workload with five reuses; plus
  orders-of-magnitude faster query installation, which matters to us only if views are ever
  added to a running program.

### 2.2 Delta joins (Materialize blog; `join_implementation.rs`)

- A tree of k binary joins keeps k input arrangements **plus k−2 intermediate join results**.
  A delta join keeps no intermediates: it has one *path* per input, along which that input's
  delta probes every other input's arrangement in turn.
- Cost: every input must be arranged by every key it is probed on — "a quadratic number of
  arrangements". Materialize's rule: plan the differential (binary) join first; take the delta
  plan if it needs **zero** new arrangements (or, behind `enable_eager_delta_joins`, no more
  than the differential plan); **2-input joins are always differential**.
- Their TPC-H numbers (intermediate records maintained): Q03 4.17M → 23K, Q08 7.1M → ~10.
- **Late materialization** tames the quadratic copy count: arrange narrow `(fk, pk)` views by
  each FK, arrange the wide relation once by PK, join back at the end. Manual in 2023.

### 2.3 Materialize's transform ordering (`mz_transform/lib.rs`)

Paraphrased (see the source for the full lists):

1. **Logical, iterated to fixpoint:** normalize; `FuseAndCollapse` (projection lifting, map
   fusion, **join fusion into one n-ary `Join` with equivalence classes**, union cancellation,
   redundant-join elimination, constant folding); predicate pushdown ("sets the equivalence
   classes of joins") + equivalence propagation + demand; then semijoin idempotence, reduction
   pushdown, literal lifting, `RelationCSE`.
2. **Logical cleanup:** join fusion again ("projection pushdown may unblock fusing joins"),
   predicate pushdown again, redundant join, and the last `RelationCSE` before join planning
   *with MFPs inlined*.
3. **Physical:** equivalence propagation, demand, projection pushdown, literal lifting →
   `LiteralConstraints` (filter-on-indexed-literal → index lookup) → **`JoinImplementation`**
   (arrangement-aware; consults an index oracle of existing global and `Let`-bound
   arrangements) → final CSE / cleanup.

Two points transfer directly: (a) join planning sees the **whole n-ary join** and the **set of
existing arrangements**, so it runs last; (b) it **lifts filters/maps back above an input iff
all arrangements that input needs already exist** — undoing pushdown where pushdown would
break sharing. Feldera resolves the same tension by ordering: column pruning
(`UnusedFields`) at pass 103, then `ShareIndexes` deliberately *widens* index values at
127/132 so several joins share one arrangement.

## 3. Where DbspNet stands

| capability | DbspNet today |
|:--|:--|
| intra-view sharing of a join's right input | **landed, opt-in** (`CompileOptions.ShareArrangements`, `CollectShareableArrangements`, `IncrementalJoinSharedRightOp`, flat + spine) — `design-row-representation.md` §9 |
| sharing guards | disabled when the join has a key GC frontier (no coordinated GC on a shared trace), when a snapshot codec is present (shared ops not snapshotable), and forces the structural path |
| cross-view sharing | **absent**: each view gets a fresh `CompileContext` (`PlanToCircuit.CompileProgram`); named views share *streams*, not arrangements. Intra-view sharing on the program path was a silent no-op until Phase 0 (empty shareable set) |
| n-ary join | **absent for inner joins**: `JoinPlan` is binary, and a k-way join compiles to a binary tree with integrated intermediates. A LEFT star operator exists (`StarLeftJoinOp`, `design-bounded-memory.md` §5.48: a run of LEFT joins against broadcast-small dimensions, flat only) |
| arrangement-aware join planning | **absent** — sharing is a compile-time side detection, not a planning decision |
| predicate pushdown / join column pruning / CSE | landed; pushdown currently always wins over sharing |
| merge/gallop probe | landed (spine) |
| per-operator state introspection | landed (`CollectStats` → `OperatorStat`) — the Phase 0 instrument |

## 4. DBSP-specific simplifications

- **No multiversioning needed.** DbspNet is synchronous BSP: every reader of a trace is at
  the same tick. A reader needs at most two versions — the integral *before* this tick's
  delta (`z⁻¹ I(x)`) and *after* it (`I(x)`). Most of the paper's complexity (handles at
  differing frontiers for liveness, futures) is about asynchrony we do not have.
- **Delta-join update rule.** Join is bilinear; for a 3-way inner join, with primes denoting
  post-tick integrals and unprimed denoting pre-tick:

  Δ(A⋈B⋈C) = ΔA⋈B⋈C + A′⋈ΔB⋈C + A′⋈B′⋈ΔC

  Path *i* sees inputs ordered before *i* at their new version and after *i* at their old
  version; summing telescopes exactly to `A′⋈B′⋈C′ − A⋈B⋈C` with no double counting.
  Generalizes to k inputs, and to any per-path probe order (the version of input *j* depends
  only on whether *j* precedes *i* in the fixed input order, not on probe order). Verify
  against `IncrementalJoinCore`'s binary convention before building. Requirement this places
  on a shared trace: expose both the pre-tick and post-tick view in the same tick.
- **Compaction is a min over readers.** The shared trace's GC frontier = the minimum of its
  readers' LATENESS frontiers (the same rule Feldera uses — `TraceBounds`/
  `effective_key_filter` takes `bounds.iter().min()`, `research-feldera/parallel-optimizer.md`).
  One unbounded reader pins the whole arrangement; that is a *planning* input (don't share an
  arrangement between a bounded and an unbounded reader if the bounded one dominates state).

## 5. Phased plan

Each phase ends in a gate. Failing a gate retires the later phases, and the result is recorded
here.

### Phase 0 — measure (the gate for everything)

Questions:

1. On batch-1 at SF=3, how much retained state sits in **intermediate join traces** vs
   **input arrangements**, and how much input-arrangement state is **duplicated** (same
   relation, same key, ≥2 readers) **within** and **across** views?
2. How many n-way (k ≥ 3) inner-join sites exist, and what fraction have every probe key
   already arranged elsewhere (delta-for-free)? How many are blocked by outer joins or
   residual-bearing (temporal SCD) predicates?
3. Does intra-view `ShareArrangements` move **memory** (it was only timed before)?

Instruments:

- `CollectStats` per-operator state sizes, attributed by operator kind (input arrangement /
  intermediate join trace / aggregate / other), summed per view and per program.
- Extend `CalciteRuleCensus` with detectors: `NWAY_INNER_JOIN` (k ≥ 3 after flattening a
  binary-join tree through projections), `DELTA_JOIN_FREE` (every probe key of a site is
  already arranged by another reader), `SHAREABLE_ARRANGEMENT` (relation × key with ≥2
  readers, intra- and cross-view), plus blocker counts (outer join, residual, LATENESS
  mismatch). Cross-view detectors need a whole-program corpus, i.e. batch-1.
- Re-run `sharedarr` / `sharedarrsql` (`DbspNet.Benchmarks`) with RSS / managed-heap
  measurement added.

Corpus: Nexmark + fraud (available anywhere; expected near-zero for delta joins — record it)
and **batch-1** (needs the ivm-bench clone + SF=3 data; see `ivm-bench-arc` notes).

**Gate:** proceed to Phase 1 if duplicated input-arrangement state is a material fraction of
batch-1 retained state (provisional bar: ≥15%). Proceed toward Phase 3 only if intermediate
join traces are material (provisional bar: ≥15% of retained state, or the term that OOMs). Set
final bars once the first numbers are in.

#### Phase 0 results (2026-11-27, M4 Mac mini, measured at `088f3d5` + instruments)

> **Correction (same day, after a per-type breakdown of the walk).** The first pass below measured
> its own instrument. `BlockedIndexedTrace.GroupCount` called the caching `Materialize()`, and
> `RetainedRows` on every blocked join, left join and aggregate reads it. The batch profiler reads
> `RetainedRows` for its report *before* the state walk and the heap readings. So every blocked
> trace was decoded into managed rows (a `StructuralRow`, an `object[]` and a boxed object per cell,
> about 30 objects per row) and the copy kept alive beside the blocks. The walk counted the copies,
> and they are what made downstream traces look like they "re-copy upstream cells". `GroupCount`
> now counts without caching (same value; only metrics read it). Everything marked
> **corrected** below is re-measured with that fix, 5 runs per arm, every digest identical. The
> superseded numbers are kept for the record. The default checkpoint layout had the same pattern
> (`ArrowIndexedZSetTraceCodec.SaveWholeAsync` → `Materialize()`); fixed in the follow-on below.

**Instruments built (all off by default; no default-path change).**

- `DBSPNET_STATE_ATTRIBUTION=1` (`src/DbspNet.Sql/Compiler/StateAttribution.cs`). The compiler tags
  every operator with the plan node it compiled under (`RootCircuit.CurrentBuildTag`, set in
  `PlanToCircuit.CompilePlan`) and keeps each view's optimized plan. The batch profiler
  (`ProgramRunner` under `DBSPNET_PROFILE`, via `RunnerProgram.StateAttributionReport`) appends a
  STATE ATTRIBUTION section: bytes by role / view / part, duplicated arrangements, the join-shape
  census, per-region pricing, and the cross-view CSE census of `design-cross-view-cse.md` §7.
- **Bytes are measured, not estimated.** `RootCircuit.CollectStateFootprint` (`StateFootprint.cs`)
  walks each stateful operator's object graph field by field (so a join's `_left` and `_right`
  traces come apart), summing CoreCLR MethodTable sizes. It skips streams, delegates, other
  operators and frontiers, and the first visitor wins for shared objects. Validation: the walk
  accounts for **94.6–99.2% of the live managed heap** after a compacting full GC. It took about
  220 s per batch while it was walking decoded copies; corrected, about 8 s. It is still a census,
  never a timed path. It counts **resident** bytes: a run spilled to a file
  (`docs/design-bounded-memory.md` §5.9) and dropped by the block cache counts its index, not its
  body. Reading the metrics doesn't change that: `RetainedRows` counts a join's keys by reading
  spilled blocks through `ITraceBlock.ScanBody`, without faulting them back into the cache. With `CollectStateFootprint(byType: true)` (on in the report) each part also
  splits by runtime type, which is how the artifact was found.
- **Role** of a join side: *intermediate join trace* if the side (projections, filters and inlined
  views stripped) is itself a join, otherwise *input arrangement*. **Relation identity:** all
  views' plans interned into one `PlanCse` interner (exact = same subtree; base = filters and
  projections stripped, key traced to base columns, i.e. the bound under filter lifting / index
  widening). Aggregate input traces (arranged by group key) join the duplicate grouping.
- Census detectors `NWAY_INNER_JOIN`, `DELTA_JOIN_FREE`, `SHAREABLE_ARRANGEMENT` plus blockers
  (residual, computed key, mixed LATENESS, outer-blocked) and "one key". They run in
  `rulecensus [ivm_spec.json]` (`docs/calcite-rule-census.md`) and in the runtime report.
- Harness (`IvmBatchProfile`): an order-independent digest of every output view (the
  byte-identical gate: diff the `.digest` files), peak RSS of testhost via `getrusage`, and
  `IVM_SHARE_ARRANGEMENTS=1`. The program path now runs the per-view sharing detection when
  `CompileOptions.ShareArrangements` is set. Before, it passed an empty set, so the option was a
  silent no-op on every program, batch-1 included.
- Corpus: SF=3 data already on disk from 2026-08-31 (`~/src/ivm-bench/mount/raw/3/delta`, no Docker
  needed). Spec from `CurtHagenlocher/ivm-bench` branch `dbspnet-engine-experiments` @ `b1cd9b5`
  (worktree `~/src/ivm-bench-exp`): 27 compiled views + 23 inlined, 18 output views.

**Mac baseline** (W=1, structural `CompileProgram`, `DOTNET_gcServer=1`, .NET 10 runtime, 5 runs,
median [range]). This is the reference for this arc. Do not compare it with any i9 number.

| | batch wall | engine step | allocated | GC pause | peak RSS (testhost) | live heap after batch |
|:--|--:|--:|--:|--:|--:|--:|
| HEAD (first pass, profiler decoding traces) | 42.85 s [41.95–43.75] | 38.76 s [38.01–39.00] | 65.83 GiB | 8.09 s | 32.70 GiB [26.35–33.90] | 20.0 GiB |
| **HEAD + `GroupCount` fix (corrected)** | 42.59 s [41.46–43.69] | 38.53 s | 65.88 GiB | 5.57 s | **17.63 GiB** [16.25–21.94] | **5.6 GiB** |

The engine's own step is unchanged; the profiler's report was adding ~15 GiB of peak RSS and
14 GiB of live heap after the batch. The "allocated" column is the old report's: it also counted
the profiler's decoding (~17 GiB). Frozen before the report, batch-1 allocates **48.9 GiB**
(see the follow-on under the gates). Any earlier batch-1 memory number taken under
`DBSPNET_PROFILE` (since blocked traces went default-on) carries the same inflation.

**Q1: where batch-1's retained state lives. Corrected** (walked state 5.33 GiB, live heap 5.64
GiB). Blocked state is bytes: 0.01 objects per entry in join and aggregate traces; windows are
the one managed holdout (0.83 objects per entry).

| role | GiB | share | bytes/entry |
|:--|--:|--:|--:|
| **intermediate join trace** | 1.85 | **34.6%** | 181 |
| window | 1.13 | 21.1% | 184 |
| aggregate | 0.92 | 17.3% | 167 |
| input arrangement | 0.80 | 15.0% | 91 |
| output views | 0.57 | 10.7% | — |
| distinct, other | 0.06 | 1.2% | — |

Top views: `fact_holdings` 1.31 GiB (0.91 intermediate), `trades_history` 0.85 (0.53
intermediate), `fact_market_history` 0.50, `fact_watches` 0.45, `market_volatility` 0.34.

*Superseded first pass* (walked state 19.75 GiB, live heap 20.0 GiB, decoded copies included):

| role | GiB | share |
|:--|--:|--:|
| **intermediate join trace** | 9.27 | **47.0%** |
| input arrangement | 4.91 | 24.8% |
| aggregate (input traces 3.8 GiB) | 3.81 | 19.3% |
| window | 1.13 | 5.7% |
| output views | 0.57 | 2.9% |
| distinct, other | 0.06 | 0.3% |

Top views: `fact_holdings` 5.69 GiB (4.18 intermediate), `trades_history` 4.39 (3.37
intermediate), `fact_watches` 2.30 (1.40 aggregate), `fact_market_history` 1.60, `fact_trade`
1.48. The largest single parts are intermediate traces: `fact_holdings` op 257 `_left` 1.78 GiB,
op 260 1.47 GiB; `trades_history` ops 113/110/107 1.30/1.14/0.92 GiB, each holding all 982,180
trades.

**Duplicated arrangements** (same relation, same key, ≥ 2 readers):

| | groups (intra/cross) | savable (all copies but the largest) | of state | of input-arrangement state |
|:--|--:|--:|--:|--:|
| exact (shareable as compiled) | 10 (3/7) | 0.48 GiB | **2.4%** | 8.1% |
| base (with filter lifting / widening) | 14 (2/12) | 1.28 GiB | **6.5%** | 24.5% |
| **exact, corrected** | 10 (3/7) | 0.08 GiB | **1.5%** | 8.3% |
| **base, corrected** | 14 (2/12) | 0.21 GiB | **4.0%** | 24.3% |

The groups are the same; only the bytes shrank (the first-pass rows below are in first-pass bytes).

Exact duplication is almost all one group, `view dim_trade` by key 1 read twice inside
`fact_holdings` (0.375 GiB savable). **Cross-view exact duplication is 0.02 GiB.** Projection
pruning and pushed-down filters make each view's copy of a relation a different subtree. Only
with lifting does cross-view sharing appear: `dim_trade` by key 1 ×3 (0.75 GiB), `trades` by key 0
×2 (0.32 GiB), `fact_trade` by key 4 ×2 (0.08 GiB).

**Q2: join shapes** (batch-1 program; Nexmark + fraud in `docs/calcite-rule-census.md`):

- Nexmark + fraud: 8 joins, all binary inner; **0 n-way sites**, 0 shareable (as expected).
- Batch-1: 43 joins (33 inner, 10 outer), 4 semi/anti. 20 inner regions after flattening: 13
  binary, **7 `NWAY_INNER_JOIN`** (k = 3, 3, 3, 3, 4, 5, 6). Of the 7: 5 carry a residual
  (temporal SCD), 1 a computed key (`fact_holdings`), 0 mixed LATENESS frontiers (no join on
  batch-1 has a GC frontier), and **1 has every input on one key** (the only shape Feldera's star
  join collapses; see `research-feldera/star-join.md`).
- **`DELTA_JOIN_FREE`: 1 of 7** (`fact_cash_transactions`, also the one-key site), even with filter
  lifting. Counting aggregate outputs by group key as arrangements adds none.
- Outer-blocked (n-way only through outer joins): 5 regions, holding 0.71 GiB of intermediates.

Each n-way region priced at runtime. *New arr.* means the arrangements a delta join must add,
each priced at the largest existing arrangement of the same relation:

| view | k | intermediates | input arr. | new arr. | net | blockers |
|:--|--:|--:|--:|--:|--:|:--|
| `fact_holdings` | 6 | 4.18 | 1.29 | 0.70 | **3.48** | residual, computed key |
| `trades_history` | 5 | 3.37 | 0.80 | 1.24 | **2.13** | none |
| `fact_trade` | 4 | 0.56 | 0.88 | 0.70 | −0.14 | residual |
| `fact_watches` | 3 | 0.29 | 0.23 | 0.22 | 0.06 | residual |
| `fact_cash_transactions` | 3 | 0.16 | 0.16 | 0 (delta-free) | 0.16 | residual |
| `dim_account`, `companies` | 3 | 0.01 | 0.02 | 0.01 | 0 | — |
| **n-way total** | | **8.56 (43.4%)** | 3.39 | 2.88 | **5.68 (28.8%)** | |

**Corrected** (same regions, GiB):

| view | k | intermediates | input arr. | new arr. | net | blockers |
|:--|--:|--:|--:|--:|--:|:--|
| `fact_holdings` | 6 | 0.91 | 0.18 | 0.09 | **0.83** | residual, computed key |
| `trades_history` | 5 | 0.53 | 0.10 | 0.15 | **0.39** | none |
| `fact_trade` | 4 | 0.12 | 0.13 | 0.09 | 0.03 | residual |
| `fact_watches` | 3 | 0.07 | 0.05 | 0.05 | 0.03 | residual |
| `fact_cash_transactions` | 3 | 0.04 | 0.04 | 0 (delta-free) | 0.04 | residual |
| **n-way total** | | **1.68 (31.6%)** | 0.50 | 0.37 | **1.31 (24.5%)** | |

Against peak RSS (17.6 GiB) the whole net prize is ~7%; the blocker-free part (`trades_history`)
is ~2%.

Materialize's conservative rule (take a delta join only if it needs zero new arrangements) fires
on one site worth 0.16 GiB first pass, 0.04 GiB corrected. The prize is behind an *eager* rule
priced by state: two views, `fact_holdings` and `trades_history`, hold 5.6 of the 5.7 GiB net
first pass (1.22 of 1.31 corrected). `trades_history` has no
residual and no computed key.

**Cross-view CSE census** (`design-cross-view-cse.md` §7.1, same pass, post-optimize plans): of 111
distinct stateful subexpressions, **one** is referenced by two views (`fact_trade ⋈ dim_security`
in `customer_concentration` and `trade_volume_stats`). The report could not cost it, because the
compiler hands those joins a rewritten plan instance that does not match the census node. It is
bounded by the duplicate-arrangement group above (`fact_trade` by key 4 ×2, 0.08 GiB savable)
and by those two views' whole state (0.54 GiB, 2.7%). That is the §7 retire condition: cross-view
CSE has no duplication to feed it on batch-1 (raw-plan matching, §9 of that doc, not tried).

**Q3: does intra-view `ShareArrangements` move memory?** On batch-1 (after making the program path
honor it) it fires once: `trades_history` shares `view reference_status_type` (a handful of rows)
between two joins. Byte-identical outputs, 5 runs per arm:

| | batch wall | engine step | allocated | GC pause | peak RSS | live heap |
|:--|--:|--:|--:|--:|--:|--:|
| off | 42.85 s | 38.76 s | 65.83 GiB | 8.09 s | 32.70 GiB | 20.0 GiB |
| on | 41.62 s (−2.9%) | 37.30 s (−3.8%) | 63.59 GiB (−3.4%) | 6.02 s | 23.85 GiB (−27%) [23.60–29.60] | 18.6 GiB (−1.4) |

*Superseded explanation:* the memory looked like it came from cell aliasing in the shared-right
operator's managed trace. It came from the profiler artifact: the shared-right operator's trace is
not a blocked trace, so reading its metric decoded nothing, while the blocked traces it replaced
were being decoded and cached.

**Corrected** (5 runs per arm, digests identical):

| | batch wall | engine step | allocated | GC pause | peak RSS |
|:--|--:|--:|--:|--:|--:|
| off | 42.59 s | 38.53 s | 65.88 GiB | 5.57 s | 17.63 GiB [16.25–21.94] |
| on | 41.65 s (−2.2%) | 36.89 s (−4.3%) | 63.60 GiB (−3.5%) | 4.91 s | 15.98 GiB [15.77–16.55] |

The allocation and step gains survive the fix. They are a small throughput win from one shared
dimension plus the shared-right operator's lighter step on the `trades_history` chain, not a state
saving. The peak-RSS medians differ by 1.65 GiB with overlapping ranges, so that difference is
within noise. Whether to default `ShareArrangements` on the program path is a separate (throughput)
question.

Sharing benches with memory columns (`docs/shared-arrangement-bench.md`,
`docs/shared-arrangement-sql-bench.md`). Where reuse exists, sharing moves memory as the paper
says, roughly in proportion to the copies removed:

| bench (flat) | F | state unshared → shared | heap Δ unshared → shared | step speedup |
|:--|--:|--:|--:|--:|
| `sharedarr` (operator level, D=1024) | 2 / 4 / 8 | 21.5→12.5 / 43.0→16.1 / 86.0→23.3 MiB | 44→26 / 87→34 / 174→49 MiB | 1.14 / 1.55 / 1.65× |
| `sharedarrsql` (SQL star) | 2 / 4 / 8 | 12.2→9.8 / 23.3→16.1 / 45.5→28.8 MiB | 25→20 / 48→33 / 92→59 MiB | 1.10 / 1.18 / 1.26× |

(spine: same direction, smaller; see the bench docs.) The mechanism works; batch-1 just has
almost nothing for it to share.

**Gates, revised.**

- **Phase 1 (cross-view arrangement sharing): RETIRED as a memory arc.** Duplicated
  input-arrangement state is 2.4% of batch-1 state as compiled and 6.5% even with filter lifting
  and widening, against a bar of 15%. Cross-view exact duplication is 0.02 GiB. No registry,
  coordinated GC or snapshotable shared op is justified on these numbers. If Phase 3 proceeds and
  needs one, build the registry as Phase 3's enabler, not as its own phase.
- **Phase 3 (delta joins): PARKED (corrected).** Intermediate join traces are 34.6% of state, so
  the share bar (≥15%) still passes. But the state is 5.3 GiB and the net after the arrangements a
  delta join adds is ~1.3 GiB, about 7% of peak RSS. 0.83 GiB of it is `fact_holdings`, behind a
  residual and a computed key. The blocker-free target, `trades_history`, nets ~0.39 GiB (~2% of
  peak RSS). That does not pay for an n-ary node, an eager state-priced rule and a delta-join
  operator. Reopen on a workload where intermediates are a large share of a *memory-bound* run
  (a larger SF, or W=12 with spilling), and re-run this census there first.
- **The cell-aliasing lever is withdrawn.** It was the profiler artifact. Blocked intermediate
  traces hold bytes (0.01 objects per entry); nothing upstream is re-copied as objects.
- **Follow-on, done (default path):** the whole-trace checkpoint saves
  (`ArrowIndexedZSetTraceCodec.SaveWholeAsync`, and the `BlockedJoinOp` / `BlockedGroupTrace`
  fallbacks) now decode with `MaterializeUncached()`, as the Z-set layout's `MaterializeRows()`
  already did. Before, a checkpointing run kept a decoded copy of every blocked trace until the
  trace next changed. Batch-1 SF=3 with a checkpoint at the end of the batch (`IVM_SNAPSHOT_DIR`,
  `DBSPNET_CHECKPOINT_INTERVAL_SECS=batch`), 5 runs per arm, digests identical:

  | checkpoint every batch | batch wall | checkpoint save | peak RSS | live heap after the checkpoint |
  |:--|--:|--:|--:|--:|
  | before | 64.32 s | 21.64 s | 29.85 GiB [29.00–30.41] | 19.9 GiB |
  | after | 63.16 s | 19.54 s | **19.27 GiB** [17.99–24.39] | **5.4 GiB** |

  The step and the checkpoint's own allocation are unchanged; only how long the decoded copy lives.
- **The profile's allocation figure was inflated too.** The report read its GC totals after
  collecting the operator profile, and that collection reads `RetainedRows`, which decodes every
  blocked trace to count keys. `ProgramRunner` now freezes the batch's totals (`EndGc`) first.
  Honest batch-1 allocation is **48.9 GiB** without a checkpoint (the old report said 65.9) and
  82.2 GiB with one: a whole-trace checkpoint allocates ~33 GiB, decoding every trace to objects to
  write it.
- **The run layout removes that cost (measured for issue #4).** With `DBSPNET_STATE_LAYOUT=runs`
  a blocked trace checkpoints as run files written from its own blocks, with no decode. Without it,
  `BlockedTraceCheckpoint.SaveAsync` falls back to the whole-trace decode, so issue #4's statement
  that block-held traces "checkpoint as run chains from their own blocks either way" does not hold
  for the default layout. Batch-1 SF=3, a checkpoint at the end of the batch, 5 runs per arm,
  digests identical:

  | | batch wall | checkpoint save | allocated | peak RSS | snapshot on disk |
  |:--|--:|--:|--:|--:|--:|
  | no checkpoint | 43.82 s | — | 48.92 GiB | 19.02 GiB [17.77–23.38] | — |
  | default layout | 63.07 s | 19.04 s | 82.15 GiB | 18.90 GiB [18.05–19.81] | 4.4 GiB |
  | `runs` | **48.69 s** | **6.44 s** | **49.91 GiB** | 21.24 GiB [17.01–23.65] | **1.4 GiB** |

  The checkpoint's allocation falls from ~33 GiB to ~1 GiB, the save is 3× faster, and the
  snapshot is 3× smaller. Live heap after the checkpoint is 5.0 GiB. The peak-RSS ranges overlap,
  so that difference is noise. This is a first checkpoint (all base runs); later ones write only
  the new runs. The full suite, `PersistenceConformanceTests` included, passes with the layout on
  (3,897 passed, 1 skipped). Not measured here: the other #4 criteria (W=12 drain, Nexmark B/ev,
  restoring an old single-stream snapshot).
- SF=3 does not OOM on the Mac (peak RSS 17.6 GiB, 5.6 GiB live), so "the term behind the OOMs"
  does not apply at this scale.

### Phase 1 — cross-view arrangement sharing (spine substrate first)

- A program-level arrangement registry keyed by (relation identity, key signature,
  partitioning), spanning views in `CompileProgram` — the arrangement-level counterpart of
  `design-cross-view-cse.md`'s plan-level interner.
- **Coordinated GC:** shared-trace frontier = min of readers' frontiers (§4). Lifts the
  current "no join-key GC frontier" guard.
- **Snapshotable shared ops:** required before this is usable under persistence (ivm-bench
  checkpoints). Lifts the "no snapshot codec" guard.
- Generalize beyond the right input of an inner join: left inputs, semi-joins, and
  aggregate-output → join-on-group-key (paper §5.3.2) if Phase 0 finds sites.
- Parallel path: share only between readers with the same partitioning key.
- Typed path: decide whether sharing stays structural-only or the typed compiler learns it;
  measure what forcing structural costs on batch-1 first.

**Gate:** byte-identical output (existing sharing tests + incremental≡batch PBT on shared
plans), and a memory win on batch-1 roughly matching Phase 0's duplicated-state estimate with no
throughput regression. If it ships, it becomes **default-on**.

### Phase 2 — n-ary join node + arrangement-aware join implementation

- `MultiJoinPlan`: flat variadic inner join over k inputs with **equivalence classes** (not
  pairwise keys) and a residual, produced by a join-fusion rule in `PlanOptimizer` (the
  flat-AST lesson: a variadic node, not nested binaries).
- **First lowering = today's binary tree**, chosen in the current order → byte-identical
  plans. A pure refactor validated by the existing PBT.
- A **join-implementation stage after `PlanCse`** that sees the n-ary join and the Phase 1
  registry, chooses binary order (and later delta), and owns the **lift-filter-iff-arranged**
  rule (§2.3) so predicate pushdown stops blocking sharing. `ShareArrangements` detection
  folds into this stage.
- Fusion boundaries: outer joins, joins with LATENESS/temporal residuals, and TOP-K/window
  barriers stay as boundaries in v1.

**Gate:** byte-identical; no regression on Nexmark/fraud/batch-1. On its own this phase buys
nothing — it is the enabler for Phase 3 and for state-aware binary ordering.

### Phase 3 — delta-join operator

- Core operator: k inputs, one path per input, pre/post-tick versions per §4; each path
  probes shared arrangements (gallop). Planner rule: take delta when it needs zero new
  arrangements beyond the registry (Materialize's conservative rule), optionally "no more
  than binary" behind a flag; never for k = 2.
- Residuals: applied after a path's last probe; reconcile with the residual pushdown into the
  flat join combine.
- Parallel: each probe on a new key re-partitions the path's intermediate; compare exchange
  counts against the binary tree before claiming W>1 wins (the exchange arc showed barrier
  coordination is our ceiling — `docs/design-row-representation.md` §15).
- Late materialization (narrow `(fk, pk)` arrangements) only if Phase 0/3 numbers show the
  multiple-copy cost biting; join column pruning already narrows arrangement payloads.

**Gate:** incremental≡batch PBT over random k-way inner joins (flat + spine, ±1 weights);
retained-state and allocation reduction on batch-1 star joins; throughput neutral-or-better at
W=1 and measured (not assumed) at W>1.

## 6. Open questions

1. **Outer joins.** dbt SQL is LEFT-JOIN-heavy. Options: keep them as fusion boundaries;
   decompose LEFT JOIN into inner ⋈ ∪ antijoin-padded rows (Materialize-style) and see whether
   the inner part fuses; or measure first how much batch-1 state is behind outer joins.
2. **Temporal SCD residuals** (`BETWEEN effective AND end` style). Do they fit a delta path, or
   do they force the binary tree? Interacts with the landed residual pushdown.
3. **What does Feldera's star join actually do at runtime?** Read
   `crates/dbsp/src/operator/dynamic/multijoin/star_join.rs` and `CreateStarJoins.java`
   (MIT) before designing Phase 3: update rule, which arrangements it requires, whether it is
   restricted to star (single-hub) shapes, and how it interacts with `ShareIndexes`. Record in
   `docs/research-feldera/`.
4. **Sharing vs pruning.** Feldera *widens* indexes to share; we prune join inputs. Which wins
   per site is a state-size question (one wide shared arrangement vs several narrow private
   ones) — needs a rule, not a default.
5. **Aggregate output arrangements.** Does our aggregate keep an output-side index a
   downstream join could read? If not, is it worth adding?
6. **Typed path.** Sharing is structural-only today. The typed program-path arc stopped
   because typing batch-1 views *raised* allocation (`design-row-representation.md` §23), so
   structural-only may be no loss on batch-1 — confirm which path its views actually take
   before spending effort here.

## 7. Measurement on the Mac

- Per `docs/handoff-machine-migration.md`: i9 numbers and Mac numbers are **not comparable**
  (unified memory moves exactly the allocation term this arc turns on; no W=24). Declare a
  Mac baseline at the start of Phase 0 and compare only within it.
- Memory metrics (retained state from `CollectStats`, managed heap, RSS) are less sensitive to
  the hardware change than throughput — another reason to lead with them.
- Any Feldera comparison on the Mac requires an arm64 pipeline-manager image; verify the
  manifest before trusting numbers.
- Expect the incremental `DbspNet.Sql` build to be flaky for mutation-style tests;
  clean-rebuild before trusting a "the test still passes" result.
