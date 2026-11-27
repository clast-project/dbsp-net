# Research: shared arrangements, delta joins, and arrangement-aware join planning

Status: **research plan — nothing built. Measurement-first, phase-gated, retire-if-absent.**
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
| cross-view sharing | **absent** — each view gets a fresh `CompileContext` (`PlanToCircuit.CompileProgram`); named views share *streams*, not arrangements |
| n-ary join | **absent** — `JoinPlan` is binary; a k-way join compiles to a binary tree with integrated intermediates |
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
