# Design: structural-parallel exchange insertion for `PlanToCircuit` (batch-1 competitiveness)

**Status: BUILT + MEASURED. 2026-07-21.** (§0–§8 are the original scoping/plan; §9 records what was
built and what the measurements said — read it for the outcome.)
Companion to `docs/design-columnar-batch1.md` §9 (the reframe) and `docs/design-row-representation.md`
(the exchange/parallel arc, §15). Same discipline: design-first, measure-first, benchmark-gated,
retire-if-it-loses.

## 0. Why this, why now

The Feldera SF=3 batch-1 scaling curve was measured 2026-07-21 (faithful OAT harness, this i9-12900K
box, 8P+8E):

| Feldera workers | duration_s | vs 1-core | Eff |
|--:|--:|--:|--:|
| 1 | 56.07 | 1.00× | 100% |
| 2 | 34.36 | 1.63× | 82% |
| 4 | 23.93 | 2.34× | 59% |
| **8** | **18.56** | **3.02× (peak)** | 38% |
| 12 | 20.47 | 2.74× | 23% (regresses) |

Two facts reframe the whole batch-1 arc:
1. **Feldera single-core (56.07s) ≈ dbsp-net serial (~59.5s local ServerGC).** Batch-1 per-row
   representation edge is only ~1.06× — the algorithmic wins already closed the per-row gap the
   columnar arc was chasing. **Columnar buys ~nothing on batch-1; serial is already ~parity.**
2. **Feldera's whole batch-1 advantage over us (20.5s vs ~60s, ~2.9:1) is parallelism**, and it
   saturates at ~3× / knee W=8 (negative at W=12 — the synchronous-BSP straggler wall, §15). We are
   W-insensitive (§15.8), so we would not take that oversubscription hit.

**Therefore batch-1 competitiveness is a parallelism-implementation problem.** `PlanToCircuit` (the
structural program compiler the ivm-bench server uses) inserts **zero exchanges** today — it builds one
single-threaded circuit. Porting the typed compiler's exchange-insertion strategy to the structural
path, at a realized 2.5–3×, takes ~59.5s → **~20–24s = 77–92% of Feldera's peak, up to parity vs its
configured run** — inside the 50–80%+ "competitive" goal, plausibly parity, with **no rep rewrite**.

## 1. Premise confirmed by code (2026-07-21 map)

- **The runtime substrate is already generic over `StructuralRow` — NO new operators.**
  `ExchangeOp<TKey,TWeight>` (`Core/Circuit/Operators/ExchangeOp.cs:21`), `ExchangeIndexOp<TKey,TRow,TWeight>`
  (`ExchangeIndexOp.cs:25`), `ExchangeIndexJoinOp` (`ExchangeIndexJoinOp.cs:34`), and the
  `CircuitBuilder.Exchange`/`ExchangeIndex`/`ExchangeIndexJoin` wrappers
  (`Core/Circuit/CircuitBuilder.cs:184/221/260`) are all `<TKey,TRow>`-generic and directly
  `<StructuralRow>`-instantiable. `ParallelCircuit.Build`/`ShardedInput`/`ShardedOutput`
  (`Core/Circuit/ParallelCircuit.cs:114/356/375`) drive the whole thing.
- **Key elision is free on the serial path.** `CircuitBuilder.ExchangeIndex` at `Workers<=1` degrades to
  exactly `GroupProject(input, keyOf, row=>row)` (`CircuitBuilder.cs:233-236`) — **byte-identical to what
  structural `CompileInnerJoin`/`CompileAggregate` already emit**. So the parallel path is a superset;
  W=1 must reproduce today's circuit bit-for-bit (a built-in regression guard).
- **The typed path already does all of this** (`TypedPlanCompiler.TryCompileParallel`,
  `TypedPlanCompiler.cs:107`) — but only for typed struct rows, paying the §23 typing penalty. The
  structural port shuffles `StructuralRow` *refs* → avoids that penalty entirely.

## 2. The algorithm to port (from `TypedPlanCompiler`)

Thread a partition-key annotation through the compile and insert an exchange only when the data is not
already co-partitioned on the operator's key.

- **Partition state.** The typed compiler threads `TypedNode(… bool ShardDisjoint, int[]? PartitionKey)`
  (`TypedPlanCompiler.cs:216`). `PartitionKey` = the column indices the stream is currently hash-partitioned
  by. The structural compiler passes a bare `Stream<ZSet<StructuralRow,Z64>>` with **no partition
  metadata** → the port must add the equivalent (a small struct or a side-table keyed on the compiled
  stream carrying `int[]? PartitionKey` + `bool ShardDisjoint`).
- **Elision test.** `IsKeySubset(dataKey, opKey)` (`:223`): if the current partition key ⊆ the operator's
  key, no shuffle. Reuse verbatim.
- **Per-node decisions (typed → structural):**
  - **Scan:** sharded by whole-row hash, `ShardDisjoint=true`, `PartitionKey=null` (`:527-540`).
  - **Join:** shuffle both sides by equi-key indices, fused via `ExchangeIndexJoin` (single barrier) or two
    `ExchangeIndex`; output `PartitionKey = leftIndices` (`:827/834/930`).
  - **Aggregate:** `needsExchange = Workers>1 && !(inner.PartitionKey ⊆ groupIndices)`; else plain
    `GroupProject`; output `PartitionKey = iota(keyCount)` (`:1735-1797`).
  - **Distinct:** shuffle by whole row when `Workers>1` (`:1227-1231`).
  - **Partitioned window / TopK:** shuffle by the PARTITION BY column list (`:1296/1373`).
  - Also: SemiJoin, scalar-subquery joins (extra `GroupProject` sites).

## 3. Concrete insertion points in `PlanToCircuit.cs`

All line numbers per the 2026-07-21 map (`src/DbspNet.Sql/Compiler/PlanToCircuit.cs`).

| Site | Today | Parallel change |
|---|---|---|
| Single-query build | `RootCircuit.Build(…)` **:105** | branch to `ParallelCircuit.Build(workers,…)` |
| Program build | `RootCircuit.Build(…)` **:286** | same; sharded inputs replace **:298**, sharded/gathered output replaces `Integrate` **:370** |
| Table input | `builder.ZSetInput<StructuralRow,Z64>()` **:112** | `ShardedInput` when parallel |
| Inner join (both sides) | `builder.GroupProject(…)` **:1820 / :1870** | `builder.ExchangeIndexJoin` (or 2× `ExchangeIndex`) keyed on `ExtractEquiKeyIndices` (**:2905**) |
| Aggregate | `builder.GroupProject(…)` **:3017** | `builder.ExchangeIndex` on group indices, with `IsKeySubset` elision |
| Distinct | before `EmitDistinct` (helper **:548**) | `builder.Exchange` by whole-row hash |
| Partitioned window/TopK | dispatched **:1210-1223** | `builder.Exchange` by PARTITION BY indices |

Key columns are **already available** at each site as `int[]` indices: joins via
`ExtractEquiKeyIndices`/`ExtractKey` (**:2905/:2942**), aggregates via `AggregatePlan.GroupKeys` (bare
`ResolvedColumn.Index`), distinct = whole row. So building the partition delegate needs no new plan
analysis — only the hash (below).

## 4. The one genuinely new piece: a `StructuralRow`-slot partition hash

`StablePartitionHash` (`src/DbspNet.Sql/Compiler/StablePartitionHash.cs`) has one overload per **typed**
CLR column type. `StructuralRow[i]` returns a **boxed `object?`** (`StructuralRow.cs:64`). Need a
structural variant:

```
int PartitionOf(StructuralRow row, int[] keyIndices, SchemaColumn[] keyCols)
  // fold StableHash.Combine over StablePartitionHash.OfBoxed(row[keyIndices[k]], keyCols[k].Type)
```

`OfBoxed(object?, SqlType)` dispatches on the column's `SqlType` to the **same underlying `StableHash`
reductions** the typed overloads use — so a value hashes to the same worker whether it arrives typed or
structural (required for snapshot/restore co-location and for typed↔structural A/B parity). Null → the
existing `NullHash` sentinel. This is the only new code; everything else is reuse.

## 5. Build increments (gate-first, retire-if-loses)

1. **Increment 0 — partition-hash + threading, W=1 byte-identical.** Add `OfBoxed`, the node partition-key
   threading, and the `ParallelCircuit.Build` branch, but keep `workers=1`. **Gate: `IvmBatchProfile` 16
   outputs byte-identical + full suite green + circuit structurally identical to today (W≤1 exchange
   degradation proves this by construction).** No perf claim — this is the safe scaffold.
2. **Increment 1 — one hot join+agg subgraph parallel.** Enable exchanges on the highest-volume fact
   path (e.g. `fact_holdings`/`fact_watches` joins + `watches` aggregate). **Gate: byte-identical outputs
   at W=2/4/8 (correctness) + that subgraph's wall scales positively (measure via the operator profiler,
   `DBSPNET_PROFILE=1`).** Retire if it doesn't scale.
3. **Increment 2 — whole batch-1 program parallel, W-swept.** Turn on program-wide exchange insertion;
   sweep W=1/2/4/8/12 on `IvmBatchProfile` (ServerGC). **Gate: byte-identical + realized scaling ≥ ~2×
   (→ ≤30s → ≥62% of Feldera).** This is where the **open number** lands (see §6).

## 6. Risks & open numbers (the honest part)

- **Real-DAG scaling factor is THE unknown.** The 2.5–3× projection is from `ParallelScalingProbe` — a
  single best-case disjoint-shard join+proj (3.07× @ W=8). The real batch-1 DAG has: SCD-2 temporal
  joins (skew on hot keys), wide-row window aggregates (partition-key shuffle of fat rows), an all-view
  program with many exchanges (barrier coordination tax, §15's 40% wait), and gather-side re-materialize.
  Realized could be 2–2.5× → ~24–30s → 62–77%. Increment 2 measures it before any parity claim.
- **Coordination tax is real and rises with W (§15).** Our own arc found ops scale 7–9× but realized step
  only 3.5–5×, barrier WAIT → 40% at high W. Batch-1's coarse ticks (bulk load, big batches) should HELP
  (lower relative variance than Nexmark's fine ticks) — but this is a hypothesis to test, not a given.
- **Skew on SCD-2 keys.** Hash-partitioning by join/group key can land a hot symbol/account on one worker.
  The co-location invariant blocks work-stealing (§15). If a single fact key dominates, scaling caps below
  the probe. Measure Imbal via the step profiler on the real DAG.
- **W-sizing.** Feldera peaks at W=8 and regresses at W=12 on this box; we are W-insensitive but should
  still default W to the P-core count, not oversubscribe. `ParallelCircuit` already spawns no thread at
  W=1.
- **Output gather / re-materialize.** ivm-bench truncate-output re-materializes full state per batch;
  `ShardedOutput` sums Z-sets across workers. Confirm the gather cost doesn't eat the parallel win on the
  output-heavy views (it's ~output I/O, which Feldera pays too).

## 7. Correctness strategy

- **Oracle:** mirror `tests/DbspNet.Tests/Sql/ParallelTypedCompilerTests.cs` (+ `TumbleParallelTests`,
  `WindowAggregateParallelTests`) for the structural path: structural-serial ≡ structural-parallel(W) ≡
  batch, across inserts/deletes/group-growth/retractions, W=1/2/4/8.
- **End-to-end gate:** `IvmBatchProfile` 16 output row-counts + value-diff byte-identical serial vs parallel.
- **W=1 identity:** the `Workers<=1` exchange→`GroupProject` degradation makes W=1 structurally identical to
  today's circuit — a free regression guard.
- **Assembly patterns to copy:** `tests/DbspNet.Tests/Circuit/{ExchangeOpTests,ParallelCircuitTests,
  ShardedIoTests}.cs`; the structural-parallel thesis probe `Scratch/ParallelScalingProbe.cs`.

## 8. Bottom line

The port is compiler-only and additive: (a) thread `PartitionKey int[]?`/`ShardDisjoint` through the
structural node compile; (b) branch the two `RootCircuit.Build` sites to `ParallelCircuit.Build` with
`ShardedInput`/`ShardedOutput`; (c) swap the four `GroupProject` shuffle points for
`Exchange`/`ExchangeIndex`/`ExchangeIndexJoin` keyed on already-available column indices, with `IsKeySubset`
elision; (d) write the one new `StructuralRow`-slot stable partition hash. No new runtime operators. The
measured Feldera curve says this is the lever that makes batch-1 competitive; the open number Increment 2
must land is the **real-DAG realized scaling factor**.

## 9. Built + measured (session outcome, 2026-07-21)

All of the below is **additive and opt-in** (off by default), **byte-identical at W=1** by the exchange
degradation, and lands with the full suite green. Correctness oracle: `ParallelStructuralCompilerTests`
(structural-serial ≡ structural-parallel at W=1/2/4/8 across join / aggregate / distinct / partitioned
window / top-K / union, plus fused and broadcast variants) + `CardinalityEstimatorTests`.

### 9.1 Increment 0 — shipped, gated
Built exactly as §8: `StablePartitionHash.OfBoxed/OfRow/OfWholeRow` (the one new structural row-slot
hash), partition-state threading + `IsKeySubset` elision + a shardability guard (`CanCompileParallel`) in
`PlanToCircuit`, the `GroupProject → Exchange*` swaps, `PlanToCircuit.TryCompileParallel` +
`ParallelStructuralCompiledQuery`, and the program analogue `TryCompileProgramParallel` +
`ParallelCompiledProgram` (driver-side integrate-per-view gather). The swaps degrade to the identical
`GroupProject` at W≤1, so the serial path is unchanged by construction.

### 9.2 Increment 2 — whole-program parallel is BLOCKED (the honest finding)
The batch-1 program is one circuit at one worker count, so a single un-shardable view forces the whole
program serial. Probing the real SF=3 deploy spec: **11 of 50 views block it** — 6 LEFT joins (pure
equi, tractable to add), 4 semi-joins (tractable), and **5 global-RANK leaderboards**
(`RANK() OVER (ORDER BY … DESC)`, no PARTITION BY — inherently sequential, the hard wall). So whole-program
parallel is not reachable on this substrate without mixed serial/parallel regions, independent of join
coverage. (`IvmBatchParallelProbe` reports the live blocker list.)

### 9.3 Increment 1 — the open number, measured (real SF=3, ServerGC, i9-12900K)
Per-worker `StepProfiler` decomposition (split=movement, wait=coordination, gather=movement, residual=op)
of two shardable hot fact subgraphs (`trades_history`, `holdings_history`) resolved the scaling wall:

- **The wall is barrier WAIT (46–56% at W=8) driven by load IMBALANCE (1.7–2.1×), NOT data movement
  (7–20%).** This **corrects §6 / the prior arc's "memory-bandwidth bound" conclusion** — that came from
  `ParallelScalingProbe`'s disjoint-shard best case (no skew, no barriers). The real DAG is
  coordination/skew-bound, which is *software-addressable*, not the hard bandwidth wall.
- Skew source: low-cardinality dimension joins (a 5–14-value reference key hash-sharded across 8 workers
  is inherently lopsided).

### 9.4 The levers, and the result
- **Join-exchange fusion** (`ExchangeIndexJoin`, single barrier vs two; `CompileOptions.CoalesceJoinExchange`).
  Correct, modest: W=8 wait 56→51%, ~1.58→1.75× on `trades_history`. Barriers matter, skew dominates.
- **Broadcast join for small dimensions** — the decisive lever. New all-gather `BroadcastExchangeOp` +
  `CircuitBuilder.BroadcastExchange`; a join whose right side is a small dimension keeps the fact on its
  balanced partition and replicates the dimension to every worker (each worker joins locally). Eliminates
  the wall: imbalance → 1.0×, wait → ~2%, op ~90%.
- **Production-ready, size-gated broadcast**: `CompileOptions.BroadcastMaxRows` + `RelationRowCounts`, with
  a `CardinalityEstimator` deriving each dimension view's size from deployment-supplied base-table counts
  (unknown size ⇒ hash join, never a blind broadcast). Connector helper `DeltaRowCounts` reads the counts
  from Delta transaction-log `numRecords` (no scan; returns null on incomplete stats). **The size gate is
  both safer and faster than broadcast-all** (it broadcasts only the tiny refs, hash-joins the large facts).

Realized scaling with the production size gate (byte-identical at every W, balanced, wait-free):

| subgraph | W=1 | W=2 | W=4 | W=8 |
|---|--:|--:|--:|--:|
| `trades_history`   | 1.00× | 1.50× | 1.97× | **2.49×** |
| `holdings_history` | 1.00× | 1.20× | 1.88× | **2.13×** |

**Both hot fact paths clear the ≥2× Increment-2 gate.** The residual ceiling past W≈4–8 (op ~90%, balanced)
is genuinely compute / memory-bandwidth — the representation arc, the hard floor.

### 9.5 What remains to make batch-1 benefit end-to-end
Deploy is compile-once (`DbspNet.Server/DbspNetEngine.DeployAsync`, the `SqlProgram.Compile` site);
batch-1/2/3 are `Resume`+`Wait` cycles on the same compiled program (parallelism is a build-time property,
not per-batch — and it pays on batch-1's bulk load, not the tiny 2/3 increments). Wiring parallel there is
a small change, but it falls back to serial for batch-1 today because (a) whole-program parallel is blocked
(§9.2) and (b) `ProgramRunner` drives only the serial `CompiledProgram`. To land it: a parallel
`ProgramRunner`, LEFT/semi-join coverage, and a story for the 5 global-rank views (gather-on-one-worker /
mixed regions) or accept they cap the single-circuit approach.

### 9.6 Scalar subqueries and EXCEPT (2026-12-24, #115 step 1)

A scalar subquery used to keep its whole program serial, and with it every construct that lowers to
one: IN and EXISTS outside a top-level AND, NOT IN over nullable operands, an uncorrelated EXISTS.

| node | at W > 1 | output partition | re-shard |
|---|---|---|---|
| `ScalarSubqueryJoinPlan` | the subquery's row is broadcast, the outer rows stay | the outer side's | left: as the outer side claims (`BroadcastLeftPlacement`, #145); right: replicated |
| `CorrelatedScalarSubqueryJoinPlan` | a keyed LEFT JOIN: the whole outer side, NULL keys included, and the subquery both go by the key tuple | the key columns, when each key is a bare outer column | both traces by the key |
| `DifferencePlan` (EXCEPT) | nothing exchanged: the difference is linear | none | stateless |

The subquery side of the correlated join is exchanged even though its aggregate groups by the same
keys. The aggregate skips its own exchange when its input is already partitioned on some of them, and
then its groups are not where the key tuple hashes to (`c_elided` in the tests). Only a recursive CTE,
a non-hashable key and the join types with no parallel form still force the serial program.
A checkpoint written by the serial fallback records one worker and keeps running serially.
Tests: `ParallelOuterSemiJoinTests`, `ReshardBroadcastJoinTests`, `InputContractTests`.

#### Measured (2026-12-24, M4 Pro 10P+4E, native macOS, Server GC, DATAS off)

`dotnet run --project src/DbspNet.Benchmarks -c Release -- scalarpar scale`, with
`DOTNET_GCDynamicAdaptationMode=0 DOTNET_TC_CallCountingDelayMs=0`. Speedup of the step over the serial
program each shape used to fall back to; 1M rows per table (100k outer rows for "one row per group"); a tick's
size is the rows it changes over both tables. Bulk is the median of 5 runs, a tick the median over runs of the
mean tick (3 runs for the two shapes with no 10-row column). Every arm's final view was identical, and W=1
matched serial to within a few percent, bar one noisy EXCEPT bulk (0.91×).

| program | serial bulk | bulk W=4 / 8 / 12 | 10-row tick W=4 / 12 | 1k-row tick W=4 / 12 | 10k-row tick W=4 / 12 |
|---|--:|--:|--:|--:|--:|
| correlated, 5 rows per group | 1878 ms | 3.1 / 5.3 / 6.2× | 1.2 / 0.23× | 2.0 / 1.7× | 3.0 / 2.9× |
| correlated, one row per group | 1618 ms | 2.4 / 4.2 / 4.7× | 0.96 / 0.13× | 2.0 / 2.0× | 2.7 / 3.3× |
| uncorrelated, value never moves | 340 ms | 3.1 / 5.3 / 4.6× | 0.49 / 0.04× | 1.4 / 1.1× | 2.2 / 2.4× |
| uncorrelated, value moves each tick | 386 ms | 2.3 / 2.9 / 2.6× | – | – | 3.4 / 5.3× |
| NOT IN, nullable | 1182 ms | 2.6 / 4.9 / 5.4× | – | – | 2.8 / 4.0× |
| EXCEPT | 1394 ms | 2.4 / 3.5 / 3.9× | 0.78 / 0.10× | 1.9 / 1.5× | 2.2 / 2.4× |

- **Tiny ticks lose at high W.** A 10-row tick costs 280–370 µs at W=12 whatever the query (10–83 µs serial):
  that is coordination, not rows. W=4 is best or close to it up to 1,000 rows a tick.
- **Some small ticks rewrite the whole outer side.** A 100-row tick that moves an uncorrelated scalar takes
  0.94 s serial and 0.18 s at W=12; NOT IN over nullable operands takes 1.8 s and 0.47 s, more than its bulk
  load, and its profile points to the hidden counts, which move on most ticks. Both come from the lowering, not
  from the parallel compile.
  *Fixed for NOT IN (2026-12-24).* The subquery's row count was joined to every outer row, so a tick that moved
  it by one re-emitted about 2M rows to change 40–49 view rows. The hidden counts of `IN`, `NOT IN` and `EXISTS`
  are now joined as their sign (`Resolver.SignOfCount`): only a count reaching or leaving zero rewrites the outer
  side. The mean 100-row tick went from 1.8 s to 0.18 ms serial and from 0.47 s to 0.7 ms at W=12; a 10k-row
  tick is 9.7 ms and 3.9 ms. Bulk is unchanged. The table above is from before the fix, and the moving scalar
  still rewrites the outer side.
  *Fixed for a scalar compared with no outer column (2026-12-24, #165 option 3).* The predicate of
  `WHERE (SELECT SUM(i.qty) FROM i) > 0` now runs in the subquery, and its boolean is joined
  (`ScalarPredicatePushdown`, which lists what may move). `scalarpar scale uncorr_cmp,corr_cmp`, two sessions of 3
  runs per build, mean tick before → after:

  | program | 100 rows, serial | 100 rows, W=12 | 10k rows, serial | 10k rows, W=12 |
  |---|--:|--:|--:|--:|
  | `WHERE (SELECT SUM(…)) > 0` | 311 → 0.14 ms | 40 → 0.45 ms | 321 → 4.3 ms | 46 → 2.2 ms |
  | correlated `(SELECT SUM(…)) > 1000` in SELECT | 0.37 → 0.23 ms | 0.43 → 0.40 ms | 31 → 16.6 ms | 5.9 → 4.4 ms |

  Serial bulk is unchanged. At W=12 the first program's bulk step read 143 → 179 ms, because one 32 ms collection
  falls inside it that did not before; it allocates 4% less. A scalar compared with an outer column
  (`amt > (SELECT …)`) or selected still rewrites the outer side; for the comparison, see
  [design-scalar-comparison-join.md](design-scalar-comparison-join.md).
  *One status column for the nullable forms (2026-12-25, #164).* `IN` and `NOT IN` with a nullable operand joined
  the subquery's row count and its NULL count separately, each join with its own copy of the outer rows. They
  now join one status (no rows / no NULL / a NULL, and a fourth for a negative NULL count under signed inputs)
  from one aggregate (`Resolver.LayerSubqueryStatus`). The aggregate reads the value as TRUE or NULL: over the
  value itself it kept the subquery's distinct values and rescanned them each tick, 0.49 ms instead of 0.14 ms.
  `scalarpar scale notin,notin_corr,in_select 12`, three processes of 5 runs per build, alternated:

  | program | live state, serial | live, W=12 | bulk step, serial | bulk, W=12 | 100-row tick, serial | 100 rows, W=12 |
  |---|--:|--:|--:|--:|--:|--:|
  | `NOT IN` in WHERE | 510 → 387 MiB | 733 → 610 | 1141 → 925 ms | 252 → 216 ms | 0.19 → 0.14 ms | 0.74 → 0.51 ms |
  | the same, correlated | 628 → 489 MiB | 724 → 584 | 1431 → 1156 ms | 637 → 479 ms | 0.19 → 0.14 ms | 0.70 → 0.52 ms |
  | `IN` in SELECT | 598 → 474 MiB | 645 → 522 | 1805 → 1460 ms | 333 → 246 ms | 0.26 → 0.19 ms | 0.77 → 0.55 ms |

  The match count of `IN` outside WHERE is joined on the value too, so it stays a join of its own.
- Bulk is the step alone. The benchmark pushes rows on the driver, which costs ~110 ms more at W>1 for 1M rows
  a table; the column push that connectors use is not measured. GC-sensitive numbers are not confirmed on Linux.

**The correlated join's subquery-side exchange is not worth skipping.** When the subquery's aggregate exchanged
on exactly the join's key tuple, every group is already where the join wants it. `scalarpar skip` checks that,
and replaces the exchange in the built circuit with one that indexes the rows in place:

| step time saved, W=4 / 8 / 12 | bulk | 10-row tick | 100-row tick | 1k-row tick | 10k-row tick |
|---|--:|--:|--:|--:|--:|
| correlated, 5 rows per group | 1 / 2 / 3% | 5 / 10 / 13% | 1 / 5 / 9% | 0 / 1 / 2% | 0 / 1 / 1% |
| correlated, one row per group | 4 / 2 / 3% | 6 / 8 / 17% | 2 / 8 / 14% | 1 / 3 / 5% | 1 / −2 / 3% |
| EXCEPT, both inputs of its matching join | 7 / 6 / 6% | 6 / 6 / 18% | 7 / 14 / 21% | 3 / 7 / 9% | 2 / 2 / 1% |

The exchange's own work is 2.4% of the bulk step's with 5 rows per group and 15–16% with one, but most of it is
the index the join needs anyway. The larger savings are on tiny ticks at high W, where fewer workers wins by
more. Not built. A skip would need the subquery stream's `PartitionInfo` to name the correlation columns in key
order with the same types; `c_elided` would not match and would keep its exchange.

### 9.7 The pairs of a subquery without an equality (2026-12-28, #115 step 4)

`(SELECT COUNT(*) FROM b WHERE b.v < a.v)` compares every value D of the outer rows with every row L the subquery
reads. There is no key to exchange by. An ordinary join without a key gathers both sides on worker 0; here the pairs are
the whole work, so they are spread (`JoinPlan.Spread`, set only by `Resolver.Decorrelation.cs`: a cross join
that a query writes stays where it is, and so does its state).

**The grid.** The W workers are laid out in r rows of c (`WorkerGrid`): r is the largest divisor of W up to √W, 2 × 4 for
8, 1 × 7 for 7. A row of D goes to all c workers of one grid row, a row of L to all r workers of one grid column
(`GridExchangeOp`). Each pair meets on the one worker where the two lines cross, so the sum of the workers' joins
is the join. A row's line is the one through the worker that a hash exchange of the whole row would send it to.

The other ways to place such a join are grids too, which is why there is one operator and one re-shard placement for all:

| placement | grid | rows held | rows sent for a change | when |
|---|---|---|---|---|
| grid | r × c | c·D + r·L | c·ΔD + r·ΔL | neither side is known to be small |
| L on every worker | W × 1 | D + W·L | ΔD + W·ΔL | L is small, or one row |
| D on every worker | 1 × W | W·D + L | W·ΔD + ΔL | the outer rows are few |
| one worker | 1 × 1 | D + L | ΔD + ΔL | `DBSPNET_SUBQUERY_PAIRS=gather`, or a column type without a stable hash |

"Small" is the rule of broadcast joins (`BroadcastMaxRows` over the recorded row counts). D has at most as many values
as the outer rows, so their count is the bound. Of two small sides L is sent everywhere: D then stays
partitioned by its columns, and the aggregate by them needs no exchange. That claim is carried past the
projection between the two, which leaves them in their places, for these joins only: for others the exchange it would save is in the snapshots there
are. A grid claims no partition. The choice depends on the sizes and not on W, so a program has the same
operators for every W ≥ 2.

**State.** Both sides are kept, one copy per worker of the line. A checkpoint records the setting
(`compile.subquery_pairs`) beside the row counts, and a restore compiles with what was recorded. The placement's name is in
the operator fingerprint, so a host that compiles with other options or fresh row counts is refused. The re-shard
placement is `ReshardPlacement.OnLine`: the hash and, as a function of W, the grid. A re-shard takes each line's rows from its first
worker (the others must have as many), checks that they belong to the line at the old W, and writes them to the workers of
their line at the new one. A re-shard cannot turn one placement into another.

Open: an ordinary join without a key could use the grid too, but its state would move. COUNT and SUM could be computed for
each worker's pairs before the exchange, so that a group is one row per worker.

Tests: `WorkerGridTests`, `SubqueriesWithoutEqualityDuckDbTests` (every step against DuckDB, serial and in six placements),
`ReshardSubqueryPairsTests`, `SubqueryPairsTests`.

#### Measured (2026-12-28, Intel i9-10900, 10 cores and 20 threads, Windows, nothing else running)

`dotnet run --project src/DbspNet.Benchmarks -c Release -- scalarpar pairs all 4,8 5`, with
`DOTNET_GCDynamicAdaptationMode=0 DOTNET_TC_CallCountingDelayMs=0`. About 3M pairs each, half of which match, but for
`lt_near`, where 1 in 200 does. Every arm's final view was identical. Bulk is the median of 5 runs, a tick the median
over runs of the mean tick.

First step / a tick of 40 changed rows, in ms:

| query | outer × inner rows | serial | 4: grid | outer on every | inner on every | one worker | 8: grid | outer on every | inner on every | one worker |
|---|---|---|---|---|---|---|---|---|---|---|
| `lt_even` | 1,800 × 1,800 | 1,287 / 299 | 405 / 127 | 411 / 123 | 368 / 125 | 1,262 / 295 | 249 / 92 | 236 / 88 | 266 / 89 | 1,334 / 311 |
| `lt_few` | 30,000 × 3,000 | 1,088 / 129 | 354 / 40 | 373 / 42 | 346 / 40 | 1,153 / 107 | 230 / 26 | 272 / 25 | 218 / 26 | 1,134 / 101 |
| `lt_many` | 10,000 × 300 | 1,246 / 347 | 379 / 108 | 398 / 110 | 353 / 98 | 1,314 / 316 | 256 / 76 | 225 / 79 | 217 / 76 | 1,353 / 325 |
| `lt_near` | 30,000 × 3,000 | 225 / 7.7 | 74 / 4.2 | 82 / 4.2 | 78 / 3.7 | 235 / 4.7 | 60 / 2.8 | 49 / 3.2 | 53 / 2.6 | 231 / 3.7 |

- On 8 workers the first step is 3.8 to 5.2 times as fast as on one. On one worker of the 8 it gains nothing.
- The grid is within 23 % of the better broadcast on the first step and within 13 % on a tick. Which broadcast is the better
  one changes from query to query, and mostly by less than that.
- What is held after the first step differs by less than 3 MiB between the placements (87 to 88 MiB for `lt_even`): in one
  process the workers of a line share the rows. Between processes the table of placements above is what counts.

## 10. Per-batch state persistence (2026-07-21)

§9.5 left the program path **stateless across batches**: `DeployAsync` compiled with
`snapshotCodecs: null` and `ProgramRunner` had no checkpoint hook at all, so a batch's engine state
lived only in memory. Two consequences, one honest-measurement and one durability:

- **The batch number was not the whole batch.** Feldera's per-batch cost includes making state
  durable; ours measured step + output write only. Comparing them is apples-to-oranges unless we can
  at least *price* the checkpoint.
- **Nothing survived a restart.** Batch 2/3 could only follow batch 1 inside one process lifetime.

### 10.1 What was built

**Serial program path (what the ivm-bench server drives).**
- `ProgramSpec.SnapshotDir` (falling back to `DBSPNET_SNAPSHOT_DIR`) turns persistence on.
  `DbspNetEngine.DeployAsync` then compiles with `ArrowSqlSnapshotCodecs.Instance` and wires a
  `SnapshotCheckpointStore` over a `LocalTableFileSystem`. Unset ⇒ codec-free compile ⇒ the engine is
  bit-for-bit what it was before the option existed. Off by default, deliberately: the head-to-head
  against Feldera should only pay for checkpointing if Feldera's configured run does too.
- `ProgramRunner` gained the hook it was missing, mirroring `PipelineRunner`: an optional
  `ICheckpointStore`, `RestoreAsync`, `CheckpointAsync`, and an automatic checkpoint **at the end of
  each `RunBatchAsync`** — the natural commit point for a runner whose contract is "drain everything,
  then write every output once". Offsets ride in the snapshot manifest, so engine tick T and the
  source cursors commit atomically (the exactly-once alignment invariant).
- The checkpoint is **inside** the batch's measured span on purpose. A batch is done when its state
  is durable; the honest per-batch number is step + output write + checkpoint. `DBSPNET_PROFILE=1`
  now reports a `checkpoint save` phase alongside the other four.
- Restore runs in `DeployAsync` — outside the measured batch, like the compile. `DeployResult` reports
  `Persistent` and `RestoredTick`.

**Parallel program path.** `PlanToCircuit.TryCompileProgramParallel` hardcoded `snapshotCodecs: null`
(the §9.1 shortcut); it and `SqlProgram.TryCompileParallel` now thread an `ISqlSnapshotCodecs`
through to the per-view `CompileContext`. The build closure runs once per replica, so each worker's
operators register their own codecs and the program checkpoints through `ParallelSnapshot.WriteAsync`
as W disjoint `worker-{w}/` shards, written concurrently. A dimension the broadcast size gate
replicates is held — and therefore persisted — once per worker; the gate only broadcasts relations
under `BroadcastMaxRows`, so the W× duplication is bounded and small.

**Coverage limit, stated plainly.** A parallel program integrates each output view on the *driver*
(`ParallelProgramOutput`), not in-circuit, so the materialised views are outside the per-worker
snapshot. The parallel checkpoint restores **operator state exactly** — `ParallelProgramSnapshotTests`
asserts the post-restore tick's gathered delta equals an uninterrupted run's — but the integrated
views restart empty. That is enough to price the checkpoint, not yet enough for a parallel recovery.
The serial path has no such gap (its outputs are in-circuit `Integrate` operators, snapshotted like
any other stateful operator). ~~Closing it needs either in-circuit integration per replica (which would
add per-tick work, so: no) or a driver-side region in the snapshot tree~~ — **this reasoning is
inverted; see §10.4.** The driver-side accumulate is O(|view|) *per tick* and serial, where in-circuit
integration is O(|delta|) and sharded. In-circuit is strictly better on both correctness and
performance.

CI: `ProgramRunnerCheckpointTests` (restore resumes without replaying or skipping; every batch
checkpoints; codecs do not change results) and `ParallelProgramSnapshotTests` (per-worker round-trip
at W=1/2/4/8; W-mismatch refused; codecs do not change results).

### 10.2 Measured (real SF=3, ServerGC, i9-12900K, `IVM_BCAST_MAXROWS=1000`)

`IvmSubgraphScaling` now also times the checkpoint, so the same run reports the step sweep, the
save phase, and the honest total. Output byte-identical to serial at every W, as before.

**(1) The codecs do not touch the step.** The persistent W-sweep reproduces the codec-free sweep's
shape — which is the point: a registered codec is read only by Save/Load.

| subgraph | step scaling W1→W8, codec-free | step scaling W1→W8, with codecs |
|---|--:|--:|
| `trades_history`   | 2.76× | **2.87×** |
| `holdings_history` | 2.17× | **2.17×** |

(The serial codec-vs-codec-free ratio came out 0.87× / 0.94× — i.e. the persistent compile timed
*faster*. That is drift between two separately-timed serial measurements in one process, not a
speedup; the direction that would matter, a systematic penalty, is absent in both.)

**(2) The checkpoint is not cheap, and it only partly parallelizes.**

| subgraph | W | step ms | save ms | total ms | step vs W1 | total vs W1 | MiB |
|---|--:|--:|--:|--:|--:|--:|--:|
| `trades_history`   | 1 | 5852 | 3059 |  8911 | 1.00× | 1.00× | 797.1 |
|                    | 2 | 4571 | 2617 |  7188 | 1.28× | 1.24× | 797.1 |
|                    | 4 | 3272 | 2031 |  5303 | 1.79× | 1.68× | 797.1 |
|                    | 8 | 2036 | 1631 |  3667 | **2.87×** | **2.43×** | 797.2 |
| `holdings_history` | 1 | 8274 | 3941 | 12215 | 1.00× | 1.00× | 1059.9 |
|                    | 2 | 6395 | 3492 |  9887 | 1.29× | 1.24× | 1059.9 |
|                    | 4 | 5729 | 2690 |  8420 | 1.44× | 1.45× | 1059.9 |
|                    | 8 | 3816 | 3152 |  6968 | **2.17×** | **1.75×** | 1060.1 |

Serial reference: `trades_history` step 5717 ms / save 3409 ms / 955.1 MiB; `holdings_history` step
8694 ms / save 3908 ms / 1095.5 MiB.

The save is **34–48% of the durable batch** — a ~1 GiB write per hot subgraph. Per-worker shards are
written concurrently, so it does scale (`trades_history` 3059→1631 ms, 1.88×), but weakly and not
monotonically (`holdings_history` 2690 ms at W=4 → 3152 ms at W=8): past W≈4 the save is disk-bandwidth
bound, not CPU bound. Net effect on end-to-end scaling: `trades_history` 2.87× → **2.43×** (still clears
the ≥2× gate), `holdings_history` 2.17× → **1.75×** (does not, once the checkpoint is counted).

**So: persistence does not erode the parallel step at all — it dilutes the *batch* by adding a
weakly-scaling serial-ish tail.** That is the honest number, and the reason the option is off by
default: turn it on for a durability comparison, leave it off for a step-for-step head-to-head unless
Feldera's configured run also checkpoints per batch.

**(3) Snapshot size is flat in W — and the broadcast W× duplication is measurable and negligible.**
797.1 MiB at W=1/2/4 and 797.2 MiB at W=8 (`trades_history`); 1059.9 → 1060.1 MiB (`holdings_history`).
The per-worker shards *partition* state rather than replicate it; the only replicated state is the
broadcast dimensions, costing **+0.1 / +0.2 MiB at W=8** — exactly what a ≤1000-row size gate predicts.

**(4) The §10.1 driver-view gap, quantified.** The serial snapshot holds one more operator than a
parallel worker's (6 vs 5 for `trades_history`, 9 vs 8 for `holdings_history`) and 158 MiB / 36 MiB
more bytes — that operator is the in-circuit `Integrate` for the output view, and those bytes are the
materialised view itself (982k / 362k rows). That difference *is* the parallel path's missing
coverage, now priced: closing it would add ~4–20% to the parallel save, and it is what a real parallel
recovery would need.

### 10.3 Interaction with structural CSE — safe by fingerprint, not by stable identity

Persistence (§10.1) and the structural CSE pass (`PlanCse`, run unconditionally as the last step of
`PlanOptimizer.Optimize`) touch the same surface: **CSE changes how many stateful operators a program
compiles to.** When a duplicated stateful subplan is interned, it compiles once and is shared, so the
circuit carries *one* operator where a naïve compile carried two. This matters because **snapshot state
is addressed positionally** — the on-disk key is `op-{i}`, `i` being the operator's index in
`RootCircuit.Operators` build order (`Snapshot.cs`); there is no stable per-operator id
(`ISnapshotable` has none). A CSE collapse therefore shifts every downstream operator's positional slot
and lowers the operator count.

**Why this is nonetheless safe.** Two properties combine:

1. **CSE is deterministic** — `PlanCse.Eliminate` is a fixed bottom-up structural hash-cons (the
   `Dictionary` is a canonicalisation lookup, not an iteration-ordered structure), so the same SQL
   compiled by the same binary yields an identical operator set every time. Save-time and restore-time
   circuits match by construction, and the shared operator round-trips at its (single) slot.
2. **Restore is fingerprint-guarded, and fail-safe.** Before loading any state, `Snapshot.ReadAsync`
   checks a schema version, a **plan fingerprint** (`i:op.GetType().FullName` in positional order), an
   aggregate schema fingerprint, and the **operator count** — each throws `InvalidDataException` on
   mismatch (the parallel path additionally pins worker count `W`). So a circuit-shape difference can
   only ever *hard-fail the restore*, never silently mis-map state onto the wrong operator.

**The one real hazard is a CSE on/off boundary.** A checkpoint written with CSE disabled (operator
compiled twice) and restored into a CSE-enabled circuit (operator shared, once) — or vice versa —
produces a different operator count / plan fingerprint and **fails restore**: the engine rebuilds from
scratch rather than corrupting state. Because CSE is unconditional in this tree, there is no in-version
skew; the boundary is a *version* boundary (a checkpoint from a pre-CSE binary restored by a post-CSE
one). Practical severity is low today — persistence is off by default and newly landed, so live
pre-CSE checkpoints are unlikely to exist — but the interaction is real and should be kept in mind
before any decision to gate CSE behind a flag (which would reintroduce the same skew *within* a
version).

**Coverage.** `ProgramCheckpointCseTests` exercises this directly: a q5-shaped view whose identical
`COUNT`-by-`k` subplan appears twice (CSE interns the two aggregates into one shared operator), with a
precondition guard asserting the collapse actually fires on the persisted compile path (`MemoHits > 0`)
and a round-trip asserting a fresh engine restores the collapsed circuit and resumes without replaying
or skipping. The stock `ProgramRunnerCheckpointTests` / `ParallelProgramSnapshotTests` use only
`GROUP BY` + `DISTINCT` views, which contain no duplicated subplan, so this shape was previously
uncovered.

**Optional hardening (not built).** The manifest carries no explicit compiler-config / version marker;
a CSE-boundary skew surfaces as a generic plan-fingerprint mismatch rather than a specific "checkpoint
written by an incompatible compiler configuration" diagnostic. Stamping such a marker into
`SnapshotManifest` would only improve the *error message* — the behaviour is already fail-safe — so it
is deferred as a low-priority nicety, to be picked up if/when checkpoint portability across engine
versions becomes a real operational concern.

### 10.4 The driver-side view is O(|view|) per tick — §10.1's reasoning was inverted (MEASURED 2026-08-31)

§10.1 called the driver-side view a *coverage limit* and rejected the alternative — in-circuit
integration per replica — on the grounds that it "would add per-tick work". **That is backwards, and
the cost is quadratic.**

```csharp
// ParallelProgramOutput.Accumulate(), called for every output view, every Step():
internal void Accumulate() => _view += _delta.Current;
```

`ZSet.operator+` → `Plus` → `ZSetBuilder.From(_entries)`, which allocates a `Dictionary` sized to the
**whole view** and copies every entry (`ZSetBuilder.cs:120-131`) before folding in the delta. So each
tick copies the entire materialised view, on the driver, serially. The in-circuit operator it was
compared against does the opposite: `IntegrateOp.Step()` is `_view.Integrate(delta)` — **O(|delta|),
in place**.

**Measured** (`dotnet run -- parallelview <ticks> 200`, same program / data / final view on both
paths; only the integrate differs):

| ticks | final view | serial alloc | parallel alloc | serial wall | parallel wall |
|--:|--:|--:|--:|--:|--:|
| 200 | 40,000 | 156.8 MiB | 284.0 MiB | 214 ms | 104 ms |
| 400 | 80,000 | 314.0 MiB | 803.5 MiB | 252 ms | 331 ms |
| 800 | 160,000 | 628.5 MiB | **2541.5 MiB** | 345 ms | **1284 ms** |

Serial doubles exactly with the work (156.8 → 314.0 → 628.5 = linear). Parallel goes
284 → 803 → 2541 — **≈4× per doubling of ticks, i.e. quadratic in tick count**. Wall follows
(3.2×, 3.9×). At 200 ticks the parallel path is *faster*; the crossover is before 400, and by 800 it
is **3.7× slower than serial** — on the path whose entire purpose is to be faster.

It does not improve with W. The gather shards; `Accumulate` stays on the driver, so raising W speeds
up everything *except* this term and makes its relative share worse.

**This changes the fix.** Moving the integrate in-circuit, per replica, is not a trade — it is
strictly better on both axes at once:

- **Correctness (the reason this was opened):** the view becomes ordinary `ISnapshotable` operator
  state, inside the per-worker subtrees `ParallelSnapshot` already writes. The §10.1 gap closes with
  no new "driver-side region" in the snapshot tree, and pause/resume on the parallel path becomes
  possible at all.
- **Performance:** O(|delta|) per tick instead of O(|view|), and sharded across W instead of serial
  on the driver.

Open design point, tractable but not free: `CurrentView` would become a gather across the W replica
integrals (their sum, since a row produced by two workers must have its weights summed, exactly as
the delta gather already does). That moves an O(|view|) cost from *every tick* to *every read* — and
reads are rare (a pause, or an explicit query) where ticks are not.

**Also worth noting for the ivm-bench arc:** this is a plausible part of why the parallel program path
was never wired into `ProgramRunner` (§9.5). Batch-1 drives many ticks against million-row views,
which is precisely where a per-tick full-view copy is most punishing.

Probe: `ParallelViewProbe.cs` / `dotnet run -- parallelview [ticks] [rowsPerTick]`.

### 10.5 BUILT — in-circuit per-replica integration (2026-08-31)

Shipped exactly as §10.4 concluded. `TryCompileProgramParallel` now emits, per output view,
`builder.Integrate(stream, viewCodec)` inside the per-replica build closure and outputs the
pass-through delta; `ParallelProgramOutput` holds the W resulting `IntegratedViewHandle`s and forms
`CurrentView` as their **sum** (weights summed, as the delta gather does), cached per tick, with
`W == 1` returning the single shard integral directly and copying nothing. `Accumulate()` and the
driver-side `_view` are gone, so `ParallelCompiledProgram.Step()` is now just `Circuit.Step()`.

**Performance — the quadratic term is gone.** Same probe, same shapes:

| ticks | view rows | serial | parallel *before* | parallel *after* |
|--:|--:|--:|--:|--:|
| 200 | 40,000 | 156.8 MiB | 284.0 MiB | **157.8 MiB** |
| 400 | 80,000 | 314.0 MiB | 803.5 MiB | **315.8 MiB** |
| 800 | 160,000 | 628.5 MiB | 2541.5 MiB | **632.2 MiB** |

Parallel allocation is now linear and tracks serial to within ~0.6% (the residue is the sharded-output
gather). Wall at 800 ticks: **1284 ms → 194 ms**, a 6.6× improvement, and it goes from 3.7× *slower*
than serial to 1.8× faster.

**Correctness.** `ParallelProgramSnapshotTests` previously asserted the gap as expected behaviour
(restored view == the delta since restore); it now asserts the **full view is back immediately after
restore, before any further tick**, and stays equal for a subsequent tick — at W = 1/2/4/8.

The shard sum needed its own oracle, because every other test in that file compares parallel against
parallel and would pass while being consistently wrong. `ParallelView_EqualsSerialView_AtEveryTick`
compares against the **serial** program's single in-circuit integral at every tick and every W. Its
program gained a deliberately non-partitioned view (`SELECT k FROM t` — not grouped, not distinct) so
one output row really is produced by several workers: `per_k` and `distinct_k` both partition by `k`
and have shard-disjoint outputs, so they would pass even if the combine were a union. **Verified by
mutation**: replacing the sum with a union fails the oracle at W=4 and W=8.

Suite 2340 green, repeated three times.

**One unrelated defect this surfaced and fixed:** §26's `MonomorphizedTopKOrderKeyCount` was a
process-wide static, and two §26 tests assert a shape does *not* engage the gate. Any concurrently
running test class that compiled a TOP-K bumped it and failed them spuriously — latent flakiness that
only appeared once the test count grew. It is now `[ThreadStatic]`, which is sound because compilation
runs entirely on the calling thread. (§23.7's window counter only asserts a strict increase, which is
race-free, so it stays a plain static.)

**Still open:** this does not by itself give a parallel `ProgramRunner` (§9.5), and nothing here is
measured on a real sharded program — the probe is W=1 and synthetic, though the mechanism does not
depend on W.

### 10.6 BUILT — the parallel `ProgramRunner` and the server's worker setting (2026-10-29)

Closes §10.5's "still open". `ProgramRunner` now drives either program kind through one batch loop.
The two kinds differ only behind an internal `RunnerProgram` (`src/DbspNet.Connectors.Abstractions/RunnerProgram.cs`):
inputs (`TableInput` vs `ShardedTableInput`), `Step`, and outputs as *current view + last tick's delta*.
That is all the runner reads, so a forked runner would have duplicated the drain loop, the
incremental-output bookkeeping and the profile for no gain.

- **Outputs.** A parallel output's view is `ParallelProgramOutput.CurrentView` (the sum of the W
  in-circuit integrals, §10.5) and its per-tick delta is `CurrentDelta` (the gathered, replica-summed
  delta). Incremental mode sums `CurrentDelta` between writes exactly as it sums the serial
  `IntegratedViewHandle.LastDelta`; truncate mode writes `CurrentView`.
- **Ingest.** `ArrowExtensions.PushArrow(this ShardedTableInput, …)` runs the same column-major decode
  as the serial push and hands it to `ShardedTableInput.Push`, which splits it by whole-row hash. The
  serial path is unchanged (the shared decoder now takes the schema instead of the `TableInput`).
- **Profile.** `DBSPNET_PROFILE` works for both. A parallel program's operator rows are summed over
  the replicas (`ParallelCircuit.CollectOperatorProfile`), so they are worker CPU time, not wall.
- **Server.** `DBSPNET_WORKERS` (default 1, the serial program). With W > 1, `DeployAsync` calls
  `SqlProgram.TryCompileParallel`; if any reachable view does not shard it runs the serial program
  and logs every blocking view and construct to stderr (`SqlProgram.ParallelBlockers`, the
  program-level form of `PlanToCircuit.ParallelBlockers`). `DeployResult.Workers` and
  `SerialFallback` report the choice.
- **Checkpointing forces serial.** With a snapshot directory and W > 1 the deploy runs serially
  (logged). The runner's `ICheckpointStore` snapshots one `RootCircuit` with the source offsets in its
  manifest; the per-worker `ParallelSnapshot` has no offset-atomic store yet. The ivm-bench
  deployment sets no snapshot directory, so it is unaffected.

**Correctness.** `ParallelProgramRunnerTests` runs the same random multi-batch insert/delete stream
through a serial and a W=4 runner, each writing Delta outputs, over a program of inner joins, a
re-keying aggregate over a join, GROUP BY, DISTINCT, UNION ALL, a partitioned TOP-K, a rank in the
output and a window aggregate. After every batch the two views are equal and each Delta table read
back equals its engine's view, in incremental and truncate mode. Verified by mutation: dropping one
replica's shard from the gathered delta fails every incremental case; dropping one replica's integral
from the view fails every case; keeping only a batch's last tick fails every incremental case (serial
and parallel). `DbspNetEngineTests` covers the server: W=4 runs a shardable program in parallel; a
recursive view falls back to serial and names itself; a snapshot directory forces serial. All three
stay equal to a batch re-computation over three Delta batches.

**For a newly-shardable construct:** nothing in the runner changes. It needs only what every view
already gets from `TryCompileProgramParallel`: a view whose gathered delta and summed integral equal
the serial program's. Add it to `ParallelProgramRunnerTests.ProgramSql`, which checks exactly that
through the runner.
