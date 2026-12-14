# Input contract

The Phase 0 *input contract* item of [design-robustness.md](design-robustness.md) asks for every
default-on assumption about well-formed input, and a production default for each: *validate*,
*reject* (fail the tick with a clear error) or *quarantine* (route to an error output, Phase 3).
The inventory below was taken on 2026-12-02 (`main` @ `ef8f003`); the decisions (Curt, 2026-12-06)
and what was built follow it.

## The contract today

| row | assumption | default | how |
|---|---|---|---|
| A | no negative integrated row weight | **accepted**, as Feldera | no check; `DBSPNET_SIGNED_INPUTS=on` compiles the exact operators instead |
| B | an `append_only` table gets only inserts | **quarantine** | the delete is an `error_view` row (its metadata keeps `"weight": -1`); the push's other rows go in. `DBSPNET_INGEST_ERRORS=reject`: the push throws |
| C | no NULL in a NOT NULL column | **quarantine** | the row is an `error_view` row; `reject`: the push throws |
| D | VARCHAR is valid UTF-8 (Arrow) | **quarantine** | the row is an `error_view` row (`reject`: the push throws); `DBSPNET_INGEST_VALIDATE=off` passes bytes through |
| E | a scalar subquery returns at most one row | **reject** | the step throws |
| F | Arrow TIMESTAMP/TIME are in µs | **validate** | other units are rescaled; an overflow is rejected |
| G | Arrow DECIMAL matches the declared type | **reject** / **quarantine** | another scale is a batch error and throws; a value beyond the precision is a row error, an `error_view` row (`reject`: throws) |
| H | Arrow change weights are well-formed | **reject** / **quarantine** | a non-string `_change_type` or a non-Int64 `__weight` column is a batch error and throws; an unknown or NULL `_change_type`, or a NULL `__weight`, is a row error, an `error_view` row whose weight is `null` (`reject`: throws) |
| I | weights don't overflow | unchanged | `Z64` is `checked`; the step throws |
| J | rows arrive within LATENESS | as Feldera | dropped, counted (`/stats` `lateRows`), and an `error_view` row (`late_row: Late row`) |
| K | NaN equals NaN on the typed path | a bug | fixed in a separate PR |

Every rejection throws `InputContractException` (`DbspNet.Sql.Compiler`), naming the table, the
column and the row where it knows them. **An ingest rejection happens before anything reaches the
circuit**: the whole push (or Arrow batch) is checked first, so a rejected push changes no state
and the caller can carry on.

**Quarantine (the default since PR 3 of [design-data-errors.md](design-data-errors.md)).** A *row
error* (B, C, D, G's precision, H's values, and a cell of the wrong CLR type in an `object?[]` push)
no longer fails the push: its good rows are pushed and each bad row is one row of the built-in
`error_view` (Feldera's `table_or_view_name`, `message`, `metadata`) at +1, in the same tick. The
message is the error's code and text (`null_in_not_null: ... (column 'c')`); the metadata is JSON of
the row's columns, its change weight, the source and offset it came from (a runner's) and its row in
the version. A *batch error* (a column's Arrow type, a DECIMAL scale) still fails the whole push,
without poisoning a runner. `DBSPNET_INGEST_ERRORS=reject` restores the PR 2 behaviour: every
error fails its push. A checkpoint records the policy, and a restore under the other is refused. **E is different**: it can only be seen
once the subquery's result is known, so it throws from `Step`, and what a failed step leaves
behind is Phase 3's question (design-robustness gap 4: discard the process).

**Benchmarks and production.** Every check costs nothing measurable, so production and benchmarks
run the same defaults and no benchmark needs a setting. Rows B and C are a test per row or cell
that allocates nothing: the Nexmark B/ev gate is unchanged, byte for byte. Row D costs
0.6–17 ns/cell and was unmeasurable on ivm-bench; F, G and H are per batch, plus a compare per
DECIMAL cell. Row A is the one where the fast setting is the default: no complete check is
affordable (below), so production makes Feldera's assumption, and a host that really pushes
signed Z-sets sets `DBSPNET_SIGNED_INPUTS=on` and pays for exact operators. Both settings are in
[settings.md](settings.md).

**Where the checks live.**
- B, C: `InputContract` (`src/DbspNet.Sql/Compiler/InputContract.cs`), called by every input:
  `TableInput`, `ShardedTableInput` (including `PushColumns`/`PushColumnBlocks`) and
  `TypedTableInput`, so every Arrow and connector path too. The `append_only` flag travels on
  `CreateTablePlan`/`ScanPlan` to the input.
- D, G (precision): `ArrowColumns.CheckIngest`, on ingest only (`ArrowExtensions` decode). Restore
  reads bytes the engine wrote, so a snapshot taken under `INGEST_VALIDATE=off` still restores.
  The `object?[]` push path does not validate UTF-8: its `Utf8String` cells are the caller's.
  A LargeString column (64-bit offsets) is validated too, and always copied, whatever the
  `StringDecoding`. An Arrow column of a type the declared column can't hold (an Int64 array
  for a VARCHAR) is rejected naming the column, rather than failing with a bare cast error.
- E: `SingleRowGuard` (`src/DbspNet.Sql/Plan/SingleRowGuard.cs`), a plan rewrite of each
  uncorrelated scalar subquery to `sub ⋈ COUNT(*)` filtered by an assert, so both compile paths
  and the batch oracle enforce it. A subquery that is a global aggregate (the common shape) is
  provably one row and left alone. A correlated scalar subquery must already aggregate per
  correlation key (the resolver refuses one that doesn't), so it is single-row by construction.
  `COUNT(*)` is the net weight, so it relies on row A: two rows and a third at weight -1 count 1,
  and so does one row at weight 2 beside another at weight -1.
  Under `DBSPNET_SIGNED_INPUTS=on` the guard takes no count across rows. It counts
  `DISTINCT sub`, which keeps only rows of positive weight, and checks that each row's own weight
  (grouped by all its columns) is at most 1. So the subquery holds at most one row of weight 1.
  Rows of negative weight pass through the guard, as they pass through any join in signed mode:
  one row at +1 beside another at -1 emits both, and the -1 cancels once its insert arrives.
  Keeping only the positive rows would make the scalar subquery the one operator to drop them.
- F: `ArrowColumns.Extract`; G: `ArrowColumns.ShapeError` (scale) and `ArrowColumns.CheckIngest` (precision).
- H: `ArrowProjection` (Delta CDF) and `ArrowIpc` (`__weight`). The CDF projection does not know
  the policy: it records each malformed change type on its `VersionBatch.WeightErrors`, and the
  push throws the first (reject) or quarantines each row (quarantine).
- Quarantine: each check reports into a per-push collector (`RowFaults`,
  `src/DbspNet.Sql/Compiler/IngestQuarantine.cs`) instead of throwing; under reject there is none
  and the first error throws, as before. The push skips the rows it holds and its table's
  `IngestErrorSink` turns each into an `error_view` row. The sharded Arrow push at the size where
  it decodes on several threads records into the one collector (each row once), and leaves its bad
  rows as holes it compacts out before the exchange. A clean push takes an empty collector back
  from the sink, so the good path allocates nothing (the B/ev gate: +40 B per run, 0 B/ev).
- J: `LatenessOperator` emits the rows it drops on a second stream, which a program that reads
  `error_view` (and every single query, through its `Errors` port) turns into `late_row` rows.
- A: `SignedInputsMode` switches off outer-join input pruning (`PlanOptimizer.PruneJoinInputs`)
  and range ranks (`RangeRankMode`), overriding any per-thread test override of those, and
  replaces row E's count with the distinct and per-row checks. It compiles the presence
  aggregates **per value** (#25, decided 2026-12-10; `SignedPresenceAggregators.cs`): MIN, MAX,
  COUNT(DISTINCT) and APPROX_COUNT_DISTINCT count a value present while its summed weight is
  positive, and a NULLable SUM is NULL iff its non-NULL rows' summed weight is zero (Feldera's
  linear SUM). Their per-row forms, which the default build keeps, made a result depend on the
  columns below the aggregate. With per-value presence the optimizer narrows below them and
  prunes inner joins under them over any input (the default build, whose forms are per row,
  narrows MIN, MAX and COUNT(DISTINCT) only over a provably non-negative one). The typed linear
  aggregates (`LinearAggregateMode`) decide presence that way already but stay off: their DOUBLE
  state is dropped when the non-NULL count reaches zero, which loses the sum under negative
  weights. The rule that remains is for data errors: an inner join is not pruned when its residual or
  its parent's expressions may raise, and an aggregate's input is not narrowed when its keys or
  arguments may raise (`PlanOptimizer.MayRaise`), since rows of cancelling weight that differ in a
  dropped column would vanish together with the error the plan as written raises on them
  (design-robustness.md, Phase 1, finding 9). `append_only` narrowing needs no switch any more: B guarantees the
  declared lineage is non-negative.

Tests: `tests/DbspNet.Tests/Sql/InputContractTests.cs` runs B and C through eight ingest
surfaces (single-query, structural, typed, parallel structural rows and columns, parallel typed,
program, parallel program), and pins D–H and the `SIGNED_INPUTS` corners.
`tests/DbspNet.Tests/EndToEnd/RandomPrograms/SignedPresenceTests.cs` checks #25 on every path. A mutation of
each check (11) fails it.

## The inventory (2026-12-02)

What follows is the inventory as it was put to the decision; "today" in it means before the
change.

**How it was gathered.** The trail was the three `Corner_*` tests, the "Feldera does it" notes in
the design docs, docs/removed-settings.md, and a sweep of `src/` for unchecked input. Each "what a
violation does" was observed with a throwaway probe test, on the default
single-query compile (which picks the typed path when it can) and on the structural path
(the program path that the server and ivm-bench run). Feldera evidence is from `../feldera` @
`78afc9077`.

**Cost.** "B/ev" is the Nexmark gate (`bevgate check`, docs/benchmarks-bev-gate.md), measured
with a prototype of the check in `TableInput.Push`, which is the gate's ingest path. B/ev counts
allocation, not time, so a check that allocates nothing reads 0 whatever its CPU cost. The Arrow
paths are not on the gate.

### A. No negative integrated row weight ("a row is only deleted if it was inserted")

| | |
|---|---|
| Assumed by | Linear COUNT(DISTINCT) (state-representation §4G, `Corner_CountDistinctUnderNegativeRowWeights_*`); linear SUM over a NULLable argument (§4G.1, `Corner_SumNullableUnderNegativeRowWeights_*`); outer-join input pruning (§9.6, `Corner_OuterJoinUnderNegativeRowWeights_*`); MIN/MAX/DISTINCT input narrowing on `append_only` lineage (row-representation §18.6); global range rank at W>1 sums signed weights (`RangeRankOp.cs:143–240`, bounded-memory §5.50). |
| Feldera | **Same.** Its linear nullable SUM is NULL iff the summed non-NULL count is 0 (`AggregateCompiler.processSum`). COUNT(DISTINCT) is expanded by Calcite (`AGGREGATE_EXPAND_DISTINCT_AGGREGATES`) into a distinct of summed weights. `RemoveUnusedFields` trims outer-join inputs (§9.6). A delete is pushed as weight −1 with no presence check (`ArrowZSetStream::delete`, `adapters/src/static_compile/deinput.rs`). Feldera avoids the case only for tables with a PRIMARY KEY (upsert). |
| Violation today | **Wrong output, silent**, and the two compile paths disagree: `{+1 (v=4), −1 (v=2), +1 (v=NULL)}` → SUM is NULL on the typed path and 2 on the structural path. |
| Cost to validate | Complete detection needs each input table's integral. A prototype (a live-row map per table) costs **+75 to +80 B/ev on every query** (q0 390 → 466) and **keeps the whole input resident**, including for stateless queries (q0, q22). There is no cheap complete check: the corner cases sum to 0 at the operator, so they can't be seen there. |
| Opt-out | Thread-static hooks only (`LinearAggregateMode`, `JoinColumnPruningMode`, `NonLinearNarrowingMode`). `DBSPNET_LINEAR_AGG=off` was the one environment switch, and it was removed in the settings audit (#16). |

### B. A table declared `append_only` receives only inserts

| | |
|---|---|
| Assumed by | `PlanWeightPositivity.IsNonNegative` → `NarrowAggregateInput` (MIN, MAX, COUNT(DISTINCT), APPROX_COUNT_DISTINCT). Nothing else reads it. |
| Feldera | Same declaration, not policed (no check in the adapters). Feldera does more with it: it keeps only the running MIN/MAX, which a real delete would break. |
| Violation today | **Harmless for a well-formed delete**: narrowing needs non-negativity, not insert-only, so deleting a live row gives the right answer (probe). It is wrong only when the delete is also malformed, which is row A. |
| Cost to check | One sign test per pushed row: **0 B/ev**. |

### C. No NULL in a NOT NULL column

| | |
|---|---|
| Assumed by | `ISchemaMapper` Bind ignores nullability ("the source is trusted"); `TableInput.Push`/`BoundaryEncoder`/`ArrowColumns` don't check. Relied on by: the NULL-key filter skipped for NOT NULL join keys (`PlanToCircuit.cs:3769`); typed rows unbox NOT NULL value fields (`TypedRowEmitter.cs:305–355`); typed COUNT(col) → COUNT(*) (`TypedPlanCompiler.cs:2145`); the LATENESS column (`MonotoneKey.cs:20`). |
| Feldera | **Rejects.** A NULL fails deserialization into the non-`Option` field, and the whole Arrow batch becomes a `ParseError` (`delta_table/input.rs` `parse_record_batch`), counted in `num_parse_errors`. The pipeline carries on. |
| Violation today | Default compile: **`NullReferenceException`** in Push/Step. Structural (server) path: **wrong output, silent**. NULL join keys match each other, a NULL becomes a group, `v IS NULL` is true for a NOT NULL column, and `UPPER(s)` returns NULL. With LATENESS: `InvalidOperationException` mid-tick. |
| Cost to check | One null test per NOT NULL cell at ingest: **0 B/ev**. |

### D. VARCHAR bytes are valid UTF-8 (Arrow ingest)

| | |
|---|---|
| Assumed by | `ArrowColumns` Copy/Arena/Alias decode; `DBSPNET_INGEST_VALIDATE` (default off), connectors G5. |
| Feldera | **Rejects** (Rust `str`; the batch is a parse error). |
| Violation today | GIGO, and measured not to corrupt state (`InvalidUtf8Tests`, after `f354a4a`). LIKE and REGEXP see U+FFFD. |
| Cost | 0.6–17 ns/cell in a microbenchmark; unmeasurable on ivm-bench W=12 (connectors G5). Not on the B/ev path. |

### E. An uncorrelated scalar subquery returns at most one row

| | |
|---|---|
| Where | `LogicalPlan.cs:339` ("undefined, v1 does not validate"); lowered as a unit-key LEFT JOIN (`PlanToCircuit.cs:5323`). |
| Feldera | **Rejects**: `SINGLE_VALUE` panics with "More than one value in subquery" (`AggregateCompiler.processSingle`). |
| Violation today | **Wrong output, silent**: each outer row repeats once per subquery row. |
| Cost | A count over the subquery's result per tick. Not per input row. |

### F. Arrow TIMESTAMP/TIME columns are in microseconds

| | |
|---|---|
| Where | Bind accepts any unit (`ArrowSchemaBridge.cs:85–104`), but `ExtractTimestamp`/`ExtractTime` (`ArrowColumns.cs:371–385`) never rescale. |
| Feldera | Converts by format (`sqllib/src/timestamp.rs` deserializers). I didn't trace its Arrow-unit path to a line. |
| Violation today | **Wrong output, silent**: ns/ms/s sources are read off by 10³ or more. Formatting such a value can later throw. |
| Cost | A per-batch unit check; a multiply per cell only for non-µs columns. |

### G. Arrow DECIMAL scale/precision match the declared type (direct `PushArrow`)

| | |
|---|---|
| Where | Connectors check precision and scale at Bind; direct `PushArrow`/`DecodeArrowDeltas` check arity only (`ArrowColumns.cs:131, 426–452`). |
| Violation today | Scale mismatch: **wrong output, silent** (the mantissa is reinterpreted ×10^Δ). An over-precision value passes through to output. |
| Cost | A per-batch type check; a precision check per cell is a compare. |

### H. Change weights from Arrow are well-formed

| | |
|---|---|
| Where | `_change_type` (`EngineeredWood/ArrowProjection.cs:30–42`): any unknown or null value becomes +1, and a non-`StringArray` column (LargeString, dictionary) makes **every row +1, so deletes become inserts**. `__weight` nulls in IPC (`ArrowIpc.cs:157`) read the backing slot, usually 0, which silently drops the row. |
| Feldera | Not applicable: it reads Delta Add/Remove actions, not a CDF column. |
| Violation today | **Silent corruption.** |
| Cost | A per-batch type check plus one compare per row. |

### I. Weights don't overflow

`Z64` arithmetic is `checked`, so an overflow throws `OverflowException` and fails the tick (probe).
Some raw `long` accumulators are unchecked (`CountAggregator`, `IntegrateOp`, `RangeRankOp`).
Overflow needs ~2^63 rows or absurd pushed weights.

### J. Rows arrive no later than LATENESS

`LatenessOperator` drops a late row and counts it (`DroppedCount`); a late *retraction* is dropped
too, so its row stays downstream forever. **Feldera does exactly this**, and documents it ("Inputs
that violate lateness are discarded … old records can never be updated or deleted"). Since PR 3 of
design-data-errors.md each dropped row is also an `error_view` row, as Feldera's controlled filter
makes it (message `Late row`, the row's columns in the metadata, at +1).

### K. NaN equals NaN (typed path) — a bug, not a contract

The typed and emitted row codecs compare doubles with `bne.un`, so NaN ≠ NaN
(`TypedRowEmitter.cs:452`, `EmittedEqualityCodec.cs:283`; the comment claiming parity is wrong).
Probe: on the default compile, `SELECT DISTINCT` and `GROUP BY x` never retract a NaN row. The
structural path cancels it. Feldera's `F64` treats NaN as equal to itself.

### Not assumptions (recorded so they aren't re-found)

- `PRIMARY KEY` is parsed and ignored: no upsert, no uniqueness. A feature gap (Feldera upserts),
  not a fast path.
- The structural MIN/MAX hybrid's "remove missed → rebuild" is defensive and handles malformed input.
- TOP-K variants skip `weight ≤ 0` consistently.
- Recursive CTEs (DRED) under a negative edge integral: not verified.

## Removed settings that encoded an assumption

Of the 55 settings removed in #16, one encoded an input assumption: **`DBSPNET_LINEAR_AGG=off`**,
the only production-reachable opt-out of row A's §4G/§4G.1 corners. Its hook
(`LinearAggregateMode.Enabled`) remains, and `DBSPNET_SIGNED_INPUTS=on` now covers it and the
other row-A operators. `DBSPNET_INGEST_STRINGS=transcode` changed how invalid
UTF-8 appeared (U+FFFD), not whether it was accepted. No other removed setting touched input.
