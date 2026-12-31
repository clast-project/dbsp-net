# Data-error policy — survey and design

Phase 3 of [design-robustness.md](design-robustness.md), "Per-error data policy". For each data
error: a SQL error, a NULL (only where SQL or Feldera says so), or a row in an error output that
carries the offending row and the reason. Status: **decided 2026-12-13** (Curt: quarantine for Q1, the rest as written); survey taken
2026-12-13 (`main` @ `1a33c08`; Feldera `origin/main` @ `44cbd0dd6`). PRs 1 (expressions), 2 (ingest) and
3 (`error_view`, quarantine by default) **built**, and #49 (order-independent weight and count
arithmetic) **built** ("Built", below).

## How the survey was done

- **Today** was observed, not read: throwaway probes ran ~100 expression cases on seven engines
  (batch oracle, structural and typed single query, serial and W=2 program, parallel structural
  and typed) under both `SqlDialect`s, and every ingest class at each ingest site.
- **Feldera** is read from `../feldera` at `origin/main` (Dec 2026); where the August checkout we
  benchmark against differs, it says so.

## Facts that shape the design

1. **Our server has no record ingest.** Data enters only through the Delta tables named at
   `/deploy`. There is no JSON, CSV or HTTP `/ingress` site, so "malformed JSON at ingest" has no
   site today. In expressions, `JSON_EXTRACT_STRING` is the one JSON function; there is no
   JSON/VARIANT type.
2. **Every expression error fails the step and poisons the circuit**, on every engine, identically
   across the structural and typed paths. Operator position does not change the exception. Join
   residuals are the exception that proves the rule: `DeferredResidualErrors` holds an error on a
   pair that exists only between the two incremental terms, and throws only if the pair's net
   weight is non-zero.
3. **Feldera fails the pipeline on every expression error.** It has no tolerant mode. The escapes
   are per call: `SAFE_CAST`/`TRY_CAST`, `DIV_NULL`, `TRY_PARSE_JSON`, and `MAKE_DATE` returning
   NULL.
4. **Feldera drops bad input and carries on.** JSON, CSV and Avro drop the record. Arrow, Parquet
   and Delta drop the whole RecordBatch, good rows included. Either way it counts the error in
   `num_parse_errors`, keeps the last 100, logs at a rate limit, and answers `/ingress` with 400
   after pushing the good records. It has no error-tolerance setting and no dead-letter output.
5. **Feldera's `ERROR_VIEW` exists, for late rows only.** It is `(table_or_view_name VARCHAR NOT
   NULL, message VARCHAR NOT NULL, metadata VARCHAR NOT NULL)`, an ordinary view fed by the
   LATENESS filters (message `"Late row"`, metadata the row), so checkpoints and sinks treat it like
   any view. Since 2026-11 it also takes rejected primary-key events on a key with LATENESS.
6. **An ingest rejection poisons our `ProgramRunner` permanently.** `touched` is set before the
   first `PushArrow` (`ProgramRunner.cs:704-711`), so an `InputContractException`, which changed no
   state, poisons. `RecoverAsync` replays the same Delta version and poisons again. A bad version
   is a poison pill with no way past it.
7. **The recognized-data-error rule** (`ProgramOracle.AgreedError`) accepts `ArithmeticException`,
   `FormatException` and `InputContractException`, with one type and message on every engine.
   The random-program generator never reaches the cases below that throw anything else.

## The table

Legend: **err** = the step fails with a recognized data error (SQL error, fail-stop); **reject** =
`InputContractException` before anything reaches the circuit; **⚠ crash** = a non-recognized
exception; **⚠ silent** = a wrong value with no error. "Ingest" means Delta/Parquet via the runner
and direct `PushArrow`/IPC unless the `object?[]` push is named.

### Inside expressions (structural = typed wherever typed compiles)

| Error | Today | Feldera | Proposed |
|---|---|---|---|
| INT/BIGINT `+ - *`, unary `-`, `MIN/-1` | err (`OverflowException`) | panic (fail) | keep |
| `ABS(INT_MIN)` | err | panic | keep |
| `SUM(BIGINT)` | err, **order-dependent**: `{MAX, MAX, −MAX}` in one tick overflows, though the sum is `MAX`; across ticks it doesn't | accumulates in i128, then checks the final cast | Int128 accumulator, check the result: overflow iff the true sum overflows |
| `CAST` to INT/BIGINT out of range, NaN/Inf→INT | err | error (fail) | keep |
| `CAST(x AS SMALLINT/TINYINT)` | **⚠ silent**: both are parsed as INTEGER, 100000 passes | error | range-check the CAST (storage stays INTEGER; true 8/16-bit arithmetic stays a type-system gap in docs/skipped.md) |
| DECIMAL arithmetic / CAST over precision | err | panic | keep |
| `SUM(DECIMAL(38,s))` past 38 digits | **⚠ silent**: 39 digits returned in a DECIMAL(38,0) column (only the Int128 range is checked) | accumulator panics, final cast checked | check the declared precision at the result |
| `CAST(VARCHAR AS DECIMAL)` too large | err, but a `FormatException` "Cannot parse" | error | `OverflowException` naming the type |
| int, DECIMAL `/ %` by 0 | err (`DivideByZeroException`) | panic | keep; add Feldera's `DIV_NULL(a,b)` (NULL on a zero divisor or overflow) |
| DOUBLE `/ %` by 0 | ±Inf / NaN | same (IEEE) | keep |
| `CAST(VARCHAR AS INT)` malformed | err; `'12.5'`→13 and `'1e3'`→1000 (DuckDB-style) | error on both | Feldera dialect: error; Default dialect keeps DuckDB's (the existing `SqlDialect` split) |
| `CAST(VARCHAR AS DOUBLE/DATE/TIMESTAMP/TIME)` malformed | err (`FormatException`) | error | keep |
| `CAST(VARCHAR AS DOUBLE/REAL)` with a group separator (`'1,5'`, `'1,000.5'`) (added 2026-12-22) | **⚠ silent**: 15 and 1000.5 (.NET's `AllowThousands`, the default of `double.Parse`) | error | **built**: a `FormatException`, as other malformed text; `TRY_CAST` gives NULL (`FloatTextCastTests`) |
| `CAST(VARCHAR AS BOOLEAN)` | `InvalidOperationException` at **compile** | supported, error on bad text | out of scope (a missing cast, not a data error): a clean compile error |
| `TRY_CAST` | NULL on failure; operand errors still raise | `SAFE_CAST`/`TRY_CAST` the same | add `SAFE_CAST` as an alias |
| Invalid UTF-8 | no expression can produce it | none can (VARBINARY→VARCHAR is hex) | nothing to do |
| DATE/TIMESTAMP ± INTERVAL past 9999 / before 0001 | **⚠ crash** (`ArgumentOutOfRangeException`); not deferred in a join residual, so the incremental engines fail where the batch oracle doesn't | error ("Cannot add interval … to date"), range 0001–9999 | `OverflowException` "DATE/TIMESTAMP out of range"; `DeferredResidualErrors` covers it |
| `DATEADD` with a large count | **⚠ silent**: unchecked `k * MicrosPerX` wraps (`TemporalScalarFunctions.cs:641-645`) | error | checked; out of range → err |
| TIMESTAMP outside 0001–9999 (e.g. `CAST(BIGINT AS TIMESTAMP)`) | **⚠ silent**: stored raw; `Timestamp.ToDateTime` (`µs*10`, unchecked) wraps it to 1969; Default dialect unchecked, NaN → the epoch; Feldera dialect accepts year ~33658 | error | every TIMESTAMP/DATE construction range-checks 0001-01-01..9999-12-31 → err |
| `MAKE_DATE`-style construction | no such function | NULL on bad fields | n/a |
| `JSON_EXTRACT_STRING` on malformed JSON | **⚠ crash** (`JsonReaderException`) | `PARSE_JSON` errors, `TRY_PARSE_JSON` NULL | `FormatException`; JSON type/`PARSE_JSON` stay out of scope |
| `REGEXP_*` with a bad pattern from a column | **⚠ crash** (`RegexParseException`) | error | `FormatException` naming the pattern |
| An `AND` guard: `WHERE z<>0 AND i/z>0` | err (no short-circuit guarantee) | Calcite: same, no guarantee | keep (SQL leaves the order undefined); document `CASE`/`DIV_NULL` as the guards |
| `COUNT(x)` of a NOT NULL `x` that may raise (`COUNT(i / z)`, `COUNT(1 / 0)`) (added 2026-12-21) | **⚠** the typed query paths (`PlanToCircuit.Compile`'s default, linear and trace-backed) counted the row without evaluating `x`, as `COUNT(*)`, so no error; the structural path and programs raised | not checked | **built**: every path evaluates an `x` that may raise (`PlanOptimizer.MayRaise`: anything but a column, a literal, or a comparison, `AND`, `OR`, `NOT`, `IS NULL` or safe cast of them, none of which raises by itself); a column or a literal is still counted without reading it (`CountArgumentErrorTests`). How far an `AND` or `OR` within `x` is evaluated stays undefined, as in the `AND` guard row: `COUNT(z <> 0 AND i / z > 0)` (and its `OR` form) counts the row on the typed paths, which short-circuit, and raises on the others |
| `x IS [NOT] NULL` of a NOT NULL `x` that may raise (`(i / z) IS NULL` in a projection, a filter or an aggregate's argument: `COUNT((i / z) IS NULL)`) (added 2026-12-22) | **⚠** the typed paths, serial and parallel, folded it to its constant without evaluating `x`, so no error; the structural paths and programs raised | not checked | **built**: the typed paths evaluate an `x` that may raise (`PlanOptimizer.MayRaise`) before giving the constant; a column or a literal is still not read (`CountArgumentErrorTests`) |
| `ROUND(x, n)` of a DOUBLE or REAL with `n` outside 0–15, of a DECIMAL with `n` 39 or more below its scale, or with a BIGINT `n` past INTEGER (added 2026-12-22) | **⚠ crash** (`ArgumentOutOfRangeException` from `Math.Round`, `IndexOutOfRangeException`); a BIGINT `n` was narrowed unchecked, so `ROUND(x, 4294967298)` was `ROUND(x, 2)` | a value for any `n`; a BIGINT `n` is cast to INTEGER, which fails past it | **built**: a value for any INTEGER `n` (`SqlBuiltinRuntime.Round`, `DecimalRuntime.Round`); a BIGINT `n` past INTEGER is an `OverflowException` (`RoundDigitsTests`) |

### At ingest

| Error | Today | Feldera | Proposed (see Q1 for the routing) |
|---|---|---|---|
| Arrow integer of the wrong width (Int64 into INT) | **⚠ crash**: bare `NotSupportedException`; `AggregateException` on the sharded path at ≥16,384 rows | the batch is a parse error | reject: a column-level type mismatch is schema drift (the next item), so the whole batch, with a clean message |
| Arrow DECIMAL beyond precision / wrong scale | reject | batch parse error | row error (precision); scale stays batch-level |
| DECIMAL of the wrong Arrow type (Int32, Decimal256), FixedSizeBinary(≠12) for TIMESTAMP | **⚠ crash**: `NotSupportedException` | batch parse error | reject (batch, clean message) |
| Invalid UTF-8 | reject | batch parse error (record parse error for JSON/CSV/Avro) | row error |
| NULL in NOT NULL; delete on `append_only`; malformed change weight | reject | NULL: batch parse error | row error |
| DATE/TIMESTAMP outside 0001–9999, TIME outside a day | **⚠ silent** at ingest; later a crash in the step (`ArgumentOutOfRangeException`), or at Arrow output (where it isn't poisoned, so every retry fails the same way), or a wrap to 1969 past ±9.2e17 µs | parse error (range checks added Oct 2026) | row error |
| Arrow TIMESTAMP with a time zone | zone ignored (the UTC instant is taken) | untraced | keep the UTC instant, document it; revisit with schema drift |
| `ReadArrowStream`: batch k rejected | batches 0..k−1 already pushed (a partial stream) | per batch | check the whole stream before pushing, as a push is checked |
| `object?[]` push: wrong CLR type (`long` in INT, string in DATE, CLR `decimal`) | **⚠ crash** in the step (`InvalidCastException`, `InvalidOperationException`), poisons | n/a (typed serde) | reject at push (a type test per cell; 0 B/ev) |
| `object?[]` push: DECIMAL text `"1.234"` into DECIMAL(4,2) | **⚠ silent** round to 1.23 | string→DECIMAL rounds half-even | keep (Feldera rounds too); document it |
| `object?[]` push: `Decimal128` beyond precision, invalid UTF-8 `Utf8String` | accepted, then an err in the step or bad bytes in the output | n/a | reject (the same checks as Arrow) |
| Integer overflow / division by zero | n/a at ingest (no expressions; an out-of-range value is the wrong-width row above) | n/a | n/a |
| Malformed JSON | no JSON ingest | per record; a syntax error drops the rest of the chunk | n/a until a record format exists; whoever adds one routes per record, as here |
| Row past LATENESS | dropped and counted (`DroppedCount`, not on `/stats`) | dropped, counted, **and a row in `ERROR_VIEW`** | the same as Feldera |

## The design

### Expressions: fail-stop, as Feldera

Every expression error stays a SQL error that fails the step. The work is to make every class
**clean** (one recognized type: `OverflowException`, `DivideByZeroException` or
`FormatException`, with one message, on every engine and in the batch oracle) and to remove the
four silent wrongs. `DeferredResidualErrors.IsDataError` stays `ArithmeticException or
FormatException`, so the new date and JSON errors are deferred in join residuals for free. The
per-call escapes are `TRY_CAST`, `SAFE_CAST` (added) and `DIV_NULL` (added). An expression error
is deterministic, so `RecoverAsync` fails on it again. As in Feldera, the way out is a new program
(deploy one with `TRY_CAST`), not a skip.

Expression errors do **not** go to the error output. An error inside a view is a function of the
whole input, so routing it would need the circuit to retract the error row when the offending row
leaves. That is a different feature (Feldera doesn't have it either); see "Left out".

### Ingest: row errors, then a policy

Every ingest check is split into two kinds:

- a **batch error**, where the batch's shape is wrong (a column's Arrow type, a DECIMAL scale);
  that is schema drift and always fails the batch;
- a **row error**, where a value is wrong (UTF-8, NULL in NOT NULL, an `append_only` delete, a
  malformed weight, DECIMAL precision, a date out of range).

The whole batch is checked before anything is pushed, as today. What happens to the rows with
row errors is the policy (Q1).

**Fix the poison regardless of policy.** A rejection found before the batch's first push changed
no state, so it must not poison. The runner fails the drain with the `InputContractException`;
its cursor stays on that version.

### The error output: `error_view`, Feldera's schema

- **Where.** A built-in table `error_view` in every program, with Feldera's three columns:
  `table_or_view_name`, `message` and `metadata`.
  - `message` is a stable code plus the text, such as `invalid_utf8: column s, byte 3`.
  - `metadata` is JSON: the row's columns, the change weight, and the source name and offset (the
    Delta version).
  It is a table in the circuit, not a side channel. That gives three things:
  - checkpoints carry it;
  - a view can be defined over it;
  - an output declared on it (`ProgramSpec.Outputs`) is written like any view, Changelog Delta
    sinks included.
  As in Feldera, views over `error_view` don't feed it.
- **Who writes it.**
  - The runner pushes ingest row errors into it, in the same tick as the batch's good rows.
  - `LatenessOperator` pushes late rows into it.
- **Weights.** Every error row is inserted at +1 and never retracted. It is a log of events, not a
  view over the current input. A rejected delete is logged as a +1 row whose metadata says
  `"weight": -1`. Otherwise a rejected delete would cancel its rejected insert, and both errors
  would vanish.
- **Fail-stop.** Quarantine runs before the push, so it never poisons. A step that fails later
  poisons as today, and the batch's error rows go with it: `RecoverAsync` replays the version and
  logs them again, exactly once in the recovered state.
- **Checkpoints and replay.** Quarantine is a pure function of the batch's bytes, the declared
  schema and the policy. Journal replay pushes the same bytes, so it logs the same rows at the
  same tick. The policy is recorded in the snapshot, and a restore under a different policy is
  refused, as a changed program is. Otherwise replay would diverge from the journal.
- **Exactly-once.** It needs nothing new. `error_view` is a view, so a Changelog Delta sink on it
  gets `txn`-deduplicated batches, journal-first, like any other output.
- **Counters.**
  - `/stats` gains `ingestErrors` per table (row errors, plus rejected batches) and `lateRows`,
    which counts even when no output is declared on `error_view`.
  - The last error message is kept per table.
  - Logs are rate-limited, as in Feldera.
- **Cost.** Nothing on the good path. The checks already run, and an empty `error_view` is an
  empty delta per tick. The Nexmark B/ev gate checks that.

### The gate ("done when")

A new property test, run in PR CI on a fixed seed and nightly on a fresh one:
- **Inputs.** It extends the random-program generator with **boundary values**: INT/BIGINT
  min/max, 0 divisors, 9999-12-31 and 0001-01-01, NaN/±Inf, DECIMAL(38) maxima, malformed text,
  `DATEADD` counts near the limit, and bad JSON and regex patterns. It also adds an **ingest
  family**: Arrow batches and `object?[]` pushes carrying each row error and batch error.
- **Assertion.** Every outcome is one of: a value equal to the batch oracle's; a recognized data
  error agreed by every engine (the existing `AgreedError` rule, so a crash fails; see "Built" for
  the two ways the edge families relax it);
  `NULL` from `TRY_CAST`/`SAFE_CAST`/`DIV_NULL`; or the expected `error_view` row with the good
  rows ingested.
- **Silent wrongs.** The batch oracle range-checks every DATE/TIMESTAMP and DECIMAL it produces,
  through an independent `checked` reference, so a wrapped or over-precision value fails the test
  even when every engine agrees.
- **Mutants.** `tests/mutants/dataerrors.toml` holds one mutant per check (each range check, the
  Int128 SUM, the poison fix, the quarantine split and the error row's content).

### PRs

1. **Expressions clean.** Temporal range checks (construction, `±INTERVAL`, `DATEADD`, numeric→
   TIMESTAMP in both dialects), the SMALLINT/TINYINT cast check, the Int128 `SUM(BIGINT)`, the
   DECIMAL SUM precision, `FormatException` for JSON and regex, the Feldera-dialect integer-text
   cast, `SAFE_CAST` and `DIV_NULL`. The boundary-value generator and the expression half of the
   gate.
2. **Ingest clean.** Clean rejections for wrong Arrow types, range checks at ingest, the
   `object?[]` type and value checks, atomic `ReadArrowStream`, and no poison on a pre-push
   rejection. The ingest family of the gate.
3. **`error_view`.** The built-in table, the quarantine policy (Q1), LATENESS rows, `/stats`
   counters, the policy in the snapshot, and docs (input-contract.md rows B–D, G, H and J;
   settings.md; design-robustness.md).

## Built

**PR 1, expressions.** Everything listed under PR 1 above, on both compilers and in the batch
oracle, and the gate `RandomProgramTests.DataErrors_EndInAValueOrOneCleanError`: six edge families
(`edge-text`, `edge-time`, `edge-decimal`, each in both dialects; `TypeFamily.Edge`), well-formed and
signed, in PR CI on the fixed seed and nightly at 4,000 programs each. Direct tests per class:
`DataErrorTests` (every engine and the oracle, both dialects). Mutants: `tests/mutants/dataerrors.toml`.

The gate found five more problems, all fixed here:

- **Typed `TRY_CAST` / `DIV_NULL` under `IS NULL`** failed to compile: a LINQ try node beneath a
  member access on a `Nullable<T>` is refused (`NotSupportedException`). The conversion is now
  compiled as its own delegate and called through a C# try/catch (`TryCastApply`, `DivNullApply`).
- **`ROUND`, `FLOOR`, `CEIL` on DECIMAL** could carry into a digit past the precision
  (`ROUND(99…9, -1)` was -10^38): `DecimalRuntime.CheckPrecision` raises instead.
- **The linear aggregate** (the default typed `GROUP BY` of COUNT/SUM/AVG) had its own BIGINT and
  DECIMAL SUM: both now follow the trace-backed rule (exact until the group's result, which must fit).
- **AVG of an integer, typed DOUBLE** (default dialect) kept a double running total: `+MAX`, then
  `+7, −MAX` gave 0. It is exact now (Int128) on every path. The linear cell's persisted form
  changed, so the snapshot manifest went to version 8 and refuses version 7 (docs/persistence.md);
  checkpoint corpus generation `m8-p4-r6-b3-j2-w3`. Not a data error, but a silent wrong value the
  gate's extreme values exposed.
- **A group whose weights cancel** (signed inputs only): the incremental aggregate folds it and so
  raises a SUM that doesn't fit; the batch oracle skipped it. The oracle now computes it too, as it
  already raised such a group's argument errors.

Two relaxations of the gate's error rule, both confined to the edge families:

- **Mixed errors** (`TypeFamily.MixedErrors`). A tick with two bad rows may fail with either row's
  error, and which one an engine, or a parallel worker, meets first is not defined. Every engine
  must still fail at the same tick, with only recognized data errors.
- **Evaluation order.** When the engines all raise and the batch oracle doesn't (or the reverse),
  the oracle re-evaluates the view's *optimized* plan, which the engines run, and that decides. A
  filter pushed below a join meets rows the join would have dropped, and SQL leaves that order to
  the implementation. So does a projection that stays one of its own because what reads it would
  compute a huge expression again and again (`ExpressionRewriter.IsBetterApart`): it computes its
  columns also for a row that the filter above it drops, or that a `CASE` above it skips. Counted in the test output ("ticks whose error the optimizer's evaluation
  order decided").

**PR 2, ingest.** Everything listed under PR 2 above, on every ingest path: `object?[]` pushes
(serial, sharded, typed, parallel typed), Arrow `PushArrow` (serial, sharded, typed),
`DecodeArrowDeltas`, `ReadArrowStream` and its batches, and the Delta/Parquet runners. Each
rejection is an `InputContractException` with a `Code` (`IngestErrorCode`, snake_case in
`IngestErrors.Name`) and a `Kind`: batch (`arrow_type`, `decimal_scale`, `missing_column`,
`column_count`, `weight_column_type`) or row (`invalid_utf8`, `null_in_not_null`, `append_only_delete`,
`malformed_weight`, `decimal_precision`, `malformed_decimal`, `date_out_of_range`,
`timestamp_out_of_range`, `time_out_of_range`, `wrong_type`). Every throw goes through
`IngestErrors.Batch` or `IngestErrors.Row`, and a row error names its row, so PR 3 only has to route
the row errors. Until then a row error still rejects its batch.

- **Batch errors first.** A batch's shape (`ArrowColumns.ShapeError`) is checked over every column
  before any row is decoded, and before any weight value: an IPC `__weight` and a Delta CDF
  `_change_type` are read only after the data columns' shapes (and, for CDF, their presence) pass.
  A batch error therefore wins over a row error in an earlier column or a weight, and
  the sharded parallel decode never meets an unsupported array: the `AggregateException` at ≥16,384
  rows is gone. INTEGER takes Int8/16/32; DECIMAL takes Decimal32/64/128 of the declared scale;
  TIMESTAMP takes a TimestampArray or a plain FixedSizeBinary(12) (INT96).
- **Range checks** use Feldera's messages ("date value '…' out of range", and the same for
  timestamp and time; `crates/sqllib/src/timestamp.rs` at `44cbd0dd6`). A TIMESTAMP in seconds or
  milliseconds that overflows µs saturates and is rejected rather than wrapping. An INT96 Julian day
  past the range is checked arithmetic: unchecked, 2,140,413,308 wrapped to an instant in 9999.
- **`object?[]` cells.** A cell must hold its column's exact storage type (`int` for INT, `long` for
  BIGINT, `Utf8String` or `string` for VARCHAR, `Decimal128` or `string` for DECIMAL, `Date32`,
  `Timestamp`, `Time64`). That includes an `int` in a BIGINT column, which was stored as a boxed
  `int` and compared unequal to the `long` rows. Then the same value checks as Arrow. A `string`
  holding a lone surrogate is `invalid_utf8`: UTF-8 encoding would have replaced it silently. DECIMAL
  text that doesn't parse is `decimal_precision` if it is a plain number, else `malformed_decimal`.
  The per-cell work is one type compare and, for the five checked types, a range or validity test:
  no allocation.
- **Arrow rows are checked once.** The Arrow decoder runs the whole contract, then pushes through
  `PushDecoded` (arity only), so UTF-8 is not validated twice.
- **`ReadArrowStream`** decodes, checks and encodes every batch, then pushes them all; a row error
  names its row's position in the stream. Each batch is encoded as it is read, so the peak heap is
  main's (pushing batch by batch), not the whole stream as boxed rows (measured: 2.1M rows, 628 MiB
  vs main's 630 and 697 boxed).
- **No poison on a pre-push rejection.** `ProgramRunner` and `PipelineRunner` catch an
  `InputContractException` raised before the step, drop the table's queued input (`InputHandle.Discard`:
  the version's earlier batches were queued, not committed) and fail the drain. The cursor stays on
  the version, `RecoverAsync` doesn't poison, and the next drain meets the same rejection until the
  version is fixed (Curt, 2026-12-14: discard rather than poison). A `WalRecorder` on the same
  query drops the discarded pushes from its tick buffer too (`TableInput.OnDiscarded`), so a replay
  never ingests them.
- **Recorded deviations.** A Delta/Parquet source batch without a declared column was an
  `InvalidOperationException`; it is now `missing_column`, a batch error. An Arrow batch whose
  column count is not the table's was an `ArgumentException`, which poisoned a runner; it is now
  `column_count`, a batch error. The expression range
  checks from PR 1 stay as defence in depth: a row pushed through `PushDecoded` bypasses ingest, and
  two tests (`FusedConcatWsTests`, `FusedMd5ConcatTests`) use that to keep reaching them.

The gate: `RandomProgramTests.IngestErrors_AreRejectedCleanly_ByEveryEngine` over `TypeFamily.Ingest`
(the six plain families plus `ingest-time`, a TIME column), well-formed and signed, in PR CI on the
fixed seed and nightly at 4,000 programs each. Each push goes as an Arrow batch or `object?[]` rows;
one in four carries a planted error (`IngestFault`). Every engine, on both compile paths, must reject
it with its code, and the rest must equal the batch oracle. `IngestErrors_ThePrSeedPlantsEveryCode`
fails if the generator stops planting one. Direct tests: `IngestCleanTests` (every Arrow path at 3
and 20,000 rows; every `object?[]` target) and `IngestRejectionRunnerTests` (serial and W=3
runners, journal on and off, and the pipeline runner). Mutants: the `ingest-*` entries in
`tests/mutants/dataerrors.toml`, one per check.

**PR 3, `error_view`.** Everything listed under PR 3 above. Decisions taken while building it
(Curt, 2026-12-14) are marked *decided*.

- **The table.** `error_view` (`ErrorView`, `src/DbspNet.Sql/Compiler/IngestQuarantine.cs`) has
  Feldera's three columns, `table_or_view_name`, `message` and `metadata`, all `VARCHAR NOT NULL`.
  Every program resolves it, as an `append_only` table, and the name is reserved in any case. A
  program builds it only when something reads it (an output on it, or a view over it), as an input
  of its own: a program that doesn't read it compiles exactly as before, so its plan fingerprint,
  and every checkpoint written before PR 3, is unchanged. Being an input, it is state like any
  table: a snapshot carries it, a view over it reads it (and doesn't feed it), and an output on it
  is written like any view, a Changelog Delta sink included. A `WalRecorder` records it with the
  source tables. *Decided*: a single query (`CompiledQuery`, typed, parallel and parallel typed)
  has no catalog to name it in, so it exposes the tick's rows as `Errors`, through an input and an
  output port of its own (ports, not operators: its fingerprint is unchanged too). Those rows are
  a tick's change, like `Current`, not state, so a `WalRecorder` over a query doesn't record them:
  its files and table set are as before PR 3.
- **The rows.** One per bad row (*decided*: its first error, in a fixed order: the weight, then the
  columns left to right), at +1, never retracted. The message is the code and text,
  `null_in_not_null: NULL in NOT NULL column (column 'b')`. The metadata is compact JSON:
  `{"columns":{...},"weight":w,"source":s,"offset":o,"row":n}`. The columns are the row as pushed
  (a decoded Arrow row's cells, invalid UTF-8 as U+FFFD; a DATE, TIMESTAMP or TIME out of range as
  its raw number); `weight` is `null` when it is the weight that is malformed; `source` and
  `offset` are the runner's connector and version (null for a direct push); *decided*: `row` is
  the row's position in the version (or push, or IPC stream), so two equal bad rows stay two rows.
  Feldera's late-row metadata is the row's Rust `Debug` form; ours is the same JSON for every kind
  (a recorded deviation: the doc asks for JSON, and one parser reads every row).
- **The policy.** `DBSPNET_INGEST_ERRORS` (`quarantine` | `reject`), or `CompileOptions.IngestErrors`,
  pinned at compile, so `RecoverAsync` recompiles under the same one. Each check reports into a
  per-push collector (`RowFaults`) rather than throwing: under reject there is none and the first
  error throws, so PR 2's behaviour is unchanged. Each ingest path skips the bad rows: the `object?[]`
  pushes, the Arrow decode (`DecodeCore`), and the sharded push, which leaves bad rows as holes in
  its blocks (decoded on several threads at ≥16,384 rows, into the one collector) and compacts them
  out before the exchange, so each bad row is logged exactly once. `ReadArrowStream` collects every
  batch's bad rows at their positions in the stream and logs them with the push of the whole stream;
  a batch error is a property of the stream's one schema, so it still rejects the whole stream. The
  Delta CDF projection doesn't know the policy: it records a malformed `_change_type` on the
  `VersionBatch` (`WeightErrors`), and the runner's push throws or quarantines it. The pipelined
  `PipelineRunner` decodes on its reader thread and hands each batch's bad rows to the engine thread
  with its rows. A runner's version may stream several batches, and a later batch's batch error
  rejects all of them: the serial drains hold the version's row errors in the sink
  (`BeginVersion`) and count and log them only once every batch is in (`CommitVersion`), so a
  rejected version leaves only its rejection in `/stats` and the log. The pipelined drain checks
  the whole version on its reader before pushing any of it.
- **LATENESS.** `LatenessOperator` emits the rows it drops on a second stream (same operator type,
  so the fingerprint holds), which becomes `late_row: Late row (column 'ts')` rows, as Feldera's
  controlled filter makes them.
- **Checkpoints and replay.** The runners record the policy in every snapshot (`ingest.errors`); a
  restore under the other is refused with an `InvalidDataException` naming both. *Decided*: a
  snapshot that records none (written before PR 3, when every row error rejected its batch, so no
  journaled tick holds one) restores under either. A journal without a snapshot, replayed under
  the other policy, fails cleanly at the first tick the new policy rejects. Replay and `RecoverAsync`
  push the version's bytes through quarantine again, so the error rows are logged exactly once in
  the restored state.
- **Counters.** `IngestErrorStats()` on every compile and runner, and `/stats` `ingestErrors`: per
  table its row errors plus the batches a runner rejected, its LATENESS-dropped rows, and its last
  message (a late row's too, after the step that drops it, whether or not anything reads
  `error_view`). In memory: a recovery or a restart starts them at 0. Each error, late rows
  included, is logged to standard error, rate-limited per table as Feldera's are (10 a minute,
  then "suppressed N ingest errors of table 't' in the last Xs").
- **Cost.** A clean push takes an empty collector back from its sink, so the good path allocates
  nothing: the Nexmark B/ev gate measures +40 B per run (the first collector), 0 B/ev.

The gate: `RandomProgramTests.IngestErrors_AreQuarantined_ByEveryEngine` runs the PR 2 ingest family
under quarantine. Every engine, on both compile paths, must take a faulted push's good rows (equal
to the batch oracle over the good rows only) and hold the planted error in `error_view`: the serial
program's rows are read back (the message's code, the metadata's weight and row) and compared with
the planted ones, and every other engine's must equal the serial program's (a single-query engine's
over the tables it reads). `IngestErrors_AreRejectedCleanly_ByEveryEngine` runs the same streams
under reject. The other random-program oracles (plain, edge and checkpoint chaos) run under the
default, so their stream generator's own violations are quarantined too, and checkpoint chaos
restores `error_view` with the rest. The generator plants a fault only on a row whose content its
push doesn't change again: a quarantined insert whose delete is applied would leave a well-formed
stream with a negative weight, which the engines (as Feldera) don't promise to handle. Direct tests:
`IngestQuarantineTests` (every compile, `object?[]` and Arrow at 5 and 20,000 rows, the decoded and
stream paths, LATENESS, the reserved name, reject) and `QuarantineRunnerTests` (serial and W=3
runners: source and offset, restart from a snapshot or a journal, recovery, the policy refusal, CDF
change types, a Changelog Delta sink on `error_view`, the pipeline runner's two drains, an IPC NULL
weight, the WAL, the log's rate limit), and `DbspNetEngineTests` for `/stats`. Mutants: the
`quarantine-*`, `error-row-*`, `snapshot-policy-*` and `lateness-*` entries in
`tests/mutants/dataerrors.toml`.

**#49, weight and count arithmetic.** Under signed inputs a weight can be near 2^63, and the
partial sums of one delta can cross ±2^63 when the total fits. Before #49, weights and counts were
summed one row at a time. A checked sum then raised or not depending on the order of the rows. An
unchecked one (`IntegrateOp`'s total, `RangeRankOp`'s nets, the block weights) wrapped silently when
the total really didn't fit. Every such sum is now *exact, then narrowed once*, as `BigintSum` does
for SUM: it adds in `Int128` and converts with a checked cast where the total is stored or returned.
A total that fits is the same in every row order, and one that doesn't is one clean
`OverflowException` ("Arithmetic operation resulted in an overflow.") on every engine and in the
batch oracle.

- **The aggregate counts.** COUNT, AVG, STDDEV and SUM's row counts, the window frames' partial
  counts and the linear aggregates' `N` (`SqlAggregators`, `TypedSqlAggregators`,
  `TypedLinearAggregators`, Core `CountStarAggregator`): 38 loops, plus SUM's presence count
  (`SumPresence.Settle`) and the window `PartialSlot`.
- **Sums over a group or a delta.** `ZSet.SumWeights` (which the batch oracle's group sums use),
  the lazy merge views (`LazyMergeMultiset`, `LazyViewMergeMultiset`, `MergeViewMultiset`,
  `SortedRunMultiset`), `BlockedGroupView` (a value's weight across levels too), the window's
  growing prefix, `SpineZSetTrace.WeightOf`, `PartitionedRankOp.TotalWeight`,
  `LinearAggregateOp`'s group weight and the parallel output's `RowCount` (`IExactWeightSum`).
- **The Core totals** named in the issue: `IntegrateOp`'s total, `RangeRankOp`'s nets (every replica
  narrows every range, so all replicas fail alike), and the block weights in `BlockedDeltas`,
  `BlockedGroups` and `BlockedZSetTrace`.
- **The delta builders** (*decided*: one key repeated in a delta, e.g. distinct rows that a
  projection maps to one key). `ZSetBuilder` sets an add that would overflow aside and retries it
  at `Build`. This adds no field to the builder: refused adds sit in a static weak table keyed by its
  store, behind one pending counter, because a second field cost up to 3 B/ev. A pass that applies
  nothing proves the overflow. A key's deferred adds are netted exactly (as a `BigInteger` if a
  few products sum past `Int128`, which a plain `Int128` sum would wrap) and the net goes in as
  long-sized pieces, at most three: from MIN to MAX is a net of 2^64 − 1, more than two longs hold.
  A spilling store's chunk carries its refused adds into the next
  chunk, and the store's cross-run sums are exact. Every add counts toward the chunk's spill budget,
  including those set aside (`SpillIfFull`). A row whose weight doesn't fit a long (a wide join
  product) is held exactly beside the chunk, one entry a row, until the delta brings it back in
  range or the build: carried through the chunks, every freeze rewrote a long's worth of every such
  row (quadratic, PR #56 review). Blocks hold long weights, so these entries can't spill and the
  chunk budget doesn't bound them (*decided*, Curt 2026-12-15: no cap; a delta would need many
  rows whose weights are past ±2^63). At the store's build, a carried rest that no chunk can hold
  first joins its row's wide entry, so the two are bounded together, whatever order the adds came
  in (PR #57 review). What remains goes in as long-sized pieces, one run each. If the rest is
  past what the frozen runs could cancel (MAX + runs · 2^63 above, MIN − runs · MAX below: a run can
  hold MIN), it raises the overflow instead
  (`ExactWeights.Piece`). Without that bound the forced-spill suite looped forever.
  `Z64` and `Z64.Add` are unchanged.
- **Per-value stores folded row by row** (SUM/MIN/MAX/COUNT(DISTINCT) value counts in the typed
  and signed aggregates) defer an add that would overflow and settle the deferred adds per key.
- **Join weight products** (`ZSetBuilder.AddProduct`): a pair's product is exact (`Math.BigMul`).
  A product that doesn't fit a long is held as an exact add until the key's total is built. In
  `dL ⋈ R + L ⋈ dR` a product can be past the range while the pair's net is not. A residual
  error held against such a pair (`DeferredResidualErrors`) nets its products exactly too, as a
  `BigInteger`: a checked product failed the step on a pair at MAX in both terms that exists in
  neither state (PR #57 review).
- **The blocked trace's run merges** (`Consolidate`, the giant merge's equal-row sums, the copying
  and value-hash merges' equal-entry sums, and `CountRows`/`CountRowsAcross`) sum a row's runs
  exactly and narrow once. The copying merges summed equal entries with a plain `+`, so two runs at
  MAX and +1 merged to MIN silently (found in the PR #57 review); a partial sum past a long now goes
  on in `Int128` and the merged row must fit. The counts add a row's managed levels to its runs'
  exact sum and then narrow it: a count reads every row, so a row past the range is the overflow,
  as reading it is. A blocked view's count, once read, is kept at each step from an exact probe,
  with the rows past the range counted beside it: the step never raises for such a row (a later
  delta may bring it back), and the count raises while any is, whenever it was first read.
  Statistics (`RetainedRows`) count the rows held and never raise. The parallel `RowCount` sums the
  shards' exact totals (`IntegrateOp.TotalWeightExact`): a shard's total, unlike a row's part, need
  not fit alone. A blocked semi-join's hoisted product (a frozen entry against a delta's summed
  weights) goes through `AddProduct`, not a narrowing.
- **Emptiness tests** (the lazy merge views' `IsEmpty`, `BlockedGroupView.AnyNonZero`) compare
  exactly and never raise. They stop at the first non-zero value, so a test that raised on a value
  whose weight doesn't fit would raise or not depending on the order it visits values in.

Rules this settles (*decided*, Curt 2026-12-14):

- **A group's weight is its COUNT(\*) and must fit a BIGINT.** A group whose total weight is past
  ±2^63 is an overflow even when its aggregates fit. The emptiness gates use the narrowed sum, and
  the snapshot manifest stays at 8.
- **A weight the plan holds must fit, not only the SQL values.** This includes a projected join
  input's arrangement, a single-query compile's inlined view, a merged run, and a parallel worker's
  part of a view row. Distinct rows of a join input can merge, under a projection, into a key whose
  weight doesn't fit while no output row does. A parallel view row's parts can be past the range
  on one worker while the row fits. Each is a clean `OverflowException` in the engine that holds
  it. Holding them exactly would need wider weights (Z64 unchanged).
- **A parallel program raises a view row's overflow when the view is read.** Its row is summed
  across the workers' shards on read, and checking at the step would need the cross-shard lookups
  that once cost ivm-bench's extended TPC-DS ~440 s a tick (`ParallelProgramOutput.RowCount`). A view held as blocks sums a row's runs on read too.
  Both are clean errors at the read (before #49, the blocked-run merge wrapped silently).
- **Level merges across ticks** (a trace's pairwise merges) are one add per key: exact then
  checked, not deferred.

**Deviation from Feldera (recorded).** Feldera's weights are `i64` with plain `+`, which wraps in
release builds, so a weight sum past 2^63 is silently wrong there. Ours is exact and raises when it
doesn't fit. This goes beyond Feldera, under this doc's "never a silently wrong value" rule.

**The gate.** `RandomProgramTests.WeightArithmetic_DoesNotDependOnRowOrder` runs on every type
family with signed streams, in PR CI on the fixed seed (30 programs a family) and nightly in the
random-programs job (1,000 a family). `WeightOrder.Heavy` plants rows at ±(2^63 − 1 − r), some with
an opposite partner, so a push's partial sums cross ±2^63 (counted: "pushes whose partial sums
cross"). It keeps each base row's weight (per push, per tick and integrated) a long. The program
runs in its generated order and in three reorders (reversed, shuffled) of every push. Every run
must pass the usual oracle (every engine ≡ the batch oracle, W=1 ≡ W=N), and its digest (each tick's
views, or the step's error) must equal the generated order's. For #49 the oracle
(`ProgramOracle.Run(heldWeights: true)`) accepts the outcomes the rules above allow, and the test
prints how often each occurs:

- every engine overflows on a held weight while the batch oracle has values;
- an engine that overflows while the others don't is retired. The digest records which engines,
  and when, so every order must retire the same ones;
- the batch oracle alone overflows, on a weight it forms and the engines don't: the engines' views
  are then checked against each other;
- a view's overflow raised at the read.

Programs that give each copy of a row its own output row (ROW_NUMBER as a column, LAG, LEAD) get no
heavy rows: a row of weight 2^63 is 2^63 output rows, which every engine and the batch oracle expand
copy by copy. Since #55 rank cuts, RANK and DENSE_RANK as columns, and LIMIT / OFFSET / FETCH do get
them. DOUBLE programs that sum get none either: at those weights float addition doesn't
associate. On 14 nightly-sized seeds (400 programs
a family each) every family passes. Each regression the gate found while it was being built has a
direct test:
- `DataErrorTests`: the reproduction in either order and in one tick, a count past MAX, and SUM's
  row count;
- `WeightArithmeticTests`: the builder in all six orders, a join product, Core COUNT, `RowCount`, a
  lazy merge's emptiness, and cross-trace run consolidation.

Mutants: the `weights-*` entries in `tests/mutants/dataerrors.toml`, one per accumulator family.
Performance (M4 Pro, .NET 10.0.15):
- **Allocation.** The Nexmark B/ev gate passes, byte for byte as main's (`Int128` adds don't
  allocate, and refused adds live in a side table, not a builder field).
- **Time per event**, against main, alternating, 6 processes an arm, push+step only (`decay`
  pregen, 2M events), `DOTNET_TieredCompilation_CallCountingDelayMs=0`:

  | Query | main | #49 | Δ |
  |:--|--:|--:|--:|
  | q4 | 374 ns | 382 ns | +2.1% |
  | q9 | 345 ns | 345 ns | +0.1% |
  | q15 | 197 ns | 199 ns | +1.5% |
  | q16 | 261 ns | 261 ns | −0.2% |

  With tiered PGO off, q4 is the same in both (438 against 437 ns/ev): the change does no extra
  work per event, and what remains is a profile-guided JIT decision.
- **Two code shapes this needed.** The first build cost q4 +9%, in about half its processes. Two
  changes fixed that. `ZSetBuilder.Add` keeps main's shape, with only the overflow case out of
  line. `AddProduct` multiplies inline when both weights fit in ±2^31, and calls `Math.BigMul` out
  of line otherwise.

**#55, key merges and positions** (the sites #49 surveyed and left out). Each adds two weights, or a
weight to a position, once per key per tick, so none depended on row order, but each wrapped
silently when the true value didn't fit.

- **Key merges** (a key's weight held across ticks: `TopKOp`, the three partitioned TOP-K operators,
  `PartitionedRankOp`, `PartitionedOffsetOp`, `TemporalFilterOp`, `PartitionedWindowAggregateOp` and
  its growing prefix, and `OrderedPartitionStore`'s small-partition add and chunk merge) are checked
  adds. A held weight must fit (the rule above), and a tick's change has one entry per row, so the
  check raises exactly when the held weight doesn't fit. The window store's folds that combine a
  partition's record runs and queued ticks (`Load`, `Read`, promotion) sum exactly first:
  `TryAdd`, then `ExactWeights.Settle` for the adds that crossed, or a sorted pass in `Int128`
  narrowed once. `BlockedZSetTrace.Integrate`'s count was already exact after #49. The queued ticks
  flush as one run (`BlockedIndexedTrace.IntegrateEntries`), whose build summed a row's equal
  entries with a plain `+`: +MAX then +1 on a recorded −1 held MAX, but the run held MIN, and the
  error surfaced only when a read or merge summed it with the −1. The build sums in `Int128` and
  narrows once, so a run's row past a long is the overflow where the run is made (a merged run, the
  rule above). Found in the PR #65 review.
- **Ranks at the edge.** `PartitionedRankOp`'s per-copy loops (ROW_NUMBER as a column) counted a
  position up to an inclusive end, so a range ending exactly at MAX wrapped and never stopped.
  `RangeRankOp`'s offset reaches that edge without expanding rows. The loops count copies now, with
  both range ends checked first (PR #65 review).
- **Positions** (`pos`, `rowsBefore`). A rank cut (the TOP-K operators' `ROW_NUMBER`/`RANK`/
  `DENSE_RANK <= k`) never outputs the position, so a position past 2^63 just means outside the
  cut: the count is held at MAX once it reaches it (`ExactWeights.Advance`), which is exact for a
  comparison with any long limit. That holds for `rn = k` too, which the optimizer cuts at `k` (#160): with
  2^63 - 1 rows before it, a row's RANK raises as a column, but under `rn = 2` it is only not the second. `TopKOp` (LIMIT / OFFSET / FETCH) counts in `Int128`, because
  OFFSET + LIMIT can pass 2^63 too and no LIMIT means no end: a held position would cut off the rows
  past MAX. A rank in the output (`PartitionedRankOp`, and `RangeRankOp`'s offsets as before) is
  formed with checked arithmetic from the held count, so a RANK or ROW_NUMBER past BIGINT is a clean
  `OverflowException`. A count that passes MAX after the partition's last group raises nothing.
- **The batch oracle** counts positions in `Int128` (`BatchTopK`, `BatchPartitionedRank`, narrowed
  with a check where a rank is output). `BatchPartitionedTopK` no longer ranks every copy through
  `BatchPartitionedRank`: it cuts by position without expanding rows, so a heavy row costs what a
  row of weight 1 does. That is what lets the gate plant heavy rows in rank-cut programs.
- **AVG and the sketches.** Core `AvgAggregator` sums its count in `Int128` and narrows it once.
  `DdSketch` and `OrderedQuantileSketch` keep their bucket, value and total counts in `Int128`: a
  bucket folds many values in any order, so its partial sums can cross ±2^63 while its total fits.
  The total is narrowed when it is read (`Count`, a quantile), so a group past the range raises.

Not changed: `PartitionedOffsetOp` (LAG/LEAD) and ROW_NUMBER as a column still expand a row into its
copies, since each copy is an output row. Their key merges are checked, but a weight near 2^63 is
out of reach there in practice. Direct tests: `WeightPositionTests` (each site family, both TOP-K
state modes, the engine and the batch oracle). Mutants: the #55 `weights-*` entries.

### Parallel steps (2026-12-21)

A data error fails a parallel step as it fails the serial one: the step raises the exception itself, of the
same type and with the same message. `ParallelCircuit.Step` gathers the failures of its workers into an
`AggregateException`, worker by worker, and that is its contract in Core. The SQL layer's parallel query and
program (`ParallelStructuralCompiledQuery`, `ParallelTypedCompiledQuery`, `ParallelCompiledProgram`, so every
program `SqlProgram.TryCompileParallel` compiles) step through `ParallelStepErrors.Step`, which raises the first
worker's failure with that worker's stack, as `Snapshot.ReadAsync` already raises a parallel restore's first
failing load and a parallel push its first rejected row. Where several workers fail, the serial step would have
raised the error of whichever row it met first; the parallel one raises the lowest worker's, so with two
different bad rows the two may name different rows. A hang (`DbspHangException`, which a serial step cannot
have) and a step whose workers were only cancelled keep the aggregate. The circuit stays poisoned, with the
aggregate as the fault a later step reports. At W = 1 the circuit steps inline and raises what its replica
raised, as the serial step does, so nothing is unwrapped: an `AggregateException` an operator raises itself (a
failed background read it waited on, as `RunColdGroups` waits on a giant block) keeps its type, message and
inner exceptions. `ParallelStepErrorTests` holds it for an overflow, a division by zero in two dialects, a bad
cast and a SUM past BIGINT, with one bad row and with bad rows on every worker, on programs of two and four
workers and on the structural and typed parallel queries, and for an operator's own aggregate at W = 1 and 2.

## Decision

**Q1: what happens to ingest rows with row errors, by default. Decided: (a) quarantine.** This is the one place where
matching Feldera gives a wrong answer. Feldera drops the whole Arrow/Delta RecordBatch, so every
good row beside a bad one is lost, and only a counter records it. The options:

- **(a) Quarantine** (recommended). Push the good rows and log each bad row in `error_view`.
  `DBSPNET_INGEST_ERRORS=reject` opts out.
- **(b) Reject, as decided on 2026-12-06.** Fail the batch, without poisoning, so the source stops
  on that version until it is fixed. `error_view` then takes only late rows.
- **(c) Feldera.** Drop the whole batch and count it.

## Left out

- **Routing expression errors per row** (a retractable error view, or NULL-on-error modes).
  Feldera has neither.
- **A JSON/VARIANT type and `PARSE_JSON`.** No record-format ingest (JSON, CSV, HTTP `/ingress`).
- **True 8- and 16-bit integer arithmetic.**
- **An operator "skip this version" command** for a source that the reject policy stops on.
