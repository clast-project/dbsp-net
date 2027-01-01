# Plan: robustness and production readiness

So far the work has mostly gone into performance: the TPC-DI batch-1 arc, Nexmark, bounded
memory and restore. This plan covers what it would take to trust the engine in
production. Scoped 2026-11-30. Phase 0 is done (2026-12-07); Phase 1 is under way.

**Deployment assumption.** DbspNet will run *as a service*. It's too early to say whether
that service is standalone (our own server process) or a component inside a larger
service. The plan therefore puts a **hosting boundary** at the centre: one engine API
that both shapes sit on. Anything in it belongs to the engine and is in scope now. Work
that only a standalone server needs (auth, HTTP surface, packaging) is kept separate, in
§Phase 4b, so it can wait until the shape is decided.

## Where we stand (surveyed 2026-11-30)

Robustness work that already exists:

- **Tests.** About 2,400 `[Fact]`/`[Theory]` cases in `tests/DbspNet.Tests` (333 files).
  21 files use CsCheck property-based tests. Many operators have incremental ≡ batch
  property tests, including on the spine and through persistence.
  `EndToEnd/RandomQuery.cs` generates random SQL over a fixed catalog.
- **Crash safety.** `CrashSimulatingFileSystem`, plus `CrashSafeCheckpointTests`,
  `ParallelCrashSafeCheckpointTests`, `AtomicSnapshotTests`,
  `IncrementalCheckpointTests` and `ParallelReshardTests`.
- **Format versions.** `SnapshotManifest` v4, parallel snapshot v2, `WalManifest` v2,
  tick journal v1. The schema and operator-shape fingerprints in `SchemaFingerprint` and
  `SnapshotManifest` refuse a restore into a changed circuit.
- **Input dialect.** `Sql/InvalidUtf8Tests`, `NullOnErrorAndJsonTests` and
  `SqlDialect.Feldera`.
- **Resources.** Bounded memory with residency and mid-batch spilling (the forced and
  forced+critical suites), plus per-operator stats (`CollectStats`, `IIntrospectable`).
- **Parallel failures.** `ParallelCircuit` aggregates worker exceptions and cancels the
  other workers.

The gaps, in order of how much they would worry me in production:

1. **No CI.** The repo has no `.github` directory. The suite, the forced bounded-memory
   suites and the Nexmark B/ev gate only run when someone runs them by hand on the Mac.
   Every guarantee below decays without this.
2. **Narrow randomized coverage.** `RandomQuery` covers three tables of `INT` columns.
   Strings, decimals, timestamps, intervals, windows, LATENESS and `NOW()` are where real
   bugs have turned up, and the generator doesn't reach them. Our own notes record that
   oracles comparing a parallel run with another parallel run **passed while wrong**
   (parallel-view-in-circuit).
3. **No content integrity on disk.** The XxHash3 values in persistence fingerprint
   *schemas*, not *bytes*. Nothing checksums blocks, run files, journals or manifests.
   A torn write that slips past the atomic-rename protocol, bit rot or a truncated file
   is read back as data. (Fixed in Phase 2, 2026-12-10: content checksums.)
4. **No recovery after a failed step.** Exceptions from `_program.Step()` propagate out of
   `ProgramRunner` (calls at lines 292, 318, 484 and 529). Nothing defines or tests the
   state of the circuit after a partial step, so the only safe action today is to
   discard the process.
5. **About 100 environment settings** (`DBSPNET_*` / `IVM_*`). Supported settings,
   experiments and measurement instruments are all mixed together, and none are validated
   at startup. Several defaults assume well-formed input, under the
   adopt-Feldera-assumptions policy, and that is a production decision as well as a
   performance one.
6. **The server is a benchmark harness.** `DbspNet.Server` is 823 lines. `/pause`
   returns OK and does nothing. It has no auth, no request limits, no graceful shutdown
   and no versioned API.

## Phase 0: foundations (about 1–2 weeks)

Everything after this phase depends on it.

- **CI on GitHub Actions.**
  - Every push: build in Release, with analyzers as errors (they already are locally),
    and run the full suite on Linux x64 and Linux arm64.
  - Nightly:
    - the forced and forced+critical bounded-memory suites (env in the forced-suite
      notes);
    - the Nexmark w1profile B/ev gate, which is deterministic and host-independent and so
      can run in CI (`nexmark-bev` job, and also on every push and PR in ci.yml; baseline
      and re-baselining in docs/benchmarks-bev-gate.md);
    - a TPC-DI run that checks its gold output (`tpcdi-gold` job; docs/benchmarks-tpcdi-gate.md):
      SF=3, because DIGen rejects any scale factor below 3, over batch 1 and the incremental
      batches 2–3, with each output view's digest pinned like the B/ev baseline.
  - Fix or quarantine, explicitly, the known pre-existing failures:
    `StateAttributionTests` fails under the forced suites. The suite must be green, with
    no "known red".
  - Track flaky tests rather than retrying them. Record each flake as an issue.

    **Done (2026-12-07).** [ci.md](ci.md) is the reference. Nothing retries a test: the workflows,
    the test project and the nightly scripts were audited, and three setup loops in tests are
    justified there. On a push to main or a nightly, `record-flakes` files each failed test as a
    `flaky-test` issue, keyed by test name, so a repeat failure adds a comment instead of a new
    issue. It only reports, never runs on a PR, and leaves the run red. A PR's failed tests are
    listed in its step summary; the Flaky test issue template covers PR and local flakes. A
    quarantined test carries `[Trait("Flaky", "#NN")]`. It is filtered out of the gates, listed in
    every gating job's log, and run alone nightly on both arches. It leaves quarantine on a fix
    with a reproduction, or after 5 consecutive green nightlies. The known case, GcSurvival's
    `Died2 = 0`, was fixed rather than quarantined. It was not a flake: debuggable codegen kept the
    arrays alive, so it failed in every Debug run and passed in Release (ci.md has the diagnosis).
- **Settings audit.** Sort every `DBSPNET_*`/`IVM_*` variable into one of three classes:
  - *supported*: documented, and part of the contract;
  - *experimental*: off by default; it may change or vanish;
  - *diagnostic*: instruments such as the census and survival samplers.

  Then:
  - Move the supported settings into one typed options object that's validated at
    startup. Unknown `DBSPNET_*` names, out-of-range values and conflicting combinations
    fail fast with a message.
  - Delete experiments that are settled; the design docs already record most verdicts.
  - Keep the diagnostic instruments, but make them inert unless enabled, and list them.

  **Done (2026-12-01).** `DbspNetSettings` (`src/DbspNet.Core/Configuration/`) is the typed,
  startup-validated options object, and [settings.md](settings.md) is the reference. It has
  26 supported, 4 test and 16 diagnostic settings. The audit's inventory and decisions are in
  [settings-audit.md](settings-audit.md); the 55 removed settings are in
  [removed-settings.md](removed-settings.md). `IVM_*` was left out of scope, as harness inputs. In
  practice "experimental" became "test": no setting that remains is an open experiment.
- **Input contract.** Review every default-on assumption about well-formed input that was
  adopted from Feldera, and pick a production default for each:
  - *validate* (pay the cost),
  - *reject* (fail the tick with a clear error), or
  - *quarantine* (route to an error output; see Phase 3, built as `error_view`).

  Benchmarks can keep the fast setting explicitly.

  **Done (2026-12-06).** [input-contract.md](input-contract.md) has the inventory (11 rows, with
  Feldera's behaviour, what a violation did and what a check costs) and the decisions. NULLs in
  NOT NULL columns, deletes on `append_only` tables, invalid UTF-8, multi-row scalar subqueries,
  mismatched DECIMALs and malformed change weights are rejected; non-µs Arrow times are
  rescaled. "No negative integrated row weight" stays assumed, as Feldera does, since no complete
  check is affordable; `DBSPNET_SIGNED_INPUTS=on` buys exact operators instead. All checks cost
  nothing measurable, so benchmarks need no setting.
- **Done when:** a red build blocks merging to main, and every setting has a class and a
  line of documentation.

## Phase 1: correctness at scale

The worst production failure for an IVM engine is a silently wrong view. This phase is
about finding those failures before users do.

- **Widen the random-query generator.**
  - Types: every supported column type (`VARCHAR`/UTF-8 cells, `DECIMAL(p,s)`, `DOUBLE`,
    `DATE`/`TIMESTAMP`/`INTERVAL`, `BOOLEAN`), with NULLs in every column.
  - Operators: inner, outer and anti joins, aggregates including DISTINCT and the
    sketches, windows/OVER, TOP-K, CASE, IN/EXISTS, recursion, LATENESS and temporal
    filters.
  - Changes: random insert, delete and update streams, including retractions of rows
    that were never inserted (negative weights) where the semantics allow it.
- **Three oracles per generated program:**
  1. Incremental ≡ batch recompute: we have this, so extend it to the new generator.
  2. W=1 ≡ W=N, and serial ≡ parallel *runner*. Never compare parallel only with
     parallel.
  3. A reference engine: DuckDB for general SQL semantics. Feldera arbitrates where our
     dialect deliberately follows it (decimal division, casts, `CONCAT_WS`). Keep known
     divergences in a checked-in allowlist with a reason for each.
  **First step done (2026-12-08): the widened generator and oracles 1 and 2.** The code is in
  `tests/DbspNet.Tests/EndToEnd/RandomPrograms`; CI and reproduction are in [ci.md](ci.md).
  - *Types.* Six families (`TypeFamily`): INT/BIGINT; VARCHAR as UTF-8 cells (multi-byte, combining
    marks, case pairs, LIKE metacharacters); DECIMAL(9,2) beside DECIMAL(12,4), so comparisons and
    arithmetic cross a rescale; DOUBLE, whose `x` carries NaN, ±Infinity and -0.0; DATE beside
    TIMESTAMP, with INTERVAL arithmetic in the expressions; and BOOLEAN. Every column of the main
    tables is nullable and draws NULLs. INTERVAL appears only as a computed value, since a stored
    INTERVAL has no Arrow mapping yet (docs/skipped.md, "Type system").
  - *Operators.* 30 templates per family: filters and projections over the family's predicates and
    scalar functions; DISTINCT; GROUP BY a column or an expression, with COUNT, COUNT(DISTINCT), MIN,
    MAX, SUM and AVG; HAVING; inner, left, right and full joins on the typed column, or on the key
    with a typed residual; IN and NOT IN over lists and subqueries, correlated IN, EXISTS and NOT
    EXISTS; UNION, INTERSECT and EXCEPT; partitioned TOP-K (ROW_NUMBER, RANK, DENSE_RANK) and rank in
    the output; ORDER BY … LIMIT; window aggregates; LAG and LEAD; CASE, COALESCE, NULLIF and IS
    [NOT] DISTINCT FROM; scalar subqueries; and the NOT NULL and `append_only` tables. A quarter of
    the programs add a second view over the first. Not yet generated: the sketches, recursion,
    LATENESS and temporal filters. Each has its own property tests, which this step left alone.
  - *Changes.* Inserts, including duplicates, so multiplicities exceed 1; deletes; updates (a delete
    and an insert in one push); weights of ±2; and empty ticks. Each family runs two stream modes.
    *Well-formed* streams delete only live rows, which is the default build's contract
    ([input-contract.md](input-contract.md) row A). *Signed* streams also retract rows that were
    never inserted, and run with `DBSPNET_SIGNED_INPUTS=on`. About 5% of the pushes to the NOT NULL
    and `append_only` tables break the contract. Every engine must reject them and keep its state,
    and those pushes are left out of the oracle's input.
  - *Oracles.* After every tick, three incremental engines are each compared with
    `BatchPlanEvaluator` over the unoptimized plan: the serial program (what the server runs at
    W=1), the single-query compile and the typed compile. The batch oracle gained TOP-K for this.
    Three parallel engines at W=2, 3 or 4 are each compared with their serial counterpart: the
    parallel program, the parallel single query and the parallel typed query. No parallel run is
    compared only with another parallel run. A second test drives `ProgramRunner` over the serial
    and the parallel compile, through Arrow inputs and incremental sinks (well-formed streams only).
    After every batch the two runners must agree, with each other, with the batch oracle and with
    their own sinks. The batch oracle steps there as the runner drains: one source version per
    step, round-robin over the inputs, so an error that a later version in the batch removes still
    has to fail the batch. A compile that refuses (typed or parallel, where production falls back)
    is counted, not failed. A step error must be raised by every engine at the same tick, and it
    must be one recognized SQL data error (an arithmetic error, a bad text cast or an input-contract
    failure) with one type and message everywhere. Anything else is a divergence, so an unrelated
    failure cannot pass beside an expected overflow. Tests in `RandomProgramOracleTests` fail with
    each of these rules undone.
  - *Seeds.* A program is a pure function of (family, seed, stream mode), using `System.Random`'s
    seeded algorithm, which gives the same sequence on every runtime and architecture. A failure
    prints the seed, the SQL, the change stream shrunk to a minimum, and a replay command.
    PR CI runs a fixed seed: 30 programs per family and mode, plus 30 runner programs per family.
    The nightly `random-programs` job (x64 and arm64) runs 4,000 per family and mode, plus 1,000
    runner programs per family, from a new seed each night.
    The settings are `DBSPNET_RANDOM_PROGRAMS` and `DBSPNET_RANDOM_SEED` (test class).
  - *What it found.* The triage sweeps ran 114,000 engine programs and 6,000 runner programs
    (M4, arm64). After the fixes, the test entry point in Release ran 90,000 engine programs and
    10,500 runner programs, over the seed range that found the last bug and over a fresh seed, with
    no divergence. A nightly-size run took 182 s there.
    - Fixed, each with a regression test in `RandomProgramFindingsTests` that fails with its fix
      undone:
      1. Unary minus on DECIMAL did not compile on either expression compiler. A DOUBLE program
         with a negative literal hit it too, since `-1.5` parses as a DECIMAL.
      2. `<`, `<=`, `>` and `>=` on BOOLEAN did not compile on either expression compiler.
      3. A window aggregate over a frame whose weights sum to zero gave NULL in every column,
         COUNT included. The serial program and the batch oracle emitted NULL in a NOT NULL
         column, while the single-query compile's codec read it as 0. Such a frame takes each
         aggregate's empty value now: 0 for a count, NULL for the rest.
      4. Under `SIGNED_INPUTS`, the optimizer narrowed an aggregate's input. It did so by pruning
         the join below the aggregate, and by narrowing below a NULLable SUM. MIN, MAX,
         COUNT(DISTINCT) and NULLable SUM, in their exact forms, test whether *some row* holding a
         value has positive weight. Two rows at +1 and -1 that differ only in a pruned column
         cancel once narrowed. Both rewrites now follow the non-negativity rule that
         `NarrowAggregateInput` already applied to MIN and MAX. (Superseded by #25, decided
         2026-12-10, below: the aggregates now test presence per value under the setting, which
         narrowing preserves, so the rewrites are taken again.)
      5. `CAST(x AS VARCHAR)` printed -0.0 as `-0`, although row equality makes -0.0 and 0.0 one
         value. A Z-set keeps whichever representative it saw first, so the text depended on
         arrival order. The batch oracle's table held (1, -0.0) twice, while the incremental
         program cast each tick's row on its own and gave `-0` and then `0`. The same order
         dependence can make W=1 differ from W=N. Text now renders -0.0 as 0.0 for DOUBLE and
         REAL (`0` here, `0.0` since the reference oracle's fix 5), both in CAST and in the cast
         fused into CONCAT_WS and MD5, so equal values render equally. Feldera has the same order dependence: its F64 is an `OrderedFloat`, and
         ryu prints `-0.0`. The first nightly run on this PR found it (seed 48103950830, x64 and
         arm64 alike).
    - Deliberate, and left as they are:
      - A double's row identity is the engine's own: -0.0 equals 0.0, and every NaN is one value
        (`StructuralRowHash.Canonical`, as Feldera's F64 does). The oracle compares by that equality.
        A function that tells equal values apart breaks it (item 5). Arithmetic still produces
        -0.0, which is harmless while it only meets functions that treat it as 0.0.
      - A view with an INTERVAL column has no Arrow sink, so the runner oracle skips it and counts it.
      - The resolver refuses a RANGE window ordered by anything but an integer or temporal key.
        The generator follows the restriction. (It also refused the rank column beside a `rn <= k`
        filter, until [#106](https://github.com/clast-project/dbsp-net/issues/106).)
      - Errors that every engine raises: CAST overflow into a DECIMAL, and INTEGER overflow (since
        the reference oracle's fix 3). `SIGN(NaN)` was one until
        [#24](https://github.com/clast-project/dbsp-net/issues/24) was decided (2026-12-10): SIGN
        now takes its argument's type, as Calcite and Feldera, and `SIGN(NaN)` is NaN.
    - Decided ([#25](https://github.com/clast-project/dbsp-net/issues/25), 2026-12-10): under
      `SIGNED_INPUTS` the exact aggregates counted presence per row, not per value, so their result
      depended on which columns sat below them, even with no optimizer involved: (k, y=10, z=0) at
      +1 and (k, y=10, z=1) at -1 held y=10 for `COUNT(DISTINCT y)` over `a`, but not over
      `(SELECT k, y FROM a)`. Item 4 only kept the optimized plan equal to the plan as written.
      Now, under the setting, MIN, MAX, COUNT(DISTINCT) and APPROX_COUNT_DISTINCT count a value
      present while its **summed weight is positive**, as Feldera's COUNT(DISTINCT) does (Calcite
      expands it to a DISTINCT over summed weights); a NULLable SUM is NULL iff the **summed weight
      of its non-NULL rows is zero**, Feldera's linear SUM rule and already our linear SUM's and
      AVG's. A result is then a function of the weights summed per (group, argument value), which
      a projection or a join pruning that keeps the keys and arguments does not change.
      - *Where it lives.* Per-group state that sums each value's weight
        (`SignedPresenceAggregators.cs`: `ValueWeights` for the structural per-value MIN/MAX,
        COUNT(DISTINCT) and APPROX_COUNT_DISTINCT; `SortedValueCounts<T>.AddPositive` (with
        `NegativeWeights<T>` once a value goes below zero) and
        `DistinctWeightTable<T>` for the typed ones; SUM's `summedWeightPresence` flag). The
        compilers pick them only under the setting: the structural factory (program serial and
        parallel, single query, spine and flat state, window aggregates), the typed compiler
        (single query, typed program views, typed windows) and the batch oracle. The incremental
        fold just adds a delta row's weight to its value, so it no longer probes the trace for the
        row's weight; the rescan folds per row while every weight is positive and sums per value
        only when one is not. The per-value MIN/MAX have no exact partials, so a window's chunked
        frames rescan. The typed linear aggregate (§4G) already used both rules, but stays off
        under the setting: its DOUBLE accumulator drops a group when the non-NULL count reaches
        zero, which loses the sum once a negative weight takes the count through zero with rows
        left. This change's first sweep found that when it had switched it on (double, signed,
        seed 91001558; `SignedPresenceTests.DoubleSumThroughAZeroCount_KeepsTheRowsLeft`).
      - *The optimizer.* `PlanOptimizer.HasPresenceAggregate` (item 4's guard) is gone: under the
        setting the presence aggregates no longer block aggregate-input narrowing or join pruning.
        The default build's rule is unchanged (MIN, MAX and COUNT(DISTINCT) narrow only a provably
        non-negative input), and so are its plans. The `MayRaise` guards (item 9 below) stay: they
        are about errors, not presence. Outer joins stay unpruned under the setting; their padding
        is a per-row match test of its own, not part of #25.
        SUM's own checked arithmetic is not a `MayRaise` case (PR #35 review): rows (y = 2^63-1)
        at +2 and -2 that differ only in a dropped column overflow `y·w` in the plan as written
        and cancel once narrowed, which returns the in-range sum. That was already true of a NOT
        NULL SUM under the setting, and Calcite's projection pushdown gives Feldera the narrowed
        plan. A running checked sum's overflow also depends on fold order, so no plan makes it a
        function of the data. Guarding it would block narrowing and join pruning below every
        integer and DECIMAL SUM under the setting.
      - *Feldera, where we differ.* Its MIN and MAX (`Min`/`MinSome1` over a value-indexed trace)
        take a value whose summed weight is non-zero, so a value held only at -1 counts; ours, like
        its COUNT(DISTINCT), needs it positive. Its DOUBLE SUM is a fold (`NonLinearAggregate`),
        per row over whatever columns reach it; ours takes the summed-weight rule for every type.
        Both only matter under signed inputs (docs/skipped.md).
      - *The default build* constructs the same aggregators as before; with no negative weight the
        two rules agree. The SUM's NULL test became a branch on a constant flag, which allocates
        nothing (the B/ev gate checks it).
      - *Tests.* `SignedPresenceTests`: the #25 example, MIN, MAX, NULLable SUM,
        APPROX_COUNT_DISTINCT, several at once, a global aggregate and window MIN/MAX/SUM, each as
        a plain view and over a projection, through the batch oracle and every engine (serial and
        parallel program, single query and typed, serial and parallel), spine, blocks off, small
        blocks with chunked windows, and typed program views; a value at net -1 tells positive from
        non-zero. The grouped cases run again with the optimizer's narrowing off
        (`GroupedAggregate_SameWithoutNarrowing`): with it on, both views narrow to (k, y), which
        consolidates the cancelling rows first, and the first mutation run found the per-row
        COUNT(DISTINCT) forms survived there. Item 4's `SignedInputs_AggregateOverAJoin` now expects the per-value answers. The
        random-program generator's signed mode retracts, half the time, a live row with one column
        changed, so the nightly makes this shape on purpose. Signed MIN/MAX no longer reach the window
        chunks' partial accumulators, which two existing mutants relied on
        (`sql-minmax-partial-ignores-weight`, `sql-composite-gate-off-partial`); a signed chunked
        COUNT window over a zero-weight frame and a direct MIN-partial test now cover them. 18 must-kill mutants (`signed-*`,
        `value-weights-*`, `sorted-run-keeps-negative`, `negative-weights-forgotten`, the SUM rule's,
        `opt-signed-presence-blocks-narrowing`), and
        `opt-min-not-presence` is must-kill.
      - *Cost under the setting* (Nexmark B/ev gate run with `DBSPNET_SIGNED_INPUTS=on`, M4): q4,
        the gate's one query with a presence aggregate (a MAX per auction), allocates 860.3 B/ev
        against 821.5 before (+4.7%): each group keeps a sorted run of (value, summed weight)
        (`SortedValueCounts<T>.AddPositive`, unboxed) where the default form keeps (best, count) until
        its best is retracted. A first cut over a boxed `Dictionary` + `SortedSet` cost +14%. The
        other nine queries are byte-identical, and so is every query in the default build. The
        typed COUNT(DISTINCT) keeps an unboxed `DistinctWeightTable<T>` per call; the structural
        forms keep a `Dictionary` of boxed values (a structural row holds them boxed already).
  - Decided ([#23](https://github.com/clast-project/dbsp-net/issues/23), 2026-12-10): DOUBLE and
    REAL division by a zero followed IEEE, so `1 / x` was -Infinity for -0.0 and +Infinity for 0.0.
    Those two results are unequal, so, as with item 5, the result could depend on arrival order
    and on W. A -0.0 divisor now divides as +0.0 (`SqlCasts.CanonicalZero`, both expression
    compilers), giving up IEEE's signed infinities; Feldera's `fp_div` and DuckDB keep them (the
    DuckDB dialect's `double-division-zero` rewrite). The double family now also divides by `x`
    directly, not only by `NULLIF(y, 0)`, so the nightly reaches it. `POWER` with a negative odd
    exponent told the two zeros apart as well, and takes -0.0 as 0.0 too.
  - *Not done yet in Phase 1:* the Feldera reference (proposed below). (sqllogictest and
    scheduled mutation testing: done, below.)

  **Oracle 3, DuckDB: done (2026-12-08).** `RandomProgramTests.BatchOracleEqualsDuckDb`, for every
  family and both stream modes; the code is in `RandomPrograms/DuckDbReference.cs`.
  - *What it compares.* A program's final tables (the accepted pushes of every tick, summed) are
    loaded into an in-process DuckDB (`DuckDB.NET.Data.Full` 2.0.1-preview.1, DuckDB v2.0.1, a
    test-only dependency of `tests/DbspNet.Tests`) through its appender, each row once per unit of
    weight. It was 1.5.6 until 2026-12-09, when DuckDB 1.5.6's filter pushdown dropped every row of
    `WHERE x IS NOT TRUE OR x IS TRUE` with x NULL in every row (a nightly seed on #29); 2.0.1
    answers it, and `Reference_KeepsANullRow_ThatIsNotTrueOrIsTrueAccepts` pins that. 2.0's
    client returns HUGEINT as `Int128` (1.5's: `BigInteger`); both compare as integers.
    Each view's SQL (a second view carries the first as a CTE) runs there after translation, and
    its rows are compared with the batch oracle's view over the same tables. The batch oracle is
    itself compared with every incremental engine after every tick, so this checks the semantics
    they all share. It does not check incremental behaviour; oracles 1 and 2 do.
  - *Comparison rules.* The comparison is on values, not types. Exact numerics compare by exact
    value, so DuckDB's HUGEINT SUM or TINYINT SIGN equals our BIGINT or INT, and a DECIMAL(12,4)
    1.2500 equals a DECIMAL(9,2) 1.25. A DOUBLE never equals an exact numeric. Doubles compare under
    our row equality (-0.0 is 0.0, every NaN is one value), which DuckDB's equality shares. A DuckDB
    INTERVAL's days fold into its microseconds. DuckDB's DATE ± INTERVAL is a TIMESTAMP: where our
    column is a DATE, a TIMESTAMP at midnight is that date, and any other TIMESTAMP is not. Nothing
    is rounded and no tolerance is applied. Both engines failing on a view agree, messages not
    compared; one failing alone is a divergence. A view that reads a view both failed on is not
    compared, and is counted: DuckDB prunes the columns a view does not read, so it may never
    evaluate the failing expression. A program whose final tables hold a negative weight is skipped
    and counted: a bag has no negative multiplicity, so such a state has no SQL meaning to compare.
    Only signed streams reach one (about 65% of them), so the signed mode compares about a third
    of its programs. DuckDB runs with one thread and with NULLs ordered as ours (`SET
    default_null_order = 'nulls_last_on_asc_first_on_desc'`, PostgreSQL's order, which only an
    ORDER BY without NULLS FIRST / LAST reads).
  - *Rewrites.* SQL is translated only where the dialects differ in spelling, not in meaning, or
    (`double-sign`, `double-division-zero`) where we chose a rule DuckDB lacks and DuckDB can
    state ours exactly, so the views stay compared rather than excused
    (`DuckDbReference.Rewrites`):
    - `append-only`: `WITH ('append_only' = 'true')` is dropped. DuckDB has no table properties;
      the contract it states is checked by the engine oracles, and rejected pushes reach neither side.
    - `regexp-like`: `REGEXP_LIKE(s, p)` (a match anywhere) is DuckDB's `regexp_matches(s, p)`.
    - `similar-to`: DuckDB reads a SIMILAR TO pattern as a regular expression, where `%` is a
      literal. The generated `(a|b)%` becomes `regexp_full_match(x, '(?s)(a|b).*')`.
    - `integer-division` (int family): INTEGER / INTEGER truncates toward zero; DuckDB's `/` on
      integers is a DOUBLE, and `//` is its truncating division.
    - `boolean-text` (boolean family): a BOOLEAN's text is `TRUE` / `FALSE` (Feldera's
      `cast_to_s_b`); DuckDB spells it `true` / `false`, so its cast is wrapped in `UPPER`. In that
      family only a BOOLEAN or an INTEGER is cast, and UPPER leaves digits alone.
    - `double-sign` (double family): SIGN(DOUBLE) is a DOUBLE and SIGN(NaN) is NaN (#24); DuckDB's
      SIGN is a TINYINT, and 0 for NaN. `SIGN(x)` becomes
      `CASE WHEN isnan(x) THEN x ELSE CAST(SIGN(x) AS DOUBLE) END`. (DECIMAL and integer SIGN need
      none: exact numerics compare by value.)
    - `double-division-zero` (double family): a -0.0 divisor divides as +0.0 (#23); DuckDB divides
      by -0.0 as IEEE does. `y / x` becomes `y / (x + 0.0)`, which maps only -0.0 to +0.0.
    `REGEXP_REPLACE` needs no rewrite: random programs compile under `SqlDialect.Default`, where
    the three-argument form replaces the first match (PostgreSQL's rule), and so does DuckDB.
    `SqlDialect.Feldera` replaces every match (decided 2026-12-10, below), but no random program
    runs under it. A first draft rewrote it to DuckDB's replace-all, on the belief that we follow
    Feldera there; no generated value holds two matches, so only the rewrite's own rule test
    showed it was wrong.
  - *Dialect differences.* Each is a `DuckDbDifference`; the views it covers are counted per run
    under its id. Where we differ from DuckDB we match Feldera, since our dialect is
    Feldera's (`SqlDialect.Feldera`):
    - `decimal-avg`: AVG(DECIMAL) is a DECIMAL of the argument's scale (Feldera); DuckDB's is a
      DOUBLE. Not compared (about 4% of decimal views).
    - `decimal-division`: DECIMAL / DECIMAL is a DECIMAL with Feldera's result scale; DuckDB's is a
      DOUBLE. Not compared (about 1.5%).
    - `double-text`: a DOUBLE's text is ryu's shortest round trip, as Feldera's `cast_to_s_fp`
      writes it (`1e300`, `NaN`, `inf`); DuckDB writes `1e+300` and `nan` / `-nan`. We also write
      -0.0 as `0.0` where Feldera and DuckDB write `-0.0`: the two are one value under row
      equality, so their text must be one too (finding 5 of the first step). Not compared (under 1%
      of double views).
    - `decimal-multiply-int64`, error only: DuckDB multiplies two DECIMALs of at most 18 digits in
      64-bit integers and fails when the product overflows them ("Overflow in multiplication of
      DECIMAL(18)"), though its declared result type (DECIMAL(21,6) for the generated operands)
      holds it. Ours and Feldera's is exact in the declared type. Only DuckDB failing with that
      message is excused.
    - `decimal-sum-type`, error only: SUM(DECIMAL(p,s)) is a DECIMAL(p,s), as Feldera's ("results
      of the same type as the input data"), and since #48 a group's sum that does not fit it raises
      ("The result does not fit NUMERIC(p,s)"); DuckDB's SUM is a DECIMAL(38,s). Only our side
      failing with that message is excused. Found by the nightly on #58 (seed 49824533346: nine
      joined copies of 12345678.1234 in a DECIMAL(12,4)), about 1 in 4000 decimal programs.
  - *Fixed in the engine.* Each has a regression test in `RandomProgramFindingsTests` that checks
    the batch oracle's view against the expected rows, every incremental engine (W=1 and W=3,
    structural and typed) and DuckDB, and fails with its fix undone:
    1. An aggregate without GROUP BY over no rows emitted no row. SQL, and Feldera, give one:
       COUNT 0, every other aggregate NULL. Feldera compiles it as `DBSPAggregateZeroOperator`
       (`CalciteToDBSPCompiler`), expanded by `ExpandAggregateZero` into `aggregate −
       map(aggregate → zero) + zero`. Each compile now does the same (`PlanToCircuit.WithEmptySetRow`,
       the typed `AddEmptySetRow`, the batch evaluator): the empty-set row's weight is 1 on the first
       tick minus the delta's total weight, so the row is present exactly while the aggregate has
       none. At W>1 the aggregate's output moves to worker 0 first. A `ProgramRunner` that has not
       stepped takes a start tick with no input (journaled as a tick that read no source), so the
       row is there from the first batch. This was a known quirk (the resolver's NOT IN filter
       carried a workaround for it). It changes a global aggregate's operator graph, so a snapshot
       of such a program taken before this fix refuses to restore (operator count).
    2. BOOLEAN to text gave .NET's `True`; Feldera gives `TRUE`.
    3. INTEGER `+`, `-`, `*` and unary minus wrapped on overflow, though docs/skipped.md says v1 is
       checked; Feldera and DuckDB fail. Both expression compilers now use checked arithmetic.
    4. `NULL NOT IN (empty subquery)` dropped the row; it is TRUE, since no comparison is made. The
       anti-join under NOT IN also dropped every row with a NULL key, which made a correlated NOT
       EXISTS FALSE for a NULL correlation key: nothing matches NULL, so it is TRUE. The anti-join
       now keeps those rows, and the resolver's NOT IN filter layers the subquery's total count
       beside its NULL count, so a NULL probe passes exactly when the subquery is empty.
    5. DOUBLE and REAL to text used .NET's round-trip format. They now write what Feldera's ryu
       writes (`FloatText`): the shortest round-trip digits, plain up to 16 integer digits for
       DOUBLE and 13 for REAL with a `.0`, and down to 1e-5 (REAL: 1e-6), otherwise an exponent
       with no `+`; NaN, inf and -inf. Checked once against ryu 1.0.23 itself on 800,000 values
       (random bit patterns and scaled decimals): all equal but -0.0.
    6. A RANGE window put a NULL order key at the low end of the value space, whatever the sort.
       Under the default ASC NULLS LAST a NULL row's frame held only its NULL peers' predecessors,
       and every other row's frame held the NULLs. A NULL now sits at the end it sorts to
       (`PlanToCircuit.NullOrderValue`). That end value is one a real BIGINT or TIMESTAMP can
       hold, so (Copilot's review) the window operator is also told which keys are NULL: a NULL
       is its own peer group just outside every value, the extremes included. A NULL row's
       bounded frame is exactly its NULL peers, a value row's bounded frame never reaches a NULL,
       and a running frame takes the NULLs only when they sort before the row. The operator,
       its ordered chunk store (DESC needs the tie order), both compilers and the batch oracle
       (explicit NULL rules, not the operator's encoding) carry it. Regression test:
       `RangeWindow_NullKey_IsNotAPeerOfTheBigintEnds`, managed and chunked, values worked by
       hand; 10 mutants were all killed.
    7. DOUBLE comparisons were IEEE's (NaN unequal to itself and unordered), and MIN / MAX, ORDER
       BY, TOP-K and GREATEST / LEAST used .NET's order (NaN below everything). Feldera's F64 is an
       `OrderedFloat`, and DuckDB agrees: NaN equals NaN and is above every value, +Infinity
       included. `SqlValueOrder` is that order, used by every comparison and ordering of a DOUBLE
       or REAL.
    8. Found by the PR's first nightly run, not by DuckDB: with INTEGER arithmetic checked (fix 3),
       a join's residual could overflow on a pair that exists in neither state. A tick that
       deletes a left row and inserts a right row with its key forms that pair twice, at +1 and
       -1, in the two terms of the incremental join; every incremental engine failed the step
       while the batch oracle, which never forms the pair, did not (int family, seed 48205535388,
       x64 and arm64). A residual's data error (arithmetic or a bad text conversion) is now held
       against its pair (`DeferredResidualErrors`) and raised at the end of the step only if the
       pair's weights there do not cancel. It covers the blocked flat join, `IncrementalJoinOp` and
       its shared-arrangement twin, and the residual LEFT and FULL joins, whose padding match
       checks see only whole states and so still raise directly. The spine join applies its
       residual as a filter after the join has consolidated the cancelling pair, so it was never
       affected. Regression tests: `JoinResidual_*` and
       `OuterJoinResidual_ErrorOnARealPair_FailsTheStep_WhenPaddingMatchesElsewhere` in
       `RandomProgramFindingsTests`, and `IncrementalJoinTests.ResidualError_*` for the
       operator the flat path reaches only with blocks off. Each catch and each end-of-step raise
       was mutated (10 mutants), and every mutant failed a test.
    9. Found by the PR's second nightly run, also a consequence of fix 3: under
       `DBSPNET_SIGNED_INPUTS`, the optimizer's narrowing hid data errors. a's (0, MAX, -3, 0) at +1
       and (0, MAX, 1, 0) at -1 (never inserted) differ only in a column the view does not read;
       join column pruning narrows both to (0, MAX) at weight 0, so the engines never evaluated
       `a.x + c.x` on them, while the plan as written (the batch oracle) joins both and overflows
       (int, signed, seed 48213634238). The optimized plan must give the written plan's result. Under signed inputs, while the input's weights may be
       negative (`PlanWeightPositivity`), a join is not pruned when its residual or its parent's
       expressions may raise, and an aggregate's input is not narrowed when its keys or arguments
       may raise (`PlanOptimizer.MayRaise`: conservative; columns, literals, comparisons,
       AND/OR/NOT, IS NULL and safe casts cannot raise, anything else may). Checking the aggregate
       case exposed the oracle's side: the batch aggregate dropped a group whose weights sum to zero
       before evaluating its arguments, while the incremental aggregate evaluates them on every
       delta row. The batch oracle now evaluates every argument in such a group too, as the plan
       as written does. Well-formed inputs are unaffected: no weight goes negative, so narrowing
       never cancels a row and no group sums to zero. Regression tests:
       `SignedInputs_JoinPruning_KeepsTheWrittenPlansErrors` (with and without a row that keeps
       the group present) and `InputContractTests.SignedInputs_InnerJoin_IsPrunedUnlessAnExpressionMayRaise`
       (pruning stays on where nothing may raise). 7 mutants were all killed.
    Existing tests that asserted the old behaviour were changed: the bool and -0.0 text, the
    uncorrelated NOT IN with a NULL probe, and COUNT(DISTINCT) after every row is retracted.
  - *Oracle rules.* Tests in `RandomProgramOracleTests` fail with each rule undone. Every rewrite,
    difference and session setting has a program that agrees with it and diverges without it
    (`DuckDbDialect.Without`), except the thread count, which changes no result; a test checks that
    no entry is missing from that list. The value rules (exact numerics by value, decimals
    normalized, a DOUBLE never exact, the DATE rule, interval days), both-failed against one-failed,
    an error-only difference still comparing a view that does not fail, the view over a failed
    view, the negative-weight skip and the bag load each have a test. Each was also mutated in
    `DuckDbReference` (12 mutants), and each engine fix above was undone on every path it touches
    (18 mutants: batch, structural, typed and runner for the empty-set row; both compilers for
    the checked arithmetic and the NaN comparisons; the resolver filter and both anti-joins; the
    window's NULL value and both saturations). Every mutant failed a test.
  - *What it found.* The first triage sweep, 24,000 programs, gave 792 divergences: the seven
    engine bugs above (1–7), and the dialect entries. After the fixes, five sweeps at nightly size
    (240,000 programs, M4, Release, about 17 s each) found no divergence.
  - *Where it runs.* PR CI runs 30 programs per family and stream mode, inside `build-test` on x64
    and arm64, which also checks that DuckDB's native library loads on linux-x64 and linux-arm64.
    The nightly `random-programs` job runs `DBSPNET_RANDOM_PROGRAMS` (4,000) per family and mode.
  - *Decided (2026-12-10), found beside the oracle.* Feldera's three-argument `REGEXP_REPLACE`
    replaces every match (`regexp_replace3___` calls Rust's `replace_all`); PostgreSQL's and
    DuckDB's replace the first. The rule now follows the dialect, which was renamed from
    `NumericDialect` to `SqlDialect` for it. `SqlDialect.Default` keeps the first match and
    PostgreSQL's `\1` references. `SqlDialect.Feldera` replaces every match and reads the
    replacement as Rust does: `$1`, `${1}`, `$name`, the longest name (`$1a` is the group `1a`),
    `$$` for a dollar, a missing group as empty, backslashes literal; and, like Rust, it skips an
    empty match where the previous match ended (`'baaac' ~ 'a*'` gives `-b-c-`, .NET `-b--c-`).
    The resolver stamps the dialect on the call (`ResolvedFunctionCall.Dialect`); the function is
    structural-only, so the typed compiler needed nothing. The four-argument form is PostgreSQL's
    in both. Tests: `RegexpReplaceDialectTests`, on the program, parallel program, single query and
    batch oracle, with the Rust cases taken from the regex crate Feldera calls (1.12.3). The
    generator still never reaches the Feldera rule (random programs compile under Default).
  - *Not covered.* Intermediate states (oracles 1 and 2 cover them); signed programs with a negative
    final weight; the views behind a dialect difference. DuckDB is no help where we follow Feldera
    deliberately, which is where the Feldera reference below would come in.

  **Proposed, not built: Feldera as a reference oracle.**
  - *What it would catch that DuckDB cannot.* Feldera is the dialect we follow, so the views DuckDB
    leaves out (DECIMAL AVG and division, float text) or rewrites (SIGN, division by -0.0) would be compared directly. It is an
    incremental engine with the same change-stream model: it can be compared after every tick, on
    signed streams with negative weights, which DuckDB never sees, and on its error behaviour
    (where a step fails, and what Feldera does with an INTEGER overflow inside an aggregate). And it
    would check the decisions taken from reading its source (#23, #24, #25, REGEXP_REPLACE) with a
    run.
  - *Build cost and caching.* A Feldera program is SQL compiled by the Java SQL-to-DBSP compiler
    (Calcite) into a Rust crate, built with cargo against `dbsp` and `sqllib`. Locally that needs
    Feldera's own toolchain, rustc 1.93.1 (the machine default, 1.98, ICEs in the trait solver), and
    a cold release build of the workspace takes minutes. The Nexmark pregen patch is not needed: it
    only changes how the Nexmark benchmark generates events. One crate per random program is far
    too slow, so batch them, as Feldera's own sqllogictest runner does (`DBSPExecutor` compiles 500
    queries into one crate). A nightly job would generate N programs per family (e.g. 50: the
    program count is set by compile time, not run time), compile them all into one crate with one
    circuit function per program, and build once. Cache the cargo `target` directory and the
    compiler JAR keyed on the pinned Feldera commit, so a night that changes only the generated SQL
    rebuilds only the generated crate. Pin the commit in the repo and move it deliberately, as the
    ivm-bench pin is moved. Run it in its own nightly job, on one architecture, so a Feldera build
    failure never blocks the other gates.
  - *Feeding programs and change streams.* The generator writes, per program, the DDL and views
    (with Feldera's spellings, the same rewrite mechanism as DuckDB's) and the change stream as one
    file per tick: Feldera's JSON insert/delete format, with a weight as repeated rows. A small Rust
    harness, generated beside the circuits, builds each circuit with `DBSPHandle`, pushes each
    tick's file into the input handles, steps, and writes each view's output delta per tick. The
    pipeline manager and its HTTP API are not needed and would add a server to the loop.
  - *Comparing outputs.* Read the per-tick deltas back in the test, integrate them, and compare each
    tick's view with the batch oracle's, under the same value rules as DuckDB's (exact numerics by
    value, doubles by row equality). Errors: a Feldera panic in a step is that program's failure at
    that tick, matched against our agreed error. Every difference is fixed or listed, as with DuckDB,
    in its own list (`FelderaDifference`), with an empty list as the goal. A failure prints the
    seed and the replay command, like the other oracles, plus the generated crate's path.
- **Checkpoint chaos inside property runs.** At a random tick: checkpoint, then either
  restore into a fresh process image, or reshard W→W′ and continue. The results must
  match an uninterrupted run.

  **Done (2026-12-08).** The code is in `tests/DbspNet.Tests/EndToEnd/RandomPrograms/CheckpointChaos.cs`
  and the two oracles beside it.
  - *Plan.* A `ChaosPlan` is a pure function of the program's seed, so a failure replays from the
    seed and prints its plan. Each checkpointed engine gets one or two events. An event checkpoints
    in the run or the stream layout (`StateLayout`), drops the engine, compiles a fresh one with
    snapshot codecs, and restores. For a parallel engine, the event either restores at the same W
    or re-shards to another W′ in 2–5 (`ParallelReshard`) and restores there. A second event
    checkpoints on top of a restored engine, which in the run layout is lazily restored, so an
    incremental checkpoint after a restore is covered too.
  - *Direct engines.* `CheckpointChaos_MatchesAnUninterruptedRun`, for every family and both
    stream modes, runs the serial program and the parallel program through a
    `SnapshotCheckpointStore`. Both are compared after every tick with the uninterrupted serial
    program, which is itself compared with the batch oracle, so no parallel run is compared only
    with another parallel run. The restored tick must equal the checkpointed one.
  - *Runner.* `CheckpointChaos_RunnersMatchAnUninterruptedRun` adds a serial and a parallel
    `ProgramRunner` with a checkpoint store beside the runner oracle's two. Each runner draws a
    policy from the seed: a snapshot every batch, the tick journal with a snapshot every 1–3
    batches, or the journal alone, so restores replay the journal over a snapshot or from tick 0.
    It crashes after the planned batches, either after the commit or, one time in four, between
    the output write and the commit. It then restarts as a fresh process would: a new compile at
    the event's W, new connectors and sinks, a new store object over the same files, a re-shard
    when W changed, and `RestoreAsync`. The restart must land on the last committed tick. A runner
    that crashed before its commit redoes that batch on its own before the next batch's versions
    arrive, as the uninterrupted runner drained it. Drained together, round robin, two batches
    interleave into states the uninterrupted run never passed through, and a transient error there
    is not a divergence. Its views, tick count and (once rewritten) sinks must match the
    uninterrupted serial runner after every batch it has caught up on.
  - *Not covered.* Serial ↔ parallel restores, which the product does not do
    (`ParallelReshard` leaves a serial snapshot alone). Crashes inside a step, a checkpoint or a
    drain belong to Phase 2's crash loops (since done); the existing simulated-file-system tests cover crashes
    inside a checkpoint and a re-shard. The single-query compiles take no snapshot codecs, so only
    programs are checkpointed, which is also all the server checkpoints.
    The chaos oracle compares outputs, not operator state, so a restored state that is wrong but
    invisible in the views is caught only if a later batch touches it. Closing that needs a
    per-operator state digest.
  - *Oracle rules.* Tests in `RandomProgramOracleTests` fail with each rule undone. A restore that
    loses its state must diverge, for the serial engine and for the parallel engine on its own. A
    runner restart that skips the restore must trip the restart-tick check. A restart that
    restores and then takes one stray row must trip the view comparison, which is the only check
    that can see it. The plan must be a function of the seed and cover both layouts, both actions,
    both commit points and the three policies. A checkpoint must be written in its event's
    layout, re-shard rewrite included, and a re-shard must leave the engine at the event's W. A
    runner behind by an uncommitted batch must redo it alone, so batch 0's a+, a- and batch 1's b+
    never run as a+, b+, a-. A runner-chaos failure prints the plan the run used. Each rule was
    also mutated in the oracle code (11 mutants, among them dropping either comparison pair,
    ignoring the layout or the target W, re-sharding outside the event's layout, skipping the
    catch-up, not skipping a runner that is a batch behind, and running a plan other than the one
    printed), and every mutant failed a test.
  - *What it found.* Four local sweeps at nightly size, from fresh seeds, ran 48,000 engine and
    12,000 runner chaos programs (M4, Release) with no divergence. One refusal is counted, not
    failed: a program whose operator state holds an INTERVAL (a view or a group key computed as
    ts − ts) does not compile with snapshot codecs, because a stored INTERVAL has no Arrow mapping
    yet (docs/skipped.md, the INTERVAL entry's deferred follow-ons). The compile fails loudly, so
    a server with a checkpoint store refuses the pipeline rather than losing state. About 0.6% of
    temporal programs hit it (seed 48200000214). Only that exception, at compile, is recognized;
    any other error is a divergence (`ChaosRefusal_IsOnlyTheIntervalStateCompile`).
  - *Where it runs.* PR CI runs 15 engine programs per family and mode and 15 runner programs per
    family. The nightly `random-programs` job runs a quarter of `DBSPNET_RANDOM_PROGRAMS` (1,000)
    engine programs and an eighth (500) runner programs, on x64 and arm64. A nightly-size run
    took 48 s on the M4.
- **SQL Logic Test corpus.** Run the sqllogictest subset that Feldera runs, scored as a
  pass rate with an explicit skip list cross-referenced to `docs/skipped.md`.

  **Done (2026-12-09).** The code is in `tests/DbspNet.Tests/EndToEnd/SqlLogicTest`; docs/ci.md
  has the jobs.
  - *Corpus.* SQLite's sqllogictest files as Feldera runs them: hydromatic's `sql-logic-test`
    jar 0.3 (MIT), pinned by version and SHA-1 (`scripts/sqllogictest/fetch.sh`). Records are
    admitted as its `PostgresPolicy` admits them: we answer to `postgresql`. `evidence/` (hand-written
    files of SQLite's own features) is left out.
  - *How a query runs.* Statements build a change history, not a database: an `INSERT`'s rows
    and the rows a `DELETE` removes are evaluated by our batch evaluator and recorded at +1 and as
    retractions. Each query is a view in a fresh program (the server's compile settings), and the
    history goes in over three ticks, with every second row of the first tick retracted in the
    second and reinserted in the third, so every file exercises retractions. After each tick, the
    last included, the view must equal the batch evaluator over the same tables (incremental ≡
    batch, on exact values); after the last, the file's answer too (I/R/T rendering, `nosort`/`rowsort`/`valuesort`, MD5 above the hash
    threshold). An error at an intermediate tick that the batch evaluator raises too reruns the
    query in one tick.
  - *Classes.* A query passes, is skipped for a class, or fails. Only a refusal (the query does
    not resolve), a join too large to run, or an error the batch evaluator raises too is ever
    classified, and a wrong answer only by the one verified rule below. Each class names a
    `docs/skipped.md` entry (checked to exist) or a dialect difference:
    - `aggregate-distinct`: `SUM`/`AVG(DISTINCT x)` (skipped.md, Aggregate functions).
    - `join-reordering`: a join that would build more than 100,000 pairs, counted exactly before
      it runs (NULL keys pair with nothing; joins inside and between CTEs included) over the final
      tables and over every row the history ever inserted, which bounds each tick of the replay
      (skipped.md, Compiler); most of select5.
    - `division-by-zero`, `integer-overflow` (dialect): an integer division by zero and a 32-bit
      INTEGER overflow are errors here, in PostgreSQL and in Feldera (sqllib's `div` and checked
      arithmetic panic); SQLite, whose answers the corpus holds, answers NULL or computes in 64
      bits. Only an integer overflow is classified: one raised by checked integer arithmetic or
      an integer conversion, in a program without DECIMAL. A DECIMAL, REAL or TIMESTAMP overflow
      fails. (All 163 in the corpus still classify under that rule.)
    - `slt-condition` (dialect): the record's own `skipif` / `onlyif` excludes postgresql.

    Correlated subqueries correlated by `<` / `>` alone were a class (`non-equi-correlation`, 2,351
    queries, most of select1–3) until the resolver took them (#115 step 4, 2026-12-28). All pass.

    `AVG` of an INTEGER was a class too (`avg-type`, 58 queries, all in `random/expr`): it was
    DOUBLE, and the corpus's answers need Calcite's INTEGER where an AVG sits in a COALESCE beside
    integers. `SqlDialect.Feldera`, which the gate runs under, now types it as the argument
    (sum over count, truncated toward zero); `Default` keeps DOUBLE, as DuckDB does. All 58 pass.
  - *Gate.* PR CI runs a vendored slice (select1–3 whole, 500 queries of select4, 1,000 of one
    file per `index/*` and `random/*` directory; 0.5 MB gzipped) and must match
    `baseline.txt` (every record that does not pass, with its class) exactly. The nightly runs
    select4 and select5 whole and 20 more files a day in rotation, and fails on any failure no
    class explains. Failures print `file:line`, the SQL and a `DBSPNET_SLT_FILES` replay.
  - *Numbers.* PR slice: 17,820 queries; 16,614 pass, 1,186 excluded by their own conditions,
    20 classified (`aggregate-distinct`), 0 fail: 99.9% of the
    queries run pass (select1–4 100%, every `index/*` and `random/*` slice 97.8–100%).
    The whole corpus, all 610 files (swept on the M4, 2026-12-09, Release; the files that failed
    the first pass were rerun after their fixes): no query fails, and 99.29% of the queries run
    pass. Classified: 38,157 `aggregate-distinct`, 642 `join-reordering`, 163 `integer-overflow`, 93 `division-by-zero`.
    (The sweep had 2,351 more, the `non-equi-correlation` ones. They are all in select1–3, which the
    PR slice runs whole; the rest was not swept again.)

  | corpus | files | pass | skip (condition) | skip (classified) | fail | pass rate (of run) |
  |---|---:|---:|---:|---:|---:|---:|
  | index/between | 13 | 122,771 | 0 | 0 | 0 | 100.0% |
  | index/commute | 52 | 507,515 | 0 | 0 | 0 | 100.0% |
  | index/delete | 14 | 40,525 | 0 | 0 | 0 | 100.0% |
  | index/in | 13 | 130,065 | 0 | 0 | 0 | 100.0% |
  | index/orderby | 31 | 310,620 | 0 | 0 | 0 | 100.0% |
  | index/orderby_nosort | 49 | 490,986 | 0 | 0 | 0 | 100.0% |
  | index/random | 26 | 187,774 | 51,160 | 675 | 0 | 99.6% |
  | index/view | 16 | 53,490 | 0 | 0 | 0 | 100.0% |
  | random/aggregates | 130 | 1,160,012 | 628,069 | 12,912 | 0 | 98.9% |
  | random/expr | 120 | 1,174,453 | 683,071 | 24,473 | 0 | 98.0% |
  | random/groupby | 14 | 118,404 | 25,816 | 353 | 0 | 99.7% |
  | random/select | 127 | 1,120,329 | 342,667 | 0 | 0 | 100.0% |
  | select1–5 | 5 | 8,242 | 0 | 642 | 0 | 92.8% |
  | total | 610 | 5,425,186 | 1,730,783 | 39,055 | 0 | 99.29% |

  - *What it found* (each fixed, with a test in `SltFindingsTests` that fails with the fix
    undone; every fix mutation-checked with a `--no-incremental` rebuild):
    - `FLOAT` did not parse as a type, so every `index/*` file failed at its first `CREATE
      TABLE`. It is `DOUBLE PRECISION`, as in PostgreSQL and Calcite.
    - The `ALL` quantifier (`COUNT(ALL x)`), and `MIN`/`MAX(DISTINCT x)`, were refused.
    - `NULLIF` of mixed integer types failed the step with an `InvalidCastException`: it
      returned the common type but was declared as its first argument's. It now compares in the
      common type and returns its first argument as written (so a BIGINT beside a DOUBLE comes
      back exactly), and `NULLIF(NULL, x)` takes x's type, as in PostgreSQL. `ROUND` of an
      integer evaluates its scale on the typed path too (review of #29).
    - A comparison of two untyped NULLs (`NULL <> NULL`, `NULL BETWEEN NULL AND x`) failed the
      step ("no CLR mapping for NULL"), over a row and, separately, over aggregates.
    - **Exponential expression trees.** The structural expression compiler duplicated an
      operand's whole tree wherever it read the operand twice (a NULL test and a use), so each
      nesting level doubled the tree: random/expr/slt_good_0.test:8234 crashed the test host with
      a stack overflow. Every operand read more than once is now bound to a local once
      (`ExpressionCompiler.Once`); a theory over 28 nested operator templates checks both
      compilers' trees grow linearly. Side effects: COALESCE no longer evaluates its argument
      twice (the md5 surrogate-key string path allocates half what it did), and arithmetic and
      comparison evaluate both operands, so `NULL + 1/0` raises, as on the typed path and in
      Feldera.
    - `GROUP BY`: a key spelled differently in SELECT (`col1` and `cor0.col1`) was "not in
      GROUP BY"; a repeated key was refused; `SELECT *` was refused even when every column is a
      key. All three are accepted as in PostgreSQL.
    - A parenthesized join in FROM (`FROM ( t0 AS a CROSS JOIN t1 AS b )`) did not parse.
    - `CASE` and `IN (list)` over aggregates were refused, and a query whose only aggregates sat
      inside a `CASE` was not seen as an aggregate query.
    - `IN (subquery)` below WHERE's top-level AND (under `OR` / `NOT`) was refused; it is lifted
      to a per-row three-valued boolean as in SELECT. This was most of `index/in`, `index/between`
      and `index/view`.
  - *Open questions not touched.* The corpus has no `SIGN` (#24) and no `REGEXP_REPLACE` (whose
    three-argument form the harness, running under `SqlDialect.Feldera`, would now replace in
    every match), and the harness never makes a row's net weight negative (#25, decided per value). #23 (DOUBLE division by ±0, now
    decided) is reachable in principle (`index/*` divides by FLOAT columns) but no record hit it.
  - *Not covered.* Only queries are compared: a statement's own result is not checked
    (`statement error` records are run, and must fail). Queries run single-worker, in the serial
    program.
- **Scheduled mutation testing.** We already do this by hand. Run it on the core operators
  weekly, and treat surviving mutants as missing tests. Mind the landmine: clean-rebuild
  `DbspNet.Sql` before scoring.

  **Done (2026-12-09).** `mutation.yml` runs weekly (Sundays), `scripts/ci/run_mutants.py` over
  the hand-written lists in `tests/mutants/` (reference: [ci.md](ci.md), "Mutation testing").
  - *Approach.* Our own runner, one text replacement per mutant, as we did by hand. Not
    Stryker.NET: its mutant schemata instrument every hot loop (perturbing the allocation and
    lifetime tests) and mutate everything in scope, leaving hundreds of survivors to triage and
    `// Stryker disable` comments in engine source to record equivalents.
  - *The landmine, handled by hash.* Builds are deterministic, so the runner never trusts a
    timestamp: one clean build records each assembly's hash; a mutant's assembly must change
    (else a clean rebuild; still unchanged = a no-op mutant); after the restore every hash must
    be pristine again, or the run aborts. A canary pair (one mutant killed, the same one under a
    filter that can't reach it, which survives) must come out right before anything is scored.
  - *Lists.* 140 mutants: 68 in `core.toml` (Z-sets and row order, linear ops, integrate and
    distinct, every join with its residual errors, aggregation and its checkpoint paths, TOP-K
    and rank, window frames, LATENESS, temporal filters, DRED) and 72 in `sql.toml` (structural,
    typed and linear aggregators, 3VL, both expression compilers, COALESCE/NULLIF/ROUND/canonical
    zero, join and aggregate emission, the optimizer's signed-input gates, weight positivity).
    `SqlAvgAggregator`'s integer (Feldera) form is not in the first list.
  - *What the first run found.* 16 of the 68 Core mutants survived their filters, and 15 Sql
    mutants survived the whole suite. A few needed a wider filter, four typed-aggregator mutants moved from a
    `Compute` no test reaches to the `Update` paths, and 28 were missing tests, now written
    (12 files, e.g. `SqlValueOrder` had no direct test; checked SUM overflow on all three
    aggregator paths; ROUND half away from zero; a blocked aggregate group of more than 8 rows
    restored lazily; join weight products under retraction). No engine bug; no mutant accepted
    as equivalent.
  - *Decided since.* `opt-min-not-presence` (taking MIN out of the presence-aggregate gate) was
    `expect = "open"` while #25 was undecided. The gate now governs the default build only, and a
    plan test pins it (`SignedPresenceTests.Narrowing_*`), so it is must-kill. #25 added 18 more
    and retired the two that removed PR #22's guard (`opt-signed-join-pruning-ignores-presence`,
    `opt-signed-nullable-sum-not-presence`), whose code is gone. Division by ±0 (#23) and SIGN
    (#24), decided 2026-12-10, have must-kill mutants (`expr-divide-by-negative-zero`,
    `typed-expr-divide-by-negative-zero`, `expr-sign-nan-is-zero`, `fn-sign-decimal-unscaled`).
    So does the three-argument REGEXP_REPLACE, decided the same day: ten `regexp-replace-*`
    mutants and three `rewriter-*-drops-function-dialect` in `sql.toml` (each dialect's match rule,
    the resolver's stamp, the build's dispatch, Rust's replacement and empty-match rules, no empty
    match inside a surrogate pair in either dialect, and the optimizer keeping the stamp through
    column remapping and both filter pushdowns).
  - *Cost.* About 16 minutes locally for the whole list (M4); CI budget 130 minutes.
- **Done when:** the nightly runs complete thousands of random programs per type family,
  across all three oracles, with zero unexplained differences.

## Phase 2: durable state you can trust

- **Content checksums.**
  - Add a per-block or per-page checksum (XxHash3 or CRC32C) to every trace block, spill
    run, journal record and manifest.
  - Verify on restore and on lazy load. A mismatch fails loudly, naming the file and
    offset. It is never decoded.
  - Add a `verify` command that scans a checkpoint directory offline.
  - A/B the cost on restore with the existing restore harness; checksums should be
    close to free next to decode.
  - **Decided and done (2026-12-10).** The details are in persistence.md, "Content checksums".
    - *Inventory.* Every byte range a checkpoint, a WAL or a spill writes, found by grepping every
      write and ranged-read site rather than from a list: run files (trace runs, step-spill runs,
      compaction output), block-set manifests, stream-layout op files, `runs.txt`, serial and
      worker `manifest.json`, `parallel.json`, `current.txt`, tick-journal files, WAL manifest and
      segment files, spine spill files. Blocks are read in three places (two in `RunReader`, one in
      `LazyTraceBlock`), and all three check before they copy or decompress.
    - *Algorithm.* XxHash3-64, seeded so a checksum never equals a schema or plan fingerprint.
      Feldera uses a 32-bit CRC32C per block; we keep its per-block granularity. XxHash3 is
      already a dependency (System.IO.Hashing), vectorizes, and gives 64 bits. Checksums cover the
      stored bytes (after compression), so a check never decompresses damaged input.
    - *Format.* Run format 6 (`DBSPRUN2`): a checksum per block in the footer index, header and tail
      checksums in the footer, the footer's own in a 24-byte trailer; blocks must tile the file.
      Small files are *sealed* with a last `xxh3:` line. Each parent records its children's
      checksums: the pointer its marker's, `parallel.json` each worker manifest's, a manifest every
      file of its directory.
    - *Old checkpoints are refused*, not read unchecked (decided with Curt): every format bumped
      (manifest 7, parallel 4, run 6, block set 3, journal 2, WAL manifest 3), and a pre-checksum
      store starts from empty state with a message saying why.
    - *Deviation from the first proposal.* `runs.txt` does not record each run's footer checksum:
      run paths are written once and never reused, and every byte of a run checks itself, so the
      cross-reference would only repeat the run's own check.
    - *Lazy reads fail the step.* Under lazy restore a cold block is checked when a step first reads
      it, and the step fails with `CorruptStateException` (a worker's error, under parallel), not a
      background-thread crash. A background compaction that finds damage fails the next checkpoint.
    - *`verify`.* `DbspNet.Server verify <dir> [--quick]` (`CheckpointVerifier`), in the server binary:
      every committed snapshot (serial or parallel), journal and WAL, checksums and cross-references,
      no compile. Exit 0 / 1 / 2.
    - *Gate.* `ChecksumCorruptionTests` flips bits in real checkpoints (seven configurations: serial and
      parallel, run and stream layouts, uncompressed runs, restore and re-shard), journals, WALs and spill files. Every
      flip is flagged by verify, and is either refused with an error naming the file or provably
      harmless (a block no later tick read, which verify flagged). 150 flips per configuration in PR
      CI; the nightly `corruption` job runs 5,000 (35,000 in all, about 4 minutes on the runners; on
      its first run every flip was flagged, 33,553 refused and 1,447 in blocks no later tick read). One finding: a
      seal's hex digits were parsed case-insensitively, so a flip of the case bit went unseen; the
      parser now takes only the lowercase form it writes. 37 must-kill mutants in
      `tests/mutants/checksums.toml` (skipped checks, wrong ranges, a wrong offset in the error, a
      merge error swallowed or forgotten on retry, verify skipping a check), all killed: none is
      `equivalent` (a byte appended past the recorded length, and a re-sealed `parallel.json` the
      pointer did not record, each have a test). The spill sweep picks only files a state trace
      holds: under the forced bounded-memory env most spill files on disk are a delta's, or
      released and awaiting a sweep, and a flip there is never read.
    - *Cost.* TPC-DI SF=3 batch 1 (`IvmRestoreProfile`, M4, ServerGC,
      `CallCountingDelayMs=0`, 5 interleaved runs per arm, every restore digest-verified; medians,
      main `b287f16` → this branch):

      | | main | checksums |
      |---|--:|--:|
      | run layout: checkpoint | 5,756 ms | 5,812 ms (+1.0%) |
      | run layout: restore (lazy open) | 49 ms, 88 MiB | 52 ms, 92 MiB |
      | run layout: snapshot size | 1,458.5 MiB | 1,459.2 MiB |
      | stream layout: checkpoint | 20,016 ms | 19,781 ms |
      | stream layout: restore | 8,708 ms, 36,762 MiB | 5,827 ms, 36,857 MiB |
      | batch-1 ingest + step | ~30.0 s | ~30.0 s |

      The stream-layout restore is bimodal on both arms (about 5 s or about 9 s), so that row shows
      only that the extra pass is lost in the noise. Hashing 4.5 GiB is about 0.3 s of one core
      against a restore that allocates 36 GiB. The Nexmark B/ev gate is byte-identical. No knob: there
      is no cost to switch off.
- **Real-process crash loops.** In addition to the simulated file system, `kill -9` the
  process at random points during a step, a checkpoint, a spill and a compaction, then
  restart and compare with an oracle run. Also cover:
  - a full disk during a checkpoint and during a spill;
  - a read-only volume;
  - slow storage (fsync latency).
  - **Decided and done (2026-12-11).** The contract is in persistence.md, ["Crash
    recovery"](persistence.md#crash-recovery); how the loops run and replay is in ci.md, "Crash loops".
    - *Harness.* The test assembly's own entry point runs a child process (`crash-child <spec.json>`)
      over a store on disk; the parent launches one child after another over the same store and
      holds each to the contract. The child runs `CrashWorkload` (a join, a left join, a grouped
      aggregate, DISTINCT, TOP-K and three window views over three tables; a well-formed stream that
      is a function of the seed, one version of each table per batch so a restored tick names its
      batch) through a `ProgramRunner` with a `SnapshotCheckpointStore`, or a serial program under a
      `WalRecorder`. The oracle is the same stream run uninterrupted in the parent, with no store.
    - *Kill points.* One engine change: `LocalFileFaults`, an internal callback every local file
      mutation calls first (create, write, flush, close, rename, delete, small-file write, sync), null
      in production and not a setting (decided with Curt). The child classifies each mutation by
      path (checkpoint, journal, WAL, spill, compaction) and SIGKILLs itself just before the k-th of a
      category; a loop picks the category evenly among those its configuration writes, and k from a
      clean run's count scaled to the work left, so every kill point replays from (seed, category,
      k). A kill "during a step" is a kill in its spill: without spilling a step writes nothing a
      restart reads. The nightly also kills on a timer from the parent (in compute, in an fsync, in a
      restore), which replays only approximately.
    - *Checks, per launch.* The restore lands on a commit: no earlier than the last commit any launch
      reported, no later than the furthest tick any launch drained, at a batch boundary. A launch
      ends done, killed as planned, or (a full disk in a step's spill) failed as a full disk; any
      other error fails the loop. Every `verify` after a failure is clean. At the end the views equal
      the oracle's, the store verifies, and no dead child's spill directory is left. Each rule fails
      when undone (`CrashOracleTests`: a restart that skips the restore, a stray row after a correct
      restore, a restore ahead of every drained tick).
    - *Configurations (10).* Serial and parallel (W=2; two restart at W=2 or 3, one of them over
      snapshots, so a restart re-shards them); run and stream layouts; a snapshot every batch, the journal with a snapshot every 2
      or 3 batches, the journal alone; the WAL with a snapshot every 2 or 3; managed traces
      (`DBSPNET_TRACE_BLOCKS=off`); the forced bounded-memory settings (every run and every in-step
      delta spills). Background compaction only runs for managed traces: a blocked trace (the
      default) writes its own in-memory runs as its chain, folding a small delta run into the next,
      so `RunCompactor` never fires there. Not a bug, but it means the default configuration's
      compaction path is the managed one only.
    - *Faults.* Full disk: from the k-th mutation of a category every write fails with ENOSPC until
      the child frees space, in every category the configuration writes; a failed commit is retried
      in the same process, a failed step restarts. Read-only: a real chmod of the store before a
      commit, and a restart over a read-only store (the restore only reads and succeeds; the first
      commit fails; decided with Curt from what restore did). Slow storage: 25 ms per fsync with timer
      kills. A real full disk: the store and spill directory on a small volume filled but for 256
      KiB (`hdiutil` on macOS, a tmpfs under `sudo -n` on the Linux runners, skipped elsewhere).
    - *Found and fixed.* (1) The WAL's snapshot committed before its manifest recorded the segment
      just closed; a kill between the two left a snapshot ahead of every tick the WAL recorded, and
      the next open refused the store as another session's. The manifest is now rewritten first.
      (2) `RunStreamWriter.CreateAsync` left its file open when the run's first write (the Arrow
      header) failed; a local file holds an exclusive lock, so after a full disk during a parallel
      checkpoint the retry could not recreate the same run. It now closes the file.
      (`FailedWriteReleasesFileTests` pins it without a child process.) (3) Found by the PR's
      first nightly: the local store's listing walked the tree, then read each file's length, so a
      file a background prune deleted in between (an old snapshot's run, while `verify` or a restore
      listed the store) failed the whole listing with `FileNotFoundException`. A file gone by then
      is left out of the listing.
    - *Noted, not changed.* `verify` on a store whose first checkpoint failed reports "snapshot
      directories exist but nothing is committed" as a problem; a restart there correctly starts
      empty, and the loops treat it as nothing to check. *Changed since (#185):* the loops' final
      check did not, and failed a whole store when every snapshot of a loop had been killed and the
      last child finished from the journal or the WAL. It is now a note when nothing can have been
      lost (docs/persistence.md, "Checking a store offline").
    - *Mutants.* `tests/mutants/crashloops.toml`, seven, all killed: the two fixes undone, a
      restart that skips the tick journal, a dead process's spill directory never swept, a
      snapshot's tick recorded before it is written, journal ticks dropped before they are appended,
      and a WAL retry that records a segment twice (killed by the corruption suite's WAL retry test,
      in its filter). The first run left the "tick recorded before written" mutant alive: a retried
      commit returned early with nothing written, and the next batch's commit covered it up. The
      disk-full test now stops every other child right after a retried commit, so the next restore
      must find what it reported.
    - *Cost.* PR CI: one seed per configuration, about 70 s of child processes in four test classes
      that run in parallel (a launch is 0.2–1 s). Nightly `crash-loops` (x64, arm64): 10 loops per
      configuration from a new seed, plus timer kills, split across five shards per arch
      (`DBSPNET_CRASH_SHARD`; docs/ci.md, "Crash loops").
    - *Windows (2026-12-20).* Left out at first (below), the loops now run on Windows too, locally; CI
      runs them on Linux only. Two harness rules were Unix-only. A kill is exit status 137 (SIGKILL) on
      Unix, but `Process.Kill()` on Windows, from the parent or the child, is TerminateProcess with exit
      code -1: the harness takes -1 as a kill there too. Giving the store its write access back (every
      harness's cleanup) was a chmod that threw on Windows, which failed every test that had a store;
      no store is ever made read-only there, so it now does nothing. The run that followed found one
      product defect: kept read handles (`LocalReadHandles`) shared their files for reading only, so a
      clean exit could not delete its spill directory, and the forced-spill configurations reported
      "spill directories left behind". Fixed in persistence.md, ["Open read
      handles"](persistence.md#open-read-handles). Everything runs on Windows except what needs Unix,
      which returns at once and passes: the read-only store (a chmod, 12 cases), the real full disk (no
      small-volume recipe there; it prints that it skipped), and the cgroup tests (Linux, and only with
      `DBSPNET_CGROUP_TESTS=on`). The memory-limit tests (`MemoryLimitTests`, a real out-of-memory under
      `DOTNET_GCHeapHardLimit`; design-memory-limits.md §6.5) need no cgroup, and passed on Windows at the
      limits sized on macOS and Linux. Mutants, run on Windows: -1 not taken as a kill (killed by
      `Kill_AtTheCheckpointMarker_RestartReportsIt`), and the cleanup's chmod run on Windows (killed by
      `CrashOracleTests`; it fails every test with a store).
    - *Left out* (agreed): power loss with real processes (needs a VM; the simulated tests cover it),
      exactly-once sink output (the next item), the HTTP server, real slow devices (dm-delay needs
      root), Windows (until 2026-12-20, above), and a per-operator state digest (a wrong restored state
      the views never show stays unseen, as in the chaos oracle).
- **Format compatibility.**
  - Keep a checked-in corpus of golden checkpoints, one per release, and test that each
    restores and continues in every later version.
  - Write down the policy: which versions we read, what we migrate, and when we drop
    support. The format versions are already there; this pins the promise.
  - **Decided and done (2026-12-11).** The policy and the corpus are in persistence.md,
    ["Format compatibility"](persistence.md#format-compatibility).
    - *Keyed by generation, not release.* There are no tagged releases yet, so an entry is keyed by
      the six format versions it was written at (`m7-p4-r6-b3-j2-w3`).
    - *Policy (decided with Curt; replaced 2026-12-21 by issue #105: a release stamp, a fingerprint of
      the whole plan, and an explicit `migrate`, one release at a time; see persistence.md).* Until the first tagged release a build reads each format only at
      the version it writes; each break is a version bump plus a new generation, and the older
      generations' entries that use the bumped format become refusal tests (the rest keep
      restoring). From the first tagged release, release N reads N−1's generation too and migrates
      it at its next checkpoint. A refusal still fails the deploy; nothing is
      discarded automatically. The same SQL compiling to a different plan is a break too, and the
      corpus catches it (to be revisited if checkpoints come to store their plans).
    - *Corpus.* Ten entries per generation (serial and parallel; run and stream layouts; zstd, LZ4 and
      uncompressed runs; an incremental chain across two snapshots; window block sets; a tick
      journal; a WAL), about 360 KiB, byte-identical when rewritten. Each restores and continues to
      an oracle run of the same recipe and passes `verify`; parallel entries also re-shard.
    - *A real old generation.* `m6-p3-r5-b2-j1-w2` was written by the same recipe on `b287f16`, the
      build before content checksums (and restores and continues there). The current build refuses
      every entry, and every versioned file of it by its own format's reader. That found one gap:
      an old block set was reported as damage ("no checksum line") instead of being refused for its
      version, contrary to persistence.md; it is now refused like the others.
    - *Damage is not age* (from review). The block-set reader refused a file "for its age" when its
      seal failed and its version field read as older, so one flipped bit in a sealed block set's
      version was reported as an old checkpoint to discard, not as damage. Only a block set with no
      checksum line is now taken for old. The JSON formats were already safe (a sealed file is not
      JSON, so its version is never sniffed); a test flips each sealed format's version bit.
    - *Per format, not per generation* (from review). Expectations follow each file's format version,
      not a whole-generation flag, so a journal-only bump does not demand that unchanged snapshots be
      refused; the per-file probes call each reader's version check as production does. Retiring each
      format's version was tried against the corpus, one at a time.
    - *Guard.* A test fails unless a generation exists for exactly the versions this build writes,
      so a version cannot move without a generation (`scripts/regen-checkpoint-corpus.sh`).
    - *Mutants.* 23 in `tests/mutants/compat.toml`: each version bumped with no generation; symmetric
      format changes that every round-trip test passes (the seal tag, the checksum seed, the run and
      block-set magic, a manifest property name, the journal's `ticks` property name, the WAL segment name);
      each old-version refusal dropped; the block set's refusal also taking a sealed file whose version
      field is damaged for old; the JSON formats' version sniff reading a sealed file; a timestamp in the manifest. All 23 killed.
- **Exactly-once end to end.**
  - Connector offsets (Delta versions) must commit atomically with the checkpoint.
  - A crash between output write and checkpoint must neither lose nor duplicate output.
  - Test it with the Delta connector against an oracle.
  - **Done (2026-12-12).** Design and as-built notes in design-connectors.md,
    ["Exactly-once"](design-connectors.md#exactly-once--the-crux-of-framework-first); the contract in
    persistence.md, ["Crash recovery"](persistence.md#crash-recovery).
    - *Survey.* Offsets already committed with the state: in the snapshot manifest (serial) or
      `parallel.json`, and per tick in the journal, which replay checks. Outputs are written before
      the checkpoint in every runner, so nothing could be lost. Truncate and Incremental sinks were
      already idempotent (tested now: a crash at the snapshot, then a batch, equals the view). The
      changelog was at-least-once: it lived only in `PipelineRunner`, a re-run tick was appended
      again, a change of weight ±2 was written as one row, and the tick a version lands on after a
      restart depends on what each source has then, so "(appId, tick)" dedup would have lost
      changes. Failing tests showed each before the fix.
    - *engineered-wood* 0.4.0 already has Delta's `txn` action (`RequireAppTransaction` with
      `Absent`/`NotApplied`/`Exactly` preconditions, `IsAppTransactionApplied`); no upstream change.
      Feldera's own Delta output is not fault tolerant; its fault-tolerant Kafka output keys dedup on
      the journaled transaction id, the shape used here.
    - *Decided with Curt.* (1) `PipelineRunner` refuses non-Truncate outputs; changelog is
      `ProgramRunner`'s. (2) A changelog output makes the runner journal every batch, before the
      write, whatever the policy; no new setting. (3) The server keeps Truncate/Incremental only.
      (4) The multiplicity bug is fixed here (one row per changed copy).
    - *Built.* Each changelog batch is one Delta commit with `txn(appId, batch id)`, guarded by
      `Exactly(last id seen)`; a restore asks each sink for its last id and writes again, under the
      first id, each journaled batch it lacks (cut where the journal's batches end: merging two would
      cancel an insert against a delete). A fresh start truncates the changelog, before the first
      journal append. A checkpoint over unwritten changelog changes (replayed batches included) is
      refused.
    - *Tests.* `ExactlyOnceWindowTests`: in-process crashes before and after the write and at the
      snapshot, both policies, uneven source availability, a replayed batch followed by new data,
      two crashes in a row, copies of a row, a fresh start, the sink's dedup and its commit guard
      against a second writer. Crash loops: two Delta configurations (serial, snapshot every batch;
      W=2, journal + snapshot every 2) with Delta sources and Truncate, Incremental and Changelog
      Delta sinks, killed in sink data files and log commits too, in every crash-loop test (kills,
      full disk, slow and read-only storage); the final sinks must equal an uninterrupted run's,
      whose changelog is first checked to add up to its truncate sink. The loops found that the
      merged replay batch was wrong before any test did.
    - *Mutants.* 15 in `tests/mutants/exactlyonce.toml`.
    - *Left out.* Power loss (engineered-wood does not fsync a commit), object stores, two writers
      under one app id beyond the commit guard, a source vacuumed past the checkpoint (replay fails
      with an error), and a failed write the process survives (an Incremental sink's position index
      was not rolled back; fixed in Phase 3, fail-stop: the sink forgets it and is rewritten whole).
- **Done when:** a crash anywhere recovers to an oracle-equal state, a corrupted file
  is detected rather than read, and golden checkpoints from a previous version restore.

## Phase 3: failure semantics and resource limits

This phase defines what the engine does when something goes wrong. It is part of the
hosting boundary, so it's needed whether we end up standalone or embedded.

- **Fail-stop plus restore.**
  - A step that throws marks the circuit *poisoned*. Further steps refuse until the host
    restores from the last checkpoint and replays input from the recorded offsets.
  - Make that one runner operation (`Recover()`) with one tested code path.
  - Test it by injecting exceptions into every operator kind, both serial and parallel
    (worker k throws at tick t).
  - **Done (2026-12-12).**
    - *Survey (before).* After a step threw: a serial `ProgramRunner` (and a W=1 parallel one)
      took the next batch and its checkpoint on the half-stepped state, and served wrong views;
      W>1 already refused (the parallel circuit marked itself faulted), but the runner did not know.
      `PipelineRunner` and `WalRecorder` stepped on (the WAL also recorded the next tick, and
      snapshotted). The server resumed. An Incremental write that threw lost its pending change, and
      the Delta sink's position index (left unrolled-back by #39) kept rows no commit names. Spill
      files of the abandoned step are swept by the run leases like a dead process's.
    - *Feldera* (`../feldera`, the adopt-Feldera policy): any worker error or panic kills the
      runtime; later commands get `Terminated`; the pipeline goes to `Failed` and stops. No
      in-process recovery and no automatic restart: a restart restores the checkpoint and replays
      the journal, which holds the failed step's input. Checkpoint failures are not fatal.
    - *Decisions.* (1) Poison in both places: `RootCircuit`/`ParallelCircuit` (refuse step and
      snapshot, `DbspPoisonedException` with the fault inside) and each runner. (2) `RecoverAsync`
      rebuilds the program from its remembered compile inputs (`SqlProgram` keeps them; a
      plan-compiled program is not recoverable in place). (3) A failed output write does not poison:
      Incremental writes are retried as first writes (`IOutputConnector` contract, `ResetAsync`).
      (4) `RecoverAsync` on `ProgramRunner` and `DbspNetEngine` only; `PipelineRunner` and
      `WalRecorder` are fail-stop only. (5) The WAL keeps the failed tick and replays it on reopen,
      as Feldera's journal does. (6) `POST /recover`, explicit; a poisoned engine answers 409.
      No new setting.
    - *Built.* As decided; the contract is in docs/persistence.md, "Crash recovery". A test hook
      (`StepFaults`, internal, null in production) throws before any operator, or inside an
      exchange wait, of any worker's circuit at any tick.
    - *Tests.* `FailStopTests`: each runner's refusal of every call after a fault, then recovery to
      the oracle, serial and W=1/2/3 under each checkpoint policy (a fault inside an exchange
      included), the old program released, a failed restore or recovery retried, a failed read vs a
      failed push, the WAL's replay of the failed tick, the server's 409 then `/recover`, Incremental
      and Delta write failures, a replayed changelog batch. `StepFaultInjectionTests`: a fault before
      the first operator of each kind the compiler builds (and in each exchange wait at W=2), at
      W=1 and 2, in flat, spine, blocks and forced-spill families, each recovered and run to the
      end against a serial oracle; a coverage guard fails when a new operator kind has no case and
      no written exemption. Data errors (division by zero, a failed cast, a two-row scalar subquery)
      fail identically after each recovery and never advance. Crash loops
      (`CrashStepFaultTests`): a seeded step fault recovered in process, with a seeded kill on every
      other launch, in every runner configuration; each recovery is held to the restore bounds.
    - *Mutants.* 33 in `tests/mutants/failstop.toml`.
    - *Left out.* Hang detection, memory limits and the data-error policy (their own items below);
      automatic recovery; in-place recovery for `PipelineRunner`, `WalRecorder` and plan-compiled
      programs; ambient compile modes set per call (an `AsyncLocal` trace-blocks scope) are not
      captured by the rebuild, which uses the process's settings.
- **Per-error data policy.** For each data error, choose between a SQL error, NULL (only
  where SQL or Feldera semantics say so), or an **error/dead-letter output** that carries
  the offending row and the reason. Test each one at the ingest boundary and inside
  expressions. Errors to cover:
  - integer and decimal overflow;
  - division by zero;
  - failed casts;
  - invalid UTF-8;
  - out-of-range dates;
  - malformed JSON.
  - **Done.** Survey, table and design in [design-data-errors.md](design-data-errors.md),
    decided 2026-12-13: expressions stay fail-stop (as Feldera) but every error is clean; ingest
    row errors are quarantined to a built-in `error_view` (`DBSPNET_INGEST_ERRORS=reject` opts
    out); three PRs.
    - *PR 1, expressions: built.* Temporal range checks, checked SMALLINT/TINYINT casts, exact
      BIGINT and DECIMAL SUM checked on their result, DECIMAL rounding that carries, JSON and regex
      as `FormatException`, Feldera's strict integer-text cast, `SAFE_CAST` and `DIV_NULL`. The
      gate (`DataErrors_EndInAValueOrOneCleanError`, boundary-value families, PR CI + nightly) also
      found a typed `TRY_CAST` compile failure and AVG-of-integer drift, fixed (snapshot manifest
      8). Details in design-data-errors.md, "Built".
    - *PR 2, ingest clean: built.* Clean rejections for wrong Arrow types, range and value checks
      at ingest on every path, atomic `ReadArrowStream`, and no poison on a pre-push rejection
      (the ingest family of the gate).
    - *PR 3, `error_view`: built.* The built-in `error_view` (Feldera's three columns) in every
      program that reads it, and an `Errors` delta on every single query. Quarantine by default:
      a push's good rows go in and each bad row is an `error_view` row (code and text; JSON of the
      row, its weight, source, offset and position), on every ingest path, the parallel decode
      included; batch errors still fail the batch. LATENESS-dropped rows are `error_view` rows too.
      The policy rides in every snapshot and a restore under the other is refused; replay and
      recovery log each error row once. `/stats` gains per-table `ingestErrors`, `lateRows` and the
      last message; the log is rate-limited as Feldera's. 0 B/ev on the good path. The gate runs
      the ingest family under both policies. Details in design-data-errors.md, "Built".
    - *#49, weight and count arithmetic: built.* Weight and count sums are exact (`Int128`) and
      narrowed once, so a total that fits doesn't depend on row order and one that doesn't is one
      clean `OverflowException`. This covers aggregate counts, group and delta sums, the Core totals,
      delta builders (a refused add is retried at `Build`), join weight products, blocked-run merges
      and emptiness tests. Rules: a group's weight (its COUNT(\*)) and every weight the plan holds
      must fit; a parallel or blocked view raises a row's overflow when read. A recorded deviation:
      Feldera's i64 weights wrap. The gate (`WeightArithmetic_DoesNotDependOnRowOrder`, PR CI +
      nightly) permutes every push of heavy-weight signed streams. The two-operand key merges and
      positions are in #55. Details in design-data-errors.md, "Built".
- **Schema drift at ingest.** Cover these cases at the connector:
  - a column added, removed or retyped upstream;
  - a nullability change;
  - a Parquet file with unexpected encodings or a corrupt page.

  Each case is either coerced under the declared schema (connector design decision 2) or
  fails the tick with a clear error. It must never read a corrupt value.
- **Memory limits.** Under a hard container limit the engine must either stay inside the
  budget by spilling or fail cleanly with a "memory budget exceeded" error that names the
  largest operators. It must never be OOM-killed mid-checkpoint. Validate at TPC-DI SF100
  and on the extended TPC-DS cases in issue #2.
  - **Surveyed and decided (2026-12-17; D9, SF100 validation, open).** Survey, Feldera and proposed decisions in
    [design-memory-limits.md](design-memory-limits.md). In short: a managed OOM already
    poisons a step but names nothing; nothing models a container kill; a kill mid-checkpoint
    is safe on disk but can loop silently; Feldera has no memory error at all.
  - **PR 1 built (2026-12-18): D1, D3, D4.** An out-of-memory in a step, a checkpoint or a restore is
    `DbspMemoryBudgetException`, with a report naming each worker's operator in flight and the largest
    operators by a cheap resident-bytes estimate (also in `OperatorStat` and `/stats`); it poisons
    like any step fault, a checkpoint's included. Sites and choices in design-memory-limits.md §6.
  - **PR 2 built (2026-12-18): D2, D5 and the output-write budget error.** A startup warning when an
    explicit heap limit is above 85% of the cgroup's `memory.max`; inside a cgroup, each native view
    build first checks that the view fits the free room with a margin, else builds managed. An
    out-of-memory in an output write is the budget error with phase `OutputWrite`, and does not
    poison. Checkpoint and restore markers, with leftovers reported (cause unknown) and counted in
    `/stats`. Sites, knobs and choices in design-memory-limits.md §6.4.
  - **PR 3 built (2026-12-19): D8's tests.** A real out-of-memory (no injection) under
    `DOTNET_GCHeapHardLimit` in crash children, in a step (W=1 and W=2), a checkpoint and a restore, each
    held to the phase's budget error naming an operator, poisoned, then recovered under a larger limit to
    the oracle. In PR CI on both Linux arches, a 1 GiB `systemd-run` scope: the gate (default heap limit,
    bounded-memory mode, workloads too big for the heap) must end in completion or a budget error, never a
    kernel kill; a deliberate kill mid-checkpoint (heap limit above the cgroup) recovers and reports the D5
    marker once. 40 mutants in `tests/mutants/memory.toml`. The cgroup probe is retired. Sizing and the run
    of record in design-memory-limits.md §6.5. D9 (SF100 and container validation) stays open.
- **Hang detection.** Add a watchdog on parallel steps: if an exchange barrier or a
  worker makes no progress for N seconds, dump each worker's current operator and fail
  the step. That routes it into fail-stop.
  - **Done (2026-12-12).**
    - *Survey (before).* A serial step (and W=1, which runs inline) has no rendezvous, so it can only
      hang in an operator that does not return: a synchronous wait on storage (cold-tail and spine
      reads, block reads, spill writes, a run writer waiting on its compression, a background decode)
      or a bug. Recursion is bounded (the fixpoint throws) and never parallel. The WAL writes each
      tick's input on the caller's thread. At W>1 every rendezvous waited without a timeout: the
      exchanges (six operators, and a global rank's three) and a data-parallel job's phase sync were
      released only when a peer *threw*, so a peer that never arrived, or arrived at a different
      rendezvous, stranded the rest; the controller's go/done waits had no token. `Dispose` joined
      every worker with no timeout, and `RecoverAsync` disposes first, so even a detected hang could
      not have been recovered. In the server a hung batch kept `/resume`, `/deploy` and `/recover`
      refused for ever, and `/stats` said only that a batch was running. A process-wide lock held
      across I/O on the step path, which would stop a fresh program too: none (the block cache's and
      read handles' gates are short; the compaction slots are background only).
    - *Feldera* (`../feldera`): no hang detection. The controller waits for every worker's reply
      with crossbeam `select()` and no timeout (`dbsp_handle.rs`), which handles a panicking worker
      (its channel disconnects) but blocks for ever on one that does not return; in-process exchange
      waits on `Notify` with no timeout; `/dump_profile` queues behind the step; `kill` joins with no
      timeout. There is no step-timeout setting; the only way out of a hang is killing the process.
    - *Decisions.* (1) A deadlock detector, always on, no setting: every worker waits, at rendezvous
      that are not all the same one. A stall detector behind `DBSPNET_STALL_TIMEOUT_SECS`, unset (off)
      by default as in Feldera: at operator granularity a long operator (the bulk tick, skew, a large
      heap's gen-2 GC, slow spill) looks exactly like a stall, so any default is a guess. (2) Serial and
      W=1: progress and dump only, never failed (the caller's own thread is the stuck one; stepping on
      a separate thread would cost every tick a handoff). (3) The server gets no "abandon" recovery: an
      undetected hang is a process restart, which lands on the last commit. (4) A stalled worker's
      thread is abandoned and leaks its replica (about 1/W of the state) until it returns; counted, no
      cap.
    - *Built.* Each circuit (each replica, at W>1) keeps its place in the step (`WorkerProgress`):
      the operator it steps, written at every operator boundary, and the rendezvous it waits at
      (exchange, phase sync, or "done"), written around every wait. No allocation: w1profile's B/ev is
      byte-identical on all ten queries. The controlling thread waits for "done" in slices of 100 ms
      and, between slices, looks at every worker (`HangWatch`):
      - a *deadlock* is every worker in a live wait (its barrier has not moved on since it arrived)
        and not all at one barrier; it fails at once, with no timeout. The workers are read one after
        another, so the rule reads them twice and requires every one unchanged and still live the
        second time: otherwise an exchange that completed between two reads (worker 0 read in it,
        worker 1 read at "done" after it) would look like a deadlock. The abort releases the waiters,
        and the step fails. (A wait that another process can end gives no verdict: docs/design-distributed.md, D10. In
        a single process there is none.)
      - a *stall* (with the timeout set) is a worker, not waiting, whose progress has not moved for the
        timeout. The timeout runs from its last progress, or from the last look that saw it waiting if that
        is later: a worker just released from a long wait has not run yet. The version is read
        again last, since a worker can leave its wait between the two reads (the first hang's abort releases
        them all, just as the watch looks again). It is abandoned: the hang watch and the worker race to claim its status, so an
        abandoned worker never touches the parallel driver's shared state again (at most it finishes
        what it was in on its own replica, until its next rendezvous throws), and it leaves the "done"
        barrier. The abort releases its peers, and the step fails without it. The watch goes on looking
        for stalls after a first hang, until "done" completes: a worker still running then may yet stop
        in an operator, where the abort cannot reach it, and is abandoned the same way.
      - *pressure relief* inside a wait (a worker waiting under High pressure freezes, and so spills,
        between wait slices, §5.28 of docs/design-bounded-memory.md) is work, not waiting: the worker
        is recorded as running while it relieves, so a spill that blocks is a stall like any other. At
        "done" it is running again for the duration, so it can be abandoned there too; one abandoned
        meanwhile does not wait again.

      Either throws `DbspHangException` (in the `AggregateException` a parallel step throws), whose
      message is the dump: the verdict, then each worker's tick, operator (kind and view) and where it
      waits, with how long it has been there; also written to stderr. The circuit is poisoned, so the
      runners and the server route it through fail-stop unchanged: 409 until `POST /recover`.
      `Dispose` does not wake or join an abandoned worker; it drops the other replicas, their operators,
      and every handle built for them (inputs, outputs, integrated views, which hollow out), so the
      thread keeps only its own replica's state. A data-parallel job's closure on the stuck thread's
      stack can hold every replica's handles: an ingest's holds the input handles, each holding its
      circuit; an output's row count holds the integrated views, each holding its operator. An
      abandoned worker that returns drops its own replica's state the same way before it exits, so a
      second abandoned worker still stuck holding every replica's handles keeps only its own. A worker that returns after being abandoned exits at once (a disposed barrier
      or the cancelled abort is all it can meet), and stops counting. `ProgramRunner.Progress` and the
      server's `/stats` (`progress`, `abandonedWorkers`) show every worker's place at any time, during a
      step too, serial included: that is what makes a serial hang visible. `/stats` leaves the output
      row counts out while a batch runs: a parallel output's first count runs a job on the workers,
      which would overwrite the job of a step in flight (or hung).
    - *Tests.* `HangDetectionTests`: a deadlock (a worker leaves its step inside an exchange) fails at
      once with the dump and recovers to the oracle at W=2 and 3 under each checkpoint policy; a stall
      (blocked before an operator, or inside an exchange) is abandoned and recovered, released before or
      after the dispose; without a timeout a stalled worker is waited for; a second stall after the first
      hang is abandoned too; a worker that leaves its wait as the watch looks, or was just released from a
      wait longer than the timeout, is not a stall (`WaitPointTests`); a spill that blocks in pressure relief, inside an exchange or at "done", is
      a stall; the deadlock rule's second pass (a wait that changed between passes is no deadlock); an
      abandoned worker keeps only its own replica alive (the others are collected while it runs), from
      a step or from a data-parallel job whose closure holds every replica's input handles or views; a phase-sync
      deadlock fails a data-parallel job; a blocked serial step shows its operator and tick in `Progress`; the server's
      409, `/stats` and `/recover`. `StepFaultInjectionTests`: a deadlock and a stall at every exchange
      kind each case builds (a global rank included), at W=2 (and 3 for two cases), in the flat, spine,
      blocks and forced-spill families, each recovered and run to the end against a serial oracle. No
      test waits for wall time to pass: a deadlock needs no clock, and a stall's clock (`HangWatch.Now`)
      is the test's, moved only once the stuck worker's peers are all waiting. Every await that a broken
      detector would leave hanging is bounded, so a mutant fails rather than hangs. The injection hook
      (`StepFaults`) gained a phase-sync point, a relief point and `SkipRest` (a worker leaves its step or job as if it
      had finished); a hook that blocks is a stuck worker.
    - *Mutants.* In `tests/mutants/hang.toml`.
    - *Left out.* A stall in a serial or W=1 step is shown, never failed (decision 2); cancelling a
      user's long step; recovering the server from an undetected hang without a restart. A worker
      that never returns keeps its replica's state, and any spill files it goes on writing (swept by
      the pid lease when the process exits), for the life of the process.
- **Compiler limits.** Fuzz the parser and compiler with deep nesting, huge IN-lists,
  wide rows and many views. Put bounds on recursion depth, compile time and memory. The
  flat-AST rule for variadic syntax is the precedent.
- **Done when:** every injected fault ends in either a clean recovery or a clear error,
  and none ends in a hang, a crash or a wrong answer.

## Phase 4a: the hosting boundary (needed in both deployment shapes)

- **One engine API.** Every host, our server or someone else's, uses the same small API:
  - compile/deploy;
  - push input batches;
  - step;
  - read output;
  - checkpoint and restore;
  - pause and resume;
  - recover;
  - stats;
  - shutdown.

  Make it async and cancellable. Exceptions should form a small typed hierarchy
  (`DbspCompileException`, `DbspDataException`, `DbspResourceException`,
  `DbspPoisonedException`). Version the API and treat it as public.

  Decide how a distributed cluster appears behind this API before freezing it: as one
  engine fronted by a coordinator, or as one engine per process
  ([design-distributed.md](design-distributed.md), D2).
- **Lifecycle.**
  - Real pause/resume.
  - Graceful shutdown that finishes or aborts the current step, then takes a final
    checkpoint.
  - Readiness and liveness that report real engine state: restoring, ready, poisoned,
    over budget.
- **Telemetry.**
  - Export the existing per-operator stats and step metrics through
    `System.Diagnostics.Metrics` and OpenTelemetry, so either host shape can collect them.
    Metrics: step latency, input lag, checkpoint age and duration, memory/residency and
    spill bytes, GC pause.
  - Structured logs (`ILogger`) carrying a tick id.
  - No `Console.WriteLine` in engine code.
- **Soak tests.** Run for days on small ticks with LATENESS GC, periodic checkpoints,
  restarts and reshards. Memory, checkpoint size and step time must stay flat. Watch
  object counts as well as bytes.
- **Runbooks.** Recover from poisoned state, restore from a corrupt checkpoint, reshard,
  upgrade across a format version, roll back.

## Phase 4b: standalone server only (defer until the shape is decided)

- Authentication, plus TLS or a documented TLS-terminating proxy.
- Request size limits and SQL and program validation at the edge.
- A versioned HTTP API, separate from the ivm-bench harness endpoints, which stay
  available for benchmarking.
- Container image hardening and a published supported-platform matrix.
- A Helm chart or compose reference deployment.

## Release engineering (alongside all phases)

- Semantic versioning, a changelog, and tagged releases with the checkpoint format
  version in the release notes.
- A supported-feature list generated from or reconciled with `docs/skipped.md`, so users
  know what's unsupported without reading source.
- A deprecation policy for supported settings and API members.

## Order and sizing

| phase | rough size | why this order |
|---|---|---|
| 0: CI, settings, input contract | 1–2 weeks | everything else needs a gate to stick |
| 1: correctness oracles | 3–4 weeks | silent wrong answers are the worst failure |
| 2: durable state | 2–3 weeks | corrupt state is the second worst, and it's persistent |
| 3: failure semantics, limits | 3–4 weeks | turns crashes and hangs into defined behaviour |
| 4a: hosting boundary, ops | 2–3 weeks | needed in either deployment shape |
| 4b: standalone server | when decided | depends on the deployment decision |

Phases 1 and 2 can overlap once CI exists. Within each phase, the first step is
whichever item produces a gate in CI; each item's "done when" is a test that runs every
night.

## First steps

1. Add `.github/workflows/ci.yml`: build and full suite on Linux x64 and arm64 on every
   push.
2. Add a nightly workflow: the forced suites, the B/ev gate and TPC-DI SF=3 gold.
3. Settings census: a script that lists every `DBSPNET_*`/`IVM_*` read site with its
   default, kept as the source table for the audit.
4. Widen the `RandomQuery` catalog to VARCHAR/DECIMAL/TIMESTAMP with NULLs, and add the
   W=1 ≡ W=N oracle.
