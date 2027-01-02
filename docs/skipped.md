# Skipped / deferred features

This file is a *living punch list* tracking features that exist in Feldera
but are out of scope for the DbspNet v1 prototype. New entries get added as
we hit deferred work during implementation. Each entry should cite the
Feldera counterpart so future work is cheap to pick up.

Legend:
- **P1** — essential next step once v1 lands (NULL-in-schema beyond columns,
  outer joins, subqueries).
- **P2** — valuable but can wait for a v2 rewrite.
- **P3** — parity work, lowest priority.

## SQL surface

### DDL
- **[P1]** `CREATE MATERIALIZED VIEW` — Feldera models this via view
  annotations; in DbspNet v1 every view is materialized.
- **[P2]** `CREATE INDEX` — Feldera's pipeline uses indexed Z-sets internally
  but indexes are not user-declared.
- **[P3]** Constraints beyond NOT NULL (UNIQUE, CHECK, FOREIGN KEY). Feldera
  has partial support.
- **[P3]** `ALTER TABLE` / `DROP TABLE` / `DROP VIEW` / `COMMENT ON`. The
  plan is built once from a complete source string; schema evolution
  isn't part of the model and would need a mutable catalog.

### DML and sessions

DbspNet is push-driven: data enters via `TableInput.Push`, and queries
are compiled once and stepped. The entries below are recognised neither
by the parser nor by the engine model. The ones marked *by design*
reflect that shape, not a backlog.

- *by design* — `INSERT` / `UPDATE` / `DELETE` / `MERGE` / `TRUNCATE`.
  Row mutation goes through `TableInput.Push(rows)` and weight-bearing
  retractions, not statement-level DML. Feldera matches this: SQL is
  view-definition only, with mutation through the connector layer.
- *by design* — `BEGIN` / `COMMIT` / `ROLLBACK` / savepoints / isolation
  levels. Each `Step()` is the atomic unit; there is no client-visible
  transaction surface.
- **[P2]** Bind parameters (`?`, `@name`, `$1`). Literals are baked into
  the plan today; parameterised compilation would need a parameter-slot
  AST node and a re-plan-with-bindings API.
- **[P3]** `EXPLAIN`. The plan is reachable via the in-process API; no
  SQL surface for it.
- **[P2]** `SELECT` without `FROM` (`SELECT 1 + 2`). Calcite, and so
  Feldera, read it as a one-row `VALUES`. The sqllogictest harness
  rewrites it to read a one-row table (`SltDialect.FromOneRow`), so the
  corpus runs it; the parser still expects `FROM`.

### Query constructs
- `IN (subquery)` / `EXISTS` / `NOT EXISTS` — **implemented** for the
  **uncorrelated** form. `IN (subquery)` lifts to a `SemiJoinPlan` at the
  top-level conjunct of WHERE (compiles to `Distinct(sq) ⋈ outer`).
  `EXISTS (sq)` desugars at parse time to
  `COALESCE((SELECT COUNT(*) FROM (sq)), 0) > 0`, which rides on the
  existing scalar-subquery + COALESCE + comparison machinery; `NOT EXISTS`
  falls out via the unary-NOT arm. `NOT IN (subquery)` is **implemented**
  too — anti-semi-join plus full three-valued NULL handling; see the
  correlated-subquery bullet below, which covers the uncorrelated form via
  the same machinery.
- Correlated subqueries — **implemented** across all four shapes: `IN
  (subquery)`, `EXISTS (subquery)`, scalar subquery, and the
  anti-semi-join forms `NOT IN (subquery)` + correlated `NOT EXISTS`.
  When every outer column the subquery reads is equated with one of its
  own in its WHERE (`outer.col = inner.col`), the resolver decorrelates
  by lifting the correlation predicate out of the inner WHERE, projecting
  the inner correlation column into the subquery schema, and emitting one
  of (any other subquery takes the same joins, but is evaluated for the
  outer rows' values: next bullet):
    - `SemiJoinPlan(IsAnti=false)` for `IN` / `EXISTS` (multi-key
      with probe + correlation columns for `IN`; correlation-only
      for `EXISTS`).
    - `SemiJoinPlan(IsAnti=true)` for `NOT IN` / correlated
      `NOT EXISTS`. The compiler emits this as
      `outer − SemiJoin(outer, sq)` via the existing
      `builder.Difference` Z-set subtraction.
    - `CorrelatedScalarSubqueryJoinPlan` for correlated scalar (the
      inner aggregate's GROUP BY is augmented with correlation
      columns; multi-column-key LEFT JOIN appends the scalar value,
      and to an outer row no inner row matches, also one whose key is
      NULL, the subquery's value over no rows: the scalar over the
      aggregate's empty-set row, COUNT 0 and the rest NULL, or NULL
      when the subquery groups by a key of its own. Before 2026-12-21
      it appended NULL there, so `(SELECT COUNT(*) …) = 0` dropped the
      rows it should keep, the decorrelation "COUNT bug"; the batch
      oracle did the same).
      The value is a joined column, so it is computed for every outer
      row, matched or not, even when a `CASE` around the subquery never
      reads it. `CASE WHEN a.k = 1 THEN (SELECT 100 / COUNT(*) FROM b
      WHERE b.k = a.k) END` therefore fails the step on an unmatched row
      the `CASE` excludes; guard inside the subquery instead:
      `100 / NULLIF(COUNT(*), 0)`. It is not computed for a key no outer
      row has: the subquery has a group for every key of `b`, and until
      2026-12-28 such a group's `100 / COUNT(b.x)` failed the step (#183).
      An error in the aggregate itself still does, wherever the group is:
      in its argument (`SUM(6 / b.x)`), or a SUM past its range.
  All shapes share the `OuterScope` a subquery is resolved in, the
  `ResolvedCorrelationRef` expression node, and
  `TryMatchEquiCorrelation` / `FindAllCorrelations` helpers. The scope
  holds the columns of every enclosing query, the nearest first, so a
  name is looked up level by level and a nearer one hides one further
  out; the join is with the rows of the query around the subquery, for
  which a read further out is one of its own. `NOT IN`
  covers the full SQL three-valued logic: over a (per-correlation-group)
  subquery with no rows every outer row stays; otherwise a NULL probe
  drops the row, and a NULL in the subquery drops the outer rows that
  don't match. Implementation: one hidden status column (no rows / no
  NULL / a NULL, from `COUNT(*)` and `COUNT(value)`) layered via
  `CorrelatedScalarSubqueryJoinPlan` (or `ScalarSubqueryJoinPlan` when
  uncorrelated) and filtered on before the anti-semi-join
  (`LayerStatusAndFilter`).

  Non-WHERE positions (`IN` / `EXISTS` / `NOT IN` / `NOT EXISTS` in
  SELECT / HAVING / nested boolean, and an `IN` or a correlated `EXISTS`
  below WHERE's top-level AND, under OR / NOT / CASE; an uncorrelated
  `EXISTS` there stays the scalar `COUNT` above) ship as a separate per-row
  boolean shape: the resolver runs a pre-pass that lifts each such
  expression into a hidden per-correlation-group `COUNT(*)` column
  layered via `CorrelatedScalarSubqueryJoinPlan` (or
  `ScalarSubqueryJoinPlan` for uncorrelated EXISTS). For `IN`, the
  value column joins as an additional equi-key (so even uncorrelated
  `IN` lifts through the correlated path). Scalar resolution then
  rewrites the bound AST node to `COALESCE(count, 0) > 0` (or `= 0`
  when negated). Threading is via a single
  `IReadOnlyDictionary<Expression, ResolvedExpression>? preBound`
  parameter on `ResolveScalarExpression` /
  `ResolvePostAggregateExpression`.

  Nullable-operand `IN` / `NOT IN` in non-WHERE positions — **implemented**.
  When the probe or subquery column is nullable, the resolver also layers one
  hidden status of the subquery's rows per group (none / some, no NULL / some,
  with a NULL: `LayerSubqueryStatus`, which WHERE's `NOT IN` uses too) and
  `BuildBooleanSubqueryRef` emits the full SQL three-valued result as a
  `CASE`: `match>0 → TRUE`, empty
  group → `FALSE`, NULL probe (vs a non-empty group) or a NULL subquery
  value with no match → `NULL`, else `FALSE`; `NOT IN` is the three-valued
  negation.

- Correlated subqueries that read the outer row anywhere else — **implemented**
  (2026-12-27, #115 step 3; `Resolver.Decorrelation.cs`): in a comparison or an
  expression of the WHERE beside an equality, the select list, an aggregate's
  argument, GROUP BY, HAVING, the ON of a join, a derived table, a branch of a set
  operation, the left of an IN, and a subquery of its own, which may read
  any query around it; also a subquery with DISTINCT, GROUP BY or an aggregate
  above the correlation, and a scalar one without an aggregate. It is evaluated
  for the values the outer rows have: their distinct combinations, the *domain*,
  are joined to the subquery's rows where it reads them, and the result is joined
  back to the outer rows on them, NULL to NULL (Neumann and Kemper, "Unnesting
  Arbitrary Queries").
    - The join with the domain is on the equalities between an expression of the
      subquery's rows and one with an outer column. The subquery's state is that of the rows it
      joins, so a change of the outer rows touches only the rows of the values that come or go.
      Of tables without an equality between them (`FROM b, c WHERE b.g = a.g AND c.g = a.g`)
      the domain is joined to one that has an equality with it, and the others to the result.
    - Without an equality (`b.v < a.v`; #115 step 4, 2026-12-28) every value is compared with every
      row the subquery reads: the work and the pairs that pass are those of a join by hand on
      `b.v < a.v`, and a change of either side is compared with all of the other. The
      join has both sides as its state, not the pairs. On several workers the pairs are
      spread over all of them (`docs/design-structural-parallel.md` §9.7). Several tables that no
      equality links to each other either (`FROM b, c WHERE b.v < a.v AND c.v > a.v`) are joined to
      the values one after the other. All but the last of these joins are state: the
      pairs of values and rows of `b` that pass `b.v < a.v` are held, but never the pairs of `b` and `c`.
    - A conjunct of the subquery that may raise an error, which includes arithmetic and most functions,
      is evaluated for the rows of a value that the conjuncts in front of it leave. So the join with
      the domain holds the rows it drops, too.
    - The outer rows are read twice, for the join and for their values. A plan with
      state is computed once for both (a CTE named `$outer`); filters and
      projections over a table are done twice.
    - The conjuncts of the WHERE without a subquery go first, so the domain
      holds no value of a row they drop, and the rows are linked to a query
      further out before a subquery reads it. One that may raise an error stays
      where it was.
    - Only values that an outer row has are asked for: a scalar with a GROUP
      BY of a column that is not equated, or without an aggregate, fails the step when one of
      them has two rows, not when another has.
    - An aggregate without GROUP BY has a row over no rows too. As the scalar of
      an outer row it is added at the join, elsewhere (in an IN, an EXISTS or a derived table)
      as the domain less the values that have a group, an `EXCEPT` that takes no state of its own.
  Deferred, and refused by the name of the outer column:
    - **[P2]** `LIMIT` / `OFFSET` or a window function over the correlation. Both
      would have to be computed for each value apart. A bound in a derived
      table that does not refer to the outer row works.
    - **[P2]** An outer column in a CTE of the subquery's WITH, and on the side of
      an outer join that is filled up with NULLs or in its ON.
    - **[P2]** An aggregate whose argument reads outer columns only (`(SELECT
      MAX(a.v) FROM b …)`). In SQL that is an aggregate of the outer query.
- ~~**[P2]** DBSP-paper-faithful retraction propagation for recursive CTEs.~~
  **Done.** `WITH RECURSIVE` evaluation is fully incremental on both trace
  families. Insert ticks extend the preserved fixpoint `R` semi-naïvely (per-tick
  cost proportional to the newly-reachable output, not the full closure).
  Retraction ticks use Delete-and-Re-Derive: over-delete the R-tuples whose
  derivation used a deleted input (propagated transitively through the old
  graph), then re-derive those still reachable from the survivors via surviving
  edges — correct under cycles and alternative derivation paths. Recursion
  compiles onto a reusable Core nested-circuit (fixpoint) primitive
  (`SemiNaiveFixpointOperator`); the old `RecursiveCteOp` is gone.
  Correctness is held by a random insert/delete incremental≡batch PBT
  (`RecursiveCtePbtTests`, flat and spine). The body reads its inputs as sets,
  so a tick changes an input where it changes the input's support: a row of a
  view with duplicate rows whose weight changes and stays positive is neither
  inserted nor deleted (before, it counted as inserted and DRED's over-deletion
  missed what was derived through it). A row of an input is present while its
  summed weight is positive, the rule of #25 for MIN, MAX and COUNT(DISTINCT), and
  here with `DBSPNET_SIGNED_INPUTS` on or off: the result depends on the sums
  alone, not on how the changes are split into ticks. Fixpoints over the raw
  weights need not exist.
  <br/>
  The body may read the self-reference more than once (non-linear, `tc ⋈ tc`)
  and a table more than once (`e1 ⋈ e2`, `edges a JOIN edges b`): every read is
  an occurrence of its own, and the operator takes the change of the body one
  occurrence at a time (`Δ ⋈ R_old ∪ R_new ⋈ Δ`, `ΔA ⋈ B_old ∪ A_new ⋈ ΔB`), for
  inserts and for DRED's over-deletion alike. The PBT covers these shapes too,
  against a naive fixpoint in `BatchPlanEvaluator`.
  <br/>
  The base branches give the columns' types; a column is nullable when any
  branch can give it NULL, so when a step gives NULL where the base does not (a
  NULL literal, a nullable column of a table), the column becomes nullable and
  the steps are resolved again (what they give may depend on it) until no
  column changes. Before 2026-12-21 the base alone decided, and the typed path
  failed on the first NULL in a column it held NOT NULL.
  <br/>
  The base and the step are optimized like any query (2026-12-27; before, they compiled as
  written, so a step `FROM r, e WHERE r.y = e.x` built all pairs in every round).
  <br/>
  Remaining v1 restrictions on the recursive body:
  - body must be a `UNION ALL` with at least one base case and one recursive branch
  - body may reference only tables, views and the self-reference (not other
    CTEs); a view the program inlines (no output, read once) compiles in front
    of the loop, which imports it as it imports a table. LATENESS bounds the
    view's own operators as anywhere else, but nothing in the loop
  - no aggregates, no subqueries, no outer joins inside the recursive body
  - no nested recursion (recursive CTE inside recursive CTE)
  - set semantics (duplicates collapsed per iteration) — deliberate
    deviation from strict `UNION ALL` bag semantics to guarantee termination
    on finite inputs; a 10,000-iteration safety cap throws if a query
    diverges regardless
- `CROSS JOIN` and non-equi `INNER JOIN` — **implemented**. A join with no
  equi-key conjunct (`ON a.x > b.y`, `ON TRUE`, or the `CROSS JOIN` keyword,
  which desugars to `INNER JOIN ... ON TRUE` at parse time) builds a
  `JoinPlan` with empty `EquiKeys` and the whole `ON` predicate as `Residual`.
  Both compiler paths route the two sides through a single unit (zero-column)
  key, so `IncrementalJoinOp` produces the full bilinear cross product and the
  residual filters it — same machinery, no new operator. The op stays bilinear,
  so retractions are correct.
- `FULL OUTER JOIN` — **implemented**. A new `IncrementalFullJoinOp` (plus its
  spine sibling `SpineIncrementalFullJoinOp`) extends the LEFT-join per-key case
  analysis with a symmetric right-pad pass keyed on left-side presence:
  `inner + leftPad` (the existing LEFT-join behaviour, keyed on right-presence)
  plus `rightPad` (NULL-padded-left rows for right rows whose key has no left
  match). The two decompositions are independent, so both-side match flips
  compose correctly to `F(new) − F(old)` per key. NULL-keyed rows on either side
  bypass the operator to their respective NULL-padded branch. The resolver makes
  both sides nullable; `FULL JOIN ... USING (c)` merges each shared column via
  `COALESCE(left, right)`, NULL only for a row without a key. Supported on both compiler paths
  (typed bails on nullable equi-keys → structural fallback handles the bypass).
  Deferred:
    - **[P1]** `NATURAL JOIN`.
- Comma-join `FROM a, b` (implicit cross join) — **implemented**. Comma-
  separated table references in `FROM` fold left-deep into `INNER JOIN ... ON
  TRUE` cross joins (the comma binds lower than any explicit `JOIN`, so
  `a, b JOIN c ON p` parses as `a × (b JOIN c)`). Rides the same keyless
  unit-key path as the `CROSS JOIN` keyword. `FROM a, b WHERE a.k = b.k`, the
  classic pre-ANSI spelling, is a join on `k` once optimized (2026-12-27;
  before, all pairs under a residual): an inner join without a key takes the
  equalities between its sides as its keys, from the WHERE above it and from its
  own `ON` (`PlanOptimizer`, `Resolver.JoinOfWhere`), so a query has one plan with
  a comma and with `ON`. The rest stays its residual.
    - **An equality of expressions that may raise** (`CAST(a.s AS INT) = b.v`) is
      computed as a key for every row of a side, so it is one only where the join
      has no other key and no conjunct is written before it; else it stays in the
      residual and is computed for the pairs that the rest lets through. As the
      only key it raises also where the other side is empty, as in `ON`.
    - **A join that has a key** takes no more: its state, and what shares it,
      stay as they were.
    - **The order of FROM is kept.** In `FROM a, b, c WHERE a.x = c.x AND b.y =
      c.y` nothing links `a` and `b`, so their join is all pairs. The optimizer
      does not look below a filter on `NOW()` or a rank it cannot make a TOP-K
      either.
- **[DONE]** **Computed equi-keys.** An equality whose operands are each
  side-pure but not both bare columns (`ON CAST(a.x AS VARCHAR) = CAST(b.y AS
  VARCHAR)`, `ON UPPER(a.x) = b.y`) is now a real equi-key. Lowered in the
  resolver: the key expressions are hoisted into synthetic columns projected
  onto each input, the join keys on those bare columns, and a projection above
  strips them. Nothing downstream sees an expression key, so the trace, GC,
  §21 pruning, typed and spine paths are untouched. An operand that is already
  a bare column is reused in place rather than duplicated.
    - Previously such an equality fell to the residual, which for INNER meant a
      keyless unit-key **cross product** — correct but quadratic, and silent —
      and for an outer join meant zero equi-keys and an outright rejection.
    - A constant operand (`a.x = 5`) or a mixed-side operand (`a.x + b.y = 10`)
      is not a key and stays a residual.
- **[DONE]** `LEFT/RIGHT/FULL JOIN` with a non-equi conjunct in the `ON`
  clause (e.g. `LEFT JOIN b ON a.k = b.k AND b.v > 0`), **and** outer joins with
  **no equi-key at all**. Failing the residual drops the match but retains the
  preserved row NULL-padded, which `IncrementalLeftJoin/FullJoin` cannot encode:
  their match-presence is a per-**key** emptiness test (`!oldR.IsEmpty`), but a
  residual can reference the preserved side, so two preserved rows under one key
  can disagree — the property is per-(key, preserved row). Lowered in
  `PlanToCircuit` as a **plan rewrite** rather than operator surgery
  (`CompileOuterJoinWithResidual`):
  `matched = σ_residual(L ⋈_key R)`, then for each preserved side `S`,
  `unmatched = S − antisemi(S, π_S(matched))`, and `result = matched ∪
  NULLPAD(unmatched…)`. Reuses the inner join + Distinct + Difference, so GC,
  snapshots and the spine family come along unchanged. The keyless case falls
  out for free — the rewrite never touches the keyed operator, so a keyless
  outer join lowers as a unit-key cross product (correct, quadratic). The
  `JoinPlan(outer, equi, residual)` node is kept intact so `BatchPlanEvaluator`
  implements the semantics directly and serves as an independent PBT oracle. Two
  subtleties, both PBT-caught: the anti-join keys on the **whole** preserved row
  and must NOT drop NULL-bearing rows (unlike `CompileSemiJoin`'s probe-key
  filter) — row identity requires `NULL = NULL`; and the match set must be
  collapsed by **presence** (`Distinct(x) + Distinct(−x)`, weight ≠ 0) not by
  `Distinct` alone (weight > 0), because signed streams cancel. See
  `ivm-bench-gap-analysis.md` §4.
- **[P2]** `LEFT ASOF JOIN`. Feldera-specific, used for time-series matching.
- **[P2]** `INTERSECT ALL` / `EXCEPT ALL` (bag semantics for intersect/
  except — min/clamped-subtract of weights). DbspNet supports the
  set-semantics variants: `UNION` / `UNION ALL` / `INTERSECT` / `EXCEPT`.
  Feldera supports neither `INTERSECT ALL` nor `EXCEPT ALL`.
- **[P2]** `UNNEST`, `LATERAL`. Feldera supports both.
- **[P2]** `GROUPING SETS`, `ROLLUP`, `CUBE`.
- `ORDER BY` / `LIMIT` / `OFFSET` / `FETCH FIRST` (incremental TOP-K) —
  **implemented**. The parser wraps any query expression in an
  `OrderLimitQuery` (clauses bind to the whole expression, so they work on a
  set-op result and inside a subquery / derived table); the resolver lowers
  `ORDER BY … LIMIT/OFFSET` to a `TopKPlan` and both compiler paths wire a
  `TopKOp` driven by a total-order `SortKeyComparer` (the `ORDER BY` keys plus
  a full-row tiebreak — `StructuralRowComparer` structurally,
  `Comparer<TRow>.Default` on the emitted typed struct). The operator keeps the
  integrated input sorted, recomputes the `[offset, offset+limit)` window each
  tick, and emits the delta against the previously-emitted window, honouring row
  multiplicity at the window edge. `FETCH FIRST [n] { ROW | ROWS } ONLY` and
  `LIMIT ALL` are accepted. Sort keys resolve against the query's **output**
  first — a select-list column / alias, an ordinal (`ORDER BY 2`), or an
  expression over selected columns. A key that references a **non-selected**
  column (e.g. `SELECT a FROM t ORDER BY b`, or a mixed expression like
  `ORDER BY a + b`) is carried as a hidden column: the inner `SELECT` is
  re-resolved with the ordering expression appended (so it resolves against the
  FROM scope, under the resolver's normal aggregate / non-grouped-column rules),
  TOP-K orders by the hidden column, and a final projection strips it. NULL
  ordering follows the PostgreSQL default (`ASC` ⇒ NULLS LAST, `DESC` ⇒ NULLS
  FIRST), overridable with `NULLS FIRST | LAST`. Notes on semantics and what is
  deferred:
  - A **bare** `ORDER BY` (no `LIMIT`/`OFFSET`) is a validated no-op — row order
    is unobservable in the output Z-set, so the result set equals the inner
    query. `LIMIT` without `ORDER BY` works, using the implicit full-row total
    order so the chosen rows are deterministic.
  - Hidden ORDER BY columns apply only to a single `SELECT`. `SELECT DISTINCT`
    rejects ordering by a non-selected column (ambiguous after dedup), and a set
    operation's `ORDER BY` may reference only its output columns — both raise an
    explicit resolver error (matching standard SQL).
  - Partitioned TOP-K / windowed `ROW_NUMBER` / `RANK` / `DENSE_RANK` —
    **implemented** for the standard filter pattern
    `SELECT … FROM (SELECT …, {ROW_NUMBER|RANK|DENSE_RANK}() OVER (PARTITION BY p
    ORDER BY o) AS rn FROM …) WHERE rn <= k` (also `< k`, and the reversed
    `k >= rn`). Standard SQL evaluates window functions after `WHERE`, so the
    derived-table-plus-outer-filter spelling is the portable one. A new
    `WindowFunctionExpression` AST node carries the `OVER (…)` clause (`OVER` /
    `PARTITION` are contextual, not reserved); the resolver recognises the shape
    structurally (there is no general window plan node) and lowers it to a
    `PartitionedTopKPlan` driven by a new `PartitionedTopKOp<TRow,TKey>` — the
    per-partition generalisation of `TopKOp`, with one sorted window per
    `PARTITION BY` key (an empty `PARTITION BY` ⇒ a single global partition).
    `ROW_NUMBER` cuts at the limit position (multiplicity-counted); `RANK` /
    `DENSE_RANK` keep whole tie groups, detected via a keys-only comparer
    (`ConstantZeroComparer` tiebreak). Supported on both compiler paths and
    snapshotable. PARTITION BY / ORDER BY may reference non-selected columns
    (carried as hidden columns, reusing the ORDER BY machinery). Deferred:
      - Selecting the rank value into the output (`SELECT …, rn …`) — now
        **implemented** as the general rank-in-output form; see the windowed-column
        form under Window functions below. Beside a `rn <= k` filter too (#106): an
        outer query that reads `rn`, by name or through `*`, gets the constant 1 for
        `k = 1`, and for a larger `k` the rank from the TOP-K itself (#159; on
        the structural path, a rank having no typed one). `ROW_NUMBER` breaks
        ties by the subquery's own columns, as the TOP-K picks its rows; over a CTE it breaks them by the whole source row, so
        tied rows may be numbered differently there. Without a `<= k` filter the rank is
        an ordinary column of the subquery (#160), numbered as the TOP-K numbers it; a
        changed row can then re-emit every later row of its partition. `rn = k` for
        `k > 1` is bounded by the optimizer, over a CTE too: a TOP-K at `k`, ranked,
        with the filter kept above it. Still refused: a correlated reference to the
        rank from inside a subquery beside a `<= k` filter, unless the query also
        reads the rank outside that subquery.
      - **[P2]** `QUALIFY` (Snowflake/BigQuery/DuckDB sugar for the same pattern
        without a derived table).
      - **[P2]** A window function over a grouped/aggregated/`DISTINCT` inner
        query, or more than one window per query. Rejected with explicit errors.
- `SELECT DISTINCT` (SELECT-list form) — **implemented**. A `Distinct`
  flag on `SelectStatement` (parsed after `SELECT`; `ALL` is the
  bag-semantics no-op default); the resolver wraps the projection's
  `ProjectPlan` in a `DistinctPlan`, so the existing `DistinctOp` (and its
  spine sibling) handles the dedup incrementally on both compiler paths.
  Distinct-inside-aggregates (`COUNT(DISTINCT x)`) is **implemented** —
  see the Aggregate functions section.
- `CASE WHEN ... THEN ... [ELSE ...] END` (searched form) and
  `CASE x WHEN v THEN ... END` (simple form) — **implemented**. Modeled
  as a flat `CaseExpression(whens, elseResult)` AST node so the recursive
  walkers stay shallow regardless of arm count; the simple form desugars
  to the searched shape at parse time (each arm becomes `x = v`). Branch
  evaluation is lazy (non-taken THEN/ELSE never evaluated) and an arm is
  taken iff its condition is a definite TRUE — NULL/FALSE fall through
  (SQL three-valued semantics). Result type unifies all branches +ELSE
  via `CommonComparableType`; nullable when ELSE is absent. Supported on
  both the typed fast path and the structural compiler. The function-form
  variants `IIF(c, a, b)` and `DECODE(expr, s1, r1, …, [default])` are
  **implemented** too — desugared to a `CaseExpression` in the parser
  (`DECODE` uses NULL-safe equality per arm, since Oracle DECODE matches
  `NULL = NULL` unlike `=`), so they need no resolver/compiler support.
- `BETWEEN x AND y` / `NOT BETWEEN` — **implemented**. Parse-time desugar
  to `x >= a AND x <= b` (and `x < a OR x > b` for `NOT BETWEEN`, the De
  Morgan dual that agrees under 3VL); no new AST node or runtime work. A
  subquery as the test operand is rejected (it would be reference-
  duplicated across the two bounds).
- `LIKE` / `ILIKE` / `SIMILAR TO` (with optional `ESCAPE`) — **implemented**.
  Parse-time desugar to boolean scalar-function calls (`like` / `ilike` /
  `similar_to`) resolved and lowered through `ScalarFunctionRegistry`; the
  `[NOT]` form wraps in a unary `NOT`, inheriting SQL three-valued NULL
  handling. The keywords are *contextual* (matched by identifier text like
  `OVER`/`PARTITION`), so none of `like`/`ilike`/`similar`/`to`/`escape` is
  reserved. Lowering translates the pattern to a .NET `Regex` — `%`→`.*`,
  `_`→`.`, whole-string anchored, `Singleline` so `_`/`%` span newlines; a
  constant pattern is compiled once at build time and baked in, otherwise it is
  translated + cached per pattern at runtime. `SIMILAR TO` additionally passes
  the SQL-regex metacharacters `| * + ? ( ) { } [ ]` through (with `.` etc.
  treated as literals). The escape character defaults to backslash
  (PostgreSQL-aligned); `ESCAPE ''` disables it. No typed fast path (returns
  null → structural compile), as with the other string predicates. *Deferred:*
  POSIX class names inside bracket expressions (`[[:alpha:]]`).
- `REGEXP_LIKE` / `REGEXP_REPLACE` / `REGEXP_SUBSTR` — **implemented**.
  POSIX-regex functions built on the same `SqlPatternMatch` regex cache as
  LIKE, but **substring** matches (not whole-string anchored) — the pattern is
  handed to .NET's engine directly (POSIX ERE ≈ a subset of .NET syntax for the
  common constructs). Optional trailing `flags` string: `i` (ignore case), `c`
  (case-sensitive, default; clears a prior `i`), `m` (multiline `^`/`$`), `s`
  (dot matches newline), `g` (global — `REGEXP_REPLACE` only). `REGEXP_REPLACE`
  follows PostgreSQL: replaces the **first** match by default, all with `g`;
  the replacement string supports `\1`…`\9` and `\&` backreferences (translated
  to .NET `$1`/`$0`). The exception is the three-argument form under
  `SqlDialect.Feldera` (decided 2026-12-10), which follows Feldera's
  `regexp_replace3___` (Rust's `replace_all`): it replaces **every** match, reads
  the replacement with Rust's syntax (`$1`, `${1}`, `$name`, `$$`; a missing group
  is empty; backslashes are literal), and skips an empty match where the previous
  match ended. *Not followed from Feldera:* its two-argument form
  (`REGEXP_REPLACE(s, pat)`, an empty replacement) is refused; and the **pattern**
  is .NET syntax in both dialects, not Rust's (Rust's `(?P<name>…)` doesn't parse,
  and .NET numbers named groups after the unnamed ones, so `$N` beside a named
  group can pick a different group than Feldera's). .NET also matches UTF-16 code
  units where Rust matches code points: `.` matches half of a surrogate pair
  (`REGEXP_REPLACE('😀', '.', '-')` is `--` here, `-` in Feldera). Both rules
  do skip an empty match between the halves of a pair (`\B` in `'a😀b'`), as
  PostgreSQL and Rust never report one there and replacing would split the
  character. `REGEXP_SUBSTR` returns the first match or NULL. Regular
  registry entries; ordinary function-call syntax. The Spark/Hive infix
  `[NOT] RLIKE` operator is **implemented** as a contextual-keyword parser arm
  that desugars to `REGEXP_LIKE` (same substring-POSIX semantics), mirroring
  `LIKE`/`ILIKE`. The PostgreSQL `~` / `~*` / `!~` / `!~*` match operators are
  still *deferred* — they need new lexer tokens around `!`/`!=`. Shares the
  `[[:alpha:]]` POSIX-class gap noted above.
- `IN (literal_list)` / `NOT IN (literal_list)` — **implemented**.
  Modeled as a flat `InListExpression(probe, values, isNegated)` AST
  node, not a parser-time desugar to a left-leaning OR chain. The flat
  representation keeps every recursive walker (resolver, expression
  compiler, monotonicity analyzer, optimizer passes) at constant depth
  contribution; a desugar would build an O(N)-depth tree and risk a C#
  stack overflow on large lists (.NET's practical recursion limit is
  ~100-200 levels). Compiles to a single iterative call into
  `InListRuntime.Evaluate` that honours SQL three-valued NULL semantics.
- `IS [NOT] DISTINCT FROM` — **implemented**. NULL-safe (in)equality,
  always a definite boolean (two NULLs are not distinct; a one-sided NULL
  is distinct). Parse-time desugar to guarded nodes —
  `a IS NOT DISTINCT FROM b` ≡ `(a IS NULL AND b IS NULL) OR (a IS NOT
  NULL AND b IS NOT NULL AND a = b)` — where the `IS NOT NULL` guards make
  3VL `FALSE AND (a = b)` collapse to FALSE so a one-sided NULL never leaks
  UNKNOWN; `IS DISTINCT FROM` is its negation. No new resolver/compiler
  support.
- `IS TRUE` / `IS FALSE` / `IS UNKNOWN` (and the `IS NOT …` forms) —
  **implemented**. Definite-boolean tests (never NULL) over a boolean
  operand, in the same `ParseIsNull` arm as `IS [NOT] NULL` / `IS [NOT]
  DISTINCT FROM`. Parse-time desugar with no operand duplication:
  `b IS TRUE` ≡ `COALESCE(b, FALSE)`, `b IS FALSE` ≡ `NOT COALESCE(b, TRUE)`
  (the `IS NOT` forms negate); `b IS [NOT] UNKNOWN` ≡ `b IS [NOT] NULL`. The
  `COALESCE(b, <bool>)` also pins the operand to BOOLEAN at resolve time.
- `JOIN ... USING (col, ...)` — **implemented**. The parser carries a
  `UsingColumns` list on `JoinClause`; the resolver builds the equi-join
  directly (one `JoinEquality` per shared column, resolved against each
  side) and wraps the `JoinPlan` in a `ProjectPlan` that merges each shared
  column to a single copy (taken from the preserved side for outer joins;
  `COALESCE(left, right)` for FULL). The bare name and `*` have the merged column;
  `t1.k` and `t1.*` have t1's, as in PostgreSQL and DuckDB (2026-12-28, issue #180). That is the
  merged column where it is a copy of t1's: the join pads no row of t1's side and does not cast
  its key. Otherwise it is a column of its own, NULL in the rows the join pads and of the type from
  before the cast, which the join gives only to a statement that reads it, a correlated subquery of
  it included, so others have the plans they had (`ColumnQualifier`). The output order of `*` is
  SQL-standard: merged USING columns, then remaining
  left, then remaining right; `t1.*` has t1's columns in t1's order. Supported for INNER / LEFT / RIGHT / FULL.
- **[P2]** `VALUES (...), (...) AS t(a, b)` as a row source.
  `ParsePrimaryTableRef` accepts only `(SELECT ...)` or a base table;
  would need a literal-table constructor.
- `||` string concatenation operator — **implemented**. A run of `||`
  parses to a single flat `FunctionCallExpression("||", …)` (not a binary
  chain), keeping walkers shallow and compiling each operand once. Unlike
  PG-style `CONCAT` (which skips NULLs), `||` PROPAGATES NULL per the SQL
  standard — it's a distinct internal builtin, not a `CONCAT` desugar.
  Supported on both compiler paths.
- **[P2]** `ROW(...)` and `ARRAY[...]` constructors. Tied to the
  deferred ROW/STRUCT and ARRAY types under Type system.
- **[P2]** Exponentiation operator `**` / `^`. `POWER(x, y)` exists.
- **[P2]** Bitwise operators (`&`, `|`, `^`, `<<`, `>>`, `~`).
- **[P2]** `OVERLAPS`, `ALL` / `ANY` / `SOME` quantifiers.

### Aggregate functions
- **[P1]** `MIN`, `MAX` are included in v1 via per-group multiset tracking.
- **Presence under `DBSPNET_SIGNED_INPUTS` (#25, decided 2026-12-10)** — MIN, MAX,
  COUNT(DISTINCT) and APPROX_COUNT_DISTINCT count a value present while its summed weight is
  positive; a NULLable SUM is NULL iff its non-NULL rows' summed weight is zero
  (design-robustness.md, Phase 1). Two Feldera rules not followed, both reachable only when a
  value's summed weight is negative: Feldera's MIN / MAX (`Min`, `MinSome1` over a value-indexed
  trace) take a value whose summed weight is **non-zero**, so a value held only at -1 counts (we
  follow its COUNT(DISTINCT), which needs it positive, so the three agree); and its DOUBLE SUM is
  a fold (`NonLinearAggregate`) that is NULL only when no row with a non-NULL argument reaches it,
  per row over whatever columns reach it, where we apply the summed-weight rule (its linear SUM's)
  to every type. The default build assumes no negative weight, where the rules all agree.
- **[DONE]** `APPROX_COUNT_DISTINCT(expr)` — HyperLogLog (precision 12, 4&#160;KiB
  per group) on both compile paths and both trace families. Non-linear (depends
  on which distinct values have positive weight), so it bails out of
  aggregate-input column pruning like `MIN`/`MAX`. Incremental on insert-only
  ticks (merge into the running sketch); a tick carrying a retraction rebuilds
  the sketch from the post-delta multiset. The sketch is a deterministic
  function of the present value set, so the incremental result equals a
  from-scratch batch recompute exactly (not merely within the error bound).
  Under `DBSPNET_SIGNED_INPUTS` a value is present while its summed weight is
  positive (#25): the sketch is rebuilt from the group every tick, and the
  input is narrowed like any other.
- **[DONE]** Approximate quantiles — `APPROX_PERCENTILE(x, f)`, `MEDIAN(x)`, and
  the ANSI ordered-set spellings `PERCENTILE_CONT(f) WITHIN GROUP (ORDER BY x)`
  / `PERCENTILE_DISC` (all lowered to one DDSketch aggregator) on both compile
  paths and both trace families. DDSketch keeps a signed per-bucket count with a
  relative-error (~1%) bucket scheme, so it is **fully invertible** — every tick
  folds the signed delta into the running sketch (the SUM/COUNT pattern, no
  rebuild on retraction) and, because the bucket map is a deterministic function
  of the present multiset, the incremental result equals a batch recompute
  exactly. Bounded state (buckets ∝ dynamic range, not cardinality); the
  fraction is a constant in [0, 1] fixed at plan time. `WITHIN GROUP (ORDER BY x
  DESC)` is supported (lowered to `1 − f`).
- **[DONE]** Temporal-typed quantiles — the quantile family also accepts **DATE**,
  **TIMESTAMP**, and **INTERVAL** arguments and returns that same type. **Hybrid**
  strategy: DATE/TIMESTAMP are answered **exactly** by a new invertible
  `OrderedQuantileSketch` (a signed count per distinct day-/microsecond key —
  DDSketch's relative-error bound on the huge epoch-offset magnitude would be
  useless for absolute dates/timestamps), so `PERCENTILE_DISC` returns a true set
  member and `PERCENTILE_CONT`/`MEDIAN`/`APPROX_PERCENTILE` interpolate between
  neighbours (rounded to the type's granularity); INTERVAL durations reuse the
  DDSketch (relative error is the right model, state stays bounded), folding the
  year-month / day-time class component. Both keep the exact incremental≡batch
  property. `TIME` is not accepted. INTERVAL results run on the structural path
  (the typed fast path falls back, as INTERVAL arithmetic already does). The
  array-returning `APPROX_QUANTILES(x, n)` is still deferred.
  Heavy-hitters (Count-Min) remain **[P2]**.
- **[DONE]** `FILTER (WHERE …)` clause on aggregates — parse-time sugar:
  `agg(x) FILTER (WHERE p)` lowers to `agg(CASE WHEN p THEN x END)` and
  `COUNT(*) FILTER (WHERE p)` to `COUNT(CASE WHEN p THEN 1 END)` (unmatched rows
  become NULL, which every aggregate ignores). A `DISTINCT` modifier is preserved
  (`COUNT(DISTINCT x) FILTER (WHERE p)` → `COUNT(DISTINCT CASE WHEN p THEN x
  END)`). Since it desugars to CASE it flows through every compile path / trace
  family and parallelizes like any aggregate. `filter` stays a usable identifier
  (contextual keyword); the window form (`… FILTER (…) OVER (…)`) is rejected.
  Still open: `WITHIN DISTINCT`, and `DISTINCT` on non-COUNT aggregates.
  (`MIN`/`MAX(DISTINCT x)` are accepted: they equal `MIN`/`MAX(x)`.
  `SUM`/`AVG(DISTINCT x)` are refused; the sqllogictest gate classifies
  them as `aggregate-distinct`.)
- **[DONE]** Exact `COUNT(DISTINCT x)` — the number of distinct non-NULL argument
  values per group, on both compile paths and both trace families. The `DISTINCT`
  argument modifier is parsed onto `FunctionCallExpression` and accepted by the
  resolver only on `COUNT` (mapped to `AggregateKind.CountDistinct`); other
  aggregates reject it. State is an invertible per-value positive-weight count
  (the `MIN`/`MAX` membership model), so a retraction that empties a value's count
  drops it without a rebuild and the incremental result equals a batch recompute
  exactly. Non-linear, so it bails out of aggregate-input column pruning like
  `MIN`/`MAX`/`APPROX_COUNT_DISTINCT`. Unlocks Nexmark q15/q16. `DISTINCT` on
  other aggregates (`SUM`, `AVG`; `MIN`/`MAX` accept it, since it changes
  nothing) and `WITHIN DISTINCT` remain **[P1]**.
- **[DONE]** `STDDEV` / `STDDEV_SAMP` / `STDDEV_POP` and `VARIANCE` /
  `VAR_SAMP` / `VAR_POP`. One invertible aggregator (`SqlStddevAggregator`)
  holding the three moments `n`, `Σ(value·weight)`, `Σ(value²·weight)`; the
  moment form is the only one that inverts under arbitrary signed retraction
  (Welford's online update can't remove an arbitrary element), at the cost of
  floating-point cancellation, guarded by clamping negative variance to zero.
  Result is nullable DOUBLE, a DECIMAL argument read as its DOUBLE (the resolver
  casts it); empty/all-NULL → NULL, and the sample forms are
  also NULL for a single row (`n < 2`). Bare `STDDEV`/`VARIANCE` are the SAMPLE
  forms, matching PostgreSQL/Spark/DuckDB (the ivm-bench participants).
  Structural + spine + batch-oracle; the typed fast path falls back to
  structural (one null aggregator bails the whole composite). Serves
  ivm-bench's 11 `STDDEV` sites.
- **[P2]** `ARG_MIN`, `ARG_MAX`, `ARRAY_AGG` (with `ORDER BY`,
  `RESPECT|IGNORE NULLS`).
- **[P2]** Bitwise aggregates: `BIT_AND`, `BIT_OR`, `BIT_XOR`.
- **[P2]** Boolean aggregates: `BOOL_AND`/`EVERY`, `BOOL_OR`/`SOME`,
  `LOGICAL_AND`, `LOGICAL_OR`, `COUNTIF`.
- **[P1]** Multi-argument aggregates. v1 requires exactly one argument for
  `SUM`/`COUNT`/`MIN`/`MAX`/`AVG`; `COUNT(*)` is the only zero-arg form.
- **[P1]** Nested aggregates inside scalar expressions inside aggregates
  (e.g. `SUM(CASE WHEN MAX(x) ...)`). Rejected by `Resolver.HasAggregate`.

### Window functions
- `ROW_NUMBER` / `RANK` / `DENSE_RANK` are **implemented** both as the TopK filter
  pattern (see "Partitioned TOP-K" under Query constructs above) and as the general
  rank-in-output column (below). The rest are deferred:
- The general windowed-column form — a rank/number emitted as an output column on
  every row (`SELECT *, RANK() OVER (…) AS r FROM t`, or nested, e.g.
  `CASE WHEN ROW_NUMBER() OVER (…) = 1 THEN …`, used outside a `<= k` filter) — is
  **implemented**. A new `PartitionedRankPlan` + `PartitionedRankOp<TInRow,TOutRow,
  TKey>` widens each row with its rank; ranking is *positional* (an insert shifts
  the rank of every later row with no value-arithmetic bound), so a touched
  partition is recomputed in full and diffed against its last emitted output. The
  op forks the per-partition sorted trace and rank-assignment logic from
  `PartitionedTopKOp` (`ROW_NUMBER` = multiplicity-counted position; `RANK` =
  `1 + rows before`; `DENSE_RANK` = distinct-group index — tie groups via a
  keys-only `ConstantZeroComparer` comparer) and the widened-output diffing from
  `PartitionedWindowAggregateOp`. Empty `PARTITION BY` ⇒ a single global partition
  (the unpartitioned analytics rank). Ranking accepts any number of `ORDER BY` keys
  with mixed directions and takes no frame. The resolver adds a rank family to the
  window-lift path (`TryResolveWindowAggregate`), grouping by `(family, OVER spec,
  function)` so each rank column is one operator; the `preBound` machinery maps the
  rank into the select list, including when nested in an expression (`financials`'
  `is_current`). Structural compile only (typed/spine fall back — the marquee case
  is unpartitioned, where a data-parallel path would not help). Correctness held by
  a randomized incremental≡batch test (`BatchPartitionedRank` oracle) plus
  behavioural tie / retraction / snapshot coverage.

  This achieves Feldera parity — Feldera also supports the general form and treats
  the cost as a warning rather than a restriction: "these functions can have a
  reasonable cost in three circumstances: each modified group (created by
  `PARTITION BY`) is relatively small in size; new insertions and deletions
  feature rows that appear towards the end of the order produced by the
  `ORDER BY` clause; they are used in a TopK pattern with a small limit"
  (<https://docs.feldera.com/sql/aggregates/>). The cost is inherent and shared:
  the op has no GC (`GcFrontier => null`) and retains the whole integrated input
  per partition — a future smaller `ORDER BY` value re-ranks everyone. For
  unpartitioned analytics ranks (whole relation = one partition) this is
  O(relation) churn per tick — see `ivm-bench-gap-analysis.md` §1, where it
  demonstrably wedged Feldera at SF=100. This was the last ivm-bench blocker.
- Window aggregates `SUM` / `COUNT` / `AVG` / `MIN` / `MAX` `OVER (PARTITION BY p
  [ORDER BY o RANGE …])` emitted as a new output column — **implemented** for the
  three `RANGE` frame shapes (Feldera-faithful, RANGE only):
    - whole partition (`OVER (PARTITION BY p)`, no `ORDER BY`),
    - running (`… ORDER BY o`, the default `RANGE UNBOUNDED PRECEDING AND CURRENT
      ROW`),
    - bounded (`… RANGE BETWEEN <const|day-time INTERVAL> PRECEDING AND CURRENT
      ROW`).

  A new `WindowAggregatePlan` + `PartitionedWindowAggregateOp` widens each row
  with the aggregate over its frame; only the output rows whose frame a tick
  changed are recomputed (a bounded value range for bounded frames; the suffix
  from the earliest change for running; the whole partition otherwise). RANGE uses
  peer-group semantics (equal `ORDER BY` value ⇒ shared frame). The resolver
  synthesises the pre-window relation as a `SELECT *` over `FROM`/`WHERE` so
  partition/order/argument expressions resolve against the full source, then
  groups the query's window items by `(family, OVER spec)`: aggregates sharing one
  `OVER` spec fold into one operator (the existing `CompositeAggregator`), and each
  distinct spec becomes its own operator, chained so each widens the rows the
  previous one produced (base columns stay a fixed prefix, so every group resolves
  against the same base indices). A query may therefore carry several different
  `OVER` specs and freely mix aggregates with `LAG`/`LEAD`. A bounded ascending
  frame over a monotone (`LATENESS` or temporal-filter-watermarked) key is GC-able
  — rows below `frontier − preceding` are dropped from state. Structural compile
  only (typed/spine fall back). Correctness is held by a randomized
  incremental≡batch test (including multi-spec, mixed-family, and LATENESS-GC
  variants) plus a `BatchPlanEvaluator` arm. **Deferred:**
    - **[P2]** `ROWS` / `GROUPS` frames; `FOLLOWING` bounds; variable-width
      (`YEAR`/`MONTH`) interval offsets; a non-integer/non-temporal `ORDER BY` key.
    - **[DONE]** A window aggregate or offset function **nested in an expression**
      (`CASE WHEN x = MAX(x) OVER (…) THEN …`, `COALESCE(LAG(x) OVER (…) − …, …)` —
      the TPC-DI SCD2 `is_current` / `end_timestamp` shapes). The resolver collects
      every window node from every select item (not just top-level ones), lifts
      each to a hidden computed column, and the `preBound` identity-substitution
      rewrites the enclosing expression to reference it — the same machinery the
      top-level case already used, so no new operator. Rank functions
      (`ROW_NUMBER`/`RANK`/`DENSE_RANK`) nested in an expression now lift the same
      way (via `PartitionedRankPlan` — see the rank-in-output entry above). Window
      functions in `WHERE`/`GROUP BY`/`HAVING` stay rejected.
    - **[DONE]** `SELECT *` alongside a window function — the star expands to the
      BASE columns (the pre-window relation), never the hidden window-result
      columns, by capping the star at `baseSchema.Count` in `ResolveProjections`
      (`dim_customer`: `SELECT *, COUNT(col) OVER w, …`).
    - **[P2]** A window function over a `GROUP BY` / `DISTINCT` inner query.
    - **[P2]** Neighborhood-only recompute for the running case (currently the
      affected suffix).
    - *N/A by design* — a **spine** variant. Like `TopKOp` / `PartitionedTopKOp`,
      this is a recompute-and-diff operator holding plain per-partition
      `SortedDictionary` state, not a `Trace`, so there is nothing to swap for a
      `SpineZSetTrace`. The **typed fast path** is possible but not pursued: a
      window query compiles structurally (one boundary conversion); a full
      typed-generic rewrite was judged not worth the cost over that.
- Window offset / value functions `LAG` / `LEAD(expr [, offset [, default]])` and
  `FIRST_VALUE` / `LAST_VALUE(expr)` `OVER (PARTITION BY p ORDER BY o)` emitted as
  a new output column — **implemented**. Positional (by row, not value): the value
  is read from the row selected per function in the partition's total order (the
  `ORDER BY` key then a full-row tiebreak; a weight-`w` row occupies `w`
  consecutive positions). `LAG`/`LEAD` read the row `offset` positions before /
  after the current one (`offset` a non-negative integer constant, default 1;
  `default` a constant for when that row is outside the partition, default NULL);
  `FIRST_VALUE`/`LAST_VALUE` read the partition's first / last row (UNLIMITED
  RANGE — no frame clause). A `WindowOffsetPlan` + `PartitionedOffsetOp`
  recompute-and-diff the touched partition; the `ORDER BY` key may be any
  comparable type (unlike RANGE aggregates). Shares the window-function resolver
  recognition and per-`(family, OVER spec)` grouping, so offset functions and
  window aggregates may coexist in one query (each its own chained operator).
  Structural compile only; randomized incremental≡batch coverage (including a
  mixed aggregate + offset query). **Deferred:**
    - **[P2]** A non-constant / per-row `default` expression; an `IGNORE NULLS`
      option; neighborhood-only recompute (currently whole touched partition) and
      frontier GC.
    - *N/A by design* — a **spine** variant (recompute-and-diff, like `TopKOp`,
      holds no `Trace`). The **typed fast path** is possible but not pursued —
      structural compile is correct and pays only one boundary conversion.
- **[DONE]** Multi-key window `ORDER BY` for the **offset family** (`LAG` / `LEAD` /
  `FIRST_VALUE` / `LAST_VALUE`): any number of keys, mixed `ASC`/`DESC`, per-key
  `NULLS FIRST`/`LAST`. The family only ever *compares* rows, so no single scalar
  key is needed — `WindowOffsetPlan.OrderKeys` is a list and both compile paths
  build an N-key `SortKeyComparer` (already N-key capable; it had been fed
  1-element arrays). The rank family (`PartitionedTopKPlan.SortKeys`) was already
  multi-key. Drives the TPC-DI SCD2 end-dating idiom
  (`LAG(ts) OVER (PARTITION BY k ORDER BY ts DESC, …)`) — see
  `ivm-bench-gap-analysis.md` §3.
    - **[P2]** Multi-key `ORDER BY` for **window aggregates** stays rejected, and
      mostly by design: a bounded `RANGE` frame measures distance along the key
      (`value − preceding`), which is only defined for one scalar. The
      whole-partition and running shapes need no arithmetic and *could* take N
      keys, but nothing needs it yet.
    - Multi-key `ORDER BY` opts a TOP-K out of the §22 narrow-key trace
      optimization (`PlanToCircuit`/`TypedPlanCompiler` gate on `SortKeys.Count == 1`)
      and falls back to the whole-row operator. Correct, just not narrowed.
- **[P2]** The window-aggregate `ORDER BY` key-type check fires on key presence
  alone, without consulting the frame — so `SUM(x) OVER (PARTITION BY p ORDER BY
  name)` (a running aggregate over `VARCHAR`, pure peer comparison, no arithmetic)
  is rejected even though only a bounded frame needs an arithmetic key. The
  narrower frame-aware error already exists but is unreachable.
- **[P3]** Full SQL frame spec beyond the above: `ROWS`, `GROUPS`.
- **[DONE]** Named `WINDOW` clauses (`… OVER w … WINDOW w AS (PARTITION BY … )`).
  Purely syntactic: `OVER w` parses to a placeholder `WindowSpec` carrying only a
  name; after the `WINDOW` clause is parsed (it is lexically *after* the SELECT
  list that references it), the parser substitutes each reference — including
  when nested in an expression — with the definition. The resolver never sees a
  named window. `WINDOW` is now a reserved word (so `FROM t WINDOW …` isn't
  misread as a table alias `t AS window`). Window-referencing-window
  (`w2 AS (w1 ORDER BY …)`) is not supported (unused by ivm-bench).

### Type system
- **[DONE]** INTERVAL (core) and date/time arithmetic. `INTERVAL '…' <unit>`
  literals (single-field `YEAR`/`MONTH`/`DAY`/`HOUR`/`MINUTE`/`SECOND`, plus
  `YEAR TO MONTH` and `DAY TO SECOND` compounds) parse and resolve to an
  `Interval` value (`(int Months, long Micros)` — the two SQL interval classes
  carried side by side) typed by an `IntervalQualifier`. Arithmetic: `date`/
  `time`/`timestamp ± interval`, `interval ± interval` (same class),
  `interval × / ÷ numeric`, and `date − date` / `ts − ts` / `time − time`
  → interval. Month addition is calendar-aware; DATE arithmetic is
  day-granular (a day-time interval shifts a DATE by whole days). Both compile
  paths supported, **including the typed fast path** — temporal±INTERVAL,
  interval±interval, interval×/÷numeric, and temporal−temporal lower to the same
  `TemporalArithmetic` runtime helpers on unboxed typed operands (temporal
  comparison and `CAST(string ↔ INTERVAL)` are typed too), so a temporal-arithmetic
  query keeps its typed / data-parallel form instead of falling back to structural.
  Deferred follow-ons: `INTERVAL` *stored columns* through the Arrow codec
  (intervals are intermediate-only today — a persisted/snapshotted interval
  output column would need an Arrow `MonthDayNano` mapping); and `interval ×
  decimal`.
- **[P2]** TIMESTAMP WITH TIME ZONE. DATE / TIME / TIMESTAMP base types exist
  with Arrow-aligned representations (`Date32`, `Time64[microsecond]`,
  `Timestamp[microsecond]` naive), with `CAST` from string and ordering /
  equality. **Typed temporal literals `DATE '…'` / `TIME '…'` / `TIMESTAMP '…'`
  are DONE** — the parser lowers a type keyword immediately followed by a string
  literal to a constant `CAST(string AS type)` (mirroring the existing
  `INTERVAL '…'` literal). Guarded on the following-string so the keywords stay
  usable as type names.
- VARCHAR is stored as `Utf8String` (Arrow-aligned
  `ReadOnlyMemory<byte>`) with native UTF-8 equality, ordering, hashing
  (XxHash3), `LENGTH` (code points), byte-wise `CONCAT`, and `Rune`-based
  invariant `UPPER` / `LOWER`. `SUBSTRING`, `TRIM`/`LTRIM`/`RTRIM`,
  `REPLACE`, `POSITION`/`STRPOS`, and `SPLIT_INDEX` (0-based, NULL out of
  range) / `SPLIT_PART` (1-based, negative-from-end, empty-string out of
  range) are implemented with native UTF-8 /
  code-point semantics (substring offsets and POSITION results are in code
  points; REPLACE / POSITION / SPLIT search is byte-wise, which is correct
  for valid UTF-8). `LIKE` / `ILIKE` / `SIMILAR TO` pattern matching is
  implemented by decoding to a .NET string and matching a translated `Regex`
  (see the SQL-features section above).
- Apache Arrow boundary: `DbspNet.Arrow` exposes `CompiledQuery.ToArrowDelta()`
  (returns a `RecordBatch` + parallel weights array — positive for inserts,
  negative for retractions) and `TableInput.PushArrow(RecordBatch[, weights])`
  on the input side. Schema mapping is mechanical (the type system was
  pre-aligned to Arrow). Conversion is column-major — type dispatch is
  hoisted out of the per-row loop into a single typed loop per column.
  String output uses direct UTF-8 byte append (no `string` round-trip).
  Opt-in `TableInput.PushArrowZeroCopy(...)` aliases Arrow `ValueBuffer`
  slices via `Utf8String.FromBytes` for zero-allocation string ingest;
  caller commits to keeping the `RecordBatch` alive for the lifetime of
  engine state. Decimal128 mantissas memcpy directly between Arrow's
  16-byte buffer and `Int128` via `MemoryMarshal` — same little-endian
  layout, no per-cell `BinaryPrimitives` shuffling. IPC streaming is
  available via `CompiledQuery.WriteArrowStream(stream)` /
  `TableInput.ReadArrowStream(stream)` for one-shot snapshots, and
  `OpenArrowDeltaWriter` / `ReadArrowStreamBatches` for multi-batch
  pipelines. Z-set weights travel inline as a trailing
  `__weight : Int64` column on the wire schema; readers that don't
  expect weights see a well-formed Arrow stream and can ignore the
  extra column.
- Persistence (approaches A, B, C — input WAL, end-of-tick snapshot,
  and snapshot+WAL hybrid): all three are shipped under
  `DbspNet.Persistence`, layered on an `IBlobStore` abstraction
  modelled on cloud object stores (S3 / GCS / Azure Blob) with a
  built-in `LocalFileBlobStore` and `InMemoryBlobStore`. Every
  stateful SQL operator — `DistinctOp`, `IncrementalAggregateOp`,
  `IncrementalJoinOp`, `IncrementalLeftJoinOp`, `IncrementalFullJoinOp`,
  `SemiNaiveFixpointOperator` (recursive CTEs) —
  implements `ISnapshotable` and round-trips its trace(s) as Arrow IPC
  via the `ArrowSqlSnapshotCodecs` registry. Snapshot manifests carry
  a release stamp, a fingerprint of the whole optimized plan, an operator
  fingerprint (operator-type sequence with generic args) and a schema
  fingerprint (per-op column names + `SqlType.Display`)
  so VARCHAR-length / DECIMAL-precision / NULLability drift is
  detected on `Load`. See `docs/persistence.md` for the full design.
- DECIMAL is stored as `Decimal128` (Arrow-aligned `Int128` mantissa with
  scale-in-type) via the cross-repo `Clast.DatabaseDecimal` library.
  Native arithmetic (`AddKernel` / `MultiplyKernel` / `DivideKernel`)
  with banker's rounding for division, scale-aware comparison, mixed-
  type promotion (INT + DECIMAL), CAST round-trips through string and
  numeric, plus `ABS` / `FLOOR` / `CEIL` / `ROUND` (half away from zero)
  on the column scale. Per-operator result-type promotion follows
  SQL Server / Substrait rules via `DecimalTypeRules` (precision grows
  by 1 on add/sub for carry, scales add on multiply, scale extends on
  divide; clamped to 38 with scale-borrowing). The common type of two
  DECIMALs (a comparison, `CASE`, `COALESCE`, `UNION`, `IN`, a join key) has
  the larger scale and room for the larger integer part, so it holds both
  (`DECIMAL(5,2)` and `DECIMAL(4,3)` make `DECIMAL(6,3)`, as in Calcite); past
  38 digits it is `DECIMAL(38, s)` with the larger scale, and a value whose
  integer part doesn't fit fails the step. An integer beside a `DECIMAL(p,s)`
  makes a `DECIMAL(38,s)`. SUM / AVG accumulators
  are widened to `Int256` so per-row mantissa × weight cannot silently
  wrap; output is narrowed to `Decimal128` with an explicit overflow
  check. The remaining hard upper bound is ~10^38 at the result column
  itself (Decimal128 capacity); supporting Decimal256-typed result
  columns is a future SQL-frontend extension.
- **[P2]** Unsigned integer variants (`UINT8`, `UINT16`, etc.). Feldera
  supports them.
- `TINYINT` / `SMALLINT` — **parsed**, widened to `INTEGER` (lossy, like
  `CHAR`→`VARCHAR`): no native 8/16-bit runtime type. Fine where values are
  small flags/tiers (the ivm-bench use). A true narrow integer type is deferred.
  `CAST(x AS SMALLINT)` / `TINYINT` *is* range-checked (an `OverflowException` past the
  type's range; NULL under `TRY_CAST`), so the cast never returns a value the type can't
  hold (docs/design-data-errors.md). Arithmetic on such a column, and a column declared
  SMALLINT, still run as INTEGER: `s + s` of two SMALLINT 30000s is 60000, where Feldera
  raises.
- **ROW/STRUCT** — `ROW(field TYPE, …)` column declarations (nested) and
  multi-level dotted field access (`cm.Customer.ContactInfo.C_PHONE_1.C_CTRY_CODE`)
  are **[DONE]**, but by FLATTENING at CREATE TABLE — a ROW column expands into
  dotted-name scalar leaf columns, and there is **no runtime struct value**.
  Consequently a whole-struct reference / `SELECT *` of nested structs is *not*
  supported (resolves to no leaf, errors cleanly), and there is no `ROW(...)`
  value constructor or struct comparison. A **first-class `SqlRowType`** (carrying
  a runtime value, round-trippable through Arrow `StructArray`) remains **[P2]** —
  needed only for whole-struct values and as the shared foundation for **ARRAY**
  (which cannot be flattened — variable arity). See `docs/design-nested-types.md`.
- **[P2]** ARRAY, MAP. Feldera supports both. ARRAY specifically needs the
  first-class composite-value machinery (see above and `design-nested-types.md`).
- **[P2]** BINARY, VARBINARY, UUID.
- **[P3]** VARIANT (dynamic / JSON). Feldera supports it but restricts it
  in table schemas.
- **[P3]** GEOMETRY. Feldera has rudimentary support.
- **[P3]** User-defined types (aliases + records, non-recursive).
- **[P3]** CHAR(n) with space-padding semantics.

### Streaming extensions
- **Event-time windowing — TUMBLE (tumbling)** — **implemented**. The
  `GROUP BY TUMBLE(timecol, INTERVAL size)` surface plus the `TUMBLE_START` /
  `TUMBLE_END` projection functions (Feldera's Nexmark q7/q8/q12 form). It is
  pure lowering — *no new plan node or operator*: the parser desugars
  `TUMBLE(t, s)` and `TUMBLE_START(t, s)` to an internal monotone scalar
  `tumble_start(t, s)` (a fixed-bucket floor, `floor(t/s)*s`, the
  arbitrary-interval generalisation of `DATE_TRUNC`) and `TUMBLE_END(t, s)` to
  `tumble_start(t, s) + s`, so a query that `GROUP`s `BY TUMBLE` matches the
  `TUMBLE_START`/`TUMBLE_END` it `SELECT`s through the resolver's `AstEqual`
  post-aggregate group-key match. The whole family therefore rides the existing
  GROUP BY-expression-key, aggregate, and join machinery. `tumble_start` declares
  a bucket-floor `Monotonicity` frontier transform (like `date_trunc`), so a
  `GROUP BY` on the window start is **GC-able** under `LATENESS` / clock
  watermarks — a window is dropped only once the frontier passes `start + size`
  (the soundness crux, PBT-proven). TIMESTAMP and whole-day DATE columns; a
  calendar (month/year) window size is rejected (non-uniform bucket).
  **Typed / data-parallel:** `tumble_start` has a typed lowering and temporal
  ±INTERVAL arithmetic now compiles on the typed fast path (see the INTERVAL
  type-system entry), so q8 and q12 take the data-parallel W&gt;1 path (measured
  ~1.7×/3.0× at W=24). q7 stays structural/single-circuit — its inner join carries
  a cross-side `BETWEEN` residual the typed join path doesn't yet parallelize
  (separate from windowing).
- **Event-time windowing — HOP (sliding) + the windowing TVF surface** —
  **implemented**. The `TABLE(TUMBLE|HOP(TABLE src, DESCRIPTOR(timecol), [slide,]
  size))` table-valued-function spelling (Feldera's q5 form), emitting
  `window_start` / `window_end` columns, parses to a new `WindowTableFunction`
  `FromClause` node. The resolver lowers it with **no new operator or plan node**:
  TUMBLE → one `ProjectPlan` appending `window_start = tumble_start(t, size)` /
  `window_end = window_start + size`; HOP → a `UnionAllPlan` of `size/slide` shifted
  projections, branch `k` assigning `window_start = tumble_start(t, slide) − k·slide`
  (each row fans out to every overlapping window). Constant day-time INTERVAL slide
  and size; size must be a whole multiple of slide; TIMESTAMP / whole-day DATE time
  column. Unlocks Nexmark q5. PBT-proven incremental≡batch under ±1 retractions.
  *Deferred:* HOP `GROUP BY window_start` is **not GC'd** (the per-branch `− k·slide`
  shift isn't followed by the monotonicity analyzer; the structurally-derived
  `bucket_floor − k·slide` frontier over-drops by up to a slide — a sound transform
  is `v → v − size`, which needs a custom-transform injection mechanism). So HOP
  state is unbounded under LATENESS today (correct, just not bounded) — a follow-on.
  A `(SELECT …)` subquery as the TVF data source is also deferred (base table only).
  **SESSION** (gap-merged, a genuinely stateful merge under retraction, unlocks
  q11) remains deferred — Feldera itself omits q11 / has no session-window support,
  so there is no apples-to-apples baseline.
- `LATENESS` bounds — **implemented** (bounded-history trace GC driven by a
  monotonicity analysis, the standard answer across long-running IVM engines:
  Feldera's `MonotoneAnalyzer` + `IntegrateTraceRetainKeysOperator`,
  Materialize's temporal filters, Flink's watermark-driven state expiry). A
  column declared `LATENESS d` in `CREATE TABLE` is lifted to
  `ScanPlan.ColumnLateness`; `MonotonicityAnalyzer`
  (`DbspNet.Sql/Plan/MonotonicityAnalyzer.cs`) propagates monotonicity through
  filters / projections / equi-joins (a join key, an outer join's preserved
  key included, is bounded by both sides' frontiers, as is the match key of a
  semi-join, anti-join or correlated scalar subquery) / the partition key and
  some order keys of a window / group keys / set ops —
  including monotone scalar functions (`date_trunc`, `dateadd`) and
  forward-shift arithmetic (`ts + interval`), carrying a frontier transform so a
  `date_trunc` group key is GC'd against the truncated bound; a per-column
  `LatenessOperator` drops late rows at the input and advertises a
  `max_seen − d` frontier; and the keyed stateful operators
  (`IncrementalAggregateOp`, inner / `LEFT` / `RIGHT` join, `DistinctOp`, and
  their spine siblings) garbage-collect sub-frontier trace state. GC reduces
  state, never output. The frontier source is persisted across snapshot. See
  ARCHITECTURE.md *LATENESS / bounded-history trace GC* and `README.md`.
  Not bounded: a `GROUP BY` on a `LATENESS` column above a `LEAD`, an
  uncorrelated scalar subquery, or a temporal filter with no disappear bound on
  that column. Rows of an old key still change there.
  Deferred follow-ons: duration-literal sugar (`'1' HOUR`) and a first-class
  `INTERVAL` type (the bound is written today as a plain integer in native
  units); GC on the typed-row fast path (`LATENESS` forces the structural
  compile); and a recursive-fixpoint retain-keys story
  (`SemiNaiveFixpointOperator`'s materialised `_r` still grows unbounded — only
  joins / aggregates / distinct are bounded so far).
- **Temporal filters (`NOW()` / `CURRENT_TIMESTAMP`)** — **implemented** (the
  `mz_now()`-style advancing-clock model; the headline streaming feature). An
  injected, monotone, persisted per-circuit logical clock (`RootCircuit.AdvanceTime`,
  microseconds; persisted in the snapshot manifest as `logical_time`) that
  `NOW()` resolves to, legal only in WHERE predicates of the form
  `key {<|<=|>|>=} NOW() [± constant day-time INTERVAL]` (both operand orders;
  `BETWEEN` folds into one window). The resolver folds these into a
  `TemporalFilterPlan`; `PlanToCircuit` compiles it to a time-driven
  `TemporalFilterOp` that emits inserts/retractions as the clock advances with
  no new input; a step reads only its input and the rows whose bound the clock
  crossed, found by time key in two heaps (#255). `NOW()` outside a sanctioned
  predicate is a resolve error. Correctness is the redefined oracle
  (incremental output at the final clock == batch with `NOW` = that clock); the
  clock doubles as a watermark so a windowed (disappear-bounded) filter GCs both
  its own state and a downstream `GROUP BY`/join/`DISTINCT` on the time-key. See
  [`now-and-temporal-filters.md`](now-and-temporal-filters.md). `CURRENT_DATE`
  is **implemented** as a day-granular form of the same clock; `CURRENT_TIME`
  is rejected by design (it wraps at midnight, so it is not monotone).
  Deferred: spine sibling; monotone-expression time-keys / non-direct-scan inputs
  for downstream GC; typed fast path; WAL per-tick clock recording.
- **[P3]** `WATERMARK` (experimental in Feldera).
- `append_only` table annotation — **landed**, Feldera's spelling:
  `CREATE TABLE t (…) WITH ('append_only' = 'true')`. Declares that the table's
  rows are only inserted, so its Z-set weights are non-negative. Load-bearing,
  not documentation: `PlanWeightPositivity` propagates it through the plan and
  it is what lets `NarrowAggregateInput` narrow the input of MIN / MAX /
  COUNT(DISTINCT) aggregates (`docs/design-row-representation.md` §18.6 —
  q4 −37 % ns/event at W=1). Unknown property keys are a resolve error.
  Deferred: other Feldera table properties, and any runtime policing of the
  declaration (it is a contract, like `NOT NULL`).
- **[P2]** `emit_final` view annotation. Feldera-specific.

### UDFs
- **[P2]** User-defined scalar, table, and aggregate functions. The
  prerequisite refactor — reifying the builtin scalar library behind an
  `IScalarFunction` registry (which also carries the monotone-function
  catalog hook for LATENESS, now landed) — is done; see
  [`scalar-function-registry.md`](scalar-function-registry.md). The remaining
  UDF-specific work is the registration surface and the determinism contract:
  scalar functions must be pure for incremental correctness, and the engine
  cannot verify a UDF's purity.

### Surface syntax

Lexer-level dialect niceties not parsed today. None affect expressive
power — each has an equivalent already supported — but they show up in
copy-pasted queries from other engines.

- **[P3]** Identifier quoting variants. Lexer accepts only double-
  quoted identifiers; backtick (MySQL) and `[bracket]` (T-SQL) are
  not recognised.
- **[P3]** Postgres `expr::type` cast syntax. Only `CAST(expr AS type)`
  is accepted.

### v1 resolver restrictions

Short list of places where DbspNet v1 is deliberately stricter than SQL /
Feldera. Each is enforced by `DbspNet.Sql.Plan.Resolver` with an explicit
`ResolveException`, so loosening is a localized change.

- ~~**[P1]** `GROUP BY` supports only bare column references.~~ **Done.**
  Expression grouping (`GROUP BY a + b`, `GROUP BY LENGTH(name)`,
  `GROUP BY CAST(ts AS DATE)`) is supported: the resolver accepts any scalar
  group-key expression (aggregates rejected), non-aggregated SELECT/HAVING
  sub-trees that equal a key read from its output column (matched by a
  structural `AstEqual`), and `PlanToCircuit` / `BatchPlanEvaluator` rekey by
  running compiled key delegates. A monotone key (e.g. `CAST(ts AS DATE)`) picks
  up a temporal filter's day-space GC frontier directly — no derived-table
  workaround. An integer literal is a position in the select list, counted after
  a star is expanded (`SELECT k, COUNT(*) FROM t GROUP BY 1` groups by `k`), as
  in PostgreSQL and Calcite; one past the list, or naming an aggregate, is
  refused. As in `ORDER BY`, any other expression (`-1`, `1 + 0`) is a key.
  A key, and an aggregate's argument, may hold a subquery (scalar, `EXISTS`,
  `IN`): it is a hidden column of the aggregate's input, evaluated for each row
  before the rows are grouped. The select list reads such a key where the item is
  the key's, by position; the same subquery written out again, in GROUP BY or
  HAVING, is not recognised as the item (see the subquery CSE entry below).
  A position naming an item with a subquery stays the constant n when the item
  reads no column but column keys, its subqueries' correlations included. Its
  value is then the same for every row of a group, the constant groups as the
  item would, and a change of the value moves the groups instead of every row:
  `SELECT (SELECT MAX(k) FROM t), COUNT(*) FROM t GROUP BY 1` has one group, and
  `GROUP BY 1, 2` under
  `SELECT k, (SELECT MAX(u.v) FROM t AS u WHERE u.k = t.k), COUNT(*) FROM t`
  groups by `k`. An item that reads another column is a key like any other, e.g.
  `GROUP BY 1` under `SELECT k + (SELECT MAX(k) FROM t), COUNT(*) FROM t`.
- ~~Outer joins require an equi-key~~ — **lifted.** `LEFT` / `RIGHT` / `FULL`
  joins accept a non-equi residual and need no equi-key at all (see the
  `[DONE]` outer-join entry under SQL surface → Query constructs).
- **[P1]** `SELECT *` is forbidden with `GROUP BY` / aggregates. Feldera
  (via Calcite) rewrites to an explicit column list during resolution.
- **[P1]** Scalar function library. Currently supported:
  `COALESCE`, `CAST`, `UPPER`, `LOWER`, `LENGTH`, `MD5`, `CONCAT`, `CONCAT_WS`,
  `SUBSTRING`/`SUBSTR`, `TRIM`/`LTRIM`/`RTRIM` (whitespace default or a
  custom char set), `REPLACE`, `POSITION(x IN y)`/`STRPOS`, `ABS`, `FLOOR`,
  `CEIL`/`CEILING`, `ROUND`, `POWER`, `SQRT`, `SIGN`, `LN`, `LOG`
  (base-10, or `LOG(b, x)`), `EXP`, `GREATEST`, `LEAST`, `NULLIF`, and the
  temporal functions `EXTRACT(field FROM …)` / `DATE_PART`, `DATE_TRUNC`,
  `DATEADD`, `DATEDIFF`. String functions are native UTF-8 / code-point.
  `MD5` (32-char lowercase hex over the UTF-8 bytes, PG/Spark-compatible) and
  `CONCAT_WS(sep, …)` (separator-join skipping NULL values; NULL sep → NULL)
  are structural-only.
  `LN`/`LOG`/`EXP` cast the operand to DOUBLE in the resolver, and so do
  `POWER` and `SQRT` a DECIMAL operand; the
  multi-arg string functions and the temporal functions fall back from the
  typed-row fast path to the structural compile (matching temporal
  arithmetic / comparison behaviour).
  `ROUND(x, n)` rounds half away from zero to any number of digits `n`, negative
  ones too (`ROUND(1234.5, -2)` is 1200); a DOUBLE or REAL with no digit that far
  is its own value, and a DECIMAL rounded past 38 digits is 0. A BIGINT `n` past
  INTEGER fails the step, as Feldera's cast of it does, and a NULL `n` gives NULL.
  An integer `x` is returned as it is, whatever `n` is, as in Feldera
  (PostgreSQL and DuckDB round `ROUND(15, -1)` to 20).
  `SIGN` takes its argument's type, as Calcite (`ReturnTypes.ARG0`) and Feldera
  do: -1, 0 or 1 as an INTEGER, BIGINT, REAL, DOUBLE or the argument's
  DECIMAL(p, s), and NaN for NaN (both zeros give 0.0). **Result-type change
  (2026-12-10, #24):** SIGN used to return INTEGER for every argument (and failed
  the step on NaN), so a view over `SIGN(x)` of a DOUBLE, REAL, BIGINT or DECIMAL
  now has a column of that type. SIGN of a nonzero DECIMAL(p, p) overflows: 1
  does not fit (Feldera's conversion panics there).
  Missing and commonly needed: other math (`SIN`/`COS`/`TAN`, `MOD`,
  `TRUNC`). `NOW`/`CURRENT_TIMESTAMP` is **not** a scalar function — it is
  non-deterministic (breaks the purity the registry and the incremental≡batch
  oracle rest on) and is instead **implemented as advancing temporal filters**
  (the `mz_now()` model): an injected, monotone, persisted logical clock legal
  only in sanctioned WHERE predicates (`ts {<|<=|>|>=} NOW() [± day-time
  INTERVAL]`), compiled to a time-driven operator that retracts rows as the
  clock advances. See [`now-and-temporal-filters.md`](now-and-temporal-filters.md)
  and the Streaming-extensions entry below. Deferred: `CURRENT_DATE` /
  `CURRENT_TIME`.
  **Dispatch routes through `ScalarFunctionRegistry`** (the `IScalarFunction`
  framework — phases 1–3 landed): every builtin is now a registry entry in
  `ScalarFunctionLibrary.cs`, the four parallel switches are gone, and
  `BuiltinScalarFunctions` / `TypedBuiltinScalarFunctions` remain only as
  implementation-helper libraries the entries delegate to. The
  `Monotonicity()` hook for LATENESS GC (phase 4) is landed —
  `date_trunc` / `dateadd` / `ts + interval` group keys keep bounded-history GC
  via a frontier transform. Still deferred: UDFs (phase 5). See
  [`scalar-function-registry.md`](scalar-function-registry.md). The keyword
  spellings
  `SUBSTRING(s FROM a FOR b)` and `TRIM(LEADING|TRAILING|BOTH … FROM …)`
  are not parsed — use the comma / char-set forms.
- **[DONE]** Typeless `NULL`. A bare `NULL` literal resolves to `SqlNullType`
  (the SQL "unknown" type), which unifies with any type — adopting the peer
  (nullable) — in `CommonComparableType` / `CommonNumericType`, and materialises
  to a typed null in `ResolveCast` / `MaybeCast`. So `NULL = 'x'`,
  `CASE WHEN … THEN NULL ELSE <date>`, and `CAST(NULL AS DATE)` all resolve now.
  `SqlNullType` is always nullable and should not reach the compiler; a
  context-free `SELECT NULL` leaves a null cell and forces structural compile
  (its `ClrType` is `object`, outside the typed-codec allowlist). One behaviour
  shift: aggregating a bare `NULL` (`SUM(NULL)`) now errors "numeric operand
  expected" rather than silently treating it as `INTEGER` — arguably more
  correct, and unexercised.
- **[P2]** Qualified-star beyond a single table alias. `SELECT t.*` works;
  `SELECT t.*, u.*` is not parsed specially (each star is an independent
  `SelectItem`, which is fine — just a reminder that aliasing collisions
  are the caller's problem).
- **[P2]** `LATERAL` derived tables. `FROM (SELECT …) x` works; Feldera
  also supports `LATERAL` where the derived subquery can reference earlier
  table aliases in the same FROM clause. Requires correlated-subquery
  machinery in the resolver.
- **[P2]** Scalar-subquery CSE across expression boundaries. The resolver
  dedups by structural AST equality, but C# record equality on
  `SelectStatement` (which embeds `IReadOnlyList` fields by reference)
  means two separate parses of the same subquery text do NOT compare
  equal. Workaround: use a CTE for guaranteed sharing, and a position for a
  `GROUP BY` key (`SELECT (SELECT …), COUNT(*) FROM t GROUP BY 1`). Fix would
  require a custom equality/hash on the parser AST.

## Runtime

- **[P1]** Nested / child circuits. Needed for recursive CTEs and some
  aggregate implementations. Explicit `TODO` in `Circuit/RootCircuit.cs`.
- Spine-backed Trace (layered LSM-style). Implemented in
  `DbspNet.Core.Operators.Stateful.Spine` —
  `SpineZSetTrace<TKey,TWeight>` and
  `SpineIndexedZSetTrace<TKey,TValue,TWeight>` hold the integral as a
  tiered sequence of immutable sorted-columnar batches, with
  configurable compaction (`ICompactionStrategy`,
  `TieredCompactionStrategy`). Every flat-trace operator has a
  spine-backed sibling: `SpineDistinctOp`,
  `SpineIncrementalAggregateOp`, `SpineIncrementalJoinOp`,
  `SpineIncrementalLeftJoinOp`. Per-batch Arrow IPC snapshot via
  `SpineSnapshot`; optional disk spill via `SpineSpillConfig` /
  `SpineIndexedSpillConfig` with per-batch bloom filters so probes
  typically don't touch disk. Exercised by unit tests and the trace
  microbenchmarks (`PureTraceBenchmark`, `DistinctBenchmark`).
  SQL compiler integration has landed: `PlanToCircuit.Compile(plan,
  snapshotCodecs, new CompileOptions { TraceFamily = TraceFamily.Spine })`
  routes the structural compile's stateful sites through the spine
  builders (supplying a `StructuralRowComparer` for the sorted
  batches), validated by a spine pass of the random-query PBT and by
  spine snapshot round-trip tests. See `docs/persistence.md` "What
  ships in (D) — spine".
  Spine on the typed-row fast path — **implemented**. `TypedRowEmitter`
  emits `IComparable<TSelf>` + non-generic `IComparable` on every
  generated struct (lexicographic field compare via `Comparer<T>.Default`,
  consistent with the emitted `IEquatable<TSelf>`), so the spine builders'
  default `Comparer<TKey>.Default` fallback works without a per-schema
  comparer. `TypedPlanCompiler` dispatches Distinct / inner / left / right
  joins / aggregate to the spine sibling when `CompileOptions.TraceFamily`
  is `Spine` (see `Emit{Distinct,InnerJoin,LeftJoin,Aggregate}` and the
  `InvokeSpine*` reflection wrappers). `PlanToCircuit` no longer gates
  the typed pipeline on `TraceFamily.Flat`. Verified by the existing
  spine-PBT and SQL compile tests plus dedicated
  `SpineCompileTests.Spine{Distinct,Aggregate,InnerJoin,LeftJoin}_ClosesOverTypedRow`
  that inspect the spine ops' closed generic args. Deferred follow-ons:
    - ~~**[P1]** `RecursiveCteOp` has no spine sibling.~~ **Done.** Recursive
      CTEs honour `TraceFamily.Spine`: the nested fixpoint circuit's import-
      relation integrals use a `SpineZSetTrace` (via the `IImportTrace`
      abstraction, with per-batch snapshot), the same family as every other
      stateful site. The recursive body itself is stateless, so the import
      integral is the only trace. Covered by the spine arm of
      `RecursiveCtePbtTests` and a spine snapshot round-trip.
    - **[P2]** Trace-size-driven automatic flat/spine decision — today
      it's an explicit caller toggle.
- Trace compaction / waterline — **implemented** for the spine traces.
  Each spine batch tracks its `(min, max) monotone-key projection` (set
  at construction from a `Func<TKey, long>` supplied to the trace),
  letting `SpineZSetTrace.DropKeysBelow` and
  `SpineIndexedZSetTrace.DropKeysBelow` dispatch per batch: whole-batch
  drop when the batch's max projection is below the frontier (with
  spill-file delete), keep-in-place when its min projection is at or
  above, and mask-filter when the batch is mixed. Batch ordering and
  level layout are preserved, so the tiered compaction strategy's
  insertion-order assumption stays intact and above-frontier batches
  consolidate on the normal compaction schedule rather than via a
  global rebuild on every frontier advance. Cost is O(touched batches)
  per call, not O(retained state). Deferred follow-ons:
    - **[P2]** Within-group value-monotone consolidation. Today's
      analyzer only flags outer/group keys; an indexed trace whose
      `TValue` carries its own monotone column could consolidate
      per-(key, value) histories more aggressively. Needs
      `MonotonicityAnalyzer` extension.
    - **[P2]** Frontier-aware compaction strategy.
      `ICompactionStrategy` only sees `SpineState`-of-counts; a strategy
      that proactively merges sub-frontier-heavy levels would compact
      hot keys faster than batch-count alone.
- **[P2]** Multi-threaded circuit execution *within* a single replica's
  `step()` — operators in one circuit still run serially. The cross-replica
  data-parallel path is separate (next entry).
- Data-parallel execution (`ParallelCircuit`) — **implemented**. W identical
  replicas, each on its own thread, advanced in lockstep; the SQL planner places
  an `exchange` at every key-sensitive boundary (`TypedPlanCompiler.CompileParallel`)
  so the gathered result is independent of W. Ingest and egest are parallel too:
  `ParallelIngestor` encodes + shards a pushed batch on the worker threads (two
  phases over `ParallelCircuit.RunDataParallel`, above a 4096-row threshold), and
  egest decodes per-worker and concatenates when the compiler proves the output
  shards are key-disjoint (`ShardDisjoint` propagation: scan → filter → injective
  projection), falling back to the serial Z-set sum otherwise. Deferred follow-ons:
    - **[P2]** Disjoint gather for non-linear outputs. Today only the
      exchange-free linear path (scan/filter/injective-projection) is proven
      disjoint; terminal GROUP BY / DISTINCT / join outputs are disjoint by their
      exchange key too but are conservatively serial-combined. Tracking the shard
      key through those operators (or a terminal whole-output-row exchange) would
      let large join/distinct outputs gather in parallel. Group-by aggregate
      outputs are small, so they don't gate wall-clock.
    - **[P3]** Server GC is effectively required for the parallel ingest/egest to
      scale — the encode/decode allocates on every worker thread, and workstation
      GC stops them all on each collection. The benchmark project sets
      `ServerGarbageCollection`; a host embedding `ParallelCircuit` should too.
    - **[P3]** Typed (unboxed) staging arrays in `ParallelIngestor` — the encode
      phase boxes each emitted row into an `object[]`; a reflection-allocated
      `TRow[]` would drop the per-row box.
- **[P3]** Dynamic / polymorphic operators (Feldera's `dynamic` module).

## Compiler

- **[P1]** Logical-plan optimizer — partial. <c>DbspNet.Sql.Optimizer.PlanOptimizer</c>
  does predicate pushdown (through Project, InnerJoin + outer-join-safe,
  UnionAll, Distinct, Difference, and, for a conjunct that cannot raise, the
  scalar subquery joins; adjacent-filter merging; a conjunct on a
  side the join pads with NULLs stays above the join, which for a FULL join is
  every side-only conjunct: before 2026-12-21 a FULL join took them below it,
  and the optimized path, so every program, returned the other side's unmatched
  rows padded; the join is not reduced to an inner or one-sided one under a
  conjunct that rejects its padded rows, as a fuller optimizer would), projection
  composition, and aggregate-input column pruning (inserts a narrowing
  <c>ProjectPlan</c> between <c>AggregatePlan</c> and its input when
  the input carries more columns than the aggregate references). Still
  deferred: <b>general top-down column liveness</b> across joins,
  <b>constant folding</b>, and <b>join reordering</b> (needs
  statistics). Without it a comma join of tables that nothing links to those before
  them builds their product. The batch evaluator, which evaluates a query as written, builds
  that of every comma join: the sqllogictest gate skips a query whose join would build more
  than 100,000 pairs (class `join-reordering`; most of select5, whose
  joins of up to 23 tables are linked only by later predicates). The optimizer is not invoked automatically from
  <c>PlanToCircuit.Compile</c> — callers opt in with
  <c>Compile(Optimize(plan))</c>.
- **[P1]** Subquery decorrelation — **done** in the resolver (Query constructs,
  correlated subqueries).
- **[P2]** Common subexpression elimination — **intra-view done**
  (`Optimizer/PlanCse.cs`, hash-consing to a DAG + per-reference compile
  memo on both compile paths; Calcite's `CommonRelSubExprRegisterRule`).
  Cross-view CSE for the program path is designed and gated on the
  batch-1 corpus (`docs/design-cross-view-cse.md`).
- **[P2]** Circuit-level optimizer (Feldera's `CircuitOptimizer`).
- **[P3]** Calcite's RBO rule set (~170 `CoreRules` constants). We implement
  ~11 of them under other names (pushdown, projection fusion, aggregate-input
  narrowing, column pruning, CSE); ~60 are structurally inapplicable (no
  `Calc` / `Values` / `Sample` / `Correlate` / standalone `Sort` node). The
  triage of the remainder — which are worth porting under an *incremental*
  cost model, which are actively harmful, and a measured site census over the
  Nexmark + fraud corpora — is `docs/research-calcite-rules.md`
  (instrument: `dotnet run --project src/DbspNet.Benchmarks -c Release -- rulecensus`).
- Row layout — typed fast path landed. `TypedPlanCompiler` walks a
  `LogicalPlan` and builds a circuit whose streams carry per-schema
  emitted structs from `TypedRowEmitter` instead of `StructuralRow`.
  `PlanToCircuit.Compile` tries the typed path first and falls back to
  the structural compile when the plan or any subexpression is outside
  the typed pipeline's scope; only the input / output boundaries pay a
  structural↔typed conversion. Snapshot codecs flow through via a
  typed adapter so the on-disk format stays compatible across the two
  paths. Remaining work — extending the typed-supported plan / scalar
  surface so the structural fallback fires less often (currently
  supports `ScanPlan`, `FilterPlan`, `ProjectPlan`, INNER `JoinPlan`,
  and via a hybrid lift: aggregates, set ops, CTEs, recursive CTE,
  scalar subqueries).
- **[P2]** Expression-compiler CAST matrix. v1 supports numeric↔numeric,
  numeric↔string, bool→string, string↔temporal (date/time/timestamp),
  string↔interval, cross-temporal `date ↔ timestamp`
  (`ExpressionCompiler.cs`: `CAST(timestamp AS date)` floors to the day,
  `CAST(date AS timestamp)` yields midnight), and numeric→timestamp
  (`CAST(bigint AS timestamp)`, value = MICROSECONDS since epoch, matching
  DuckDB; both compile paths). Missing: string→bool (`'t'`/`'f'`),
  decimal-precision-aware numeric narrowing, and numeric→date/time.
  Note the numeric→timestamp UNIT is a semantic choice — Spark/Hive read it as
  SECONDS; switch by scaling in the two `IsNumeric… && dstClr == Timestamp` arms.

## Type system edge cases

- **[P1]** Implicit-to-explicit type coercion rules matching PostgreSQL.
  Partially done: **DATE ↔ TIMESTAMP** comparison coerces the DATE to a midnight
  TIMESTAMP (`CommonComparableType`), matching PostgreSQL / Spark — used by the
  TPC-DI temporal-validity `BETWEEN` joins. **Numeric ↔ string** comparison
  coercion (`BIGINT = VARCHAR`) is available as an **opt-in seam**
  (`NumericStringCoercionMode`, default OFF = PostgreSQL-faithful): when enabled,
  the string operand coerces to the numeric type, in a comparison and in `NULLIF`
  (which compares as `=` does and returns its first argument as written). Off by default because PG
  *rejects* the pair for a column comparison, but SQL Server / Oracle / MySQL /
  DuckDB / Spark / Calcite (Feldera) all coerce — all three ivm-bench engines do,
  so the benchmark harness turns it on (`dim_account`'s `USING (broker_id)`).
- `OVERFLOW` semantics on integer arithmetic — **implemented**: INTEGER / BIGINT `+`, `-`, `*`
  and unary minus are checked on both expression compilers and fail the step, as Feldera and
  DuckDB do (they wrapped until the DuckDB reference oracle found it, docs/design-robustness.md).
- **[P2]** Floating-point edge cases: NaN, ±Inf, subnormals. Done: NaN is one value, equal to
  itself and above every other value in comparisons, MIN / MAX, ORDER BY, TOP-K and GREATEST /
  LEAST (`SqlValueOrder`, Feldera's `OrderedFloat` order); DOUBLE / REAL text is Feldera's ryu
  format. `SIGN(NaN)` is NaN (#24). A -0.0 divisor divides as +0.0, so `1 / x` and
  `POWER(x, -1)` are +Infinity for both zeros (#23): equal values give equal results, at the
  cost of IEEE's signed infinity, where Feldera's `fp_div` and DuckDB return -Infinity.
- Decimal precision/scale overflow — **implemented** for arithmetic, casts, SUM (checked
  on the group's result, as Feldera's final cast) and ROUND / FLOOR / CEIL (a carry past the
  precision); docs/design-data-errors.md. The result type is still not widened as Calcite does
  (SUM keeps its argument's precision, as in Feldera).
- **[P2]** `CAST(text AS DECIMAL)` takes plain decimal notation only (`[+|-]digits[.digits]`):
  an exponent (`'1e1'`, `'1.5E-3'`) is a `FormatException`, where Feldera's parser
  (`crates/fxp`) accepts it. A clean error, not a wrong value; the decimal library has no
  exponent parse. A plain-notation number too large for the type is an `OverflowException`,
  however many digits it has.

## Test surface

- **[P2]** SqlLogicTest harness integration. Feldera's SLT suite is the
  gold standard for compatibility testing.
- **[P2]** TPC-H, NEXMark benchmarks.

## Non-goals

Items explicitly *not* on the roadmap, recorded so future contributors
don't ask whether they should be.

- **Higher-order IVM** (DBToaster-style recursive differencing — the
  delta of the delta of the delta…). DBToaster reports 3–6 orders of
  magnitude over re-evaluation by materialising every derivative as
  its own view, but both DBSP/Feldera and Materialize deliberately
  stop at first-order incremental over the IR. The complexity cost is
  large and the win shape doesn't match streaming workloads (it's
  strongest for analytical refresh-on-update on small dimension
  tables). DbspNet follows DBSP/Feldera here — first-order only.
