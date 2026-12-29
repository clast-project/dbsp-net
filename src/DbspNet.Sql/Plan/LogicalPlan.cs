// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Plan;

/// <summary>
/// Root of the logical-plan tree. Every plan carries its output
/// <see cref="Schema"/>; the plan→circuit compiler
/// (<c>DbspNet.Sql.Compiler.PlanToCircuit</c>) walks these records to build
/// the DBSP runtime graph.
/// </summary>
public abstract record LogicalPlan(Schema Schema);

/// <summary>
/// Scan of a base table. <see cref="ColumnLateness"/> maps a column index to
/// its declared <c>LATENESS</c> bound in the column's native units (microseconds
/// for temporal columns, a raw offset for integer logical-time columns); absent
/// keys carry no lateness. The monotonicity analyzer seeds from these, and the
/// compiler uses the bound to build the column's frontier.
/// </summary>
/// <param name="AppendOnly">
/// The table's declared <c>WITH ('append_only' = 'true')</c> property, lifted from
/// the catalog. True ⇒ the scan's Z-set weights are non-negative at every tick,
/// which unlocks the rewrites gated on that (<c>PlanWeightPositivity</c>). A
/// contract the engine does not police — see <c>docs/design-row-representation.md</c> §18.6.
/// </param>
public sealed record ScanPlan(
    string TableName,
    Schema Schema,
    IReadOnlyDictionary<int, long>? ColumnLateness = null,
    bool AppendOnly = false) : LogicalPlan(Schema);

/// <summary>
/// Reference to a <c>WITH name AS (...)</c> CTE definition. Reference
/// equality (not structural) drives the plan→circuit compiler's deduplication:
/// two <see cref="CteScanPlan"/>s that share a <see cref="CteRef"/> instance
/// compile to a single shared subcircuit stream.
/// </summary>
/// <remarks>
/// <see cref="Plan"/> is settable so recursive-CTE resolution can create the
/// ref before the plan exists (the recursive body references itself, so the
/// ref must be in scope while the body is resolved, and the body becomes the
/// ref's plan once constructed).
/// </remarks>
public sealed class CteRef
{
    public CteRef(string name, LogicalPlan plan)
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(plan);
        Name = name;
        Plan = plan;
    }

    public string Name { get; }

    public LogicalPlan Plan { get; internal set; }
}

/// <summary>
/// Reads rows produced by a CTE. The runtime stream is identical for every
/// scan of the same <see cref="CteRef"/>; the <see cref="Schema"/> may differ
/// per scan only in column qualifier (<c>FROM cte AS c</c> vs <c>FROM cte</c>).
/// </summary>
public sealed record CteScanPlan(CteRef Cte, Schema Schema) : LogicalPlan(Schema);

/// <summary>
/// A recursive CTE: <c>WITH RECURSIVE r AS (base UNION ALL step(r))</c>.
/// <see cref="BasePlan"/> is the union of the non-self-referencing branches;
/// <see cref="RecursivePlan"/> is the union of the branches that reference
/// <see cref="SelfRef"/>. This compiles onto the Core nested-circuit (fixpoint)
/// primitive, which drives the body to a per-tick least fixpoint.
/// </summary>
/// <remarks>
/// Equality on this record is reference-based to avoid cycles (the plan
/// contains a CteRef whose Plan points back at this record, and inside
/// RecursivePlan there can be CteScanPlans referencing that CteRef).
/// </remarks>
public sealed record RecursiveCtePlan(
    LogicalPlan BasePlan,
    LogicalPlan RecursivePlan,
    CteRef SelfRef,
    Schema Schema) : LogicalPlan(Schema)
{
    // Override structural equality — records' default walks into every field,
    // which would infinite-loop across the CteRef.Plan back-edge.
    public bool Equals(RecursiveCtePlan? other) => ReferenceEquals(this, other);

    public override int GetHashCode() => System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(this);
}

public sealed record FilterPlan(LogicalPlan Input, ResolvedExpression Predicate)
    : LogicalPlan(Input.Schema);

/// <summary>The value space an advancing-clock temporal filter compares in —
/// fixed by the niladic clock spelling and the type of its time-key.</summary>
public enum TemporalClock
{
    /// <summary><c>NOW()</c> / <c>CURRENT_TIMESTAMP</c> against a <c>TIMESTAMP</c>
    /// key: clock, key, and offsets are all microseconds since epoch. The
    /// comparison is linear in the raw clock.</summary>
    Timestamp,

    /// <summary><c>CURRENT_DATE</c> against a <c>DATE</c> key: clock, key, and
    /// offsets are all <em>whole days</em> since epoch. The µs clock is floored
    /// to its day-number (<see cref="DbspNet.Sql.TypeSystem.Date32.DayNumberFloor"/>)
    /// before the comparison, so it is linear in <c>truncate_to_day(now)</c>, not
    /// in <c>now</c> — which is why this needs its own clock unit rather than
    /// being a third spelling of the timestamp case.</summary>
    Date,
}

/// <summary>
/// A temporal filter (the <c>mz_now()</c>-style advancing-clock predicate).
/// Keeps each input row only while the logical clock lies inside the row's
/// validity window, derived from the row's <see cref="TimeKey"/> and the
/// constant offsets the user wrote (e.g.
/// <c>WHERE ts &gt; NOW() - INTERVAL '1' HOUR AND ts &lt;= NOW()</c>). Unlike an
/// ordinary <see cref="FilterPlan"/>, validity changes <i>as the clock
/// advances, with no new input</i>: a row is retracted on the tick the clock
/// crosses its upper bound and inserted when the clock reaches its lower bound.
/// Compiles to the time-driven <c>TemporalFilterOp</c>.
/// </summary>
/// <remarks>
/// <para>All bounds are affine in <see cref="TimeKey"/>. The row is valid at
/// logical time <c>now</c> iff
/// <c>now {&gt;|&gt;=} TimeKey + AppearOffset</c> (when an appear bound is
/// present) <b>and</b> <c>now {&lt;|&lt;=} TimeKey + DisappearOffset</c>
/// (when a disappear bound is present); inclusivity is carried by
/// <see cref="AppearInclusive"/> / <see cref="DisappearInclusive"/>. A null
/// offset means that side is unbounded. A null <see cref="TimeKey"/> value at
/// runtime (nullable key) is never valid.</para>
/// <para><see cref="Clock"/> fixes the unit of <c>now</c>, the extracted
/// <see cref="TimeKey"/>, and the offsets: microseconds since epoch for
/// <see cref="TemporalClock.Timestamp"/>, whole days since epoch for
/// <see cref="TemporalClock.Date"/>. The compiler runs the µs logical clock
/// through the matching transform before the operator (and the downstream-GC
/// frontier) sees it.</para>
/// <para>Schema is the input's, unchanged — a temporal filter only restricts
/// which rows survive, never their shape.</para>
/// </remarks>
public sealed record TemporalFilterPlan(
    LogicalPlan Input,
    ResolvedExpression TimeKey,
    long? AppearOffset,
    bool AppearInclusive,
    long? DisappearOffset,
    bool DisappearInclusive,
    TemporalClock Clock) : LogicalPlan(Input.Schema);

/// <summary>
/// One <c>ORDER BY</c> sort key for a <see cref="TopKPlan"/>: an expression
/// evaluated over the input row, a direction, and where NULLs sort.
/// <see cref="NullsFirst"/> is already resolved from the SQL default
/// (<c>ASC</c> ⇒ NULLS LAST, <c>DESC</c> ⇒ NULLS FIRST) or the explicit
/// <c>NULLS FIRST|LAST</c> the user wrote.
/// </summary>
public sealed record SortKey(ResolvedExpression Expression, bool Descending, bool NullsFirst);

/// <summary>
/// Incremental TOP-K: keep the rows of <see cref="Input"/> occupying sort
/// positions <c>[Offset, Offset + Limit)</c> under the <see cref="SortKeys"/>
/// order (a total order — ties broken by the full row). Maintained as rows
/// enter/leave that window under retraction. <see cref="Limit"/> null means
/// "to the end" (an <c>OFFSET</c> with no <c>LIMIT</c>); <see cref="Offset"/>
/// null means 0. Schema is the input's, unchanged — TOP-K only restricts
/// which rows survive, never their shape.
/// </summary>
/// <remarks>
/// Row order is unobservable in the output Z-set, so a bare <c>ORDER BY</c>
/// (no limit/offset) never produces this node — the resolver returns the input
/// plan directly. This node is therefore only built when a bound is present.
/// </remarks>
public sealed record TopKPlan(
    LogicalPlan Input,
    IReadOnlyList<SortKey> SortKeys,
    long? Limit,
    long? Offset) : LogicalPlan(Input.Schema);

/// <summary>
/// Incremental partitioned TOP-K — the <c>ROW_NUMBER</c> / <c>RANK</c> /
/// <c>DENSE_RANK</c> window functions restricted to the SQL filter pattern
/// <c>… OVER (PARTITION BY p ORDER BY o) &lt;= Limit</c>. Within each partition
/// (the <see cref="PartitionKeys"/> grouping) it keeps the rows whose rank under
/// <see cref="SortKeys"/> is <c>&lt;= Limit</c>, maintained as rows enter and
/// leave that window under retraction.
/// </summary>
/// <remarks>
/// The rank value is never materialised — it only drives the cut at
/// <see cref="Limit"/>, so the schema is the input's, unchanged (rows are
/// filtered, never widened). <see cref="PartitionKeys"/> and the
/// <see cref="SortKey.Expression"/>s are resolved against <see cref="Input"/>;
/// any that reference a column not in the inner select list are carried as
/// hidden trailing columns on <see cref="Input"/> and stripped by a projection
/// the resolver places above this node.
/// </remarks>
public sealed record PartitionedTopKPlan(
    LogicalPlan Input,
    IReadOnlyList<ResolvedExpression> PartitionKeys,
    IReadOnlyList<SortKey> SortKeys,
    RankFunction Function,
    long Limit) : LogicalPlan(Input.Schema);

/// <summary>
/// A ranking window function — <c>ROW_NUMBER</c> / <c>RANK</c> / <c>DENSE_RANK</c>
/// <c>OVER (PARTITION BY p ORDER BY o …)</c> — emitted as a new output column
/// appended to every input row (the general form, not the <c>… &lt;= k</c>
/// TOP-K filter pattern of <see cref="PartitionedTopKPlan"/>). Within each
/// partition (the <see cref="PartitionKeys"/> grouping) every row is assigned its
/// rank under <see cref="SortKeys"/> and re-emitted widened by that rank; an
/// insert shifts the rank of every later row in the partition, so the operator
/// recomputes the whole touched partition (positional, no value-range bound).
/// </summary>
/// <remarks>
/// Unlike a window aggregate, ranking is positional — it never measures distance
/// between key values — so it accepts any number of ORDER BY keys with mixed
/// directions (mirroring <see cref="WindowOffsetPlan"/>); <c>RANK</c> /
/// <c>DENSE_RANK</c> detect tie groups from the ORDER BY keys alone.
/// <see cref="Schema"/> is <see cref="Input"/>'s columns followed by one BIGINT
/// rank column. The widened rows are mapped to the user's select list (including
/// when the rank is nested in an expression, e.g. <c>ROW_NUMBER() OVER (…) = 1</c>
/// inside a CASE) by a <see cref="ProjectPlan"/> the resolver places above.
/// </remarks>
public sealed record PartitionedRankPlan(
    LogicalPlan Input,
    IReadOnlyList<ResolvedExpression> PartitionKeys,
    IReadOnlyList<SortKey> SortKeys,
    RankFunction Function,
    Schema Schema) : LogicalPlan(Schema);

/// <summary>
/// Resolved <c>RANGE</c> frame for a <see cref="WindowAggregatePlan"/>. The upper
/// bound is always <c>CURRENT ROW</c> in v1; <see cref="Preceding"/> is the lower
/// bound's distance in the <see cref="WindowAggregatePlan.OrderKey"/>'s native
/// units (µs for <c>TIMESTAMP</c>/<c>TIME</c>, whole days for <c>DATE</c>, the
/// integer itself for <c>INT</c>/<c>BIGINT</c>), or <c>null</c> for
/// <c>UNBOUNDED PRECEDING</c> (a running aggregate). Membership is by ORDER BY
/// <em>value</em>, so equal-key peers — including the current row — share a frame.
/// </summary>
public sealed record WindowFrameBounds(long? Preceding);

/// <summary>
/// Window aggregates — <c>SUM/COUNT/AVG/MIN/MAX(x) OVER (PARTITION BY p
/// [ORDER BY o RANGE …])</c> emitted as new output columns appended to every
/// input row. The per-row window is one of three shapes:
/// <list type="bullet">
/// <item><see cref="OrderKey"/> null ⇒ the whole partition (every row gets the
/// partition-wide aggregate).</item>
/// <item><see cref="OrderKey"/> set, <see cref="Frame"/>.<see cref="WindowFrameBounds.Preceding"/>
/// null ⇒ a running aggregate (<c>UNBOUNDED PRECEDING AND CURRENT ROW</c>).</item>
/// <item><see cref="OrderKey"/> set, <see cref="WindowFrameBounds.Preceding"/>
/// a constant ⇒ a bounded rolling aggregate (GC-able under LATENESS / clock
/// watermarks).</item>
/// </list>
/// </summary>
/// <remarks>
/// <see cref="PartitionKeys"/>, the <see cref="SortKey.Expression"/>, and each
/// <see cref="AggregateCall.Argument"/> are resolved against <see cref="Input"/>
/// (which exposes the full pre-window FROM/WHERE schema, so they may be any
/// scalar expression). <see cref="Schema"/> is <see cref="Input"/>'s columns
/// followed by one result column per aggregate. The widened rows are mapped to
/// the user's select list by a <see cref="ProjectPlan"/> the resolver places
/// above this node.
/// </remarks>
public sealed record WindowAggregatePlan(
    LogicalPlan Input,
    IReadOnlyList<ResolvedExpression> PartitionKeys,
    SortKey? OrderKey,
    WindowFrameBounds? Frame,
    IReadOnlyList<AggregateCall> Aggregates,
    Schema Schema) : LogicalPlan(Schema);

/// <summary>
/// One window offset-function call inside a <see cref="WindowOffsetPlan"/>.
/// <see cref="Value"/> is the expression read from the selected row;
/// <see cref="Kind"/> selects which row (LAG/LEAD use <see cref="Offset"/>, the
/// non-negative row distance; FIRST_VALUE/LAST_VALUE read the partition's first /
/// last row); <see cref="Default"/> is the constant returned when the selected
/// row falls outside the partition (<c>null</c> ⇒ SQL NULL; unused by
/// FIRST_VALUE/LAST_VALUE, whose row always exists).
/// </summary>
public sealed record OffsetFunctionCall(
    ResolvedExpression Value,
    long Offset,
    OffsetKind Kind,
    object? Default,
    SqlType ResultType);

/// <summary>
/// Window offset functions — <c>LAG/LEAD(expr [, offset [, default]])</c> and
/// <c>FIRST_VALUE/LAST_VALUE(expr)</c> <c>OVER (PARTITION BY p ORDER BY o)</c> —
/// emitted as new output column(s) appended to every input row. Positional (by
/// row, not value): the value is read from the row selected by each function's
/// <see cref="OffsetFunctionCall.Kind"/> in the partition's <see cref="OrderKeys"/>
/// ordering (keys applied left to right; ties broken by the full row; a weight-<c>w</c>
/// row occupies <c>w</c> consecutive positions). FIRST_VALUE/LAST_VALUE span the whole
/// partition (UNLIMITED RANGE). Lowered to a <c>PartitionedOffsetOp</c>.
///
/// Unlike <see cref="WindowAggregatePlan"/>, this family accepts any number of ORDER BY
/// keys with mixed directions: it only ever compares rows, never measures distance
/// between key values, so no single-scalar arithmetic key is required.
/// <see cref="OrderKeys"/> is non-empty (an ORDER BY is mandatory).
/// </summary>
public sealed record WindowOffsetPlan(
    LogicalPlan Input,
    IReadOnlyList<ResolvedExpression> PartitionKeys,
    IReadOnlyList<SortKey> OrderKeys,
    IReadOnlyList<OffsetFunctionCall> Functions,
    Schema Schema) : LogicalPlan(Schema);

/// <summary>
/// <c>UNION ALL</c> of two or more branches. Every branch has been
/// projection-aligned to <see cref="Schema"/> (same arity and per-column
/// types). Compiles to successive Z-set additions in the runtime.
/// </summary>
public sealed record UnionAllPlan(
    IReadOnlyList<LogicalPlan> Branches,
    Schema Schema) : LogicalPlan(Schema);

/// <summary>
/// Dedup a Z-set to set semantics — every row with strictly-positive
/// accumulated weight emits as weight 1; transitions to non-positive
/// weight emit retractions. Compiles to the Core <c>Distinct</c> operator.
/// Used by <c>UNION</c> / <c>INTERSECT</c> / <c>EXCEPT</c> rewrites.
/// </summary>
public sealed record DistinctPlan(LogicalPlan Input)
    : LogicalPlan(Input.Schema);

/// <summary>
/// Pointwise Z-set difference — <c>A − B</c>. Same-schema inputs.
/// Used by <c>EXCEPT</c> rewrites: <c>Distinct(a) − Intersect(a, b)</c>.
/// </summary>
public sealed record DifferencePlan(LogicalPlan Left, LogicalPlan Right)
    : LogicalPlan(Left.Schema);

/// <summary>
/// Appends one "hidden" column per (uncorrelated) scalar subquery to the
/// input schema, each computed by cross-joining the input with the
/// subquery's output on a unit key. An empty subquery result contributes
/// <c>NULL</c>; a non-empty result contributes its single value. &gt;1 rows in
/// the subquery at runtime is undefined (v1 does not validate).
/// </summary>
public sealed record ScalarSubqueryJoinPlan(
    LogicalPlan Input,
    IReadOnlyList<LogicalPlan> Subqueries,
    Schema Schema) : LogicalPlan(Schema);

public sealed record ProjectionItem(ResolvedExpression Expression, string Name, ColumnQualifier? Qualifier = null);

public sealed record ProjectPlan(
    LogicalPlan Input,
    IReadOnlyList<ProjectionItem> Projections,
    Schema Schema) : LogicalPlan(Schema);

/// <param name="Spread">The pairs of an inner join without a key are spread over the workers
/// (<see cref="DbspNet.Core.Circuit.WorkerGrid"/>) instead of joined on one. Set where a correlated subquery is evaluated
/// for the values of the outer rows and no equality links the two; the state of a cross join a query writes stays where
/// it has been.</param>
public sealed record JoinPlan(
    LogicalPlan Left,
    LogicalPlan Right,
    DbspNet.Sql.Parser.Ast.JoinType JoinType,
    IReadOnlyList<JoinEquality> EquiKeys,
    ResolvedExpression? Residual,
    Schema Schema,
    bool AllowNullKeys = false,
    [property: FingerprintedWhenSet] bool Spread = false) : LogicalPlan(Schema);

/// <summary>One equi-join key for a <see cref="SemiJoinPlan"/> or a <see cref="CorrelatedScalarSubqueryJoinPlan"/>:
/// an outer-side expression matched against a fixed inner-side column index. A key is SQL's equality, where NULL
/// matches nothing, unless it is a <see cref="NullSafeSemiJoinEqui"/>.</summary>
public record SemiJoinEqui(
    ResolvedExpression OuterKey,
    int InnerColumnIndex,
    SqlType Type);

/// <summary>A key that is <c>IS NOT DISTINCT FROM</c>: NULL matches NULL. The decorrelator's keys over the outer
/// values a subquery reads are, since a subquery is evaluated for a NULL as for any other value.</summary>
/// <remarks>A record of its own and not a property of the other, so that the <see cref="PlanFingerprint"/> of a plan
/// without one is what it was.</remarks>
public sealed record NullSafeSemiJoinEqui(
    ResolvedExpression OuterKey,
    int InnerColumnIndex,
    SqlType Type) : SemiJoinEqui(OuterKey, InnerColumnIndex, Type);

/// <summary>
/// Semi-join (equi-keyed): keep every row of <see cref="Input"/> whose
/// projection of <see cref="EquiKeys"/>' outer-side expressions matches at
/// least one row in <see cref="Subquery"/> on the corresponding inner-column
/// indices. Output schema is <see cref="Input"/>'s schema unchanged (the
/// subquery side is consumed by the match check). Compiles to
/// <c>Distinct(Subquery) ⋈ Input</c> on the equi-key tuple + project outer
/// columns. Used for both the WHERE-level <c>x IN (subquery)</c> rewrite
/// (uncorrelated → one equi-key) and the correlated-IN decorrelation
/// (correlated → N+1 equi-keys covering the IN-probe plus each correlation
/// column).
/// </summary>
/// <remarks>
/// <para>NULL semantics match the SQL WHERE shape: <c>NULL</c> outer-key
/// rows are dropped (equi-join filters NULL keys); <c>NULL</c> values in the
/// subquery never match (same).</para>
/// <para><see cref="IsAnti"/> is reserved for future <c>NOT IN (subquery)</c>
/// (anti-semi-join). Always <c>false</c> in v1; resolver rejects the
/// negated form with an explicit "deferred" message.</para>
/// </remarks>
public sealed record SemiJoinPlan(
    LogicalPlan Input,
    LogicalPlan Subquery,
    IReadOnlyList<SemiJoinEqui> EquiKeys,
    bool IsAnti = false) : LogicalPlan(Input.Schema);

/// <summary>
/// Correlated scalar-subquery LEFT JOIN: appends one nullable column to
/// every row of <see cref="Input"/>, computed as the
/// <see cref="ScalarColumnIndex"/> column of the inner subquery for the
/// row whose correlation tuple (per <see cref="CorrelationKeys"/>)
/// matches the outer row, or <see cref="EmptyValue"/> when no inner row matches.
/// </summary>
/// <remarks>
/// <para><b>Why a separate node from <see cref="ScalarSubqueryJoinPlan"/>:</b>
/// uncorrelated scalar subqueries are batched in a single node (one
/// hidden column per subquery) using a 0-column unit key. Correlated
/// scalar subqueries each need their own key tuple, so they're layered
/// individually — mirrors the IN/EXISTS separation between
/// <see cref="SemiJoinPlan"/> and the uncorrelated batched form.</para>
/// <para><b>Subquery shape (post-decorrelation):</b>
/// <c>[__corr_0, ..., __corr_N, scalar_value]</c>. The first N columns
/// are projected from the inner's aggregate GROUP BY (the correlation
/// columns); the last column is the original scalar value the user
/// referenced.</para>
/// <para><b>No matching row:</b> the subquery then runs over no rows. Grouped only by the
/// correlation keys, it still has one row there, the empty-set row of its aggregate (COUNT 0, the
/// rest NULL), which the decorrelated aggregate cannot produce: it has no group for the key.
/// <see cref="EmptyValue"/> is the scalar over that row, a closed expression evaluated for each
/// outer row with no match, also one whose key is NULL; null pads NULL (the subquery has no row,
/// or a lifted count read through <c>COALESCE</c>). Without it <c>(SELECT COUNT(*) …)</c> read
/// NULL instead of 0 (the decorrelation "COUNT bug").</para>
/// <para><b>A value that may raise:</b> the subquery has a group for every key of its own table, also for
/// one no outer row has, and <c>6 / COUNT(e.d)</c> must not fail the step for such a key (issue #183).
/// <see cref="Value"/> is then the scalar as an expression over the subquery's columns, which are its keys
/// and aggregates, and the join computes it, for a key that an outer row has. A key's outer rows still
/// change only when their value does.</para>
/// </remarks>
public sealed record CorrelatedScalarSubqueryJoinPlan(
    LogicalPlan Input,
    LogicalPlan Subquery,
    IReadOnlyList<SemiJoinEqui> CorrelationKeys,
    int ScalarColumnIndex,
    Schema Schema,
    ResolvedExpression? EmptyValue = null,
    [property: FingerprintedWhenSet] ResolvedExpression? Value = null) : LogicalPlan(Schema);

/// <summary>One equi-join conjunct: <c>left[LeftIndex] = right[RightIndex]</c>.</summary>
public sealed record JoinEquality(int LeftIndex, int RightIndex, SqlType KeyType);

public enum AggregateKind
{
    CountStar,
    Count,
    Sum,
    Min,
    Max,
    Avg,
    ApproxCountDistinct,
    ApproxPercentile,

    /// <summary>
    /// Exact <c>COUNT(DISTINCT x)</c> — the number of distinct non-NULL values
    /// of the argument in the group. Appended after the approximate kinds so the
    /// existing ordinals (and thus persisted fingerprints) are unchanged.
    /// </summary>
    CountDistinct,

    /// <summary>Sample variance, <c>VAR_SAMP</c> / <c>VARIANCE</c> — divides by n−1.</summary>
    VarSamp,

    /// <summary>Population variance, <c>VAR_POP</c> — divides by n.</summary>
    VarPop,

    /// <summary>Sample standard deviation, <c>STDDEV_SAMP</c> / <c>STDDEV</c> — sqrt of <see cref="VarSamp"/>.</summary>
    StddevSamp,

    /// <summary>Population standard deviation, <c>STDDEV_POP</c> — sqrt of <see cref="VarPop"/>.</summary>
    StddevPop,
}

/// <summary>
/// One aggregate call inside an <see cref="AggregatePlan"/>. For
/// <see cref="AggregateKind.CountStar"/>, <see cref="Argument"/> is null.
/// <see cref="Fraction"/> is the requested quantile in [0, 1] for
/// <see cref="AggregateKind.ApproxPercentile"/> and null otherwise.
/// <see cref="Discrete"/> distinguishes <c>PERCENTILE_DISC</c> (true) from
/// <c>PERCENTILE_CONT</c>/MEDIAN/APPROX_PERCENTILE (false); it is honoured only by
/// the exact DATE/TIMESTAMP path (the DDSketch numeric/INTERVAL path is
/// approximate either way). A rewriter that rebuilds a call must use
/// <c>with</c> to keep the fields it does not change.
/// </summary>
public sealed record AggregateCall(
    AggregateKind Kind, ResolvedExpression? Argument, SqlType ResultType,
    double? Fraction = null, bool Discrete = false);

/// <summary>
/// Group-by + aggregation. Output schema is
/// <c>[group-key columns..., aggregate-result columns...]</c>; the outer
/// <see cref="ProjectPlan"/> remaps and aliases these for the user's
/// <c>SELECT</c> list.
/// </summary>
public sealed record AggregatePlan(
    LogicalPlan Input,
    IReadOnlyList<ResolvedExpression> GroupKeys,
    IReadOnlyList<AggregateCall> Aggregates,
    Schema Schema) : LogicalPlan(Schema);

// Statement-level plans (sit outside the relational algebra tree).
public abstract record PlanStatement;

/// <param name="AppendOnly">Declared <c>WITH ('append_only' = 'true')</c>: the table's inputs
/// reject a negative weight (docs/input-contract.md, row B).</param>
public sealed record CreateTablePlan(string TableName, Schema Schema, bool AppendOnly = false) : PlanStatement;

public sealed record CreateViewPlan(string ViewName, LogicalPlan Query) : PlanStatement;

public sealed record SelectPlan(LogicalPlan Query) : PlanStatement;
