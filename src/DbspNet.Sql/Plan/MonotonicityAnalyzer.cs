// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Linq;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Plan;

/// <summary>
/// Identity of a frontier source: a declared <c>LATENESS</c> base-table column, or a temporal
/// filter's window (<see cref="MonotonicityAnalyzer.TemporalSource"/>). The compiler creates one
/// frontier per source; a derived monotone column carries the set of sources whose frontiers
/// jointly bound it.
/// </summary>
public readonly record struct LatenessSource(string Table, int Column);

/// <summary>
/// A provably-monotone output column: the <see cref="LatenessSource"/>s whose
/// advancing frontiers bound it, plus an optional <see cref="FrontierTransform"/>
/// mapping a source-space frontier value into this column's value space.
/// <c>null</c> transform means identity — the raw frontier is a sound (if
/// conservative) GC threshold, which holds for forward shifts (<c>ts + interval</c>).
/// A non-null transform (e.g. <c>date_trunc</c>) must be applied to the frontier
/// before it can threshold this column's keys.
/// </summary>
internal sealed record MonotoneColumn(IReadOnlySet<LatenessSource> Sources, Func<long, long>? FrontierTransform);

/// <summary>
/// Per-node, per-output-column monotonicity verdicts produced by
/// <see cref="MonotonicityAnalyzer"/>. A column maps to the set of
/// <see cref="LatenessSource"/>s whose advancing frontiers bound it (and an
/// optional frontier transform); a non-monotone column has no entry (no GC).
/// </summary>
/// <remarks>
/// Keyed by plan-node reference identity — two structurally-equal subplans are
/// distinct entries, and a shared CTE plan is analyzed once.
/// </remarks>
public sealed class MonotonicityInfo
{
    private readonly Dictionary<LogicalPlan, MonotoneColumn?[]> _byNode;
    private readonly LogicalPlan _root;

    internal MonotonicityInfo(Dictionary<LogicalPlan, MonotoneColumn?[]> byNode, LogicalPlan root)
    {
        _byNode = byNode;
        _root = root;
    }

    /// <summary>
    /// The verdicts for the analyzed plan's output columns — what a program view
    /// exports to the views that scan it (<see cref="MonotonicityAnalyzer.Analyze(LogicalPlan, IReadOnlyDictionary{string, MonotoneColumn?[]}?, IReadOnlyDictionary{string, LogicalPlan}?)"/>).
    /// </summary>
    internal MonotoneColumn?[] RootColumns =>
        _byNode.TryGetValue(_root, out var cols) ? cols : new MonotoneColumn?[_root.Schema.Count];

    /// <summary>
    /// Whether any column of any node is provably monotone, i.e. whether a stateful operator in
    /// the plan could be wired a <c>LATENESS</c> GC frontier.
    /// </summary>
    internal bool AnyMonotone => _byNode.Values.Any(cols => Array.Exists(cols, c => c is not null));

    private MonotoneColumn? Get(LogicalPlan node, int column)
    {
        ArgumentNullException.ThrowIfNull(node);
        return _byNode.TryGetValue(node, out var cols) && column >= 0 && column < cols.Length
            ? cols[column]
            : null;
    }

    /// <summary>
    /// The <c>LATENESS</c> sources bounding output column <paramref name="column"/>
    /// of <paramref name="node"/>, or <c>null</c> if the column is not provably
    /// monotone.
    /// </summary>
    public IReadOnlySet<LatenessSource>? Sources(LogicalPlan node, int column) => Get(node, column)?.Sources;

    /// <summary>
    /// The frontier transform for output column <paramref name="column"/> of
    /// <paramref name="node"/> (see <see cref="MonotoneColumn"/>), or <c>null</c>
    /// for identity / non-monotone.
    /// </summary>
    internal Func<long, long>? FrontierTransform(LogicalPlan node, int column) => Get(node, column)?.FrontierTransform;

    /// <summary>True iff output column <paramref name="column"/> of <paramref name="node"/> is provably monotone.</summary>
    public bool IsMonotone(LogicalPlan node, int column) => Get(node, column) is not null;
}

/// <summary>
/// Propagates each declared <c>LATENESS</c> column's monotonicity (and the
/// advancing frontier behind it) through the logical plan, so that any stateful
/// operator whose key is monotone — directly or via filters, projections,
/// monotone scalar functions / forward-shift arithmetic, joins, unions, or
/// aggregates — can be wired for frontier-driven GC.
/// </summary>
/// <remarks>
/// <para><b>Soundness over completeness.</b> A column is marked monotone only
/// when it is provably non-decreasing with a known frontier; everything
/// unproven is left unmarked (no GC, always correct). A false positive would
/// collect live state and corrupt output, so every rule is conservative.</para>
/// <para>The bound is on the <em>changes</em>: a mark says that no later step
/// inserts or deletes an output row whose value is below the frontier. An operator
/// may change the output row of an old input row when another row, or the clock,
/// moves (an outer or semi-join, a window, a scalar subquery, a temporal filter).
/// Such an operator keeps the mark only of a column that bounds those changes too.</para>
/// <para>Run this on the final (post-optimizer) plan that will be compiled.</para>
/// </remarks>
public static class MonotonicityAnalyzer
{
    public static MonotonicityInfo Analyze(LogicalPlan plan) => Analyze(plan, null, null);

    /// <summary>
    /// Program-path analysis (issue #3). <paramref name="viewColumns"/> seeds a scan of an
    /// already-compiled view with that view's root verdicts (<see cref="MonotonicityInfo.RootColumns"/>),
    /// so monotonicity — and the base-table <see cref="LatenessSource"/>s behind it — crosses
    /// view boundaries exactly as if the view were written inline. <paramref name="inlineViews"/>
    /// are the single-use views the compiler builds in place of their reference; a scan of one
    /// is analyzed through its body (like a CTE), so the body's own stateful operators, which
    /// compile under the consumer's analysis, get verdicts too.
    /// </summary>
    internal static MonotonicityInfo Analyze(
        LogicalPlan plan,
        IReadOnlyDictionary<string, MonotoneColumn?[]>? viewColumns,
        IReadOnlyDictionary<string, LogicalPlan>? inlineViews)
    {
        ArgumentNullException.ThrowIfNull(plan);
        var memo = new AnalysisMemo(viewColumns, inlineViews);
        Visit(plan, memo);
        return new MonotonicityInfo(memo.ByNode, plan);
    }

    /// <summary>The memo plus the program-path seeds, threaded through the walk.</summary>
    internal sealed class AnalysisMemo(
        IReadOnlyDictionary<string, MonotoneColumn?[]>? viewColumns,
        IReadOnlyDictionary<string, LogicalPlan>? inlineViews)
    {
        public Dictionary<LogicalPlan, MonotoneColumn?[]> ByNode { get; } = new(ReferenceEqualityComparer.Instance);

        public IReadOnlyDictionary<string, MonotoneColumn?[]>? ViewColumns { get; } = viewColumns;

        public IReadOnlyDictionary<string, LogicalPlan>? InlineViews { get; } = inlineViews;

        public bool TryGetValue(LogicalPlan node, out MonotoneColumn?[] cols) => ByNode.TryGetValue(node, out cols!);

        public MonotoneColumn?[] this[LogicalPlan node]
        {
            set => ByNode[node] = value;
        }
    }

    private static MonotoneColumn?[] Visit(
        LogicalPlan node,
        AnalysisMemo memo)
    {
        if (memo.TryGetValue(node, out var cached))
        {
            return cached;
        }

        var result = Compute(node, memo);
        memo[node] = result;
        return result;
    }

    private static MonotoneColumn?[] Compute(
        LogicalPlan node,
        AnalysisMemo memo)
    {
        switch (node)
        {
            // A single-use view compiled in place: analyze its body, as for a CTE.
            case ScanPlan s when memo.InlineViews is { } inl && inl.TryGetValue(s.TableName, out var body):
                return ResizeTo(Visit(body, memo), s.Schema.Count);

            // A scan of an already-compiled view: that view's output verdicts. The view's stream
            // is the same delta stream its body would produce inline, so its root verdicts hold
            // here unchanged (the sources are base-table LATENESS columns, shared program-wide).
            case ScanPlan s when memo.ViewColumns is { } vc && vc.TryGetValue(s.TableName, out var seeded):
                return ResizeTo(seeded, s.Schema.Count);

            case ScanPlan s:
            {
                var cols = new MonotoneColumn?[s.Schema.Count];
                if (s.ColumnLateness is { } lateness)
                {
                    foreach (var i in lateness.Keys)
                    {
                        if (i >= 0 && i < cols.Length)
                        {
                            cols[i] = new MonotoneColumn(new HashSet<LatenessSource> { new(s.TableName, i) }, null);
                        }
                    }
                }

                return cols;
            }

            // Filtering only removes rows — never produces a value below the
            // input's frontier.
            case FilterPlan f:
                return Visit(f.Input, memo);

            case TemporalFilterPlan tf:
            {
                // The advancing clock alone brings an old row into the window or
                // takes it out, however far the input's frontiers have moved, so
                // the input's marks do not hold here (#131). With a disappear
                // (upper) bound the clock itself bounds the time-key column from
                // below — rows whose key falls below clock − offset are expired and
                // never re-emitted — so mark that column monotone, whatever the
                // input is. Its source is the filter's window (TemporalSource);
                // PlanToCircuit registers the matching clock-driven frontier so
                // downstream GROUP BY / join / DISTINCT can GC.
                var input = Visit(tf.Input, memo);
                var cols = new MonotoneColumn?[tf.Schema.Count];
                if (TemporalSourceOf(tf) is { } source && source.Column < cols.Length)
                {
                    // Mark the *source* column monotone (identity transform); the
                    // frontier PlanToCircuit registers for it is already in that
                    // column's value space, and a derived key like
                    // CAST(ts AS DATE) picks up its own transform via FromExpr.
                    cols[source.Column] = new MonotoneColumn(new HashSet<LatenessSource> { source }, null);
                }
                else if (AppearSourceOf(tf) is { } appear
                         && appear.Column < cols.Length
                         && appear.Column < input.Length
                         && input[appear.Column] is { FrontierTransform: null } mark)
                {
                    // An appear-only filter (#140). After a step at clock C a later step
                    // changes its output only by the clock bringing in a row not yet
                    // valid, whose key is above C − offset, or by an input change, whose
                    // key the input's frontiers bound. So the key column is bounded by
                    // the minimum of both. The clock's frontier is in the column's own
                    // space, so the input's mark must have no transform of its own.
                    cols[appear.Column] = new MonotoneColumn(Union(mark.Sources, new HashSet<LatenessSource> { appear }), null);
                }

                return cols;
            }

            case ProjectPlan p:
            {
                var input = Visit(p.Input, memo);
                var cols = new MonotoneColumn?[p.Projections.Count];
                for (var i = 0; i < p.Projections.Count; i++)
                {
                    cols[i] = FromExpr(p.Projections[i].Expression, input);
                }

                return cols;
            }

            case JoinPlan j:
                return ComputeJoin(j, memo);

            case AggregatePlan a:
            {
                var input = Visit(a.Input, memo);
                // Output = [group-key columns..., aggregate-result columns...].
                var cols = new MonotoneColumn?[a.Schema.Count];
                for (var g = 0; g < a.GroupKeys.Count && g < cols.Length; g++)
                {
                    cols[g] = FromExpr(a.GroupKeys[g], input);
                }

                // Aggregate-result columns stay null (MIN/MAX-of-monotone is a
                // future extension).
                return cols;
            }

            case UnionAllPlan u:
                return ComputeUnion(u, memo);

            case DistinctPlan d:
                return Visit(d.Input, memo);

            case DifferencePlan diff:
                return ComputeDifference(diff, memo);

            case CteScanPlan c:
                // Same arity as the CTE plan (qualifier-only schema differences).
                return ResizeTo(Visit(c.Cte.Plan, memo), c.Schema.Count);

            case ScalarSubqueryJoinPlan s:
                // A change of a subquery's value re-emits every input row, however
                // old: no column is bounded.
                Visit(s.Input, memo);
                foreach (var subquery in s.Subqueries)
                {
                    Visit(subquery, memo);
                }

                return new MonotoneColumn?[s.Schema.Count];

            case SemiJoinPlan sj:
                return ComputeSubqueryMatch(sj.Input, sj.Subquery, sj.EquiKeys, sj.Schema.Count, memo);

            case CorrelatedScalarSubqueryJoinPlan csp:
                // The appended scalar column is non-monotone.
                return ComputeSubqueryMatch(csp.Input, csp.Subquery, csp.CorrelationKeys, csp.Schema.Count, memo);

            // Recursion + frontier is unsolved here; conservatively not monotone, and the
            // loop's own operators take no frontier. An inlined view the body reads compiles
            // in front of the loop, under this analysis, so its operators get verdicts.
            case RecursiveCtePlan r:
                VisitInlinedViews(r.BasePlan, memo);
                VisitInlinedViews(r.RecursivePlan, memo);
                return new MonotoneColumn?[r.Schema.Count];

            case WindowAggregatePlan wa:
                // Every ordered frame ends at the current row, so a changed row
                // changes the results of the rows that sort at or after it: with
                // an ascending key, rows whose key is no smaller. A partition-wide
                // frame has no order key.
                return ComputeWindow(
                    wa.Input, wa.PartitionKeys, wa.OrderKey is { Descending: false } key ? key.Expression : null, wa.Schema.Count, memo);

            case WindowOffsetPlan wo:
            {
                // LAG reads an earlier row of the order, LEAD a later one, so a
                // changed row changes only rows on the other side of it. FIRST_VALUE
                // and LAST_VALUE read across the whole partition.
                var first = wo.OrderKeys[0];
                var reads = first.Descending ? OffsetKind.Lead : OffsetKind.Lag;
                return ComputeWindow(
                    wo.Input, wo.PartitionKeys, wo.Functions.All(f => f.Kind == reads) ? first.Expression : null, wo.Schema.Count, memo);
            }

            default:
                return new MonotoneColumn?[node.Schema.Count];
        }
    }

    /// <summary>Analyzes the inlined views that <paramref name="plan"/>, a recursive body, reads.</summary>
    private static void VisitInlinedViews(LogicalPlan plan, AnalysisMemo memo)
    {
        if (plan is ScanPlan s && memo.InlineViews?.ContainsKey(s.TableName) == true)
        {
            Visit(s, memo);
            return;
        }

        foreach (var child in PlanColumnLiveness.Children(plan))
        {
            VisitInlinedViews(child, memo);
        }
    }

    /// <summary>
    /// Resolve a projection/group-key expression to a monotone column, if any.
    /// Handles a bare column pass-through, a monotone scalar function
    /// (per <see cref="ScalarFunctionRegistry.Monotonicity"/>, carrying its
    /// frontier transform), and forward-shift arithmetic (monotone column +
    /// non-negative constant). Transforms compose only over an identity carrier,
    /// keeping the model sound and simple.
    /// </summary>
    private static MonotoneColumn? FromExpr(ResolvedExpression expr, MonotoneColumn?[] input)
    {
        switch (expr)
        {
            case ResolvedColumn rc:
                return rc.Index >= 0 && rc.Index < input.Length ? input[rc.Index] : null;

            case ResolvedFunctionCall fc:
            {
                if (ScalarFunctionRegistry.Monotonicity(fc) is { } m
                    && m.CarrierArgIndex >= 0 && m.CarrierArgIndex < fc.Arguments.Count
                    && FromExpr(fc.Arguments[m.CarrierArgIndex], input) is { FrontierTransform: null } carrier)
                {
                    return new MonotoneColumn(carrier.Sources, m.FrontierTransform);
                }

                return null;
            }

            case ResolvedBinary { Operator: BinaryOperator.Add, Left: var l, Right: var r }:
            {
                if (FromExpr(l, input) is { FrontierTransform: null } lc && IsNonNegativeConstant(r))
                {
                    return new MonotoneColumn(lc.Sources, null);
                }

                if (FromExpr(r, input) is { FrontierTransform: null } rc && IsNonNegativeConstant(l))
                {
                    return new MonotoneColumn(rc.Sources, null);
                }

                return null;
            }

            case ResolvedCast { Safe: false, Operand: var inner } cast
                when TemporalCastFrontier(inner.Type, cast.Type) is { } transform
                    && FromExpr(inner, input) is { FrontierTransform: null } carrier:
                // A monotone temporal cast (e.g. CAST(ts AS DATE)) lowers the
                // carrier into a different value space, so — like date_trunc — the
                // frontier must pass through the same map before it thresholds the
                // derived keys.
                return new MonotoneColumn(carrier.Sources, transform);

            default:
                return null;
        }
    }

    /// <summary>The frontier transform of a monotone temporal CAST (the map a
    /// source-space frontier passes through to land in the cast result's value
    /// space), or <c>null</c> if the cast is not monotone-recognised. Both
    /// supported directions are monotone non-decreasing: timestamp→date floors µs
    /// to its day-number; date→timestamp scales a day-number to its midnight µs.</summary>
    private static Func<long, long>? TemporalCastFrontier(SqlType src, SqlType dst) => (src, dst) switch
    {
        (SqlTimestampType, SqlDateType) => Date32.DayNumberFloor,
        (SqlDateType, SqlTimestampType) => v => v * Interval.MicrosPerDay,
        _ => null,
    };

    /// <summary>The base-scan source column a temporal-filter time-key reduces to,
    /// for advertising the downstream-GC clock frontier — a bare column, or
    /// <c>CAST(&lt;timestamp column&gt; AS DATE)</c> (the natural CURRENT_DATE-over-a-
    /// TIMESTAMP-event-column shape). <see cref="CastTimestampToDate"/> tells
    /// <c>PlanToCircuit</c> the frontier's value space: the column's own unit for a
    /// bare column, vs. midnight-µs for the cast (the source column is the µs
    /// timestamp, not the day-number key). Other expression keys are not yet
    /// source-bearing — the filter is still correct, it just advertises no
    /// frontier. Shared with <c>PlanToCircuit</c> so the two stay in lockstep.</summary>
    internal readonly record struct TemporalKeySourceInfo(int Column, bool CastTimestampToDate);

    /// <summary>
    /// The frontier source a disappear-bounded temporal filter advertises on the input column its
    /// time key reduces to, or null when it advertises none (docs/design-program-temporal.md §2 Q2).
    /// The frontier's value is <c>transform(clock) − offset</c> in that column's space, so its
    /// identity is the window — clock unit, offset, whether the key is <c>CAST(ts AS DATE)</c> —
    /// not the table: two filters with the same window share one frontier, and two with different
    /// windows get two, which a union then combines by minimum. (Keying it by the base column let
    /// the first window registered stand for every other on that column.)
    /// </summary>
    internal static LatenessSource? TemporalSourceOf(TemporalFilterPlan tf) =>
        tf.DisappearOffset is { } offset && TemporalKeySource(tf.TimeKey) is { Column: >= 0 } src
            ? TemporalSource(tf.Clock, offset, src.CastTimestampToDate, src.Column)
            : null;

    /// <summary>
    /// The clock's source for an appear-only temporal filter (no disappear bound) whose time key
    /// reduces to an input column, or null. The frontier is <c>transform(clock) − AppearOffset</c>:
    /// a row the clock has not yet let in has its key above it. It is the same window, so the same
    /// value, as a disappear source with that offset, and shares its identity. It bounds the column
    /// only together with the input's own marks (#140); <see cref="Compute"/> combines them.
    /// </summary>
    internal static LatenessSource? AppearSourceOf(TemporalFilterPlan tf) =>
        tf.DisappearOffset is null
        && tf.AppearOffset is { } offset
        && TemporalKeySource(tf.TimeKey) is { Column: >= 0 } src
            ? TemporalSource(tf.Clock, offset, src.CastTimestampToDate, src.Column)
            : null;

    // The \u0001 prefix keeps a window source from ever equalling a declared LATENESS column.
    private static LatenessSource TemporalSource(TemporalClock clock, long offset, bool castTimestampToDate, int column) =>
        new(string.Create(
            System.Globalization.CultureInfo.InvariantCulture,
            $"\u0001now:{clock}:{offset}:{(castTimestampToDate ? "date" : "key")}"), column);

    internal static TemporalKeySourceInfo? TemporalKeySource(ResolvedExpression key) => key switch
    {
        ResolvedColumn rc => new TemporalKeySourceInfo(rc.Index, false),
        ResolvedCast { Safe: false, Operand: ResolvedColumn rc } cast
            when cast.Type is SqlDateType && rc.Type is SqlTimestampType
            => new TemporalKeySourceInfo(rc.Index, true),
        _ => null,
    };

    private static bool IsNonNegativeConstant(ResolvedExpression e)
    {
        // See through a numeric-widening cast the resolver inserts on a mixed-type
        // literal (e.g. BIGINT ts + INT 5 ⇒ ts + CAST(5 AS BIGINT)).
        while (e is ResolvedCast { Safe: false } c)
        {
            e = c.Operand;
        }

        return e is ResolvedLiteral lit && lit.Value switch
        {
            Interval iv => iv.Months >= 0 && iv.Micros >= 0,
            int i => i >= 0,
            long l => l >= 0,
            float f => f >= 0,
            double d => d >= 0,
            _ => false,
        };
    }

    private static MonotoneColumn?[] ComputeJoin(
        JoinPlan j,
        AnalysisMemo memo)
    {
        var left = Visit(j.Left, memo);
        var right = Visit(j.Right, memo);
        var leftCount = j.Left.Schema.Count;
        var cols = new MonotoneColumn?[j.Schema.Count]; // left ++ right

        // Only equi-key columns can stay monotone — non-key columns pair with
        // arbitrarily-old rows on the other side, so they lose their bound. A
        // transformed (non-identity) key is not propagated through a join (the
        // join GC site doesn't apply transforms); require identity.
        foreach (var eq in j.EquiKeys)
        {
            var leftOut = eq.LeftIndex;
            var rightOut = leftCount + eq.RightIndex;
            switch (j.JoinType)
            {
                case JoinType.Inner:
                    // Output key value = left.k = right.k; a key dies only once
                    // it is below both frontiers ⇒ frontier = min ⇒ union sources.
                    if (left[eq.LeftIndex] is { FrontierTransform: null } li
                        && right[eq.RightIndex] is { FrontierTransform: null } ri)
                    {
                        var union = new MonotoneColumn(Union(li.Sources, ri.Sources), null);
                        cols[leftOut] = union;
                        cols[rightOut] = union;
                    }

                    break;

                case JoinType.LeftOuter:
                    // Preserved side = left: its key carries the real value even
                    // for unmatched (NULL-padded) rows. But a right row of key k
                    // still changes the output rows of key k: it retracts the
                    // NULL-padded row of each left row it matches (or brings it
                    // back), however far the left frontier has moved. So the key
                    // is bounded only by both frontiers, as for an inner join
                    // (Feldera bounds the antijoin half by the same minimum). The
                    // right key is NULL for unmatched rows ⇒ not monotone.
                    if (left[eq.LeftIndex] is { FrontierTransform: null } ls
                        && right[eq.RightIndex] is { FrontierTransform: null } lr)
                    {
                        cols[leftOut] = new MonotoneColumn(Union(ls.Sources, lr.Sources), null);
                    }

                    break;

                case JoinType.RightOuter:
                    // Mirror of LeftOuter: a left row of key k changes the
                    // preserved right rows of key k.
                    if (right[eq.RightIndex] is { FrontierTransform: null } rs
                        && left[eq.LeftIndex] is { FrontierTransform: null } rl)
                    {
                        cols[rightOut] = new MonotoneColumn(Union(rs.Sources, rl.Sources), null);
                    }

                    break;

                case JoinType.FullOuter:
                    // Neither output key column is monotone: an unmatched row
                    // NULLs out the absent side's key, so the projection loses its
                    // bound. (GC still works — it reads the input-side sources
                    // directly, both-sides-monotone.)
                    break;
            }
        }

        return cols;
    }

    /// <summary>
    /// A semi-join, anti-join or correlated scalar subquery. A change of the subquery at key k
    /// changes the output of the input rows of key k, so, as for an outer join's preserved key, an
    /// input column keeps its mark only as an equi-key that is monotone on both sides, bounded by
    /// both. Any other input column pairs with arbitrarily old rows.
    /// </summary>
    private static MonotoneColumn?[] ComputeSubqueryMatch(
        LogicalPlan input, LogicalPlan subquery, IReadOnlyList<SemiJoinEqui> equiKeys, int width, AnalysisMemo memo)
    {
        var outer = Visit(input, memo);
        var inner = Visit(subquery, memo);
        var cols = new MonotoneColumn?[width];
        foreach (var eq in equiKeys)
        {
            if (eq.OuterKey is ResolvedColumn rc
                && outer[rc.Index] is { FrontierTransform: null } o
                && inner[eq.InnerColumnIndex] is { FrontierTransform: null } i)
            {
                cols[rc.Index] = new MonotoneColumn(Union(o.Sources, i.Sources), null);
            }
        }

        return cols;
    }

    /// <summary>
    /// A − B changes when either side does, and a row of B is a whole output row: a column is
    /// monotone when it is on both sides, bounded by both.
    /// </summary>
    private static MonotoneColumn?[] ComputeDifference(DifferencePlan diff, AnalysisMemo memo)
    {
        var left = Visit(diff.Left, memo);
        var right = Visit(diff.Right, memo);
        var cols = new MonotoneColumn?[diff.Schema.Count];
        for (var i = 0; i < cols.Length; i++)
        {
            if (left[i] is { FrontierTransform: null } l && right[i] is { FrontierTransform: null } r)
            {
                cols[i] = new MonotoneColumn(Union(l.Sources, r.Sources), null);
            }
        }

        return cols;
    }

    /// <summary>
    /// A window: a changed input row changes the results of other rows of its partition. A partition
    /// key has the same value in all of them, so it keeps its mark. So does
    /// <paramref name="boundingKey"/>, the first order key when the window changes only rows whose
    /// key is no smaller than the changed row's (null when it does not). Any other column may be
    /// arbitrarily old in the rows it changes, and the appended results are non-monotone.
    /// </summary>
    private static MonotoneColumn?[] ComputeWindow(
        LogicalPlan input,
        IReadOnlyList<ResolvedExpression> partitionKeys,
        ResolvedExpression? boundingKey,
        int width,
        AnalysisMemo memo)
    {
        var source = Visit(input, memo);
        var cols = new MonotoneColumn?[width];
        foreach (var key in partitionKeys)
        {
            Keep(key);
        }

        if (boundingKey is not null)
        {
            Keep(boundingKey);
        }

        return cols;

        void Keep(ResolvedExpression key)
        {
            if (key is ResolvedColumn rc)
            {
                cols[rc.Index] = source[rc.Index];
            }
        }
    }

    private static MonotoneColumn?[] ComputeUnion(
        UnionAllPlan u,
        AnalysisMemo memo)
    {
        var branches = u.Branches.Select(b => Visit(b, memo)).ToList();
        var cols = new MonotoneColumn?[u.Schema.Count];
        for (var i = 0; i < cols.Length; i++)
        {
            // Monotone iff monotone (with an identity transform) in every branch;
            // union the contributing sources.
            HashSet<LatenessSource>? union = null;
            var allMonotone = true;
            foreach (var branch in branches)
            {
                if (i >= branch.Length || branch[i] is not { FrontierTransform: null } src)
                {
                    allMonotone = false;
                    break;
                }

                union ??= new HashSet<LatenessSource>();
                union.UnionWith(src.Sources);
            }

            if (allMonotone && union is not null)
            {
                cols[i] = new MonotoneColumn(union, null);
            }
        }

        return cols;
    }

    private static IReadOnlySet<LatenessSource> Union(
        IReadOnlySet<LatenessSource> a, IReadOnlySet<LatenessSource> b)
    {
        var s = new HashSet<LatenessSource>(a);
        s.UnionWith(b);
        return s;
    }

    private static MonotoneColumn?[] ResizeTo(MonotoneColumn?[] src, int length)
    {
        if (src.Length == length)
        {
            return src;
        }

        var resized = new MonotoneColumn?[length];
        Array.Copy(src, resized, Math.Min(src.Length, length));
        return resized;
    }
}
