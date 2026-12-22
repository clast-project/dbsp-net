// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Linq;
using DbspNet.Sql.Expressions;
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
                // Schema is the input's; monotonicity passes through. A disappear
                // (upper) bound additionally means the advancing clock bounds the
                // time-key column from below — rows whose key falls below
                // clock − offset are expired and never re-emitted — so mark that
                // column monotone, whatever the input is: the bound comes from the
                // clock alone. Its source is the filter's window
                // (TemporalSource); PlanToCircuit registers the matching clock-driven
                // frontier so downstream GROUP BY / join / DISTINCT can GC.
                var input = Visit(tf.Input, memo);
                var cols = (MonotoneColumn?[])input.Clone();
                if (TemporalSourceOf(tf) is { } source && source.Column < cols.Length)
                {
                    // Mark the *source* column monotone (identity transform); the
                    // frontier PlanToCircuit registers for it is already in that
                    // column's value space, and a derived key like
                    // CAST(ts AS DATE) picks up its own transform via FromExpr.
                    cols[source.Column] = new MonotoneColumn(new HashSet<LatenessSource> { source }, null);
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
                return Visit(diff.Left, memo);

            case CteScanPlan c:
                // Same arity as the CTE plan (qualifier-only schema differences).
                return ResizeTo(Visit(c.Cte.Plan, memo), c.Schema.Count);

            case ScalarSubqueryJoinPlan s:
                // Input columns pass through; appended subquery columns are null.
                return ResizeTo(Visit(s.Input, memo), s.Schema.Count);

            case SemiJoinPlan sj:
                // Semi-join's output schema is the input's, unchanged — the
                // subquery side is consumed by the match. Outer monotonicity
                // carries through.
                return Visit(sj.Input, memo);

            case CorrelatedScalarSubqueryJoinPlan csp:
                // Input columns pass through; the appended scalar column is
                // non-monotone (LEFT JOIN — value can become NULL or change
                // arbitrarily as the inner aggregate updates).
                return ResizeTo(Visit(csp.Input, memo), csp.Schema.Count);

            // Recursion + frontier is unsolved here; conservatively not monotone.
            case RecursiveCtePlan r:
                return new MonotoneColumn?[r.Schema.Count];

            case WindowAggregatePlan wa:
                // Base (input) columns pass through unchanged — including a
                // monotone ORDER BY key, which the operator GCs against and which
                // a downstream operator can keep GCing. The appended window-result
                // columns are non-monotone.
                return ResizeTo(Visit(wa.Input, memo), wa.Schema.Count);

            case WindowOffsetPlan wo:
                // Base columns pass through; appended LAG/LEAD columns are non-monotone.
                return ResizeTo(Visit(wo.Input, memo), wo.Schema.Count);

            default:
                return new MonotoneColumn?[node.Schema.Count];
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
