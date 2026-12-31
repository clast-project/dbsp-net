// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;

namespace DbspNet.Sql.Optimizer;

/// <summary>
/// Rule-based <see cref="LogicalPlan"/> rewriter. Implements three
/// families of optimizations:
/// <list type="bullet">
/// <item>
/// <b>Predicate pushdown.</b> Filters are pushed as close to the scans as
/// semantically safe — past projections (via expression substitution), into
/// join inputs (per-conjunct, respecting outer-join restrictions), below
/// scalar subquery joins (conjuncts that cannot raise), into
/// union branches, past Distinct, and into both sides of Difference.
/// Adjacent filters merge. The win is smaller intermediate Z-sets in the
/// stateful operators (join traces, aggregate multisets).
/// </item>
/// <item>
/// <b>Projection composition.</b> Adjacent
/// <see cref="ProjectPlan"/>s fuse via expression substitution, eliminating
/// the intermediate <c>MapRows</c>.
/// </item>
/// <item>
/// <b>Aggregate-input column pruning.</b> Inserts a narrowing
/// <see cref="ProjectPlan"/> between an <see cref="AggregatePlan"/> and
/// its input when the input has more columns than the aggregate
/// references (group keys + aggregate arguments). Shrinks the
/// per-group multiset that <c>IncrementalAggregateOp</c> integrates
/// per step. Sound under the linear emission gate landed alongside
/// <c>CompositeAggregator.SumWeights()</c>; without that, the
/// narrowing could change which groups emit (see
/// project_projection_pushdown_blocked memory note).
/// </item>
/// </list>
/// Not yet applied: general top-down column liveness across joins,
/// constant folding, join reordering. See <c>docs/skipped.md</c>.
/// </summary>
/// <remarks>
/// The optimizer is an explicit pass — <see cref="PlanToCircuit.Compile"/>
/// does <b>not</b> invoke it automatically. Callers that want optimized
/// queries wrap: <c>PlanToCircuit.Compile(PlanOptimizer.Optimize(plan))</c>.
/// The random-query PBT does this and tests semantic equivalence against a
/// batch evaluation over the <i>unoptimized</i> plan — any divergence is an
/// optimizer bug.
/// </remarks>
public static class PlanOptimizer
{
    private const int MaxIterations = 50;

    public static LogicalPlan Optimize(LogicalPlan plan)
    {
        ArgumentNullException.ThrowIfNull(plan);
        var current = Fixpoint(plan);

        // A single-use CTE whose rank a filter bounds is inlined, so the next fixpoint
        // pushes the filter onto the rank and it becomes a TOP-K (docs/design-bounded-memory.md
        // §5.51). Only from the top of a plan: the reference counts need the whole plan.
        var inlined = RankTopK.InlineRankCtes(current, Fixpoint);
        if (!ReferenceEquals(inlined, current))
        {
            current = Fixpoint(inlined);
        }

        // Final pass: common-subexpression elimination by hash-consing. The rewrite
        // rules above keep the sharing a plan arrives with but add none, so CSE
        // runs once at the fixed point — it collapses structurally-identical subtrees
        // (e.g. a subquery spelled twice, like Nexmark q5's windowed count) to a
        // single shared instance the plan→circuit compiler compiles once.
        return PlanCse.Eliminate(current);
    }

    /// <summary>
    /// <see cref="Optimize"/> for a CTE body the compiler optimizes on its own. It skips the
    /// CTE-inlining pass, whose reference counts would see only this body; the optimize of the
    /// plan the body belongs to has already inlined what it should.
    /// </summary>
    internal static LogicalPlan OptimizeCteBody(LogicalPlan plan)
    {
        ArgumentNullException.ThrowIfNull(plan);
        return PlanCse.Eliminate(Fixpoint(plan));
    }

    private static LogicalPlan Fixpoint(LogicalPlan plan)
    {
        // Apply rules iteratively to a fixed point. Most queries converge in
        // 1–3 iterations; the guard prevents any accidental infinite rewrite
        // cycle from hanging the compiler.
        var current = plan;
        for (var i = 0; i < MaxIterations; i++)
        {
            // This pass's result for each node, by reference: a node with two parents is optimized
            // once and stays shared, instead of once per path to it (issue #129).
            var memo = new Dictionary<LogicalPlan, LogicalPlan>(ReferenceEqualityComparer.Instance);
            var next = OptimizeNode(current, memo);
            if (ReferenceEquals(next, current))
            {
                current = next;
                break;
            }

            current = next;
        }

        return current;
    }

    private static LogicalPlan OptimizeNode(LogicalPlan plan, Dictionary<LogicalPlan, LogicalPlan> memo)
    {
        if (!memo.TryGetValue(plan, out var optimized))
        {
            optimized = OptimizeNodeOnce(plan, memo);
            memo[plan] = optimized;
        }

        return optimized;
    }

    private static LogicalPlan OptimizeNodeOnce(LogicalPlan plan, Dictionary<LogicalPlan, LogicalPlan> memo)
    {
        // Bottom-up: optimize children first, then apply local rules at this node. A node whose
        // children are unchanged is kept as it is, which is how Fixpoint sees that it is done.
        //
        // No rule moves a filter or projection across a TOP-K, a partitioned TOP-K, a window
        // aggregate or LAG/LEAD (it would change which rows fall inside the [offset, offset+limit)
        // window, the per-partition rank, the frame membership or the row positions), but the
        // subtree below each is optimized.
        var withOptChildren = plan switch
        {
            // Not optimized, inputs included; except a rank over a TOP-K's rows (#106), so that reading
            // the rank beside its cut costs the TOP-K's input none of its rewrites.
            PartitionedRankPlan { Input: not PartitionedTopKPlan } or TemporalFilterPlan => plan,

            // An iteration evaluates the base and the step as queries over the tables and the rows so far, so what holds
            // for a query holds for them.
            RecursiveCtePlan r => OptimizeRecursion(r, memo),

            // ScanPlan / CteScanPlan are leaves of MapChildren (a CTE body was already optimized at
            // its defining site, or we skip it to avoid breaking sharing).
            _ => RankTopK.MapChildren(plan, child => OptimizeNode(child, memo)),
        };

        return withOptChildren switch
        {
            FilterPlan f => SimplifyFilter(f, memo),
            ProjectPlan p => PruneJoinInputs(SimplifyProject(p, memo)),
            AggregatePlan a => PruneJoinInputs(NarrowAggregateInput(a)),
            SemiJoinPlan sj => NarrowSemiJoinSubquery(sj),
            _ => withOptChildren,
        };
    }

    private static RecursiveCtePlan OptimizeRecursion(RecursiveCtePlan plan, Dictionary<LogicalPlan, LogicalPlan> memo)
    {
        var (first, step) = (OptimizeNode(plan.BasePlan, memo), OptimizeNode(plan.RecursivePlan, memo));
        return ReferenceEquals(first, plan.BasePlan) && ReferenceEquals(step, plan.RecursivePlan)
            ? plan
            : plan with { BasePlan = first, RecursivePlan = step };
    }

    // ---------- Semi-join subquery narrowing ----------

    /// <summary>
    /// A semi-/anti-join reads its <see cref="SemiJoinPlan.Subquery"/> purely as a
    /// <em>set</em> of its equi-key columns — the subquery's row multiplicity never
    /// affects the match. So when the subquery is <c>Project</c>-over-inner-<c>Join</c>
    /// and every projection the subquery keeps references only the join's LEFT
    /// columns (the RIGHT side contributes existence, not data), the inner join is
    /// soundly a semi-join, which never materialises the join's product. This is the
    /// classic <c>EXISTS/NOT EXISTS</c> shape where the subquery body joins two
    /// tables only to test existence — e.g. ivm-bench <c>broker_performance</c>'s
    /// <c>NOT EXISTS (SELECT 1 FROM fact_trade JOIN fact_cash_transactions …)</c>,
    /// where the inner join was an ~8M-row many-to-many product for a boolean.
    /// </summary>
    private static LogicalPlan NarrowSemiJoinSubquery(SemiJoinPlan sj)
    {
        if (sj.Subquery is not ProjectPlan p || p.Input is not JoinPlan j)
        {
            return sj;
        }

        // Inner equi-join only: an outer join keeps unmatched left rows (a semi-join
        // drops them); a residual or null-keyed join can reference the right side or
        // change match semantics; a keyless join has no semi-join form.
        if (j.JoinType != DbspNet.Sql.Parser.Ast.JoinType.Inner
            || j.Residual is not null || j.AllowNullKeys || j.EquiKeys.Count == 0)
        {
            return sj;
        }

        // Every kept projection must reference only left columns (or constants), so
        // repointing the project from the join (Left⧺Right) to a semi-join (Left
        // only) leaves each projected index valid — and proves the right side
        // contributes no data the subquery keeps.
        var leftCount = j.Left.Schema.Count;
        foreach (var item in p.Projections)
        {
            foreach (var idx in ExpressionRewriter.CollectColumnIndices(item.Expression))
            {
                if (idx >= leftCount)
                {
                    return sj;
                }
            }
        }

        var semiKeys = new List<SemiJoinEqui>(j.EquiKeys.Count);
        foreach (var eq in j.EquiKeys)
        {
            semiKeys.Add(new SemiJoinEqui(
                new ResolvedColumn(eq.LeftIndex, eq.KeyType), eq.RightIndex, eq.KeyType));
        }

        var innerSemi = new SemiJoinPlan(j.Left, j.Right, semiKeys, IsAnti: false);
        return sj with { Subquery = new ProjectPlan(innerSemi, p.Projections, p.Schema) };
    }

    // ---------- Filter simplification ----------

    private static LogicalPlan SimplifyFilter(FilterPlan filter, Dictionary<LogicalPlan, LogicalPlan> memo)
    {
        switch (filter.Input)
        {
            case FilterPlan inner:
                // Filter(Filter(x, p2), p1) → Filter(x, p1 AND p2).
                return OptimizeNode(new FilterPlan(
                    inner.Input,
                    ExpressionRewriter.AndAll(new[] { filter.Predicate, inner.Predicate })), memo);

            case ProjectPlan proj:
                return PushFilterPastProject(filter, proj, memo);

            case JoinPlan join:
                return PushFilterPastJoin(filter.Predicate, join, memo);

            case ScalarSubqueryJoinPlan scalars:
                return PushFilterPastScalarJoin(filter, scalars.Input, input => scalars with { Input = input }, memo);

            case CorrelatedScalarSubqueryJoinPlan scalar:
                return PushFilterPastScalarJoin(filter, scalar.Input, input => scalar with { Input = input }, memo);

            case UnionAllPlan union:
                var newBranches = new List<LogicalPlan>(union.Branches.Count);
                foreach (var b in union.Branches)
                {
                    newBranches.Add(OptimizeNode(new FilterPlan(b, filter.Predicate), memo));
                }

                return union with { Branches = newBranches };

            case DistinctPlan dist:
                // Filter(Distinct(x), p) ≡ Distinct(Filter(x, p)).
                return new DistinctPlan(OptimizeNode(new FilterPlan(dist.Input, filter.Predicate), memo));

            case PartitionedRankPlan rank when RankTopK.TryRewrite(filter.Predicate, rank) is { } topK:
                // σ[rn = 1](rank) / σ[rn <= k](rank) → a TOP-K (§5.51).
                return OptimizeNode(topK, memo);

            case DifferencePlan diff:
                // Filter is linear over Z-set subtraction:
                //   filter(a − b, p) = filter(a, p) − filter(b, p).
                return new DifferencePlan(
                    OptimizeNode(new FilterPlan(diff.Left, filter.Predicate), memo),
                    OptimizeNode(new FilterPlan(diff.Right, filter.Predicate), memo));

            default:
                return filter;
        }
    }

    /// <summary>
    /// Push past a projection via expression substitution. At worst, complex projection expressions get re-evaluated in the
    /// filter, but that's still cheaper than materializing the projected stream first, unless they are huge. Then the
    /// conjuncts that read those stay above, and only those: below, the others may keep rows out of a join's state, or turn a
    /// rank into a TOP-K.
    /// </summary>
    private static LogicalPlan PushFilterPastProject(FilterPlan filter, ProjectPlan projection, Dictionary<LogicalPlan, LogicalPlan> memo)
    {
        var columns = projection.Projections;
        var huge = ExpressionRewriter.BetterReadAsTheyAre(filter.Predicate, columns);
        List<ResolvedExpression> below = [], above = [];
        foreach (var conjunct in huge.Count == 0 ? [filter.Predicate] : ExpressionRewriter.SplitAnd(filter.Predicate))
        {
            (huge.Overlaps(ExpressionRewriter.CollectColumnIndices(conjunct)) ? above : below).Add(conjunct);
        }

        if (below.Count == 0)
        {
            return filter;
        }

        var pushed = ExpressionRewriter.SubstituteViaProjection(ExpressionRewriter.AndAll(below), columns);
        var filtered = OptimizeNode(projection with
        {
            Input = OptimizeNode(new FilterPlan(projection.Input, pushed), memo),
        }, memo);
        return above.Count == 0 ? filtered : new FilterPlan(filtered, ExpressionRewriter.AndAll(above));
    }

    private static LogicalPlan PushFilterPastJoin(
        ResolvedExpression predicate, JoinPlan join, Dictionary<LogicalPlan, LogicalPlan> memo)
    {
        // Decompose the predicate on AND and classify each conjunct by which
        // side's columns it references. Push side-only conjuncts down;
        // cross-cutting conjuncts remain as a filter above the join.
        var conjuncts = ExpressionRewriter.SplitAnd(predicate);
        var pushLeft = new List<ResolvedExpression>();
        var pushRight = new List<ResolvedExpression>();
        var keepAbove = new List<ResolvedExpression>();

        // A side whose rows an outer join pads with NULLs takes no conjunct (docs/skipped.md, the
        // logical-plan optimizer): below the join, a conjunct keeps the side's
        // rows from matching, and the join then pads the other side's rows instead of dropping them; it
        // would also never see the padded rows it must judge (b.g IS NULL). A conjunct on the side the
        // join keeps whole is pushed: a row of that side and every row the join makes of it agree on its
        // columns. FULL pads both sides, so nothing goes below it. The join is not reduced (a LEFT join
        // under a conjunct no padded row passes is an inner join); the conjunct stays above it instead.
        var leftTakes = join.JoinType is JoinType.Inner or JoinType.LeftOuter;
        var rightTakes = join.JoinType is JoinType.Inner or JoinType.RightOuter;

        var leftCount = join.Left.Schema.Count;
        foreach (var c in conjuncts)
        {
            var refs = ExpressionRewriter.CollectColumnIndices(c);
            var usesLeft = false;
            var usesRight = false;
            foreach (var r in refs)
            {
                if (r < leftCount)
                {
                    usesLeft = true;
                }
                else
                {
                    usesRight = true;
                }
            }

            // No refs (a constant) goes left with the left-only ones: either side would do, where it
            // takes conjuncts at all. What stays above keeps its written order.
            if (usesLeft && usesRight)
            {
                keepAbove.Add(c);
            }
            else if (usesRight)
            {
                (rightTakes ? pushRight : keepAbove).Add(c);
            }
            else
            {
                (leftTakes ? pushLeft : keepAbove).Add(c);
            }
        }

        // Wrap sides with their pushed-down filters.
        var newLeft = join.Left;
        if (pushLeft.Count > 0)
        {
            newLeft = OptimizeNode(new FilterPlan(newLeft, ExpressionRewriter.AndAll(pushLeft)), memo);
        }

        var newRight = join.Right;
        if (pushRight.Count > 0)
        {
            // Shift indices: right-only conjuncts reference columns
            // [leftCount, leftCount + rightCount) in the join output; on
            // the right input itself they need to be [0, rightCount).
            var shifted = new List<ResolvedExpression>(pushRight.Count);
            foreach (var c in pushRight)
            {
                shifted.Add(ExpressionRewriter.ShiftColumnIndices(c, -leftCount));
            }

            newRight = OptimizeNode(new FilterPlan(newRight, ExpressionRewriter.AndAll(shifted)), memo);
        }

        var newJoin = join with { Left = newLeft, Right = newRight };

        if (keepAbove.Count == 0)
        {
            return newJoin;
        }

        // For an INNER join a cross-cutting predicate above it is exactly a join
        // residual, so fold it into the join: the in-memory join op applies it
        // during the cross-product enumeration, never materializing the rows it
        // rejects (the typed/structural compilers fall back to a post-join filter
        // when their join variant can't take a residual — same result). Outer
        // joins must keep the filter above: a post-join predicate there is not a
        // residual — it would drop NULL-padded rows the outer join must emit.
        if (join.JoinType == JoinType.Inner)
        {
            // An equality of the two sides is a key of a join that has none, as it is in ON: FROM a, b WHERE a.x = b.y is
            // a join on x = y, not all pairs with a residual. A join that has keys keeps them, and with them its state
            // and what shares it.
            if (join.EquiKeys.Count == 0
                && Resolver.JoinOfWhere(
                    newLeft,
                    newRight,
                    join.Residual is null ? keepAbove : [.. ExpressionRewriter.SplitAnd(join.Residual), .. keepAbove]) is { } keyed)
            {
                return OptimizeNode(keyed, memo);
            }

            var folded = ExpressionRewriter.AndAll(keepAbove);
            var combined = newJoin.Residual is null
                ? folded
                : ExpressionRewriter.AndAll(new List<ResolvedExpression> { newJoin.Residual, folded });
            return newJoin with { Residual = combined };
        }

        return new FilterPlan(newJoin, ExpressionRewriter.AndAll(keepAbove));
    }

    /// <summary>
    /// Moves the conjuncts of <paramref name="filter"/> that read only <paramref name="outer"/>'s columns below the
    /// scalar subquery join on it (issue #165). The join stores its outer rows and, when a scalar moves, reads them
    /// all again: now without the ones such a conjunct drops. It appends columns to each outer row, matched or not,
    /// so the conjunct gives the same answer on both sides of it.
    /// </summary>
    /// <remarks>
    /// Only conjuncts that cannot raise move, so no step fails that did not before. The reverse can happen: the rows
    /// they drop no longer reach the other conjuncts, a correlation key or a scalar over no rows, and an error those
    /// would raise is gone. SQL leaves that order open (docs/design-data-errors.md, "Evaluation order").
    /// </remarks>
    private static LogicalPlan PushFilterPastScalarJoin(
        FilterPlan filter, LogicalPlan outer, Func<LogicalPlan, LogicalPlan> joinOver, Dictionary<LogicalPlan, LogicalPlan> memo)
    {
        var push = new List<ResolvedExpression>();
        var keepAbove = new List<ResolvedExpression>();
        foreach (var c in ExpressionRewriter.SplitAnd(filter.Predicate))
        {
            var columns = ExpressionRewriter.CollectColumnIndices(c);
            var moves = ScalarPredicatePushdown.CannotRaise(c)
                && columns.All(i => i < outer.Schema.Count)
                && !ComputedByWhatMayRaise(outer, columns);
            (moves ? push : keepAbove).Add(c);
        }

        if (push.Count == 0)
        {
            return filter;
        }

        var joined = joinOver(OptimizeNode(new FilterPlan(outer, ExpressionRewriter.AndAll(push)), memo));
        return keepAbove.Count == 0 ? joined : new FilterPlan(joined, ExpressionRewriter.AndAll(keepAbove));
    }

    /// <summary>
    /// Whether a projection a filter on <paramref name="plan"/> would be moved past computes one of
    /// <paramref name="columns"/> by an expression that may raise. The filter then holds that expression, and may go
    /// on below a join, to rows the projection never saw.
    /// </summary>
    private static bool ComputedByWhatMayRaise(LogicalPlan plan, IEnumerable<int> columns)
    {
        // Each column of a node is followed once: a CTE's body can be reached by exponentially many paths.
        var followed = new Dictionary<LogicalPlan, HashSet<int>>(ReferenceEqualityComparer.Instance);
        return Any(plan, columns);

        bool Any(LogicalPlan node, IEnumerable<int> wanted)
        {
            if (!followed.TryGetValue(node, out var seen))
            {
                followed[node] = seen = [];
            }

            var next = wanted.Where(seen.Add).ToList();
            return next.Count > 0 && node switch
            {
                ProjectPlan p => next.Any(c => !ScalarPredicatePushdown.CannotRaise(p.Projections[c].Expression))
                    || Any(p.Input, next.SelectMany(c => ExpressionRewriter.CollectColumnIndices(p.Projections[c].Expression))),
                FilterPlan f => Any(f.Input, next),
                DistinctPlan d => Any(d.Input, next),
                CteScanPlan s => Any(s.Cte.Plan, next), // it may be inlined (RankTopK)
                UnionAllPlan u => u.Branches.Any(b => Any(b, next)),
                DifferencePlan d => Any(d.Left, next) || Any(d.Right, next),
                JoinPlan j => Any(j.Left, next.Where(c => c < j.Left.Schema.Count))
                    || Any(j.Right, next.Where(c => c >= j.Left.Schema.Count).Select(c => c - j.Left.Schema.Count)),
                ScalarSubqueryJoinPlan s => Any(s.Input, next.Where(c => c < s.Input.Schema.Count)),
                CorrelatedScalarSubqueryJoinPlan s => Any(s.Input, next.Where(c => c < s.Input.Schema.Count)),
                _ => false,
            };
        }
    }

    // ---------- Project simplification ----------

    private static LogicalPlan SimplifyProject(ProjectPlan plan, Dictionary<LogicalPlan, LogicalPlan> memo)
    {
        if (plan.Input is ProjectPlan inner
            && !ExpressionRewriter.IsBetterApart(plan.Projections.Select(p => p.Expression), inner.Projections))
        {
            // Project(Project(x, inner), outer) → Project(x, composed) where
            // each composed[i] is outer[i] with every ResolvedColumn(j)
            // replaced by inner[j].Expression.
            var composed = new List<ProjectionItem>(plan.Projections.Count);
            foreach (var outer in plan.Projections)
            {
                var substExpr = ExpressionRewriter.SubstituteViaProjection(
                    outer.Expression, inner.Projections);
                composed.Add(new ProjectionItem(substExpr, outer.Name, outer.Qualifier));
            }

            return OptimizeNode(new ProjectPlan(inner.Input, composed, plan.Schema), memo);
        }

        if (RankTopK.DropUnreadRank(plan) is { } rankless)
        {
            return OptimizeNode(rankless, memo);
        }

        return plan.Input switch
        {
            ProjectPlan apart => DropUnread(plan, null, apart),
            FilterPlan { Input: ProjectPlan apart } filter => DropUnread(plan, filter, apart),
            _ => plan,
        };
    }

    // `apart` stays a projection of its own, so it would compute the columns too that nobody reads. (Under a filter one is left
    // only if it stays apart from that: PushFilterPastProject.)
    private static ProjectPlan DropUnread(ProjectPlan plan, FilterPlan? filter, ProjectPlan apart)
    {
        var read = plan.Projections.Select(p => p.Expression).Concat(filter is null ? [] : [filter.Predicate])
            .SelectMany(ExpressionRewriter.CollectColumnIndices).ToHashSet();
        if (apart.Projections.Where((p, i) => !read.Contains(i)).All(p => p.Expression is ResolvedColumn or ResolvedLiteral))
        {
            return plan;
        }

        var kept = read.Order().ToList();
        var remap = new int[apart.Projections.Count];
        Array.Fill(remap, -1);
        for (var i = 0; i < kept.Count; i++)
        {
            remap[kept[i]] = i;
        }

        LogicalPlan input = new ProjectPlan(
            apart.Input, [.. kept.Select(c => apart.Projections[c])], new Schema([.. kept.Select(c => apart.Schema[c])]));
        if (filter is not null)
        {
            input = new FilterPlan(input, ExpressionRewriter.RemapColumnIndices(filter.Predicate, remap));
        }

        return plan with { Input = input, Projections = RemapProjections(plan.Projections, remap) };
    }

    // ---------- Aggregate-input column pruning ----------

    /// <summary>
    /// Insert a narrowing <see cref="ProjectPlan"/> between
    /// <paramref name="agg"/> and its input when the input carries
    /// more columns than the aggregate references (group keys +
    /// aggregate arguments). The aggregate's per-group multiset is
    /// then built over those narrower rows, shrinking the per-tick
    /// cost in <c>IncrementalAggregateOp</c> at large N.
    /// </summary>
    /// <remarks>
    /// Sound only when every aggregate in the call list is
    /// <i>linear</i> in the Z-set weights: COUNT(*), COUNT(col),
    /// SUM, AVG. <c>MIN</c> and <c>MAX</c> are non-linear — they
    /// depend on which distinct values have positive weight, not on
    /// the weight sum — so narrowing can drop value-presence (two
    /// rows that share the kept columns but differ on dropped ones
    /// and have cancelling weights project to a single zero-weight
    /// entry, removing a value MIN/MAX would otherwise have seen).
    /// We skip the rewrite when any aggregate is MIN/MAX to keep
    /// optimizer-vs-batch parity.
    /// </remarks>
    private static LogicalPlan NarrowAggregateInput(AggregatePlan agg)
    {
        // The non-linear aggregates (MIN / MAX / APPROX_COUNT_DISTINCT /
        // COUNT(DISTINCT)) depend on which distinct values have positive weight,
        // not on the weight sum. Over an arbitrary *signed* Z-set, narrowing can
        // collapse two rows that share the kept columns into a single zero-weight
        // entry and drop a value the aggregate would otherwise have seen. Over a
        // *non-negative* one it cannot — the narrowed weight is a sum of
        // non-negatives, so it is > 0 iff some positive-weight row exists, which is
        // exactly the value-presence these aggregates read (and the narrowing keeps
        // the argument columns, so collapsing rows that agree on them is invariant
        // for the aggregate itself). See docs/design-row-representation.md §18.
        //
        // So the question is only whether this aggregate's input is non-negative,
        // and PlanWeightPositivity answers it from the plan's lineage — declared
        // `append_only` tables, or a sign-laundering DISTINCT / aggregate below.
        // The mode overrides that verdict in both directions for the A/B benchmarks
        // and for callers whose schemas predate the property.
        //
        // DBSPNET_SIGNED_INPUTS compiles per-value forms of these aggregates (#25,
        // SignedPresenceAggregators.cs): each result is a function of the weights summed per
        // (group, argument value), which a narrowing that keeps the keys and arguments does not
        // change. So under the setting they never block it.
        if (PresenceBlocksNarrowing(agg, agg.Input))
        {
            return agg;
        }

        // DBSPNET_SIGNED_INPUTS: rows that differ only in a dropped column, at +1 and -1, cancel
        // once narrowed, so a group key or argument that would raise a data error on them in the
        // plan as written is never evaluated (as in PruneJoinInputs).
        if (SignedInputsMode.Enabled && !NonLinearNarrowingAllowed(agg.Input) && ParentMayRaise(agg))
        {
            return agg;
        }

        // Collect every input column the aggregate references.
        var used = new HashSet<int>();
        foreach (var g in agg.GroupKeys)
        {
            used.UnionWith(ExpressionRewriter.CollectColumnIndices(g));
        }

        foreach (var call in agg.Aggregates)
        {
            if (call.Argument is not null)
            {
                used.UnionWith(ExpressionRewriter.CollectColumnIndices(call.Argument));
            }
        }

        var inputCount = agg.Input.Schema.Count;
        if (used.Count >= inputCount)
        {
            // Aggregate already uses every input column.
            return agg;
        }

        // Canonical kept-cols order: ascending by original index.
        // Deterministic, easy to inspect.
        var keepCols = used.OrderBy(i => i).ToList();

        var remap = new int[inputCount];
        for (var i = 0; i < remap.Length; i++)
        {
            remap[i] = -1;
        }

        for (var newIdx = 0; newIdx < keepCols.Count; newIdx++)
        {
            remap[keepCols[newIdx]] = newIdx;
        }

        // Build the narrowing projection: each kept column becomes
        // an identity ResolvedColumn at its new index.
        var keptColumns = new List<SchemaColumn>(keepCols.Count);
        var projections = new List<ProjectionItem>(keepCols.Count);
        foreach (var origIdx in keepCols)
        {
            var col = agg.Input.Schema[origIdx];
            keptColumns.Add(col);
            projections.Add(new ProjectionItem(
                new ResolvedColumn(origIdx, col.Type), col.Name, col.Qualifier));
        }

        var narrowingProject = new ProjectPlan(agg.Input, projections, new Schema(keptColumns));

        // Remap the aggregate's column references into the new
        // input column space. The aggregate's output schema is unchanged —
        // group-key and aggregate-result types are preserved by the remap.
        return agg with
        {
            Input = narrowingProject,
            GroupKeys = RemapExpressions(agg.GroupKeys, remap),
            Aggregates = RemapAggregates(agg.Aggregates, remap),
        };
    }

    private static bool HasNonLinearAggregate(AggregatePlan agg)
    {
        foreach (var call in agg.Aggregates)
        {
            if (call.Kind is AggregateKind.Min or AggregateKind.Max
                or AggregateKind.ApproxCountDistinct or AggregateKind.CountDistinct)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Whether the aggregate's presence aggregates (MIN, MAX, COUNT(DISTINCT),
    /// APPROX_COUNT_DISTINCT) forbid narrowing <paramref name="input"/>. The default build's forms
    /// test presence per row, so <see cref="NonLinearNarrowingMode"/> decides (by default: only a
    /// provably non-negative input narrows). Under <c>DBSPNET_SIGNED_INPUTS</c> they test it per
    /// value (#25), and narrowing is exact for any signed input; only an explicit
    /// <see cref="NonLinearNarrowing.Never"/> still holds it back.
    /// </summary>
    private static bool PresenceBlocksNarrowing(AggregatePlan agg, LogicalPlan input)
    {
        if (!HasNonLinearAggregate(agg))
        {
            return false;
        }

        if (SignedInputsMode.Enabled)
        {
            return NonLinearNarrowingMode.Mode == NonLinearNarrowing.Never;
        }

        return !NonLinearNarrowingAllowed(input);
    }

    private static bool NonLinearNarrowingAllowed(LogicalPlan aggregateInput) =>
        NonLinearNarrowingMode.Mode switch
        {
            NonLinearNarrowing.Always => true,
            NonLinearNarrowing.Never => false,
            _ => PlanWeightPositivity.IsNonNegative(aggregateInput),
        };

    // ---------- Join-input column pruning (projection pushdown through join) ----------

    /// <summary>
    /// Push column liveness through an INNER join: when <paramref name="parent"/>
    /// (a Project or Aggregate) plus the join's own equi-key / residual reference a
    /// strict subset of an input side's columns, insert a narrowing
    /// <see cref="ProjectPlan"/> on that side so the join stores and whole-row-hashes
    /// only the live columns (docs/design-row-representation.md §21 — the term-2 lever
    /// the §18 aggregate-input narrowing cannot reach, sitting above the join).
    /// </summary>
    /// <remarks>
    /// Unconditionally sound (ordinary relational projection pushdown), unlike
    /// <see cref="NonLinearNarrowingMode"/>: only columns <i>no</i> consumer reads
    /// (parent, combine via concatenation, residual, equi-key) are dropped, so two
    /// stored rows identical on the kept columns produce identical join output rows and
    /// consolidate the same way before or after the join — valid for arbitrary signed
    /// Z-sets. Gated behind <see cref="JoinColumnPruningMode"/>; INNER joins only in v1.
    /// </remarks>
    private static LogicalPlan PruneJoinInputs(LogicalPlan parent)
    {
        if (!JoinColumnPruningMode.Enabled)
        {
            return parent;
        }

        // Only Project(Join) and Aggregate(Join) parents in v1 (covers the Nexmark
        // join queries q3/q4/q9/q20). Other parents bail — safe, just no pruning.
        var input = parent switch
        {
            ProjectPlan p => p.Input,
            AggregatePlan a => a.Input,
            _ => parent,
        };

        // Outer joins too, when they carry no residual. An outer join with a residual
        // lowers through an anti-join on the WHOLE preserved row
        // (CompileOuterJoinWithResidual), so narrowing it needs its own argument.
        // Narrowing an outer join's preserved side is exact (the output is linear in it
        // for a fixed match-presence). Narrowing a NULL-padded side merges rows that
        // differ only in dead columns, so their weights sum: per-key match-presence is
        // unchanged unless weights cancel, which needs negative integrated row weights
        // (never true of a well-formed table). This is what turns a fan-out LEFT JOIN
        // whose right columns are unused into a weight multiply (ivm-bench
        // fact_market_history: ~40M join output rows → ~0.7M).
        // DBSPNET_SIGNED_INPUTS: leave outer joins whole, since a padded side's summed weights
        // misjudge match-presence under negative row weights (docs/input-contract.md row A).
        if (input is not JoinPlan join
            || (join.JoinType != JoinType.Inner && (join.Residual is not null || SignedInputsMode.Enabled)))
        {
            return parent;
        }

        // An aggregate parent's presence aggregates (MIN, MAX, COUNT(DISTINCT)) don't hold the
        // pruning back. Without DBSPNET_SIGNED_INPUTS no integrated weight is negative, so it is
        // exact; under the setting they decide presence per value (#25), which depends only on
        // the weights summed per (group, argument value) that pruning preserves. (PR #22 stopped
        // this pruning under the setting while they still tested presence per row.)

        // DBSPNET_SIGNED_INPUTS, for errors: two rows that differ only in a pruned column,
        // at +1 and -1, cancel once narrowed, so an expression over them that would raise a data
        // error (a checked INTEGER overflow, a bad cast) in the plan as written is never evaluated.
        // So a join whose residual, or whose parent's expressions, may raise keeps its whole rows
        // (found by the random-program oracles, docs/design-robustness.md Phase 1, finding 9).
        if (SignedInputsMode.Enabled && !NonLinearNarrowingAllowed(join)
            && (MayRaise(join.Residual) || ParentMayRaise(parent)))
        {
            return parent;
        }

        var leftCount = join.Left.Schema.Count;
        var rightCount = join.Right.Schema.Count;
        var total = leftCount + rightCount;

        // Columns referenced in the join's OUTPUT (concatenated [left | right]) space:
        // by the parent, plus the join's own equi-keys and residual.
        var live = ReferencedOutputColumns(parent);
        foreach (var eq in join.EquiKeys)
        {
            live.Add(eq.LeftIndex);
            live.Add(leftCount + eq.RightIndex);
        }

        if (join.Residual is not null)
        {
            live.UnionWith(ExpressionRewriter.CollectColumnIndices(join.Residual));
        }

        // Per-side live native indices (ascending — deterministic, easy to inspect).
        var liveLeft = new List<int>();
        var liveRight = new List<int>();
        foreach (var i in live)
        {
            if (i < leftCount)
            {
                liveLeft.Add(i);
            }
            else if (i < total)
            {
                liveRight.Add(i - leftCount);
            }
        }

        liveLeft.Sort();
        liveRight.Sort();

        // Never narrow a side to zero columns (a value-less side is a multiplicity-only
        // cross product; keep its full schema to dodge empty-schema edge cases). Only
        // narrow a side that has a strict, non-empty live subset.
        var narrowLeft = liveLeft.Count > 0 && liveLeft.Count < leftCount;
        var narrowRight = liveRight.Count > 0 && liveRight.Count < rightCount;
        if (!narrowLeft && !narrowRight)
        {
            return parent;
        }

        var (newLeft, leftRemap) = narrowLeft
            ? NarrowSide(join.Left, liveLeft)
            : (join.Left, Identity(leftCount));
        var (newRight, rightRemap) = narrowRight
            ? NarrowSide(join.Right, liveRight)
            : (join.Right, Identity(rightCount));

        var newLeftCount = newLeft.Schema.Count;

        // Concatenated remap: old [left | right] output index → new output index.
        var concatRemap = new int[total];
        for (var i = 0; i < leftCount; i++)
        {
            concatRemap[i] = leftRemap[i];
        }

        for (var i = 0; i < rightCount; i++)
        {
            concatRemap[leftCount + i] = rightRemap[i] < 0 ? -1 : newLeftCount + rightRemap[i];
        }

        // Remap the join's equi-keys (native per-side indices) and residual (concat space).
        var newEqui = new List<JoinEquality>(join.EquiKeys.Count);
        foreach (var eq in join.EquiKeys)
        {
            newEqui.Add(new JoinEquality(leftRemap[eq.LeftIndex], rightRemap[eq.RightIndex], eq.KeyType));
        }

        var newResidual = join.Residual is null
            ? null
            : ExpressionRewriter.RemapColumnIndices(join.Residual, concatRemap);

        // An outer join's schema marks its padded side nullable, which the narrowed
        // inputs' schemas don't, so take the kept columns from the join's own schema.
        var newSchema = join.JoinType == JoinType.Inner
            ? newLeft.Schema.Concat(newRight.Schema)
            : join.Schema.SubsetByIndex(KeptColumns(concatRemap));

        var newJoin = join with
        {
            Left = newLeft,
            Right = newRight,
            EquiKeys = newEqui,
            Residual = newResidual,
            Schema = newSchema,
        };

        // Rebuild the parent against the narrowed join, remapping its references into
        // the new output space. Output schema is unchanged (same projected columns).
        return parent switch
        {
            ProjectPlan p => new ProjectPlan(
                newJoin, RemapProjections(p.Projections, concatRemap), p.Schema),
            AggregatePlan a => a with
            {
                Input = newJoin,
                GroupKeys = RemapExpressions(a.GroupKeys, concatRemap),
                Aggregates = RemapAggregates(a.Aggregates, concatRemap),
            },
            _ => parent,
        };
    }

    // Whether a parent of a join evaluates an expression on the join's rows that may raise.
    private static bool ParentMayRaise(LogicalPlan parent) => parent switch
    {
        ProjectPlan p => p.Projections.Any(item => MayRaise(item.Expression)),
        AggregatePlan a => a.GroupKeys.Any(MayRaise) || a.Aggregates.Any(call => MayRaise(call.Argument)),
        _ => false,
    };

    /// <summary>
    /// Whether evaluating <paramref name="e"/> may raise a data error. Conservative: only column
    /// and literal reads, comparisons, AND / OR / NOT, IS NULL and safe casts are known not to;
    /// any other node (arithmetic, a cast, a function call, CASE, IN) is assumed to.
    /// </summary>
    internal static bool MayRaise(ResolvedExpression? e) => e switch
    {
        null or ResolvedColumn or ResolvedLiteral or ResolvedCorrelationRef => false,
        ResolvedBinary b when b.Operator is BinaryOperator.Equal or BinaryOperator.NotEqual
            or BinaryOperator.Less or BinaryOperator.LessEqual or BinaryOperator.Greater
            or BinaryOperator.GreaterEqual or BinaryOperator.And or BinaryOperator.Or
            => MayRaise(b.Left) || MayRaise(b.Right),
        ResolvedUnary { Operator: UnaryOperator.Not } u => MayRaise(u.Operand),
        ResolvedIsNull n => MayRaise(n.Operand),
        ResolvedCast { Safe: true } c => MayRaise(c.Operand),
        _ => true,
    };

    private static HashSet<int> ReferencedOutputColumns(LogicalPlan parent)
    {
        var used = new HashSet<int>();
        switch (parent)
        {
            case ProjectPlan p:
                foreach (var item in p.Projections)
                {
                    used.UnionWith(ExpressionRewriter.CollectColumnIndices(item.Expression));
                }

                break;
            case AggregatePlan a:
                foreach (var g in a.GroupKeys)
                {
                    used.UnionWith(ExpressionRewriter.CollectColumnIndices(g));
                }

                foreach (var call in a.Aggregates)
                {
                    if (call.Argument is not null)
                    {
                        used.UnionWith(ExpressionRewriter.CollectColumnIndices(call.Argument));
                    }
                }

                break;
        }

        return used;
    }

    // Old concat-space indices that survive narrowing, in their new output order.
    private static List<int> KeptColumns(int[] concatRemap)
    {
        var kept = new List<int>();
        for (var i = 0; i < concatRemap.Length; i++)
        {
            if (concatRemap[i] >= 0)
            {
                kept.Add(i);
            }
        }

        kept.Sort((a, b) => concatRemap[a].CompareTo(concatRemap[b]));
        return kept;
    }

    private static int[] Identity(int count)
    {
        var remap = new int[count];
        for (var i = 0; i < count; i++)
        {
            remap[i] = i;
        }

        return remap;
    }

    // Insert a narrowing projection on one join input, keeping only liveNative columns
    // (ascending). Returns the new side and the old→new native index remap (-1 = dropped).
    private static (LogicalPlan Side, int[] Remap) NarrowSide(LogicalPlan side, List<int> liveNative)
    {
        var remap = new int[side.Schema.Count];
        for (var i = 0; i < remap.Length; i++)
        {
            remap[i] = -1;
        }

        var keptColumns = new List<SchemaColumn>(liveNative.Count);
        var projections = new List<ProjectionItem>(liveNative.Count);
        for (var newIdx = 0; newIdx < liveNative.Count; newIdx++)
        {
            var origIdx = liveNative[newIdx];
            remap[origIdx] = newIdx;
            var col = side.Schema[origIdx];
            keptColumns.Add(col);
            projections.Add(new ProjectionItem(
                new ResolvedColumn(origIdx, col.Type), col.Name, col.Qualifier));
        }

        return (new ProjectPlan(side, projections, new Schema(keptColumns)), remap);
    }

    private static List<ProjectionItem> RemapProjections(IReadOnlyList<ProjectionItem> items, int[] remap)
    {
        var result = new List<ProjectionItem>(items.Count);
        foreach (var item in items)
        {
            result.Add(item with { Expression = ExpressionRewriter.RemapColumnIndices(item.Expression, remap) });
        }

        return result;
    }

    private static List<ResolvedExpression> RemapExpressions(IReadOnlyList<ResolvedExpression> exprs, int[] remap)
    {
        var result = new List<ResolvedExpression>(exprs.Count);
        foreach (var e in exprs)
        {
            result.Add(ExpressionRewriter.RemapColumnIndices(e, remap));
        }

        return result;
    }

    // Each call is rebuilt with `with`, so every field but the argument (a percentile's fraction
    // and its DISC flag) is kept, including any added later.
    private static List<AggregateCall> RemapAggregates(IReadOnlyList<AggregateCall> calls, int[] remap)
    {
        var result = new List<AggregateCall>(calls.Count);
        foreach (var call in calls)
        {
            result.Add(call.Argument is null
                ? call
                : call with { Argument = ExpressionRewriter.RemapColumnIndices(call.Argument, remap) });
        }

        return result;
    }
}
