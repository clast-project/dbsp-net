// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Linq;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Aggregators;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Pure (non-circuit) evaluator for a <see cref="LogicalPlan"/> against a
/// snapshot of base-table Z-sets. Handles every plan node; a
/// <see cref="RecursiveCtePlan"/> is evaluated as its least fixpoint by naive
/// iteration, independently of the nested fixpoint circuit that maintains it.
/// One use:
/// <list type="bullet">
/// <item>Test oracle: a random-query PBT compares the circuit's accumulated
/// output to what this evaluator produces over the accumulated input, for
/// any plan the generator can produce.</item>
/// </list>
/// Semantics are kept deliberately in lockstep with the incremental
/// operators — a divergence between the two is a bug in one or the other.
/// </summary>
internal static class BatchPlanEvaluator
{
    public static ZSet<StructuralRow, Z64> Evaluate(LogicalPlan plan, BatchEvalContext ctx)
    {
        switch (plan)
        {
            case ScanPlan s:
                return ctx.GetTable(s.TableName);

            case CteScanPlan c:
                return ctx.GetCte(c.Cte);

            case FilterPlan f:
                {
                    var input = Evaluate(f.Input, ctx);
                    var pred = ExpressionCompiler.CompilePredicate(f.Predicate);
                    return input.Filter(row => pred(row));
                }

            case TemporalFilterPlan tf:
                {
                    // The temporal filter at logical time `now` is the plain
                    // relational filter `validAt(now)` — this is what makes the
                    // incremental-equals-batch oracle hold (with Now = the
                    // circuit's final clock). Validity logic is kept identical to
                    // TemporalFilterOp.IsValidAt.
                    var input = Evaluate(tf.Input, ctx);
                    var timeKey = ExpressionCompiler.CompileScalar(tf.TimeKey);
                    var now = ctx.Now;
                    return input.Filter(row => TemporalValid(timeKey(row), now, tf));
                }

            case ProjectPlan p:
                return BatchProject(p, ctx);

            case JoinPlan j:
                return j.JoinType switch
                {
                    DbspNet.Sql.Parser.Ast.JoinType.Inner => BatchInnerJoin(j, ctx),
                    DbspNet.Sql.Parser.Ast.JoinType.LeftOuter => BatchLeftOuterJoin(j, ctx),
                    DbspNet.Sql.Parser.Ast.JoinType.RightOuter => BatchRightOuterJoin(j, ctx),
                    DbspNet.Sql.Parser.Ast.JoinType.FullOuter => BatchFullOuterJoin(j, ctx),
                    _ => throw new InvalidOperationException($"unsupported JoinType {j.JoinType}"),
                };

            case UnionAllPlan u:
                {
                    var result = Evaluate(u.Branches[0], ctx);
                    for (var i = 1; i < u.Branches.Count; i++)
                    {
                        result += Evaluate(u.Branches[i], ctx);
                    }

                    return result;
                }

            case DistinctPlan d:
                return ToSet(Evaluate(d.Input, ctx));

            case DifferencePlan diff:
                return Evaluate(diff.Left, ctx) - Evaluate(diff.Right, ctx);

            case AggregatePlan a:
                return BatchAggregate(a, ctx);

            case WindowAggregatePlan wa:
                return BatchWindowAggregate(wa, ctx);

            case WindowOffsetPlan wo:
                return BatchWindowOffset(wo, ctx);

            case PartitionedRankPlan pr:
                return BatchPartitionedRank(pr, ctx);

            case PartitionedTopKPlan ptk:
                return BatchPartitionedTopK(ptk, ctx);

            case TopKPlan tk:
                return BatchTopK(tk, ctx);

            case ScalarSubqueryJoinPlan s:
                return BatchScalarSubqueryJoin(s, ctx);

            case SemiJoinPlan sj:
                return BatchSemiJoin(sj, ctx);

            case CorrelatedScalarSubqueryJoinPlan csp:
                return BatchCorrelatedScalarSubqueryJoin(csp, ctx);

            case RecursiveCtePlan r:
                return BatchRecursiveCte(r, ctx);

            default:
                throw new InvalidOperationException($"unsupported plan node: {plan.GetType().Name}");
        }
    }

    // ---- Temporal filter ----

    // Mirror of TemporalFilterOp.IsValidAt (+ its SaturatingAdd), with the same
    // clock/key/offset-unit handling PlanToCircuit.CompileTemporalFilter applies:
    // a TIMESTAMP clock compares raw µs, a DATE clock floors `now` to its
    // day-number and reads the key as a day-number (offsets are then whole days).
    // Kept in lockstep: a divergence here breaks the incremental-equals-batch
    // oracle.
    private static bool TemporalValid(object? keyValue, long now, TemporalFilterPlan tf)
    {
        long key;
        if (tf.Clock == TemporalClock.Date)
        {
            if (keyValue is not Date32 dk)
            {
                return false; // NULL time key is never valid
            }

            key = dk.Days;
            // Floor the clock to its day-number; mirror TransformedFrontier in
            // passing the unset sentinel (logical −∞) through untouched.
            now = now == long.MinValue ? long.MinValue : Date32.DayNumberFloor(now);
        }
        else
        {
            if (keyValue is not Timestamp ts)
            {
                return false; // NULL time key is never valid
            }

            key = ts.Microseconds;
        }

        if (tf.AppearOffset is { } a)
        {
            var lower = SaturatingAdd(key, a);
            if (tf.AppearInclusive ? now < lower : now <= lower)
            {
                return false;
            }
        }

        if (tf.DisappearOffset is { } d)
        {
            var upper = SaturatingAdd(key, d);
            if (tf.DisappearInclusive ? now > upper : now >= upper)
            {
                return false;
            }
        }

        return true;
    }

    private static long SaturatingAdd(long a, long b)
    {
        var sum = unchecked(a + b);
        if (((a ^ sum) & (b ^ sum)) < 0)
        {
            return b > 0 ? long.MaxValue : long.MinValue;
        }

        return sum;
    }

    // ---- Project ----

    private static ZSet<StructuralRow, Z64> BatchProject(ProjectPlan plan, BatchEvalContext ctx)
    {
        var input = Evaluate(plan.Input, ctx);
        var delegates = new Func<IReadOnlyList<object?>, object?>[plan.Projections.Count];
        for (var i = 0; i < plan.Projections.Count; i++)
        {
            delegates[i] = ExpressionCompiler.CompileScalar(plan.Projections[i].Expression);
        }

        var builder = new ZSetBuilder<StructuralRow, Z64>();
        var outSchema = plan.Schema;
        foreach (var (row, w) in input)
        {
            var vs = new object?[delegates.Length];
            for (var i = 0; i < delegates.Length; i++)
            {
                vs[i] = delegates[i](row);
            }

            builder.Add(ctx.Codec.AdoptRow(outSchema, vs), w);
        }

        return builder.Build();
    }

    // ---- Joins ----

    private static ZSet<StructuralRow, Z64> BatchInnerJoin(JoinPlan plan, BatchEvalContext ctx)
    {
        var left = Evaluate(plan.Left, ctx);
        var right = Evaluate(plan.Right, ctx);
        var (leftIdx, rightIdx) = KeyIndices(plan);
        var leftCount = plan.Left.Schema.Count;
        var rightCount = plan.Right.Schema.Count;

        var rightByKey = IndexByKey(ctx.Codec, right, rightIdx, plan.AllowNullKeys);
        var builder = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (lrow, lw) in left)
        {
            if (!plan.AllowNullKeys && HasNullKey(lrow, leftIdx))
            {
                continue;
            }

            var key = ExtractKey(ctx.Codec, lrow, leftIdx);
            if (!rightByKey.TryGetValue(key, out var matches))
            {
                continue;
            }

            foreach (var (rrow, rw) in matches)
            {
                builder.AddProduct(MergeRows(ctx.Codec, lrow, rrow, leftCount, rightCount), lw, rw);
            }
        }

        var joined = builder.Build();
        if (plan.Residual is { } residual)
        {
            var pred = ExpressionCompiler.CompilePredicate(residual);
            return joined.Filter(row => pred(row));
        }

        return joined;
    }

    private static ZSet<StructuralRow, Z64> BatchLeftOuterJoin(JoinPlan plan, BatchEvalContext ctx)
    {
        // Mirrors the circuit's LEFT JOIN semantics:
        //  * null-keyed left rows always emit NULL-padded.
        //  * null-keyed right rows are dropped.
        //  * left rows with no matching right → NULL-padded.
        //  * left rows with matches → cross product per key (inner-join
        //    semantics). Set semantics are NOT applied — bag multiplicity
        //    is preserved, matching the circuit.
        var left = Evaluate(plan.Left, ctx);
        var right = Evaluate(plan.Right, ctx);
        var (leftIdx, rightIdx) = KeyIndices(plan);
        var leftCount = plan.Left.Schema.Count;
        var rightCount = plan.Right.Schema.Count;

        // Index the right side only over non-null keys.
        var rightByKey = new Dictionary<StructuralRow, List<(StructuralRow Row, Z64 Weight)>>();
        foreach (var (row, w) in right)
        {
            if (HasNullKey(row, rightIdx))
            {
                continue;
            }

            var key = ExtractKey(ctx.Codec, row, rightIdx);
            if (!rightByKey.TryGetValue(key, out var list))
            {
                list = new List<(StructuralRow, Z64)>();
                rightByKey[key] = list;
            }

            list.Add((row, w));
        }

        // A residual (non-equi ON conjunct) participates in match detection:
        // a left row whose key matches but whose residual fails is UNMATCHED
        // and must still NULL-pad. Evaluated per (left row, right row) pair,
        // so two left rows under one key can disagree — this is the direct,
        // obviously-correct statement of the semantics that the circuit's
        // anti-join rewrite has to reproduce.
        var residualFn = plan.Residual is null
            ? null
            : ExpressionCompiler.CompileScalar(plan.Residual);

        var builder = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (lrow, lw) in left)
        {
            // Null-keyed left row: always NULL-padded.
            if (HasNullKey(lrow, leftIdx))
            {
                builder.Add(NullPadRight(ctx.Codec, lrow, leftCount, rightCount), lw);
                continue;
            }

            var key = ExtractKey(ctx.Codec, lrow, leftIdx);
            var matchedAny = false;
            if (rightByKey.TryGetValue(key, out var matches))
            {
                foreach (var (rrow, rw) in matches)
                {
                    var merged = MergeRows(ctx.Codec, lrow, rrow, leftCount, rightCount);
                    if (residualFn is not null && residualFn(merged) is not true)
                    {
                        continue;
                    }

                    matchedAny = true;
                    builder.AddProduct(merged, lw, rw);
                }
            }

            if (!matchedAny)
            {
                builder.Add(NullPadRight(ctx.Codec, lrow, leftCount, rightCount), lw);
            }
        }

        return builder.Build();
    }

    private static ZSet<StructuralRow, Z64> BatchRightOuterJoin(JoinPlan plan, BatchEvalContext ctx)
    {
        // Swap sides: RIGHT JOIN is LEFT JOIN with (left, right) reversed,
        // but the output columns retain the user's written order (a-cols,
        // then b-cols). For unmatched right rows, left-side cols are NULL.
        var left = Evaluate(plan.Left, ctx);
        var right = Evaluate(plan.Right, ctx);
        var (leftIdx, rightIdx) = KeyIndices(plan);
        var leftCount = plan.Left.Schema.Count;
        var rightCount = plan.Right.Schema.Count;

        var leftByKey = new Dictionary<StructuralRow, List<(StructuralRow Row, Z64 Weight)>>();
        foreach (var (row, w) in left)
        {
            if (HasNullKey(row, leftIdx))
            {
                continue;
            }

            var key = ExtractKey(ctx.Codec, row, leftIdx);
            if (!leftByKey.TryGetValue(key, out var list))
            {
                list = new List<(StructuralRow, Z64)>();
                leftByKey[key] = list;
            }

            list.Add((row, w));
        }

        // See BatchLeftOuterJoin: a residual participates in match detection.
        var residualFn = plan.Residual is null
            ? null
            : ExpressionCompiler.CompileScalar(plan.Residual);

        var builder = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (rrow, rw) in right)
        {
            if (HasNullKey(rrow, rightIdx))
            {
                builder.Add(NullPadLeft(ctx.Codec, rrow, leftCount, rightCount), rw);
                continue;
            }

            var key = ExtractKey(ctx.Codec, rrow, rightIdx);
            var matchedAny = false;
            if (leftByKey.TryGetValue(key, out var matches))
            {
                foreach (var (lrow, lw) in matches)
                {
                    var merged = MergeRows(ctx.Codec, lrow, rrow, leftCount, rightCount);
                    if (residualFn is not null && residualFn(merged) is not true)
                    {
                        continue;
                    }

                    matchedAny = true;
                    builder.AddProduct(merged, lw, rw);
                }
            }

            if (!matchedAny)
            {
                builder.Add(NullPadLeft(ctx.Codec, rrow, leftCount, rightCount), rw);
            }
        }

        return builder.Build();
    }

    private static ZSet<StructuralRow, Z64> BatchFullOuterJoin(JoinPlan plan, BatchEvalContext ctx)
    {
        // FULL OUTER = inner (both sides present) + NULL-padded-right (left rows
        // whose key has no right match) + NULL-padded-left (right rows whose key
        // has no left match). Null-keyed rows can never match: each emits its own
        // NULL-padded row.
        var left = Evaluate(plan.Left, ctx);
        var right = Evaluate(plan.Right, ctx);
        var (leftIdx, rightIdx) = KeyIndices(plan);
        var leftCount = plan.Left.Schema.Count;
        var rightCount = plan.Right.Schema.Count;

        var rightByKey = new Dictionary<StructuralRow, List<(StructuralRow Row, Z64 Weight)>>();
        foreach (var (row, w) in right)
        {
            if (HasNullKey(row, rightIdx))
            {
                continue;
            }

            var key = ExtractKey(ctx.Codec, row, rightIdx);
            if (!rightByKey.TryGetValue(key, out var list))
            {
                rightByKey[key] = list = new List<(StructuralRow, Z64)>();
            }

            list.Add((row, w));
        }

        // See BatchLeftOuterJoin: a residual participates in match detection.
        var residualFn = plan.Residual is null
            ? null
            : ExpressionCompiler.CompileScalar(plan.Residual);

        // Track which right ROWS found a left match, so the right-only pass
        // below skips exactly those. Rows, not keys: with a residual, two right
        // rows under one key can disagree about whether they matched (the
        // residual may read left columns). Z-set rows are consolidated, so the
        // row value identifies it uniquely.
        var matchedRightRows = new HashSet<StructuralRow>();
        var builder = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (lrow, lw) in left)
        {
            if (HasNullKey(lrow, leftIdx))
            {
                builder.Add(NullPadRight(ctx.Codec, lrow, leftCount, rightCount), lw);
                continue;
            }

            var key = ExtractKey(ctx.Codec, lrow, leftIdx);
            var matchedAny = false;
            if (rightByKey.TryGetValue(key, out var matches))
            {
                foreach (var (rrow, rw) in matches)
                {
                    var merged = MergeRows(ctx.Codec, lrow, rrow, leftCount, rightCount);
                    if (residualFn is not null && residualFn(merged) is not true)
                    {
                        continue;
                    }

                    matchedAny = true;
                    matchedRightRows.Add(rrow);
                    builder.AddProduct(merged, lw, rw);
                }
            }

            if (!matchedAny)
            {
                builder.Add(NullPadRight(ctx.Codec, lrow, leftCount, rightCount), lw);
            }
        }

        // Right-only rows: null-keyed always pad; otherwise pad iff the row
        // itself never matched.
        foreach (var (rrow, rw) in right)
        {
            if (HasNullKey(rrow, rightIdx))
            {
                builder.Add(NullPadLeft(ctx.Codec, rrow, leftCount, rightCount), rw);
                continue;
            }

            if (!matchedRightRows.Contains(rrow))
            {
                builder.Add(NullPadLeft(ctx.Codec, rrow, leftCount, rightCount), rw);
            }
        }

        return builder.Build();
    }

    // ---- Aggregate ----

    private static ZSet<StructuralRow, Z64> BatchAggregate(AggregatePlan plan, BatchEvalContext ctx)
    {
        // Mirrors CompositeAggregator inside IncrementalAggregate: per-group
        // multiset keyed by FULL ROW, fresh aggregate evaluation per group.
        // Linear-preserving emission gate (matches CompositeAggregator): a
        // group is emitted iff the sum of weights in its row-multiset is
        // non-zero, per the DBSP paper §7.2-7.4 and Feldera's Aggregator
        // trait contract.
        var input = Evaluate(plan.Input, ctx);

        // Group key = any scalar expression, compiled to a per-row delegate
        // (mirrors PlanToCircuit.CompileAggregate so the oracle keys identically).
        var keyFns = new Func<IReadOnlyList<object?>, object?>[plan.GroupKeys.Count];
        var keyCols = new SchemaColumn[plan.GroupKeys.Count];
        for (var i = 0; i < plan.GroupKeys.Count; i++)
        {
            keyFns[i] = ExpressionCompiler.CompileScalar(plan.GroupKeys[i]);
            keyCols[i] = new SchemaColumn("$gk" + i, plan.GroupKeys[i].Type);
        }

        var groupKeySchema = new Schema(keyCols);

        var sqlAggs = new SqlAggregator[plan.Aggregates.Count];
        for (var i = 0; i < plan.Aggregates.Count; i++)
        {
            sqlAggs[i] = BuildSqlAggregator(plan.Aggregates[i]);
        }

        // Partition input rows by group key into per-group Z-set builders.
        var groups = new Dictionary<StructuralRow, ZSetBuilder<StructuralRow, Z64>>();
        foreach (var (row, w) in input)
        {
            var kvs = new object?[keyFns.Length];
            for (var i = 0; i < keyFns.Length; i++)
            {
                kvs[i] = keyFns[i](row);
            }

            var key = ctx.Codec.AdoptRow(groupKeySchema, kvs);
            if (!groups.TryGetValue(key, out var gb))
            {
                gb = new ZSetBuilder<StructuralRow, Z64>();
                groups[key] = gb;
            }

            gb.Add(row, w);
        }

        var result = new ZSetBuilder<StructuralRow, Z64>();
        var groupCount = plan.GroupKeys.Count;
        var aggCount = plan.Aggregates.Count;
        var emitted = 0;
        foreach (var (key, gb) in groups)
        {
            var groupZSet = gb.Build();
            if (Z64.IsZero(groupZSet.SumWeights()))
            {
                // No row, but the plan as written still evaluates each row's arguments, as the
                // incremental aggregate does on its delta rows: under DBSPNET_SIGNED_INPUTS a
                // group of rows whose weights cancel raises the same data errors (docs/design-
                // robustness.md Phase 1, finding 9). Well-formed inputs never leave such a group.
                RaiseArgumentErrors(plan, groupZSet);

                // The incremental aggregate also folds such a group (its trace still holds the
                // rows), so a result that does not fit its type (a DECIMAL or BIGINT SUM,
                // docs/design-data-errors.md) raises there too; the value itself is not emitted.
                for (var i = 0; i < aggCount; i++)
                {
                    _ = sqlAggs[i].Compute(groupZSet);
                }

                continue;
            }

            var vs = new object?[groupCount + aggCount];
            for (var i = 0; i < groupCount; i++)
            {
                vs[i] = key[i];
            }

            for (var i = 0; i < aggCount; i++)
            {
                vs[groupCount + i] = sqlAggs[i].Compute(groupZSet);
            }

            result.Add(ctx.Codec.AdoptRow(plan.Schema, vs), Z64.One);
            emitted++;
        }

        // An aggregate without GROUP BY has one row even over no input (PlanToCircuit.WithEmptySetRow).
        if (groupCount == 0 && aggCount > 0 && emitted == 0)
        {
            result.Add(ctx.Codec.AdoptRow(plan.Schema, PlanToCircuit.EmptySetRow(plan)), Z64.One);
        }

        return result.Build();
    }

    // Batch window aggregate — the from-scratch oracle for
    // PartitionedWindowAggregateOp. For each partition, each row's frame is the
    // rows whose ORDER BY value lies in the (value-space) frame range; the
    // aggregate over that multiset is appended to the row. Mirrors the operator's
    // value-based frame geometry so the incremental run telescopes to this.
    private static ZSet<StructuralRow, Z64> BatchWindowAggregate(WindowAggregatePlan plan, BatchEvalContext ctx)
    {
        var input = Evaluate(plan.Input, ctx);

        var partFns = new Func<IReadOnlyList<object?>, object?>[plan.PartitionKeys.Count];
        for (var i = 0; i < plan.PartitionKeys.Count; i++)
        {
            partFns[i] = ExpressionCompiler.CompileScalar(plan.PartitionKeys[i]);
        }

        var sqlAggs = new SqlAggregator[plan.Aggregates.Count];
        for (var i = 0; i < plan.Aggregates.Count; i++)
        {
            sqlAggs[i] = BuildSqlAggregator(plan.Aggregates[i]);
        }

        var whole = plan.OrderKey is null;
        Func<IReadOnlyList<object?>, object?>? orderFn =
            plan.OrderKey is { } sk ? ExpressionCompiler.CompileScalar(sk.Expression) : null;
        var descending = plan.OrderKey?.Descending ?? false;
        var nullsFirst = plan.OrderKey?.NullsFirst ?? false;
        var preceding = plan.Frame?.Preceding;
        var aggCount = plan.Aggregates.Count;

        // Partition rows (keyed by the partition tuple); carry each row's order
        // value alongside.
        var parts = new Dictionary<StructuralRow, List<(StructuralRow Row, long Weight, long Value, bool Null)>>();
        foreach (var (row, w) in input)
        {
            var kvs = new object?[partFns.Length];
            for (var i = 0; i < partFns.Length; i++)
            {
                kvs[i] = partFns[i](row);
            }

            var key = new StructuralRow(kvs);
            var orderValue = orderFn?.Invoke(row);
            var isNull = orderFn is not null && orderValue is null;
            var value = orderValue is { } v ? MonotoneKey.Extract(v) : 0L;
            if (!parts.TryGetValue(key, out var lst))
            {
                lst = new List<(StructuralRow, long, long, bool)>();
                parts[key] = lst;
            }

            lst.Add((row, w.Value, value, isNull));
        }

        var result = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (_, rows) in parts)
        {
            foreach (var r in rows)
            {
                ZSet<StructuralRow, Z64> frame;
                if (whole)
                {
                    frame = ZSet.FromEntries(rows.Select(x => (x.Row, new Z64(x.Weight))));
                }
                else if (r.Null)
                {
                    // A NULL key's peers are the other NULLs. RANGE: its bounded frame is them; its
                    // running frame is them and, when NULLs sort last, every value row before them.
                    var running = preceding is null;
                    frame = ZSet.FromEntries(rows
                        .Where(x => x.Null || (running && !nullsFirst))
                        .Select(x => (x.Row, new Z64(x.Weight))));
                }
                else
                {
                    long lo, hi;
                    if (preceding is null)
                    {
                        lo = descending ? r.Value : long.MinValue;
                        hi = descending ? long.MaxValue : r.Value;
                    }
                    else
                    {
                        lo = descending ? r.Value : Saturating(r.Value, -preceding.Value);
                        hi = descending ? Saturating(r.Value, preceding.Value) : r.Value;
                    }

                    // A value row's frame holds the NULLs only when it runs from the start and they
                    // sort first.
                    var nullsIn = preceding is null && nullsFirst;
                    frame = ZSet.FromEntries(rows
                        .Where(x => x.Null ? nullsIn : x.Value >= lo && x.Value <= hi)
                        .Select(x => (x.Row, new Z64(x.Weight))));
                }

                var nonEmpty = !Z64.IsZero(frame.SumWeights());
                var vs = new object?[r.Row.Count + aggCount];
                for (var i = 0; i < r.Row.Count; i++)
                {
                    vs[i] = r.Row[i];
                }

                for (var i = 0; i < aggCount; i++)
                {
                    // A frame whose weights sum to zero takes the aggregate's empty value (a count
                    // is 0, never NULL), as CompositeAggregator does for a window.
                    vs[r.Row.Count + i] = nonEmpty ? sqlAggs[i].Compute(frame) : sqlAggs[i].EmptyValue;
                }

                result.Add(new StructuralRow(vs), new Z64(r.Weight));
            }
        }

        return result.Build();
    }

    private static long Saturating(long a, long b) =>
        b > 0 && a > long.MaxValue - b ? long.MaxValue : b < 0 && a < long.MinValue - b ? long.MinValue : a + b;

    // Batch LAG/LEAD — the from-scratch oracle for PartitionedOffsetOp. Sort each
    // partition by the total order, expand weights into positional slots, and read
    // each function's value from its offset slot. Mirrors the operator exactly.
    private static ZSet<StructuralRow, Z64> BatchWindowOffset(WindowOffsetPlan plan, BatchEvalContext ctx)
    {
        var input = Evaluate(plan.Input, ctx);

        var partFns = new Func<IReadOnlyList<object?>, object?>[plan.PartitionKeys.Count];
        for (var i = 0; i < plan.PartitionKeys.Count; i++)
        {
            partFns[i] = ExpressionCompiler.CompileScalar(plan.PartitionKeys[i]);
        }

        var sortKeys = new Func<StructuralRow, object?>[plan.OrderKeys.Count];
        var sortDescending = new bool[plan.OrderKeys.Count];
        var sortNullsFirst = new bool[plan.OrderKeys.Count];
        for (var i = 0; i < plan.OrderKeys.Count; i++)
        {
            var sortScalar = ExpressionCompiler.CompileScalar(plan.OrderKeys[i].Expression);
            sortKeys[i] = row => sortScalar(row);
            sortDescending[i] = plan.OrderKeys[i].Descending;
            sortNullsFirst[i] = plan.OrderKeys[i].NullsFirst;
        }

        var order = new SortKeyComparer<StructuralRow>(
            sortKeys, sortDescending, sortNullsFirst, StructuralRowComparer.Instance);

        var valueFns = new Func<StructuralRow, object?>[plan.Functions.Count];
        for (var i = 0; i < plan.Functions.Count; i++)
        {
            valueFns[i] = ExpressionCompiler.CompileScalar(plan.Functions[i].Value);
        }

        var parts = new Dictionary<StructuralRow, List<(StructuralRow Row, long Weight)>>();
        foreach (var (row, w) in input)
        {
            var kvs = new object?[partFns.Length];
            for (var i = 0; i < partFns.Length; i++)
            {
                kvs[i] = partFns[i](row);
            }

            var key = new StructuralRow(kvs);
            if (!parts.TryGetValue(key, out var lst))
            {
                lst = new List<(StructuralRow, long)>();
                parts[key] = lst;
            }

            lst.Add((row, w.Value));
        }

        var result = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (_, rows) in parts)
        {
            rows.Sort((a, b) => order.Compare(a.Row, b.Row));
            var slots = new List<StructuralRow>();
            foreach (var (row, weight) in rows)
            {
                for (var c = 0L; c < weight; c++)
                {
                    slots.Add(row);
                }
            }

            for (var j = 0; j < slots.Count; j++)
            {
                var baseRow = slots[j];
                var vs = new object?[baseRow.Count + plan.Functions.Count];
                for (var i = 0; i < baseRow.Count; i++)
                {
                    vs[i] = baseRow[i];
                }

                for (var s = 0; s < plan.Functions.Count; s++)
                {
                    var fn = plan.Functions[s];
                    if (fn.Kind is OffsetKind.FirstNonNull or OffsetKind.LastNonNull)
                    {
                        var candidates = fn.Kind == OffsetKind.FirstNonNull ? slots : slots.AsEnumerable().Reverse();
                        vs[baseRow.Count + s] = candidates.Select(valueFns[s]).FirstOrDefault(v => v is not null);
                        continue;
                    }
                    var src = fn.Kind switch
                    {
                        OffsetKind.Lag => j - fn.Offset,
                        OffsetKind.Lead => j + fn.Offset,
                        OffsetKind.FirstValue => 0,
                        OffsetKind.LastValue => slots.Count - 1,
                        _ => j,
                    };
                    vs[baseRow.Count + s] = src >= 0 && src < slots.Count ? valueFns[s](slots[(int)src]) : fn.Default;
                }

                result.Add(new StructuralRow(vs), Z64.One);
            }
        }

        return result.Build();
    }

    // Batch partitioned TOP-K — the from-scratch oracle for PartitionedTopKOp: rank each
    // partition as BatchPartitionedRank does and keep the rows ranked within the limit. A
    // ROW_NUMBER cut can split a row's copies (copy i of a row at position p ranks p + i);
    // a RANK / DENSE_RANK cut keeps or drops a whole tie group, copies included.
    private static ZSet<StructuralRow, Z64> BatchPartitionedTopK(PartitionedTopKPlan plan, BatchEvalContext ctx)
    {
        // The rows whose rank is at most the limit, with their weight in the window. The rank is not
        // output, so it is never formed: the positions are counted exactly (#55) and no row is
        // expanded copy by copy, so a row of weight near 2^63 costs what a row of weight 1 does.
        // ROW_NUMBER keeps the first `limit` positions (a cut can split a row's copies); RANK and
        // DENSE_RANK keep whole tie groups.
        var (parts, order, sortKeyOnly) = SortedPartitions(plan.Input, plan.PartitionKeys, plan.SortKeys, ctx);
        var result = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var rows in parts.Values)
        {
            rows.Sort((a, b) => order.Compare(a.Row, b.Row));
            Int128 rowsBefore = 0;
            Int128 denseRank = 0;
            StructuralRow? groupKey = null;
            var groupKept = false;
            foreach (var (row, weight) in rows)
            {
                if (weight <= 0)
                {
                    continue;
                }

                if (plan.Function == RankFunction.RowNumber)
                {
                    var take = Int128.Min(weight, plan.Limit - rowsBefore);
                    if (take > 0)
                    {
                        result.Add(row, new Z64((long)take));
                    }
                }
                else
                {
                    if (groupKey is null || sortKeyOnly.Compare(groupKey, row) != 0)
                    {
                        denseRank++;
                        groupKept = (plan.Function == RankFunction.DenseRank ? denseRank : rowsBefore + 1) <= plan.Limit;
                        groupKey = row;
                    }

                    if (groupKept)
                    {
                        result.Add(row, new Z64(weight));
                    }
                }

                rowsBefore += weight;
            }
        }

        return result.Build();
    }

    // Batch ORDER BY … LIMIT / OFFSET — the from-scratch oracle for TopKOp: the rows at sort
    // positions [Offset, Offset + Limit) of the whole input under the sort keys, ties broken by
    // the full row (a total order), each copy of a row taking its own position. Rows of
    // non-positive weight take no position, as in BatchPartitionedRank.
    private static ZSet<StructuralRow, Z64> BatchTopK(TopKPlan plan, BatchEvalContext ctx)
    {
        var input = Evaluate(plan.Input, ctx);
        var sortKeys = new Func<StructuralRow, object?>[plan.SortKeys.Count];
        var sortDescending = new bool[plan.SortKeys.Count];
        var sortNullsFirst = new bool[plan.SortKeys.Count];
        for (var i = 0; i < plan.SortKeys.Count; i++)
        {
            var sortScalar = ExpressionCompiler.CompileScalar(plan.SortKeys[i].Expression);
            sortKeys[i] = row => sortScalar(row);
            sortDescending[i] = plan.SortKeys[i].Descending;
            sortNullsFirst[i] = plan.SortKeys[i].NullsFirst;
        }

        var order = new SortKeyComparer<StructuralRow>(
            sortKeys, sortDescending, sortNullsFirst, StructuralRowComparer.Instance);
        var rows = new List<(StructuralRow Row, long Weight)>();
        foreach (var (row, w) in input)
        {
            if (w.Value > 0)
            {
                rows.Add((row, w.Value));
            }
        }

        rows.Sort((a, b) => order.Compare(a.Row, b.Row));
        // Exact positions (#55): a sum of weights, or OFFSET + LIMIT, can pass 2^63; no LIMIT is no end.
        Int128 from = plan.Offset ?? 0;
        var to = plan.Limit is { } limit ? from + limit : Int128.MaxValue;
        var result = new ZSetBuilder<StructuralRow, Z64>();
        Int128 pos = 0;
        foreach (var (row, weight) in rows)
        {
            var keep = Int128.Min(pos + weight, to) - Int128.Max(pos, from);
            if (keep > 0)
            {
                result.Add(row, new Z64((long)keep));
            }

            pos += weight;
            if (pos >= to)
            {
                break;
            }
        }

        return result.Build();
    }

    // A rank's or TOP-K's input split by partition key, each partition's (row, weight) list, with the
    // total order and the ORDER-BY-keys-only order (tie groups).
    private static (Dictionary<StructuralRow, List<(StructuralRow Row, long Weight)>> Parts, SortKeyComparer<StructuralRow> Order, SortKeyComparer<StructuralRow> SortKeyOnly) SortedPartitions(
        LogicalPlan inputPlan, IReadOnlyList<ResolvedExpression> partitionKeys, IReadOnlyList<SortKey> sortKeyPlans, BatchEvalContext ctx)
    {
        var input = Evaluate(inputPlan, ctx);

        var partFns = new Func<IReadOnlyList<object?>, object?>[partitionKeys.Count];
        for (var i = 0; i < partitionKeys.Count; i++)
        {
            partFns[i] = ExpressionCompiler.CompileScalar(partitionKeys[i]);
        }

        var sortKeys = new Func<StructuralRow, object?>[sortKeyPlans.Count];
        var sortDescending = new bool[sortKeyPlans.Count];
        var sortNullsFirst = new bool[sortKeyPlans.Count];
        for (var i = 0; i < sortKeyPlans.Count; i++)
        {
            var sortScalar = ExpressionCompiler.CompileScalar(sortKeyPlans[i].Expression);
            sortKeys[i] = row => sortScalar(row);
            sortDescending[i] = sortKeyPlans[i].Descending;
            sortNullsFirst[i] = sortKeyPlans[i].NullsFirst;
        }

        var order = new SortKeyComparer<StructuralRow>(
            sortKeys, sortDescending, sortNullsFirst, StructuralRowComparer.Instance);
        var sortKeyOnly = new SortKeyComparer<StructuralRow>(
            sortKeys, sortDescending, sortNullsFirst, ConstantZeroComparer<StructuralRow>.Instance);

        var parts = new Dictionary<StructuralRow, List<(StructuralRow Row, long Weight)>>();
        foreach (var (row, w) in input)
        {
            var kvs = new object?[partFns.Length];
            for (var i = 0; i < partFns.Length; i++)
            {
                kvs[i] = partFns[i](row);
            }

            var key = new StructuralRow(kvs);
            if (!parts.TryGetValue(key, out var lst))
            {
                lst = new List<(StructuralRow, long)>();
                parts[key] = lst;
            }

            lst.Add((row, w.Value));
        }

        return (parts, order, sortKeyOnly);
    }

    // Batch rank-in-output — the from-scratch oracle for PartitionedRankOp. Sort
    // each partition by the total order and assign each row its rank, widened onto
    // the row. Mirrors PartitionedRankOp.ComputeWindow exactly (multiplicity and
    // tie semantics included).
    private static ZSet<StructuralRow, Z64> BatchPartitionedRank(PartitionedRankPlan plan, BatchEvalContext ctx)
    {
        var (parts, order, sortKeyOnly) = SortedPartitions(plan.Input, plan.PartitionKeys, plan.SortKeys, ctx);

        StructuralRow Widen(StructuralRow row, long rank)
        {
            var vs = new object?[row.Count + 1];
            for (var i = 0; i < row.Count; i++)
            {
                vs[i] = row[i];
            }

            vs[row.Count] = rank;
            return new StructuralRow(vs);
        }

        var result = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (_, rows) in parts)
        {
            rows.Sort((a, b) => order.Compare(a.Row, b.Row));

            // Exact counts (#55), narrowed with a check where a rank is output: a ROW_NUMBER or RANK
            // past BIGINT overflows.
            if (plan.Function == RankFunction.RowNumber)
            {
                Int128 pos = 0;
                foreach (var (row, weight) in rows)
                {
                    if (weight <= 0)
                    {
                        continue;
                    }

                    for (var i = 0L; i < weight; i++)
                    {
                        result.Add(Widen(row, checked((long)(pos + i + 1))), Z64.One);
                    }

                    pos += weight;
                }

                continue;
            }

            var dense = plan.Function == RankFunction.DenseRank;
            Int128 rowsBefore = 0;
            long denseRank = 0;
            long groupRank = 0;
            StructuralRow? groupKey = null;
            foreach (var (row, weight) in rows)
            {
                if (weight <= 0)
                {
                    continue;
                }

                if (groupKey is null || sortKeyOnly.Compare(groupKey, row) != 0)
                {
                    denseRank++;
                    groupRank = dense ? denseRank : checked((long)(rowsBefore + 1));
                    groupKey = row;
                }

                result.Add(Widen(row, groupRank), new Z64(weight));
                rowsBefore += weight;
            }
        }

        return result.Build();
    }

    // Local copy of the switch in PlanToCircuit, kept in sync by the
    // resolver producing the same AggregateCall shape.
    private static void RaiseArgumentErrors(AggregatePlan plan, ZSet<StructuralRow, Z64> group)
    {
        foreach (var call in plan.Aggregates)
        {
            if (call.Argument is null)
            {
                continue;
            }

            var argument = ExpressionCompiler.CompileScalar(call.Argument);
            foreach (var (row, _) in group)
            {
                argument(row);
            }
        }
    }

    private static SqlAggregator BuildSqlAggregator(AggregateCall call) => call.Kind switch
    {
        AggregateKind.CountStar => new SqlCountStarAggregator(),
        AggregateKind.Count => new SqlCountAggregator(ExpressionCompiler.CompileScalar(call.Argument!)),
        // DBSPNET_SIGNED_INPUTS: the presence aggregates sum each value's weights (#25), as the
        // engines' do under the setting.
        AggregateKind.CountDistinct when SignedInputsMode.Enabled => new SqlCountDistinctPerValueAggregator(ExpressionCompiler.CompileScalar(call.Argument!)),
        AggregateKind.CountDistinct => new SqlCountDistinctAggregator(ExpressionCompiler.CompileScalar(call.Argument!)),
        AggregateKind.ApproxCountDistinct when SignedInputsMode.Enabled => new SqlApproxCountDistinctPerValueAggregator(ExpressionCompiler.CompileScalar(call.Argument!)),
        AggregateKind.ApproxCountDistinct => new SqlApproxCountDistinctAggregator(ExpressionCompiler.CompileScalar(call.Argument!)),
        AggregateKind.ApproxPercentile => DdSketchSupport.BuildStructuralPercentile(call),
        AggregateKind.Sum => new SqlSumAggregator(ExpressionCompiler.CompileScalar(call.Argument!), call.ResultType, summedWeightPresence: SignedInputsMode.Enabled && call.Argument!.Type.Nullable),
        AggregateKind.Min when SignedInputsMode.Enabled => new SqlMinMaxPerValueAggregator(ExpressionCompiler.CompileScalar(call.Argument!), wantMin: true),
        AggregateKind.Min => new SqlMinMaxAggregator(ExpressionCompiler.CompileScalar(call.Argument!), wantMin: true),
        AggregateKind.Max when SignedInputsMode.Enabled => new SqlMinMaxPerValueAggregator(ExpressionCompiler.CompileScalar(call.Argument!), wantMin: false),
        AggregateKind.Max => new SqlMinMaxAggregator(ExpressionCompiler.CompileScalar(call.Argument!), wantMin: false),
        AggregateKind.Avg => new SqlAvgAggregator(ExpressionCompiler.CompileScalar(call.Argument!), call.ResultType, call.Argument!.Type),
        AggregateKind.VarSamp => new SqlStddevAggregator(ExpressionCompiler.CompileScalar(call.Argument!), sample: true, sqrt: false),
        AggregateKind.VarPop => new SqlStddevAggregator(ExpressionCompiler.CompileScalar(call.Argument!), sample: false, sqrt: false),
        AggregateKind.StddevSamp => new SqlStddevAggregator(ExpressionCompiler.CompileScalar(call.Argument!), sample: true, sqrt: true),
        AggregateKind.StddevPop => new SqlStddevAggregator(ExpressionCompiler.CompileScalar(call.Argument!), sample: false, sqrt: true),
        _ => throw new InvalidOperationException($"unknown aggregate kind {call.Kind}"),
    };

    // ---- Semi-join (uncorrelated IN-subquery) ----

    private static ZSet<StructuralRow, Z64> BatchSemiJoin(SemiJoinPlan plan, BatchEvalContext ctx)
    {
        // Mirrors CompileSemiJoin: keep outer rows whose composite probe
        // matches at least one inner row's composite key. The key is a tuple
        // of every EquiKeys entry — one for the IN-probe plus one per
        // correlation column. Any NULL component drops the row (NULL = anything
        // is NULL, never TRUE in WHERE).
        if (plan.EquiKeys.Count == 0)
        {
            throw new InvalidOperationException("internal: SemiJoinPlan with no equi-keys");
        }

        var outer = Evaluate(plan.Input, ctx);
        var subquery = Evaluate(plan.Subquery, ctx);

        var innerIndices = new int[plan.EquiKeys.Count];
        for (var i = 0; i < plan.EquiKeys.Count; i++)
        {
            innerIndices[i] = plan.EquiKeys[i].InnerColumnIndex;
        }

        var nullSafe = PlanToCircuit.NullSafeKeys(plan.EquiKeys);
        var matchSet = new HashSet<TupleKey>();
        foreach (var (row, w) in subquery)
        {
            if (!Z64.IsPositive(w))
            {
                continue;
            }

            var key = BuildTupleKey(row, innerIndices, nullSafe);
            if (key is not null)
            {
                matchSet.Add(key.Value);
            }
        }

        var probeFns = new Func<IReadOnlyList<object?>, object?>[plan.EquiKeys.Count];
        for (var i = 0; i < plan.EquiKeys.Count; i++)
        {
            probeFns[i] = ExpressionCompiler.CompileScalar(plan.EquiKeys[i].OuterKey);
        }

        var builder = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (row, w) in outer)
        {
            var probeVals = new object?[probeFns.Length];
            var hasNull = false;
            for (var i = 0; i < probeFns.Length; i++)
            {
                var v = probeFns[i](row);
                if (v is null && !nullSafe[i])
                {
                    hasNull = true;
                    break;
                }

                probeVals[i] = v;
            }

            if (hasNull)
            {
                // A NULL key matches nothing: the semi-join drops the row, the anti-join keeps it
                // (as PlanToCircuit.CompileSemiJoin).
                if (plan.IsAnti)
                {
                    builder.Add(row, w);
                }

                continue;
            }

            var inMatchSet = matchSet.Contains(new TupleKey(probeVals));
            if (inMatchSet != plan.IsAnti)
            {
                builder.Add(row, w);
            }
        }

        return builder.Build();
    }

    /// <summary>The row's key of columns <paramref name="indices"/>, or null when one that is not null-safe is NULL
    /// (it matches nothing).</summary>
    private static TupleKey? BuildTupleKey(StructuralRow row, int[] indices, bool[] nullSafe)
    {
        var vs = new object?[indices.Length];
        for (var i = 0; i < indices.Length; i++)
        {
            var v = row[indices[i]];
            if (v is null && !nullSafe[i])
            {
                return null;
            }

            vs[i] = v;
        }

        return new TupleKey(vs);
    }

    /// <summary>Structural-equality tuple key for the batch semi-join's match set.</summary>
    private readonly struct TupleKey : IEquatable<TupleKey>
    {
        private readonly object?[] _vs;

        public TupleKey(object?[] vs) { _vs = vs; }

        public bool Equals(TupleKey other)
        {
            if (_vs.Length != other._vs.Length) return false;
            for (var i = 0; i < _vs.Length; i++)
            {
                if (!object.Equals(_vs[i], other._vs[i])) return false;
            }

            return true;
        }

        public override bool Equals(object? obj) => obj is TupleKey t && Equals(t);

        public override int GetHashCode()
        {
            var h = 17;
            for (var i = 0; i < _vs.Length; i++)
            {
                h = unchecked(h * 31 + (_vs[i]?.GetHashCode() ?? 0));
            }

            return h;
        }
    }

    // ---- Correlated scalar subquery LEFT JOIN ----

    private static ZSet<StructuralRow, Z64> BatchCorrelatedScalarSubqueryJoin(
        CorrelatedScalarSubqueryJoinPlan plan, BatchEvalContext ctx)
    {
        var outer = Evaluate(plan.Input, ctx);
        var subquery = Evaluate(plan.Subquery, ctx);

        var innerIndices = new int[plan.CorrelationKeys.Count];
        for (var i = 0; i < plan.CorrelationKeys.Count; i++)
        {
            innerIndices[i] = plan.CorrelationKeys[i].InnerColumnIndex;
        }

        // Map composite correlation tuple → the row that has the scalar. Inner rows with
        // any NULL component drop out (no outer can match a NULL key), a null-safe one aside.
        var nullSafe = PlanToCircuit.NullSafeKeys(plan.CorrelationKeys);
        var lookup = new Dictionary<TupleKey, StructuralRow>();
        foreach (var (row, w) in subquery)
        {
            if (!Z64.IsPositive(w)) { continue; }
            var key = BuildTupleKey(row, innerIndices, nullSafe);
            if (key is null) { continue; }
            lookup[key.Value] = row;
        }

        var probeFns = new Func<IReadOnlyList<object?>, object?>[plan.CorrelationKeys.Count];
        for (var i = 0; i < plan.CorrelationKeys.Count; i++)
        {
            probeFns[i] = ExpressionCompiler.CompileScalar(plan.CorrelationKeys[i].OuterKey);
        }

        var scalarOf = PlanToCircuit.ScalarOf(plan);
        var empty = PlanToCircuit.EmptyScalar(plan);
        var builder = new ZSetBuilder<StructuralRow, Z64>();
        var schema = plan.Schema;
        foreach (var (row, w) in outer)
        {
            var probeVals = new object?[probeFns.Length];
            var hasNull = false;
            for (var i = 0; i < probeFns.Length; i++)
            {
                var v = probeFns[i](row);
                if (v is null && !nullSafe[i]) { hasNull = true; break; }
                probeVals[i] = v;
            }

            var scalar = !hasNull && lookup.TryGetValue(new TupleKey(probeVals), out var found)
                ? scalarOf(found)
                : empty();

            // Append the scalar column to the outer row (the subquery's value over no rows on a miss).
            var vs = new object?[row.Count + 1];
            for (var i = 0; i < row.Count; i++) { vs[i] = row[i]; }
            vs[row.Count] = scalar;
            builder.Add(ctx.Codec.AdoptRow(schema, vs), w);
        }

        return builder.Build();
    }

    // ---- Scalar subquery cross-join ----

    private static ZSet<StructuralRow, Z64> BatchScalarSubqueryJoin(ScalarSubqueryJoinPlan plan, BatchEvalContext ctx)
    {
        // Mirrors CompileScalarSubqueryJoin's unit-key LEFT JOIN: append one
        // hidden column per subquery. Empty subquery → NULL column. >1 row
        // in the subquery → undefined (we just use the first positive-weight
        // row, matching our compiler's no-validation stance).
        var current = Evaluate(plan.Input, ctx);
        foreach (var sub in plan.Subqueries)
        {
            var subResult = Evaluate(sub, ctx);
            current = AppendScalarColumn(ctx.Codec, current, subResult);
        }

        return current;
    }

    private static ZSet<StructuralRow, Z64> AppendScalarColumn(
        IRowCodec<StructuralRow> codec,
        ZSet<StructuralRow, Z64> outer,
        ZSet<StructuralRow, Z64> subquery)
    {
        // Pick the "scalar" — any positive-weight row's single column, or NULL.
        object? scalar = null;
        foreach (var (row, w) in subquery)
        {
            if (Z64.IsPositive(w))
            {
                scalar = row[0];
                break;
            }
        }

        var builder = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (row, w) in outer)
        {
            var vs = new object?[row.Count + 1];
            for (var i = 0; i < row.Count; i++)
            {
                vs[i] = row[i];
            }

            vs[row.Count] = scalar;
            builder.Add(codec.AdoptRow(null, vs), w);
        }

        return builder.Build();
    }

    // ---- Helpers ----

    private static (int[] Left, int[] Right) KeyIndices(JoinPlan plan)
    {
        var leftIdx = new int[plan.EquiKeys.Count];
        var rightIdx = new int[plan.EquiKeys.Count];
        for (var i = 0; i < plan.EquiKeys.Count; i++)
        {
            leftIdx[i] = plan.EquiKeys[i].LeftIndex;
            rightIdx[i] = plan.EquiKeys[i].RightIndex;
        }

        return (leftIdx, rightIdx);
    }

    private static Dictionary<StructuralRow, List<(StructuralRow Row, Z64 Weight)>> IndexByKey(
        IRowCodec<StructuralRow> codec, ZSet<StructuralRow, Z64> z, int[] indices, bool allowNullKeys = false)
    {
        var result = new Dictionary<StructuralRow, List<(StructuralRow, Z64)>>();
        foreach (var (row, w) in z)
        {
            if (!allowNullKeys && HasNullKey(row, indices))
            {
                continue;
            }

            var key = ExtractKey(codec, row, indices);
            if (!result.TryGetValue(key, out var list))
            {
                list = new List<(StructuralRow, Z64)>();
                result[key] = list;
            }

            list.Add((row, w));
        }

        return result;
    }

    /// <summary>
    /// A recursive CTE as its least fixpoint, by naive iteration: <c>R₀ = ∅</c>,
    /// <c>Rₙ₊₁ = distinct(base ∪ step(Rₙ))</c>, until <c>Rₙ₊₁ = Rₙ</c>. The circuit
    /// maintains the same fixpoint incrementally; this shares none of its code,
    /// so it is that circuit's oracle.
    /// </summary>
    private static ZSet<StructuralRow, Z64> BatchRecursiveCte(RecursiveCtePlan plan, BatchEvalContext ctx)
    {
        const int MaxIterations = 10_000;
        var baseRows = Evaluate(plan.BasePlan, ctx);
        var r = ZSet<StructuralRow, Z64>.Empty;
        for (var i = 0; i < MaxIterations; i++)
        {
            ctx.Bind(plan.SelfRef, r);
            var next = ToSet(baseRows + Evaluate(plan.RecursivePlan, ctx));
            if (next.Equals(r))
            {
                return r;
            }

            r = next;
        }

        throw new InvalidOperationException(
            $"recursive CTE '{plan.SelfRef.Name}' did not converge after {MaxIterations} iterations");
    }

    /// <summary>Collapse a Z-set to set semantics — weight 1 per distinct
    /// positive-weight row; non-positive-weight rows drop.</summary>
    private static ZSet<StructuralRow, Z64> ToSet(ZSet<StructuralRow, Z64> z)
    {
        if (z.IsEmpty)
        {
            return z;
        }

        var builder = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (row, w) in z)
        {
            if (Z64.IsPositive(w))
            {
                builder.Add(row, Z64.One);
            }
        }

        return builder.Build();
    }

    private static bool HasNullKey(StructuralRow row, int[] indices)
    {
        for (var i = 0; i < indices.Length; i++)
        {
            if (row[indices[i]] is null)
            {
                return true;
            }
        }

        return false;
    }

    private static StructuralRow ExtractKey(IRowCodec<StructuralRow> codec, StructuralRow row, int[] indices)
    {
        var vs = new object?[indices.Length];
        for (var i = 0; i < indices.Length; i++)
        {
            vs[i] = row[indices[i]];
        }

        return codec.AdoptRow(null, vs);
    }

    private static StructuralRow MergeRows(IRowCodec<StructuralRow> codec, StructuralRow left, StructuralRow right, int leftCount, int rightCount)
    {
        var vs = new object?[leftCount + rightCount];
        for (var i = 0; i < leftCount; i++)
        {
            vs[i] = left[i];
        }

        for (var i = 0; i < rightCount; i++)
        {
            vs[leftCount + i] = right[i];
        }

        return codec.AdoptRow(null, vs);
    }

    private static StructuralRow NullPadRight(IRowCodec<StructuralRow> codec, StructuralRow left, int leftCount, int rightCount)
    {
        var vs = new object?[leftCount + rightCount];
        for (var i = 0; i < leftCount; i++)
        {
            vs[i] = left[i];
        }

        return codec.AdoptRow(null, vs);
    }

    private static StructuralRow NullPadLeft(IRowCodec<StructuralRow> codec, StructuralRow right, int leftCount, int rightCount)
    {
        var vs = new object?[leftCount + rightCount];
        for (var i = 0; i < rightCount; i++)
        {
            vs[leftCount + i] = right[i];
        }

        return codec.AdoptRow(null, vs);
    }
}

/// <summary>
/// Snapshot of "inputs" for <see cref="BatchPlanEvaluator"/>: each referenced
/// base table maps to its accumulated Z-set; CTEs may be pre-bound (for the
/// recursive self-ref) or evaluated lazily on first reference (with
/// memoization so a CTE referenced twice still compiles-and-runs once).
/// </summary>
internal sealed class BatchEvalContext
{
    private readonly IReadOnlyDictionary<string, ZSet<StructuralRow, Z64>> _tables;
    private readonly Dictionary<CteRef, ZSet<StructuralRow, Z64>> _ctes;
    private readonly bool _optimizeCtes;

    /// <summary>
    /// Construct a context. The <paramref name="ctes"/> dict is stored by
    /// reference — lazy CTE evaluation in this context memoizes into it, and a
    /// caller may pre-bind entries (e.g. a self-reference) before evaluating.
    /// With <paramref name="optimizeCtes"/>, each CTE's body is optimized before it is
    /// evaluated, as the circuit compiler optimizes it: <c>PlanOptimizer.Optimize</c>
    /// leaves the bodies alone.
    /// </summary>
    public BatchEvalContext(
        IReadOnlyDictionary<string, ZSet<StructuralRow, Z64>> tables,
        Dictionary<CteRef, ZSet<StructuralRow, Z64>> ctes,
        IRowCodec<StructuralRow>? codec = null,
        long now = long.MinValue,
        bool optimizeCtes = false)
    {
        _tables = tables;
        _ctes = ctes;
        _optimizeCtes = optimizeCtes;
        Codec = codec ?? StructuralRowCodec.Instance;
        Now = now;
    }

    /// <summary>Row codec for output-row construction across every plan node.</summary>
    public IRowCodec<StructuralRow> Codec { get; }

    /// <summary>
    /// The logical clock value (<c>NOW()</c>, microseconds since the epoch) a
    /// <see cref="TemporalFilterPlan"/> is evaluated against. The temporal-filter
    /// correctness oracle holds because the filter at logical time <c>t</c> is
    /// exactly the relational filter with <c>NOW = t</c>: the circuit's
    /// accumulated output at the final clock equals this batch evaluation with
    /// <see cref="Now"/> set to that same final clock. <see cref="long.MinValue"/>
    /// is "unset" (no temporal filters in play).
    /// </summary>
    public long Now { get; }

    public ZSet<StructuralRow, Z64> GetTable(string name) =>
        _tables.TryGetValue(name, out var z) ? z : ZSet<StructuralRow, Z64>.Empty;

    /// <summary>Bind <paramref name="cte"/> to <paramref name="value"/>: a recursive CTE's self-reference, per iteration.</summary>
    public void Bind(CteRef cte, ZSet<StructuralRow, Z64> value) => _ctes[cte] = value;

    public ZSet<StructuralRow, Z64> GetCte(CteRef cte)
    {
        if (_ctes.TryGetValue(cte, out var cached))
        {
            return cached;
        }

        // Lazily evaluate this CTE's body (a recursive one as its fixpoint).
        var body = _optimizeCtes ? DbspNet.Sql.Optimizer.PlanOptimizer.OptimizeCteBody(cte.Plan) : cte.Plan;
        var result = BatchPlanEvaluator.Evaluate(body, this);
        _ctes[cte] = result;
        return result;
    }
}
