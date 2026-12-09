// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.EndToEnd.SqlLogicTest;

/// <summary>
/// Whether a plan's joins build more pairs than a query may, found before the query runs. The engine joins
/// in the order the FROM list gives (docs/skipped.md, Compiler: join reordering is deferred), so a comma
/// join of many tables that only a later predicate links builds a cross product: select5's 23-table joins
/// reach 10^k rows. A step cannot be interrupted, so such a query is classified before it runs
/// (<see cref="SltClasses.JoinReordering"/>).
/// <para>
/// The count is exact, not estimated: bottom-up, each join's inputs are evaluated with the batch evaluator
/// over a given state of the tables (the runner asks for two: see <c>SltRunner.JoinTooLarge</c>), and the pairs the join builds are counted from them (the product of the
/// sides; for an equi join, per key, the product of each side's rows with that key, NULL keys pairing with
/// nothing) before the join itself
/// is evaluated. So a join is evaluated only when it is under the limit, and the check cannot hang either.
/// </para>
/// </summary>
internal static class SltJoinCost
{
    /// <summary>True when some join in <paramref name="plan"/> builds more than <paramref name="limit"/> pairs.</summary>
    public static bool Exceeds(LogicalPlan plan, Func<LogicalPlan, ZSet<StructuralRow, Z64>> evaluate, double limit)
    {
        try
        {
            return Walk(plan, evaluate, limit, new HashSet<CteRef>(ReferenceEqualityComparer.Instance));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // A plan the batch evaluator cannot take apart (a CTE scan out of its scope, a data error):
            // the run itself decides.
            return false;
        }
    }

    /// <summary>Whether <paramref name="plan"/> joins at all.</summary>
    public static bool HasJoin(LogicalPlan plan) => HasJoin(plan, new HashSet<CteRef>(ReferenceEqualityComparer.Instance));

    private static bool HasJoin(LogicalPlan plan, HashSet<CteRef> seen) =>
        plan is JoinPlan || Children(plan, seen).Any(c => HasJoin(c, seen));

    private static bool Walk(
        LogicalPlan plan, Func<LogicalPlan, ZSet<StructuralRow, Z64>> evaluate, double limit, HashSet<CteRef> seen)
    {
        foreach (var child in Children(plan, seen))
        {
            if (Walk(child, evaluate, limit, seen))
            {
                return true;
            }
        }

        if (plan is not JoinPlan join)
        {
            return false;
        }

        var left = evaluate(join.Left);
        var right = evaluate(join.Right);
        return Pairs(left, right, join.EquiKeys, join.AllowNullKeys) > limit;
    }

    private static double Pairs(
        ZSet<StructuralRow, Z64> left, ZSet<StructuralRow, Z64> right, IReadOnlyList<JoinEquality> keys, bool allowNullKeys)
    {
        if (keys.Count == 0)
        {
            return Rows(left) * Rows(right);
        }

        var counts = new Dictionary<string, double>(StringComparer.Ordinal);
        // A NULL key component pairs with nothing (unless the join is a null-safe one).
        foreach (var kv in left)
        {
            if (Key(kv.Key, keys, l: true, allowNullKeys) is { } k)
            {
                counts[k] = counts.GetValueOrDefault(k) + Math.Abs(kv.Value.Value);
            }
        }

        var pairs = 0.0;
        foreach (var kv in right)
        {
            if (Key(kv.Key, keys, l: false, allowNullKeys) is not { } k)
            {
                continue;
            }

            pairs += counts.GetValueOrDefault(k) * Math.Abs(kv.Value.Value);
        }

        return pairs;
    }

    private static double Rows(ZSet<StructuralRow, Z64> z) => z.Sum(kv => (double)Math.Abs(kv.Value.Value));

    private static string? Key(StructuralRow row, IReadOnlyList<JoinEquality> keys, bool l, bool allowNullKeys)
    {
        var cells = new object?[keys.Count];
        for (var i = 0; i < keys.Count; i++)
        {
            cells[i] = row[l ? keys[i].LeftIndex : keys[i].RightIndex];
            if (cells[i] is null && !allowNullKeys)
            {
                return null;
            }
        }

        return RandomPrograms.Cells.RowKey(cells);
    }

    /// <summary>A node's input plans, found by type so that a new node kind is walked without a change here.
    /// A CTE scan's input is its CTE's plan, the first time that CTE is met (<paramref name="seen"/>: a CTE
    /// read twice is checked once, and a recursive CTE's body, which scans itself, ends).</summary>
    private static IEnumerable<LogicalPlan> Children(LogicalPlan plan, HashSet<CteRef> seen)
    {
        if (plan is CteScanPlan scan)
        {
            if (seen.Add(scan.Cte))
            {
                yield return scan.Cte.Plan;
            }

            yield break;
        }

        foreach (var p in plan.GetType().GetProperties())
        {
            if (p.GetIndexParameters().Length > 0)
            {
                continue;
            }

            switch (p.GetValue(plan))
            {
                case LogicalPlan child:
                    yield return child;
                    break;
                case IEnumerable<LogicalPlan> list:
                    foreach (var c in list)
                    {
                        yield return c;
                    }

                    break;
            }
        }
    }
}
