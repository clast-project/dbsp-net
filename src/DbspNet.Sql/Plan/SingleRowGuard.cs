// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Linq;
using System.Linq.Expressions;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Plan;

/// <summary>
/// A scalar subquery must return at most one row, per correlation key when it is correlated
/// (docs/input-contract.md row E). Feldera's <c>SINGLE_VALUE</c> panics with "More than one value
/// in subquery"; a scalar subquery here was lowered as a LEFT JOIN, which instead repeated every
/// outer row once per subquery row.
///
/// <para><see cref="Wrap"/> rewrites the subquery to
/// <c>Project_sub(Filter_assert(n)(sub ⋈_key COUNT(*) GROUP BY key))</c>: the same rows and schema,
/// but the filter's predicate throws <see cref="InputContractException"/> from the step when a key
/// has more than one row. Being a plan rewrite, both compile paths and the batch oracle enforce it
/// with no new operator, and its state persists like any join and aggregate. A subquery that is
/// already at most one row per key (a global aggregate, or one grouped by the correlation keys)
/// is left alone, so the common shapes pay nothing.</para>
/// </summary>
internal static class SingleRowGuard
{
    /// <summary>The internal predicate: true when its count is at most 1, else it throws. The name
    /// can't be lexed as an identifier, so SQL can't call it.</summary>
    internal const string AssertFunction = "$assert_single_row";

    /// <summary>Guard <paramref name="sub"/>, whose columns <paramref name="keys"/> are its correlation
    /// keys (none for an uncorrelated subquery).</summary>
    internal static LogicalPlan Wrap(LogicalPlan sub, IReadOnlyList<int> keys)
    {
        if (AtMostOneRowPerKey(sub, keys))
        {
            return sub;
        }

        // COUNT(*) is the net weight per key, which assumes no negative integrated row weight
        // (row A): rows a and b with a third row at weight -1 count 1, and so do a at weight 2
        // and b at weight -1.
        if (!SignedInputsMode.Enabled)
        {
            return Guard(sub, sub, keys);
        }

        // Under DBSPNET_SIGNED_INPUTS no count is taken across rows. The distinct rows per key
        // are counted (DISTINCT keeps only rows of positive weight, so no negative row cancels
        // one), and each row's own weight, grouped by all its columns, must be at most 1. A key
        // that passes both holds at most one row of positive weight, and that weight is 1.
        var allColumns = Enumerable.Range(0, sub.Schema.Count).ToArray();
        return Guard(Guard(sub, new DistinctPlan(sub), keys), sub, allColumns);
    }

    /// <summary><paramref name="sub"/>'s rows, each joined to the row count of its key in
    /// <paramref name="counted"/> (same schema) and checked to be at most 1.</summary>
    private static LogicalPlan Guard(LogicalPlan sub, LogicalPlan counted, IReadOnlyList<int> keys)
    {
        var countType = new SqlBigintType(false);
        var groupKeys = new List<ResolvedExpression>(keys.Count);
        var aggCols = new List<SchemaColumn>(keys.Count + 1);
        var equi = new List<JoinEquality>(keys.Count);
        for (var i = 0; i < keys.Count; i++)
        {
            var type = sub.Schema[keys[i]].Type;
            groupKeys.Add(new ResolvedColumn(keys[i], type));
            aggCols.Add(new SchemaColumn("$single_key_" + i, type));
            equi.Add(new JoinEquality(keys[i], i, type));
        }

        aggCols.Add(new SchemaColumn("$single_count", countType));
        var counts = new AggregatePlan(
            counted,
            groupKeys,
            [new AggregateCall(AggregateKind.CountStar, Argument: null, countType)],
            new Schema(aggCols));

        // NULL correlation keys are counted (GROUP BY groups them) and joined, so every subquery
        // row survives the rewrite.
        var joined = new JoinPlan(
            sub, counts, Parser.Ast.JoinType.Inner, equi, Residual: null,
            sub.Schema.Concat(counts.Schema), AllowNullKeys: true);
        var assert = new ResolvedFunctionCall(
            AssertFunction,
            [new ResolvedColumn(sub.Schema.Count + keys.Count, countType)],
            new SqlBooleanType(false));
        var checkedRows = new FilterPlan(joined, assert);
        var projections = new List<ProjectionItem>(sub.Schema.Count);
        for (var i = 0; i < sub.Schema.Count; i++)
        {
            var c = sub.Schema[i];
            projections.Add(new ProjectionItem(new ResolvedColumn(i, c.Type), c.Name, c.Qualifier));
        }

        return new ProjectPlan(checkedRows, projections, sub.Schema);
    }

    /// <summary>True when <paramref name="plan"/> provably holds at most one row for each value of
    /// its columns <paramref name="keys"/>: an aggregate whose group keys are all among them, seen
    /// through filters and column-only projections.</summary>
    internal static bool AtMostOneRowPerKey(LogicalPlan plan, IReadOnlyList<int> keys)
    {
        switch (plan)
        {
            case AggregatePlan a:
                for (var g = 0; g < a.GroupKeys.Count; g++)
                {
                    if (!keys.Contains(g))
                    {
                        return false;
                    }
                }

                return true;
            case FilterPlan f:
                return AtMostOneRowPerKey(f.Input, keys);
            case ProjectPlan p:
                // A key that is a plain column maps to its input column; any other key is
                // dropped, which only weakens the proof.
                var mapped = new List<int>(keys.Count);
                foreach (var k in keys)
                {
                    if (p.Projections[k].Expression is ResolvedColumn rc)
                    {
                        mapped.Add(rc.Index);
                    }
                }

                return AtMostOneRowPerKey(p.Input, mapped);
            default:
                return false;
        }
    }
}

/// <summary>The predicate <see cref="SingleRowGuard"/> filters with.</summary>
internal sealed class AssertSingleRowFunction : IScalarFunction
{
    private static readonly System.Reflection.MethodInfo BoxedCheck =
        typeof(AssertSingleRowFunction).GetMethod(nameof(CheckBoxed), System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic)!;

    private static readonly System.Reflection.MethodInfo TypedCheck =
        typeof(AssertSingleRowFunction).GetMethod(nameof(Check), System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic)!;

    public string Name => SingleRowGuard.AssertFunction;

    public ResolvedFunctionCall Resolve(IReadOnlyList<ResolvedExpression> args) =>
        new(Name, args, new SqlBooleanType(false));

    public Expression BuildStructural(ResolvedFunctionCall fn, Func<ResolvedExpression, Expression> buildArg) =>
        Expression.Call(BoxedCheck, Expression.Convert(buildArg(fn.Arguments[0]), typeof(object)));

    public Expression? BuildTyped(ResolvedFunctionCall fn, IReadOnlyList<ResolvedExpression> a, Expression[] t) =>
        Expression.Call(TypedCheck, Expression.Convert(t[0], typeof(long)));

    private static object CheckBoxed(object? count) => Check(Convert.ToInt64(count, System.Globalization.CultureInfo.InvariantCulture));

    private static bool Check(long count) =>
        count <= 1
            ? true
            : throw new InputContractException($"a scalar subquery returned more than one row ({count})");
}
