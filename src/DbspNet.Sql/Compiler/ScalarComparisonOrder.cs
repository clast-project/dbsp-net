// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// The order in which a filter over a scalar subquery's join is best read (docs/design-scalar-comparison-join.md §10):
/// for <c>f(outer) &lt;op&gt; g(scalar)</c>, that of <c>f</c>. A scalar that moves changes the answer only of rows whose
/// <c>f</c> lies between the old and the new <c>g</c>.
/// </summary>
/// <remarks>
/// <para><b>Buckets.</b> A value's bucket is its nearest REAL, as an integer that compares alike, whatever its type. That
/// conversion keeps the order but joins close values, and two types may round one value to neighbouring
/// buckets; so a range takes one more bucket at each end, and the filter decides for every row read.</para>
/// <para><b>Errors</b> are the filter's alone. A row whose <c>f</c> raises is read at every move, and a <c>g</c> that raises
/// makes a move read every row.</para>
/// </remarks>
internal static class ScalarComparisonOrder
{
    private sealed record Comparison(BinaryOperator Operator, ResolvedExpression Outer, ResolvedExpression Scalar);

    /// <summary>The order for the conjunction of <paramref name="filters"/>, whose column <paramref name="scalarColumn"/> is the
    /// scalar and those before it the outer row's. Null if there is none: a conjunct that reads the scalar is no comparison
    /// with it, or two compare it with different values; or one that does not read it may raise, which a row that is not
    /// read would hide.</summary>
    /// <param name="withinKey">The scalar is correlated: <see cref="ScalarOrder.WithinKey"/>.</param>
    public static ScalarOrder? Of(IEnumerable<ResolvedExpression> filters, int scalarColumn, bool withinKey = false)
    {
        var comparisons = new List<Comparison>();
        foreach (var conjunct in filters.SelectMany(Conjuncts))
        {
            if (!ExpressionRewriter.CollectColumnIndices(conjunct).Contains(scalarColumn))
            {
                if (!ScalarPredicatePushdown.CannotRaise(conjunct))
                {
                    return null;
                }

                continue;
            }

            if (ComparisonOf(conjunct, scalarColumn) is not { } comparison
                || (comparisons.Count > 0 && !comparisons[0].Outer.Equals(comparison.Outer)))
            {
                return null;
            }

            comparisons.Add(comparison);
        }

        if (comparisons.Count == 0)
        {
            return null;
        }

        var outer = ExpressionCompiler.CompileScalar(comparisons[0].Outer);
        var outerType = comparisons[0].Outer.Type;
        var thresholds = comparisons
            .Select(c => (c.Operator, Value: ExpressionCompiler.CompileScalar(c.Scalar), c.Scalar.Type)).ToArray();
        return new ScalarOrder(BucketOf, Moved) { WithinKey = withinKey };

        int BucketOf(IReadOnlyList<object?> row)
        {
            try
            {
                return outer(row) is { } value ? Bucket(value, outerType) : ScalarOrder.Null;
            }
            catch (Exception e) when (DeferredResidualErrors<DbspNet.Core.Algebra.Z64>.IsDataError(e))
            {
                return ScalarOrder.Unordered;
            }
        }

        IReadOnlyList<(int First, int Last)>? Moved(object? was, object? now)
        {
            var ranges = new List<(int First, int Last)>();
            var row = new object?[scalarColumn + 1];
            try
            {
                foreach (var (op, value, type) in thresholds)
                {
                    row[scalarColumn] = was;
                    var before = value(row);
                    row[scalarColumn] = now;
                    var after = value(row);
                    if (!Equals(before, after))
                    {
                        AddMoved(ranges, op, before is null ? null : Bucket(before, type), after is null ? null : Bucket(after, type));
                    }
                }
            }
            catch (Exception e) when (DeferredResidualErrors<DbspNet.Core.Algebra.Z64>.IsDataError(e))
            {
                return null;
            }

            return Disjoint(ranges);
        }
    }

    private static IEnumerable<ResolvedExpression> Conjuncts(ResolvedExpression e) =>
        e is ResolvedBinary { Operator: BinaryOperator.And } and ? Conjuncts(and.Left).Concat(Conjuncts(and.Right)) : [e];

    private static Comparison? ComparisonOf(ResolvedExpression e, int scalarColumn)
    {
        if (e is not ResolvedBinary b || Mirrored(b.Operator) is not { } mirrored || !HasBuckets(b.Left.Type) || !HasBuckets(b.Right.Type))
        {
            return null;
        }

        var (left, right) = (ExpressionRewriter.CollectColumnIndices(b.Left), ExpressionRewriter.CollectColumnIndices(b.Right));
        bool IsScalar(HashSet<int> reads) => reads.Count == 1 && reads.Contains(scalarColumn);
        return IsScalar(right) && !left.Contains(scalarColumn) ? new Comparison(b.Operator, b.Left, b.Right)
            : IsScalar(left) && !right.Contains(scalarColumn) ? new Comparison(mirrored, b.Right, b.Left)
            : null;
    }

    // The operator with its sides exchanged; null for one that is no range of the other side's values.
    private static BinaryOperator? Mirrored(BinaryOperator op) => op switch
    {
        BinaryOperator.Equal => BinaryOperator.Equal,
        BinaryOperator.Less => BinaryOperator.Greater,
        BinaryOperator.LessEqual => BinaryOperator.GreaterEqual,
        BinaryOperator.Greater => BinaryOperator.Less,
        BinaryOperator.GreaterEqual => BinaryOperator.LessEqual,
        _ => null,
    };

    private static bool HasBuckets(SqlType type) =>
        type is SqlIntegerType or SqlBigintType or SqlRealType or SqlDoubleType or SqlDecimalType or SqlDateType or SqlTimeType or SqlTimestampType;

    /// <summary>The bucket of a value of <paramref name="type"/>.</summary>
    internal static int Bucket(object value, SqlType type) => Bucket(value switch
    {
        int v => v,
        long v => v,
        float v => v,
        double v => (float)v,
        Decimal128 v => (float)((double)v.Mantissa / Math.Pow(10, ((SqlDecimalType)type).Scale)),
        Date32 v => v.Days,
        Time64 v => v.Microseconds,
        Timestamp v => v.Microseconds,
        _ => throw new InvalidOperationException($"internal: no bucket for a {value.GetType().Name}"),
    });

    private static int Bucket(float value)
    {
        // NaN is above every other value and equal to itself (SqlValueOrder), whatever its bits. -0 equals 0.
        if (float.IsNaN(value))
        {
            return ScalarOrder.LastValue - 1;
        }

        var bits = BitConverter.SingleToInt32Bits(value);
        return bits >= 0 ? bits : int.MinValue - bits;
    }

    // The buckets of the rows whose comparison changes as the threshold goes from one bucket to the other (null: NULL).
    private static void AddMoved(List<(int First, int Last)> ranges, BinaryOperator op, int? before, int? after)
    {
        if (op == BinaryOperator.Equal)
        {
            foreach (var threshold in new[] { before, after })
            {
                if (threshold is { } at)
                {
                    ranges.Add((at - 1, at + 1));
                }
            }

            return;
        }

        // No row passes a NULL threshold: all that pass the other one change.
        var (a, b) = (before ?? after!.Value, after ?? before!.Value);
        var above = op is BinaryOperator.Greater or BinaryOperator.GreaterEqual;
        var oneIsNull = before is null || after is null;
        ranges.Add((
            oneIsNull && !above ? ScalarOrder.FirstValue : Math.Min(a, b) - 1,
            oneIsNull && above ? ScalarOrder.LastValue : Math.Max(a, b) + 1));
    }

    // A row must be read once.
    private static List<(int First, int Last)> Disjoint(List<(int First, int Last)> ranges)
    {
        ranges.Sort();
        var disjoint = new List<(int First, int Last)>();
        foreach (var range in ranges)
        {
            if (disjoint.Count > 0 && range.First <= disjoint[^1].Last)
            {
                disjoint[^1] = (disjoint[^1].First, Math.Max(disjoint[^1].Last, range.Last));
            }
            else
            {
                disjoint.Add(range);
            }
        }

        return disjoint;
    }
}
