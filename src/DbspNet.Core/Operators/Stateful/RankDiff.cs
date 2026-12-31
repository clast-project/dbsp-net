// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Operators.Stateful;

// Rank assignment over one version of a partition, a row at a time in order. ROW_NUMBER gives a
// weight-w row the w positions after the one returned; RANK / DENSE_RANK give every row of a tie
// group (equal ORDER BY keys, contiguous in the total order) one shared rank. A group starts
// where a row's ORDER BY keys differ from the previous row's (the caller decides, so the old and
// new versions can share one comparison when their previous rows are the same).
// #55: the count of rows before is held at MAX once it reaches it (ExactWeights.Advance), and a
// rank is formed with checked arithmetic, so a RANK or ROW_NUMBER past BIGINT overflows, in any
// order, and a count that passes MAX after the last group's rank raises nothing.
internal struct Ranker<TRow>
    where TRow : notnull
{
    private long _rowsBefore;
    private long _dense;
    private long _groupRank;

    public TRow? Previous;

    public long Next(RankFunction function, TRow row, long weight, bool startsGroup)
    {
        Previous = row;
        if (function == RankFunction.RowNumber)
        {
            var start = _rowsBefore;
            _rowsBefore = ExactWeights.Advance(_rowsBefore, weight);
            return start;
        }

        if (startsGroup)
        {
            _dense++;
            _groupRank = function == RankFunction.DenseRank ? _dense : checked(_rowsBefore + 1);
        }

        _rowsBefore = ExactWeights.Advance(_rowsBefore, weight);
        return _groupRank;
    }
}

/// <summary>The change in a ranked partition's output, shared by the operators that emit the rank as a
/// column: <see cref="PartitionedRankOp{TInRow,TOutRow,TKey}"/> over whole partitions, and
/// <see cref="PartitionedTopKCompactOp{TRow,TKey}"/> over the rows its cut keeps.</summary>
internal static class RankDiff
{
    /// <summary>
    /// Emit the change in one partition's widened output: its rows before the tick
    /// (<paramref name="before"/>) against its rows now (<paramref name="after"/>), both in order,
    /// walked together. Rows unchanged by the tick are the same objects in both, so most steps need no
    /// comparison. A row whose rank and weight are unchanged emits nothing and is never widened.
    /// </summary>
    internal static void Emit<TInRow, TOutRow>(
        ZSetBuilder<TOutRow, Z64> builder,
        ReadOnlySpan<(TInRow Row, long Weight)> before,
        ReadOnlySpan<(TInRow Row, long Weight)> after,
        RankFunction function,
        IComparer<TInRow> order,
        IComparer<TInRow> sortKeyOnly,
        Func<TInRow, long, TOutRow> widen,
        long offsetOld = 0,
        long offsetNew = 0)
        where TInRow : notnull
        where TOutRow : notnull
    {
        var old = default(Ranker<TInRow>);
        var now = default(Ranker<TInRow>);
        var ranks = function != RankFunction.RowNumber;
        int i = 0, j = 0;
        while (i < before.Length || j < after.Length)
        {
            int c;
            if (i >= before.Length)
            {
                c = 1;
            }
            else if (j >= after.Length)
            {
                c = -1;
            }
            else
            {
                c = ReferenceEquals(before[i].Row, after[j].Row) ? 0 : order.Compare(before[i].Row, after[j].Row);
            }

            TInRow row;
            long was = 0, isNow = 0;
            if (c <= 0)
            {
                (row, was) = before[i++];
                if (c == 0)
                {
                    isNow = after[j++].Weight;
                }
            }
            else
            {
                (row, isNow) = after[j++];
            }

            // Tie-group boundaries, one comparison per version unless both versions' previous rows
            // are the same row.
            bool oldStarts = false, newStarts = false;
            if (ranks)
            {
                if (was > 0)
                {
                    oldStarts = old.Previous is null || sortKeyOnly.Compare(old.Previous, row) != 0;
                }

                if (isNow > 0)
                {
                    newStarts = was > 0 && ReferenceEquals(old.Previous, now.Previous) && old.Previous is not null
                        ? oldStarts
                        : now.Previous is null || sortKeyOnly.Compare(now.Previous, row) != 0;
                }
            }

            // (Previous is read above before Next moves it on.)
            var oldRank = was > 0 ? checked(old.Next(function, row, was, oldStarts) + offsetOld) : 0;
            var newRank = isNow > 0 ? checked(now.Next(function, row, isNow, newStarts) + offsetNew) : 0;
            if (was == isNow && oldRank == newRank)
            {
                continue;
            }

            if (!ranks)
            {
                // Positions (oldRank, oldRank + was] become (newRank, newRank + isNow]; the overlap stays.
                // Each loop counts copies below the count, not positions, so a range ending at MAX
                // stops there instead of wrapping (#65 review); a range past MAX raises here.
                var oldEnd = checked(oldRank + was);
                var newEnd = checked(newRank + isNow);
                for (long copy = 0; copy < was; copy++)
                {
                    var p = oldRank + copy + 1;
                    if (p <= newRank || p > newEnd)
                    {
                        builder.Add(widen(row, p), new Z64(-1));
                    }
                }

                for (long copy = 0; copy < isNow; copy++)
                {
                    var p = newRank + copy + 1;
                    if (p <= oldRank || p > oldEnd)
                    {
                        builder.Add(widen(row, p), new Z64(1));
                    }
                }

                continue;
            }

            if (was > 0 && isNow > 0 && oldRank == newRank)
            {
                builder.Add(widen(row, newRank), new Z64(isNow - was));
                continue;
            }

            if (was > 0)
            {
                builder.Add(widen(row, oldRank), new Z64(-was));
            }

            if (isNow > 0)
            {
                builder.Add(widen(row, newRank), new Z64(isNow));
            }
        }
    }
}
