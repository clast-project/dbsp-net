// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using System.Collections.Generic;
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Aggregators;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Per-aggregate SQL semantics over a per-group multiset of input rows.
/// NULL-valued argument rows are skipped (SQL semantics); weight handling
/// follows the Core aggregator conventions — SUM/COUNT/AVG use all weights,
/// MIN/MAX use only positive-weight rows.
/// </summary>
/// <remarks>
/// Subclasses override <see cref="Update"/> for incremental aggregates (SUM,
/// COUNT, AVG): instead of rescanning the post-delta multiset, they fold the
/// per-group delta into opaque per-key state. Non-invertible aggregates
/// (MIN, MAX) inherit the default <see cref="Update"/>, which rescans
/// <c>afterMultiset</c>; they remain correct but not incrementalized.
/// </remarks>
internal abstract class SqlAggregator
{
    public abstract object? Compute(IMultiset<StructuralRow, Z64> rows);

    /// <summary>The aggregate of an empty multiset: NULL, except for the counts (0), which are
    /// never NULL. A window aggregate takes it when its frame's weights sum to zero.</summary>
    public virtual object? EmptyValue => null;

    /// <summary>The <see cref="EmptyValue"/> of the aggregates of a kind. It depends on nothing else, so it can be asked
    /// for while an argument still reads an outer query's columns and cannot be compiled.</summary>
    internal static object? EmptyValueOf(AggregateKind kind) =>
        kind is AggregateKind.CountStar or AggregateKind.Count or AggregateKind.CountDistinct or AggregateKind.ApproxCountDistinct ? 0L : null;

    /// <summary>
    /// Produce the new aggregate given the prior value, per-group delta, and
    /// post-delta multiset. The default implementation falls back to
    /// <see cref="Compute"/> — subclasses that can incrementalize override it.
    /// </summary>
    public virtual object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after) => Compute(after);

    /// <summary>
    /// True when this aggregator's per-group state must survive a snapshot verbatim
    /// because re-deriving it by folding the restored group is lossy. Only the
    /// floating-point accumulators need this — see
    /// <see cref="IAggregator{TValue,TOut}.CanPersistState"/> for why.
    /// </summary>
    public virtual bool CanPersistState => false;

    /// <summary>Serialise one group's <paramref name="state"/>.</summary>
    public virtual void WriteState(IBufferWriter<byte> writer, object? state)
        => throw new NotSupportedException($"{GetType().Name} does not persist state.");

    /// <summary>Restore state from a blob written by <see cref="WriteState"/>.</summary>
    public virtual void MergePersistedState(ref object? state, ReadOnlySpan<byte> blob)
        => throw new NotSupportedException($"{GetType().Name} does not persist state.");

    /// <summary>Whether this aggregate combines exactly from partial results (§3.15): COUNT, MIN
    /// and MAX. The slot accumulator is a mutable holder, so folding a row allocates nothing.</summary>
    public virtual bool IsExactPartial => false;

    /// <summary>A new slot accumulator, of the empty multiset.</summary>
    public virtual PartialSlot PartialNew() => throw new NotSupportedException(GetType().Name);

    /// <summary>Fold <paramref name="row"/> at <paramref name="weight"/> into <paramref name="acc"/>.</summary>
    public virtual void PartialAdd(PartialSlot acc, StructuralRow row, long weight) => throw new NotSupportedException(GetType().Name);

    /// <summary>Fold <paramref name="later"/> into <paramref name="earlier"/>, ties going to the
    /// earlier in fold order (as the fold and <see cref="Compute"/> keep the first best value).</summary>
    public virtual void PartialCombine(PartialSlot earlier, PartialSlot later) => throw new NotSupportedException(GetType().Name);

    /// <summary>The slot's value, equal to <see cref="Compute"/> over the same rows.</summary>
    public virtual object? PartialResult(PartialSlot acc) => throw new NotSupportedException(GetType().Name);

    /// <summary>Writes a <c>double</c> then a <c>long</c> — the shape every persisted
    /// accumulator here starts with.</summary>
    private protected static void WriteDoubleLong(IBufferWriter<byte> writer, double d, long n)
    {
        var span = writer.GetSpan(16);
        BitConverter.TryWriteBytes(span[..8], d);
        BitConverter.TryWriteBytes(span.Slice(8, 8), n);
        writer.Advance(16);
    }
}

/// <summary>One aggregate's partial accumulator (§3.15): a count, or the best value so far.</summary>
internal sealed class PartialSlot
{
    public Int128 Count; // #49: exact across the frame's rows and combines, narrowed by PartialResult
    public object? Best;

    public PartialSlot Clone() => new() { Count = Count, Best = Best };
}

internal sealed class SqlCountStarAggregator : SqlAggregator
{
    public override object? EmptyValue => 0L;

    private sealed class CountState
    {
        public long Count;
    }

    public override bool IsExactPartial => true;

    public override PartialSlot PartialNew() => new();

    public override void PartialAdd(PartialSlot acc, StructuralRow row, long weight) => acc.Count += weight;

    public override void PartialCombine(PartialSlot earlier, PartialSlot later) => earlier.Count += later.Count;

    public override object? PartialResult(PartialSlot acc) => checked((long)acc.Count);

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        var total = 0L;
        Int128 totalExact = 0; // #49: summed exactly, narrowed once
        foreach (var (_, w) in rows)
        {
            totalExact += w.Value;
        }

        total = checked((long)(total + totalExact));

        return total;
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var s = state as CountState ?? new CountState();
        Int128 countExact = 0; // #49: summed exactly, narrowed once
        foreach (var (_, w) in delta)
        {
            countExact += w.Value;
        }

        s.Count = checked((long)(s.Count + countExact));

        state = s;
        return s.Count;
    }
}

internal sealed class SqlCountAggregator : SqlAggregator
{
    public override object? EmptyValue => 0L;

    private readonly Func<StructuralRow, object?> _argExtract;

    public SqlCountAggregator(Func<StructuralRow, object?> argExtract)
    {
        _argExtract = argExtract;
    }

    public override bool IsExactPartial => true;

    public override PartialSlot PartialNew() => new();

    public override void PartialAdd(PartialSlot acc, StructuralRow row, long weight)
    {
        if (_argExtract(row) is not null)
        {
            acc.Count += weight;
        }
    }

    public override void PartialCombine(PartialSlot earlier, PartialSlot later) => earlier.Count += later.Count;

    public override object? PartialResult(PartialSlot acc) => checked((long)acc.Count);

    private sealed class CountState
    {
        public long Count;
    }

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        var total = 0L;
        Int128 totalExact = 0; // #49: summed exactly, narrowed once
        foreach (var (row, w) in rows)
        {
            if (_argExtract(row) is null)
            {
                continue;
            }

            totalExact += w.Value;
        }

        total = checked((long)(total + totalExact));

        return total;
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var s = state as CountState ?? new CountState();
        Int128 countExact = 0; // #49: summed exactly, narrowed once
        foreach (var (row, w) in delta)
        {
            if (_argExtract(row) is null)
            {
                continue;
            }

            countExact += w.Value;
        }

        s.Count = checked((long)(s.Count + countExact));

        state = s;
        return s.Count;
    }
}

/// <summary>
/// The BIGINT <c>SUM</c> accumulator, as Feldera's (an i128 accumulator, then a checked cast to
/// the result type): rows accumulate exactly in <see cref="Int128"/>, and only the result is
/// checked against BIGINT. So a SUM overflows iff its true value does, whatever the order its
/// rows arrive in, tick by tick or worker by worker (a <c>checked</c> long running total threw
/// on <c>{MAX, MAX, -MAX}</c> in one order and not another). Shared by every BIGINT SUM.
/// </summary>
internal static class BigintSum
{
    /// <summary><paramref name="acc"/> + <paramref name="v"/> × <paramref name="w"/>. The
    /// product fits an <see cref="Int128"/> (|v × w| &lt; 2^126); the sum is checked.</summary>
    public static Int128 Add(Int128 acc, long v, long w) => checked(acc + ((Int128)v * w));

    /// <summary>The SUM's BIGINT value; an <see cref="OverflowException"/> if it doesn't fit.</summary>
    public static long Result(Int128 acc) =>
        acc >= long.MinValue && acc <= long.MaxValue ? (long)acc : throw new OverflowException();
}

internal sealed class SqlSumAggregator : SqlAggregator
{
    private readonly Func<StructuralRow, object?> _argExtract;
    private readonly SqlType _resultType;
    private readonly bool _summedWeight;

    /// <param name="summedWeightPresence">DBSPNET_SIGNED_INPUTS (#25): the sum is NULL iff the
    /// summed weight of the non-NULL rows is zero (Feldera's linear SUM, and our linear SUM and
    /// AVG), not iff no non-NULL row has non-zero weight. Both agree when no row weight is
    /// negative; only the summed form is independent of the columns below the aggregate.</param>
    public SqlSumAggregator(Func<StructuralRow, object?> argExtract, SqlType resultType, bool summedWeightPresence = false)
    {
        _argExtract = argExtract;
        _resultType = resultType;
        _summedWeight = summedWeightPresence;
    }

    // State tracks the running sum plus the count of *distinct* non-null-valued
    // rows currently present in the group's multiset (with non-zero weight).
    // That distinct-row count — not the net weight — is what matches Compute's
    // "any non-null row observed" null-vs-value decision, since Z-set weights
    // can cancel across rows (e.g. {(5,+1), (3,-1)} has net non-null weight 0
    // yet SUM is 5·1 + 3·(-1) = 2, not NULL). Under summed-weight presence
    // (DBSPNET_SIGNED_INPUTS) the same field holds the non-NULL rows' summed weight
    // instead, and that example is NULL.
    private sealed class SumStateLong
    {
        public Int128 Sum; // BigintSum: exact, checked only at the result
        public long DistinctNonNullRows;
    }

    private sealed class SumStateDouble
    {
        public double Sum;
        public long DistinctNonNullRows;
    }

    private sealed class SumStateDecimal128
    {
        // Mantissa accumulator at the column's scale (scale-implicit, same
        // for every input row from a single column). Widened to Int256 so
        // intermediate per-row mantissa × weight products can't silently
        // wrap when row weights or values approach Int128 capacity. Narrowed
        // back to Int128 at output via DecimalRuntime.NarrowToDecimal128,
        // which throws OverflowException if the final running total
        // legitimately exceeds the result type's range.
        public Int256 Sum;
        public long DistinctNonNullRows;
    }

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        switch (_resultType)
        {
            case SqlBigintType:
                {
                    Int128 sum = 0;
                    var any = false;
                    long n = 0;
                    Int128 nExact = 0; // #49: summed exactly, narrowed once
                    foreach (var (row, w) in rows)
                    {
                        var v = _argExtract(row);
                        if (v is null)
                        {
                            continue;
                        }

                        sum = BigintSum.Add(sum, Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture), w.Value);
                        any = true;
                        nExact += w.Value;
                    }

                    n = checked((long)(n + nExact));

                    return SumPresence.Present(_summedWeight, any, n) ? BigintSum.Result(sum) : null;
                }

            case SqlDoubleType:
                {
                    double sum = 0;
                    var any = false;
                    long n = 0;
                    Int128 nExact = 0; // #49: summed exactly, narrowed once
                    foreach (var (row, w) in rows)
                    {
                        var v = _argExtract(row);
                        if (v is null)
                        {
                            continue;
                        }

                        sum += Convert.ToDouble(v, System.Globalization.CultureInfo.InvariantCulture) * w.Value;
                        any = true;
                        nExact += w.Value;
                    }

                    n = checked((long)(n + nExact));

                    return SumPresence.Present(_summedWeight, any, n) ? sum : null;
                }

            case SqlDecimalType:
                {
                    Int256 sum = Int256.Zero;
                    var any = false;
                    long n = 0;
                    Int128 nExact = 0; // #49: summed exactly, narrowed once
                    foreach (var (row, w) in rows)
                    {
                        var v = _argExtract(row);
                        if (v is null)
                        {
                            continue;
                        }

                        // Int256 multiply: Int128 mantissa widens implicitly,
                        // long weight widens implicitly. No silent wrap.
                        sum += (Int256)((Decimal128)v).Mantissa * w.Value;
                        any = true;
                        nExact += w.Value;
                    }

                    n = checked((long)(n + nExact));

                    return SumPresence.Present(_summedWeight, any, n) ? (object)NarrowSum(sum) : null;
                }

            default:
                throw new InvalidOperationException($"SUM not supported on result type {_resultType.Display}");
        }
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        switch (_resultType)
        {
            case SqlBigintType:
                {
                    var s = state as SumStateLong ?? new SumStateLong();
                    Int128 summed = 0; // #49: the summed presence, exact over the delta
                    foreach (var (row, w) in delta)
                    {
                        var v = _argExtract(row);
                        if (v is null)
                        {
                            continue;
                        }

                        s.Sum = BigintSum.Add(s.Sum, Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture), w.Value);
                        SumPresence.Track(_summedWeight, ref s.DistinctNonNullRows, ref summed, row, w.Value, after);
                    }

                    SumPresence.Settle(ref s.DistinctNonNullRows, summed);

                    state = s;
                    return SumPresence.Present(_summedWeight, s.DistinctNonNullRows) ? (object)BigintSum.Result(s.Sum) : null;
                }

            case SqlDoubleType:
                {
                    var s = state as SumStateDouble ?? new SumStateDouble();
                    Int128 summed = 0; // #49: the summed presence, exact over the delta
                    foreach (var (row, w) in delta)
                    {
                        var v = _argExtract(row);
                        if (v is null)
                        {
                            continue;
                        }

                        s.Sum += Convert.ToDouble(v, System.Globalization.CultureInfo.InvariantCulture) * w.Value;
                        SumPresence.Track(_summedWeight, ref s.DistinctNonNullRows, ref summed, row, w.Value, after);
                    }

                    SumPresence.Settle(ref s.DistinctNonNullRows, summed);

                    state = s;
                    return SumPresence.Present(_summedWeight, s.DistinctNonNullRows) ? (object)s.Sum : null;
                }

            case SqlDecimalType:
                {
                    var s = state as SumStateDecimal128 ?? new SumStateDecimal128();
                    Int128 summed = 0; // #49: the summed presence, exact over the delta
                    foreach (var (row, w) in delta)
                    {
                        var v = _argExtract(row);
                        if (v is null)
                        {
                            continue;
                        }

                        s.Sum += (Int256)((Decimal128)v).Mantissa * w.Value;
                        SumPresence.Track(_summedWeight, ref s.DistinctNonNullRows, ref summed, row, w.Value, after);
                    }

                    SumPresence.Settle(ref s.DistinctNonNullRows, summed);

                    state = s;
                    return SumPresence.Present(_summedWeight, s.DistinctNonNullRows)
                        ? (object)NarrowSum(s.Sum)
                        : null;
                }

            default:
                throw new InvalidOperationException($"SUM not supported on result type {_resultType.Display}");
        }
    }

    private Decimal128 NarrowSum(Int256 sum)
    {
        var t = (SqlDecimalType)_resultType;
        return DecimalRuntime.NarrowSumToDecimal(sum, t.Precision, t.Scale);
    }

    // Only the DOUBLE accumulator is order-sensitive. The BIGINT and DECIMAL forms
    // accumulate in exact integer arithmetic (Int128 / Int256), so folding the restored
    // group reproduces them bit-for-bit and there is nothing to persist.
    public override bool CanPersistState => _resultType is SqlDoubleType;

    public override void WriteState(IBufferWriter<byte> writer, object? state)
    {
        var s = state as SumStateDouble ?? new SumStateDouble();
        WriteDoubleLong(writer, s.Sum, s.DistinctNonNullRows);
    }

    public override void MergePersistedState(ref object? state, ReadOnlySpan<byte> blob)
    {
        state = new SumStateDouble
        {
            Sum = BitConverter.ToDouble(blob[..8]),
            DistinctNonNullRows = BitConverter.ToInt64(blob.Slice(8, 8)),
        };
    }
}

internal sealed class SqlMinMaxAggregator : SqlAggregator
{
    private readonly Func<StructuralRow, object?> _argExtract;
    private readonly bool _wantMin;

    public SqlMinMaxAggregator(Func<StructuralRow, object?> argExtract, bool wantMin)
    {
        _argExtract = argExtract;
        _wantMin = wantMin;
    }

    public override bool IsExactPartial => true;

    // The best value so far (null for none): Compute's rule, rows of non-positive weight and NULL
    // values ignored, a later value replacing only a strictly better one.
    public override PartialSlot PartialNew() => new();

    public override void PartialAdd(PartialSlot acc, StructuralRow row, long weight)
    {
        if (weight > 0 && _argExtract(row) is { } v)
        {
            Offer(acc, v);
        }
    }

    public override void PartialCombine(PartialSlot earlier, PartialSlot later)
    {
        if (later.Best is { } v)
        {
            Offer(earlier, v);
        }
    }

    public override object? PartialResult(PartialSlot acc) => acc.Best;

    // A later value replaces the best only when strictly better.
    private void Offer(PartialSlot acc, object v)
    {
        if (acc.Best is null)
        {
            acc.Best = v;
            return;
        }

        var cmp = SqlValueOrder.Compare(v, acc.Best);
        if (_wantMin ? cmp < 0 : cmp > 0)
        {
            acc.Best = v;
        }
    }

    /// <summary>
    /// Per-group incremental state. <see cref="Counts"/> maps each distinct
    /// non-null value <i>v</i> to the number of rows currently in the
    /// post-delta multiset whose extracted value equals <i>v</i> AND whose
    /// net weight is strictly positive. <see cref="Active"/> mirrors the
    /// keys of <see cref="Counts"/> with positive counts, sorted by the
    /// runtime <see cref="IComparable"/> ordering, so that <c>Min</c> /
    /// <c>Max</c> are O(log n) on the distinct-value count.
    /// </summary>
    private sealed class State
    {
        public Dictionary<object, long> Counts = new();
        public SortedSet<object> Active = new(ComparableComparer.Instance);
    }

    private sealed class ComparableComparer : IComparer<object>
    {
        public static readonly ComparableComparer Instance = new();

        public int Compare(object? x, object? y) => SqlValueOrder.Compare(x!, y!);
    }

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        object? best = null;
        foreach (var (row, w) in rows)
        {
            if (!Z64.IsPositive(w))
            {
                continue;
            }

            var v = _argExtract(row);
            if (v is null)
            {
                continue;
            }

            if (best is null)
            {
                best = v;
                continue;
            }

            var cmp = SqlValueOrder.Compare(v, best);
            if (_wantMin ? cmp < 0 : cmp > 0)
            {
                best = v;
            }
        }

        return best;
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var s = state as State ?? new State();
        foreach (var (row, w) in delta)
        {
            var v = _argExtract(row);
            if (v is null)
            {
                continue;
            }

            // Detect transitions of *this row's* net weight across the
            // positive/non-positive boundary. The set of values eligible
            // for MIN/MAX is "values appearing in any positive-weight row",
            // so per-value membership flips only on these transitions.
            var afterW = after.WeightOf(row).Value;
            var beforeW = afterW - w.Value;
            var wasPositive = beforeW > 0;
            var isPositive = afterW > 0;
            if (wasPositive == isPositive)
            {
                continue;
            }

            if (isPositive)
            {
                var c = s.Counts.GetValueOrDefault(v, 0L) + 1;
                s.Counts[v] = c;
                if (c == 1)
                {
                    s.Active.Add(v);
                }
            }
            else
            {
                var c = s.Counts[v] - 1;
                if (c == 0)
                {
                    s.Counts.Remove(v);
                    s.Active.Remove(v);
                }
                else
                {
                    s.Counts[v] = c;
                }
            }
        }

        state = s;
        if (s.Active.Count == 0)
        {
            return null;
        }

        return _wantMin ? s.Active.Min : s.Active.Max;
    }
}

internal sealed class SqlAvgAggregator : SqlAggregator
{
    private readonly Func<StructuralRow, object?> _argExtract;
    private readonly SqlType _resultType;

    private readonly bool _exactInteger;

    /// <param name="argumentType">The argument's type. An integer argument is summed exactly
    /// (Int128) even when the mean is DOUBLE, so it doesn't depend on the order the rows arrive in:
    /// a double running total loses a small row beside a huge one, and retracting the huge one
    /// later leaves 0 where the group's mean is the small row (docs/design-data-errors.md).</param>
    public SqlAvgAggregator(Func<StructuralRow, object?> argExtract, SqlType resultType, SqlType? argumentType = null)
    {
        _argExtract = argExtract;
        _resultType = resultType;
        _exactInteger = resultType is SqlIntegerType or SqlBigintType
            || argumentType is SqlIntegerType or SqlBigintType;
    }

    private sealed class AvgStateDouble
    {
        public double Sum;
        public long NonNullCount;
    }

    private sealed class AvgStateInteger
    {
        // Int128 so Σ(value × weight) over BIGINT cannot wrap: the mean narrows back.
        public Int128 Sum;
        public long NonNullCount;
    }

    private sealed class AvgStateDecimal128
    {
        // Int256 accumulator for the same reason as SumStateDecimal128.
        // Division by count typically narrows the result back into Int128
        // range, but per-row × weight can transiently exceed it.
        public Int256 Sum;
        public long NonNullCount;
    }

    private bool IsInteger => _exactInteger;

    /// <summary>The integer AVG (SqlDialect.Feldera): Σ / n truncated toward zero, in the
    /// argument's type; or, typed DOUBLE (the default dialect), Σ / n in double. NULL when the
    /// non-NULL rows' weights sum to zero, as for the other forms.</summary>
    private object? FinishInteger(Int128 sum, long count)
    {
        if (count == 0)
        {
            return null;
        }

        if (_resultType is SqlDoubleType)
        {
            return (double)sum / count;
        }

        var mean = sum / count;
        return _resultType is SqlIntegerType ? (object)checked((int)mean) : checked((long)mean);
    }

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        if (IsInteger)
        {
            Int128 sum = 0;
            long count = 0;
            Int128 countExact = 0; // #49: summed exactly, narrowed once
            foreach (var (row, w) in rows)
            {
                var v = _argExtract(row);
                if (v is null)
                {
                    continue;
                }

                sum = BigintSum.Add(sum, Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture), w.Value);
                countExact += w.Value;
            }

            count = checked((long)(count + countExact));

            return FinishInteger(sum, count);
        }

        if (_resultType is SqlDecimalType)
        {
            Int256 sum = Int256.Zero;
            long count = 0;
            Int128 countExact = 0; // #49: summed exactly, narrowed once
            foreach (var (row, w) in rows)
            {
                var v = _argExtract(row);
                if (v is null)
                {
                    continue;
                }

                sum += (Int256)((Decimal128)v).Mantissa * w.Value;
                countExact += w.Value;
            }

            count = checked((long)(count + countExact));

            // Result scale matches input column scale; integer-divide the
            // accumulator by count (truncating) before narrowing back to
            // Decimal128. Postgres-style precision extension is deferred.
            return count == 0
                ? null
                : (object)DecimalRuntime.NarrowToDecimal128(sum / (Int256)count);
        }
        else
        {
            double sum = 0;
            long count = 0;
            Int128 countExact = 0; // #49: summed exactly, narrowed once
            foreach (var (row, w) in rows)
            {
                var v = _argExtract(row);
                if (v is null)
                {
                    continue;
                }

                sum += Convert.ToDouble(v, System.Globalization.CultureInfo.InvariantCulture) * w.Value;
                countExact += w.Value;
            }

            count = checked((long)(count + countExact));

            return count == 0 ? null : sum / count;
        }
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        if (IsInteger)
        {
            var s = state as AvgStateInteger ?? new AvgStateInteger();
            Int128 nonNullCountExact = 0; // #49: summed exactly, narrowed once
            foreach (var (row, w) in delta)
            {
                var v = _argExtract(row);
                if (v is null)
                {
                    continue;
                }

                s.Sum = BigintSum.Add(s.Sum, Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture), w.Value);
                nonNullCountExact += w.Value;
            }

            s.NonNullCount = checked((long)(s.NonNullCount + nonNullCountExact));

            state = s;
            return FinishInteger(s.Sum, s.NonNullCount);
        }

        if (_resultType is SqlDecimalType)
        {
            var s = state as AvgStateDecimal128 ?? new AvgStateDecimal128();
            Int128 nonNullCountExact = 0; // #49: summed exactly, narrowed once
            foreach (var (row, w) in delta)
            {
                var v = _argExtract(row);
                if (v is null)
                {
                    continue;
                }

                s.Sum += (Int256)((Decimal128)v).Mantissa * w.Value;
                nonNullCountExact += w.Value;
            }

            s.NonNullCount = checked((long)(s.NonNullCount + nonNullCountExact));

            state = s;
            return s.NonNullCount == 0
                ? null
                : (object)DecimalRuntime.NarrowToDecimal128(s.Sum / (Int256)s.NonNullCount);
        }
        else
        {
            var s = state as AvgStateDouble ?? new AvgStateDouble();
            Int128 nonNullCountExact = 0; // #49: summed exactly, narrowed once
            foreach (var (row, w) in delta)
            {
                var v = _argExtract(row);
                if (v is null)
                {
                    continue;
                }

                s.Sum += Convert.ToDouble(v, System.Globalization.CultureInfo.InvariantCulture) * w.Value;
                nonNullCountExact += w.Value;
            }

            s.NonNullCount = checked((long)(s.NonNullCount + nonNullCountExact));

            state = s;
            return s.NonNullCount == 0 ? null : (object)(s.Sum / s.NonNullCount);
        }
    }

    // As with SUM: the DECIMAL and integer forms accumulate exactly, so only the
    // DOUBLE accumulator can drift when re-derived by folding.
    public override bool CanPersistState => _resultType is SqlDoubleType && !_exactInteger;

    public override void WriteState(IBufferWriter<byte> writer, object? state)
    {
        var s = state as AvgStateDouble ?? new AvgStateDouble();
        WriteDoubleLong(writer, s.Sum, s.NonNullCount);
    }

    public override void MergePersistedState(ref object? state, ReadOnlySpan<byte> blob)
    {
        state = new AvgStateDouble
        {
            Sum = BitConverter.ToDouble(blob[..8]),
            NonNullCount = BitConverter.ToInt64(blob.Slice(8, 8)),
        };
    }
}

/// <summary>
/// <c>VAR_SAMP</c> / <c>VAR_POP</c> / <c>STDDEV_SAMP</c> / <c>STDDEV_POP</c>.
///
/// <para>Maintains the three moments <c>n = Σweight</c>, <c>Σ(value·weight)</c>,
/// <c>Σ(value²·weight)</c> over non-NULL rows, and forms
/// <c>variance = (Σx² − (Σx)²/n) / d</c> where the denominator <c>d</c> is
/// <c>n</c> (population) or <c>n−1</c> (sample). This sum-of-moments form is the
/// only one that inverts cleanly under arbitrary signed retractions — Welford's
/// online update cannot remove an arbitrary element — which is why it is used
/// despite being more prone to floating-point cancellation than a two-pass
/// method. The subtraction can yield a tiny negative from rounding when the true
/// variance is ~0, so it is clamped to zero before the square root.</para>
///
/// <para>Result is DOUBLE and always nullable: an empty / all-NULL group is NULL
/// (<c>n == 0</c>), and the sample forms are additionally NULL for a single row
/// (<c>n &lt; 2</c>, since <c>n−1 == 0</c>). The population forms are 0 for a
/// single row.</para>
/// </summary>
internal sealed class SqlStddevAggregator : SqlAggregator
{
    private readonly Func<StructuralRow, object?> _argExtract;
    private readonly bool _sample;
    private readonly bool _sqrt;

    public SqlStddevAggregator(Func<StructuralRow, object?> argExtract, bool sample, bool sqrt)
    {
        _argExtract = argExtract;
        _sample = sample;
        _sqrt = sqrt;
    }

    private sealed class MomentState
    {
        public double Sum;
        public double SumSq;
        public long NonNullCount;
    }

    private object? Finish(double sum, double sumSq, long n)
    {
        // Denominator: n (population) or n−1 (sample). NULL when it would be
        // non-positive — empty/all-NULL for either form, single row for sample.
        var denom = _sample ? n - 1 : n;
        if (n == 0 || denom <= 0)
        {
            return null;
        }

        var variance = (sumSq - (sum * sum / n)) / denom;
        if (variance < 0)
        {
            variance = 0;   // floating-point cancellation guard
        }

        return (object)(_sqrt ? Math.Sqrt(variance) : variance);
    }

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        double sum = 0, sumSq = 0;
        long n = 0;
        Int128 nExact = 0; // #49: summed exactly, narrowed once
        foreach (var (row, w) in rows)
        {
            var v = _argExtract(row);
            if (v is null)
            {
                continue;
            }

            var x = Convert.ToDouble(v, System.Globalization.CultureInfo.InvariantCulture);
            sum += x * w.Value;
            sumSq += x * x * w.Value;
            nExact += w.Value;
        }

        n = checked((long)(n + nExact));

        return Finish(sum, sumSq, n);
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var s = state as MomentState ?? new MomentState();
        Int128 nonNullCountExact = 0; // #49: summed exactly, narrowed once
        foreach (var (row, w) in delta)
        {
            var v = _argExtract(row);
            if (v is null)
            {
                continue;
            }

            var x = Convert.ToDouble(v, System.Globalization.CultureInfo.InvariantCulture);
            s.Sum += x * w.Value;
            s.SumSq += x * x * w.Value;
            nonNullCountExact += w.Value;
        }

        s.NonNullCount = checked((long)(s.NonNullCount + nonNullCountExact));

        state = s;
        return Finish(s.Sum, s.SumSq, s.NonNullCount);
    }

    // Both moments are double accumulators, so this form is always order-sensitive.
    public override bool CanPersistState => true;

    public override void WriteState(IBufferWriter<byte> writer, object? state)
    {
        var s = state as MomentState ?? new MomentState();
        var span = writer.GetSpan(24);
        BitConverter.TryWriteBytes(span[..8], s.Sum);
        BitConverter.TryWriteBytes(span.Slice(8, 8), s.SumSq);
        BitConverter.TryWriteBytes(span.Slice(16, 8), s.NonNullCount);
        writer.Advance(24);
    }

    public override void MergePersistedState(ref object? state, ReadOnlySpan<byte> blob)
    {
        state = new MomentState
        {
            Sum = BitConverter.ToDouble(blob[..8]),
            SumSq = BitConverter.ToDouble(blob.Slice(8, 8)),
            NonNullCount = BitConverter.ToInt64(blob.Slice(16, 8)),
        };
    }
}

/// <summary>
/// SQL <c>APPROX_COUNT_DISTINCT</c> — a HyperLogLog estimate of the number of
/// distinct non-NULL argument values in the group. Returns a non-nullable
/// <c>BIGINT</c> (0 for an all-NULL group, like <c>COUNT(col)</c>).
/// </summary>
/// <remarks>
/// The sketch is non-invertible under retractions (a register holds a max and
/// cannot be un-set), so <see cref="Update"/> is incremental only while a tick
/// is insert-only — then it merges the new values into the running sketch.
/// Any tick carrying a retraction rebuilds the sketch from the post-delta
/// multiset. Because the sketch is a deterministic function of the present
/// value set either way, the incremental result is identical to a from-scratch
/// batch recompute — not merely within the estimator's error bound.
/// </remarks>
internal sealed class SqlApproxCountDistinctAggregator : SqlAggregator
{
    public override object? EmptyValue => 0L;

    private readonly Func<StructuralRow, object?> _argExtract;

    public SqlApproxCountDistinctAggregator(Func<StructuralRow, object?> argExtract)
    {
        _argExtract = argExtract;
    }

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        var sketch = new HyperLogLog();
        HllSupport.FoldPositive(sketch, rows, _argExtract);
        return sketch.EstimateCardinality();
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var sketch = state as HyperLogLog;
        if (sketch is not null && IsInsertOnly(delta))
        {
            // Present-value set only grows this tick — merge the new values
            // (idempotent, so already-present values are harmless).
            HllSupport.FoldPositive(sketch, delta, _argExtract);
        }
        else
        {
            // A retraction may have dropped a value; rebuild from the
            // post-delta multiset.
            sketch ??= new HyperLogLog();
            sketch.Clear();
            HllSupport.FoldPositive(sketch, after, _argExtract);
        }

        state = sketch;
        return sketch.EstimateCardinality();
    }

    private static bool IsInsertOnly(ZSet<StructuralRow, Z64> delta)
    {
        foreach (var (_, weight) in delta)
        {
            if (!Z64.IsPositive(weight))
            {
                return false;
            }
        }

        return true;
    }
}

/// <summary>
/// SQL <c>COUNT(DISTINCT expr)</c> — the <b>exact</b> number of distinct
/// non-NULL argument values present in the group. Returns a non-nullable
/// <c>BIGINT</c> (0 for an all-NULL or empty group, like <c>COUNT(col)</c>).
/// </summary>
/// <remarks>
/// State mirrors <see cref="SqlMinMaxAggregator"/>: <see cref="State.Counts"/>
/// maps each distinct non-NULL value to the number of rows in the post-delta
/// multiset that carry it with strictly-positive net weight. A value is
/// "present" (and contributes 1 to the count) iff that per-value count is
/// positive, so the aggregate is fully invertible — a retraction that empties a
/// value's count drops it without a rebuild. Because the present-value set is a
/// deterministic function of the multiset, the incremental result equals a
/// from-scratch batch recompute exactly.
/// </remarks>
internal sealed class SqlCountDistinctAggregator : SqlAggregator
{
    public override object? EmptyValue => 0L;

    private readonly Func<StructuralRow, object?> _argExtract;

    public SqlCountDistinctAggregator(Func<StructuralRow, object?> argExtract)
    {
        _argExtract = argExtract;
    }

    private sealed class State
    {
        public Dictionary<object, long> Counts = new();
    }

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        // Distinct non-NULL values appearing in any positive-weight row — the
        // same membership model SqlMinMaxAggregator.Compute uses.
        var seen = new HashSet<object>();
        foreach (var (row, w) in rows)
        {
            if (!Z64.IsPositive(w))
            {
                continue;
            }

            var v = _argExtract(row);
            if (v is null)
            {
                continue;
            }

            seen.Add(v);
        }

        return (long)seen.Count;
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var s = state as State ?? new State();
        foreach (var (row, w) in delta)
        {
            var v = _argExtract(row);
            if (v is null)
            {
                continue;
            }

            // Flip this value's per-value membership only when this row's net
            // weight crosses the positive/non-positive boundary (the same
            // transition logic as SqlMinMaxAggregator).
            var afterW = after.WeightOf(row).Value;
            var beforeW = afterW - w.Value;
            var wasPositive = beforeW > 0;
            var isPositive = afterW > 0;
            if (wasPositive == isPositive)
            {
                continue;
            }

            if (isPositive)
            {
                s.Counts[v] = s.Counts.GetValueOrDefault(v, 0L) + 1;
            }
            else
            {
                var c = s.Counts[v] - 1;
                if (c == 0)
                {
                    s.Counts.Remove(v);
                }
                else
                {
                    s.Counts[v] = c;
                }
            }
        }

        state = s;
        return (long)s.Counts.Count;
    }
}

/// <summary>
/// SQL <c>APPROX_PERCENTILE(expr, fraction)</c> / <c>MEDIAN</c> /
/// <c>PERCENTILE_CONT</c> over a <b>numeric or INTERVAL</b> argument — a DDSketch
/// estimate of the value at the requested <see cref="_fraction"/> quantile of
/// the non-NULL argument values. <see cref="_toDouble"/> maps each value to the
/// double the sketch folds (numeric rescale, or the interval class component);
/// <see cref="_fromDouble"/> rebuilds the result type from the estimate (identity
/// for numeric → <c>DOUBLE</c>, or an <c>INTERVAL</c> reconstruct). Returns NULL
/// for an empty / all-NULL group, like MIN/MAX.
/// </summary>
/// <remarks>
/// The sketch holds a signed per-bucket count, so it is fully invertible: a
/// retraction folds in a negative weight rather than forcing a rebuild. The
/// running estimate is therefore maintained incrementally on every tick (the
/// SUM/COUNT pattern, not the rebuild-on-retraction HyperLogLog pattern), and
/// because the bucket map is a deterministic function of the present multiset
/// the incremental result equals a from-scratch batch recompute exactly.
/// </remarks>
internal sealed class SqlApproxPercentileAggregator : SqlAggregator
{
    private readonly Func<StructuralRow, object?> _argExtract;
    private readonly double _fraction;
    private readonly Func<object, double> _toDouble;
    private readonly Func<double, object> _fromDouble;

    public SqlApproxPercentileAggregator(
        Func<StructuralRow, object?> argExtract,
        double fraction,
        Func<object, double> toDouble,
        Func<double, object> fromDouble)
    {
        _argExtract = argExtract;
        _fraction = fraction;
        _toDouble = toDouble;
        _fromDouble = fromDouble;
    }

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        var sketch = new DdSketch();
        DdSketchSupport.FoldSigned(sketch, rows, _argExtract, _toDouble);
        return sketch.EstimateQuantile(_fraction) is double d ? _fromDouble(d) : null;
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var sketch = state as DdSketch ?? new DdSketch();
        DdSketchSupport.FoldSigned(sketch, delta, _argExtract, _toDouble);
        state = sketch;
        return sketch.EstimateQuantile(_fraction) is double d ? _fromDouble(d) : null;
    }
}

/// <summary>
/// SQL quantiles over a <b>DATE / TIMESTAMP</b> argument — answered <b>exactly</b>
/// via an <see cref="OrderedQuantileSketch"/> over the value's integer day-/
/// microsecond key (DDSketch's relative-error bound on the epoch-offset magnitude
/// is useless for absolute dates/timestamps). <see cref="_discrete"/> selects
/// <c>PERCENTILE_DISC</c> (a true set member) vs <c>PERCENTILE_CONT</c>/MEDIAN
/// (interpolated). <see cref="_toKey"/>/<see cref="_fromKey"/> convert between the
/// boxed temporal value and its sort key. Returns NULL for an empty / all-NULL
/// group.
/// </summary>
/// <remarks>
/// The sketch holds a signed per-value count, so — exactly like
/// <see cref="SqlApproxPercentileAggregator"/> — it is fully invertible and the
/// incremental result equals a from-scratch batch recompute exactly.
/// </remarks>
internal sealed class SqlExactQuantileAggregator : SqlAggregator
{
    private readonly Func<StructuralRow, object?> _argExtract;
    private readonly double _fraction;
    private readonly bool _discrete;
    private readonly Func<object, long> _toKey;
    private readonly Func<long, object> _fromKey;

    public SqlExactQuantileAggregator(
        Func<StructuralRow, object?> argExtract,
        double fraction,
        bool discrete,
        Func<object, long> toKey,
        Func<long, object> fromKey)
    {
        _argExtract = argExtract;
        _fraction = fraction;
        _discrete = discrete;
        _toKey = toKey;
        _fromKey = fromKey;
    }

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        var sketch = new OrderedQuantileSketch();
        DdSketchSupport.FoldSignedExact(sketch, rows, _argExtract, _toKey);
        return sketch.EstimateQuantile(_fraction, _discrete) is long k ? _fromKey(k) : null;
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var sketch = state as OrderedQuantileSketch ?? new OrderedQuantileSketch();
        DdSketchSupport.FoldSignedExact(sketch, delta, _argExtract, _toKey);
        state = sketch;
        return sketch.EstimateQuantile(_fraction, _discrete) is long k ? _fromKey(k) : null;
    }
}

/// <summary>
/// Runs all of a query's aggregates in a single pass over the per-group
/// multiset, packing the results into a <see cref="StructuralRow"/> whose
/// columns line up with the resolver's declared aggregate order.
/// </summary>
internal sealed class CompositeAggregator : IAggregator<StructuralRow, StructuralRow>, IPartialAggregator<StructuralRow, StructuralRow>
{
    // The partial accumulator (§3.15): one slot accumulator per aggregate, plus the total weight
    // for the emission gate (None when the multiset's weights sum to zero). Both exact across the
    // frame's rows and combines, narrowed when read (#49): a frame's weight is its COUNT(*), which
    // must fit, as a group's must.
    private sealed class Partial(PartialSlot[] slots, Int128 total)
    {
        public readonly PartialSlot[] Slots = slots;
        public Int128 Total = total;
    }

    /// <summary>Whether every aggregate combines exactly, so this composite can be used as an
    /// <see cref="IPartialAggregator{TRow,TOut}"/>.</summary>
    public bool IsExactPartial
    {
        get
        {
            foreach (var a in _aggs)
            {
                if (!a.IsExactPartial)
                {
                    return false;
                }
            }

            return true;
        }
    }

    object IPartialAggregator<StructuralRow, StructuralRow>.NewAccumulator()
    {
        var slots = new PartialSlot[_aggs.Count];
        for (var i = 0; i < slots.Length; i++)
        {
            slots[i] = _aggs[i].PartialNew();
        }

        return new Partial(slots, 0);
    }

    void IPartialAggregator<StructuralRow, StructuralRow>.Add(object accumulator, StructuralRow row, long weight)
    {
        var p = (Partial)accumulator;
        for (var i = 0; i < _aggs.Count; i++)
        {
            _aggs[i].PartialAdd(p.Slots[i], row, weight);
        }

        p.Total += weight;
    }

    void IPartialAggregator<StructuralRow, StructuralRow>.CombineInto(object accumulator, object other)
    {
        var p = (Partial)accumulator;
        var o = (Partial)other;
        for (var i = 0; i < _aggs.Count; i++)
        {
            _aggs[i].PartialCombine(p.Slots[i], o.Slots[i]);
        }

        p.Total += o.Total;
    }

    object IPartialAggregator<StructuralRow, StructuralRow>.Clone(object accumulator)
    {
        var p = (Partial)accumulator;
        var slots = new PartialSlot[p.Slots.Length];
        for (var i = 0; i < slots.Length; i++)
        {
            slots[i] = p.Slots[i].Clone();
        }

        return new Partial(slots, p.Total);
    }

    Optional<StructuralRow> IPartialAggregator<StructuralRow, StructuralRow>.Result(object accumulator)
    {
        var p = (Partial)accumulator;
        if (checked((long)p.Total) == 0)
        {
            return Empty();
        }

        var results = new object?[_aggs.Count];
        for (var i = 0; i < results.Length; i++)
        {
            results[i] = _aggs[i].PartialResult(p.Slots[i]);
        }

        return Optional<StructuralRow>.Some(_codec.AdoptRow(_outputSchema, results));
    }

    private readonly IReadOnlyList<SqlAggregator> _aggs;
    private readonly IRowCodec<StructuralRow> _codec;
    private readonly Schema _outputSchema;

    // A window's composite: the row is emitted whatever its frame holds, so a frame whose weights
    // sum to zero gives each aggregate its empty value (a count 0, the rest NULL) rather than None,
    // which would widen the row with NULL in every column, a NOT NULL count included.
    private readonly bool _windowed;

    public CompositeAggregator(
        IReadOnlyList<SqlAggregator> aggs,
        IRowCodec<StructuralRow> codec,
        Schema outputSchema,
        bool windowed = false)
    {
        _aggs = aggs;
        _codec = codec;
        _outputSchema = outputSchema;
        _windowed = windowed;
    }

    /// <summary>The gated result for a multiset whose weights sum to zero.</summary>
    private Optional<StructuralRow> Empty()
    {
        if (!_windowed)
        {
            return Optional<StructuralRow>.None;
        }

        var results = new object?[_aggs.Count];
        for (var i = 0; i < results.Length; i++)
        {
            results[i] = _aggs[i].EmptyValue;
        }

        return Optional<StructuralRow>.Some(_codec.AdoptRow(_outputSchema, results));
    }

    public Optional<StructuralRow> Compute(IMultiset<StructuralRow, Z64> multiset)
    {
        ArgumentNullException.ThrowIfNull(multiset);
        // Linear-preserving emission gate (DBSP paper §7.2-7.4 plus
        // Feldera's Aggregator trait contract: "return None if the
        // total weight of each key is zero"). The dict-shape
        // IsEmpty check that was here before broke linearity — two
        // Z-sets equal under DBSP arithmetic could give different
        // answers — blocking projection pushdown. See the memory
        // note project_projection_pushdown_blocked for the full
        // diagnosis.
        if (Z64.IsZero(multiset.SumWeights()))
        {
            return Empty();
        }

        var results = new object?[_aggs.Count];
        for (var i = 0; i < _aggs.Count; i++)
        {
            results[i] = _aggs[i].Compute(multiset);
        }

        return Optional<StructuralRow>.Some(_codec.AdoptRow(_outputSchema, results));
    }

    public Optional<StructuralRow> Update(
        ref object? state,
        Optional<StructuralRow> oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> afterMultiset)
    {
        ArgumentNullException.ThrowIfNull(delta);
        ArgumentNullException.ThrowIfNull(afterMultiset);

        // Always advance the sub-aggregators' per-key state — they
        // track weight transitions across ticks (e.g.
        // SqlSumAggregator.DistinctNonNullRows) and would corrupt
        // if we short-circuited on the linear emission gate. The
        // gate is applied to the *output wrapping* below.
        var composite = state as CompositeState ?? CompositeState.Create(_aggs.Count);
        var subStates = composite.Slots;
        var results = new object?[_aggs.Count];
        for (var i = 0; i < _aggs.Count; i++)
        {
            var slot = subStates[i];
            var oldSub = oldValue.HasValue ? oldValue.Value[i] : null;
            results[i] = _aggs[i].Update(ref slot, oldSub, delta, afterMultiset);
            subStates[i] = slot;
        }

        state = composite;

        // Linear-preserving emission gate (DBSP paper §7.2-7.4 +
        // Feldera's Aggregator trait: "return None if the total
        // weight of each key is zero"). See the matching note in
        // Compute above.
        if (composite.IsZeroAfter(delta, afterMultiset))
        {
            return Empty();
        }

        return Optional<StructuralRow>.Some(_codec.AdoptRow(_outputSchema, results));
    }

    /// <summary>
    /// True when <b>any</b> sub-aggregate needs its state persisted. Deliberately not
    /// "all": the blob is framed per slot, so a mixed group like
    /// <c>SELECT AVG(x), MIN(y) … GROUP BY k</c> persists the AVG slot and leaves the
    /// MIN slot to be re-derived by folding. An all-or-nothing rule would write no blob
    /// for that group and let the AVG drift — the exact bug this fixes.
    /// </summary>
    public bool CanPersistState
    {
        get
        {
            foreach (var a in _aggs)
            {
                if (a.CanPersistState)
                {
                    return true;
                }
            }

            return false;
        }
    }

    // Framing: one entry per sub-aggregate, in declaration order —
    //   [byte present][int32 length][length bytes]
    // A slot the sub-aggregate does not persist (or that has no state yet) writes
    // present = 0 and no payload. The length prefix keeps the format tolerant of a
    // future variable-length state without a version bump.
    public void WriteState(IBufferWriter<byte> writer, object? state)
    {
        ArgumentNullException.ThrowIfNull(writer);
        var slots = state is CompositeState composite ? composite.Slots : default;

        var scratch = new ArrayBufferWriter<byte>();
        for (var i = 0; i < _aggs.Count; i++)
        {
            var slot = i < slots.Length ? slots[i] : null;
            if (!_aggs[i].CanPersistState || slot is null)
            {
                var absent = writer.GetSpan(1);
                absent[0] = 0;
                writer.Advance(1);
                continue;
            }

            scratch.Clear();
            _aggs[i].WriteState(scratch, slot);
            var payload = scratch.WrittenSpan;

            var header = writer.GetSpan(5);
            header[0] = 1;
            BitConverter.TryWriteBytes(header.Slice(1, 4), payload.Length);
            writer.Advance(5);
            writer.Write(payload);
        }
    }

    public void MergePersistedState(ref object? state, ReadOnlySpan<byte> blob)
    {
        // The caller has already folded the restored group into every slot, so an
        // absent entry simply keeps that folded value.
        var composite = state as CompositeState ?? CompositeState.Create(_aggs.Count);
        var slots = composite.Slots;
        var cursor = 0;
        for (var i = 0; i < _aggs.Count; i++)
        {
            if (cursor >= blob.Length)
            {
                break;  // blob written by a build with fewer aggregates; keep the folded rest
            }

            var present = blob[cursor];
            cursor += 1;
            if (present == 0)
            {
                continue;
            }

            var length = BitConverter.ToInt32(blob.Slice(cursor, 4));
            cursor += 4;
            var slot = slots[i];
            _aggs[i].MergePersistedState(ref slot, blob.Slice(cursor, length));
            slots[i] = slot;
            cursor += length;
        }

        state = composite;
    }
}
