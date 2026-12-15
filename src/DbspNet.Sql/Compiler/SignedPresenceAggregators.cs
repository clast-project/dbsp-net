// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Runtime.InteropServices;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Aggregators;

namespace DbspNet.Sql.Compiler;

// The exact presence aggregates under DBSPNET_SIGNED_INPUTS (docs/input-contract.md row A, #25).
//
// MIN, MAX, COUNT(DISTINCT) and APPROX_COUNT_DISTINCT read which values are present in a group.
// The default build's aggregators decide that per ROW: a value is present while some row holding
// it has positive weight. With no negative integrated row weight (the default build's contract)
// that is the same as per VALUE. Under signed inputs it is not, and the answer then depends on
// which columns sit below the aggregate: (k=2, y=10, z=0) at +1 and (k=2, y=10, z=1) at -1 hold
// y=10 per row, but merge to weight 0 once z is projected away.
//
// So under SIGNED_INPUTS these aggregators sum each value's weights and count it present while
// that sum is positive, as Feldera's COUNT(DISTINCT) does (Calcite expands it to a DISTINCT over
// summed weights). The result is a function of the weights summed per (group, value), which a
// projection or a join pruning that keeps the group keys and the argument does not change, so
// the optimizer may narrow below them freely. The compilers build these classes only under the
// setting; the default build constructs the per-row aggregators exactly as before.
//
// The rescan (Compute) folds per row when every row's weight is positive (then per row and per
// value agree) and sums per value only when it meets a non-positive one. The incremental fold
// never needs the trace: a delta row's value just takes its weight.

/// <summary>
/// Each non-NULL value's summed weight in a group, with the values whose sum is positive
/// (optionally in SQL order, for MIN/MAX). A value whose weights cancel is forgotten.
/// </summary>
internal sealed class ValueWeights : IWeightAdder<object>
{
    private readonly Dictionary<object, long> _net = new();
    private readonly SortedSet<object>? _present;

    public ValueWeights(bool ordered)
    {
        _present = ordered ? new SortedSet<object>(SqlOrderComparer.Instance) : null;
    }

    /// <summary>Number of values whose summed weight is positive.</summary>
    public long PresentCount { get; private set; }

    /// <summary>The smallest present value in SQL order (ordered only); null when none.</summary>
    public object? Min => _present is { Count: > 0 } p ? p.Min : null;

    /// <summary>The largest present value in SQL order (ordered only); null when none.</summary>
    public object? Max => _present is { Count: > 0 } p ? p.Max : null;

    /// <summary>Add <paramref name="weight"/> to <paramref name="value"/>'s summed weight, or return
    /// false, changing nothing, if the sum would overflow (#49: the fold retries it after the rest).</summary>
    public bool TryAdd(object value, long weight)
    {
        if (weight == 0)
        {
            return true;
        }

        ref var cell = ref CollectionsMarshal.GetValueRefOrAddDefault(_net, value, out _);
        var before = cell;
        if (!ExactWeights.TryAdd(before, weight, out var after))
        {
            return false; // the cell existed: a new one is 0, and 0 + weight fits
        }

        if (after == 0)
        {
            _net.Remove(value);
        }
        else
        {
            cell = after;
        }

        if (before > 0 == after > 0)
        {
            return true;
        }

        if (after > 0)
        {
            PresentCount++;
            _present?.Add(value);
        }
        else
        {
            PresentCount--;
            _present?.Remove(value);
        }

        return true;
    }

    /// <summary>The values whose summed weight is positive, in no particular order.</summary>
    public IEnumerable<object> PresentValues()
    {
        foreach (var (value, weight) in _net)
        {
            if (weight > 0)
            {
                yield return value;
            }
        }
    }

    /// <summary>The per-value weights of <paramref name="rows"/>.</summary>
    public static ValueWeights Of<TRow>(IMultiset<TRow, Z64> rows, Func<TRow, object?> argExtract, bool ordered)
        where TRow : notnull
    {
        var s = new ValueWeights(ordered);
        s.Fold(rows, argExtract);
        return s;
    }

    /// <summary>Fold every non-NULL row of <paramref name="rows"/> at its weight.</summary>
    public void Fold<TRow>(IMultiset<TRow, Z64> rows, Func<TRow, object?> argExtract)
        where TRow : notnull
    {
        List<(object, Int128)>? deferred = null;
        foreach (var (row, w) in rows)
        {
            if (argExtract(row) is { } v && !TryAdd(v, w.Value))
            {
                (deferred ??= []).Add((v, w.Value));
            }
        }

        Settle(deferred);
    }

    /// <summary>Fold every non-NULL row of <paramref name="delta"/> at its weight.</summary>
    public void Fold<TRow>(ZSet<TRow, Z64> delta, Func<TRow, object?> argExtract)
        where TRow : notnull
    {
        List<(object, Int128)>? deferred = null;
        foreach (var (row, w) in delta)
        {
            if (argExtract(row) is { } v && !TryAdd(v, w.Value))
            {
                (deferred ??= []).Add((v, w.Value));
            }
        }

        Settle(deferred);
    }

    // #49: a value's weights summed in any order, so its sum overflows only if the total does.
    private void Settle(List<(object, Int128)>? deferred)
    {
        if (deferred is not null)
        {
            var self = this;
            ExactWeights.Settle(deferred, ref self);
        }
    }

    /// <summary>Whether every row of <paramref name="rows"/> has positive weight: per row and per
    /// value then agree, so a rescan can take the per-row aggregator's cheaper fold.</summary>
    public static bool AllPositive<TRow>(IMultiset<TRow, Z64> rows)
        where TRow : notnull
    {
        foreach (var (_, w) in rows)
        {
            if (!Z64.IsPositive(w))
            {
                return false;
            }
        }

        return true;
    }

    private sealed class SqlOrderComparer : IComparer<object>
    {
        public static readonly SqlOrderComparer Instance = new();

        public int Compare(object? x, object? y) => SqlValueOrder.Compare(x!, y!);
    }
}

/// <summary>Structural MIN/MAX under SIGNED_INPUTS: the extreme value whose summed weight is
/// positive. No exact partials: a value's weight can be split across the parts.</summary>
internal sealed class SqlMinMaxPerValueAggregator : SqlAggregator
{
    private readonly Func<StructuralRow, object?> _argExtract;
    private readonly bool _wantMin;
    private readonly SqlMinMaxAggregator _perRow;

    public SqlMinMaxPerValueAggregator(Func<StructuralRow, object?> argExtract, bool wantMin)
    {
        _argExtract = argExtract;
        _wantMin = wantMin;
        _perRow = new SqlMinMaxAggregator(argExtract, wantMin);
    }

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
    {
        if (ValueWeights.AllPositive(rows))
        {
            return _perRow.Compute(rows);
        }

        var s = ValueWeights.Of(rows, _argExtract, ordered: true);
        return _wantMin ? s.Min : s.Max;
    }

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var s = state as ValueWeights ?? new ValueWeights(ordered: true);
        s.Fold(delta, _argExtract);
        state = s;
        return _wantMin ? s.Min : s.Max;
    }
}

/// <summary>Structural COUNT(DISTINCT) under SIGNED_INPUTS: the number of values whose summed
/// weight is positive.</summary>
internal sealed class SqlCountDistinctPerValueAggregator : SqlAggregator
{
    private readonly Func<StructuralRow, object?> _argExtract;
    private readonly SqlCountDistinctAggregator _perRow;

    public SqlCountDistinctPerValueAggregator(Func<StructuralRow, object?> argExtract)
    {
        _argExtract = argExtract;
        _perRow = new SqlCountDistinctAggregator(argExtract);
    }

    public override object? EmptyValue => 0L;

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
        => ValueWeights.AllPositive(rows)
            ? _perRow.Compute(rows)
            : ValueWeights.Of(rows, _argExtract, ordered: false).PresentCount;

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var s = state as ValueWeights ?? new ValueWeights(ordered: false);
        s.Fold(delta, _argExtract);
        state = s;
        return s.PresentCount;
    }
}

/// <summary>Structural APPROX_COUNT_DISTINCT under SIGNED_INPUTS: the sketch of the values whose
/// summed weight is positive, rebuilt from the group every tick (an insert can cancel a value's
/// earlier negative weight, so the per-row insert-only shortcut does not hold).</summary>
internal sealed class SqlApproxCountDistinctPerValueAggregator : SqlAggregator
{
    private readonly Func<StructuralRow, object?> _argExtract;

    public SqlApproxCountDistinctPerValueAggregator(Func<StructuralRow, object?> argExtract)
    {
        _argExtract = argExtract;
    }

    public override object? EmptyValue => 0L;

    public override object? Compute(IMultiset<StructuralRow, Z64> rows)
        => PerValueHll.Estimate(new HyperLogLog(), rows, _argExtract);

    public override object? Update(
        ref object? state,
        object? oldValue,
        ZSet<StructuralRow, Z64> delta,
        IMultiset<StructuralRow, Z64> after)
    {
        var sketch = state as HyperLogLog ?? new HyperLogLog();
        state = sketch;
        return PerValueHll.Estimate(sketch, after, _argExtract);
    }
}

internal static class PerValueHll
{
    /// <summary>Clear <paramref name="sketch"/>, fold the values of <paramref name="rows"/> whose
    /// summed weight is positive, and estimate.</summary>
    public static long Estimate<TRow>(HyperLogLog sketch, IMultiset<TRow, Z64> rows, Func<TRow, object?> argExtract)
        where TRow : notnull
    {
        sketch.Clear();
        if (ValueWeights.AllPositive(rows))
        {
            HllSupport.FoldPositive(sketch, rows, argExtract);
        }
        else
        {
            foreach (var v in ValueWeights.Of(rows, argExtract, ordered: false).PresentValues())
            {
                sketch.AddHash(HllHashing.Hash(v));
            }
        }

        return sketch.EstimateCardinality();
    }
}

/// <summary>Typed APPROX_COUNT_DISTINCT under SIGNED_INPUTS (see
/// <see cref="SqlApproxCountDistinctPerValueAggregator"/>).</summary>
internal sealed class TypedApproxCountDistinctPerValueAggregator<TIn> : TypedSqlAggregator<TIn>
    where TIn : notnull
{
    private readonly Func<TIn, object?> _argExtract;

    public TypedApproxCountDistinctPerValueAggregator(Func<TIn, object?> argExtract)
    {
        _argExtract = argExtract;
    }

    public override Type ResultClrType => typeof(long);

    public override object? Compute(IMultiset<TIn, Z64> rows)
        => PerValueHll.Estimate(new HyperLogLog(), rows, _argExtract);

    public override object? Update(ref object? state, ZSet<TIn, Z64> delta, IMultiset<TIn, Z64> after)
    {
        var sketch = state as HyperLogLog ?? new HyperLogLog();
        state = sketch;
        return PerValueHll.Estimate(sketch, after, _argExtract);
    }
}

/// <summary>
/// Typed MIN/MAX under SIGNED_INPUTS over an unboxed value type. The state is a sorted run of the
/// values whose summed weight is positive (<see cref="SortedValueCounts{T}.AddPositive"/>), so the
/// result is an end of the run, plus, once some value's sum goes below zero, a side table of those
/// (<see cref="NegativeWeights{T}"/>); a group that never goes negative keeps only the run. An
/// argument this can't type compiles on the structural path.
/// </summary>
internal sealed class TypedMinMaxPerValueAggregator<TIn, T> : TypedSqlAggregator<TIn>
    where TIn : notnull
    where T : struct, IComparable<T>
{
    private readonly Func<TIn, T?> _argExtract;
    private readonly bool _wantMin;

    public TypedMinMaxPerValueAggregator(Func<TIn, T?> argExtract, bool wantMin)
    {
        _argExtract = argExtract;
        _wantMin = wantMin;
    }

    public override Type ResultClrType => typeof(T);

    public override object? Compute(IMultiset<TIn, Z64> rows)
    {
        if (!ValueWeights.AllPositive(rows))
        {
            var run = new SortedValueCounts<T>();
            Dictionary<T, long>? negative = null;
            NegativeWeights<T>.Fold(run, ref negative, rows, _argExtract);

            return Result(run);
        }

        var any = false;
        T best = default;
        foreach (var (row, _) in rows)
        {
            if (_argExtract(row) is not { } v)
            {
                continue;
            }

            var cmp = any ? SqlComparer<T>.Compare(v, best) : 0;
            if (!any || (_wantMin ? cmp < 0 : cmp > 0))
            {
                best = v;
                any = true;
            }
        }

        return any ? best : null;
    }

    public override object? Update(ref object? state, ZSet<TIn, Z64> delta, IMultiset<TIn, Z64> after)
    {
        var withNegative = state as NegativeWeights<T>;
        var run = withNegative?.Run ?? state as SortedValueCounts<T> ?? new SortedValueCounts<T>();
        var negative = withNegative?.Negative;
        NegativeWeights<T>.Fold(run, ref negative, delta, _argExtract);

        if (negative is { Count: > 0 })
        {
            withNegative ??= new NegativeWeights<T>(run);
            withNegative.Negative = negative;
            state = withNegative;
        }
        else
        {
            state = run.IsEmpty ? null : run;
        }

        return Result(run);
    }

    private object? Result(SortedValueCounts<T> run) => run.IsEmpty ? null : _wantMin ? run.Min : run.Max;
}

/// <summary>A typed per-value MIN/MAX group's state once some value's summed weight is negative:
/// the run of positive values and a table of the negative ones.</summary>
internal sealed class NegativeWeights<T>
    where T : struct, IComparable<T>
{
    public NegativeWeights(SortedValueCounts<T> run) => Run = run;

    public SortedValueCounts<T> Run { get; }

    public Dictionary<T, long>? Negative { get; set; }

    /// <summary>Add <paramref name="weight"/> to <paramref name="v"/>'s summed weight, in the run
    /// while it is positive and in <paramref name="negative"/> while it is below zero, or return
    /// false, changing nothing, if the sum would overflow (#49).</summary>
    public static bool TryAdd(SortedValueCounts<T> run, ref Dictionary<T, long>? negative, T v, long weight)
    {
        if (weight == 0)
        {
            return true;
        }

        if (negative is not null && negative.TryGetValue(v, out var sum))
        {
            if (!ExactWeights.TryAdd(sum, weight, out sum))
            {
                return false;
            }

            if (sum < 0)
            {
                negative[v] = sum;
                return true;
            }

            negative.Remove(v);
            if (sum > 0)
            {
                run.TryAddPositive(v, sum, out _); // v is not in the run: an insert, which fits
            }

            return true;
        }

        if (!run.TryAddPositive(v, weight, out var after))
        {
            return false;
        }

        if (after < 0)
        {
            (negative ??= new Dictionary<T, long>())[v] = after;
        }

        return true;
    }

    /// <summary>Folds <paramref name="rows"/>' non-NULL values at their weights: a value's weights
    /// summed in any order, so its sum overflows only if the total does (#49).</summary>
    public static void Fold<TIn>(SortedValueCounts<T> run, ref Dictionary<T, long>? negative, IMultiset<TIn, Z64> rows, Func<TIn, T?> argExtract)
        where TIn : notnull
    {
        List<(T, Int128)>? deferred = null;
        foreach (var (row, w) in rows)
        {
            if (argExtract(row) is { } v && !TryAdd(run, ref negative, v, w.Value))
            {
                (deferred ??= []).Add((v, w.Value));
            }
        }

        Settle(run, ref negative, deferred);
    }

    /// <inheritdoc cref="Fold{TIn}(SortedValueCounts{T}, ref Dictionary{T, long}?, IMultiset{TIn, Z64}, Func{TIn, T?})"/>
    public static void Fold<TIn>(SortedValueCounts<T> run, ref Dictionary<T, long>? negative, ZSet<TIn, Z64> delta, Func<TIn, T?> argExtract)
        where TIn : notnull
    {
        List<(T, Int128)>? deferred = null;
        foreach (var (row, w) in delta)
        {
            if (argExtract(row) is { } v && !TryAdd(run, ref negative, v, w.Value))
            {
                (deferred ??= []).Add((v, w.Value));
            }
        }

        Settle(run, ref negative, deferred);
    }

    private static void Settle(SortedValueCounts<T> run, ref Dictionary<T, long>? negative, List<(T, Int128)>? deferred)
    {
        if (deferred is not null)
        {
            var adder = new Adder(run, negative);
            ExactWeights.Settle(deferred, ref adder);
            negative = adder.Negative;
        }
    }

    private struct Adder(SortedValueCounts<T> run, Dictionary<T, long>? negative) : IWeightAdder<T>
    {
        public Dictionary<T, long>? Negative = negative;

        public bool TryAdd(T key, long weight) => NegativeWeights<T>.TryAdd(run, ref Negative, key, weight);
    }
}

/// <summary>Typed COUNT(DISTINCT) under SIGNED_INPUTS over an unboxed value type: the linear
/// aggregate's <see cref="DistinctWeightTable{T}"/> (one member), which counts the values whose
/// summed weight is positive.</summary>
internal sealed class TypedCountDistinctPerValueAggregator<TIn, T> : TypedSqlAggregator<TIn>
    where TIn : notnull
    where T : struct
{
    private readonly Func<TIn, T?> _argExtract;

    public TypedCountDistinctPerValueAggregator(Func<TIn, T?> argExtract)
    {
        _argExtract = argExtract;
    }

    public override Type ResultClrType => typeof(long);

    public override object? Compute(IMultiset<TIn, Z64> rows)
    {
        var table = new DistinctWeightTable<T>(1);
        List<((T, ulong), Int128)>? deferred = null;
        foreach (var (row, w) in rows)
        {
            if (_argExtract(row) is { } v && table.TryAdd(v, 1UL, w.Value) != 0)
            {
                (deferred ??= []).Add(((v, 1UL), w.Value));
            }
        }

        table.Settle(deferred);

        return table.Distinct[0];
    }

    public override object? Update(ref object? state, ZSet<TIn, Z64> delta, IMultiset<TIn, Z64> after)
    {
        var table = state as DistinctWeightTable<T> ?? new DistinctWeightTable<T>(1);
        List<((T, ulong), Int128)>? deferred = null;
        foreach (var (row, w) in delta)
        {
            if (_argExtract(row) is { } v && table.TryAdd(v, 1UL, w.Value) != 0)
            {
                (deferred ??= []).Add(((v, 1UL), w.Value));
            }
        }

        table.Settle(deferred);

        state = table.Count == 0 ? null : table;
        return table.Distinct[0];
    }
}
