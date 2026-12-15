// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;

namespace DbspNet.Core.Collections;

/// <summary>A multiset that sums its <see cref="Z64"/> weights exactly (#49).</summary>
/// <remarks>Under signed inputs a group's partial sums can cross ±2^63 although the total fits:
/// <c>{MAX, +1, −1}</c>. <see cref="Z64.Add"/> checks each addition, so a running Z64 sum fails or
/// not by the order the entries are visited. An <see cref="Int128"/> sum is exact whatever the
/// order (|sum| ≤ n·2^63, far inside Int128 for any n a process can hold).</remarks>
public interface IExactWeightSum
{
    /// <summary>The sum of every entry's weight, exactly.</summary>
    Int128 SumWeightsExact();
}

/// <summary>Order-independent weight sums (#49): sum exactly in <see cref="Int128"/>, then narrow
/// once. A total that doesn't fit is one <see cref="OverflowException"/>, the same message as
/// checked <c>long</c> arithmetic, in any order.</summary>
public static class ExactWeights
{
    /// <summary>The exact sum of <paramref name="multiset"/>'s weights.</summary>
    public static Int128 Sum<T>(IMultiset<T, Z64> multiset)
        where T : notnull
    {
        if (multiset is IExactWeightSum exact)
        {
            return exact.SumWeightsExact();
        }

        Int128 sum = 0;
        foreach (var (_, w) in multiset)
        {
            sum += w.Value;
        }

        return sum;
    }

    /// <summary><paramref name="sum"/> as a weight; an <see cref="OverflowException"/> if it doesn't fit.</summary>
    public static Z64 Narrow(Int128 sum) => new(checked((long)sum));

    private static bool Fits(Int128 v) => v >= long.MinValue && v <= long.MaxValue;

    /// <summary>A spilling store's build, once no more input comes: a row's carried rest that no chunk
    /// can hold goes in as long-sized pieces, one a round (each piece is a run, and the runs are
    /// summed exactly on read). Each of the <paramref name="runs"/> frozen runs holds at most
    /// <see cref="long.MaxValue"/> for the row, so a rest past (runs + 1) · MAX cannot come back in
    /// range: that is the overflow, raised here. Bounding the rest also bounds the rounds.</summary>
    /// <returns>The piece to add now; the caller carries <paramref name="rest"/> minus it.</returns>
    internal static long Piece(Int128 rest, int runs)
    {
        if (Int128.Abs(rest) > (Int128)long.MaxValue * (runs + 1))
        {
            throw new OverflowException();
        }

        return rest > 0 ? long.MaxValue : -long.MaxValue;
    }

    /// <summary>Whether <paramref name="v"/> fits a long.</summary>
    internal static bool FitsLong(Int128 v) => Fits(v);

    /// <summary><paramref name="a"/> + <paramref name="b"/>, unless it overflows: no exception.</summary>
    public static bool TryAdd(long a, long b, out long sum)
    {
        sum = unchecked(a + b);
        return ((a ^ sum) & (b ^ sum)) >= 0;
    }

    /// <summary>Applies the adds a fold deferred because they overflowed when visited; an
    /// <see cref="OverflowException"/> if a key's total really doesn't fit.</summary>
    /// <remarks>
    /// For a store of per-key <c>long</c> sums (a delta's weight per row, a value's summed weight in a
    /// group) folded one add at a time, where buffering every add per key would cost on every fold:
    /// an add that would overflow is deferred, the store unchanged, and applied here. A key's
    /// deferred adds are summed exactly and their net is applied in at most two halves: the key's
    /// sum now and its total both fit (or the total is a real overflow), so every sum between them
    /// does, and so does each half's. Whatever the order of the adds, the store ends at the totals.
    /// <paramref name="adder"/> must leave the store unchanged when it refuses an add.
    /// </remarks>
    public static void Settle<TKey, TAdder>(List<(TKey Key, Int128 Weight)> deferred, ref TAdder adder)
        where TKey : notnull
        where TAdder : IWeightAdder<TKey>
    {
        if (!TrySettle(deferred, ref adder))
        {
            throw new OverflowException();
        }
    }

    /// <summary><see cref="Settle"/>, except that it returns false, with each key whose total
    /// doesn't fit left in <paramref name="deferred"/> as one add of its net, rather than throwing.</summary>
    public static bool TrySettle<TKey, TAdder>(List<(TKey Key, Int128 Weight)> deferred, ref TAdder adder)
        where TKey : notnull
        where TAdder : IWeightAdder<TKey>
    {
        var nets = new Dictionary<TKey, Int128>();
        var order = new List<TKey>();
        foreach (var (key, weight) in deferred)
        {
            if (!nets.TryGetValue(key, out var net))
            {
                order.Add(key);
            }

            nets[key] = net + weight;
        }

        deferred.Clear();
        foreach (var key in order)
        {
            var net = nets[key];
            if (net == 0)
            {
                continue;
            }

            // |sum| ≤ 2^63 and |sum + net| ≤ 2^63 bound |net| by 2^64, so each half is a long.
            if (Fits(net))
            {
                if (!adder.TryAdd(key, (long)net))
                {
                    deferred.Add((key, net));
                }

                continue;
            }

            var half = net / 2;
            if (!Fits(half) || !adder.TryAdd(key, (long)half))
            {
                deferred.Add((key, net));
                continue;
            }

            var rest = net - half;
            if (!Fits(rest) || !adder.TryAdd(key, (long)rest))
            {
                deferred.Add((key, rest)); // the first half is in
            }
        }

        return deferred.Count == 0;
    }
}

/// <summary>A store of per-key <c>long</c> sums that can refuse an add which would overflow,
/// unchanged (<see cref="ExactWeights.Settle"/>).</summary>
public interface IWeightAdder<TKey>
{
    /// <summary>Adds <paramref name="weight"/> to <paramref name="key"/>'s sum, or returns false
    /// and changes nothing if the sum would overflow.</summary>
    bool TryAdd(TKey key, long weight);
}
