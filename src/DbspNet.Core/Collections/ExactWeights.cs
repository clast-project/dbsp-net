// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Numerics;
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
    /// summed exactly on read). Each of the <paramref name="runs"/> frozen runs holds a long for the
    /// row, and the total must fit one too, so a rest past MAX + runs · 2^63 (or below
    /// MIN − runs · MAX) cannot come back in range: that is the overflow, raised here. A rest within
    /// the bound can still overflow; that is raised when the row is read. Each round takes a long's
    /// worth off the rest, so the rounds end.</summary>
    /// <param name="partial">The delta is one part of a sum (a bucket rebuilt from another process's
    /// runs): another part may bring any rest back in range, so none is an overflow here.</param>
    /// <returns>The piece to add now; the caller carries <paramref name="rest"/> minus it.</returns>
    internal static long Piece(Int128 rest, int runs, bool partial = false)
    {
        // The runs at their far end (MIN against a positive rest, MAX against a negative one), the
        // total at its near one: the bounds are asymmetric, as long's range is.
        var most = long.MaxValue + (Int128)runs * -(Int128)long.MinValue;
        var least = long.MinValue - (Int128)runs * long.MaxValue;
        if (!partial && (rest > most || rest < least))
        {
            throw new OverflowException();
        }

        return rest > 0 ? long.MaxValue : long.MinValue;
    }

    /// <summary>A row position (a count of the copies before it, ≥ 0) moved past <paramref name="weight"/>
    /// (&gt; 0) more copies, held at <see cref="long.MaxValue"/> once the true position reaches it (#55).
    /// Exact for any comparison with a long bound (a LIMIT, a rank cut): the true position is at
    /// least MAX exactly when this is MAX. A rank or row number computed from a held position
    /// with checked arithmetic overflows exactly when the true one doesn't fit.</summary>
    public static long Advance(long position, long weight) =>
        weight > long.MaxValue - position ? long.MaxValue : position + weight;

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
    /// deferred adds are summed exactly and their net is applied in long-sized pieces, at most three
    /// (|net| &lt; 2^64): the key's sum now and its total both fit (or the total is a real overflow),
    /// so every sum between them does, and a refused piece is a real overflow. Whatever the order of
    /// the adds, the store ends at the totals.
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
        // A deferred add can be a whole join product (|w| ≤ 2^126), so a few of them can sum past
        // Int128 while their net is small: a key whose sum would wrap is summed as a BigInteger.
        var nets = new Dictionary<TKey, Int128>();
        Dictionary<TKey, BigInteger>? wide = null;
        var order = new List<TKey>();
        foreach (var (key, weight) in deferred)
        {
            if (wide is not null && wide.TryGetValue(key, out var big))
            {
                wide[key] = big + (BigInteger)weight;
                continue;
            }

            if (!nets.TryGetValue(key, out var net))
            {
                order.Add(key);
            }

            var sum = net + weight;
            if (((net ^ sum) & (weight ^ sum)) < 0)
            {
                (wide ??= [])[key] = (BigInteger)net + (BigInteger)weight;
                continue;
            }

            nets[key] = sum;
        }

        deferred.Clear();
        foreach (var key in order)
        {
            Int128 net;
            if (wide is not null && wide.TryGetValue(key, out var big))
            {
                if (big > (BigInteger)Int128.MaxValue || big < (BigInteger)Int128.MinValue)
                {
                    // No long-held sum can bring a net past Int128 back in range: kept, in pieces that
                    // fit, for later adds to cancel (a carrying store) or as the overflow.
                    var piece = big.Sign > 0 ? Int128.MaxValue : Int128.MinValue;
                    while (big > (BigInteger)Int128.MaxValue || big < (BigInteger)Int128.MinValue)
                    {
                        deferred.Add((key, piece));
                        big -= (BigInteger)piece;
                    }

                    if (!big.IsZero)
                    {
                        deferred.Add((key, (Int128)big));
                    }

                    continue;
                }

                net = (Int128)big;
            }
            else
            {
                net = nets[key];
            }

            // Every sum between the key's sum now and its total fits when the total does, so each
            // piece is taken unless the total is a real overflow; |net| < 2^64 then, so at most three.
            while (net != 0)
            {
                var piece = net > long.MaxValue ? long.MaxValue : net < long.MinValue ? long.MinValue : (long)net;
                if (!adder.TryAdd(key, piece))
                {
                    deferred.Add((key, net)); // the pieces before it are in
                    break;
                }

                net -= piece;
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
