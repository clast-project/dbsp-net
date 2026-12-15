// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using DbspNet.Core.Algebra;

namespace DbspNet.Core.Collections;

/// <summary>
/// Efficient incremental builder for <see cref="ZSet{TKey,TWeight}"/>. All
/// ZSet mutation flows through this type so the zero-weight-never-stored
/// invariant can be enforced in exactly one place.
/// </summary>
public sealed class ZSetBuilder<TKey, TWeight>
    where TKey : notnull
    where TWeight : struct, IZRing<TWeight>
{
    // A Dictionary, or a ChunkedMap (the default; DBSPNET_ZSET_MAP=dictionary opts out) (docs/design-chunked-deltas.md);
    // null after Build(). One field either way, so the builder is no bigger than before — a
    // second field cost w1profile up to 3 B/ev.
    private object? _store;

    private ChunkedMap<TKey, TWeight>? _chunked =>
        _store is not null && _store.GetType() == typeof(ChunkedMap<TKey, TWeight>)
            ? System.Runtime.CompilerServices.Unsafe.As<ChunkedMap<TKey, TWeight>>(_store)
            : null;

    public ZSetBuilder()
    {
        _store = new ChunkedMap<TKey, TWeight>();
    }

    /// <summary>
    /// Creates a builder whose backing dictionary is pre-sized to
    /// <paramref name="capacity"/> entries. Capacity is a pure allocation hint —
    /// the built Z-set is identical to one from the parameterless ctor — but it
    /// lets an operator that knows its delta's size avoid the dictionary-resize
    /// churn that growing from empty pays (~3× the steady backing at large deltas;
    /// docs/design-row-representation.md §16.7). A negative capacity is treated as
    /// zero (grow from empty).
    /// </summary>
    public ZSetBuilder(int capacity)
    {
        _store = new ChunkedMap<TKey, TWeight>(capacity > 0 ? capacity : 0);
    }

    internal ZSetBuilder(Dictionary<TKey, TWeight> entries)
    {
        _store = entries;
    }

    internal ZSetBuilder(ChunkedMap<TKey, TWeight> entries)
    {
        _store = entries;
    }

    // A builder that can freeze what it holds into block runs (docs/design-bounded-memory.md §5.14).
    internal ZSetBuilder(ZSetSpillingStore<TKey, TWeight> spilling)
    {
        _store = spilling;
    }

    // The spilling store, or null; tested only after the chunked map (the default) misses.
    private ZSetSpillingStore<TKey, TWeight>? Spilling => _store as ZSetSpillingStore<TKey, TWeight>;

    /// <summary>Whether this builder freezes into block runs past a threshold (§5.14): its memory is
    /// bounded by the threshold, not by what is added.</summary>
    internal bool IsSpilling => _store is ZSetSpillingStore<TKey, TWeight>;

    /// <summary>Entries held: exact in memory; for a builder that has frozen part of its entries
    /// into blocks, an upper bound (entries in separate chunks can cancel).</summary>
    public int Count => _chunked?.Count ?? Spilling?.Count ?? Entries.Count;

    private Dictionary<TKey, TWeight> Entries =>
        _store is null
            ? throw new InvalidOperationException("ZSetBuilder used after Build().")
            : System.Runtime.CompilerServices.Unsafe.As<Dictionary<TKey, TWeight>>(_store);

    /// <summary>
    /// Adds <paramref name="weight"/> to the weight of <paramref name="key"/>.
    /// If the resulting weight is zero, removes the key entirely.
    /// </summary>
    /// <remarks>#49: projection gives distinct rows one key, so a delta's adds to a key can cross
    /// ±2^63 when the key's total doesn't (<c>MAX, +1, −1</c>). A <see cref="Z64"/> add that would
    /// overflow is set aside, the map unchanged, and retried when the builder is built, in an order
    /// none overflows (<see cref="ExactWeights.Settle"/>): the built weight is the total, or one
    /// <see cref="OverflowException"/> if the total doesn't fit, whatever the order of the adds.</remarks>
    public void Add(TKey key, TWeight weight)
    {
        if (TWeight.IsZero(weight))
        {
            return;
        }

        // The shape of the plain add, with the overflow case out of line (Refuse): a larger body
        // here changed tiered-PGO inlining in the join and aggregate loops (#49, q4).
        if (_chunked is { } m)
        {
            if (m.TryGetValue(key, out var had))
            {
                if (!TryCombine(had, weight, out var total))
                {
                    Refuse(_store!, key, weight);
                    return;
                }

                if (TWeight.IsZero(total))
                {
                    m.Remove(key);
                }
                else
                {
                    m[key] = total;
                }
            }
            else
            {
                m[key] = weight;
            }

            return;
        }

        if (Spilling is { } spilling)
        {
            spilling.Add(key, weight);
            return;
        }

        var d = Entries;
        if (d.TryGetValue(key, out var existing))
        {
            if (!TryCombine(existing, weight, out var sum))
            {
                Refuse(_store!, key, weight);
                return;
            }

            if (TWeight.IsZero(sum))
            {
                d.Remove(key);
            }
            else
            {
                d[key] = sum;
            }
        }
        else
        {
            d[key] = weight;
        }
    }

    // The add, for settling refused adds: false, changing nothing, if a Z64 sum would overflow.
    private bool TryAddCore(TKey key, TWeight weight)
    {
        if (_chunked is { } m)
        {
            if (m.TryGetValue(key, out var had))
            {
                if (!TryCombine(had, weight, out var total))
                {
                    return false;
                }

                if (TWeight.IsZero(total))
                {
                    m.Remove(key);
                }
                else
                {
                    m[key] = total;
                }
            }
            else
            {
                m[key] = weight;
            }

            return true;
        }

        if (Spilling is { } spilling)
        {
            spilling.Add(key, weight);
            return true;
        }

        var d = Entries;
        if (d.TryGetValue(key, out var existing))
        {
            if (!TryCombine(existing, weight, out var sum))
            {
                return false;
            }

            if (TWeight.IsZero(sum))
            {
                d.Remove(key);
            }
            else
            {
                d[key] = sum;
            }
        }
        else
        {
            d[key] = weight;
        }

        return true;
    }

    // a + b; for Z64, false instead of an overflow (#49). Other rings add as they define.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryCombine(TWeight a, TWeight b, out TWeight sum)
    {
        if (typeof(TWeight) == typeof(Z64))
        {
            var ok = ExactWeights.TryAdd(Unsafe.As<TWeight, Z64>(ref a).Value, Unsafe.As<TWeight, Z64>(ref b).Value, out var s);
            var z = new Z64(s);
            sum = Unsafe.As<Z64, TWeight>(ref z);
            return ok;
        }

        sum = TWeight.Add(a, b);
        return true;
    }

    // Adds set aside (#49), by the store they were refused by. A side table rather than a field:
    // a builder is one field (see _store), and an add is refused only at weights near 2^63, so the
    // builds pay one static read (s_pending) unless some builder holds a refused add.
    private static readonly ConditionalWeakTable<object, List<(TKey Key, Int128 Weight)>> s_refused = new();
    private static int s_pending;

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void Refuse(object store, TKey key, TWeight weight)
    {
        if (!s_refused.TryGetValue(store, out var list))
        {
            list = [];
            s_refused.Add(store, list);
            Interlocked.Increment(ref s_pending);
        }

        list.Add((key, Unsafe.As<TWeight, Z64>(ref weight).Value));
    }

    /// <summary>Adds <paramref name="a"/>·<paramref name="b"/> (a join pair's weight): for Z64
    /// weights the product is exact, so a product that doesn't fit a long is set aside, as an add
    /// that overflows is, and only a key whose total doesn't fit is an overflow (#49).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void AddProduct(TKey key, TWeight a, TWeight b)
    {
        if (typeof(TWeight) == typeof(Z64))
        {
            var x = Unsafe.As<TWeight, Z64>(ref a).Value;
            var y = Unsafe.As<TWeight, Z64>(ref b).Value;

            // Weights within ±2^31 (nearly every pair: weights are ±1 except under signed inputs) have
            // a product that fits a long; the rest take the exact path, out of line.
            if ((ulong)(x + 0x8000_0000L) <= uint.MaxValue && (ulong)(y + 0x8000_0000L) <= uint.MaxValue)
            {
                var z = new Z64(x * y);
                Add(key, Unsafe.As<Z64, TWeight>(ref z));
                return;
            }

            AddWideProduct(key, x, y);
            return;
        }

        Add(key, TWeight.Multiply(a, b));
    }

    // AddProduct past ±2^31: the product exact (Math.BigMul), set aside if it doesn't fit a long.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void AddWideProduct(TKey key, long x, long y)
    {
        var high = Math.BigMul(x, y, out long low);
        if (high == low >> 63)
        {
            var z = new Z64(low);
            Add(key, Unsafe.As<Z64, TWeight>(ref z));
        }
        else
        {
            AddExact(key, (Int128)x * y);
        }
    }

    /// <summary>Adds a Z64 weight given exactly (a weight product, a carried net): one that doesn't
    /// fit a long is set aside, as an add that overflows is, and the build settles it (#49).</summary>
    internal void AddExact(TKey key, Int128 weight)
    {
        if (typeof(TWeight) != typeof(Z64))
        {
            throw new NotSupportedException("An exact weight needs Z64 weights.");
        }

        if (weight >= long.MinValue && weight <= long.MaxValue)
        {
            var z = new Z64((long)weight);
            Add(key, Unsafe.As<Z64, TWeight>(ref z));
            return;
        }

        if (Spilling is { } spilling)
        {
            spilling.AddExact(key, weight);
            return;
        }

        RefuseExact(_store!, key, weight);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void RefuseExact(object store, TKey key, Int128 weight)
    {
        if (!s_refused.TryGetValue(store, out var list))
        {
            list = [];
            s_refused.Add(store, list);
            Interlocked.Increment(ref s_pending);
        }

        list.Add((key, weight));
    }

    /// <summary>How many adds this builder holds set aside (#49): entries a spilling store counts
    /// against its chunk's budget, since <see cref="Count"/> doesn't see them.</summary>
    internal int RefusedCount =>
        Volatile.Read(ref s_pending) == 0 || _store is null || !s_refused.TryGetValue(_store, out var list) ? 0 : list.Count;

    // The adds refused into store, removed from the table; null if none.
    private static List<(TKey Key, Int128 Weight)>? TakeRefused(object? store)
    {
        if (Volatile.Read(ref s_pending) == 0 || store is null || !s_refused.TryGetValue(store, out var list))
        {
            return null;
        }

        s_refused.Remove(store);
        Interlocked.Decrement(ref s_pending);
        return list;
    }

    // Applies the refused adds; with carry, returns those whose key's total doesn't fit here (the
    // spilling store moves them into its next chunk); without, throws for them.
    private List<(TKey Key, Int128 Weight)>? SettleRefused(bool carry)
    {
        if (TakeRefused(_store) is not { } refused)
        {
            return null;
        }

        var adder = new Adder(this);
        if (ExactWeights.TrySettle(refused, ref adder))
        {
            return null;
        }

        return carry ? refused : throw new OverflowException();
    }

    private readonly struct Adder(ZSetBuilder<TKey, TWeight> builder) : IWeightAdder<TKey>
    {
        public bool TryAdd(TKey key, long weight)
        {
            var z = new Z64(weight);
            return builder.TryAddCore(key, Unsafe.As<Z64, TWeight>(ref z));
        }
    }

    public void AddRange(IEnumerable<KeyValuePair<TKey, TWeight>> entries)
    {
        ArgumentNullException.ThrowIfNull(entries);
        foreach (var (k, w) in entries)
        {
            Add(k, w);
        }
    }

    public ZSet<TKey, TWeight> Build() => BuildCore(carry: false, out _);

    /// <summary><see cref="Build"/>, except that the adds whose key's total doesn't fit in this
    /// builder are returned rather than raised: a spilling store's chunk is part of a delta, so the
    /// rest of the delta, in later chunks, may still bring the key back in range (#49).</summary>
    internal ZSet<TKey, TWeight> BuildCarrying(out List<(TKey Key, Int128 Weight)>? carried) => BuildCore(carry: true, out carried);

    private ZSet<TKey, TWeight> BuildCore(bool carry, out List<(TKey Key, Int128 Weight)>? carried)
    {
        carried = Spilling is null ? SettleRefused(carry) : null;
        if (_chunked is { } m)
        {
            _store = null; // prevent reuse
            return m.Count == 0 ? ZSet<TKey, TWeight>.Empty : new ZSet<TKey, TWeight>(m);
        }

        if (Spilling is { } s)
        {
            _store = null; // prevent reuse
            return s.Build();
        }

        var d = Entries;
        _store = null; // prevent reuse
        if (d.Count == 0)
        {
            return ZSet<TKey, TWeight>.Empty;
        }

        return new ZSet<TKey, TWeight>(d);
    }

    /// <summary>
    /// Clears the backing dictionary, keeping its grown capacity, so this builder
    /// can be refilled and <see cref="BuildShared"/> again on the next tick without
    /// reallocating — the cross-tick delta pooling of
    /// docs/design-row-representation.md §16.7/§20. Use only on a builder whose last
    /// <see cref="BuildShared"/> output is dead (no <c>z⁻¹</c> or external consumer
    /// retains it across ticks); for the owning-handoff path use <see cref="Build"/>.
    /// </summary>
    public void Reset()
    {
        TakeRefused(_store);
        if (_chunked is { } m)
        {
            m.Clear();
        }
        else if (Spilling is { } s)
        {
            s.Reset();
        }
        else
        {
            Entries.Clear();
        }
    }

    /// <summary>
    /// Wraps the backing dictionary in a Z-set <b>without</b> transferring ownership
    /// — the builder keeps the dictionary so <see cref="Reset"/> can reclaim it next
    /// tick. The returned Z-set therefore <b>shares</b> the builder's dictionary and
    /// is invalidated by the next <see cref="Reset"/>; the caller guarantees it is
    /// dead by then (the §20 dead-after-tick / no-<c>z⁻¹</c> edge constraint).
    /// </summary>
    public ZSet<TKey, TWeight> BuildShared()
    {
        if (Spilling is null)
        {
            SettleRefused(carry: false);
        }

        if (_chunked is { } m)
        {
            return new(m);
        }

        if (Spilling is { } s)
        {
            // Built sets own their storage; the store starts over for the next tick.
            var built = s.Build();
            s.Reset();
            return built;
        }

        return new(Entries);
    }
}

internal static class ZSetBuilder
{
    public static ZSetBuilder<TKey, TWeight> From<TKey, TWeight>(IReadOnlyDictionary<TKey, TWeight> source)
        where TKey : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        var d = new Dictionary<TKey, TWeight>(capacity: source.Count);
        foreach (var (k, w) in source)
        {
            d[k] = w;
        }

        return new ZSetBuilder<TKey, TWeight>(d);
    }
}
