// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Operators.Stateful.Blocks;

/// <summary>
/// A key's group in a <see cref="BlockedIndexedTrace"/>, read without decoding it
/// (docs/design-flat-trace-state.md §3.5): the key's group in each managed level, and its entry
/// range in each run. Consolidated answers, as an aggregate's before-group needs:
/// <list type="bullet">
/// <item><see cref="WeightOf"/> — a dictionary probe per managed level; per run, a scan of the key's
/// entries comparing stored value hashes, then (on a match) the encoded value cell by cell;</item>
/// <item><see cref="SumWeights"/> — the stored weights;</item>
/// <item><see cref="IsEmpty"/> — the first entry whose net weight across levels is non-zero;</item>
/// <item>enumeration — decodes the group once (an aggregator that walks the whole group).</item>
/// </list>
/// </summary>
internal sealed class BlockedGroupView : IMultiset<StructuralRow, Z64>, ILazyGroup<StructuralRow>, IExactWeightSum
{
    private readonly StructuralRow _key;
    private readonly List<ZSet<StructuralRow, Z64>> _managed;
    private readonly List<(ITraceBlock Block, int From, int To)> _ranges;
    private readonly Func<IReadOnlyList<object?>, int>? _valueOrder;
    private ZSet<StructuralRow, Z64>? _decoded;

    /// <param name="valueOrder">The blocks' <see cref="ITraceBlockFormat.ValueOrder"/>.</param>
    internal BlockedGroupView(
        StructuralRow key, List<ZSet<StructuralRow, Z64>> managed, List<(ITraceBlock Block, int From, int To)> ranges,
        Func<IReadOnlyList<object?>, int>? valueOrder = null)
    {
        _valueOrder = valueOrder;
        _key = key;
        _managed = managed;
        _ranges = ranges;
    }

    public bool IsEmpty => _decoded is { } d ? d.IsEmpty : !AnyNonZero(null);

    /// <summary>Entries the group can hold, across levels, counted without decoding (an upper bound:
    /// a range may hold another key with the same hash, and entries in separate levels may cancel).</summary>
    public int EntryBound
    {
        get
        {
            var n = 0;
            foreach (var group in _managed)
            {
                n += group.Count;
            }

            foreach (var (_, from, to) in _ranges)
            {
                n += to - from;
            }

            return n;
        }
    }

    /// <inheritdoc/>
    public bool AnyNonZero(Func<StructuralRow, Z64>? adjust)
    {
        if (_decoded is { } decoded)
        {
            foreach (var (value, weight) in decoded)
            {
                if ((adjust is null ? 0 : (Int128)adjust(value).Value) + weight.Value != 0) // #49: exact, never raising
                {
                    return true;
                }
            }

            return false;
        }

        // Entry by entry (a block value decoded only when reached): the first value whose net
        // across levels, adjusted, is non-zero answers. A group cancelled everywhere scans to the end.
        foreach (var group in _managed)
        {
            foreach (var (value, _) in group)
            {
                if (NonZero(value))
                {
                    return true;
                }
            }
        }

        foreach (var (block, from, to) in _ranges)
        {
            for (var i = from; i < to; i++)
            {
                if (block.KeyEquals(i, _key) && NonZero(block.Value(i)))
                {
                    return true;
                }
            }
        }

        return false;

        bool NonZero(StructuralRow value)
        {
            // #49: exact, never raising: an emptiness test that raised would raise or not by the
            // order it visits the values in.
            return WeightOfExact(value) + (adjust is null ? 0 : (Int128)adjust(value).Value) != 0;
        }
    }

    public Z64 WeightOf(StructuralRow key) => ExactWeights.Narrow(WeightOfExact(key));

    /// <summary>A value's weight across the levels, exactly (#49).</summary>
    internal Int128 WeightOfExact(StructuralRow key)
    {
        ArgumentNullException.ThrowIfNull(key);
        if (_decoded is { } d)
        {
            return d.WeightOf(key).Value;
        }

        Int128 weight = 0; // #49: a value's weight across the levels, exact, narrowed once
        foreach (var group in _managed)
        {
            weight += group.WeightOf(key).Value;
        }

        var hash = _valueOrder is null ? key.GetHashCode() : _valueOrder(key);
        foreach (var (block, from, to) in _ranges)
        {
            // Vectorized: a large group is searched whole for each value that changes.
            var hashes = block.ValueHashes;
            for (var i = from; i < to; i++)
            {
                var next = hashes[i..to].IndexOf(hash);
                if (next < 0)
                {
                    break;
                }

                i += next;
                if (block.ValueEquals(i, key) && block.KeyEquals(i, _key))
                {
                    weight += block.Weight(i);
                }
            }
        }

        return weight;
    }

    public Z64 SumWeights() => ExactWeights.Narrow(SumWeightsExact());

    public Int128 SumWeightsExact()
    {
        Int128 sum = 0; // #49: exact across the levels
        foreach (var group in _managed)
        {
            sum += group.SumWeightsExact();
        }

        foreach (var (block, from, to) in _ranges)
        {
            for (var i = from; i < to; i++)
            {
                if (block.KeyEquals(i, _key))
                {
                    sum += block.Weight(i);
                }
            }
        }

        return sum;
    }

    /// <summary>The group decoded and consolidated (once).</summary>
    public ZSet<StructuralRow, Z64> Decoded()
    {
        if (_decoded is { } d)
        {
            return d;
        }

        var builder = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var group in _managed)
        {
            foreach (var (value, weight) in group)
            {
                builder.Add(value, weight);
            }
        }

        foreach (var (block, from, to) in _ranges)
        {
            for (var i = from; i < to; i++)
            {
                if (block.KeyEquals(i, _key))
                {
                    builder.Add(block.Value(i), new Z64(block.Weight(i)));
                }
            }
        }

        return _decoded = builder.Build();
    }

    public IEnumerator<KeyValuePair<StructuralRow, Z64>> GetEnumerator() => Decoded().GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
