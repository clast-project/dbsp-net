// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Sql.Compiler;

/// <summary>A composite's state for one key: each aggregate's, and the group's total weight, which decides whether there is
/// a result at all. Kept, since adding it up reads the whole group.</summary>
internal sealed class CompositeState(int aggregates)
{
    private long _weight;
    private bool _known; // not where the state comes from a snapshot, nor after a sum that was no weight

    /// <summary>Each aggregate's own state.</summary>
    public object?[] Slots { get; } = new object?[aggregates];

    /// <summary>Whether the group's weights sum to zero once <paramref name="delta"/> is in it.</summary>
    /// <exception cref="OverflowException">The sum is no weight.</exception>
    public bool IsZeroAfter<T>(ZSet<T, Z64> delta, IMultiset<T, Z64> after)
        where T : notnull
    {
        var sum = _known ? _weight + delta.SumWeightsExact() : ExactWeights.Sum(after);
        _known = false;
        _weight = ExactWeights.Narrow(sum).Value;
        _known = true;
        return _weight == 0;
    }
}
