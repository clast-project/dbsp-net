// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Sql.Compiler;

/// <summary>A composite's state for one key: each aggregate's, and the group's total weight, which decides whether there is
/// a result at all. Kept, since adding it up reads the whole group.</summary>
/// <remarks>There is one per group, so up to eight aggregates' states lie in the object itself: it is as large as an array
/// of them.</remarks>
internal abstract class CompositeState
{
    // Where the state comes from a snapshot and after a sum that was no weight. A group of just this weight is read each time.
    private const long Unknown = long.MinValue;

    private long _weight = Unknown;

    /// <summary>Each aggregate's own state.</summary>
    public abstract Span<object?> Slots { get; }

    /// <summary>The state of a group nothing is known of yet.</summary>
    public static CompositeState Create(int aggregates) => aggregates switch
    {
        1 => new Of1(),
        2 => new Of2(),
        3 => new Of3(),
        4 => new Of4(),
        5 => new Of5(),
        6 => new Of6(),
        7 => new Of7(),
        8 => new Of8(),
        _ => new OfMany(aggregates),
    };

    /// <summary>Whether the group's weights sum to zero once <paramref name="delta"/> is in it.</summary>
    /// <exception cref="OverflowException">The sum is no weight.</exception>
    public bool IsZeroAfter<T>(ZSet<T, Z64> delta, IMultiset<T, Z64> after)
        where T : notnull
    {
        var sum = _weight != Unknown ? _weight + delta.SumWeightsExact() : ExactWeights.Sum(after);
        _weight = Unknown;
        _weight = ExactWeights.Narrow(sum).Value;
        return _weight == 0;
    }

    private sealed class Of1 : CompositeState
    {
        private Slots1 _slots;

        public override Span<object?> Slots => _slots;
    }

    private sealed class Of2 : CompositeState
    {
        private Slots2 _slots;

        public override Span<object?> Slots => _slots;
    }

    private sealed class Of3 : CompositeState
    {
        private Slots3 _slots;

        public override Span<object?> Slots => _slots;
    }

    private sealed class Of4 : CompositeState
    {
        private Slots4 _slots;

        public override Span<object?> Slots => _slots;
    }

    private sealed class Of5 : CompositeState
    {
        private Slots5 _slots;

        public override Span<object?> Slots => _slots;
    }

    private sealed class Of6 : CompositeState
    {
        private Slots6 _slots;

        public override Span<object?> Slots => _slots;
    }

    private sealed class Of7 : CompositeState
    {
        private Slots7 _slots;

        public override Span<object?> Slots => _slots;
    }

    private sealed class Of8 : CompositeState
    {
        private Slots8 _slots;

        public override Span<object?> Slots => _slots;
    }

    private sealed class OfMany(int aggregates) : CompositeState
    {
        private readonly object?[] _slots = new object?[aggregates];

        public override Span<object?> Slots => _slots;
    }

    [InlineArray(1)]
    private struct Slots1
    {
        private object? _first;
    }

    [InlineArray(2)]
    private struct Slots2
    {
        private object? _first;
    }

    [InlineArray(3)]
    private struct Slots3
    {
        private object? _first;
    }

    [InlineArray(4)]
    private struct Slots4
    {
        private object? _first;
    }

    [InlineArray(5)]
    private struct Slots5
    {
        private object? _first;
    }

    [InlineArray(6)]
    private struct Slots6
    {
        private object? _first;
    }

    [InlineArray(7)]
    private struct Slots7
    {
        private object? _first;
    }

    [InlineArray(8)]
    private struct Slots8
    {
        private object? _first;
    }
}
