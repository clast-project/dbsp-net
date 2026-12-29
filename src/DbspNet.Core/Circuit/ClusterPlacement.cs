// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>Which group of a cluster hosts which workers (docs/design-distributed.md, D7). A group is what one process will
/// be. Every group holds the same placement (D13).</summary>
internal sealed class ClusterPlacement
{
    private readonly int[][] _groups;
    private readonly int[] _groupOf;

    /// <param name="groups">Each group's workers, by global id, ascending. Together they are <c>[0, W)</c>.</param>
    internal ClusterPlacement(params int[][] groups)
    {
        ArgumentNullException.ThrowIfNull(groups);
        _groups = [.. groups.Select(g => (int[])g.Clone())];
        _groupOf = new int[_groups.Sum(g => g.Length)];
        Array.Fill(_groupOf, -1);
        if (_groups.Length == 0)
        {
            throw new ArgumentException("a cluster has at least one group", nameof(groups));
        }

        for (var g = 0; g < _groups.Length; g++)
        {
            _ = ExecutionShape.Partial(Math.Max(1, _groupOf.Length), _groups[g]); // checks the ids and their order
            foreach (var worker in _groups[g])
            {
                if (_groupOf[worker] >= 0)
                {
                    throw new ArgumentException($"worker {worker} is in groups {_groupOf[worker]} and {g}", nameof(groups));
                }

                _groupOf[worker] = g;
            }
        }
    }

    /// <summary>The global worker count.</summary>
    internal int Workers => _groupOf.Length;

    internal int Groups => _groups.Length;

    internal int GroupOf(int worker) => _groupOf[worker];

    internal ReadOnlySpan<int> WorkersOf(int group) => _groups[group];

    /// <summary>The shape of <paramref name="group"/>'s circuit, whose exchanges <paramref name="exchanges"/> makes.</summary>
    internal ExecutionShape Shape(int group, Func<IExchangeFactory> exchanges) =>
        ExecutionShape.Partial(Workers, _groups[group]).InCluster(this, group, exchanges);

    public override string ToString() => string.Join(" ", _groups.Select(g => $"[{string.Join(",", g)}]"));
}
