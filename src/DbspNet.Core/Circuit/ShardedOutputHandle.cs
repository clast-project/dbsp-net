// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Circuit;

/// <summary>
/// A single output handle over a <see cref="ParallelCircuit"/>'s W replicas:
/// <see cref="Current"/> gathers the per-replica outputs into the one result a
/// single circuit would have produced.
/// </summary>
/// <remarks>
/// The gather is a Z-set sum. Because <c>Plus</c> is commutative and
/// associative the result is independent of the order the replicas are read, so
/// it is deterministic regardless of which worker finished first.
/// </remarks>
public sealed class ShardedOutputHandle<TKey, TWeight>
    where TKey : notnull
    where TWeight : struct, IZRing<TWeight>
{
    private readonly ExecutionShape _shape;
    private readonly OutputHandle<ZSet<TKey, TWeight>>[] _shards;

    internal ShardedOutputHandle(ExecutionShape shape, OutputHandle<ZSet<TKey, TWeight>>[] shards)
    {
        _shape = shape;
        _shards = shards;
    }

    /// <summary>The replica count <c>W</c> this output is gathered from.</summary>
    public int Workers => _shape.Workers;

    /// <summary>Each replica's output of the most recent step, not summed (tests: a row on the wrong worker does not change the sum).</summary>
    internal IReadOnlyList<ZSet<TKey, TWeight>> ShardCurrents
    {
        get
        {
            _shape.RequireWhole("read every worker's output");
            return [.. _shards.Select(static s => s.Current)];
        }
    }

    /// <summary>The output of this process's workers alone, in worker order: a group's share, which its cluster sums.</summary>
    internal IReadOnlyList<ZSet<TKey, TWeight>> LocalCurrents => [.. _shards.Select(static s => s.Current)];

    /// <summary>
    /// The gathered output of the most recent <see cref="ParallelCircuit.Step"/>:
    /// the Z-set sum of every replica's shard.
    /// </summary>
    public ZSet<TKey, TWeight> Current
    {
        get
        {
            _shape.RequireWhole("gather an output");

            // Every shard is already materialised, so Count is O(1) and the
            // total is known before the first insert — size once instead of
            // growing the backing from empty.
            var total = 0L;
            foreach (var shard in _shards)
            {
                total += shard.Current.Count;
            }

            var gathered = new ZSetBuilder<TKey, TWeight>((int)Math.Min(total, int.MaxValue));
            foreach (var shard in _shards)
            {
                gathered.AddRange(shard.Current);
            }

            return gathered.Build();
        }
    }
}
