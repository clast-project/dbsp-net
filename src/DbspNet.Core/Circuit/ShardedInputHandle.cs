// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Circuit;

/// <summary>
/// A single input handle over a <see cref="ParallelCircuit"/>'s W replicas: on
/// <see cref="Push"/> it splits a Z-set by <c>partition(key) % W</c> and delivers
/// each shard to the matching replica's <see cref="InputHandle{T}"/>. The host
/// pushes one logical input; the driver shards it.
/// </summary>
/// <remarks>
/// The partition may be any deterministic function — even round-robin —
/// because correctness is independent of <c>W</c>: a downstream
/// <c>exchange</c> re-shards by whatever key a key-sensitive operator needs.
/// Per-tick accumulation is the replica handles' own merge function (e.g.
/// <c>Plus</c>): two pushes before a step are merged per shard, exactly as a
/// single circuit would merge them.
/// </remarks>
public sealed class ShardedInputHandle<TKey, TWeight>
    where TKey : notnull
    where TWeight : struct, IZRing<TWeight>
{
    private readonly ExecutionShape _shape;
    private readonly InputHandle<ZSet<TKey, TWeight>>[] _shards;
    private readonly Func<TKey, int> _partition;
    private readonly Lock _counting = new();
    private TWeight _split = TWeight.Zero; // in a group of a cluster only, as the next
    private TWeight _kept = TWeight.Zero;

    internal ShardedInputHandle(ExecutionShape shape, InputHandle<ZSet<TKey, TWeight>>[] shards, Func<TKey, int> partition)
    {
        _shape = shape;
        _shards = shards;
        _partition = partition;
    }

    /// <summary>The replica count <c>W</c> this input is split across.</summary>
    public int Workers => _shape.Workers;

    /// <summary>The workers in this process: how many threads to split a large input over.</summary>
    internal int LocalWorkers => _shape.LocalWorkers;

    /// <summary>Of a group of a cluster, since it started: the weights, added up, of the rows that were split over all workers, and of those that this group's workers were given. Every group splits the same rows
    /// the same way, so the second sums add up to the first. Weights and not rows, since equal rows may or may not have been made one by then: that depends on how many are pushed at once, and on the group's workers.</summary>
    internal (TWeight Split, TWeight Kept) Counts
    {
        get
        {
            lock (_counting)
            {
                return (_split, _kept);
            }
        }
    }

    private void Count(ZSet<TKey, TWeight> delta, bool kept)
    {
        if (_shape.Cluster is null)
        {
            return;
        }

        var sum = TWeight.Zero;
        foreach (var (_, weight) in delta)
        {
            sum = TWeight.Add(sum, weight);
        }

        lock (_counting)
        {
            if (kept)
            {
                _kept = TWeight.Add(_kept, sum);
            }
            else
            {
                _split = TWeight.Add(_split, sum);
            }
        }
    }

    /// <summary>Throw unless every worker gets its rows: here, or in another group of the cluster, which is given the same push
    /// and queues its own share. An input that checks its rows first asks before it does: a row the check rejects
    /// never reaches <see cref="Push"/>.</summary>
    internal void RequireReachable() => _shape.RequireReachable("push an input");

    /// <summary>Drop every value queued on any replica since the last step
    /// (<see cref="InputHandle{T}.Discard"/>).</summary>
    internal void Discard()
    {
        foreach (var shard in _shards)
        {
            shard.Discard();
        }
    }

    /// <summary>
    /// Split <paramref name="delta"/> by <c>partition(key) % W</c> and queue each
    /// shard on its replica for the next <see cref="ParallelCircuit.Step"/>.
    /// </summary>
    public void Push(ZSet<TKey, TWeight> delta)
    {
        ArgumentNullException.ThrowIfNull(delta);
        RequireReachable();
        var workers = _shape.Workers;
        if (workers == 1)
        {
            _shards[0].Push(delta);
            Count(delta, kept: false);
            Count(delta, kept: true);
            return;
        }

        // A hash split sends ~delta/W rows to each bucket; size to that rather
        // than growing all W backings from empty every push. Skew costs a
        // resize on the heavy bucket, which is what growing from empty already
        // paid on every bucket.
        var perBucket = (delta.Count / workers) + 1;
        var buckets = new ZSetBuilder<TKey, TWeight>?[workers]; // null: another group queues that worker's rows
        for (var i = 0; i < _shards.Length; i++)
        {
            buckets[_shape.GlobalId(i)] = new ZSetBuilder<TKey, TWeight>(perBucket);
        }

        foreach (var (key, weight) in delta)
        {
            // Non-negative modulo: partition() may return a negative hash.
            var j = ((_partition(key) % workers) + workers) % workers;
            buckets[j]?.Add(key, weight);
        }

        Count(delta, kept: false);
        for (var i = 0; i < _shards.Length; i++)
        {
            var shard = buckets[_shape.GlobalId(i)]!.Build();
            if (!shard.IsEmpty)
            {
                Count(shard, kept: true);
                _shards[i].Push(shard);
            }
        }
    }

    /// <summary>Below this many rows <see cref="PushRows"/> splits on the calling thread.</summary>
    public const int ParallelSplitThreshold = 16_384;

    /// <summary>
    /// Split the rows <c>keys[0..count)</c> (weights alongside) by
    /// <c>partition(key) % W</c> and queue each shard on its replica — the same
    /// shards <see cref="Push"/> would queue for those rows built into one Z-set,
    /// without building it: equal keys share a partition, so each bucket merges its
    /// own duplicates. Large inputs split across up to <c>W</c> threads: one pass
    /// over row ranges computes every row's partition, then one thread per replica
    /// builds that replica's bucket from its rows in input order.
    /// </summary>
    public void PushRows(TKey[] keys, TWeight[] weights, int count)
    {
        ArgumentNullException.ThrowIfNull(keys);
        ArgumentNullException.ThrowIfNull(weights);
        if (count > keys.Length || count > weights.Length)
        {
            throw new ArgumentOutOfRangeException(nameof(count));
        }

        RequireReachable();
        var workers = _shape.Workers;
        if (workers == 1 || count < ParallelSplitThreshold)
        {
            var b = new ZSetBuilder<TKey, TWeight>(count);
            for (var i = 0; i < count; i++)
            {
                b.Add(keys[i], weights[i]);
            }

            Push(b.Build());
            return;
        }

        var target = new int[count];
        var options = new ParallelOptions { MaxDegreeOfParallelism = _shape.LocalWorkers };
        Parallel.ForEach(
            System.Collections.Concurrent.Partitioner.Create(0, count, Math.Max(4096, count / (workers * 4))),
            options,
            range =>
            {
                for (var i = range.Item1; i < range.Item2; i++)
                {
                    target[i] = ((_partition(keys[i]) % workers) + workers) % workers;
                }
            });

        if (_shape.Cluster is not null)
        {
            lock (_counting)
            {
                for (var i = 0; i < count; i++)
                {
                    _split = TWeight.Add(_split, weights[i]);
                }
            }
        }

        var perBucket = (count / workers) + 1;
        Parallel.For(0, _shards.Length, options, local =>
        {
            var j = _shape.GlobalId(local);
            var b = new ZSetBuilder<TKey, TWeight>(perBucket);
            for (var i = 0; i < count; i++)
            {
                if (target[i] == j)
                {
                    b.Add(keys[i], weights[i]);
                }
            }

            var shard = b.Build();
            if (!shard.IsEmpty)
            {
                Count(shard, kept: true);
                _shards[local].Push(shard);
            }
        });
    }
}
