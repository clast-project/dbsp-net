// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Circuit.Operators;

/// <summary>
/// A fused all-to-all shuffle + re-index: re-partitions a sharded Z-set stream
/// by <c>hash(key) % W</c> (so every row for a given key is co-located on one
/// worker) and, in the same pass, groups the gathered rows by that key into an
/// <see cref="IndexedZSet{TKey,TRow,TWeight}"/> ready for a join / aggregate.
/// </summary>
/// <remarks>
/// Equivalent to an <see cref="ExchangeOp{TKey,TWeight}"/> immediately followed
/// by a <c>GroupProject(keyOf, identity)</c>, but it skips the intermediate flat
/// Z-set: the plain exchange's gather builds a <see cref="ZSet{TRow,TWeight}"/>
/// (hashing every full row) only for the re-index to immediately rebuild it as an
/// indexed Z-set (hashing every full row again). Building the index directly at
/// the gather hashes each full row once instead of twice and never allocates the
/// throwaway flat Z-set. Coordination is identical to <see cref="ExchangeOp{TKey,
/// TWeight}"/> — see <see cref="ExchangePort{TBatch}"/> for the contract.
/// </remarks>
internal sealed class ExchangeIndexOp<TKey, TRow, TWeight> : IOperator
    where TKey : notnull
    where TRow : notnull
    where TWeight : struct, IZRing<TWeight>
{
    private readonly Stream<ZSet<TRow, TWeight>> _input;
    private readonly Stream<IndexedZSet<TKey, TRow, TWeight>> _output;
    private readonly Func<TRow, int> _partition;
    private readonly Func<TRow, TKey> _keyOf;
    private readonly StructuralKeyColumns? _probe;
    private readonly ExchangePort<IReadOnlyList<KeyValuePair<TRow, TWeight>>> _port;
    private readonly int _slot; // this worker's StepProfiler slot

    internal ExchangeIndexOp(
        Stream<ZSet<TRow, TWeight>> input,
        Stream<IndexedZSet<TKey, TRow, TWeight>> output,
        Func<TRow, int> partition,
        Func<TRow, TKey> keyOf,
        ExchangePort<IReadOnlyList<KeyValuePair<TRow, TWeight>>> port)
    {
        _input = input;
        _output = output;
        _partition = partition;
        _keyOf = keyOf;
        _probe = IndexedZSetBuilder<TKey, TRow, TWeight>.ProbeFor(keyOf);
        _port = port;
        _slot = port.Worker.LocalIndex;
    }

    public void Step()
    {
        var workers = _port.Workers;
        var profile = StepProfiler.Active;
        var t0 = profile ? System.Diagnostics.Stopwatch.GetTimestamp() : 0L;
        var mark = profile ? StepProfiler.PhaseMark.Now() : default;

        // Split this shard's rows into one append-only bucket per destination —
        // the input is a Z-set so its keys are distinct, so a bucket never
        // merges (see ExchangeOp). Buckets are allocated lazily; an empty one
        // is not sent.
        var buckets = new IReadOnlyList<KeyValuePair<TRow, TWeight>>?[workers];
        long splitRows = 0;
        if (_input.Current.IsExternal
            && ExchangeBuckets.SplitGrouping(_input.Current, buckets, _partition, _keyOf, _output.DeltaFormat, _port.HeldBuckets) is { } grouped)
        {
            // Keyed and grouped here, where each row is decoded anyway: the gather unions the grouped
            // runs instead of decoding every row again to key it (docs/design-bounded-memory.md §5.41).
            splitRows = grouped;
        }
        else if (_input.Current.IsExternal)
        {
            // A block-backed input (docs/design-bounded-memory.md §5.32): listing its rows would
            // materialize all of them at once, so split into one spilling builder per destination.
            splitRows = ExchangeBuckets.SplitSpilling(_input.Current, buckets, _partition, _port.HeldBuckets);
        }
        else
        {
            foreach (var kv in _input.Current)
            {
                // Non-negative modulo: partition() may return a negative hash.
                var j = ((_partition(kv.Key) % workers) + workers) % workers;
                ExchangeBuckets.Add(ref buckets[j], kv);
                splitRows++;
            }
        }

        ExchangeBuckets.Send(_port, buckets);

        if (profile)
        {
            var t1 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordSplit(_slot, t1 - t0, splitRows);
            StepProfiler.RecordPhase(StepProfiler.XPhase.Split, ref mark);
            t0 = t1;
        }

        _port.Await();

        if (profile)
        {
            var t2 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordWait(_slot, t2 - t0);
            StepProfiler.RecordPhase(StepProfiler.XPhase.Wait, ref mark);
            t0 = t2;
        }

        // Gather our column straight into the indexed form. Building the index
        // here (rather than a flat Z-set re-indexed downstream) is the whole
        // point: each full row is hashed once. The builder accumulates weight
        // per (key, row) and drops zeros, so the same row arriving from two
        // source workers (a column-dropping map upstream) merges correctly.
        // With the consumer's block format (D4) the index spills past the step threshold like the
        // single-worker GroupProject does (§5.32): at W=12 a skewed key lands most of a large delta here.
        long gatherRows = 0;
        var column = _port.ReceiveAll();

        if (ExchangeBuckets.GatherGrouped(column, _keyOf, _output.DeltaFormat, out gatherRows) is { } union)
        {
            _output.SetCurrent(union);
            if (profile)
            {
                StepProfiler.RecordGather(_slot, System.Diagnostics.Stopwatch.GetTimestamp() - t0, gatherRows);
                StepProfiler.RecordPhase(StepProfiler.XPhase.Gather, ref mark);
            }

            return;
        }

        var indexed = DbspNet.Core.Operators.Stateful.Blocks.DeltaSpillGroups.For<TKey, TRow, TWeight>(_output.DeltaFormat);
        for (var i = 0; i < column.Length; i++)
        {
            var bucket = column[i];
            column[i] = null; // released once read, as before
            if (bucket is GroupedBucket<TKey, TRow, TWeight> managed)
            {
                // A grouped split's bucket kept managed: every bucket of this column was small, so
                // GatherGrouped had nothing block backed to union (it is not a list for Items).
                foreach (var (key, group) in managed.Set)
                {
                    foreach (var (row, weight) in group)
                    {
                        indexed.Add(key, row, weight);
                        gatherRows++;
                    }
                }
            }
            else if (bucket is ExchangeBuckets.SetBucket<TRow, TWeight> set)
            {
                foreach (var (row, weight) in set.Set)
                {
                    indexed.AddKeyed(_probe, _keyOf, row, row, weight);
                    gatherRows++;
                }
            }
            else if (bucket is not null)
            {
                foreach (var (row, weight) in ExchangeBuckets.Items(bucket))
                {
                    indexed.AddKeyed(_probe, _keyOf, row, row, weight);
                    gatherRows++;
                }
            }
        }

        var build = profile ? StepProfiler.PhaseMark.Now() : default;
        _output.SetCurrent(indexed.Build());

        if (profile)
        {
            StepProfiler.RecordPhase(StepProfiler.XPhase.Build, ref build);
            var t3 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordGather(_slot, t3 - t0, gatherRows);
            StepProfiler.RecordPhase(StepProfiler.XPhase.Gather, ref mark);
        }
    }
}
