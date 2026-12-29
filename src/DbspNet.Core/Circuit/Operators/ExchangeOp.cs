// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Circuit.Operators;

/// <summary>
/// The all-to-all shuffle: re-partitions a sharded Z-set stream by
/// <c>hash(key) % W</c> so that, after it, every row for a given key is
/// co-located on one worker. One instance runs per replica; they coordinate
/// through their ports of a shared exchange (<see cref="ExchangePort{TBatch}"/>).
/// </summary>
/// <remarks>
/// Self-synchronizing: because all replicas run the identical operator
/// sequence, every replica reaches its copy of this operator at the same loop
/// position, so their sends and receives line up with no external scheduler.
/// Correctness is independent of <c>W</c> — the shuffle is a redistribution, so
/// Z-set-summing the workers' outputs reconstructs the input multiset exactly.
/// </remarks>
internal sealed class ExchangeOp<TKey, TWeight> : IOperator
    where TKey : notnull
    where TWeight : struct, IZRing<TWeight>
{
    private readonly Stream<ZSet<TKey, TWeight>> _input;
    private readonly Stream<ZSet<TKey, TWeight>> _output;
    private readonly Func<TKey, int> _partition;
    private readonly ExchangePort<IReadOnlyList<KeyValuePair<TKey, TWeight>>> _port;
    private readonly int _slot; // this worker's StepProfiler slot

    internal ExchangeOp(
        Stream<ZSet<TKey, TWeight>> input,
        Stream<ZSet<TKey, TWeight>> output,
        Func<TKey, int> partition,
        ExchangePort<IReadOnlyList<KeyValuePair<TKey, TWeight>>> port)
    {
        _input = input;
        _output = output;
        _partition = partition;
        _port = port;
        _slot = port.Worker.LocalIndex;
    }

    public void Step()
    {
        var workers = _port.Workers;
        var profile = StepProfiler.Active;
        var t0 = profile ? System.Diagnostics.Stopwatch.GetTimestamp() : 0L;
        var mark = profile ? StepProfiler.PhaseMark.Now() : default;

        // Split this shard's rows into one bucket per destination worker. The
        // input is a Z-set, so its keys are already distinct — a bucket never
        // merges, so a plain append-only list suffices (no per-row hash/probe
        // into a builder dictionary). Buckets are allocated lazily; an empty
        // destination is sent nothing. The key hash is paid once, here, at the
        // gather (vs. the previous build-then-rebuild which hashed every row
        // twice — once per bucket, once at the gather).
        var buckets = new IReadOnlyList<KeyValuePair<TKey, TWeight>>?[workers];
        long splitRows = 0;
        var format = _output.DeltaFormat;
        if (format is not null && _input.Current.IsExternal)
        {
            // A block-backed input (in-step spilling, docs/design-bounded-memory.md §5.27): listing its
            // rows would materialize all of them at once. Split into one spilling builder per
            // destination instead, so a large bucket stays blocks.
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

        // Gather our column: the buckets every worker addressed to us, summed.
        // The sum still goes through a builder because a column-dropping map
        // upstream can place the same row on two source workers, so distinct
        // sources may carry the same key.
        // Size the gather to the exact row total, which the completions carry: growing from
        // empty instead reallocates the backing ~log2(rows) times, which at
        // exchange widths is the dominant allocation of the gather
        // (docs/design-row-representation.md §16.7). The sum is an upper bound,
        // not exact, only when duplicate keys arrive from two sources (see
        // above) — over-sizing by the duplicate count is the safe direction.

        // With a block format the gather spills past the step threshold like any delta builder
        // (§5.27): a skewed key can land most of a large delta on one worker.
        var column = _port.ReceiveAll();
        var gatherRows = _port.ReceivedRows;

        // Spilled buckets are summed as the union of their runs, never decoded here (§5.35).
        if (format is null || ExchangeBuckets.GatherBlocked(column, format) is not { } result)
        {
            var capacity = (int)Math.Min(gatherRows, int.MaxValue);
            var gathered = format is not null
                ? DbspNet.Core.Operators.Stateful.Blocks.DeltaSpill.For<TKey, TWeight>(format, capacity)
                : new ZSetBuilder<TKey, TWeight>(capacity);
            foreach (var bucket in column)
            {
                if (bucket is not null)
                {
                    gathered.AddRange(bucket);
                }
            }

            result = gathered.Build();
        }

        _output.SetCurrent(result);

        if (profile)
        {
            var t3 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordGather(_slot, t3 - t0, gatherRows);
            StepProfiler.RecordPhase(StepProfiler.XPhase.Gather, ref mark);
        }
    }
}
