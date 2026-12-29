// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Circuit.Operators;

/// <summary>
/// The all-gather (broadcast) exchange: replicates a sharded Z-set stream so
/// that, after it, <em>every</em> worker holds the union of all workers' shards.
/// One instance runs per replica; they coordinate through a shared
/// exchange (<see cref="ExchangePort{TBatch}"/>).
/// </summary>
/// <remarks>
/// <para>Used to broadcast a small dimension for a broadcast join: instead of
/// hash-sharding both join sides by the (possibly low-cardinality, skewed) join
/// key — which lands a hot key's whole group on one worker — the large fact side
/// keeps its balanced partition and the small dimension is replicated to every
/// worker, so each worker joins its local fact shard against the complete
/// dimension. Summing the workers' outputs reconstructs the full join exactly,
/// because every fact row is on one worker and every worker sees the whole
/// dimension.</para>
/// <para>Self-synchronizing like <see cref="ExchangeOp{TKey,TWeight}"/>: each
/// worker broadcasts its whole shard, completes, then receives every worker's shard and
/// unions them. A given input row lives on exactly one worker, so the union never double-counts.</para>
/// </remarks>
internal sealed class BroadcastExchangeOp<TRow, TWeight> : IOperator
    where TRow : notnull
    where TWeight : struct, IZRing<TWeight>
{
    private readonly Stream<ZSet<TRow, TWeight>> _input;
    private readonly Stream<ZSet<TRow, TWeight>> _output;
    private readonly ExchangePort<IReadOnlyList<KeyValuePair<TRow, TWeight>>> _port;
    private readonly int _slot; // this worker's StepProfiler slot

    internal BroadcastExchangeOp(
        Stream<ZSet<TRow, TWeight>> input,
        Stream<ZSet<TRow, TWeight>> output,
        ExchangePort<IReadOnlyList<KeyValuePair<TRow, TWeight>>> port)
    {
        _input = input;
        _output = output;
        _port = port;
        _slot = port.Worker.LocalIndex;
    }

    public void Step()
    {
        var profile = StepProfiler.Active;
        var t0 = profile ? System.Diagnostics.Stopwatch.GetTimestamp() : 0L;

        // This worker's whole shard becomes one bucket, sent once to every worker, which
        // share it. The Z-set's keys are already distinct, so a plain list suffices.
        IReadOnlyList<KeyValuePair<TRow, TWeight>>? shard = new ChunkedList<KeyValuePair<TRow, TWeight>>();
        foreach (var kv in _input.Current)
        {
            ExchangeBuckets.Add(ref shard, kv);
        }

        var rows = shard!.Count;
        if (ExchangeCensus.Enabled)
        {
            var census = ExchangeCensus.Measure(_port, -1, shard);
            for (var j = 0; j < _port.Workers; j++)
            {
                _port.Count(j, census);
            }
        }

        _port.Broadcast(shard, rows);
        _port.Complete();

        if (profile)
        {
            var t1 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordSplit(_slot, t1 - t0, rows);
            t0 = t1;
        }

        _port.Await();

        if (profile)
        {
            var t2 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordWait(_slot, t2 - t0);
            t0 = t2;
        }

        // Gather every worker's shard into the full replica. Each
        // input row lives on one worker, so the union is a concatenation; the
        // builder still sums, harmless if an upstream ever duplicates a row.
        // Exact-size the gather before filling it — see the note in ExchangeOp.
        // Here the union really is a concatenation (each row lives on one
        // worker), so the sum is the exact final count.
        var column = _port.ReceiveAll();
        var gatherRows = _port.ReceivedRows;
        var gathered = new ZSetBuilder<TRow, TWeight>((int)Math.Min(gatherRows, int.MaxValue));
        for (var i = 0; i < column.Length; i++)
        {
            var bucket = column[i];
            column[i] = null; // released once read
            if (bucket is not null)
            {
                gathered.AddRange(bucket);
            }
        }

        _output.SetCurrent(gathered.Build());

        if (profile)
        {
            var t3 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordGather(_slot, t3 - t0, gatherRows);
        }
    }
}
