// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit.Operators;

/// <summary>
/// The exchange that sends each row to every worker of one line of a <see cref="WorkerGrid"/>, the line its hash gives.
/// Two of them, one by row and one by column, bring every pair of rows of the two sides of a join without a key together
/// on exactly one worker.
/// </summary>
/// <remarks>
/// The workers of a line share its batch, as all of them do after a <see cref="BroadcastExchangeOp{TRow,TWeight}"/>. Only a
/// block-backed delta (in-step spilling, docs/design-bounded-memory.md §5.27) is written once for each worker: a trace may
/// take over the runs it is given.
/// </remarks>
internal sealed class GridExchangeOp<TRow, TWeight> : IOperator, IFingerprintPlacement
    where TRow : notnull
    where TWeight : struct, IZRing<TWeight>
{
    private readonly Stream<ZSet<TRow, TWeight>> _input;
    private readonly Stream<ZSet<TRow, TWeight>> _output;
    private readonly Func<TRow, int> _hash;
    private readonly WorkerLines _lines;
    private readonly int[][] _workers; // of each line
    private readonly ExchangePort<IReadOnlyList<KeyValuePair<TRow, TWeight>>> _port;
    private readonly int _slot; // this worker's StepProfiler slot

    internal GridExchangeOp(
        Stream<ZSet<TRow, TWeight>> input,
        Stream<ZSet<TRow, TWeight>> output,
        Func<TRow, int> hash,
        WorkerLines lines,
        string placement,
        ExchangePort<IReadOnlyList<KeyValuePair<TRow, TWeight>>> port)
    {
        _input = input;
        _output = output;
        _hash = hash;
        _lines = lines;
        _workers = [.. Enumerable.Range(0, lines.Count).Select(
            line => Enumerable.Range(0, lines.Length).Select(i => lines.Worker(line, i)).ToArray())];
        _port = port;
        _slot = port.Worker.LocalIndex;
        FingerprintPlacement = lines.IsRow ? $"{placement}, by row" : $"{placement}, by column";
    }

    public string FingerprintPlacement { get; }

    public void Step()
    {
        var profile = StepProfiler.Active;
        var t0 = profile ? System.Diagnostics.Stopwatch.GetTimestamp() : 0L;

        var rows = _output.DeltaFormat is not null && _input.Current.External is { } external ? SendSpilling(external) : SendLines();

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

        var column = _port.ReceiveAll();
        var gatherRows = _port.ReceivedRows;
        _output.SetCurrent(Gather(column, gatherRows));

        if (profile)
        {
            var t3 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordGather(_slot, t3 - t0, gatherRows);
        }
    }

    // One bucket a line.
    private long SendLines()
    {
        long rows = 0;
        var buckets = new IReadOnlyList<KeyValuePair<TRow, TWeight>>?[_lines.Count];
        foreach (var kv in _input.Current)
        {
            ExchangeBuckets.Add(ref buckets[_lines.LineOf(_hash(kv.Key))], kv);
            rows++;
        }

        for (var line = 0; line < buckets.Length; line++)
        {
            if (buckets[line] is not { } bucket)
            {
                continue;
            }

            if (ExchangeCensus.Enabled)
            {
                foreach (var j in _workers[line])
                {
                    _port.Count(j, ExchangeCensus.Measure(_port, j, bucket));
                }
            }

            _port.Multicast(_workers[line], bucket, bucket.Count);
        }

        _port.Complete();
        return rows;
    }

    // One bucket a worker, each with its own files.
    private long SendSpilling(ZSetExternalStore<TRow, TWeight> external)
    {
        long rows = 0;
        var builders = new ZSetBuilder<TRow, TWeight>?[_port.Workers];
        foreach (var kv in _input.Current)
        {
            foreach (var j in _workers[_lines.LineOf(_hash(kv.Key))])
            {
                (builders[j] ??= external.NewBuilder(0, _port.HeldBuckets)).Add(kv.Key, kv.Value);
            }

            rows++;
        }

        var buckets = new IReadOnlyList<KeyValuePair<TRow, TWeight>>?[builders.Length];
        for (var j = 0; j < builders.Length; j++)
        {
            if (builders[j]?.Build() is { IsEmpty: false } set)
            {
                buckets[j] = new ExchangeBuckets.SetBucket<TRow, TWeight>(set);
            }
        }

        ExchangeBuckets.Send(_port, buckets);
        return rows;
    }

    private ZSet<TRow, TWeight> Gather(IReadOnlyList<KeyValuePair<TRow, TWeight>>?[] column, long rows)
    {
        var format = _output.DeltaFormat;
        if (format is not null && ExchangeBuckets.GatherBlocked(column, format) is { } union)
        {
            return union;
        }

        // A row may come from two workers: a projection before the exchange can make it of two that were apart.
        var capacity = (int)Math.Min(rows, int.MaxValue);
        var gathered = format is not null ? DeltaSpill.For<TRow, TWeight>(format, capacity) : new ZSetBuilder<TRow, TWeight>(capacity);
        foreach (var bucket in column)
        {
            if (bucket is not null)
            {
                gathered.AddRange(bucket);
            }
        }

        return gathered.Build();
    }
}
