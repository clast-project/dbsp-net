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
/// A bucket holds the rows of a line, and all its workers read the same one, as after a
/// <see cref="BroadcastExchangeOp{TRow,TWeight}"/>. Only a block-backed delta (in-step spilling,
/// docs/design-bounded-memory.md §5.27) is written once for each worker: a trace may take over the runs it is given.
/// </remarks>
internal sealed class GridExchangeOp<TRow, TWeight> : IOperator
    where TRow : notnull
    where TWeight : struct, IZRing<TWeight>
{
    private readonly Stream<ZSet<TRow, TWeight>> _input;
    private readonly Stream<ZSet<TRow, TWeight>> _output;
    private readonly Func<TRow, int> _hash;
    private readonly WorkerLines _lines;
    private readonly ExchangeCoordinator<IReadOnlyList<KeyValuePair<TRow, TWeight>>> _coordinator;
    private readonly int _worker;
    private readonly int _slot; // this worker's StepProfiler slot
    private readonly CancellationToken _abort;

    internal GridExchangeOp(
        Stream<ZSet<TRow, TWeight>> input,
        Stream<ZSet<TRow, TWeight>> output,
        Func<TRow, int> hash,
        WorkerLines lines,
        ExchangeCoordinator<IReadOnlyList<KeyValuePair<TRow, TWeight>>> coordinator,
        WorkerIdentity worker,
        CancellationToken abort)
    {
        _input = input;
        _output = output;
        _hash = hash;
        _lines = lines;
        _coordinator = coordinator;
        _worker = worker.GlobalId;
        _slot = worker.LocalIndex;
        _abort = abort;
    }

    public void Step()
    {
        var workers = _coordinator.Workers;
        var profile = StepProfiler.Active;
        var t0 = profile ? System.Diagnostics.Stopwatch.GetTimestamp() : 0L;

        // A cell without a bucket is published too: it still holds the last tick's.
        var buckets = new IReadOnlyList<KeyValuePair<TRow, TWeight>>?[workers];
        var rows = Split(buckets);
        for (var j = 0; j < workers; j++)
        {
            _coordinator.Publish(_worker, j, buckets[j]!);
            if (ExchangeCensus.Enabled)
            {
                _coordinator.Count(_worker, j, ExchangeCensus.Measure(_coordinator, _worker, j, buckets[j]));
            }
        }

        if (profile)
        {
            var t1 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordSplit(_slot, t1 - t0, rows);
            t0 = t1;
        }

        _coordinator.Wait(_abort);

        if (profile)
        {
            var t2 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordWait(_slot, t2 - t0);
            t0 = t2;
        }

        long gatherRows = 0;
        var column = new IReadOnlyList<KeyValuePair<TRow, TWeight>>?[workers];
        for (var src = 0; src < workers; src++)
        {
            column[src] = _coordinator.Take(src, _worker);
            gatherRows += column[src]?.Count ?? 0;
        }

        _output.SetCurrent(Gather(column, gatherRows));

        if (profile)
        {
            var t3 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordGather(_slot, t3 - t0, gatherRows);
        }
    }

    private long Split(IReadOnlyList<KeyValuePair<TRow, TWeight>>?[] buckets)
    {
        long rows = 0;
        if (_output.DeltaFormat is not null && _input.Current.External is { } external)
        {
            var builders = new ZSetBuilder<TRow, TWeight>?[_lines.Grid.Size];
            foreach (var kv in _input.Current)
            {
                var line = _lines.LineOf(_hash(kv.Key));
                for (var i = 0; i < _lines.Length; i++)
                {
                    (builders[_lines.Worker(line, i)] ??= external.NewBuilder(0, builders.Length)).Add(kv.Key, kv.Value);
                }

                rows++;
            }

            for (var j = 0; j < builders.Length; j++)
            {
                if (builders[j]?.Build() is { IsEmpty: false } set)
                {
                    buckets[j] = new ExchangeBuckets.SetBucket<TRow, TWeight>(set);
                }
            }

            return rows;
        }

        // The first worker of a line has its bucket; the others get the same one.
        foreach (var kv in _input.Current)
        {
            ExchangeBuckets.Add(ref buckets[_lines.Worker(_lines.LineOf(_hash(kv.Key)), 0)], kv);
            rows++;
        }

        for (var j = 0; j < _lines.Grid.Size; j++)
        {
            buckets[j] = buckets[_lines.Worker(_lines.Through(j), 0)];
        }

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
