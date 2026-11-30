// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Circuit.Operators;

/// <summary>
/// <see cref="ExchangeIndexOp{TKey,TRow,TWeight}"/> with a fused pointwise pre-step: each
/// input row is first rewritten (or dropped) by <c>step</c>, then partitioned by its
/// rewritten form and gathered straight into the key index. The upstream map/filter's
/// own Z-set is never materialised (docs/design-state-representation.md §9.13).
/// </summary>
/// <remarks>
/// Exact: the step is a pure row function, and two input rows the step maps to the same
/// row land in the same bucket (they partition alike) and merge in the gather's
/// <see cref="IndexedZSetBuilder{TKey,TValue,TWeight}"/>, which accumulates weight per
/// (key, row) and drops zeros. Coordination is identical to the plain operator.
/// </remarks>
internal sealed class ExchangeIndexStepOp<TKey, TIn, TRow, TWeight> : IOperator
    where TKey : notnull
    where TIn : notnull
    where TRow : notnull
    where TWeight : struct, IZRing<TWeight>
{
    private readonly Stream<ZSet<TIn, TWeight>> _input;
    private readonly Stream<IndexedZSet<TKey, TRow, TWeight>> _output;
    private readonly Func<TIn, (bool Keep, TRow Row)> _step;
    private readonly Func<TRow, int> _partition;
    private readonly Func<TRow, TKey> _keyOf;
    private readonly StructuralKeyColumns? _probe;
    private readonly ExchangeCoordinator<IReadOnlyList<KeyValuePair<TRow, TWeight>>> _coordinator;
    private readonly int _worker;
    private readonly int _workers;
    private readonly CancellationToken _abort;

    internal ExchangeIndexStepOp(
        Stream<ZSet<TIn, TWeight>> input,
        Stream<IndexedZSet<TKey, TRow, TWeight>> output,
        Func<TIn, (bool Keep, TRow Row)> step,
        Func<TRow, int> partition,
        Func<TRow, TKey> keyOf,
        ExchangeCoordinator<IReadOnlyList<KeyValuePair<TRow, TWeight>>> coordinator,
        int worker,
        CancellationToken abort)
    {
        _input = input;
        _output = output;
        _step = step;
        _partition = partition;
        _keyOf = keyOf;
        _probe = IndexedZSetBuilder<TKey, TRow, TWeight>.ProbeFor(keyOf);
        _coordinator = coordinator;
        _worker = worker;
        _workers = coordinator.Workers;
        _abort = abort;
    }

    public void Step()
    {
        var workers = _workers;
        var profile = StepProfiler.Active;
        var t0 = profile ? System.Diagnostics.Stopwatch.GetTimestamp() : 0L;
        var mark = profile ? StepProfiler.PhaseMark.Now() : default;
        var detail = profile && StepProfiler.PhaseDetail;

        // Map, then split by the mapped row's partition. Two inputs can map to one row;
        // both go to the same bucket and merge in the gather.
        var buckets = new IReadOnlyList<KeyValuePair<TRow, TWeight>>?[workers];
        long splitRows = 0;
        if (_input.Current.IsExternal
            && ExchangeBuckets.SplitGrouping(_input.Current, buckets, _step, _partition, _keyOf, _output.DeltaFormat) is { } grouped)
        {
            // A block-backed input (docs/design-bounded-memory.md §5.55): mapped, keyed and grouped here, where
            // each row is decoded anyway, into one spilling builder per destination, as ExchangeIndexOp does
            // (§5.41); listing the mapped rows would hold the whole delta managed.
            splitRows = grouped;
        }
        else if (detail)
        {
            splitRows = SplitTimed(buckets);
        }
        else
        foreach (var (row, weight) in _input.Current)
        {
            var (keep, mapped) = _step(row);
            if (!keep)
            {
                continue;
            }

            var j = ((_partition(mapped) % workers) + workers) % workers;
            ExchangeBuckets.Add(ref buckets[j], new(mapped, weight));
            splitRows++;
        }

        for (var j = 0; j < workers; j++)
        {
            _coordinator.Publish(_worker, j, buckets[j]!);
        }

        if (profile)
        {
            var t1 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordSplit(_worker, t1 - t0, splitRows);
            StepProfiler.RecordPhase(StepProfiler.XPhase.Split, ref mark);
            t0 = t1;
        }

        _coordinator.Wait(_abort);

        if (profile)
        {
            var t2 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordWait(_worker, t2 - t0);
            StepProfiler.RecordPhase(StepProfiler.XPhase.Wait, ref mark);
            t0 = t2;
        }

        // Block backed past the step threshold when the consumer gave the output a format, as the
        // single-worker StepGroupProject does (D4; docs/design-bounded-memory.md §5.32).
        long gatherRows = 0;
        var column = new IReadOnlyList<KeyValuePair<TRow, TWeight>>?[workers];
        for (var src = 0; src < workers; src++)
        {
            column[src] = _coordinator.Take(src, _worker);
        }

        // Grouped block-backed buckets (§5.55) are unioned run by run, no row decoded again.
        if (ExchangeBuckets.GatherGrouped(column, _keyOf, _output.DeltaFormat, out gatherRows) is { } union)
        {
            _output.SetCurrent(union);
            if (profile)
            {
                StepProfiler.RecordGather(_worker, System.Diagnostics.Stopwatch.GetTimestamp() - t0, gatherRows);
                StepProfiler.RecordPhase(StepProfiler.XPhase.Gather, ref mark);
            }

            return;
        }

        var indexed = DbspNet.Core.Operators.Stateful.Blocks.DeltaSpillGroups.For<TKey, TRow, TWeight>(_output.DeltaFormat);
        for (var src = 0; src < workers; src++)
        {
            var bucket = column[src];
            column[src] = null; // released once read
            if (bucket is GroupedBucket<TKey, TRow, TWeight> managed)
            {
                // A grouped split's bucket kept managed (every bucket small: no union above).
                foreach (var (key, group) in managed.Set)
                {
                    foreach (var (row, weight) in group)
                    {
                        indexed.Add(key, row, weight);
                        gatherRows++;
                    }
                }
            }
            else if (bucket is not null && detail)
            {
                gatherRows += GatherTimed(bucket, indexed);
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
            var t3 = System.Diagnostics.Stopwatch.GetTimestamp();
            StepProfiler.RecordGather(_worker, t3 - t0, gatherRows);
            StepProfiler.RecordPhase(StepProfiler.XPhase.Build, ref build);
            StepProfiler.RecordPhase(StepProfiler.XPhase.Gather, ref mark);
        }
    }

    // The profiled split under DBSPNET_PROFILE_XPHASE: as the plain loop, with the fused step timed per row.
    private long SplitTimed(IReadOnlyList<KeyValuePair<TRow, TWeight>>?[] buckets)
    {
        var workers = _workers;
        long rows = 0, ticks = 0, alloc = 0, pause = 0;
        foreach (var (row, weight) in _input.Current)
        {
            var m0 = StepProfiler.PhaseMark.Now();
            var (keep, mapped) = _step(row);
            var m1 = StepProfiler.PhaseMark.Now();
            ticks += m1.Ticks - m0.Ticks;
            alloc += m1.Alloc - m0.Alloc;
            pause += m1.Pause - m0.Pause;
            if (!keep)
            {
                continue;
            }

            var j = ((_partition(mapped) % workers) + workers) % workers;
            ExchangeBuckets.Add(ref buckets[j], new(mapped, weight));
            rows++;
        }

        StepProfiler.AddPhase(StepProfiler.XPhase.Map, ticks, alloc, pause);
        return rows;
    }

    // The profiled gather of one list bucket under DBSPNET_PROFILE_XPHASE, with the key projection timed per row.
    private long GatherTimed(IReadOnlyList<KeyValuePair<TRow, TWeight>> bucket, IndexedZSetBuilder<TKey, TRow, TWeight> indexed)
    {
        long rows = 0, ticks = 0, alloc = 0, pause = 0;
        foreach (var (row, weight) in ExchangeBuckets.Items(bucket))
        {
            var m0 = StepProfiler.PhaseMark.Now();
            var key = _keyOf(row);
            var m1 = StepProfiler.PhaseMark.Now();
            ticks += m1.Ticks - m0.Ticks;
            alloc += m1.Alloc - m0.Alloc;
            pause += m1.Pause - m0.Pause;
            indexed.Add(key, row, weight);
            rows++;
        }

        StepProfiler.AddPhase(StepProfiler.XPhase.Key, ticks, alloc, pause);
        return rows;
    }
}
