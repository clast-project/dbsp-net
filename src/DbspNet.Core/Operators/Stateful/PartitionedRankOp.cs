// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Operators.Stateful;

/// <summary>
/// Incremental rank-in-output — the <c>ROW_NUMBER</c> / <c>RANK</c> /
/// <c>DENSE_RANK</c> window functions emitted as a new column appended to every
/// row (the general form, not the <c>… OVER (…) &lt;= k</c> filter pattern of
/// <see cref="PartitionedTopKOp{TRow,TKey}"/>). Each partition keeps its own
/// integrated multiset, sorted by a total-order <paramref name="order"/> comparer;
/// every row is re-emitted widened by its rank within the partition.
/// </summary>
/// <remarks>
/// <para>This shares the per-partition sorted trace and rank-assignment logic of
/// <see cref="PartitionedTopKOp{TRow,TKey}"/> and the widened-output diffing of
/// <see cref="PartitionedWindowAggregateOp{TInRow,TAgg,TOutRow,TKey}"/>, but is
/// neither: TOP-K filters (never widens) and window aggregates recompute a
/// value-bounded range. Rank is <em>positional</em> — an insert shifts the rank of
/// every later row with no value-arithmetic bound — so a touched partition is
/// recomputed in full and diffed against its last emitted output.</para>
/// <para>Multiplicity is honoured. <c>ROW_NUMBER</c> gives a weight-<c>w</c> row
/// <c>w</c> distinct consecutive ranks (one output row of weight 1 each);
/// <c>RANK</c> / <c>DENSE_RANK</c> give every copy the group's shared rank (one
/// output row of weight <c>w</c>). Tie groups — contiguous because
/// <paramref name="order"/> refines <paramref name="sortKeyOnly"/> — are detected
/// through <paramref name="sortKeyOnly"/>, a comparer over the ORDER BY keys alone
/// (<see cref="ConstantZeroComparer{T}"/> tiebreak).</para>
/// <para>No emitted output is stored (docs/design-flat-trace-state.md §3.29): a touched partition's
/// previous ranking is its rows before the tick's delta, so the operator walks the old and new
/// rankings together and widens only the rows whose rank or weight changed. With block formats the
/// partitions live in an <see cref="Blocks.OrderedPartitionStore"/> (a blocked record and a
/// write-back cache dropped at each checkpoint, §3.22).</para>
/// <para>Because a future row with a smaller ORDER BY value re-ranks everyone, no
/// row is ever finalizable: <see cref="GcFrontier"/> is <c>null</c> and the whole
/// integrated input is retained per partition (inherent to positional ranking
/// under retraction, as in <see cref="PartitionedTopKOp{TRow,TKey}"/>).</para>
/// </remarks>
/// <typeparam name="TInRow">The input (base) row type.</typeparam>
/// <typeparam name="TOutRow">The widened output row type (base ⧺ rank column).</typeparam>
/// <typeparam name="TKey">The PARTITION BY key type.</typeparam>
internal sealed class PartitionedRankOp<TInRow, TOutRow, TKey> : IOperator, ISnapshotable, IIntrospectable, ISnapshotOrder, IStoreSnapshot
    where TInRow : notnull
    where TOutRow : notnull
    where TKey : notnull
{
    private readonly Stream<ZSet<TInRow, Z64>> _input;
    private readonly Stream<ZSet<TOutRow, Z64>> _output;
    private readonly Func<TInRow, TKey> _partitionOf;
    private readonly IComparer<TInRow> _order;
    private readonly IComparer<TInRow> _sortKeyOnly;
    private readonly RankFunction _function;
    private readonly Func<TInRow, long, TOutRow> _widen;
    private readonly IZSetTraceCodec<TInRow, Z64>? _snapshotCodec;
    private readonly IEqualityComparer<TKey>? _partitionComparer;

    // Per-partition integrated input, each sorted by the total-order comparer (managed state).
    private readonly Dictionary<TKey, SortedDictionary<TInRow, long>> _accum;

    // The same, as blocks (§3.29): whole-partition reads, so every partition stays "small" — a
    // blocked record with a write-back cache. Null: managed state.
    private readonly Blocks.OrderedPartitionStore? _store;

    // Incremental checkpoints (docs/design-durable-state.md §1f, increment 3): the snapshot is
    // the integral of the input, so the change since the last checkpoint is the inputs since.
    private readonly ZSetChangeTracker<TInRow, Z64> _changes = new();

    // Lazy restore (docs/design-durable-state.md §1f, increment 5): partitions still cold, read the
    // first time a delta touches them; null when everything is in memory.
    private LazyPartitions<TKey, TInRow>? _lazy;

    /// <inheritdoc/>
    public object? OrderFor(string fileName) =>
        fileName == "trace.arrows" ? LazyPartitions<TKey, TInRow>.PartitionOrder(_partitionOf) : null;

    // The widened output last emitted, for large partitions only (§3.29): when most of a large
    // partition's ranks shift (a global rank over a value that changes every batch), recreating the
    // old widened rows to retract them costs more than keeping them. A small partition's old output
    // is recomputed from its rows before the delta.
    private readonly Dictionary<TKey, Dictionary<TOutRow, long>> _window;

    // Rows past which a partition keeps its emitted output: the window store's large-partition
    // threshold (TraceBlocksMode.PromoteRows, 512 unless a test shrinks it). Managed state only:
    // a blocked operator is a partitioned rank whose point is to hold no managed rows, and the
    // stored output measured faster only for the hot global ranks, which stay managed.
    private readonly int _storedOutputRows;

    // Previous tick's output size — pre-sizes this tick's delta builder to avoid
    // dictionary-resize churn (fresh alloc, no reuse; §16.7). Perf hint only.
    private int _lastOutputSize;

    // A range-partitioned global rank (docs/design-bounded-memory.md §5.50, RangeRankOp) adds to
    // every rank the rows of the ranges before this worker's: the offset the last output was
    // emitted with, and the one this step emits with. Both zero otherwise.
    private long _offsetOld;
    private long _offsetNew;

    /// <summary>The offsets this step's old and new rankings are shifted by (§5.50). A change re-emits
    /// every partition, delta or not. Managed state only.</summary>
    internal void SetOffsets(long old, long now)
    {
        if (_store is not null && (old != 0 || now != 0))
        {
            throw new InvalidOperationException("Rank offsets need managed state.");
        }

        _offsetOld = old;
        _offsetNew = now;
    }

    public PartitionedRankOp(
        Stream<ZSet<TInRow, Z64>> input,
        Stream<ZSet<TOutRow, Z64>> output,
        Func<TInRow, TKey> partitionOf,
        IComparer<TInRow> order,
        IComparer<TInRow> sortKeyOnly,
        RankFunction function,
        Func<TInRow, long, TOutRow> widen,
        IEqualityComparer<TKey>? partitionComparer = null,
        IZSetTraceCodec<TInRow, Z64>? snapshotCodec = null,
        Blocks.ITraceBlockFormat? chunkFormat = null,
        Blocks.ITraceBlockFormat? blockFormat = null,
        bool holdBlocks = true)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(partitionOf);
        ArgumentNullException.ThrowIfNull(order);
        ArgumentNullException.ThrowIfNull(sortKeyOnly);
        ArgumentNullException.ThrowIfNull(widen);

        _input = input;
        _output = output;
        _partitionOf = partitionOf;
        _order = order;
        _sortKeyOnly = sortKeyOnly;
        _function = function;
        _widen = widen;
        _snapshotCodec = snapshotCodec;
        _partitionComparer = partitionComparer;
        _accum = new Dictionary<TKey, SortedDictionary<TInRow, long>>(partitionComparer);
        _window = new Dictionary<TKey, Dictionary<TOutRow, long>>(partitionComparer);
        if (chunkFormat is not null)
        {
            if (typeof(TInRow) != typeof(StructuralRow) || typeof(TKey) != typeof(StructuralRow))
            {
                throw new ArgumentException("Blocked rank state needs structural rows and partition keys.", nameof(chunkFormat));
            }

            _newStore = () => new Blocks.OrderedPartitionStore(
                chunkFormat,
                valueOf: null, // whole-partition reads: partitions stay small
                (IComparer<StructuralRow>)(object)_order,
                partial: null,
                coldFormat: blockFormat,
                keyOf: row => S(_partitionOf(As<TInRow>(row))));
            _store = holdBlocks ? _newStore() : null;
        }

        _storedOutputRows = _store is null ? Blocks.TraceBlocksMode.PromoteRows : int.MaxValue;
        _bulk = PartitionedBulkMode.Enabled;
        _stepRun = StepRunMode.Enabled;
    }

    // The bulk-load fast path (docs/design-bounded-memory.md §5.52), blocked state only: this step's
    // newness test, taken before the step changes the store; null when off, while partitions are still
    // lazily restored (they are not in the store yet), or between steps.
    private readonly bool _bulk;
    private Blocks.OrderedPartitionStore.NewPartitions? _fresh;
    private readonly bool _stepRun;

    private static StructuralRow S<T>(T value) => (StructuralRow)(object)value!;

    private static T As<T>(StructuralRow row) => (T)(object)row;

    /// <summary>Whether the partitions are held as blocks (tests).</summary>
    internal bool IsBlocked => _store is not null;

    /// <summary>Whether the bulk-load fast path is on for this operator (§5.52; tests).</summary>
    internal bool BulkEnabled => _bulk && _store is not null;

    /// <summary>Partitions the fast path has written since the operator was built (tests).</summary>
    internal long BulkPartitions => _store?.BulkPartitions ?? 0;

    public string MetricName => "PartitionedRank";

    public long RetainedRows
    {
        get
        {
            if (_store is not null)
            {
                return _store.Entries;
            }

            long n = 0;
            foreach (var bucket in _accum.Values)
            {
                n += bucket.Count;
            }

            return n;
        }
    }

    /// <summary>The resident-bytes estimate (docs/design-memory-limits.md, D4).</summary>
    public MemoryEstimate Memory => _store is { } store ? store.Memory : MemoryEstimate.Managed(RetainedRows);

    public long LastOutputRows => _output.LastCount;

    public long? GcFrontier => null;

    public long GcDroppedTotal => 0;

    // A tick's delta (or restored rows) into the blocked store.
    private void IntegrateBlocks(IEnumerable<(TInRow Row, long Weight)> rows) =>
        _store!.Integrate([.. rows.Select(e => (S(_partitionOf(e.Row)), S(e.Row), e.Weight))]);

    public void Step()
    {
        var delta = _input.Current;
        _changes.Record(delta);
        if (delta.IsEmpty && _offsetOld == _offsetNew)
        {
            // An idle tick: the store may freeze its record (§3.22).
            _store?.Freeze();
            _output.SetCurrent(ZSet<TOutRow, Z64>.Empty);
            return;
        }

        var builder = Blocks.DeltaSpill.For<TOutRow, Z64>(_output.DeltaFormat, _lastOutputSize);
        var slices = SliceCount(delta.Count);
        Phase[6] += delta.Count;
        Phase[7] += slices;
        _fresh = _bulk && _store is not null && _lazy is null && _offsetOld == _offsetNew ? _store.BeginStep() : null;
        try
        {
            if (slices <= 1)
            {
                StepPartitions(delta, builder);
            }
            else
            {
                StepSliced(delta, builder, slices);
            }
        }
        finally
        {
            _store?.EndStep();
            _fresh = null;
        }

        var result = builder.Build();
        _lastOutputSize = result.Count;
        _output.SetCurrent(result);
    }

    /// <summary>The record's runs (diagnostics, tests; 0 without a record).</summary>
    internal int RecordRuns => _store?.RecordRuns ?? 0;

    /// <summary>Step-run pieces out of the record's hash order (§5.53; diagnostics, tests).</summary>
    internal long StepRunBreaks => _store?.StepRunBreaks ?? 0;

    /// <summary>Whether this operator's slices are hash ranges whose bulk runs make one run per step (§5.53).</summary>
    internal bool StepRunEnabled => _stepRun;

    /// <summary>This operator's steps that ran in partition-hash slices (diagnostics, tests). Per
    /// operator: a static counter is bumped by every rank a concurrent test runs.</summary>
    internal long SlicedSteps;

    /// <summary>This operator's non-empty slices stepped (diagnostics, tests).</summary>
    internal long SliceSteps;

    /// <summary>Diagnostics (the xt harness): bytes this operator allocated by phase, summed over steps
    /// until reset: 0 slicing passes, 1 old rows, 2 integrate, 3 new rows, 4 emit, 5 end tick; then
    /// 6 delta rows, 7 slices, 8 touched partitions, 9 rows read (old + new).</summary>
    internal readonly long[] Phase = new long[10];

    private static long Mark(ref long since)
    {
        var now = GC.GetAllocatedBytesForCurrentThread();
        var d = now - since;
        since = now;
        return d;
    }

    // With in-step spilling on and blocked state, a delta past the step chunk is processed a slice of
    // partitions at a time (docs/design-bounded-memory.md §5.43, D5 for rank; Blocks.PartitionSlicing).
    private int SliceCount(int deltaRows) => Blocks.PartitionSlicing.Count(_store is not null, deltaRows);

    // §5.53: a range of the hash the record orders by, so the slices' bulk runs concatenate; mixed
    // (§5.43) with step runs off.
    private int SliceOf(TKey key, int slices) => _stepRun
        ? Blocks.PartitionSlicing.Range(S(key).GetHashCode(), slices)
        : Blocks.PartitionSlicing.Of(_partitionComparer?.GetHashCode(key) ?? key.GetHashCode(), slices);

    // One pass splits the delta into its slices, each a builder that spills its share of the step chunk
    // (the delta's own format), so every row is decoded from the delta once rather than once per slice:
    // on issue #2's calibrated extended TPC-DS a 36M-row delta in 144 slices spent half its rank's
    // allocation re-reading the delta (§5.45). A slice no row reaches costs nothing.
    private void StepSliced(ZSet<TInRow, Z64> delta, ZSetBuilder<TOutRow, Z64> builder, int slices)
    {
        SlicedSteps++;
        var t0 = GC.GetAllocatedBytesForCurrentThread();
        long inner0 = Phase[1] + Phase[2] + Phase[3] + Phase[4] + Phase[5];
        var parts = new ZSetBuilder<TInRow, Z64>?[slices];
        foreach (var (row, weight) in delta)
        {
            var s = SliceOf(_partitionOf(row), slices);
            (parts[s] ??= Blocks.DeltaSpill.For<TInRow, Z64>(_input.DeltaFormat, 0, slices)).Add(row, weight);
        }

        // Each slice is decoded once, into a list its step enumerates as often as it needs (a spilled
        // slice would decode again on every pass).
        var rows = new List<KeyValuePair<TInRow, Z64>>();
        for (var s = 0; s < slices; s++)
        {
            if (parts[s] is { } part)
            {
                parts[s] = null;
                SliceSteps++;
                rows.Clear();
                rows.AddRange(part.Build());
                StepPartitions(rows, builder);
            }
        }

        if (rows.Capacity > Blocks.OrderedPartitionStore.KeepCapacity)
        {
            rows.Clear();
            rows.TrimExcess();
        }

        Phase[0] += GC.GetAllocatedBytesForCurrentThread() - t0 - (Phase[1] + Phase[2] + Phase[3] + Phase[4] + Phase[5] - inner0);
    }

    // A set of partitions' rows of the delta (all of it, or one slice): integrate them and emit the
    // change in their rankings.
    private void StepPartitions(IEnumerable<KeyValuePair<TInRow, Z64>> delta, ZSetBuilder<TOutRow, Z64> builder)
    {
        if (_fresh is not null)
        {
            // New partitions this step (§5.52) take the fast path; the rest, if any, today's.
            List<(StructuralRow Key, StructuralRow Row, long Weight)>? fresh = null;
            List<KeyValuePair<TInRow, Z64>>? rest = null;
            foreach (var kv in delta)
            {
                var key = S(_partitionOf(kv.Key));
                if (_fresh.IsNew(key))
                {
                    (fresh ??= []).Add((key, S(kv.Key), kv.Value.Value));
                }
                else
                {
                    (rest ??= []).Add(kv);
                }
            }

            if (fresh is not null)
            {
                StepNew(fresh, builder);
            }

            if (rest is null)
            {
                return;
            }

            delta = rest;
        }

        // Only the partitions a tick touches can change their ranking: each one's rows before the
        // delta, read now (in order, as the next read after the delta will be).
        var since = GC.GetAllocatedBytesForCurrentThread();
        var touched = new Dictionary<TKey, List<(TInRow Row, long Weight)>>(_partitionComparer);
        foreach (var (row, _) in delta)
        {
            var key = _partitionOf(row);
            if (_lazy is not null)
            {
                Fault(key);
            }

            if (!touched.ContainsKey(key))
            {
                // A partition with a stored output needs no copy of its old rows.
                touched[key] = _window.ContainsKey(key) ? null! : Current(key);
            }
        }

        // A changed offset moves every rank this worker holds (§5.50): every partition is touched.
        if (_offsetOld != _offsetNew)
        {
            PromoteAll();
            foreach (var key in _accum.Keys)
            {
                if (!touched.ContainsKey(key))
                {
                    touched[key] = _window.ContainsKey(key) ? null! : Current(key);
                }
            }
        }

        Phase[1] += Mark(ref since);
        Phase[8] += touched.Count;
        foreach (var b in touched.Values)
        {
            Phase[9] += b?.Count ?? 0;
        }

        if (_store is not null)
        {
            IntegrateBlocks(delta.Select(kv => (kv.Key, kv.Value.Value)));
        }
        else
        {
            foreach (var (row, dw) in delta)
            {
                var key = _partitionOf(row);
                if (!_accum.TryGetValue(key, out var bucket))
                {
                    bucket = new SortedDictionary<TInRow, long>(_order);
                    _accum[key] = bucket;
                }

                bucket.TryGetValue(row, out var current);
                var next = checked(current + dw.Value); // #55: a held weight must fit
                if (next == 0)
                {
                    bucket.Remove(row);
                    if (bucket.Count == 0)
                    {
                        _accum.Remove(key);
                    }
                }
                else
                {
                    bucket[row] = next;
                }
            }
        }

        Phase[2] += Mark(ref since);
        long readNew = 0, emit = 0;
        foreach (var (key, before) in touched)
        {
            var at = GC.GetAllocatedBytesForCurrentThread();
            var after = Current(key);
            Phase[9] += after.Count;
            var mid = GC.GetAllocatedBytesForCurrentThread();
            readNew += mid - at;
            try
            {
            if (before is not null && before.Count <= _storedOutputRows && after.Count <= _storedOutputRows)
            {
                EmitDiff(builder, before, after);
                continue;
            }

            // Large (or was): diff the whole widened partition against the stored output, or
            // against the old rows' output when there is none yet.
            var newWindow = ComputeWindow(after, _offsetNew);
            if (!_window.Remove(key, out var oldWindow))
            {
                oldWindow = ComputeWindow(before!, _offsetOld);
            }

            EmitWindowDiff(builder, newWindow, oldWindow);
            if (after.Count > _storedOutputRows)
            {
                _window[key] = newWindow;
            }
            }
            finally
            {
                emit += GC.GetAllocatedBytesForCurrentThread() - mid;
            }
        }

        Phase[3] += readNew;
        Phase[4] += emit;
        Mark(ref since);
        _store?.EndTick();
        Phase[5] += Mark(ref since);
    }

    // The fast path's partitions (§5.52.2), all new this step: sorted once by (key hash, row order), each
    // partition's ranking emitted whole against an empty old one, and the rows written to the record as
    // one run.
    private void StepNew(List<(StructuralRow Key, StructuralRow Row, long Weight)> rows, ZSetBuilder<TOutRow, Z64> builder)
    {
        var since = GC.GetAllocatedBytesForCurrentThread();
        var keys = Blocks.PartitionRuns.Sort(rows, (IComparer<StructuralRow>)(object)_order, out var runs);
        Phase[2] += Mark(ref since);
        var none = new List<(TInRow Row, long Weight)>();
        var after = new List<(TInRow Row, long Weight)>();
        foreach (var (start, length) in runs)
        {
            after.Clear();
            for (var i = start; i < start + length; i++)
            {
                after.Add((As<TInRow>(rows[i].Row), rows[i].Weight));
            }

            EmitDiff(builder, none, after);
        }

        Phase[4] += Mark(ref since);
        Phase[8] += keys.Count;
        _store!.AppendNew(rows, keys);
        Phase[2] += Mark(ref since);
    }

    // A partition's rows after this tick, in order, consolidated.
    private List<(TInRow Row, long Weight)> Current(TKey key)
    {
        var rows = new List<(TInRow Row, long Weight)>();
        if (_store is not null)
        {
            var read = _store.Read(S(key), long.MinValue, long.MaxValue, needPrefix: false, out _);
            foreach (var (row, weight, _) in read)
            {
                rows.Add((As<TInRow>(row), weight));
            }

            _store.Recycle(read); // copied
        }
        else if (_accum.TryGetValue(key, out var bucket))
        {
            foreach (var (row, weight) in bucket)
            {
                rows.Add((row, weight));
            }
        }

        return rows;
    }

    // Rank assignment over one version of a partition, a row at a time in order. ROW_NUMBER gives a
    // weight-w row the w positions after the one returned; RANK / DENSE_RANK give every row of a tie
    // group (equal ORDER BY keys, contiguous in the total order) one shared rank. A group starts
    // where a row's ORDER BY keys differ from the previous row's (the caller decides, so the old and
    // new versions can share one comparison when their previous rows are the same).
    // #55: the count of rows before is held at MAX once it reaches it (ExactWeights.Advance), and a
    // rank is formed with checked arithmetic, so a RANK or ROW_NUMBER past BIGINT overflows, in any
    // order, and a count that passes MAX after the last group's rank raises nothing.
    private struct Ranker
    {
        private long _rowsBefore;
        private long _dense;
        private long _groupRank;

        public TInRow? Previous;

        public long Next(RankFunction function, TInRow row, long weight, bool startsGroup)
        {
            Previous = row;
            if (function == RankFunction.RowNumber)
            {
                var start = _rowsBefore;
                _rowsBefore = ExactWeights.Advance(_rowsBefore, weight);
                return start;
            }

            if (startsGroup)
            {
                _dense++;
                _groupRank = function == RankFunction.DenseRank ? _dense : checked(_rowsBefore + 1);
            }

            _rowsBefore = ExactWeights.Advance(_rowsBefore, weight);
            return _groupRank;
        }
    }

    /// <summary>
    /// Emit the change in one partition's widened output: its rows before the tick
    /// (<paramref name="before"/>) against its rows now (<paramref name="after"/>), both in order,
    /// walked together. Rows unchanged by the tick are the same objects in both, so most steps need no
    /// comparison. A row whose rank and weight are unchanged emits nothing and is never widened.
    /// </summary>
    private void EmitDiff(ZSetBuilder<TOutRow, Z64> builder, List<(TInRow Row, long Weight)> before, List<(TInRow Row, long Weight)> after)
    {
        var old = default(Ranker);
        var now = default(Ranker);
        var ranks = _function != RankFunction.RowNumber;
        int i = 0, j = 0;
        while (i < before.Count || j < after.Count)
        {
            int c;
            if (i >= before.Count)
            {
                c = 1;
            }
            else if (j >= after.Count)
            {
                c = -1;
            }
            else
            {
                c = ReferenceEquals(before[i].Row, after[j].Row) ? 0 : _order.Compare(before[i].Row, after[j].Row);
            }

            TInRow row;
            long was = 0, isNow = 0;
            if (c <= 0)
            {
                (row, was) = before[i++];
                if (c == 0)
                {
                    isNow = after[j++].Weight;
                }
            }
            else
            {
                (row, isNow) = after[j++];
            }

            // Tie-group boundaries, one comparison per version unless both versions' previous rows
            // are the same row.
            bool oldStarts = false, newStarts = false;
            if (ranks)
            {
                if (was > 0)
                {
                    oldStarts = old.Previous is null || _sortKeyOnly.Compare(old.Previous, row) != 0;
                }

                if (isNow > 0)
                {
                    newStarts = was > 0 && ReferenceEquals(old.Previous, now.Previous) && old.Previous is not null
                        ? oldStarts
                        : now.Previous is null || _sortKeyOnly.Compare(now.Previous, row) != 0;
                }
            }

            // (Previous is read above before Next moves it on.)
            var oldRank = was > 0 ? checked(old.Next(_function, row, was, oldStarts) + _offsetOld) : 0;
            var newRank = isNow > 0 ? checked(now.Next(_function, row, isNow, newStarts) + _offsetNew) : 0;
            if (was == isNow && oldRank == newRank)
            {
                continue;
            }

            if (!ranks)
            {
                // Positions (oldRank, oldRank + was] become (newRank, newRank + isNow]; the overlap stays.
                // Each loop counts copies below the count, not positions, so a range ending at MAX
                // stops there instead of wrapping (#65 review); a range past MAX raises here.
                var oldEnd = checked(oldRank + was);
                var newEnd = checked(newRank + isNow);
                for (long copy = 0; copy < was; copy++)
                {
                    var p = oldRank + copy + 1;
                    if (p <= newRank || p > newEnd)
                    {
                        builder.Add(_widen(row, p), new Z64(-1));
                    }
                }

                for (long copy = 0; copy < isNow; copy++)
                {
                    var p = newRank + copy + 1;
                    if (p <= oldRank || p > oldEnd)
                    {
                        builder.Add(_widen(row, p), new Z64(1));
                    }
                }

                continue;
            }

            if (was > 0 && isNow > 0 && oldRank == newRank)
            {
                builder.Add(_widen(row, newRank), new Z64(isNow - was));
                continue;
            }

            if (was > 0)
            {
                builder.Add(_widen(row, oldRank), new Z64(-was));
            }

            if (isNow > 0)
            {
                builder.Add(_widen(row, newRank), new Z64(isNow));
            }
        }
    }

    /// <summary>Emit the +/- weights moving <paramref name="oldWindow"/> to <paramref name="newWindow"/>.</summary>
    private static void EmitWindowDiff(
        ZSetBuilder<TOutRow, Z64> builder,
        Dictionary<TOutRow, long> newWindow,
        Dictionary<TOutRow, long> oldWindow)
    {
        foreach (var (row, weight) in newWindow)
        {
            oldWindow.TryGetValue(row, out var old);
            if (weight != old)
            {
                builder.Add(row, new Z64(weight - old));
            }
        }

        foreach (var (row, old) in oldWindow)
        {
            if (!newWindow.ContainsKey(row))
            {
                builder.Add(row, new Z64(-old));
            }
        }
    }

    /// <summary>A partition's widened output: every row with its rank, keyed by the widened row
    /// (ROW_NUMBER: one row of weight 1 per copy; RANK / DENSE_RANK: the row's whole weight).</summary>
    private Dictionary<TOutRow, long> ComputeWindow(List<(TInRow Row, long Weight)> rows, long offset)
    {
        var result = new Dictionary<TOutRow, long>(rows.Count);
        var ranker = default(Ranker);
        foreach (var (row, weight) in rows)
        {
            if (weight <= 0)
            {
                continue;
            }

            var starts = _function != RankFunction.RowNumber
                && (ranker.Previous is null || _sortKeyOnly.Compare(ranker.Previous, row) != 0);
            var rank = checked(ranker.Next(_function, row, weight, starts) + offset);
            if (_function == RankFunction.RowNumber)
            {
                _ = checked(rank + weight);
                for (long k = 0; k < weight; k++)
                {
                    result[_widen(row, rank + k + 1)] = 1; // #65 review: k stops below weight, never wraps
                }
            }
            else
            {
                result[_widen(row, rank)] = weight;
            }
        }

        return result;
    }

    /// <summary>
    /// Give up every row (a range rank re-splitting, §5.50): retract the whole output, last emitted
    /// with the old offset, into <paramref name="retract"/>, and return the rows in order. The
    /// operator is empty afterwards. Managed state only.
    /// </summary>
    internal List<(TInRow Row, long Weight)> Evict(ZSetBuilder<TOutRow, Z64> retract)
    {
        if (_store is not null)
        {
            throw new InvalidOperationException("Evict needs managed state.");
        }

        PromoteAll();
        var rows = new List<(TInRow Row, long Weight)>(_accum.Values.Sum(b => b.Count));
        foreach (var key in _accum.Keys)
        {
            var current = Current(key);
            var window = _window.Remove(key, out var stored) ? stored : ComputeWindow(current, _offsetOld);
            foreach (var (row, weight) in window)
            {
                retract.Add(row, new Z64(-weight));
            }

            rows.AddRange(current);
        }

        _accum.Clear();
        _window.Clear();
        if (rows.Count > 0)
        {
            _changes.Record(ZSet.FromEntries(rows.Select(e => (e.Row, new Z64(-e.Weight)))));
        }

        return rows;
    }

    /// <summary>Every row and its weight, partition by partition (a range rank's re-split sample, §5.50).
    /// Managed state only.</summary>
    internal IEnumerable<(TInRow Row, long Weight)> Rows()
    {
        if (_store is not null)
        {
            throw new InvalidOperationException("Rows needs managed state.");
        }

        PromoteAll();
        foreach (var bucket in _accum.Values)
        {
            foreach (var (row, weight) in bucket)
            {
                yield return (row, weight);
            }
        }
    }

    /// <summary>The sum of every row's weight (a range rank restored without its count, §5.50).</summary>
    internal long TotalWeight()
    {
        if (_store is not null)
        {
            throw new InvalidOperationException("TotalWeight needs managed state.");
        }

        PromoteAll();
        Int128 total = 0; // #49: exact, narrowed once
        foreach (var bucket in _accum.Values)
        {
            foreach (var weight in bucket.Values)
            {
                total += weight;
            }
        }

        return checked((long)total);
    }

    // A fresh object even when empty: the shared ZSet.Empty must never carry checkpoint tracking.
    private ZSet<TInRow, Z64> SnapshotNow() =>
        _store is not null
            ? ZSet.FromEntries(_store.All().Select(e => (As<TInRow>(e.Row), new Z64(e.Weight))))
        : _accum.Count == 0
            ? ZSet<TInRow, Z64>.NewMutable()
            : ZSet.FromEntries(_accum.SelectMany(p => p.Value.Select(kv => (kv.Key, new Z64(kv.Value)))));

    // A partition a lazily restored operator has not touched yet: read its rows from cold before
    // the delta lands. Nothing else is rebuilt: the emitted ranking is its rows' ranking.
    private void Fault(TKey key)
    {
        if (_lazy!.Take(key) is not { Count: > 0 } rows)
        {
            return;
        }

        if (_store is not null)
        {
            IntegrateBlocks(rows);
            return;
        }

        var bucket = new SortedDictionary<TInRow, long>(_order);
        foreach (var (row, weight) in rows)
        {
            bucket[row] = weight;
        }

        _accum[key] = bucket;
    }

    // Read every partition still cold (a whole-state write).
    private void PromoteAll()
    {
        if (_lazy is null)
        {
            return;
        }

        if (_store is not null)
        {
            IntegrateBlocks([.. _lazy.TakeAll().Select(e => (e.Row, e.Weight))]);
            _lazy = null;
            return;
        }

        foreach (var (key, row, weight) in _lazy.TakeAll())
        {
            if (!_accum.TryGetValue(key, out var bucket))
            {
                bucket = new SortedDictionary<TInRow, long>(_order);
                _accum[key] = bucket;
            }

            bucket[row] = weight;
        }

        _lazy = null;
    }

    // A store as this operator builds one: its own, or a scratch one to read another's files into (a
    // re-shard, or a restore without a store of its own).
    private readonly Func<Blocks.OrderedPartitionStore>? _newStore;

    async ValueTask<ZSet<StructuralRow, Z64>?> IStoreSnapshot.ReadStoreRowsAsync(ISnapshotReader reader, CancellationToken cancellationToken)
    {
        if (_newStore is null)
        {
            return null;
        }

        var scratch = _newStore();
        return await scratch.TryLoadAsync(reader, StoreFiles, cancellationToken).ConfigureAwait(false)
            ? ZSet.FromEntries(scratch.All().Select(e => (e.Row, new Z64(e.Weight))))
            : null;
    }

    /// <summary>The store's checkpoint files' base name (§3g).</summary>
    internal const string StoreFiles = "store";

    public ValueTask SaveAsync(ISnapshotWriter writer, CancellationToken cancellationToken = default)
    {
        if (_snapshotCodec is null)
        {
            throw new NotSupportedException(
                "PartitionedRankOp was constructed without a snapshot codec; pass one to " +
                "CircuitBuilder.PartitionedRank to enable Snapshot.WriteAsync/ReadAsync.");
        }

        // Flatten every partition into one Z-set; the partition key is recovered
        // from each row on load, so it need not be stored separately.
        // Saved in partition order (when the partition hash is stable), so a lazy restore reads a
        // partition as one block. While partitions are still cold, the snapshot holds only those in
        // memory, and FullState reads the rest for a write that needs every row.
        if (_store is not null && _store.CanSave(writer))
        {
            // The store's own files, nothing decoded (docs/design-bounded-memory.md §3g).
            PromoteAll();
            return _store.SaveAsync(writer, StoreFiles, cancellationToken);
        }

        if (_store is not null)
        {
            _store.DropCache();

            // As the window operators (§3.22): nothing is decoded for a checkpoint that writes only
            // the changes since the last; FullState decodes everything for a whole write.
            var empty = ZSet<TInRow, Z64>.NewMutable();
            _changes.Attach(
                empty,
                LazyPartitions<TKey, TInRow>.PartitionOrder(_partitionOf),
                () => { PromoteAll(); return SnapshotNow(); },
                _store.Entries + (_lazy?.ColdCount ?? 0));
            return SaveStoreAsync(writer, empty, cancellationToken);
        }

        var snapshot = SnapshotNow();
        _changes.Attach(
            snapshot,
            LazyPartitions<TKey, TInRow>.PartitionOrder(_partitionOf),
            _lazy is null ? null : () => { PromoteAll(); return SnapshotNow(); },
            _lazy is null ? null : snapshot.Count + _lazy.ColdCount);
        return _snapshotCodec.SaveAsync(writer, "trace.arrows", snapshot, cancellationToken);
    }

    // The store's snapshot, and with an evicting block cache its record's backing runs (§3.7).
    private async ValueTask SaveStoreAsync(ISnapshotWriter writer, ZSet<TInRow, Z64> empty, CancellationToken cancellationToken)
    {
        await _store!.SaveBackingAsync(writer, "record.backing", cancellationToken).ConfigureAwait(false);
        await _snapshotCodec!.SaveAsync(writer, "trace.arrows", empty, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask LoadAsync(ISnapshotReader reader, CancellationToken cancellationToken = default)
    {
        if (_snapshotCodec is null)
        {
            throw new NotSupportedException("PartitionedRankOp was constructed without a snapshot codec.");
        }

        if (_store is not null && await _store.TryLoadAsync(reader, StoreFiles, cancellationToken).ConfigureAwait(false))
        {
            // The store's own files (§3g), adopted lazily.
            _accum.Clear();
            _window.Clear();
            _lazy = null;
            return;
        }

        // A store's files, for an operator that holds rows (blocks were on when it was saved).
        var rows = _store is null && await ((IStoreSnapshot)this).ReadStoreRowsAsync(reader, cancellationToken).ConfigureAwait(false) is { } saved
            ? (ZSet<TInRow, Z64>)(object)saved
            : null;
        if (rows is null
            && _snapshotCodec is IColdRowLoader<TInRow> coldLoader
            && LazyPartitions<TKey, TInRow>.PartitionOrder(_partitionOf) is not null
            && await coldLoader.LoadColdAsync(reader, "trace.arrows", cancellationToken).ConfigureAwait(false) is { } cold)
        {
            // Lazily restored: partitions are read as deltas touch them (Fault).
            _accum.Clear();
            _window.Clear();
            _store?.Clear();
            _lazy = new LazyPartitions<TKey, TInRow>(cold, _partitionOf, _accum.Comparer);
            _changes.Restored(cold, cold.Count);
            return;
        }

        _lazy = null;
        var loaded = rows ?? await _snapshotCodec.LoadAsync(reader, "trace.arrows", cancellationToken).ConfigureAwait(false);
        _changes.Restored(loaded);
        _accum.Clear();
        _window.Clear();
        if (_store is not null)
        {
            _store.Clear();
            IntegrateBlocks([.. loaded.Where(kv => kv.Value.Value != 0).Select(kv => (kv.Key, kv.Value.Value))]);
            return;
        }

        // The loaded accumulation is the current state; the ranking it implies is already
        // materialised downstream, and is recomputed from it when a partition is next touched.
        foreach (var (row, weight) in loaded)
        {
            if (weight.Value == 0)
            {
                continue;
            }

            var key = _partitionOf(row);
            if (!_accum.TryGetValue(key, out var bucket))
            {
                bucket = new SortedDictionary<TInRow, long>(_order);
                _accum[key] = bucket;
            }

            bucket[row] = weight.Value;
        }
    }

    public string SchemaFingerprint => _snapshotCodec?.SchemaFingerprint ?? string.Empty;
}
