// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.InteropServices;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Operators.Stateful;

/// <summary>
/// The time-driven temporal filter (the <c>mz_now()</c>-style advancing-clock
/// predicate). Integrates the input into a multiset and, each tick, emits the
/// change in the set of rows valid under an advancing logical clock. Validity is
/// a per-row window affine in the row's time-key <c>e</c>: a row is valid at
/// logical time <c>now</c> iff
/// <c>now {&gt;|&gt;=} e + appearOffset</c> (lower bound) and
/// <c>now {&lt;|&lt;=} e + disappearOffset</c> (upper bound).
/// </summary>
/// <remarks>
/// <para>Unlike a stateless filter, validity changes <i>as the clock advances,
/// with no new input</i>. A step reads only the rows that arrived in it and the
/// rows whose bound the clock crossed (#255), which it finds in two min-heaps by
/// time key: the rows still to appear, and the appeared rows still to disappear.
/// Time-key order is the order of both bounds, since adding an offset, even a
/// saturating one, never reorders keys. The clock is read from a monotone
/// <see cref="IFrontier"/> the host advances before each
/// <see cref="RootCircuit.Step"/>.</para>
/// <para><b>Deletes.</b> A heap can't remove from its middle, so a row whose weight
/// becomes 0 while a heap holds it stays, at weight 0, until the clock reaches it or
/// such rows outnumber the others (<see cref="DropDeadRows"/>). Each row is thus in
/// at most one heap, once, and is never emitted twice.</para>
/// <para><b>State GC.</b> Once the clock passes a row's upper bound the row can
/// never be valid again (the clock only moves forward), so it is retracted and
/// dropped. Rows with no upper bound are
/// retained — a filter like <c>e &lt;= NOW()</c> keeps everything that has ever
/// appeared, which is inherent to its semantics.</para>
/// </remarks>
internal sealed class TemporalFilterOp<TRow> : IOperator, ISnapshotable, IIntrospectable
    where TRow : notnull
{
    private readonly Stream<ZSet<TRow, Z64>> _input;
    private readonly Stream<ZSet<TRow, Z64>> _output;
    private readonly Func<TRow, long?> _timeKey;
    private readonly long? _appearOffset;
    private readonly bool _appearInclusive;
    private readonly long? _disappearOffset;
    private readonly bool _disappearInclusive;
    private readonly IFrontier _clock;
    private readonly IZSetTraceCodec<TRow, Z64>? _snapshotCodec;

    // The integrated input: row -> accumulated weight. Holds no row that can never be valid again
    // (expired, or a NULL time key). A weight of 0 is a deleted row that a heap still holds.
    private readonly Dictionary<TRow, long> _accum = new();

    // The rows of _accum whose next bound the clock has not reached, by time key: those that have not
    // appeared, and those that have and will disappear. An appeared row with no upper bound is in neither.
    private PriorityQueue<TRow, long> _toAppear = new();
    private PriorityQueue<TRow, long> _toDisappear = new();

    // How many rows of _accum have weight 0.
    private int _dead;

    public TemporalFilterOp(
        Stream<ZSet<TRow, Z64>> input,
        Stream<ZSet<TRow, Z64>> output,
        Func<TRow, long?> timeKey,
        long? appearOffsetMicros,
        bool appearInclusive,
        long? disappearOffsetMicros,
        bool disappearInclusive,
        IFrontier clock,
        IZSetTraceCodec<TRow, Z64>? snapshotCodec = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(timeKey);
        ArgumentNullException.ThrowIfNull(clock);

        _input = input;
        _output = output;
        _timeKey = timeKey;
        _appearOffset = appearOffsetMicros;
        _appearInclusive = appearInclusive;
        _disappearOffset = disappearOffsetMicros;
        _disappearInclusive = disappearInclusive;
        _clock = clock;
        _snapshotCodec = snapshotCodec;
    }

    public string MetricName => "TemporalFilter";

    public long RetainedRows => _accum.Count - _dead;

    /// <summary>The resident-bytes estimate (docs/design-memory-limits.md, D4).</summary>
    public MemoryEstimate Memory => MemoryEstimate.Managed(_accum.Count);

    public long LastOutputRows => _output.LastCount;

    public long? GcFrontier => Metric.Frontier(_clock);

    public long GcDroppedTotal => 0;

    public void Step()
    {
        var delta = _input.Current;
        var now = _clock.Value;
        var output = new Changes(delta.Count);

        // The clock first, so that the delta meets only rows whose state is that of `now`.
        CrossBounds(now, ref output);
        if (!delta.IsEmpty)
        {
            foreach (var (row, dw) in delta)
            {
                Apply(row, dw.Value, now, ref output);
            }
        }

        // With or without input: the clock alone can retire the other rows.
        if (_dead > _accum.Count - _dead)
        {
            DropDeadRows();
        }

        _output.SetCurrent(output.Build());
    }

    /// <summary>Emits the rows whose bound the clock has reached since the last step, and moves them on.</summary>
    private void CrossBounds(long now, ref Changes output)
    {
        // In this order: a row that appears now waits for its upper bound from now on.
        CrossBounds(ref _toAppear, now, ref output);
        CrossBounds(ref _toDisappear, now, ref output);
    }

    private void CrossBounds(ref PriorityQueue<TRow, long> heap, long now, ref Changes output)
    {
        var appearing = ReferenceEquals(heap, _toAppear);
        var few = heap.Count / 8;
        for (var crossed = 0; heap.TryPeek(out var row, out var key) && IsReached(key); crossed++)
        {
            if (crossed > few)
            {
                // Much of the heap crosses at once (the clock jumped): reading all of it once is
                // cheaper than dequeuing row by row.
                var rest = new List<(TRow, long)>();
                foreach (var (r, k) in heap.UnorderedItems)
                {
                    if (IsReached(k))
                    {
                        Cross(r, k, ref output);
                    }
                    else
                    {
                        rest.Add((r, k));
                    }
                }

                heap = new PriorityQueue<TRow, long>(rest);
                return;
            }

            heap.Dequeue();
            Cross(row, key, ref output);
        }

        // A window can close before it opens, so a row yet to appear may also expire.
        bool IsReached(long key) => HasExpired(now, key) || (appearing && HasAppeared(now, key));

        void Cross(TRow row, long key, ref Changes output)
        {
            if (HasExpired(now, key))
            {
                _accum.Remove(row, out var last);
                if (last == 0)
                {
                    _dead--;
                }
                else if (!appearing)
                {
                    output.Add(row, -Emitted(last));
                }

                return;
            }

            var weight = _accum[row];
            if (weight == 0)
            {
                _accum.Remove(row);
                _dead--;
                return;
            }

            output.Add(row, Emitted(weight));
            if (_disappearOffset is not null)
            {
                _toDisappear.Enqueue(row, key);
            }
        }
    }

    /// <summary>Integrates one input change into the state, which is that of <paramref name="now"/>.</summary>
    private void Apply(TRow row, long change, long now, ref Changes output)
    {
        // A row that can never be valid again is not kept, whatever its weight: a NULL time key is never
        // valid, and an expired row stays expired (its key is fixed, the clock only moves forward). So a
        // delete arriving after expiry leaves no −1 entry behind.
        if (_timeKey(row) is not { } key || HasExpired(now, key))
        {
            return;
        }

        ref var weight = ref CollectionsMarshal.GetValueRefOrAddDefault(_accum, row, out var held);
        var old = weight;
        var next = checked(old + change); // #55: a held weight must fit
        weight = next;

        var appeared = HasAppeared(now, key);
        if (appeared)
        {
            output.Add(row, Emitted(next) - Emitted(old));
        }

        if (!held)
        {
            File(row, key, appeared);
        }
        else if (old == 0)
        {
            _dead--;
        }

        if (next == 0)
        {
            if (appeared && _disappearOffset is null)
            {
                _accum.Remove(row); // in no heap
            }
            else
            {
                _dead++;
            }
        }
    }

    /// <summary>Puts a new row of <see cref="_accum"/> in the heap of its next bound, if it has one.</summary>
    private void File(TRow row, long key, bool appeared)
    {
        if (!appeared)
        {
            _toAppear.Enqueue(row, key);
        }
        else if (_disappearOffset is not null)
        {
            _toDisappear.Enqueue(row, key);
        }
    }

    /// <summary>Drops the rows of weight 0 from the state and its heaps. It reads every row the heaps
    /// hold, so it runs only when such rows outnumber the others: a constant cost for each delete.</summary>
    private void DropDeadRows()
    {
        _toAppear = Live(_toAppear);
        _toDisappear = Live(_toDisappear);

        PriorityQueue<TRow, long> Live(PriorityQueue<TRow, long> heap)
        {
            var live = new List<(TRow, long)>();
            foreach (var (row, key) in heap.UnorderedItems)
            {
                // Found here, where each dead row is once, and not by walking _accum: a Dictionary's
                // walk also reads the slots of rows long removed, as many as it ever held at once.
                if (_accum[row] != 0)
                {
                    live.Add((row, key));
                }
                else
                {
                    _accum.Remove(row);
                    _dead--;
                }
            }

            return new PriorityQueue<TRow, long>(live);
        }
    }

    /// <summary>What a valid row of this weight contributes to the output: only a positive weight does.</summary>
    private static long Emitted(long weight) => Math.Max(weight, 0);

    /// <summary>True once the clock has reached the row's lower bound.</summary>
    private bool HasAppeared(long now, long key)
    {
        if (_appearOffset is not { } a)
        {
            return true;
        }

        var lower = SaturatingAdd(key, a);
        return !(_appearInclusive ? now < lower : now <= lower);
    }

    /// <summary>True once the clock has moved past the row's upper bound for
    /// good (so it can be GC'd). Rows with no upper bound never expire.</summary>
    private bool HasExpired(long now, long key)
    {
        if (_disappearOffset is not { } d)
        {
            return false;
        }

        var upper = SaturatingAdd(key, d);
        return _disappearInclusive ? now > upper : now >= upper;
    }

    private static long SaturatingAdd(long a, long b)
    {
        var sum = unchecked(a + b);
        // Overflow iff the operands share a sign that differs from the result's.
        if (((a ^ sum) & (b ^ sum)) < 0)
        {
            return b > 0 ? long.MaxValue : long.MinValue;
        }

        return sum;
    }

    public ValueTask SaveAsync(ISnapshotWriter writer, CancellationToken cancellationToken = default)
    {
        if (_snapshotCodec is null)
        {
            throw new NotSupportedException(
                "TemporalFilterOp was constructed without a snapshot codec; pass one to " +
                "CircuitBuilder.TemporalFilter to enable Snapshot.WriteAsync/ReadAsync.");
        }

        var snapshot = ZSet.FromEntries(_accum.Where(kv => kv.Value != 0).Select(kv => (kv.Key, new Z64(kv.Value))));
        return _snapshotCodec.SaveAsync(writer, "trace.arrows", snapshot, cancellationToken);
    }

    public async ValueTask LoadAsync(ISnapshotReader reader, CancellationToken cancellationToken = default)
    {
        if (_snapshotCodec is null)
        {
            throw new NotSupportedException("TemporalFilterOp was constructed without a snapshot codec.");
        }

        var loaded = await _snapshotCodec.LoadAsync(reader, "trace.arrows", cancellationToken).ConfigureAwait(false);
        _accum.Clear();
        _toAppear.Clear();
        _toDisappear.Clear();
        _dead = 0;

        // The snapshot is end-of-tick T; the clock has already been restored to
        // its value at T (Snapshot.ReadAsync restores it before loading
        // operators), so a row filed here as appeared is one downstream
        // operators were restored with — the next Step emits only the genuine
        // delta, not a re-insert of the whole window.
        var now = _clock.Value;
        foreach (var (row, weight) in loaded)
        {
            if (weight.Value != 0 && _timeKey(row) is { } key && !HasExpired(now, key))
            {
                _accum[row] = weight.Value;
                File(row, key, HasAppeared(now, key));
            }
        }
    }

    public string SchemaFingerprint => _snapshotCodec?.SchemaFingerprint ?? string.Empty;

    /// <summary>A step's output. The builder is made on the first change, so that an idle step makes none.</summary>
    private struct Changes(int capacity)
    {
        private ZSetBuilder<TRow, Z64>? _builder;

        public void Add(TRow row, long weight)
        {
            if (weight != 0)
            {
                (_builder ??= new ZSetBuilder<TRow, Z64>(capacity)).Add(row, new Z64(weight));
            }
        }

        public readonly ZSet<TRow, Z64> Build() => _builder?.Build() ?? ZSet<TRow, Z64>.Empty;
    }
}
