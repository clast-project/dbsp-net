// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.IO;

namespace DbspNet.Core.Operators.Stateful;

/// <summary>
/// Input-side lateness enforcement and frontier source. For a stream carrying
/// a monotone (event-time-like) column, it:
/// <list type="number">
///   <item>drops rows whose monotone value is strictly below the current
///         frontier (a contract violation — they would touch state already
///         collected downstream), counting them;</item>
///   <item>tracks the maximum monotone value seen and advances the supplied
///         <see cref="MutableFrontier"/> to <c>maxSeen − lateness</c>.</item>
/// </list>
/// The same <see cref="MutableFrontier"/> is wired into downstream stateful
/// operators' GC, so the drop here is what keeps the frontier safe: no row
/// below the frontier ever reaches a trace whose sub-frontier state has been
/// reclaimed.
/// </summary>
/// <remarks>
/// The drop threshold is the frontier as it stood at the <i>start</i> of the
/// tick (advanced by prior ticks); the frontier then advances using this tick's
/// max. So a single batch is admitted/dropped against the prior watermark, and
/// downstream GC for the same tick uses the freshly-advanced one.
/// <para>
/// <c>maxSeen</c> is persisted (<see cref="ISnapshotable"/>): on restore the
/// frontier is re-advanced immediately, so the late-drop stays consistent with
/// the GC'd downstream traces that were restored alongside it.
/// </para>
/// <para>
/// <b>Parallel.</b> Each replica sees only its shard, so its own max would drop different rows than
/// the serial path. The operator therefore joins a <see cref="GlobalMaxReduction"/>: after every
/// parallel step the max over the workers' <c>maxSeen</c>, in every process, is handed back to
/// each (<see cref="AdoptGlobalMax"/>), so every replica starts the next tick from the same
/// frontier as the serial path would. Within a tick a replica's frontier advances by its own shard's
/// max, which is never above the serial in-tick value, so GC stays sound. State that every worker holds a copy of
/// is collected by the frontier they agreed on (<see cref="MutableFrontier.Agreed"/>). A snapshot is taken
/// between steps, so every replica persists the same (global) value
/// (docs/design-parallel-frontier.md).
/// </para>
/// </remarks>
internal sealed class LatenessOperator<TRow> : IOperator, ISnapshotable, IIntrospectable, IGlobalMaxParticipant
    where TRow : notnull
{
    private const string StateFile = "frontier.bin";

    private readonly Stream<ZSet<TRow, Z64>> _input;
    private readonly Stream<ZSet<TRow, Z64>> _output;
    private readonly Func<TRow, long> _monotone;
    private readonly long _lateness;
    private readonly MutableFrontier _frontier;
    private long _maxSeen;
    private bool _hasMax;
    private long _droppedCount;

    // The rows dropped this tick, with their weights (error_view's late rows); null when nothing reads them.
    private readonly Stream<ZSet<TRow, Z64>>? _late;

    public LatenessOperator(
        Stream<ZSet<TRow, Z64>> input,
        Stream<ZSet<TRow, Z64>> output,
        Func<TRow, long> monotone,
        long lateness,
        MutableFrontier frontier,
        Stream<ZSet<TRow, Z64>>? late = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(monotone);
        ArgumentNullException.ThrowIfNull(frontier);
        if (lateness < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(lateness), lateness, "lateness must be non-negative");
        }

        _input = input;
        _output = output;
        _monotone = monotone;
        _lateness = lateness;
        _frontier = frontier;
        _late = late;
    }

    /// <summary>Total rows dropped as late so far. Exposed for tests / observability.</summary>
    internal long DroppedCount => _droppedCount;

    /// <summary>Whether it hands over the rows it drops (something reads <c>error_view</c>).</summary>
    internal bool EmitsLateRows => _late is not null;

    // Input-side, so it retains no trace; its GcFrontier is the watermark it
    // advertises and GcDroppedTotal is the late-row drops it enforces.
    public string MetricName => "Lateness";

    public long RetainedRows => 0;

    /// <summary>The resident-bytes estimate (docs/design-memory-limits.md, D4).</summary>
    public MemoryEstimate Memory => default;

    public long LastOutputRows => _output.LastCount;

    public long? GcFrontier => Metric.Frontier(_frontier);

    public long GcDroppedTotal => _droppedCount;

    public string SchemaFingerprint => string.Empty; // schemaless scalar state

    public void Step()
    {
        var delta = _input.Current;
        if (delta.IsEmpty)
        {
            _output.SetCurrent(ZSet<TRow, Z64>.Empty);
            _late?.SetCurrent(ZSet<TRow, Z64>.Empty);
            return;
        }

        var threshold = _frontier.Value; // frontier as of prior ticks
        var localMax = long.MinValue;
        var sawAny = false;
        var anyLate = false;

        // One scan for the max and for whether anything is late. A late row is below
        // maxSeen − lateness ≤ maxSeen, so it never raises the max: the max over every row is the max
        // over the admitted ones. With no frontier yet (MinValue) nothing is late.
        foreach (var (row, _) in delta)
        {
            var t = _monotone(row);
            if (t < threshold)
            {
                anyLate = true;
            }
            else if (!sawAny || t > localMax)
            {
                localMax = t;
                sawAny = true;
            }
        }

        var filtered = delta;
        var late = ZSet<TRow, Z64>.Empty;
        if (anyLate)
        {
            // Drops only late rows, so the input count is a tight upper bound. Late rows are rare, so
            // only a tick that has one pays the copy; every other tick passes the delta through.
            var b = new ZSetBuilder<TRow, Z64>(delta.Count);
            var dropped = _late is null ? null : new ZSetBuilder<TRow, Z64>();
            foreach (var (row, w) in delta)
            {
                if (_monotone(row) < threshold)
                {
                    _droppedCount++;
                    dropped?.Add(row, w);
                    continue;
                }

                b.Add(row, w);
            }

            filtered = b.Build();
            late = dropped?.Build() ?? late;
        }

        _output.SetCurrent(filtered);
        _late?.SetCurrent(late);

        if (sawAny && (!_hasMax || localMax > _maxSeen))
        {
            _maxSeen = localMax;
            _hasMax = true;
        }

        if (_hasMax)
        {
            _frontier.AdvanceTo(SaturatingSub(_maxSeen, _lateness));
        }
    }

    public async ValueTask SaveAsync(ISnapshotWriter writer, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(writer);
        var buffer = new byte[9];
        buffer[0] = _hasMax ? (byte)1 : (byte)0;
        BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(1), _maxSeen);

        await using var file = await writer.CreateAsync(StateFile, cancellationToken).ConfigureAwait(false);
        await using var stream = file.AsStream();
        await stream.WriteAsync(buffer, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask LoadAsync(ISnapshotReader reader, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(reader);
        if (!await reader.ExistsAsync(StateFile, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        await using var file = await reader.OpenReadAsync(StateFile, cancellationToken).ConfigureAwait(false);
        await using var stream = file.AsStream();
        var buffer = new byte[9];
        var read = 0;
        while (read < buffer.Length)
        {
            var n = await stream.ReadAsync(buffer.AsMemory(read), cancellationToken).ConfigureAwait(false);
            if (n == 0)
            {
                break;
            }

            read += n;
        }

        _hasMax = buffer[0] != 0;
        _maxSeen = BinaryPrimitives.ReadInt64LittleEndian(buffer.AsSpan(1));
        if (_hasMax)
        {
            // Re-advance the frontier so the late-drop resumes consistently
            // with the GC'd downstream state restored alongside this op.
            _frontier.AdvanceTo(SaturatingSub(_maxSeen, _lateness));

            // Every worker saved the same (global) maximum.
            _frontier.Agree();
        }
    }

    bool IGlobalMaxParticipant.TryGetLocalMax(out long max)
    {
        max = _maxSeen;
        return _hasMax;
    }

    void IGlobalMaxParticipant.AdoptGlobalMax(long max)
    {
        if (!_hasMax || max > _maxSeen)
        {
            _maxSeen = max;
            _hasMax = true;
        }

        _frontier.AdvanceTo(SaturatingSub(_maxSeen, _lateness));
        _frontier.Agree();
    }

    private static long SaturatingSub(long a, long b) =>
        a < long.MinValue + b ? long.MinValue : a - b;
}
