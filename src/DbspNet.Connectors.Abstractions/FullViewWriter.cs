// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using DbspNet.Arrow;

namespace DbspNet.Connectors.Abstractions;

/// <summary>An Incremental output's state that a streamed first write reads and sets (ProgramRunner's).</summary>
internal interface IStreamedFirstWrite
{
    /// <summary>Whether the current write has called the sink.</summary>
    bool Handed { get; set; }

    /// <summary>Whether the sink took the current write and committed it.</summary>
    bool Committed { get; set; }

    /// <summary>The whole view is written: later writes carry changes.</summary>
    void MarkWritten();
}

/// <summary>
/// A view's full write streamed one batch at a time (issue #71; docs/design-memory-limits.md §7.3, §7.7): from the view's
/// blocks, else by rows, into one set of batch buffers reused for every full write of one output write. Shared by
/// <see cref="ProgramRunner"/> and <see cref="PipelineRunner"/> (§7.8). Not thread-safe: one output write at a time.
/// </summary>
internal sealed class FullViewWriter
{
    // Diagnostic: DBSPNET_OUTPUT_TRACE=<file> also gets each streamed write's runner-side times.
    private static readonly string? OutputTrace = DbspNet.Core.Configuration.DbspNetSettings.Current.OutputTrace;

    /// <summary>Full writes from a view's blocks (docs/design-bounded-memory.md §3h); on unless a test
    /// turns it off.</summary>
    internal bool ViewBlocks { get; set; } = true;

    /// <summary>Full writes made from a view's blocks so far (tests).</summary>
    internal int ViewBlockWrites { get; private set; }

    /// <summary>Whether the last full write from a view's blocks used native buffers (tests; D2).</summary>
    internal bool? LastViewBuildNative { get; private set; }

    /// <summary>Full writes from a view's blocks abandoned part way for the row path: a negative count or a block of
    /// another layout found after batches were written (tests; issue #71).</summary>
    internal int ViewBlockFallbacks { get; private set; }

    /// <summary>Full writes from a view's blocks the sink declined before anything was written, so the row path wrote
    /// the view (tests; a Delta table the streamed append cannot write, design-memory-limits.md §7.6).</summary>
    internal int ViewBlockDeclines { get; private set; }

    /// <summary>Full writes streamed by rows so far (tests; issue #71, design-memory-limits.md §7.7).</summary>
    internal int ViewRowWrites { get; private set; }

    /// <summary>Full writes streamed by rows abandoned part way for a whole-view write: a parallel view's negative
    /// count found after batches were written (tests; issue #71).</summary>
    internal int ViewRowFallbacks { get; private set; }

    /// <summary>Full writes by rows whose sink declined the session after a first batch was built (tests: a sink without
    /// the streamed contract gets no batch built, so it never declines; issue #71).</summary>
    internal int ViewRowDeclines { get; private set; }

    /// <summary>The batches of the last full write streamed by rows (tests; issue #71).</summary>
    internal int LastViewRowBatches { get; private set; }

    /// <summary>Runs after a sink commits a write, before the runner counts it done (tests: a failure there).</summary>
    internal Action<string>? AfterSinkCommit { get; set; }

    /// <summary>The batches of the last full write from a view's blocks (tests; issue #71).</summary>
    internal int LastViewBlockBatches { get; private set; }

    /// <summary>The managed bytes the last output write's batch buffers held for reuse (tests; issue #71).</summary>
    internal long LastOutputBufferBytes { get; private set; }

    /// <summary>Called with the view's name just before an incremental write calls its sink (tests).</summary>
    internal Action<string>? BeforeSinkCall { get; set; }

    /// <summary>Called with the view's name and the batch's number (from 1) before each batch of a full write from
    /// blocks goes to the sink (tests; issue #71).</summary>
    internal Action<string, int>? BeforeViewBatch { get; set; }

    // One output write's batch buffers (issue #71): reused by every full write from blocks in it, one view after
    // another, and let go when the write ends, so a steady state of delta writes holds none.
    private DbspNet.Persistence.Blocks.ViewArrow.OutputBuffers? _outputBuffers;

    // The batch of a full write from blocks in flight, for an output write's budget error (issue #71): 0 when none.
    private (int Batch, int Rows, long Bytes) _writingBatch;

    /// <summary>The batch in flight, for an output write's budget error: (0, 0, 0) when none; rows and bytes -1 while
    /// it is being built.</summary>
    internal (int Batch, int Rows, long Bytes) WritingBatch => _writingBatch;

    /// <summary>Called after each streamed full write with the view's name, its build and sink times (Stopwatch ticks)
    /// and its rows (ProgramRunner's profile).</summary>
    internal Action<string, long, long, long>? Profiled { get; set; }

    /// <summary>Starts an output write: no batch in flight.</summary>
    internal void BeginOutputWrite() => _writingBatch = default;

    /// <summary>Ends an output write: its batch buffers go with it, so a steady state of delta writes holds none.</summary>
    internal void EndOutputWrite()
    {
        _outputBuffers?.Dispose();
        _outputBuffers = null;
    }

    /// <summary>Whether an output write's batch buffers are held (tests).</summary>
    internal bool HoldsBuffers => _outputBuffers is not null;

    // How a streamed full write ended.
    private enum StreamOutcome
    {
        // Committed: the write is done.
        Written,

        // Nothing reached the sink: the view cannot be read this way from the start. Try the next source.
        NotStarted,

        // The sink cannot stream this write (BeginViewWriteAsync or BeginViewAsync returned null), and staged nothing.
        Declined,

        // The source refused part way (a negative count, a block of another layout): the session was abandoned, nothing
        // committed. Try the next source.
        Refused,
    }

    // A view's full write, streamed (issue #71): each batch is built into the write's reused buffers and handed to the
    // sink's session before the next is built, so the write holds one batch, whatever the view's size. A Truncate
    // write (incremental null) replaces the sink's contents; an Incremental one is the connector's first write. First
    // from the view's blocks (docs/design-bounded-memory.md §3h; for Incremental only to a sink that takes block entries
    // as keys), then by rows (design-memory-limits.md §7.7). False, with nothing committed, when neither wrote it: the
    // sink cannot stream, or the rows refused (a parallel view with a negative count): the caller writes it whole.
    internal async ValueTask<bool> WriteFullStreamedAsync(
        IOutputConnector connector, RunnerOutput output, IStreamedFirstWrite? incremental, long tick, CancellationToken cancellationToken)
    {
        // A connector that does not implement BeginViewWriteAsync cannot stream: no batch is built for it. (An
        // Incremental write from blocks goes through IBlockOutputConnector instead.)
        var streams = StreamsFullWrites(connector);
        var fromBlocks = incremental is null ? streams : connector is IBlockOutputConnector;
        if (!streams && !fromBlocks)
        {
            return false;
        }

        var buffers = _outputBuffers ??= new DbspNet.Persistence.Blocks.ViewArrow.OutputBuffers(DbspNet.Persistence.Blocks.ViewArrow.Native);
        var arrowSchema = ArrowSchemaBridge.ToArrow(output.Schema);
        if (fromBlocks && ViewBlocks && output.ViewTraces is { } traces)
        {
            using var blocks = DbspNet.Persistence.Blocks.ViewStream.Open(arrowSchema, traces, buffers);
            if (blocks is not null)
            {
                var source = new BlockBatches(blocks);
                var outcome = await StreamFullAsync(
                    connector, output, incremental, source, BeginFrom(connector, incremental is not null, blocks: true, tick), tick, cancellationToken).ConfigureAwait(false);
                if (outcome == StreamOutcome.Written)
                {
                    ViewBlockWrites++;
                    LastViewBlockBatches = blocks.Batches;
                    return true;
                }

                if (outcome == StreamOutcome.Refused)
                {
                    ViewBlockFallbacks++;
                }
                else if (outcome == StreamOutcome.Declined)
                {
                    ViewBlockDeclines++;
                }
            }
        }

        if (!streams)
        {
            return false;
        }

        // Workers read in hash order have their equal rows summed, so a negative count on one does not refuse the stream
        // (issue #150); otherwise the stream refuses it and the caller writes the view whole.
        var ordered = output.EnumerateShardsInHashOrder();
        using var rows = DbspNet.Persistence.Blocks.RowStream.Open(
            output.Schema, arrowSchema, ordered ?? output.EnumerateShards(), buffers, hashOrdered: ordered is not null);
        var rowOutcome = await StreamFullAsync(
            connector, output, incremental, new RowBatches(rows), BeginFrom(connector, incremental is not null, blocks: false, tick), tick, cancellationToken).ConfigureAwait(false);
        if (rowOutcome == StreamOutcome.Written)
        {
            ViewRowWrites++;
            LastViewRowBatches = rows.Batches;
            return true;
        }

        if (rowOutcome == StreamOutcome.Refused)
        {
            ViewRowFallbacks++;
        }
        else if (rowOutcome == StreamOutcome.Declined)
        {
            ViewRowDeclines++;
        }

        return false;
    }

    // Whether the connector's type implements IOutputConnector.BeginViewWriteAsync rather than inheriting its default
    // (which returns null), by type, once.
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<Type, bool> StreamingTypes = new();

    internal static bool StreamsFullWrites(IOutputConnector connector) =>
        StreamingTypes.GetOrAdd(connector.GetType(), static type =>
        {
            var map = type.GetInterfaceMap(typeof(IOutputConnector));
            var at = Array.FindIndex(map.InterfaceMethods, m => m.Name == nameof(IOutputConnector.BeginViewWriteAsync));
            return map.TargetMethods[at].DeclaringType != typeof(IOutputConnector);
        });

    // The sink's session for a streamed full write: its block-entry session for an Incremental write from blocks, its
    // public one otherwise.
    private static Func<CancellationToken, ValueTask<IViewWriteSession?>> BeginFrom(IOutputConnector connector, bool incremental, bool blocks, long tick) =>
        incremental && blocks
            ? async ct => await ((IBlockOutputConnector)connector).BeginViewAsync(tick, ct).ConfigureAwait(false)
            : ct => connector.BeginViewWriteAsync(tick, ct);

    private async ValueTask<StreamOutcome> StreamFullAsync(
        IOutputConnector connector, RunnerOutput output, IStreamedFirstWrite? incremental, IOutputBatches source,
        Func<CancellationToken, ValueTask<IViewWriteSession?>> begin, long tick, CancellationToken cancellationToken)
    {
        var buffers = _outputBuffers!;
        var ba0 = OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true);
        long buildTicks = 0, sinkTicks = 0, buildBytes = 0;
        var b0 = Stopwatch.GetTimestamp();

        // The first batch is built before the sink is called: a view that cannot be read this way from the start
        // touches no sink. A batch being built is named without sizes (not known yet).
        _writingBatch = (1, -1, -1);
        var batch = source.Next();
        _writingBatch = default;
        buildTicks += Stopwatch.GetTimestamp() - b0;
        buildBytes += OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true) - ba0;
        if (source.Refused)
        {
            return StreamOutcome.NotStarted;
        }

        LastViewBuildNative = buffers.IsNative;
        BeforeSinkCall?.Invoke(connector.ViewName);
        if (incremental is not null)
        {
            incremental.Handed = true;
        }

        var session = await begin(cancellationToken).ConfigureAwait(false);
        if (session is null)
        {
            // The sink cannot take a streamed write (engineered-wood refuses the table, or the connector does not
            // stream): it staged nothing, and the caller writes the view another way (design-memory-limits.md §7.6).
            if (incremental is not null)
            {
                incremental.Handed = false;
            }

            return StreamOutcome.Declined;
        }

        try
        {
            while (batch is { } b)
            {
                _writingBatch = (source.Batches, b.Rows, b.Bytes);
                BeforeViewBatch?.Invoke(connector.ViewName, source.Batches);
                var w0 = Stopwatch.GetTimestamp();
                await source.AddAsync(session, keyed: incremental is not null, cancellationToken).ConfigureAwait(false);
                sinkTicks += Stopwatch.GetTimestamp() - w0;
                var n0 = Stopwatch.GetTimestamp();
                var nb0 = OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true);
                _writingBatch = (source.Batches + 1, -1, -1);
                batch = source.Next();
                buildTicks += Stopwatch.GetTimestamp() - n0;
                buildBytes += OutputTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true) - nb0;
            }

            _writingBatch = default;
            if (source.Refused)
            {
                // Batches written so far are abandoned with the session (deleted, never committed): the caller writes
                // the view another way, as a first write.
                return StreamOutcome.Refused;
            }

            var c0 = Stopwatch.GetTimestamp();
            await session.CompleteAsync(cancellationToken).ConfigureAwait(false);
            if (incremental is not null)
            {
                incremental.Committed = true;
            }

            AfterSinkCommit?.Invoke(connector.ViewName);
            sinkTicks += Stopwatch.GetTimestamp() - c0;
        }
        finally
        {
            // _writingBatch is left as it is on a failure: the output write's budget error names the batch.
            await session.DisposeAsync().ConfigureAwait(false);
        }

        LastOutputBufferBytes = buffers.HeldBytes;
        if (OutputTrace is { } trace)
        {
            var total = (GC.GetTotalAllocatedBytes(precise: true) - ba0) / 1048576.0;
            DbspNet.Core.Configuration.DiagnosticFile.Append(trace, FormattableString.Invariant(
                $"RUNNER-SPLIT {connector.ViewName} {source.Kind}={source.Batches} mat={buildTicks * 1000.0 / Stopwatch.Frequency:F0} apply={sinkTicks * 1000.0 / Stopwatch.Frequency:F0} rows={source.Rows} form_mib=0 arrow_mib={buildBytes / 1048576.0:F0} total_mib={total:F0}\n"));
        }

        if (incremental is not null)
        {
            incremental.MarkWritten();
        }

        Profiled?.Invoke(connector.ViewName, buildTicks, sinkTicks, source.Rows);
        return StreamOutcome.Written;
    }

    // A streamed full write's batches, from the view's blocks or its rows.
    private interface IOutputBatches
    {
        // "blocks" or "rows", for the output trace.
        string Kind { get; }

        bool Refused { get; }

        int Batches { get; }

        long Rows { get; }

        (int Rows, long Bytes)? Next();

        // The current batch to the session, keyed (Incremental: its block entries or rows) or not (Truncate).
        ValueTask AddAsync(IViewWriteSession session, bool keyed, CancellationToken cancellationToken);
    }

    private sealed class BlockBatches(DbspNet.Persistence.Blocks.ViewStream stream) : IOutputBatches
    {
        private DbspNet.Persistence.Blocks.ViewBatch? _batch;

        public string Kind => "blocks";

        public bool Refused => stream.Refused;

        public int Batches => stream.Batches;

        public long Rows => stream.Rows;

        public (int Rows, long Bytes)? Next()
        {
            _batch = stream.Next();
            return _batch is { } b ? (b.Batch.Length, b.Bytes) : null;
        }

        public ValueTask AddAsync(IViewWriteSession session, bool keyed, CancellationToken cancellationToken) =>
            keyed
                ? ((IBlockViewWriteSession)session).AddEntriesAsync(_batch!.Batch, _batch.Entries, cancellationToken)
                : session.AddAsync(_batch!.Batch, null, cancellationToken);
    }

    private sealed class RowBatches(DbspNet.Persistence.Blocks.RowStream stream) : IOutputBatches
    {
        private DbspNet.Persistence.Blocks.RowBatch? _batch;

        public string Kind => "rows";

        public bool Refused => stream.Refused;

        public int Batches => stream.Batches;

        public long Rows => stream.Rows;

        public (int Rows, long Bytes)? Next()
        {
            _batch = stream.Next();
            return _batch is { } b ? (b.Batch.Length, b.Bytes) : null;
        }

        public ValueTask AddAsync(IViewWriteSession session, bool keyed, CancellationToken cancellationToken) =>
            session.AddAsync(_batch!.Batch, keyed ? _batch.Rows : null, cancellationToken);
    }
}
