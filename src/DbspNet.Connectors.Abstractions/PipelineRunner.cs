// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Threading.Channels;
using DbspNet.Arrow;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;

namespace DbspNet.Connectors.Abstractions;

/// <summary>
/// Drives a <see cref="CompiledQuery"/> from input connectors to output connectors,
/// one engine tick per source version (the chosen CDF-follow granularity), with
/// checkpoint/recovery. The runner owns the loop; connectors own their formats. See
/// <c>docs/design-connectors.md</c>.
/// </summary>
public sealed class PipelineRunner
{
    private readonly CompiledQuery _query;
    private readonly List<InputBinding> _inputs;
    private readonly IReadOnlyList<IOutputConnector> _outputs;
    private readonly ICheckpointStore? _checkpoint;
    private readonly int _checkpointEveryTicks;
    private long _ticksSinceCheckpoint;

    // The query's stored view, as the streamed full write reads it (null without outputs), and that write: shared with
    // ProgramRunner (docs/design-memory-limits.md §7.8).
    private readonly RunnerOutput? _view;
    private readonly FullViewWriter _fullWriter = new();

    private PipelineRunner(
        CompiledQuery query,
        List<InputBinding> inputs,
        IReadOnlyList<IOutputConnector> outputs,
        ICheckpointStore? checkpoint,
        int checkpointEveryTicks)
    {
        _query = query;
        _inputs = inputs;
        _outputs = outputs;
        _checkpoint = checkpoint;
        _checkpointEveryTicks = checkpointEveryTicks;
        _view = query.HasStoredOutput ? new QueryOutput(query) : null;
        if (checkpoint is SnapshotCheckpointStore store)
        {
            store.ProgramMetadata[SnapshotCheckpointStore.IngestErrorsMetadataKey] =
                IngestErrorPolicyMode.Name(Errors.Policy);
        }

        _errorLog.Attach(Errors);
    }

    // The query's ingest errors (docs/design-data-errors.md), logged at a rate limit.
    private IngestErrorSink Errors => _query.ErrorSink ?? throw new InvalidOperationException("the query has no ingest-error sink");

    private readonly IngestErrorLog _errorLog = new(line => ProgramRunner.IngestErrorWriter(line));

    /// <summary>Each source table's ingest errors (row errors plus rejected batches), its late rows,
    /// and its last error message.</summary>
    public IReadOnlyList<IngestErrorStat> IngestErrorStats() => Errors.Stats();

    /// <summary>The compiled query this runner drives (for inspection/tests).</summary>
    public CompiledQuery Query => _query;

    /// <summary>The streamed full write: its counters and test hooks (tests; design-memory-limits.md §7.8).</summary>
    internal FullViewWriter FullWriter => _fullWriter;

    /// <summary>
    /// Wire a pipeline: resolve each input's schema (infer-unless-declared) and register
    /// it in <paramref name="catalog"/>, <paramref name="compile"/> the query against the
    /// now-complete catalog, bind the outputs to the view schema, and return a runner.
    /// The <paramref name="compile"/> callback owns compile options — it must enable
    /// <see cref="CompileOptions.StoredOutput"/> when there are outputs (all of them
    /// <see cref="OutputMode.Truncate"/>), and pass snapshot codecs if
    /// <paramref name="checkpoint"/> is set.
    /// </summary>
    public static async ValueTask<PipelineRunner> CreateAsync(
        Catalog catalog,
        IReadOnlyList<(IInputConnector Connector, Schema? Declared)> inputs,
        Func<Catalog, CompiledQuery> compile,
        IReadOnlyList<IOutputConnector> outputs,
        ICheckpointStore? checkpoint = null,
        int checkpointEveryTicks = 1,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(inputs);
        ArgumentNullException.ThrowIfNull(compile);
        ArgumentNullException.ThrowIfNull(outputs);
        if (checkpointEveryTicks < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(checkpointEveryTicks), checkpointEveryTicks, "must be >= 1");
        }

        // Schema handshake, then register — the catalog must be complete before compile.
        foreach (var (connector, declared) in inputs)
        {
            var schema = await connector.ResolveSchemaAsync(declared, cancellationToken).ConfigureAwait(false);
            catalog.Register(connector.Name, schema);
        }

        var query = compile(catalog);

        // A changelog here would be at-least-once: this runner keeps no journal, so after a crash it
        // cannot tell which changes a sink already holds (docs/design-connectors.md, "Exactly-once").
        if (outputs.Any(o => o.Mode != OutputMode.Truncate))
        {
            throw new NotSupportedException(
                "PipelineRunner writes Truncate outputs only; OutputMode.Incremental and OutputMode.Changelog are supported by ProgramRunner.");
        }

        if (outputs.Count > 0 && !query.HasStoredOutput)
        {
            throw new InvalidOperationException(
                "a Truncate output requires the query to be compiled with CompileOptions.StoredOutput " +
                "(the full view is read via CurrentView).");
        }

        foreach (var o in outputs)
        {
            await o.BindSchemaAsync(query.OutputSchema, cancellationToken).ConfigureAwait(false);
        }

        var bindings = inputs
            .Select(i => new InputBinding(i.Connector, query.Table(i.Connector.Name), i.Connector.InitialOffset))
            .ToList();

        return new PipelineRunner(query, bindings, outputs, checkpoint, checkpointEveryTicks);
    }

    /// <summary>Restore engine state and per-source cursors from the last checkpoint, if
    /// any. Call once before <see cref="DrainAsync"/> to resume a prior run.</summary>
    public async ValueTask RestoreAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfPoisoned();
        if (_checkpoint is null)
        {
            return;
        }

        try
        {
            await RestoreCoreAsync(_checkpoint, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            // A restore that failed part-way has loaded some operators (or set some cursors).
            Poison(e);
            throw;
        }
    }

    private async ValueTask RestoreCoreAsync(ICheckpointStore checkpoint, CancellationToken cancellationToken)
    {
        var state = await checkpoint.TryRestoreAsync(_query.Circuit, cancellationToken).ConfigureAwait(false);
        if (state is null)
        {
            return;
        }

        foreach (var sc in state.Offsets)
        {
            var b = _inputs.FirstOrDefault(x => string.Equals(x.Connector.Name, sc.SourceName, StringComparison.Ordinal))
                ?? throw new InvalidDataException($"checkpoint names unknown source '{sc.SourceName}'");
            b.Cursor = b.Connector.ParseOffset(sc.Offset);
        }
    }

    /// <summary>
    /// Process every version currently available across all sources — one engine tick
    /// per version, round-robin across sources — writing each tick's result to the
    /// outputs and checkpointing on cadence. Returns the number of ticks processed.
    /// Idempotent to re-invoke: it resumes from each source's cursor.
    /// </summary>
    public async ValueTask<long> DrainAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfPoisoned();
        await CatchUpOutputsAsync(cancellationToken).ConfigureAwait(false);
        long ticks = 0;
        bool progressed;
        do
        {
            progressed = false;
            foreach (var b in _inputs)
            {
                var latest = await b.Connector.LatestOffsetAsync(cancellationToken).ConfigureAwait(false);
                if (latest is null || latest.CompareTo(b.Cursor) <= 0)
                {
                    continue;
                }

                var batch = await b.Connector.NextAsync(b.Cursor, cancellationToken).ConfigureAwait(false);
                if (batch is null)
                {
                    continue;
                }

                // A version may stream several batches; push each (PushArrow copies the
                // values out, so only one Arrow batch is live at a time), then Step once
                // — one engine tick per source version. A read that fails before the first push
                // leaves nothing behind, and is retriable; from the first push on, a throw poisons,
                // except a rejected batch (InputContractException) before the step: its version's
                // queued pushes are discarded, so nothing changed, and the cursor stays on the
                // version (docs/design-data-errors.md).
                var touched = false;
                var stepping = false;
                try
                {
                    var source = new IngestSource(b.Connector.Name, batch.Offset.Serialize());
                    b.TableInput.Source = source;

                    // The version's row errors are counted and logged once all of its batches are in: a
                    // later batch's batch error rejects the whole version.
                    Errors.BeginVersion();
                    await foreach (var vb in batch.Content.WithCancellation(cancellationToken).ConfigureAwait(false))
                    {
                        touched = true;
                        ArrowExtensions.PushArrow(b.TableInput, vb.Batch, vb.Weights, vb.WeightErrors);
                        source.RowBase += vb.Batch.Length;
                    }

                    b.TableInput.Source = null;
                    Errors.CommitVersion();
                    touched = true;
                    stepping = true;
                    _query.Step();
                }
                catch (InputContractException e) when (!stepping)
                {
                    b.TableInput.Source = null;
                    b.TableInput.DiscardQueued();
                    Errors.DiscardVersion();
                    Errors.CountRejected(b.TableInput.Name, e);
                    throw;
                }
                catch (Exception e) when (touched)
                {
                    Poison(e);
                    throw;
                }
                finally
                {
                    // Not committed (a throw before the step): nothing of the version is counted.
                    Errors.DiscardVersion();
                }

                ticks++;
                b.Cursor = batch.Offset;
                _outputsBehind = true;

                await WriteOutputsAsync(cancellationToken).ConfigureAwait(false);
                _outputsBehind = false;

                if (_checkpoint is not null && ++_ticksSinceCheckpoint >= _checkpointEveryTicks)
                {
                    await CheckpointAsync(cancellationToken).ConfigureAwait(false);
                }

                progressed = true;
            }
        }
        while (progressed);

        return ticks;
    }

    /// <summary>
    /// As <see cref="DrainAsync"/>, but overlaps source read + Arrow decode with engine
    /// compute: a background reader task reads and decodes up to <paramref name="prefetch"/>
    /// versions ahead into a bounded channel while the engine Steps the current version
    /// and writes its output. The write runs on the engine thread before the next Step, since
    /// it streams the view, which the next Step changes (no write-behind:
    /// docs/design-memory-limits.md §7.8). The engine is still single-threaded and processes versions
    /// in the same round-robin order, so the result is identical to <see cref="DrainAsync"/>;
    /// only the source-I/O and decode latency is hidden behind compute. The reader decodes
    /// off the engine thread (touching only immutable schema) and hands each version's
    /// deltas to the engine thread, which alone pushes and Steps — two versions never merge
    /// into one tick. Checkpointing records the <em>committed</em> cursor (the engine has
    /// Stepped it), so read-ahead is transparent to exactly-once (a crash re-reads the
    /// un-committed versions from a replayable source).
    /// </summary>
    public async ValueTask<long> DrainPipelinedAsync(int prefetch = 2, CancellationToken cancellationToken = default)
    {
        if (prefetch < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(prefetch), prefetch, "must be >= 1");
        }

        ThrowIfPoisoned();
        await CatchUpOutputsAsync(cancellationToken).ConfigureAwait(false);

        var channel = Channel.CreateBounded<DecodedVersion>(
            new BoundedChannelOptions(prefetch) { SingleReader = true, SingleWriter = true });
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        // The reader advances its own cursors (read-ahead); the engine thread advances the
        // committed cursors (b.Cursor). They start equal (post-restore) and end equal.
        var readCursors = _inputs.Select(b => b.Cursor).ToArray();
        var reader = Task.Run(() => ReadAheadAsync(channel.Writer, readCursors, cts.Token), cts.Token);

        long ticks = 0;
        try
        {
            await foreach (var dv in channel.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                var b = _inputs[dv.SourceIndex];
                try
                {
                    // Decoded and checked on the reader thread: a rejected version never gets here.
                    // Each batch's bad rows (under quarantine) are logged as it is pushed.
                    var source = new IngestSource(b.Connector.Name, dv.Offset.Serialize());
                    b.TableInput.Source = source;
                    foreach (var (deltas, rowBase) in dv.Batches)
                    {
                        source.RowBase = rowBase;
                        b.TableInput.PushDecoded(deltas);
                    }

                    b.TableInput.Source = null;
                    _query.Step();
                }
                catch (Exception e)
                {
                    Poison(e);
                    throw;
                }

                ticks++;
                b.Cursor = dv.Offset;
                _outputsBehind = true;

                // On the engine thread, before the next Step: the write streams the view, which the next Step changes.
                await WriteOutputsAsync(cancellationToken).ConfigureAwait(false);
                _outputsBehind = false;

                if (_checkpoint is not null && ++_ticksSinceCheckpoint >= _checkpointEveryTicks)
                {
                    await CheckpointAsync(cancellationToken).ConfigureAwait(false);
                }
            }

            await reader.ConfigureAwait(false); // surface any reader fault after a clean drain
        }
        catch
        {
            await cts.CancelAsync().ConfigureAwait(false);
            try
            {
                await reader.ConfigureAwait(false);
            }
            catch
            {
                // The primary fault is being propagated; ignore the reader's cancellation.
            }

            throw;
        }

        return ticks;
    }

    // Reader loop: same round-robin as DrainAsync, but only reads + decodes (no push/Step),
    // enqueuing each version's decoded deltas for the engine thread. Bounded-channel writes
    // apply backpressure so read-ahead stays within `prefetch`.
    private async Task ReadAheadAsync(
        ChannelWriter<DecodedVersion> writer, IConnectorOffset[] readCursors, CancellationToken cancellationToken)
    {
        try
        {
            bool progressed;
            do
            {
                progressed = false;
                for (var s = 0; s < _inputs.Count; s++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var b = _inputs[s];
                    var latest = await b.Connector.LatestOffsetAsync(cancellationToken).ConfigureAwait(false);
                    if (latest is null || latest.CompareTo(readCursors[s]) <= 0)
                    {
                        continue;
                    }

                    var batch = await b.Connector.NextAsync(readCursors[s], cancellationToken).ConfigureAwait(false);
                    if (batch is null)
                    {
                        continue;
                    }

                    var batches = new List<(DecodedDeltas, long)>();
                    long rowBase = 0;
                    try
                    {
                        await foreach (var vb in batch.Content.WithCancellation(cancellationToken).ConfigureAwait(false))
                        {
                            batches.Add((ArrowExtensions.DecodeArrowDeltas(b.TableInput, vb.Batch, vb.Weights, vb.WeightErrors), rowBase));
                            rowBase += vb.Batch.Length;
                        }
                    }
                    catch (InputContractException e)
                    {
                        Errors.CountRejected(b.TableInput.Name, e);
                        throw;
                    }

                    readCursors[s] = batch.Offset;
                    await writer.WriteAsync(new DecodedVersion(s, batch.Offset, batches), cancellationToken).ConfigureAwait(false);
                    progressed = true;
                }
            }
            while (progressed);

            writer.Complete();
        }
        catch (Exception ex)
        {
            writer.Complete(ex);
        }
    }

    // One version decoded off the engine thread: each batch's checked rows (carrying its bad rows)
    // and its first row's position in the version.
    private readonly record struct DecodedVersion(
        int SourceIndex, IConnectorOffset Offset, List<(DecodedDeltas Deltas, long RowBase)> Batches);

    /// <summary>Force a checkpoint now (e.g. before a clean shutdown).</summary>
    public async ValueTask CheckpointAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfPoisoned();
        if (_checkpoint is null)
        {
            return;
        }

        // The sinks first: a checkpoint must not record cursors past what they hold.
        await CatchUpOutputsAsync(cancellationToken).ConfigureAwait(false);
        _ticksSinceCheckpoint = 0;
        var offsets = _inputs
            .Select(b => new SourceCheckpoint(b.Connector.Name, b.Cursor.Serialize()))
            .ToList();
        await _checkpoint.SaveAsync(_query.Circuit, offsets, cancellationToken).ConfigureAwait(false);
    }

    // Fail-stop (docs/design-robustness.md, Phase 3): a throw from a version's first push to the end of
    // its step leaves input queued or the query partly stepped. This runner does not recover in place:
    // create a new one and restore it from the checkpoint.
    private Exception? _fault;

    /// <summary>The failure that poisoned this runner (a push or step that threw), or null. A
    /// poisoned runner refuses to drain or checkpoint; create a new runner and restore it.</summary>
    public Exception? Fault => _fault;

    private void Poison(Exception e) => _fault ??= e;

    private void ThrowIfPoisoned()
    {
        if (_fault is { } fault)
        {
            throw DbspNet.Core.Circuit.DbspPoisonedException.After("The runner", fault);
        }
    }

    // A failed output write (docs/design-robustness.md, Phase 3) leaves the sinks behind the engine,
    // whose state is intact: the next drain or checkpoint writes the current view first, so a retry
    // with no new input still catches the sinks up, and no checkpoint records cursors past what the
    // sinks hold.
    private bool _outputsBehind;

    private async ValueTask CatchUpOutputsAsync(CancellationToken cancellationToken)
    {
        if (_outputsBehind)
        {
            await WriteOutputsAsync(cancellationToken).ConfigureAwait(false);
            _outputsBehind = false;
        }
    }

    // Every output gets the whole current view (Truncate), streamed one batch at a time when its sink can take it
    // (issue #148, docs/design-memory-limits.md §7.8): from the view's blocks, else by rows; otherwise one whole-view
    // call. An out-of-memory becomes the output write's budget error (§6.3), which poisons nothing: the sinks stay
    // behind, and the next drain or checkpoint retries the write.
    private async ValueTask WriteOutputsAsync(CancellationToken cancellationToken)
    {
        if (_outputs.Count == 0)
        {
            return;
        }

        var view = _view!;
        var tick = _query.Circuit.TickCount;
        string? writing = null;
        _fullWriter.BeginOutputWrite();
        try
        {
            try
            {
                foreach (var o in _outputs)
                {
                    writing = o.ViewName;
                    if (await _fullWriter.WriteFullStreamedAsync(o, view, incremental: null, tick, cancellationToken).ConfigureAwait(false))
                    {
                        continue;
                    }

                    // The whole view, enumerated (not CurrentView, which a view held as blocks would form and keep).
                    var arrow = ArrowExtensions.ToArrowView(view.Schema, view.EnumerateView());
                    await o.WriteViewAsync(arrow.Rows, arrow.Weights, tick, cancellationToken).ConfigureAwait(false);
                }
            }
            finally
            {
                // The batch buffers of this write's streamed full writes go with it.
                _fullWriter.EndOutputWrite();
            }
        }
        catch (Exception e) when (writing is not null && DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is not null)
        {
            if (OutputWriteBudget(e, writing) is var fault && !ReferenceEquals(fault, e))
            {
                throw fault;
            }

            throw;
        }
    }

    // docs/design-memory-limits.md §6.3: an out-of-memory writing <view> becomes the budget error naming it, its estimate
    // and the batch in flight, which poisons nothing; the original if even that cannot be built. Never throws. (No
    // circuit fault to check, as ProgramRunner does for a parallel program's output decode: this circuit is serial, and
    // nothing in the write runs on it.)
    private Exception OutputWriteBudget(Exception e, string view)
    {
        try
        {
            long bytes = 0;
            try
            {
                bytes = _view!.ViewBytes;
            }
#pragma warning disable CA1031 // the report names the view without its size rather than fail
            catch (Exception)
#pragma warning restore CA1031
            {
            }

            return DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is { } oom
                ? _query.Circuit.OutputBudgetExceeded(oom, view, bytes, _fullWriter.WritingBatch) ?? e
                : e;
        }
#pragma warning disable CA1031 // the original stays the error if the report cannot be built
        catch (Exception)
#pragma warning restore CA1031
        {
            return e;
        }
    }

    // The query's stored view as a full write reads it: ProgramRunner's serial output, over the query's view.
    private sealed class QueryOutput(CompiledQuery query) : RunnerOutput
    {
        private DbspNet.Core.Circuit.IntegratedViewHandle<DbspNet.Core.Collections.StructuralRow> View => query.View!;

        public override DbspNet.Sql.Plan.Schema Schema => query.OutputSchema;

        public override DbspNet.Core.Collections.ZSet<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64> CurrentView => View.Current;

        public override DbspNet.Core.Collections.ZSet<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64> LastDelta => View.LastDelta;

        public override IEnumerable<KeyValuePair<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>> EnumerateView() =>
            View.EnumerateCurrent();

        internal override IReadOnlyList<DbspNet.Core.Operators.Stateful.Blocks.BlockedIndexedTrace>? ViewTraces =>
            View.ViewTrace is { } trace ? [trace] : null;

        internal override long ViewBytes => View.Memory.TotalBytes;
    }

    private sealed class InputBinding(IInputConnector connector, TableInput tableInput, IConnectorOffset cursor)
    {
        public IInputConnector Connector { get; } = connector;

        public TableInput TableInput { get; } = tableInput;

        public IConnectorOffset Cursor { get; set; } = cursor;
    }
}
