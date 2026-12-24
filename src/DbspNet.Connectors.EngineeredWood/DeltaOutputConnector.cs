// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using Apache.Arrow.Types;
using DbspNet.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Persistence.Blocks;
using EngineeredWood.DeltaLake.DeletionVectors;
using EngineeredWood.DeltaLake.Log;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.TableFormat;
using EngineeredWood.IO;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;
using ArrowSchema = Apache.Arrow.Schema;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Connectors.EngineeredWood;

/// <summary>
/// A <see cref="IOutputConnector"/> writing to a Delta Lake table via engineered-wood.
/// <see cref="OutputMode.Truncate"/> replaces the whole table with the current view each
/// tick (<c>DeltaWriteMode.Overwrite</c> — an atomic remove-all + add, naturally
/// idempotent). <see cref="OutputMode.Changelog"/> appends each tick's delta rows tagged
/// with <c>__op</c> (i/d) and <c>__ts</c> (the batch id), one row per changed copy, each batch in
/// one commit with a Delta <c>txn</c> action recording its id, so a batch replayed after a crash is
/// recognised and skipped. <see cref="OutputMode.Incremental"/>
/// keeps the table equal to the view but writes only each batch's net change, in one
/// commit: deletion vectors over the retracted rows plus a file of the inserted ones.
/// </summary>
/// <remarks>
/// Truncate honours multiplicity: a view row with weight <c>w</c> is written <c>w</c>
/// times (<see cref="ArrowExtensions.ToArrowView"/> expands it), so a bag view (e.g.
/// under <c>UNION ALL</c>) round-trips correctly.
/// </remarks>
public sealed class DeltaOutputConnector : IOutputConnector, IBlockOutputConnector
{
    private readonly ITableFileSystem _fs;
    private DeltaTable? _table;
    private ArrowSchema? _changelogArrow;

    // Changelog mode: the batch id the table records for AppId (null: none), as of the resume and
    // this sink's own commits since.
    private long? _recordedBatch;
    private bool _changelogResumed;

    // Incremental mode: where every live copy of every row sits (file id, position), so a
    // retraction can be deleted by position with a deletion vector. Held as blocks when the view is
    // (docs/design-flat-trace-state.md §3.9), so it keeps no written row alive.
    private OutputRowIndex? _index;
    private readonly List<string> _files = new();
    private readonly Dictionary<string, int> _fileIds = new(StringComparer.Ordinal);
    private bool _incrementalStarted;

    // An address packs a file id (the index into _files) above a position within the file.
    private const int PositionBits = 40;

    /// <summary>Runs after a streamed view write commits, before the write counts as done (tests: a failure there).</summary>
    internal Action? AfterViewCommit { get; init; }

    /// <summary>A streamed view write is refused as engineered-wood refuses a table it cannot stream to (tests: the
    /// decline and the row path's first write after it).</summary>
    internal bool RefuseStreamedAppend { get; init; }

    /// <summary>Changes the table options before the table is opened (tests: small files and row groups, so a
    /// streamed write has files on disk before it completes).</summary>
    internal Func<DeltaTableOptions, DeltaTableOptions>? AdjustOptions { get; init; }

    private long Address(string path, long position)
    {
        if (!_fileIds.TryGetValue(path, out var id))
        {
            id = _files.Count;
            if (id >= 1 << (63 - PositionBits))
            {
                throw new InvalidOperationException($"DeltaOutputConnector '{ViewName}': too many data files to address.");
            }

            _fileIds[path] = id;
            _files.Add(path);
        }

        if ((ulong)position >= 1UL << PositionBits)
        {
            throw new InvalidOperationException($"DeltaOutputConnector '{ViewName}': position {position} is out of range.");
        }

        return ((long)id << PositionBits) | position;
    }

    /// <param name="viewName">The view this sink writes.</param>
    /// <param name="fs">The table's directory.</param>
    /// <param name="mode">How it writes.</param>
    /// <param name="appId">Changelog mode: the Delta <c>txn</c> app id under which each batch id is
    /// recorded. Default <c>dbspnet:</c> and the view name; one writer per app id.</param>
    public DeltaOutputConnector(string viewName, ITableFileSystem fs, OutputMode mode = OutputMode.Truncate, string? appId = null)
    {
        ViewName = viewName ?? throw new ArgumentNullException(nameof(viewName));
        _fs = fs ?? throw new ArgumentNullException(nameof(fs));
        Mode = mode;
        AppId = appId ?? "dbspnet:" + viewName;
    }

    public DeltaOutputConnector(string viewName, string tableDirectory, OutputMode mode = OutputMode.Truncate, string? appId = null)
        : this(viewName, new LocalTableFileSystem(tableDirectory), mode, appId)
    {
    }

    /// <summary>Changelog mode: the Delta <c>txn</c> app id the batch ids are recorded under.</summary>
    public string AppId { get; }

    public string ViewName { get; }

    public OutputMode Mode { get; }

    public async ValueTask BindSchemaAsync(SqlSchema viewSchema, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(viewSchema);
        var dataArrow = ArrowSchemaBridge.ToArrow(viewSchema);

        ArrowSchema tableArrow;
        if (Mode == OutputMode.Changelog)
        {
            var b = new ArrowSchema.Builder();
            foreach (var f in dataArrow.FieldsList)
            {
                b.Field(f);
            }

            b.Field(new Field("__op", StringType.Default, false));
            b.Field(new Field("__ts", Int64Type.Default, false));
            _changelogArrow = b.Build();
            tableArrow = _changelogArrow;
        }
        else
        {
            tableArrow = dataArrow;
        }

        // Pin ParquetWriteOptions.OmitPathInSchema = false explicitly. Early engineered-wood
        // builds defaulted it to true (the 0.4.0 package defaults to false), which drops
        // ColumnMetaData.path_in_schema, a field the Parquet spec requires. Arrow, DuckDB and
        // pyarrow then reject the file with "TProtocolException: Invalid data". Kept explicit
        // so DbspNet's output stays readable whatever a future package default is.
        // EWPARQUET0002: OmitPathInSchema is marked [Experimental] in the released
        // package. Our use is deliberate and covered by the read-back tests — suppress
        // the experimental diagnostic for this one line rather than project-wide.
#pragma warning disable EWPARQUET0002
        var options = new DeltaTableOptions
        {
            ParquetWriteOptions = ParquetWriteOptions.Default with { OmitPathInSchema = false },
        };
#pragma warning restore EWPARQUET0002
        options = AdjustOptions?.Invoke(options) ?? options;

        if (Mode == OutputMode.Incremental)
        {
            _index = OutputRowIndex.Create(viewSchema);

            // Deleting by position needs deletion vectors, which only a create can turn on.
            var exists = await new TransactionLog(_fs).GetLatestVersionAsync(cancellationToken).ConfigureAwait(false) >= 0;
            if (!exists)
            {
                _table = await DeltaTable.CreateAsync(
                    _fs, tableArrow, options, enableDeletionVectors: true, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            _table = await DeltaTable.OpenAsync(_fs, options, cancellationToken).ConfigureAwait(false);
            if (!DeletionVectorConfig.IsEnabled(_table.CurrentSnapshot.Metadata.Configuration))
            {
                throw new InvalidOperationException(
                    $"DeltaOutputConnector '{ViewName}': the existing table at the output path does not have "
                    + "deletion vectors enabled, which Incremental mode needs. Remove it, or use Truncate mode.");
            }

            // Incremental mode finds a row by the file and position it was written at, assuming rows land in the order
            // they were written; a partitioned table's write splits them by partition, so its deletes would remove
            // other rows (design-memory-limits.md §7.6).
            if (_table.CurrentSnapshot.Metadata.PartitionColumns.Count > 0)
            {
                throw new InvalidOperationException(
                    $"DeltaOutputConnector '{ViewName}': the existing table at the output path is partitioned, which "
                    + "Incremental mode does not support. Remove it, or use Truncate mode.");
            }

            return;
        }

        _table = await DeltaTable.OpenOrCreateAsync(_fs, tableArrow, options, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
    }

    // Diagnostic: DBSPNET_OUTPUT_TRACE=<file> appends each incremental write's phase times.
    private static readonly string? PhaseTrace = DbspNet.Core.Configuration.DbspNetSettings.Current.OutputTrace;
    private static readonly object PhaseGate = new();

    public async ValueTask ApplyChangesAsync(
        RecordBatch inserts,
        IReadOnlyList<object> insertKeys,
        IReadOnlyList<(object Key, long Count)> deletes,
        long tick,
        CancellationToken cancellationToken)
    {
        try
        {
            await ApplyChangesCoreAsync(inserts, insertKeys, deletes, tick, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            ForgetWrites();
            throw;
        }
    }

    /// <inheritdoc/>
    public ValueTask ResetAsync(CancellationToken cancellationToken)
    {
        ForgetWrites();
        return ValueTask.CompletedTask;
    }

    // A failed write may have taken rows out of the index, or added rows whose files no commit names
    // (the index changes before the Delta commit, which may fail): the index no longer says where the
    // table's rows are. Start over: the next write truncates and carries the whole view
    // (IOutputConnector.ApplyChangesAsync; docs/design-robustness.md, Phase 3).
    private void ForgetWrites()
    {
        _incrementalStarted = false;
        _index?.Clear();
        _files.Clear();
        _fileIds.Clear();
    }

    private async ValueTask ApplyChangesCoreAsync(
        RecordBatch inserts,
        IReadOnlyList<object> insertKeys,
        IReadOnlyList<(object Key, long Count)> deletes,
        long tick,
        CancellationToken cancellationToken)
    {
        if (Mode != OutputMode.Incremental)
        {
            throw new InvalidOperationException("ApplyChangesAsync is for Incremental mode.");
        }

        ArgumentNullException.ThrowIfNull(inserts);
        ArgumentNullException.ThrowIfNull(insertKeys);
        ArgumentNullException.ThrowIfNull(deletes);
        if (insertKeys.Count != inserts.Length)
        {
            throw new ArgumentException("insertKeys must have one key per inserted row.", nameof(insertKeys));
        }

        var first = !_incrementalStarted;
        if (!first && inserts.Length == 0 && deletes.Count == 0)
        {
            return; // nothing changed this batch
        }

        var table = Table();
        var phase = PhaseTrace is null ? null : System.Diagnostics.Stopwatch.StartNew();
        var phases = new List<string>();
        var allocated = PhaseTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true);
        void Mark(string name)
        {
            if (phase is not null)
            {
                var now = GC.GetTotalAllocatedBytes(precise: true);
                phases.Add(name + "=" + phase.ElapsedMilliseconds + "ms/" + ((now - allocated) >> 20) + "MiB");
                allocated = now;
                phase.Restart();
            }
        }

        await table.RefreshAsync(cancellationToken).ConfigureAwait(false);
        Mark("refresh");
        await using var txn = table.StartTransaction();

        if (first)
        {
            // Truncate once, in the same commit as the first write (Feldera's truncate-on-start).
            // The positions of rows written by an earlier process are unknown, so they go whole.
            await txn.DeleteAsync(global::EngineeredWood.Expressions.Expressions.True, cancellationToken).ConfigureAwait(false);
            _index!.Clear();
            _files.Clear();
            _fileIds.Clear();
            Mark("truncate");
        }
        else if (deletes.Count > 0)
        {
            var positions = new Dictionary<string, IReadOnlyCollection<long>>(StringComparer.Ordinal);
            var taken = new List<long>();
            foreach (var (key, count) in deletes)
            {
                try
                {
                    _index!.Take(key, count, taken);
                }
                catch (InvalidOperationException e)
                {
                    throw new InvalidOperationException($"DeltaOutputConnector '{ViewName}': {e.Message}", e);
                }
            }

            foreach (var address in taken)
            {
                var path = _files[(int)(address >>> PositionBits)];
                if (!positions.TryGetValue(path, out var list))
                {
                    positions[path] = list = new List<long>();
                }

                ((List<long>)list).Add(address & ((1L << PositionBits) - 1));
            }

            await txn.StageRowDeletesAsync(RowSelection.ByPath(positions), RowDeleteMode.DeletionVector, cancellationToken)
                .ConfigureAwait(false);
        }

        if (inserts.Length > 0)
        {
            // The files are written uncommitted, in input order; row i of the input is at
            // its file's position (i - the rows in earlier files).
            var files = await table.WriteDataFilesAsync(new[] { inserts }, cancellationToken).ConfigureAwait(false);
            Mark("write_files");
            var row = 0;
            foreach (var file in files)
            {
                for (long position = 0; position < file.NumRecords; position++, row++)
                {
                    _index!.Add(insertKeys[row], Address(file.RelativePath, position));
                }
            }

            if (row != inserts.Length)
            {
                throw new InvalidOperationException(
                    $"DeltaOutputConnector '{ViewName}': wrote {row} rows for {inserts.Length} inserted.");
            }

            txn.StageDataFiles(files);
        }

        _index!.Commit();
        Mark("addresses");

        await txn.CommitAsync(cancellationToken).ConfigureAwait(false);
        Mark("commit");
        if (PhaseTrace is { } trace)
        {
            lock (PhaseGate)
            {
                DbspNet.Core.Configuration.DiagnosticFile.Append(trace, $"{ViewName} first={first} rows={inserts.Length} {string.Join(' ', phases)}\n");
            }
        }

        _incrementalStarted = true;
    }

    /// <inheritdoc/>
    async ValueTask<IBlockViewWriteSession?> IBlockOutputConnector.BeginViewAsync(long tick, CancellationToken cancellationToken)
    {
        if (Mode != OutputMode.Incremental)
        {
            throw new InvalidOperationException("BeginViewAsync is for Incremental mode.");
        }

        return await BeginIncrementalViewAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// A full write streamed one batch at a time (issue #71, docs/design-memory-limits.md §7.7). In Truncate mode it
    /// replaces the table's contents in one commit, as <see cref="WriteViewAsync"/> does: through engineered-wood's
    /// streamed append where the table allows it, otherwise one transactional write per batch (a partitioned table,
    /// IcebergCompat, identity columns), so every Truncate table streams. In Incremental mode it is the first write,
    /// keyed by the rows; null when the streamed append refuses the table (identity columns, IcebergCompat), which
    /// <see cref="ApplyChangesAsync"/> then writes whole. Null in Changelog mode.
    /// </summary>
    public async ValueTask<IViewWriteSession?> BeginViewWriteAsync(long tick, CancellationToken cancellationToken)
    {
        switch (Mode)
        {
            case OutputMode.Truncate:
            {
                var session = new TruncateSession(this);
                try
                {
                    await session.BeginAsync(cancellationToken).ConfigureAwait(false);
                    return session;
                }
                catch
                {
                    await session.DisposeAsync().ConfigureAwait(false);
                    throw;
                }
            }

            case OutputMode.Incremental:
                return await BeginIncrementalViewAsync(cancellationToken).ConfigureAwait(false);

            default:
                return null;
        }
    }

    private async ValueTask<ViewWriteSession?> BeginIncrementalViewAsync(CancellationToken cancellationToken)
    {

        // A first write, whatever was written before: the write truncates the table, and the session's begin clears the
        // row index (design-memory-limits.md §7.6).
        var session = new ViewWriteSession(this);
        try
        {
            if (!await session.BeginAsync(cancellationToken).ConfigureAwait(false))
            {
                // A table the streamed append cannot write: nothing staged, and the row path's first write follows.
                await session.DisposeAsync().ConfigureAwait(false);
                return null;
            }

            return session;
        }
        catch
        {
            await session.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// A first write streamed from the view's blocks (issue #71; docs/design-bounded-memory.md §3h). One
    /// transaction: the truncate is staged first, then each batch goes to engineered-wood's streamed append
    /// (<see cref="DeltaDataFileWriter"/>), which reports where its rows landed and keeps nothing of the batch,
    /// so the row index takes the batch's entries at their addresses at once. Completing stages the files,
    /// commits the index, and commits truncate and files as one version (exactly-once, #39). Abandoned, the
    /// writer and the transaction delete the files it wrote, and the connector forgets its writes.
    /// </summary>
    private sealed class ViewWriteSession(DeltaOutputConnector owner) : IBlockViewWriteSession
    {
        private DeltaTransaction? _txn;
        private DeltaDataFileWriter? _writer;
        private long[] _addresses = [];
        private bool _completed;
        private long _rows;
        private int _batches;
        private readonly System.Diagnostics.Stopwatch? _phase = PhaseTrace is null ? null : System.Diagnostics.Stopwatch.StartNew();
        private long _allocated = PhaseTrace is null ? 0 : GC.GetTotalAllocatedBytes(precise: true);
        private readonly Dictionary<string, (long Ms, long Bytes)> _phases = new(StringComparer.Ordinal);

        private void Mark(string name)
        {
            if (_phase is not null)
            {
                var now = GC.GetTotalAllocatedBytes(precise: true);
                _phases.TryGetValue(name, out var sum);
                _phases[name] = (sum.Ms + _phase.ElapsedMilliseconds, sum.Bytes + (now - _allocated));
                _allocated = now;
                _phase.Restart();
            }
        }

        // Phase time and allocation since the last mark is not this session's (the runner builds the next batch).
        private void Skip()
        {
            if (_phase is not null)
            {
                _allocated = GC.GetTotalAllocatedBytes(precise: true);
                _phase.Restart();
            }
        }

        // False when engineered-wood's streamed append refuses the table (identity columns or IcebergCompat:
        // DeltaTransaction.OpenDataFileWriter's NotSupportedException; a partitioned table is refused at bind), which
        // the row path's WriteDataFilesAsync may write.
        public async ValueTask<bool> BeginAsync(CancellationToken cancellationToken)
        {
            var table = owner.Table();
            await table.RefreshAsync(cancellationToken).ConfigureAwait(false);
            _txn = table.StartTransaction();

            // Truncate once, in the same commit as the first write, as ApplyChangesAsync does.
            await _txn.DeleteAsync(global::EngineeredWood.Expressions.Expressions.True, cancellationToken).ConfigureAwait(false);
            owner._index!.Clear();
            owner._files.Clear();
            owner._fileIds.Clear();
            try
            {
                _writer = owner.RefuseStreamedAppend
                    ? throw new NotSupportedException("refused (tests)")
                    : _txn.OpenDataFileWriter();
            }
            catch (NotSupportedException)
            {
                return false;
            }

            Mark("truncate");
            return true;
        }

        public async ValueTask AddEntriesAsync(RecordBatch batch, DbspNet.Persistence.Blocks.ViewEntries keys, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(keys);
            var count = await PlaceAsync(batch, keys.Count, cancellationToken).ConfigureAwait(false);
            owner._index!.AddEntries(keys, _addresses);
            _rows += count;
            _batches++;
            Mark("addresses");
        }

        // A batch of a write by rows (design-memory-limits.md §7.7): the rows are the keys, as ApplyChangesAsync's are.
        public async ValueTask AddAsync(RecordBatch batch, IReadOnlyList<object>? keys, CancellationToken cancellationToken)
        {
            if (keys is null)
            {
                throw new ArgumentNullException(nameof(keys), "an Incremental view write needs each row's key.");
            }

            var count = await PlaceAsync(batch, keys.Count, cancellationToken).ConfigureAwait(false);
            owner._index!.AddRows(keys, _addresses, count);
            _rows += count;
            _batches++;
            Mark("addresses");
        }

        // Writes the batch and puts each row's address in _addresses; returns its rows.
        private async ValueTask<int> PlaceAsync(RecordBatch batch, int keys, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(batch);
            if (_writer is null || _completed)
            {
                throw new InvalidOperationException($"DeltaOutputConnector '{owner.ViewName}': the view write is not open.");
            }

            if (batch.Length != keys)
            {
                throw new ArgumentException("keys must have one entry per row of the batch.", nameof(keys));
            }

            Skip();
            var placements = await _writer.AddAsync(batch, cancellationToken).ConfigureAwait(false);
            Mark("write_files");

            // Row i of the batch is at its run's file and position; the runs cover the batch in order.
            if (_addresses.Length < batch.Length)
            {
                _addresses = new long[batch.Length];
            }

            var row = 0;
            foreach (var placement in placements)
            {
                for (var k = 0; k < placement.RowCount; k++, row++)
                {
                    _addresses[row] = owner.Address(placement.RelativePath, placement.FirstRowPosition + k);
                }
            }

            if (row != batch.Length)
            {
                throw new InvalidOperationException(
                    $"DeltaOutputConnector '{owner.ViewName}': placed {row} rows of a {batch.Length}-row batch.");
            }

            return row;
        }

        public async ValueTask CompleteAsync(CancellationToken cancellationToken)
        {
            if (_writer is null || _completed)
            {
                throw new InvalidOperationException($"DeltaOutputConnector '{owner.ViewName}': the view write is not open.");
            }

            Skip();
            await _writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
            Mark("write_files");
            owner._index!.Commit();
            Mark("addresses");
            await _txn!.CommitAsync(cancellationToken).ConfigureAwait(false);
            Mark("commit");
            if (PhaseTrace is { } trace)
            {
                var phases = string.Join(' ', new[] { "truncate", "write_files", "addresses", "commit" }
                    .Select(p => _phases.TryGetValue(p, out var v) ? $"{p}={v.Ms}ms/{v.Bytes >> 20}MiB" : $"{p}=0ms/0MiB"));
                lock (PhaseGate)
                {
                    DbspNet.Core.Configuration.DiagnosticFile.Append(
                        trace, $"{owner.ViewName} first=True blocks={_batches} rows={_rows} {phases}\n");
                }
            }

            owner.AfterViewCommit?.Invoke();

            // Last, after everything that can throw: a failure the runner sees (an out-of-memory error tracing, say)
            // must leave the write unstarted, so disposal forgets it and the retry's BeginViewAsync rewrites the view.
            _completed = true;
            owner._incrementalStarted = true;
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                // The transaction only: never committed, it aborts, disposing its open writer first (which deletes the
                // writer's files and stages nothing) and then deleting the files it staged; after a commit it does
                // nothing. Its abort never throws, where the writer's own disposal can (closing its open file): from
                // here, the runner's finally, that would replace the error being unwound and skip the abort
                // (design-memory-limits.md §7.6).
                if (_txn is not null)
                {
                    await _txn.DisposeAsync().ConfigureAwait(false);
                }
            }
            finally
            {
                _writer = null;
                _txn = null;
                if (!_completed)
                {
                    owner.ForgetWrites();
                }
            }
        }
    }

    /// <summary>
    /// A Truncate write streamed (issue #71, docs/design-memory-limits.md §7.7): one transaction stages the removal of
    /// every file (as <c>Overwrite</c> does), then each batch, through engineered-wood's streamed append
    /// (<see cref="DeltaDataFileWriter"/>, files rolled at the target size across batches) or, on a table it refuses
    /// (partitioned, IcebergCompat, identity columns), through one <see cref="DeltaTransaction.WriteAsync"/> per batch,
    /// which writes any table and chains identity marks across the calls (each call cuts its own files). Completing
    /// commits all of it as one version, as <see cref="WriteViewAsync"/> does. Abandoned, the transaction deletes the
    /// files written. A Truncate sink keeps nothing between writes, so there is nothing to forget.
    /// </summary>
    private sealed class TruncateSession(DeltaOutputConnector owner) : IViewWriteSession
    {
        private DeltaTransaction? _txn;
        private DeltaDataFileWriter? _writer;
        private bool _open;

        public async ValueTask BeginAsync(CancellationToken cancellationToken)
        {
            var table = owner.Table();
            await table.RefreshAsync(cancellationToken).ConfigureAwait(false);
            _txn = table.StartTransaction();
            await _txn.DeleteAsync(global::EngineeredWood.Expressions.Expressions.True, cancellationToken).ConfigureAwait(false);
            try
            {
                _writer = owner.RefuseStreamedAppend
                    ? throw new NotSupportedException("refused (tests)")
                    : _txn.OpenDataFileWriter();
            }
            catch (NotSupportedException)
            {
                _writer = null;
            }

            owner.LastTruncatePerBatch = _writer is null;
            _open = true;
        }

        public async ValueTask AddAsync(RecordBatch batch, IReadOnlyList<object>? keys, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(batch);
            if (!_open)
            {
                throw new InvalidOperationException($"DeltaOutputConnector '{owner.ViewName}': the view write is not open.");
            }

            if (_writer is not null)
            {
                await _writer.AddAsync(batch, cancellationToken).ConfigureAwait(false);
            }
            else if (batch.Length > 0)
            {
                await _txn!.WriteAsync([batch], cancellationToken).ConfigureAwait(false);
            }
        }

        public async ValueTask CompleteAsync(CancellationToken cancellationToken)
        {
            if (!_open)
            {
                throw new InvalidOperationException($"DeltaOutputConnector '{owner.ViewName}': the view write is not open.");
            }

            if (_writer is not null)
            {
                await _writer.CompleteAsync(cancellationToken).ConfigureAwait(false);
            }

            await _txn!.CommitAsync(cancellationToken).ConfigureAwait(false);
            _open = false;
        }

        public async ValueTask DisposeAsync()
        {
            // The transaction only, as ViewWriteSession's disposal: its abort disposes an open writer first and deletes
            // every file written; after a commit it does nothing.
            _open = false;
            _writer = null;
            if (_txn is { } txn)
            {
                _txn = null;
                await txn.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <summary>Whether the last streamed Truncate write went through one transactional write per batch (tests).</summary>
    internal bool LastTruncatePerBatch { get; private set; }

    public async ValueTask WriteViewAsync(RecordBatch view, long[] weights, long tick, CancellationToken cancellationToken)
    {
        if (Mode != OutputMode.Truncate)
        {
            throw new InvalidOperationException("WriteViewAsync is for Truncate mode.");
        }

        var table = Table();

        // Refresh so Overwrite computes remove-files against the latest committed
        // snapshot (its own prior write), then atomically replace the contents.
        await table.RefreshAsync(cancellationToken).ConfigureAwait(false);
        await table.WriteAsync(new[] { view }, DeltaWriteMode.Overwrite, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<long> ResumeChangelogAsync(bool fresh, CancellationToken cancellationToken)
    {
        if (Mode != OutputMode.Changelog)
        {
            throw new InvalidOperationException("ResumeChangelogAsync is for Changelog mode.");
        }

        var table = Table();
        await table.RefreshAsync(cancellationToken).ConfigureAwait(false);
        if (fresh)
        {
            // A run from nothing: what an earlier run appended describes another history, so it
            // goes, in one commit with the batch-id record reset (Feldera's truncate-on-start).
            await using var txn = table.StartTransaction();
            await txn.DeleteAsync(global::EngineeredWood.Expressions.Expressions.True, cancellationToken).ConfigureAwait(false);
            txn.RequireAppTransaction(AppId, 0);
            await txn.CommitAsync(cancellationToken).ConfigureAwait(false);
            _recordedBatch = 0;
        }
        else
        {
            _recordedBatch = table.CurrentSnapshot.AppTransactions.TryGetValue(AppId, out var recorded)
                ? recorded.Version
                : null;
        }

        _changelogResumed = true;
        return _recordedBatch ?? 0;
    }

    public async ValueTask WriteDeltaAsync(RecordBatch delta, long[] weights, long tick, CancellationToken cancellationToken)
    {
        if (Mode != OutputMode.Changelog)
        {
            throw new InvalidOperationException("WriteDeltaAsync is for Changelog mode.");
        }

        ArgumentNullException.ThrowIfNull(delta);
        ArgumentNullException.ThrowIfNull(weights);
        if (!_changelogResumed)
        {
            throw new InvalidOperationException(
                $"DeltaOutputConnector '{ViewName}': call ResumeChangelogAsync before the first changelog write (the runner does this).");
        }

        if (delta.Length == 0)
        {
            return; // nothing to append this batch
        }

        var table = Table();
        var n = delta.ColumnCount;
        var arrays = new IArrowArray[n + 2];
        for (var i = 0; i < n; i++)
        {
            arrays[i] = delta.Column(i);
        }

        var op = new StringArray.Builder();
        var ts = new Int64Array.Builder();
        for (var i = 0; i < delta.Length; i++)
        {
            op.Append(weights[i] switch
            {
                1 => "i",
                -1 => "d",
                var w => throw new ArgumentException(
                    $"a changelog row is one changed copy (weight +1 or -1), not {w}", nameof(weights)),
            });
            ts.Append(tick);
        }

        arrays[n] = op.Build();
        arrays[n + 1] = ts.Build();
        var augmented = new RecordBatch(_changelogArrow!, arrays, delta.Length);

        await table.RefreshAsync(cancellationToken).ConfigureAwait(false);
        await using var txn = table.StartTransaction();

        // A batch the table already holds (written before a crash, replayed after it) is skipped
        // before any file is written.
        if (txn.IsAppTransactionApplied(AppId, tick))
        {
            return;
        }

        await txn.WriteAsync(new[] { augmented }, cancellationToken).ConfigureAwait(false);

        // The rows and the batch id land in one commit. The precondition is what this sink last
        // saw recorded: a concurrent writer under the same app id makes the commit fail, not repeat.
        txn.RequireAppTransaction(
            AppId,
            tick,
            _recordedBatch is { } recorded ? AppTransactionPrecondition.Exactly(recorded) : AppTransactionPrecondition.Absent);
        await txn.CommitAsync(cancellationToken).ConfigureAwait(false);
        _recordedBatch = tick;
    }

    private DeltaTable Table() =>
        _table ?? throw new InvalidOperationException(
            $"DeltaOutputConnector '{ViewName}' not bound — call BindSchemaAsync first (the runner does this).");

    public ValueTask DisposeAsync()
    {
        _table?.Dispose();
        return ValueTask.CompletedTask;
    }
}
