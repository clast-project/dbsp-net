// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using Apache.Arrow.Ipc;
using DbspNet.Arrow;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.IO;
using DbspNet.Persistence.IO.Local;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using ArrowSchema = Apache.Arrow.Schema;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Persistence;

/// <summary>
/// Approach (A) input replay. Captures every per-tick input delta to an
/// Arrow IPC log, and replays existing logs on reopen so the engine
/// reaches the state of the last completed <see cref="WriteSnapshotAsync"/>
/// or dispose.
/// </summary>
/// <remarks>
/// <para><b>Scope.</b> Works over any <see cref="ICompiledCircuit"/> — both
/// <see cref="CompiledQuery"/> and <see cref="CompiledProgram"/> — since all it
/// needs is the circuit to snapshot, the per-table input handles to capture and
/// replay, and a way to commit a tick.</para>
/// <para><b>Lifecycle.</b> Construct via
/// <see cref="CreateAsync(ICompiledCircuit, ITableFileSystem, ITableFileSystem?, CancellationToken)"/>
/// (or the path-based convenience overload). The factory discovers any
/// existing WAL segments, validates the manifest's plan fingerprint,
/// replays existing segments to bring the engine to the post-WAL state,
/// then opens a fresh segment for new appends. <see cref="StepAsync"/>
/// takes over <see cref="ICompiledCircuit.Step"/> on the recorder side: it
/// writes the per-tick input buffer to the open segment, then steps the
/// circuit. The segment is closed, and the manifest rewritten to include
/// it, by <see cref="WriteSnapshotAsync"/> and
/// <see cref="IAsyncDisposable.DisposeAsync"/>.</para>
/// <para><b>Durability.</b> A step alone does not make its input durable.
/// Input is durable once a <see cref="WriteSnapshotAsync"/> or a dispose
/// after it has succeeded. A process that ends without one (a crash, a
/// kill) reopens, without an error, at the last of either: every tick
/// since is lost, even where its bytes had reached the segment's file.
/// A host that cannot push that input again must snapshot as often as the
/// input it can afford to lose.</para>
/// <para><b>Failed writes.</b> After a write to the log fails, no tick is
/// stepped until a <see cref="WriteSnapshotAsync"/> succeeds:
/// <see cref="StepAsync"/> refuses, so a tick it accepted is never
/// missing from the log. Every tick accepted before the failure stays
/// recorded.</para>
/// <para><b>Plan fingerprint.</b> The manifest stores a hash of the
/// input table schemas (column names + types). On reopen, a
/// mismatch throws — preventing a WAL recorded against schema A from
/// being silently replayed into schema B. The fingerprint deliberately
/// ignores the view/SELECT bodies, so changes to the query don't invalidate
/// the WAL.</para>
/// <para><b>Storage.</b> Backed by <see cref="ITableFileSystem"/>:
/// file paths are <c>manifest.json</c> and per-(table, segment) entries
/// like <c>{table}.{segmentId}.arrows</c>. Each segment is a long-
/// lived sequential file that the cloud impl backs with a multipart
/// upload — finalized on segment rotation or
/// <see cref="DisposeAsync"/>.</para>
/// </remarks>
public sealed class WalRecorder : IAsyncDisposable, IDisposable
{
    internal const string ManifestKey = "manifest.json";

    private readonly ICompiledCircuit _compiled;
    private readonly ITableFileSystem _fs;
    private readonly ITableFileSystem? _snapshotFs;
    private readonly string _planFingerprint;

    // Per-table per-tick accumulator. Multiple Push calls within one tick
    // are summed (Z-set semantics) so the WAL records one batch per
    // (table, tick) regardless of how many user calls produced it.
    private readonly Dictionary<string, Dictionary<StructuralRow, long>> _tickBuffers
        = new(StringComparer.Ordinal);

    // Subscriptions on each TableInput — kept so we can detach on Dispose.
    private readonly List<(TableInput Input, Action<ZSet<StructuralRow, Z64>> Handler, Action Discarded)>
        _subscriptions = new();

    // One table's file of a segment.
    private sealed class TableLog(ArrowDeltaWriter writer, HashingSequentialFile file)
    {
        public ArrowDeltaWriter Writer { get; } = writer;

        public HashingSequentialFile File { get; } = file;

        // The file as of the last tick every table recorded: what must be there when a later write fails.
        public FileDigest LastTick { get; set; } = FileDigest.Of(0, file.Checksum);

        public bool EndTried { get; set; }

        // A write, flush or close of this file failed: it is read back before it is recorded.
        public bool Suspect { get; set; }

        public bool Closed { get; set; }

        // The whole file as closed, for the manifest; null until then, or while it cannot be read back.
        public FileDigest? Digest { get; set; }
    }

    // The current segment's files, by table. They stay here once closed, until the next segment is open.
    private Dictionary<string, TableLog> _writers = new(StringComparer.Ordinal);

    // Segment files the manifest names or is about to, not known to be synced: the next manifest write does
    // it first. Closed ones, and those replayed on open (the process that wrote them may not have synced them).
    private readonly List<string> _unsynced = new();

    // Files of segments the manifest no longer names, to be deleted.
    private readonly List<string> _orphans = new();

    // The current segment takes no more ticks: a write to it failed, or a snapshot or dispose began to
    // close it. Only a finished rotation (WriteSnapshotAsync) clears it; until then no tick may be
    // stepped, as it would not be recorded.
    private bool _needsRotation;

    // A step's write to the current segment failed: the tables may differ by a tick.
    private bool _stepFailed;

    // The segments before the current one.
    private List<WalSegment> _segments = new();
    private int _currentSegmentTicks;
    private int _currentSegmentId;
    private long _currentSegmentStartTick;
    private bool _disposed;

    private WalRecorder(ICompiledCircuit compiled, ITableFileSystem walFs, ITableFileSystem? snapshotFs)
    {
        _compiled = compiled;
        _fs = walFs;
        _snapshotFs = snapshotFs;
        _planFingerprint = WalManifest.ComputePlanFingerprint(compiled);

        // A program that reads error_view holds its rows as state: they are recorded and replayed as
        // a table's are (a replayed source push carries only its good rows). The plan fingerprint
        // stays over the source tables.
        var inputs = new Dictionary<string, TableInput>(compiled.Inputs, StringComparer.Ordinal);
        if (compiled is CompiledProgram { ErrorInput: { } errorInput })
        {
            inputs[ErrorView.Name] = errorInput;
        }

        _inputs = inputs;
    }

    // Every input the WAL records: the source tables, and error_view's when the program reads it.
    private readonly IReadOnlyDictionary<string, TableInput> _inputs;

    /// <summary>
    /// Convenience factory for the local-filesystem case. Equivalent to
    /// <c>CreateAsync(query, new LocalTableFileSystem(walPath),
    /// snapshotDir is null ? null : new LocalTableFileSystem(snapshotDir))</c>.
    /// </summary>
    public static ValueTask<WalRecorder> CreateAsync(
        ICompiledCircuit compiled,
        string walPath,
        string? snapshotDir = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(compiled);
        ArgumentNullException.ThrowIfNull(walPath);
        return CreateAsync(
            compiled,
            new LocalTableFileSystem(walPath),
            snapshotDir is null ? null : new LocalTableFileSystem(snapshotDir),
            cancellationToken);
    }

    public static async ValueTask<WalRecorder> CreateAsync(
        ICompiledCircuit compiled,
        ITableFileSystem walFs,
        ITableFileSystem? snapshotFs = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(compiled);
        ArgumentNullException.ThrowIfNull(walFs);
        var recorder = new WalRecorder(compiled, walFs, snapshotFs);
        await recorder.InitializeAsync(cancellationToken).ConfigureAwait(false);
        return recorder;
    }

    private async ValueTask InitializeAsync(CancellationToken cancellationToken)
    {
        // Hybrid recovery: load the snapshot first (if present), then
        // replay the WAL from snapshotTick onwards. The snapshot brings
        // the circuit to tick T quickly; the WAL replays only the
        // incremental delta since. Only a missing pointer means "no snapshot": one that names a
        // snapshot that cannot be read fails here (ReadAsync throws), as in SnapshotCheckpointStore.
        long snapshotTick = 0;
        if (_snapshotFs is not null && await Snapshot.PointerExistsAsync(_snapshotFs, cancellationToken).ConfigureAwait(false))
        {
            await Snapshot.ReadAsync(_compiled.Circuit, _snapshotFs, cancellationToken).ConfigureAwait(false);
            snapshotTick = _compiled.Circuit.TickCount;
        }

        if (await _fs.ExistsAsync(ManifestKey, cancellationToken).ConfigureAwait(false))
        {
            var manifest = await WalManifest.ReadAsync(_fs, ManifestKey, cancellationToken).ConfigureAwait(false);
            manifest.EnsureSchemaVersion();

            if (manifest.PlanFingerprint != _planFingerprint)
            {
                throw new InvalidDataException(
                    "WAL plan fingerprint mismatch — the table schemas in this " +
                    "store differ from the current query. Recorded: " +
                    $"{manifest.PlanFingerprint}; current: {_planFingerprint}.");
            }

            ValidateTablesMatch(manifest);
            ValidateSnapshotPairing(manifest, snapshotTick, _snapshotFs is not null);
            await ReplayAsync(manifest, snapshotTick, cancellationToken).ConfigureAwait(false);
            _segments = manifest.Segments.ToList();
            _currentSegmentId = (_segments.Count == 0 ? 0 : _segments[^1].Id) + 1;
            _currentSegmentStartTick = _segments.Count == 0
                ? 0
                : _segments[^1].StartTick + _segments[^1].Ticks;
            await FindOrphansAsync(cancellationToken).ConfigureAwait(false);
        }
        else
        {
            // No WAL yet, but we may have just loaded a snapshot. Future
            // segments append after the snapshot tick so absolute tick
            // numbers stay consistent across the session boundary.
            _currentSegmentStartTick = snapshotTick;
        }

        _writers = await OpenSegmentAsync(_currentSegmentId, cancellationToken).ConfigureAwait(false);
        try
        {
            await WriteManifestAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await AbandonAsync(_writers).ConfigureAwait(false);
            throw;
        }

        SubscribeToInputs();
    }

    // Segment files an earlier process pruned and did not delete (it ended first, or the delete failed): the
    // next snapshot deletes them. Best effort, as the delete is: a store that cannot be listed still opens.
    private async ValueTask FindOrphansAsync(CancellationToken cancellationToken)
    {
        var named = _segments.Select(s => s.Id).ToHashSet();
        try
        {
            await foreach (var file in _fs.ListAsync("", cancellationToken).ConfigureAwait(false))
            {
                if (CheckpointVerifier.SegmentId(file.Path) is { } id && id < _currentSegmentId && !named.Contains(id) &&
                    _inputs.Keys.Any(table => SegmentKey(table, id) == file.Path))
                {
                    _orphans.Add(file.Path);
                }
            }
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
        }
    }

    /// <summary>
    /// Equivalent to <c>query.Step()</c>, but first writes the per-tick
    /// input buffer to the open WAL segment. Every table writes one batch
    /// per tick (possibly empty), so segment batch indices stay aligned
    /// with tick numbers across all tables. The tick is not durable until
    /// a later <see cref="WriteSnapshotAsync"/> or dispose succeeds (see
    /// the class remarks).
    /// </summary>
    /// <remarks>
    /// If the write to the log fails, the circuit has not stepped and the
    /// tick's input is still queued. Every later call throws
    /// <see cref="InvalidOperationException"/> until a
    /// <see cref="WriteSnapshotAsync"/> succeeds; then call this again,
    /// without pushing the input again. A recorder with no snapshot store
    /// must be disposed and reopened over a new circuit, and the failed
    /// tick's input pushed to that one.
    /// </remarks>
    public ValueTask StepAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        // Fail-stop (docs/design-robustness.md, Phase 3): after a failed step, refuse before this
        // tick's input reaches the WAL. The failed tick itself stays recorded (its input was written
        // before the step), so reopening the WAL replays it; the host must not push it again.
        _compiled.Circuit.ThrowIfPoisoned();
        if (_needsRotation)
        {
            throw new InvalidOperationException(
                "a write to the WAL failed, or a WAL snapshot did not finish, so this tick would not be recorded; " +
                (_snapshotFs is null
                    ? "dispose this recorder and open the WAL again with a new circuit"
                    : "retry WriteSnapshotAsync, then step again (the input pushed so far is still queued)"));
        }

        // Build every table's batch before writing any, so that one that cannot be built leaves the
        // segment as it was.
        var deltas = new Queue<(TableLog Log, ArrowDelta Delta)>(_writers.Count);
        try
        {
            foreach (var (table, log) in _writers)
            {
                deltas.Enqueue((log, MaterialiseTickBuffer(_inputs[table].Schema, _tickBuffers[table])));
            }

            while (deltas.TryDequeue(out var next))
            {
                try
                {
                    next.Log.Writer.WriteDelta(next.Delta); // it disposes the batch's arrays
                }
                catch
                {
                    // Some tables may have this tick and others not, and this one may have a part of it: the
                    // segment ends at the tick before. The buffers are kept, as the circuit's queued input is.
                    next.Log.Suspect = true;
                    _stepFailed = true;
                    _needsRotation = true;
                    throw;
                }
            }
        }
        finally
        {
            // After a failure: the batches not handed to a writer.
            foreach (var (_, delta) in deltas)
            {
                delta.Rows.Dispose();
            }
        }

        foreach (var (table, log) in _writers)
        {
            log.LastTick = FileDigest.Of(log.File.BytesWritten, log.File.Checksum);
            _tickBuffers[table].Clear();
        }

        _currentSegmentTicks++;
        _compiled.Step();
        return default;
    }

    /// <summary>
    /// Take an end-of-tick state snapshot, prune the WAL prefix that's
    /// fully covered by the snapshot, and rotate to a fresh WAL segment.
    /// Requires the recorder to have been constructed with a snapshot
    /// store. Must be called between <see cref="StepAsync"/> invocations —
    /// i.e. with no pending input pushes, except after a failure (below).
    /// </summary>
    /// <remarks>
    /// If it throws, retry it: <see cref="StepAsync"/> refuses until a call has
    /// opened a new segment and named it in the manifest. Input may be pending
    /// then; it goes into the first tick of the new segment.
    /// </remarks>
    public async ValueTask WriteSnapshotAsync(
        int snapshotRetainCount = 1, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _compiled.Circuit.ThrowIfPoisoned();
        if (_snapshotFs is null)
        {
            throw new InvalidOperationException(
                "WriteSnapshotAsync: this WalRecorder was constructed without a snapshot store; " +
                "pass one to CreateAsync to enable snapshotting.");
        }

        if (!_needsRotation)
        {
            EnsureBuffersEmpty();
            _needsRotation = true;
        }

        // Close current segment writers — IPC streams need the trailer
        // before they can be replayed by another reader. A file that cannot
        // be read back after a failed write does not stop the snapshot,
        // which covers its ticks.
        await CloseWritersAsync().ConfigureAwait(false);

        // Record the closed segment before the snapshot commits. The two stores commit separately,
        // so a crash between them leaves one ahead: a WAL that covers ticks the old snapshot does not
        // is replayed; a snapshot ahead of every tick the WAL records is refused as a stranger's
        // (ValidateSnapshotPairing), so it must never exist. Every attempt writes it: a retry after
        // this write failed must not skip it.
        await WriteManifestAsync(cancellationToken).ConfigureAwait(false);

        using (CheckpointCleanup.Inline())
        {
            await Snapshot.WriteAsync(_compiled.Circuit, _snapshotFs, snapshotRetainCount, cancellationToken).ConfigureAwait(false);
        }
        var snapshotTick = _compiled.Circuit.TickCount;

        var keepers = new List<WalSegment>();
        var pruned = new List<WalSegment>();
        foreach (var seg in RecordedSegments())
        {
            if (seg.StartTick + seg.Ticks <= snapshotTick)
            {
                pruned.Add(seg);
            }
            else
            {
                keepers.Add(seg);
            }
        }

        // Rotate to a fresh segment. Segment ids are monotonic — never
        // reused, even across prunes — so on-store key names can't
        // collide with stale entries. Nothing here changes until the new
        // segment is open and named in the manifest: if either fails, the
        // closed segment stays the current one, and a retry opens the same
        // id again.
        var nextId = _currentSegmentId + 1;
        var next = await OpenSegmentAsync(nextId, cancellationToken).ConfigureAwait(false);
        try
        {
            await WriteManifestAsync([.. keepers, new WalSegment(nextId, 0, snapshotTick)], cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await AbandonAsync(next).ConfigureAwait(false);
            throw;
        }

        _segments = keepers;
        _writers = next;
        _currentSegmentId = nextId;
        _currentSegmentStartTick = snapshotTick;
        _currentSegmentTicks = 0;
        _stepFailed = false;
        _needsRotation = false;

        // Manifest committed without the pruned segments. Best-effort
        // cleanup of the orphan files: the rotation is done, so a failure
        // here (or a cancellation) must not say otherwise. What is left is
        // tried again after the next snapshot, by this process or (FindOrphansAsync) a later one.
        _orphans.AddRange(pruned.SelectMany(seg => _inputs.Keys.Select(table => SegmentKey(table, seg.Id))));
        var orphans = _orphans.ToHashSet(StringComparer.Ordinal);
        _unsynced.RemoveAll(orphans.Contains);
        _orphans.Clear();
        foreach (var key in orphans)
        {
            try
            {
                await _fs.DeleteAsync(key, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
                _orphans.Add(key);
            }
        }
    }

    /// <summary>
    /// Close the current segment and record it in the manifest. If this
    /// throws, the ticks since the last snapshot may not be recorded, and the
    /// recorder is not disposed: call it again to retry, or call
    /// <see cref="WriteSnapshotAsync"/>, which covers them. It keeps throwing
    /// for as long as they are not recorded.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _needsRotation = true;
        var unreadable = await CloseWritersAsync().ConfigureAwait(false);
        await WriteManifestAsync(default).ConfigureAwait(false);
        if (unreadable is not null)
        {
            // The manifest names them all the same: a reopen replays them if it can read the files, and
            // else fails instead of losing the ticks silently.
            throw new IOException(
                $"the WAL's segment {_currentSegmentId} could not be read back after a failed write, so its {_currentSegmentTicks} " +
                "tick(s) may not be recorded, and opening this WAL fails unless the files can be read then; retry the dispose" +
                (_snapshotFs is null ? "" : ", or call WriteSnapshotAsync, which covers them"), unreadable);
        }

        // Only now: after a dispose that failed, a WriteSnapshotAsync lets steps go on, and what is pushed
        // for them must still be recorded.
        foreach (var (input, handler, discarded) in _subscriptions)
        {
            input.OnPushed -= handler;
            input.OnDiscarded -= discarded;
        }

        _disposed = true;
    }

    // Close the current segment's files, and take each one's length and checksum. A failed flush throws
    // with the file still open, so that a retry can write what is buffered. A file that a write failed on
    // is read back, and must hold every accepted tick. Returns why one could not be, if ticks depend on it;
    // a retry reads it again. Files done by an earlier call are left alone.
    private async ValueTask<Exception?> CloseWritersAsync()
    {
        Exception? unreadable = null;
        foreach (var (table, log) in _writers)
        {
            var key = SegmentKey(table, _currentSegmentId);
            if (!log.Closed)
            {
                await CloseAsync(log).ConfigureAwait(false);
                _unsynced.Add(key); // read back or not: the manifest names it either way
            }

            if (log.Digest is not null)
            {
                continue;
            }

            try
            {
                log.Digest = log.Suspect
                    ? await ReadBackAsync(key, log.LastTick).ConfigureAwait(false)
                    : FileDigest.Of(log.File.BytesWritten, log.File.Checksum);
            }
            catch (Exception e)
            {
                unreadable ??= e;
            }
        }

        return _currentSegmentTicks > 0 ? unreadable : null;
    }

    private async ValueTask CloseAsync(TableLog log)
    {
        if (!log.EndTried)
        {
            log.EndTried = true;
            if (!_stepFailed) // else one table may have a tick another has not: no file is complete
            {
                try
                {
                    log.Writer.Dispose(); // the end marker; it leaves the file open
                }
                catch (Exception)
                {
                    log.Suspect = true; // every tick may still be there
                }
            }
        }

        try
        {
            await log.File.FlushAsync().ConfigureAwait(false);
        }
        catch
        {
            log.Suspect = true;
            throw;
        }

        try
        {
            await log.File.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            log.Suspect = true;
        }

        log.Closed = true;
    }

    // The closed file's digest as it is now, if it still starts with what the accepted ticks wrote.
    private async ValueTask<FileDigest> ReadBackAsync(string key, FileDigest accepted)
    {
        await using var file = await _fs.OpenReadAsync(key).ConfigureAwait(false);
        var (length, checksum) = await ContentChecksum.VerifyPrefixAsync(file, key, accepted.Length, accepted.Checksum).ConfigureAwait(false);
        return FileDigest.Of(length, checksum);
    }

    private List<WalSegment> RecordedSegments() => [.. _segments, CurrentSegment()];

    // The current segment as the manifest records it: without digests while it is open, or if it has no ticks
    // and could not be read back. One with ticks that could not is recorded by what its files must start with.
    private WalSegment CurrentSegment()
    {
        var closed = _writers.Values.All(l => l.Closed);
        var verified = _writers.Values.All(l => l.Digest is not null);
        var ticks = closed ? _currentSegmentTicks : 0;
        var recorded = verified || ticks > 0;
        return new WalSegment(
            _currentSegmentId,
            ticks,
            _currentSegmentStartTick,
            recorded ? _writers.ToDictionary(w => w.Key, w => w.Value.Digest ?? w.Value.LastTick, StringComparer.Ordinal) : null,
            recorded && !verified);
    }

    /// <summary>
    /// Synchronous fallback for callers that haven't migrated to
    /// <see cref="DisposeAsync"/>. Blocks on the underlying async work.
    /// </summary>
    public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();

    private static string SegmentKey(string tableName, int segmentId) =>
        $"{tableName}.{segmentId}.arrows";

    private void EnsureBuffersEmpty()
    {
        foreach (var (table, buf) in _tickBuffers)
        {
            if (buf.Count > 0)
            {
                throw new InvalidOperationException(
                    $"WriteSnapshotAsync: pending input on table '{table}' — call StepAsync() to " +
                    "commit unpushed deltas before snapshotting, or avoid pushing inputs " +
                    "between StepAsync and WriteSnapshotAsync.");
            }
        }
    }

    private void SubscribeToInputs()
    {
        foreach (var (table, input) in _inputs)
        {
            _tickBuffers[table] = new Dictionary<StructuralRow, long>();
            var local = table;
            void Handler(ZSet<StructuralRow, Z64> zset) => Accumulate(local, zset);

            // A runner that rejects a version drops the table's queued pushes (TableInput.DiscardQueued):
            // drop them from this tick's buffer too, or the next StepAsync records rows that never
            // reached the circuit.
            void Discarded() => _tickBuffers[local].Clear();
            input.OnPushed += Handler;
            input.OnDiscarded += Discarded;
            _subscriptions.Add((input, Handler, Discarded));
        }
    }

    private void Accumulate(string table, ZSet<StructuralRow, Z64> zset)
    {
        var buf = _tickBuffers[table];
        foreach (var (row, weight) in zset)
        {
            if (buf.TryGetValue(row, out var existing))
            {
                var sum = existing + weight.Value;
                if (sum == 0)
                {
                    buf.Remove(row);
                }
                else
                {
                    buf[row] = sum;
                }
            }
            else
            {
                buf[row] = weight.Value;
            }
        }
    }

    // Open a file per table for a new segment: all of them, or none left open.
    private async ValueTask<Dictionary<string, TableLog>> OpenSegmentAsync(int segmentId, CancellationToken cancellationToken)
    {
        var logs = new Dictionary<string, TableLog>(StringComparer.Ordinal);
        try
        {
            foreach (var (table, input) in _inputs)
            {
                var dataSchema = ArrowSchemaBridge.ToArrow(input.Schema);
                var schemaWithWeight = ArrowIpcExtensions.AppendWeightField(dataSchema);
                var file = new HashingSequentialFile(
                    await _fs.CreateAsync(SegmentKey(table, segmentId), overwrite: true, cancellationToken).ConfigureAwait(false));
                logs[table] = new TableLog(new ArrowDeltaWriter(file.AsStream(), schemaWithWeight, leaveOpen: true), file);
            }
        }
        catch
        {
            await AbandonAsync(logs).ConfigureAwait(false);
            throw;
        }

        return logs;
    }

    // Close the files of a segment that no tick was written to, leaving them empty.
    private static async ValueTask AbandonAsync(Dictionary<string, TableLog> logs)
    {
        foreach (var log in logs.Values)
        {
            try
            {
                await log.File.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // The failure that led here is the one to report.
            }
        }
    }

    private async ValueTask ReplayAsync(WalManifest manifest, long snapshotTick, CancellationToken cancellationToken)
    {
        foreach (var segment in manifest.Segments)
        {
            // Fast-skip whole segments that lie entirely inside the snapshot
            // range — no need to open the IPC streams at all.
            if (segment.StartTick + segment.Ticks <= snapshotTick)
            {
                continue;
            }

            // The segment that was open when its process ended: nothing recorded, and its files may be
            // missing (they are not synced until it is closed). A closed one without ticks has its
            // digests, and is checked.
            if (segment.Ticks == 0 && segment.Files is null)
            {
                continue;
            }

            await ReplaySegmentAsync(segment, snapshotTick, cancellationToken).ConfigureAwait(false);
            _unsynced.AddRange(_inputs.Keys.Select(table => SegmentKey(table, segment.Id)));
        }
    }

    private async ValueTask ReplaySegmentAsync(WalSegment segment, long snapshotTick, CancellationToken cancellationToken)
    {
        var readers = new Dictionary<string, (ArrowStreamReader Reader, IRandomAccessFile File, Stream Stream)>(StringComparer.Ordinal);
        try
        {
            foreach (var table in _inputs.Keys)
            {
                var key = SegmentKey(table, segment.Id);
                if (!await _fs.ExistsAsync(key, cancellationToken).ConfigureAwait(false))
                {
                    throw new FileNotFoundException(
                        $"WAL segment file '{key}' missing — manifest says segment {segment.Id} should exist", key);
                }

                var file = await _fs.OpenReadAsync(key, cancellationToken).ConfigureAwait(false);

                // Checked whole before any of it is decoded.
                try
                {
                    var digest = segment.Files is { } files && files.TryGetValue(table, out var d)
                        ? d
                        : throw new CorruptStateException(key, 0, -1, $"WAL segment file '{key}' has no checksum in the manifest; not decoded");
                    if (segment.Unverified)
                    {
                        await ContentChecksum.VerifyPrefixAsync(file, key, digest.Length, digest.Checksum, cancellationToken).ConfigureAwait(false);
                    }
                    else
                    {
                        await ContentChecksum.VerifyFileAsync(file, key, digest.Length, digest.Checksum, cancellationToken).ConfigureAwait(false);
                    }
                }
                catch
                {
                    await file.DisposeAsync().ConfigureAwait(false);
                    throw;
                }

                var stream = file.AsStream();
                readers[table] = (new ArrowStreamReader(stream, leaveOpen: false), file, stream);
            }

            for (var tick = 0; tick < segment.Ticks; tick++)
            {
                var absoluteTick = segment.StartTick + tick;
                var alreadyApplied = absoluteTick < snapshotTick;

                foreach (var (table, entry) in readers)
                {
                    var batch = entry.Reader.ReadNextRecordBatch();
                    if (batch is null)
                    {
                        throw new InvalidDataException(
                            $"WAL segment {segment.Id}, table '{table}': " +
                            $"expected {segment.Ticks} batches, got {tick}");
                    }

                    using (batch)
                    {
                        if (alreadyApplied || batch.Length == 0)
                        {
                            continue;
                        }

                        using var memory = new MemoryStream();
                        using (var w = new ArrowStreamWriter(memory, batch.Schema, leaveOpen: true))
                        {
                            w.WriteRecordBatch(batch);
                            w.WriteEnd();
                        }

                        memory.Position = 0;
                        _inputs[table].ReadArrowStream(memory);
                    }
                }

                if (!alreadyApplied)
                {
                    _compiled.Step();
                }
            }
        }
        finally
        {
            foreach (var entry in readers.Values)
            {
                entry.Reader.Dispose();
                await entry.File.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private static void ValidateSnapshotPairing(WalManifest manifest, long snapshotTick, bool snapshotStore)
    {
        // The WAL is cut only up to a committed snapshot, so one that starts past tick 0 needs that
        // snapshot, or a later one: the input before it is nowhere else. Replaying what is left would
        // lose that state, and number the ticks wrong, so that a later snapshot and the WAL overlap (#235).
        var walStart = manifest.Segments.Count > 0 ? manifest.Segments[0].StartTick : 0;
        if (walStart > snapshotTick)
        {
            throw new InvalidDataException(
                $"snapshot/WAL pairing inconsistent: the WAL starts at tick {walStart}, but " +
                (snapshotTick > 0
                    ? $"the snapshot is at tick {snapshotTick}"
                    : snapshotStore ? "the snapshot store holds no committed snapshot (tick 0)" : "no snapshot store was given (tick 0)") +
                ". The ticks between are in neither: open the WAL with the snapshot store it was written with.");
        }

        if (snapshotTick == 0)
        {
            return;
        }

        // The snapshot says we're at tick T; the WAL must contain ticks up
        // to at least T-1 inclusive, otherwise the WAL is older than the
        // snapshot and there's no consistent way to continue.
        var walTotalTicks = 0L;
        if (manifest.Segments.Count > 0)
        {
            var last = manifest.Segments[^1];
            walTotalTicks = last.StartTick + last.Ticks;
        }

        if (walTotalTicks < snapshotTick)
        {
            throw new InvalidDataException(
                $"snapshot/WAL pairing inconsistent: snapshot is at tick {snapshotTick} " +
                $"but the WAL only covers {walTotalTicks} ticks. The WAL is older than " +
                "the snapshot — check that both stores belong to the same session.");
        }
    }

    private void ValidateTablesMatch(WalManifest manifest)
    {
        var current = _inputs.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray();
        var recorded = manifest.Tables.OrderBy(k => k, StringComparer.Ordinal).ToArray();
        if (!current.SequenceEqual(recorded, StringComparer.Ordinal))
        {
            throw new InvalidDataException(
                $"WAL table set {{{string.Join(",", recorded)}}} does not match " +
                $"current query's input tables {{{string.Join(",", current)}}}");
        }
    }

    private ValueTask WriteManifestAsync(CancellationToken cancellationToken)
    {
        // Always include the current pending segment, even with 0 ticks.
        // Preserves the StartTick high-water mark across a WriteSnapshot
        // that pruned every committed segment — without it, a reopen
        // would see an empty manifest and falsely conclude the WAL is
        // older than the snapshot. An empty segment file is fine: replay
        // opens it, reads 0 batches, closes.
        return WriteManifestAsync(RecordedSegments(), cancellationToken);
    }

    private async ValueTask WriteManifestAsync(IReadOnlyList<WalSegment> segments, CancellationToken cancellationToken)
    {
        // What the manifest records must be durable before the manifest is.
        if (_unsynced.Count > 0)
        {
            if (Snapshot.DurableStore(_fs) is { } durable) // else kept: Snapshot.Durable may be on at the next write
            {
                await SyncSegmentsAsync(durable, cancellationToken).ConfigureAwait(false);
            }
        }

        var manifest = new WalManifest(
            WalManifest.CurrentSchemaVersion,
            _planFingerprint,
            _inputs.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray(),
            segments);
        await manifest.WriteAsync(_fs, ManifestKey, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask SyncSegmentsAsync(IDurableTableFileSystem durable, CancellationToken cancellationToken)
    {
        // A file that could not be read back may be missing, and must not stop a snapshot that covers its
        // ticks (a dispose throws for it anyway): each is synced if it can be, and else stays in the list.
        var unread = _writers.Where(w => w.Value is { Closed: true, Digest: null })
            .Select(w => SegmentKey(w.Key, _currentSegmentId)).ToHashSet(StringComparer.Ordinal);
        foreach (var key in _unsynced.Where(unread.Contains).ToArray())
        {
            try
            {
                await durable.SyncAsync([key], cancellationToken).ConfigureAwait(false);
                _unsynced.Remove(key);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
            }
        }

        var known = _unsynced.Where(key => !unread.Contains(key)).ToArray();
        if (known.Length > 0)
        {
            await durable.SyncAsync(known, cancellationToken).ConfigureAwait(false);
            _unsynced.RemoveAll(key => !unread.Contains(key));
        }
    }

    private static ArrowDelta MaterialiseTickBuffer(
        SqlSchema schema,
        Dictionary<StructuralRow, long> buffer)
    {
        var rowCount = buffer.Count;
        var columnCount = schema.Count;
        var perColumn = new object?[columnCount][];
        for (var c = 0; c < columnCount; c++)
        {
            perColumn[c] = new object?[rowCount];
        }

        var weights = new long[rowCount];
        var i = 0;
        foreach (var (row, weight) in buffer)
        {
            for (var c = 0; c < columnCount; c++)
            {
                perColumn[c][i] = row[c];
            }

            weights[i] = weight;
            i++;
        }

        var arrays = new IArrowArray[columnCount];
        for (var c = 0; c < columnCount; c++)
        {
            arrays[c] = ArrowColumnsAccessor.Build(schema[c].Type, perColumn[c]);
        }

        var arrowSchema = ArrowSchemaBridge.ToArrow(schema);
        var batch = new RecordBatch(arrowSchema, arrays, rowCount);
        return new ArrowDelta(batch, weights);
    }
}

/// <summary>
/// Bridge to <c>ArrowColumns.Build</c> — that helper is internal to
/// <c>DbspNet.Arrow</c>. Persistence sees it via
/// <c>InternalsVisibleTo</c>.
/// </summary>
internal static class ArrowColumnsAccessor
{
    public static IArrowArray Build(SqlType type, object?[] values) =>
        ArrowColumns.Build(type, values);
}
