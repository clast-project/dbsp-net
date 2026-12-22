// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text.Json;
using DbspNet.Core.Circuit;
using DbspNet.Core.IO;
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;

namespace DbspNet.Connectors.Abstractions;

/// <summary>
/// The recovered checkpoint: the engine tick it was taken at and each source's
/// committed offset at that tick.
/// </summary>
public sealed record CheckpointState(long Tick, IReadOnlyList<SourceCheckpoint> Offsets);

/// <summary>
/// Persists engine state and per-source offsets together so that, on recovery,
/// engine-tick T and each source's offset restore consistently — the invariant that
/// gives at-least-once (exactly-once with an idempotent sink). See
/// <c>docs/design-connectors.md</c>.
/// </summary>
public interface ICheckpointStore
{
    /// <summary>Snapshot the circuit's state and record <paramref name="offsets"/> as
    /// consumed through <c>circuit.TickCount</c>.</summary>
    ValueTask SaveAsync(RootCircuit circuit, IReadOnlyList<SourceCheckpoint> offsets, CancellationToken cancellationToken);

    /// <summary>Restore the circuit to the last committed checkpoint and return its tick
    /// + offsets, or <c>null</c> if no checkpoint exists (a fresh start).</summary>
    ValueTask<CheckpointState?> TryRestoreAsync(RootCircuit circuit, CancellationToken cancellationToken);
}

/// <summary>
/// <see cref="ICheckpointStore"/> for a data-parallel program: all <c>W</c> replicas and the
/// per-source offsets commit as one checkpoint.
/// </summary>
public interface IParallelCheckpointStore
{
    /// <summary>Snapshot every replica and record <paramref name="offsets"/> as consumed through
    /// <c>circuit.TickCount</c>, atomically.</summary>
    ValueTask SaveAsync(ParallelCircuit circuit, IReadOnlyList<SourceCheckpoint> offsets, CancellationToken cancellationToken);

    /// <summary>Restore every replica to the last committed checkpoint and return its tick +
    /// offsets, or <c>null</c> if no checkpoint exists (a fresh start).</summary>
    ValueTask<CheckpointState?> TryRestoreAsync(ParallelCircuit circuit, CancellationToken cancellationToken);
}

/// <summary>
/// <see cref="ICheckpointStore"/> backed by the engine's <see cref="Snapshot"/>. The
/// per-source offsets ride in the snapshot's <b>manifest metadata</b> (a single JSON
/// value under <see cref="OffsetsMetadataKey"/>), so they commit <b>atomically</b> with
/// the operator state — the manifest is written before the <c>current.txt</c> pointer
/// that makes the snapshot visible. Engine-tick T and the source offsets can therefore
/// never diverge (the exactly-once alignment invariant): a crash mid-checkpoint leaves
/// the prior snapshot intact, offsets and all.
/// <para>
/// It also stores parallel programs (<see cref="IParallelCheckpointStore"/>) through
/// <see cref="ParallelSnapshot"/>, with the offsets in the one <c>parallel.json</c> that commits
/// every worker. A checkpoint is restorable only at the worker count it was written with;
/// <see cref="RecordedWorkersAsync"/> reports it.
/// </para>
/// </summary>
/// <summary>A checkpoint store that also keeps the A2 tick journal (docs/design-durable-state.md
/// §1c) beside its snapshots, in the same store.</summary>
public interface ICheckpointJournalStore
{
    TickJournal Journal { get; }
}

public sealed class SnapshotCheckpointStore : ICheckpointStore, IParallelCheckpointStore, ICheckpointJournalStore
{
    /// <summary>Manifest-metadata key under which the offsets JSON is stored.</summary>
    public const string OffsetsMetadataKey = "connector.offsets";

    /// <summary>Manifest-metadata key of the ingest-error policy the checkpoint was written under
    /// (<c>quarantine</c> or <c>reject</c>; docs/design-data-errors.md). A restore under another
    /// policy is refused: replaying the journal would quarantine or reject different rows. A
    /// checkpoint without it (written before quarantine existed, when every row error rejected its
    /// batch, so no journaled tick holds one) restores under either.</summary>
    public const string IngestErrorsMetadataKey = "ingest.errors";

    /// <summary>The ingest-error policy a checkpoint's <paramref name="metadata"/> records, or null if it
    /// records none.</summary>
    public static IngestErrorPolicy? RecordedIngestErrors(IReadOnlyDictionary<string, string> metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        if (!metadata.TryGetValue(IngestErrorsMetadataKey, out var name))
        {
            return null;
        }

        foreach (var policy in Enum.GetValues<IngestErrorPolicy>())
        {
            if (IngestErrorPolicyMode.Name(policy) == name)
            {
                return policy;
            }
        }

        throw new InvalidDataException($"the checkpoint records an unknown ingest-error policy, '{name}'");
    }

    private readonly ITableFileSystem _fs;
    private readonly int _retainCount;

    /// <param name="fs">Where checkpoints live.</param>
    /// <param name="retainCount">Committed checkpoints to keep. Default 2 (Feldera keeps two): the
    /// previous one survives until the next is durable and committed.</param>
    public SnapshotCheckpointStore(ITableFileSystem fs, int retainCount = 2)
    {
        _fs = fs ?? throw new ArgumentNullException(nameof(fs));
        _retainCount = retainCount;
        Journal = new TickJournal(fs);
    }

    /// <summary>The tick journal kept beside the snapshots.</summary>
    public TickJournal Journal { get; }

    /// <summary>
    /// Entries written into every snapshot's manifest metadata beside the connector offsets: compile
    /// choices a restore must repeat to rebuild the same plan (for example the broadcast-join sizes,
    /// <c>DbspNet.Server</c>'s <c>compile.broadcast</c>). Read them back with
    /// <see cref="RecordedParallelMetadataAsync"/>.
    /// </summary>
    public Dictionary<string, string> ProgramMetadata { get; } = new(StringComparer.Ordinal);

    /// <summary>The metadata of the current parallel snapshot, or <c>null</c> when there is none
    /// (no snapshot, or a serial one).</summary>
    public ValueTask<IReadOnlyDictionary<string, string>?> RecordedParallelMetadataAsync(CancellationToken cancellationToken = default) =>
        ParallelSnapshot.ReadMetadataAsync(_fs, cancellationToken);

    /// <summary>The worker count of the current checkpoint (1 for a serial program), or
    /// <c>null</c> when none has been written.</summary>
    public ValueTask<int?> RecordedWorkersAsync(CancellationToken cancellationToken = default) =>
        ParallelSnapshot.RecordedWorkersAsync(_fs, cancellationToken);

    /// <summary>Re-shard the committed parallel snapshot to <paramref name="program"/>'s worker
    /// count, committing the result (<see cref="ParallelReshard"/>). Returns the old W, or null
    /// when nothing needed moving.</summary>
    public ValueTask<int?> ReshardAsync(ParallelCompiledProgram program, CancellationToken cancellationToken = default) =>
        ParallelReshard.RewriteAsync(_fs, program, _retainCount, cancellationToken);

    /// <summary>Wait for the pruning that follows a committed save, which otherwise runs on in the
    /// background: a process stopped during it leaves an older snapshot partly deleted.</summary>
    public ValueTask FinishCleanupAsync() => CheckpointCleanup.WaitAsync(_fs);

    public async ValueTask SaveAsync(
        RootCircuit circuit, IReadOnlyList<SourceCheckpoint> offsets, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(circuit);
        var marked = await OperationMarkers.WriteAsync(_fs, OperationMarkers.Checkpoint, circuit.TickCount, cancellationToken).ConfigureAwait(false);
        try
        {
            await Snapshot.WriteAsync(circuit, _fs, OffsetsMetadata(offsets), _retainCount, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            if (marked)
            {
                await OperationMarkers.RemoveAsync(_fs, OperationMarkers.Checkpoint).ConfigureAwait(false);
            }
        }
    }

    public async ValueTask SaveAsync(
        ParallelCircuit circuit, IReadOnlyList<SourceCheckpoint> offsets, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(circuit);
        var marked = await OperationMarkers.WriteAsync(_fs, OperationMarkers.Checkpoint, circuit.TickCount, cancellationToken).ConfigureAwait(false);
        try
        {
            await ParallelSnapshot.WriteAsync(circuit, _fs, OffsetsMetadata(offsets), _retainCount, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            if (marked)
            {
                await OperationMarkers.RemoveAsync(_fs, OperationMarkers.Checkpoint).ConfigureAwait(false);
            }
        }
    }

    private long _leftoverMarkers;

    /// <summary>
    /// Markers of a checkpoint or restore in progress that this store's restores found left behind by a process
    /// that ended during the operation (docs/design-memory-limits.md, D5); <c>/stats</c> reports it. Each is
    /// logged once, with the pid and tick it names, and removed; the cause is unknown.
    /// </summary>
    public long LeftoverMarkers => Interlocked.Read(ref _leftoverMarkers);

    /// <summary>The line the last leftover marker was logged as, or null.</summary>
    public string? LastLeftoverMarker { get; private set; }

    // Before a restore: log and count each marker a process left behind, then remove it, so it is reported once.
    private readonly HashSet<string> _reportedMarkers = new(StringComparer.Ordinal);

    private async ValueTask ReportLeftoversAsync(CancellationToken cancellationToken)
    {
        foreach (var (key, message) in await OperationMarkers.FindLeftoversAsync(_fs, cancellationToken).ConfigureAwait(false))
        {
            // A marker this store already reported and could not remove (a read-only store, say) is the same
            // marker again, not another ended process: reported and counted once.
            lock (_reportedMarkers)
            {
                if (!_reportedMarkers.Add(key + "\n" + message))
                {
                    continue;
                }
            }

            OperationMarkers.Log("dbspnet: " + message);
            LastLeftoverMarker = message;
            Interlocked.Increment(ref _leftoverMarkers);
            await OperationMarkers.RemoveAsync(_fs, key).ConfigureAwait(false);
        }
    }

    // A restore of the committed snapshot, inside the restore marker (D5).
    private async ValueTask<T> WithRestoreMarkerAsync<T>(Func<ValueTask<T>> restore, CancellationToken cancellationToken)
    {
        var tick = await Snapshot.PointerTickAsync(_fs, cancellationToken).ConfigureAwait(false) ?? -1;
        var marked = await OperationMarkers.WriteAsync(_fs, OperationMarkers.Restore, tick, cancellationToken).ConfigureAwait(false);
        try
        {
            return await restore().ConfigureAwait(false);
        }
        finally
        {
            if (marked)
            {
                await OperationMarkers.RemoveAsync(_fs, OperationMarkers.Restore).ConfigureAwait(false);
            }
        }
    }

    public async ValueTask<CheckpointState?> TryRestoreAsync(ParallelCircuit circuit, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(circuit);
        await ReportLeftoversAsync(cancellationToken).ConfigureAwait(false);

        // As for the serial program: only a missing pointer is a fresh start.
        if (!await Snapshot.PointerExistsAsync(_fs, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return await WithRestoreMarkerAsync<CheckpointState?>(
            async () =>
            {
                await ParallelSnapshot.ReadAsync(circuit, _fs, cancellationToken).ConfigureAwait(false);
                var metadata = await ParallelSnapshot.ReadMetadataAsync(_fs, cancellationToken).ConfigureAwait(false);
                CheckIngestErrors(metadata);
                return new CheckpointState(circuit.TickCount, ParseOffsets(metadata));
            },
            cancellationToken).ConfigureAwait(false);
    }

    // Refuse a checkpoint written under another ingest-error policy than this program's
    // (IngestErrorsMetadataKey). The restore fails, so the runner is left poisoned, not resumed.
    private void CheckIngestErrors(IReadOnlyDictionary<string, string>? recorded)
    {
        if (recorded is not null
            && recorded.TryGetValue(IngestErrorsMetadataKey, out var written)
            && ProgramMetadata.TryGetValue(IngestErrorsMetadataKey, out var running)
            && !string.Equals(written, running, StringComparison.Ordinal))
        {
            throw new InvalidDataException(
                $"the checkpoint was written under DBSPNET_INGEST_ERRORS={written}, but this program runs under {running}: "
                + $"restore it under {written}, or start without it (docs/design-data-errors.md)");
        }
    }

    private Dictionary<string, string> OffsetsMetadata(IReadOnlyList<SourceCheckpoint> offsets)
    {
        ArgumentNullException.ThrowIfNull(offsets);
        var metadata = new Dictionary<string, string>(ProgramMetadata, StringComparer.Ordinal)
        {
            [OffsetsMetadataKey] = JsonSerializer.Serialize(offsets),
        };
        return metadata;
    }

    // A snapshot without connector offsets (e.g. one written by a non-connector path): engine
    // state restores, but there is no source cursor to resume.
    private static SourceCheckpoint[] ParseOffsets(IReadOnlyDictionary<string, string>? metadata) =>
        metadata is null || !metadata.TryGetValue(OffsetsMetadataKey, out var json)
            ? []
            : JsonSerializer.Deserialize<SourceCheckpoint[]>(json)
                ?? throw new InvalidDataException("connector.offsets metadata deserialized to null");

    public async ValueTask<CheckpointState?> TryRestoreAsync(RootCircuit circuit, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(circuit);
        await ReportLeftoversAsync(cancellationToken).ConfigureAwait(false);

        // Only a missing pointer means "never checkpointed". A pointer naming a snapshot that
        // cannot be read must fail the restore, not silently restart from the sources' initial
        // offsets — ReadAsync throws for it.
        if (!await Snapshot.PointerExistsAsync(_fs, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return await WithRestoreMarkerAsync<CheckpointState?>(
            async () =>
            {
                await Snapshot.ReadAsync(circuit, _fs, cancellationToken).ConfigureAwait(false);

                var metadata = await Snapshot.ReadMetadataAsync(_fs, cancellationToken).ConfigureAwait(false);
                CheckIngestErrors(metadata);
                return new CheckpointState(circuit.TickCount, ParseOffsets(metadata));
            },
            cancellationToken).ConfigureAwait(false);
    }
}
