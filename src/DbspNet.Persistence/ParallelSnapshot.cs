// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text.Json;
using System.Text.Json.Serialization;
using DbspNet.Core.Circuit;
using DbspNet.Core.IO;
using DbspNet.Persistence.IO.Local;

namespace DbspNet.Persistence;

/// <summary>
/// Snapshots of a <see cref="ParallelCircuit"/>: all <c>W</c> replicas at one tick, committed
/// together. Recovery requires the same <c>W</c> — matching Feldera's fixed-worker constraint: the
/// hash partition (<c>StableHash(key) % W</c>) is part of the persisted state, so a different
/// <c>W</c> would place keys on different replicas than the snapshot holds.
/// </summary>
/// <remarks>
/// <para><b>Layout.</b> The same pointer and directory naming as <see cref="Snapshot"/>: a
/// top-level <c>current.txt</c> names one <c>snap-{tick}[.{gen}]/</c> directory, which holds a
/// <c>worker-{w}/</c> subtree per replica (that replica's op files and <c>manifest.json</c>) and a
/// <c>parallel.json</c> recording <c>W</c>, the tick and any metadata (connector offsets).</para>
/// <para><b>Commit protocol.</b> The replicas are snapshotted concurrently into a directory no
/// committed snapshot occupies. Every file of every worker is then made durable in one sync,
/// <c>parallel.json</c> is written and made durable, and only then is <c>current.txt</c> replaced
/// atomically — the single commit point for all <c>W</c> workers. A crash before it leaves the
/// previous snapshot current; a crash after it leaves the new one, complete. A reader therefore
/// never sees workers at different ticks, and restore checks that every worker's manifest agrees
/// with <c>parallel.json</c> anyway. Pruning runs after the commit and treats a directory as
/// complete only when its <c>parallel.json</c> exists.</para>
/// <para>This is why no exchange state is snapshotted: the circuit is checkpointed between steps,
/// when every exchange has drained and the workers are parked on the step barrier.</para>
/// <para><b>Stability.</b> The per-key worker assignment is reproduced on recovery only because the
/// SQL planner partitions with <see cref="DbspNet.Core.Circuit.StableHash"/> (a process-independent
/// hash), not <see cref="object.GetHashCode"/>. Same plan + same <c>W</c> ⇒ same shard for every
/// key.</para>
/// </remarks>
public static class ParallelSnapshot
{
    /// <summary>The commit marker inside a parallel snapshot directory.</summary>
    internal const string ParallelManifestFile = "parallel.json";

    /// <summary>
    /// Snapshot every replica of <paramref name="circuit"/> and commit them as one snapshot.
    /// Returns the total number of operators snapshotted across all workers.
    /// </summary>
    public static ValueTask<int> WriteAsync(
        ParallelCircuit circuit,
        ITableFileSystem fs,
        int retainCount = 1,
        CancellationToken cancellationToken = default) =>
        WriteAsync(circuit, fs, null, retainCount, cancellationToken);

    /// <summary>
    /// As <see cref="WriteAsync(ParallelCircuit, ITableFileSystem, int, CancellationToken)"/>, also
    /// recording <paramref name="metadata"/> (e.g. connector source offsets) in <c>parallel.json</c>,
    /// so it commits atomically with every worker's state. Read it back with
    /// <see cref="ReadMetadataAsync"/>.
    /// </summary>
    public static async ValueTask<int> WriteAsync(
        ParallelCircuit circuit,
        ITableFileSystem fs,
        IReadOnlyDictionary<string, string>? metadata,
        int retainCount = 1,
        CancellationToken cancellationToken = default)
    {
        try
        {
            return await WriteCoreAsync(circuit, fs, metadata, retainCount, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (circuit is not null && DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is not null)
        {
            var oom = DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e)!;
            // Out of memory: the budget error, which poisons the circuit (docs/design-memory-limits.md, D1;
            // D3 for a checkpoint: what it changed in memory is not shown atomic). An IOException stays
            // retryable.
            if (circuit.BudgetExceeded(DbspNet.Core.Circuit.MemoryBudgetPhase.Checkpoint, oom) is { } budget)
            {
                throw budget;
            }

            throw;
        }
    }

    private static async ValueTask<int> WriteCoreAsync(
        ParallelCircuit circuit,
        ITableFileSystem fs,
        IReadOnlyDictionary<string, string>? metadata,
        int retainCount = 1,
        CancellationToken cancellationToken = default)
    {
        using var gcMode = CheckpointGcMode.Enter();
        ArgumentNullException.ThrowIfNull(circuit);
        ArgumentNullException.ThrowIfNull(fs);

        // A circuit whose step failed is partly stepped: persisting it would make that durable
        // (docs/design-robustness.md, Phase 3).
        circuit.ThrowIfPoisoned();
        await CheckpointCleanup.WaitAsync(fs).ConfigureAwait(false);
        if (retainCount < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(retainCount), retainCount, "retainCount must be at least 1");
        }

        circuit.Shape.RequireWhole("write a checkpoint");
        var replicas = circuit.Replicas;
        var (tick, generation) = await Snapshot.NextSnapDirAsync(fs, circuit.TickCount, cancellationToken)
            .ConfigureAwait(false);
        var snapName = Snapshot.SnapDirName(tick, generation);
        var durable = Snapshot.DurableStore(fs);

        // Disjoint subtrees, disjoint replica state. No per-worker sync: the commit marker is
        // parallel.json, so one sync over the whole directory before it is enough, and costs one
        // device flush instead of two per worker. Each worker goes on the pool so the writes run
        // concurrently whether or not the file system's calls yield (see ReadAsync: they often don't).
        var session = await Runs.CheckpointSession.BeginAsync(fs, cancellationToken).ConfigureAwait(false);
        var tasks = new Task<(int Count, ulong ManifestChecksum)>[replicas.Count];
        for (var w = 0; w < replicas.Count; w++)
        {
            var replica = replicas[w];
            var dir = WorkerDir(snapName, circuit.Shape.GlobalId(w));
            tasks[w] = Task.Run(
                async () => await Snapshot.WriteDirAsync(
                    replica, fs, dir, metadata: null, durable: null, cancellationToken, session).ConfigureAwait(false),
                cancellationToken);
        }

        (int Count, ulong ManifestChecksum)[] counts;
        try
        {
            counts = await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The await rethrows one worker's exception; an out-of-memory in another must still be mapped,
            // and poison (docs/design-memory-limits.md, D1/D3), not hide behind a retryable IOException.
            // Inspected in the body, not a filter: an out-of-memory while inspecting must propagate too.
            MemoryBudgetJoin.RethrowOutOfMemory(tasks);
            throw;
        }

        if (durable is not null)
        {
            await Snapshot.SyncTreeAsync(fs, durable, snapName + "/", cancellationToken).ConfigureAwait(false);
            if (session is not null)
            {
                await Snapshot.SyncTreeAsync(fs, durable, Runs.RunSweep.RunsPrefix + snapName + "/", cancellationToken).ConfigureAwait(false);
            }
        }

        var manifestKey = snapName + "/" + ParallelManifestFile;
        var manifest = new ParallelSnapshotManifest(
            ParallelSnapshotManifest.CurrentSchemaVersion, circuit.Workers, tick, metadata,
            circuit.PartitionFingerprint, [.. counts.Select(c => ContentChecksum.Format(c.ManifestChecksum))]);
        var manifestChecksum = await manifest.WriteAsync(fs, manifestKey, cancellationToken).ConfigureAwait(false);
        if (durable is not null)
        {
            await durable.SyncAsync([manifestKey], cancellationToken).ConfigureAwait(false);
        }

        // Commit: one pointer for all W workers.
        await Snapshot.WriteCurrentPointerAsync(fs, durable, snapName, manifestChecksum, cancellationToken).ConfigureAwait(false);
        session?.Commit();

        await CheckpointCleanup.RunAsync(
            fs, ct => Snapshot.PruneAsync(fs, (tick, generation), retainCount, ParallelManifestFile, ct), cancellationToken)
            .ConfigureAwait(false);

        var total = 0;
        foreach (var c in counts)
        {
            total += c.Count;
        }

        return total;
    }

    /// <summary>
    /// Local-filesystem convenience overload.
    /// </summary>
    public static async ValueTask<int> WriteAsync(
        ParallelCircuit circuit,
        string snapshotDir,
        int retainCount = 1,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(snapshotDir);

        // A path, not a store the caller keeps using: the directory is final on return.
        using var inline = CheckpointCleanup.Inline();
        return await WriteAsync(circuit, new LocalTableFileSystem(snapshotDir), retainCount, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// True iff <paramref name="fs"/> holds a committed parallel snapshot: <c>current.txt</c> names
    /// a directory whose <c>parallel.json</c> exists.
    /// </summary>
    public static async ValueTask<bool> ExistsAsync(
        ITableFileSystem fs, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        var current = await Snapshot.TryReadCurrentPointerAsync(fs, cancellationToken).ConfigureAwait(false);
        return current is not null
            && await fs.ExistsAsync(current + "/" + ParallelManifestFile, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The worker count the current snapshot in <paramref name="fs"/> was written with: <c>W</c>
    /// for a parallel snapshot, 1 for a serial one (<see cref="Snapshot"/>), or <c>null</c> when
    /// there is no commit pointer. A deployment uses it to pin <c>W</c> to the checkpoint it
    /// resumes, as Feldera does. A pointer to a damaged directory reads as 1; the restore that
    /// follows then fails loudly.
    /// </summary>
    public static async ValueTask<int?> RecordedWorkersAsync(
        ITableFileSystem fs, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        if (await Snapshot.TryReadPointerAsync(fs, cancellationToken).ConfigureAwait(false) is not var (current, marker))
        {
            return null;
        }

        var key = current + "/" + ParallelManifestFile;
        if (!await fs.ExistsAsync(key, cancellationToken).ConfigureAwait(false))
        {
            return 1;
        }

        // The parallel.json the pointer committed, not a re-sealed replacement.
        var manifest = await ParallelSnapshotManifest.ReadCheckedAsync(fs, key, marker, cancellationToken).ConfigureAwait(false);
        return manifest.Workers;
    }

    /// <summary>
    /// Restore every replica of <paramref name="circuit"/> from the current snapshot. The circuit
    /// must be built from the same plan and have the same <c>W</c> as the snapshot. Returns the
    /// total number of operators restored.
    /// </summary>
    /// <exception cref="FileNotFoundException">No snapshot present, or its files are missing.</exception>
    /// <exception cref="InvalidDataException">
    /// Worker-count mismatch, a serial snapshot, workers at different ticks, or any replica's
    /// plan/schema fingerprint mismatch.
    /// </exception>
    public static async ValueTask<int> ReadAsync(
        ParallelCircuit circuit,
        ITableFileSystem fs,
        CancellationToken cancellationToken = default)
    {
        try
        {
            return await ReadCoreAsync(circuit, fs, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (circuit is not null && DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is not null)
        {
            var oom = DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e)!;
            // Out of memory: the budget error, which poisons the circuit (docs/design-memory-limits.md, D1;
            // D3 for a checkpoint: what it changed in memory is not shown atomic). An IOException stays
            // retryable.
            if (circuit.BudgetExceeded(DbspNet.Core.Circuit.MemoryBudgetPhase.Restore, oom) is { } budget)
            {
                throw budget;
            }

            throw;
        }
    }

    private static async ValueTask<int> ReadCoreAsync(
        ParallelCircuit circuit,
        ITableFileSystem fs,
        CancellationToken cancellationToken = default)
    {
        using var gcMode = CheckpointGcMode.Enter();
        ArgumentNullException.ThrowIfNull(circuit);
        ArgumentNullException.ThrowIfNull(fs);

        // Before anything is read: whatever the store holds, a partial circuit cannot restore it.
        circuit.Shape.RequireWhole("restore a checkpoint");
        await CheckpointCleanup.WaitAsync(fs).ConfigureAwait(false);

        // As Snapshot.ReadAsync: the store's files are read as they are now, not through a handle kept on a
        // file replaced since.
        LocalReadHandles.InvalidateStore(fs);

        var pointer = await Snapshot.TryReadPointerAsync(fs, cancellationToken).ConfigureAwait(false);
        if (pointer is not var (current, markerChecksum))
        {
            if (await fs.ExistsAsync(ParallelManifestFile, cancellationToken).ConfigureAwait(false))
            {
                throw new InvalidDataException(
                    "this is a parallel snapshot in the old layout (a top-level parallel.json with " +
                    "per-worker pointers), which was not crash-safe and is no longer read; take a new snapshot");
            }

            throw new FileNotFoundException("no snapshot: current.txt missing or empty", "current.txt");
        }

        var manifestKey = current + "/" + ParallelManifestFile;
        if (!await fs.ExistsAsync(manifestKey, cancellationToken).ConfigureAwait(false))
        {
            if (await fs.ExistsAsync(current + "/" + Snapshot.ManifestFile, cancellationToken).ConfigureAwait(false))
            {
                throw new InvalidDataException(
                    $"snapshot '{current}' was written by a serial program (1 worker), but this circuit " +
                    $"has {circuit.Workers}. The worker count is fixed across a run and its recovery.");
            }

            throw new FileNotFoundException(
                $"snapshot '{current}' is missing its parallel manifest at '{manifestKey}' " +
                "(possibly pruned or corrupted)",
                manifestKey);
        }

        var manifest = await ParallelSnapshotManifest.ReadCheckedAsync(fs, manifestKey, markerChecksum, cancellationToken)
            .ConfigureAwait(false);
        manifest.EnsureSchemaVersion(current);
        manifest.EnsurePartitionHash(current, circuit.PartitionFingerprint);
        if (manifest.Workers != circuit.Workers)
        {
            throw new InvalidDataException(
                $"parallel snapshot was written with {manifest.Workers} workers but this circuit " +
                $"has {circuit.Workers}. The worker count is fixed across a run and its recovery " +
                "(the hash partition depends on W); rebuild the circuit with the recorded worker count.");
        }

        var replicas = circuit.Replicas;

        // Validate every worker before restoring any, so a mismatch leaves the circuit untouched.
        var workerManifests = new SnapshotManifest[replicas.Count];
        for (var w = 0; w < replicas.Count; w++)
        {
            var m = await Snapshot.ReadManifestAsync(replicas[w], fs, WorkerDir(current, circuit.Shape.GlobalId(w)), cancellationToken, manifest.WorkerChecksum(current, circuit.Shape.GlobalId(w)))
                .ConfigureAwait(false);
            if (m.Tick != manifest.Tick)
            {
                throw new InvalidDataException(
                    $"parallel snapshot '{current}' is at tick {manifest.Tick} but worker {w}'s state is " +
                    $"at tick {m.Tick}; the workers would not be consistent");
            }

            workerManifests[w] = m;
        }

        EngineStamp.LogIfAccepted(workerManifests[0].Stamp, current);

        // The replicas are already W-way concurrent, so each one restores its own operators with a
        // SHARE of Snapshot.DefaultRestoreParallelism rather than all of it: the product is what
        // decides how many operator files decode at once, and that is what bounds peak memory
        // (docs/design-incremental-persistence.md §11.4). Each replica also holds only 1/W of the
        // state, so there is less per-replica work to spread.
        // Each worker goes on the pool, as in WriteAsync. The local file system completes
        // synchronously, so when a worker's share is 1 (LoadDirAsync's sequential walk), calling it
        // directly in this loop restored the workers one after another: 19.0 s at W=12 on
        // ivm-bench SF=3, against 8.7 s serial (docs/design-durable-state.md §1b).
        var perReplica = Math.Max(1, Snapshot.DefaultRestoreParallelism / replicas.Count);
        var tasks = new Task<int>[replicas.Count];
        for (var w = 0; w < replicas.Count; w++)
        {
            var replica = replicas[w];
            var dir = WorkerDir(current, circuit.Shape.GlobalId(w));
            var workerManifest = workerManifests[w];
            tasks[w] = Task.Run(
                async () => await Snapshot.LoadDirAsync(
                    replica, fs, dir, workerManifest, perReplica, cancellationToken).ConfigureAwait(false),
                cancellationToken);
        }

        int[] counts;
        try
        {
            counts = await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The await rethrows one worker's exception; an out-of-memory in another must still be mapped,
            // and poison (docs/design-memory-limits.md, D1/D3), not hide behind a retryable IOException.
            // Inspected in the body, not a filter: an out-of-memory while inspecting must propagate too.
            MemoryBudgetJoin.RethrowOutOfMemory(tasks);
            throw;
        }

        var total = 0;
        foreach (var c in counts)
        {
            total += c;
        }

        CheckpointGcMode.AfterLazyRestore();
        return total;
    }

    /// <summary>
    /// Local-filesystem convenience overload.
    /// </summary>
    public static ValueTask<int> ReadAsync(
        ParallelCircuit circuit,
        string snapshotDir,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(snapshotDir);
        return ReadAsync(circuit, new LocalTableFileSystem(snapshotDir), cancellationToken);
    }

    /// <summary>
    /// The metadata recorded with the current parallel snapshot, or <c>null</c> if there is none.
    /// Reads only <c>parallel.json</c>, which commits together with the state
    /// <see cref="ReadAsync(ParallelCircuit, ITableFileSystem, CancellationToken)"/> restores.
    /// </summary>
    public static async ValueTask<IReadOnlyDictionary<string, string>?> ReadMetadataAsync(
        ITableFileSystem fs, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        if (await Snapshot.TryReadPointerAsync(fs, cancellationToken).ConfigureAwait(false) is not var (current, marker))
        {
            return null;
        }

        var key = current + "/" + ParallelManifestFile;
        if (!await fs.ExistsAsync(key, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        // The parallel.json the pointer committed, not a re-sealed replacement.
        var manifest = await ParallelSnapshotManifest.ReadCheckedAsync(fs, key, marker, cancellationToken).ConfigureAwait(false);
        return manifest.Metadata ?? new Dictionary<string, string>();
    }

    private static string WorkerDir(string snapName, int worker) => $"{snapName}/worker-{worker}";
}

/// <summary>
/// The commit marker of a parallel snapshot. Records the replica count <c>W</c> (enforced equal on
/// recovery), the end-of-tick at which the snapshot was taken (every worker's manifest must agree),
/// and optional metadata such as connector offsets. Per-replica plan/schema fingerprints live in
/// each worker subtree's own <see cref="SnapshotManifest"/>.
/// </summary>
public sealed record ParallelSnapshotManifest(
    [property: JsonPropertyName("schema_version")] int SchemaVersion,
    [property: JsonPropertyName("workers")] int Workers,
    [property: JsonPropertyName("tick")] long Tick,
    [property: JsonPropertyName("metadata")] IReadOnlyDictionary<string, string>? Metadata = null,
    [property: JsonPropertyName("partition_hash")] int? PartitionHash = null,
    [property: JsonPropertyName("worker_manifests")] IReadOnlyList<string>? WorkerManifests = null)
{
    /// <summary>The checksum worker <paramref name="w"/>'s manifest must have (format 4: every
    /// worker's is recorded, so a worker manifest from another write is caught).</summary>
    internal ulong WorkerChecksum(string snapshot, int w) =>
        WorkerManifests is { } list && w < list.Count && ContentChecksum.TryParse(list[w], out var c)
            ? c
            : throw new InvalidDataException($"parallel snapshot '{snapshot}' records no manifest checksum for worker {w}");

    /// <summary>Throws unless the manifest is this build's schema version. Version 2 predates the
    /// partition-hash fingerprint, so its placement can't be checked.</summary>
    internal void EnsureSchemaVersion(string snapshot)
    {
        if (SchemaVersion != CurrentSchemaVersion)
        {
            throw new InvalidDataException(
                $"parallel snapshot '{snapshot}' has schema version {SchemaVersion}, not supported " +
                $"(this build expects {CurrentSchemaVersion})" +
                SchemaVersion switch
                {
                    2 => "; version 2 predates the partition-hash fingerprint (every NaN now hashes alike, " +
                         "docs/input-contract.md row K), so start the program from empty state",
                    3 => "; version 3 predates content checksums (docs/design-robustness.md, Phase 2), so start the " +
                         "program from empty state",
                    _ => FormatAge.Advice(SchemaVersion, CurrentSchemaVersion),
                });
        }
    }

    /// <summary>
    /// Throws unless the snapshot was partitioned by the restoring circuit's partition function
    /// (<see cref="ParallelCircuit.PartitionFingerprint"/>; for SQL,
    /// <see cref="DbspNet.Sql.Compiler.StablePartitionHash.Fingerprint"/>). Each worker's state
    /// holds the keys that function routed to it; under another, a later change to a key could
    /// go to a worker that doesn't hold it.
    /// </summary>
    internal void EnsurePartitionHash(string snapshot, int? expected)
    {
        if (PartitionHash != expected)
        {
            throw new InvalidDataException(
                $"parallel snapshot '{snapshot}' was partitioned by a different hash than this circuit's " +
                $"(recorded {PartitionHash?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "none"}, expected {expected?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "none"}; " +
                "for SQL, every NaN now hashes alike, docs/input-contract.md row K), so its keys may be on " +
                "the wrong workers; it cannot be restored. Start the program from empty state.");
        }
    }

    /// <summary>4: content checksums — sealed, and each worker manifest's checksum recorded
    /// (<see cref="WorkerManifests"/>). 3: records <see cref="PartitionHash"/>, so a build that predates the fingerprint
    /// (and would place NaN keys by the old hash) refuses the snapshot instead of ignoring the field.
    /// 2: one directory per snapshot under a single pointer (1 had a pointer per worker).</summary>
    public const int CurrentSchemaVersion = 4;

    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

    public static async ValueTask<ParallelSnapshotManifest> ReadAsync(
        ITableFileSystem fs, string key, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        ArgumentNullException.ThrowIfNull(key);
        return await ReadCheckedAsync(fs, key, null, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Read <c>parallel.json</c>, checking its seal and, when given, that its checksum is
    /// <paramref name="expected"/> (what the pointer recorded). One written before checksums is
    /// read unchecked only far enough to refuse it by version.</summary>
    internal static async ValueTask<ParallelSnapshotManifest> ReadCheckedAsync(
        ITableFileSystem fs, string key, ulong? expected, CancellationToken cancellationToken)
    {
        var bytes = await fs.ReadAllBytesAsync(key, cancellationToken).ConfigureAwait(false);
        ReadOnlyMemory<byte> json;
        ulong checksum;
        try
        {
            json = SealedFile.Open(key, bytes, out checksum);
        }
        catch (CorruptStateException) when (SnapshotManifest.UncheckedVersion(bytes) is { } version && version < CurrentSchemaVersion)
        {
            var old = new ParallelSnapshotManifest(version, 0, 0);
            old.EnsureSchemaVersion(key);
            throw;
        }

        json = Migration.MigrationRead.Upgrade(Migration.ManifestFormat.Parallel, CurrentSchemaVersion, json);
        var manifest = JsonSerializer.Deserialize<ParallelSnapshotManifest>(json.Span, JsonOptions)
            ?? throw new InvalidDataException($"parallel snapshot manifest at '{key}' is empty");

        // Another version is left to EnsureSchemaVersion, whose message says why it is refused.
        if (expected is { } e && e != checksum && manifest.SchemaVersion == CurrentSchemaVersion)
        {
            throw CorruptStateException.Mismatch(key, 0, bytes.Length, e, checksum, "manifest named by its pointer");
        }

        return manifest;
    }

    /// <summary>Write <c>parallel.json</c>, sealed; returns its checksum (which the pointer records).</summary>
    public async ValueTask<ulong> WriteAsync(ITableFileSystem fs, string key, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        ArgumentNullException.ThrowIfNull(key);
        var bytes = SealedFile.Seal(JsonSerializer.SerializeToUtf8Bytes(this, JsonOptions), out var checksum);
        await fs.WriteAllBytesAsync(key, bytes, cancellationToken).ConfigureAwait(false);
        return checksum;
    }
}
