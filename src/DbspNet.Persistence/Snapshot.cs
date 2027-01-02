// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Circuit;
using DbspNet.Core.Configuration;
using DbspNet.Core.IO;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Persistence.IO.Local;

namespace DbspNet.Persistence;

/// <summary>
/// Approach (B) end-of-tick state snapshots. Walks a
/// <see cref="RootCircuit"/>'s operators, calls
/// <see cref="ISnapshotable.SaveAsync"/> on those that opt in, and writes
/// a manifest. <see cref="ReadAsync(RootCircuit, ITableFileSystem, CancellationToken)"/>
/// validates the manifest's plan and schema fingerprints, then walks the
/// rebuilt circuit and calls <see cref="ISnapshotable.LoadAsync"/> on the
/// matching positions.
/// </summary>
/// <remarks>
/// <para><b>Layout.</b> Each snapshot lives under
/// <c>snap-{tick}/</c> with its own <c>manifest.json</c> and
/// <c>op-{i}/</c> subkeys. A top-level <c>current.txt</c> names the
/// latest snapshot (e.g. <c>"snap-42"</c>) and is the source of truth
/// for which one <see cref="ReadAsync(RootCircuit, ITableFileSystem, CancellationToken)"/>
/// loads. Older snapshots are retained up to <c>retainCount</c> from
/// <see cref="WriteAsync(RootCircuit, ITableFileSystem, int, CancellationToken)"/>;
/// pruning happens after the new snapshot commits.</para>
/// <para><b>Commit protocol.</b> Every write goes to a directory no
/// committed snapshot occupies: <c>snap-{tick}</c>, or
/// <c>snap-{tick}.{gen}</c> when a directory for that tick already exists
/// (a second snapshot at the same tick, or the orphan of a crashed one), so
/// a crash mid-write can never damage the snapshot <c>current.txt</c> names.
/// The per-op files are made durable, then the manifest is written and made
/// durable, and only then is <c>current.txt</c> replaced — atomically, as a
/// single write — which is the commit. Manifest presence therefore implies
/// complete, durable op files. Before the pointer moves the new snapshot is
/// invisible to readers. Durability uses <see cref="IDurableTableFileSystem"/>
/// when the store offers it (see <see cref="Durable"/>); a store without it is
/// taken to make each write durable on return.</para>
/// <para><b>Pruning</b> runs after the commit, keeps the current snapshot plus
/// the newest <c>retainCount - 1</c> complete ones before it, and deletes
/// everything else — including orphans of crashed writes, which would
/// otherwise count against retention and could crowd out the current one.</para>
/// <para>Plan + schema fingerprints in the manifest catch operator-
/// type drift and schema drift; if a snapshot is loaded into a
/// circuit that doesn't match, an
/// <see cref="InvalidDataException"/> surfaces before any state is
/// restored.</para>
/// </remarks>
public static class Snapshot
{
    private const string CurrentKey = "current.txt";

    /// <summary>
    /// Snapshot the circuit to <paramref name="fs"/>. Each call produces a
    /// new snapshot under <c>snap-{tick}/</c> and updates <c>current.txt</c>
    /// to point at it. Up to <paramref name="retainCount"/> most-recent
    /// snapshots are kept; older ones are pruned. Returns the number of
    /// operators that participated.
    /// </summary>
    public static ValueTask<int> WriteAsync(
        RootCircuit circuit,
        ITableFileSystem fs,
        int retainCount = 1,
        CancellationToken cancellationToken = default) =>
        WriteAsync(circuit, fs, null, retainCount, cancellationToken);

    /// <summary>
    /// As <see cref="WriteAsync(RootCircuit, ITableFileSystem, int, CancellationToken)"/>,
    /// but also records <paramref name="metadata"/> (e.g. connector source offsets) in
    /// the snapshot's manifest, so it commits <b>atomically</b> with the operator state
    /// — the manifest is written before the <c>current.txt</c> pointer that makes the
    /// snapshot visible. Read it back with <see cref="ReadMetadataAsync(ITableFileSystem, CancellationToken)"/>.
    /// </summary>
    public static async ValueTask<int> WriteAsync(
        RootCircuit circuit,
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
        RootCircuit circuit,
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

        var (tick, generation) = await NextSnapDirAsync(fs, circuit.TickCount, cancellationToken).ConfigureAwait(false);
        var snapName = SnapDirName(tick, generation);
        var durable = DurableStore(fs);

        var session = await Runs.CheckpointSession.BeginAsync(fs, cancellationToken).ConfigureAwait(false);
        var (count, manifestChecksum) = await WriteDirAsync(circuit, fs, snapName, metadata, durable, cancellationToken, session).ConfigureAwait(false);

        // Commit. After this, the new snapshot is the latest; before, the
        // pointer still names the prior snapshot (or doesn't exist).
        await WriteCurrentPointerAsync(fs, durable, snapName, manifestChecksum, cancellationToken).ConfigureAwait(false);
        session?.Commit();

        await CheckpointCleanup.RunAsync(
            fs, ct => PruneAsync(fs, (tick, generation), retainCount, ManifestFile, ct), cancellationToken).ConfigureAwait(false);

        return count;
    }

    /// <summary>The name of the per-circuit manifest inside a snapshot directory.</summary>
    internal const string ManifestFile = "manifest.json";

    /// <summary>The store's durability capability, or null when <see cref="Durable"/> is off or the
    /// store makes every write durable on return.</summary>
    internal static IDurableTableFileSystem? DurableStore(ITableFileSystem fs) =>
        Durable ? fs as IDurableTableFileSystem : null;

    /// <summary>
    /// A snapshot directory nothing names yet for <paramref name="tick"/>: <c>snap-{tick}</c>, or the
    /// next generation after any directory (committed or orphaned) already at that tick. A directory of run
    /// files counts, too: it may be all that is left of a snapshot, kept for a later one or for a circuit that
    /// still reads it. Nor is it a name this process has used in the store before (<see cref="SnapshotNames"/>).
    /// </summary>
    internal static async ValueTask<(long Tick, int Gen)> NextSnapDirAsync(
        ITableFileSystem fs, long tick, CancellationToken cancellationToken)
    {
        var generation = 0;
        foreach (var under in new[] { string.Empty, Runs.RunSweep.RunsPrefix })
        {
            foreach (var (t, g) in await ListSnapshotDirsAsync(fs, cancellationToken, under).ConfigureAwait(false))
            {
                if (t == tick)
                {
                    generation = Math.Max(generation, g + 1);
                }
            }
        }

        return (tick, SnapshotNames.Take(fs, tick, generation));
    }

    /// <summary>
    /// Write one circuit's operator files and its manifest under <paramref name="dir"/>. With
    /// <paramref name="durable"/>, the op files are durable before the manifest is written and the
    /// manifest is durable on return, so manifest presence implies complete op files. Without it,
    /// nothing is synced (a caller that commits several circuits at once syncs them together).
    /// Returns the number of operators written and the manifest's checksum (docs/design-robustness.md,
    /// Phase 2: the manifest lists every file of the directory with its checksum, and its parent — the
    /// pointer, or <c>parallel.json</c> — records the manifest's).
    /// </summary>
    internal static async ValueTask<(int Count, ulong ManifestChecksum)> WriteDirAsync(
        RootCircuit circuit,
        ITableFileSystem fs,
        string dir,
        IReadOnlyDictionary<string, string>? metadata,
        IDurableTableFileSystem? durable,
        CancellationToken cancellationToken,
        Runs.CheckpointSession? session = null)
    {
        // Per-op files go under a directory nothing else names (see the class remarks). If a Save
        // throws partway through, the partial files are orphans, invisible to readers because
        // current.txt hasn't moved, and the next successful write's prune removes them.
        var snapshotted = new List<int>();
        var files = SnapshotFiles.ForWrite(dir);
        for (var i = 0; i < circuit.Operators.Count; i++)
        {
            if (circuit.Operators[i] is not ISnapshotable s)
            {
                continue;
            }

            var ctx = new TableFileSystemSnapshotContext(fs, dir + "/op-" + i, session, files);
            var t0 = ProfileSave ? System.Diagnostics.Stopwatch.GetTimestamp() : 0;
            var a0 = ProfileSave ? GC.GetTotalAllocatedBytes(precise: false) : 0;
            try
            {
                await s.SaveAsync(ctx, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is not null)
            {
                // Which operator's save ran out of memory, for the budget report (docs/design-memory-limits.md, D4).
                circuit.FaultSite.Capture(i, circuit.TickCount, e);
                throw;
            }

            if (ProfileSave)
            {
                SaveProfile.Enqueue((dir, i, circuit.Operators[i].GetType().Name,
                    System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalMilliseconds, GC.GetTotalAllocatedBytes(precise: false) - a0));
            }

            snapshotted.Add(i);
        }

        if (session is not null)
        {
            // Incremental runs (docs/design-durable-state.md §1f, increment 3): one run index per
            // directory records every trace file's chain; the runs themselves are durable before
            // the manifest like any op file.
            await session.WriteIndexAsync(fs, dir, files, cancellationToken).ConfigureAwait(false);
            if (durable is not null)
            {
                await SyncTreeAsync(fs, durable, Runs.RunSweep.RunsPrefix + dir + "/", cancellationToken).ConfigureAwait(false);
            }
        }

        if (durable is not null)
        {
            await SyncTreeAsync(fs, durable, dir + "/", cancellationToken).ConfigureAwait(false);
        }

        var manifest = new SnapshotManifest(
            SnapshotManifest.CurrentSchemaVersion,
            EngineStamp.Current,
            circuit.PlanFingerprint,
            SnapshotManifest.ComputeCircuitFingerprint(circuit),
            SnapshotManifest.ComputeSchemaFingerprint(circuit),
            circuit.TickCount,
            circuit.Operators.Count,
            snapshotted,
            circuit.LogicalTime,
            metadata,
            files.Written,
            circuit.AcceptedStamps is { Count: > 0 } accepted ? accepted : null);
        var manifestKey = dir + "/" + ManifestFile;
        var checksum = await manifest.WriteAsync(fs, manifestKey, cancellationToken).ConfigureAwait(false);
        if (durable is not null)
        {
            await durable.SyncAsync([manifestKey], cancellationToken).ConfigureAwait(false);
        }

        return (snapshotted.Count, checksum);
    }

    /// <summary>Make every file under <paramref name="prefix"/> durable, in one sync.</summary>
    internal static async ValueTask SyncTreeAsync(
        ITableFileSystem fs, IDurableTableFileSystem durable, string prefix, CancellationToken cancellationToken)
    {
        var written = new List<string>();
        await foreach (var entry in fs.ListAsync(prefix, cancellationToken).ConfigureAwait(false))
        {
            written.Add(entry.Path);
        }

        await durable.SyncAsync(written, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether <see cref="WriteAsync(RootCircuit, ITableFileSystem, int, CancellationToken)"/> makes a
    /// snapshot durable (fsync) before committing it, on a store that implements
    /// <see cref="IDurableTableFileSystem"/>. Default true; <c>DBSPNET_SNAPSHOT_FSYNC=off</c> turns it
    /// off. Off, the commit is still atomic against a process crash but not against
    /// power loss.
    /// </summary>
    public static bool Durable { get; set; } =
        Core.Configuration.DbspNetSettings.Current.SnapshotFsync;

    /// <summary>
    /// True iff <paramref name="fs"/> holds a commit pointer (<c>current.txt</c>), whether or not the
    /// snapshot it names is readable. A checkpoint store uses this to tell "never checkpointed"
    /// (start fresh) from "checkpointed but damaged" (fail loudly, never start fresh silently).
    /// </summary>
    public static async ValueTask<bool> PointerExistsAsync(
        ITableFileSystem fs, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);

        // Present at all, whatever it holds: a damaged or old pointer is a checkpoint that fails to
        // restore loudly, never a fresh start.
        return await fs.ExistsAsync(CurrentKey, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Convenience overload for the local filesystem case: opens a
    /// <see cref="LocalTableFileSystem"/> rooted at
    /// <paramref name="snapshotDir"/> and forwards to
    /// <see cref="WriteAsync(RootCircuit, ITableFileSystem, int, CancellationToken)"/>.
    /// </summary>
    public static async ValueTask<int> WriteAsync(
        RootCircuit circuit,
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
    /// True iff <paramref name="fs"/> holds at least one readable snapshot
    /// — i.e. <c>current.txt</c> exists and names a snap-T directory whose
    /// <c>manifest.json</c> exists.
    /// </summary>
    public static async ValueTask<bool> ExistsAsync(
        ITableFileSystem fs, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        var current = await TryReadCurrentPointerAsync(fs, cancellationToken).ConfigureAwait(false);
        if (current is null)
        {
            return false;
        }

        return await fs.ExistsAsync(current + "/manifest.json", cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Convenience overload for the local filesystem case.
    /// </summary>
    public static ValueTask<bool> ExistsAsync(
        string snapshotDir, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(snapshotDir);
        if (!Directory.Exists(snapshotDir))
        {
            return ValueTask.FromResult(false);
        }

        return ExistsAsync(new LocalTableFileSystem(snapshotDir), cancellationToken);
    }

    /// <summary>
    /// Tick numbers of all retained snapshots in <paramref name="fs"/>,
    /// in ascending order.
    /// </summary>
    public static async ValueTask<IReadOnlyList<long>> ListSnapshotsAsync(
        ITableFileSystem fs, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        await CheckpointCleanup.WaitAsync(fs).ConfigureAwait(false);
        var ticks = new SortedSet<long>();
        foreach (var (tick, _) in await ListSnapshotDirsAsync(fs, cancellationToken).ConfigureAwait(false))
        {
            ticks.Add(tick);
        }

        return ticks.ToList();
    }

    // Every snap-T / snap-T.G directory present, ordered by (tick, generation) — commit order: of the store, or under the
    // directory of it that `under` names.
    internal static async ValueTask<List<(long Tick, int Gen)>> ListSnapshotDirsAsync(
        ITableFileSystem fs, CancellationToken cancellationToken, string under = "")
    {
        var dirs = new HashSet<(long, int)>();
        await foreach (var entry in fs.ListAsync(under + "snap-", cancellationToken).ConfigureAwait(false))
        {
            // Extract the snap directory name (the part before the next '/'). A path like
            // "snap-5/op-3/x" yields "snap-5".
            var path = entry.Path[under.Length..];
            var slash = path.IndexOf('/');
            var name = slash < 0 ? path : path[..slash];
            if (TryParseSnapDir(name, out var tick, out var gen))
            {
                dirs.Add((tick, gen));
            }
        }

        var sorted = dirs.ToList();
        sorted.Sort();
        return sorted;
    }

    /// <summary>
    /// Convenience overload for the local filesystem case.
    /// </summary>
    public static ValueTask<IReadOnlyList<long>> ListSnapshotsAsync(
        string snapshotDir, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(snapshotDir);
        if (!Directory.Exists(snapshotDir))
        {
            return ValueTask.FromResult<IReadOnlyList<long>>(Array.Empty<long>());
        }

        return ListSnapshotsAsync(new LocalTableFileSystem(snapshotDir), cancellationToken);
    }

    /// <summary>
    /// Restore <paramref name="circuit"/>'s operator state from the
    /// snapshot named by <c>current.txt</c>. The circuit must already
    /// be built from the same plan that produced the snapshot. Returns
    /// the number of operators restored.
    /// </summary>
    /// <exception cref="InvalidDataException">
    /// Plan-fingerprint, schema-fingerprint, or schema-version mismatch.
    /// </exception>
    /// <exception cref="FileNotFoundException">
    /// No snapshot present (missing or unreadable <c>current.txt</c>).
    /// </exception>
    /// <summary>
    /// Opt-in diagnostic: when set before <see cref="ReadAsync(RootCircuit, ITableFileSystem, CancellationToken)"/>,
    /// each operator's <see cref="ISnapshotable.LoadAsync"/> is timed individually and the result
    /// left in <see cref="LastLoadProfile"/>.
    /// </summary>
    /// <remarks>
    /// Restore is not uniform across operator kinds: an operator whose state <em>is</em> a trace
    /// (<c>DistinctOp</c>, <c>IncrementalJoinOp</c>) restores in deserialize time, while one that
    /// keeps a differently-shaped runtime structure (a partition-keyed <c>SortedDictionary</c> plus a
    /// materialised window — <c>PartitionedTopKOp</c>, <c>PartitionedWindowAggregateOp</c>) has to
    /// rebuild it, re-partitioning and re-sorting every row. This flag apportions those. Off by
    /// default and free when off.
    /// </remarks>
    public static bool ProfileLoad { get; set; }

    /// <summary>Diagnostic: while set, every operator save in a write appends (directory, operator
    /// index, operator type, ms, bytes allocated process-wide meanwhile: exact for one worker) to <see cref="SaveProfile"/>. Safe across a parallel snapshot's
    /// concurrent workers; the reader drains the queue. Off by default and free when off.</summary>
    internal static bool ProfileSave { get; set; }

    internal static readonly System.Collections.Concurrent.ConcurrentQueue<(string Dir, int Index, string Op, double Ms, long Alloc)>
        SaveProfile = new();

    /// <summary>With <see cref="ProfileSave"/> set, each concurrent restore enqueues (directory,
    /// operator index, operator type, ms) here too.</summary>
    internal static System.Collections.Concurrent.ConcurrentQueue<(string Dir, int Index, string Op, double Ms)>
        RestoreProfile { get; } = new();

    /// <summary>With <see cref="ProfileSave"/> set, each sequentially restored operator's allocation
    /// (on its thread; an async load that hops threads is undercounted).</summary>
    internal static System.Collections.Concurrent.ConcurrentQueue<(string Op, long Bytes)> RestoreAlloc { get; } = new();

    /// <summary>
    /// Degree of concurrency <see cref="ReadAsync(RootCircuit, ITableFileSystem, CancellationToken)"/>
    /// uses when no explicit degree is passed. Restore is a per-operator walk with no data
    /// dependency between operators — snapshotted operators own disjoint state — so it parallelises
    /// directly, and doing so is the largest resume-latency lever available without changing the
    /// storage format (docs/design-incremental-persistence.md §11.4).
    /// </summary>
    /// <remarks>
    /// <para>Default is half the machine's processors, capped at 8. The cap is measured, not
    /// arbitrary: on a 14-core M4 Pro, degree 8 restored a 4 GiB snapshot in 9.6–15.4 s against
    /// 21.9 s sequential, while degree <b>14 was worse</b> (17.1 s) — a restore allocates ~10× the
    /// state it rebuilds, so past a point what is being scheduled is garbage collection, and
    /// performance cores and efficiency cores are not interchangeable. Peak memory also rises with
    /// the degree, since that many operator files decode at once.</para>
    /// <para><c>DBSPNET_RESTORE_PARALLEL</c> overrides the default. Setting this
    /// property to 1 restores the sequential walk.</para>
    /// </remarks>
    public static int DefaultRestoreParallelism { get; set; } =
        Core.Configuration.DbspNetSettings.Current.RestoreParallel ?? Math.Clamp(Environment.ProcessorCount / 2, 1, 8);

    private static IReadOnlyList<(int Index, string Operator, double Ms)> _lastLoadProfile =
        System.Array.Empty<(int, string, double)>();

    /// <summary>Per-operator <c>LoadAsync</c> durations from the most recent
    /// <see cref="ReadAsync(RootCircuit, ITableFileSystem, CancellationToken)"/> that ran with
    /// <see cref="ProfileLoad"/> set. Empty otherwise.</summary>
    public static IReadOnlyList<(int Index, string Operator, double Ms)> LastLoadProfile => _lastLoadProfile;

    public static ValueTask<int> ReadAsync(
        RootCircuit circuit,
        ITableFileSystem fs,
        CancellationToken cancellationToken = default) =>
        ReadAsync(circuit, fs, DefaultRestoreParallelism, cancellationToken);

    /// <summary>
    /// As <see cref="ReadAsync(RootCircuit, ITableFileSystem, CancellationToken)"/>, restoring up to
    /// <paramref name="parallelism"/> operators concurrently. Operators that participate in a
    /// snapshot own disjoint state — the compiler refuses to share an arrangement across joins when
    /// snapshot codecs are present — so the walk carries no data dependency and the restored state
    /// does not depend on the degree.
    /// </summary>
    /// <param name="parallelism">
    /// Operators to load at once; 1 is the sequential walk. See
    /// <see cref="DefaultRestoreParallelism"/> for why the default is capped well below the
    /// processor count. Ignored (forced to 1) while <see cref="ProfileLoad"/> is set, because
    /// per-operator timings taken from overlapping loads would not mean anything.
    /// </param>
    public static async ValueTask<int> ReadAsync(
        RootCircuit circuit,
        ITableFileSystem fs,
        int parallelism,
        CancellationToken cancellationToken = default)
    {
        try
        {
            return await ReadCoreAsync(circuit, fs, parallelism, cancellationToken).ConfigureAwait(false);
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
        RootCircuit circuit,
        ITableFileSystem fs,
        int parallelism,
        CancellationToken cancellationToken = default)
    {
        using var gcMode = CheckpointGcMode.Enter();
        ArgumentNullException.ThrowIfNull(circuit);
        ArgumentNullException.ThrowIfNull(fs);
        await CheckpointCleanup.WaitAsync(fs).ConfigureAwait(false);

        // The store's files may have been replaced since a kept handle was opened on them (a restore from a
        // backup): read them as they are now.
        LocalReadHandles.InvalidateStore(fs);
        if (parallelism < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(parallelism), parallelism, "parallelism must be at least 1");
        }

        var pointer = await TryReadPointerAsync(fs, cancellationToken).ConfigureAwait(false);
        if (pointer is not var (current, markerChecksum))
        {
            throw new FileNotFoundException(
                "no snapshot: current.txt missing or empty", CurrentKey);
        }

        if (!await fs.ExistsAsync(current + "/" + ManifestFile, cancellationToken).ConfigureAwait(false)
            && await fs.ExistsAsync(current + "/" + ParallelSnapshot.ParallelManifestFile, cancellationToken)
                .ConfigureAwait(false))
        {
            var p = await ParallelSnapshotManifest
                .ReadAsync(fs, current + "/" + ParallelSnapshot.ParallelManifestFile, cancellationToken)
                .ConfigureAwait(false);
            throw new InvalidDataException(
                $"snapshot '{current}' was written by a parallel program with {p.Workers} workers; " +
                "restore it with ParallelSnapshot into a circuit with that worker count.");
        }

        var manifest = await ReadManifestAsync(circuit, fs, current, cancellationToken, markerChecksum).ConfigureAwait(false);
        EngineStamp.LogIfAccepted(manifest.Stamp, current);
        var loaded = await LoadDirAsync(circuit, fs, current, manifest, parallelism, cancellationToken).ConfigureAwait(false);
        CheckpointGcMode.AfterLazyRestore();
        return loaded;
    }

    private const string RestoreAdvice = "Run the program it was written with, or start the program from empty state.";

    /// <summary>
    /// Read the manifest under <paramref name="dir"/> and check it against <paramref name="circuit"/>
    /// (schema version, release stamp, plan, operator and schema fingerprints, operator count), restoring
    /// nothing. The caller logs a stamp the override accepted (<see cref="EngineStamp.LogIfAccepted"/>), once
    /// its own checks have passed too.
    /// </summary>
    internal static async ValueTask<SnapshotManifest> ReadManifestAsync(
        RootCircuit circuit, ITableFileSystem fs, string dir, CancellationToken cancellationToken, ulong? expectedChecksum = null)
    {
        var manifestKey = dir + "/" + ManifestFile;
        if (!await fs.ExistsAsync(manifestKey, cancellationToken).ConfigureAwait(false))
        {
            throw new FileNotFoundException(
                $"snapshot '{dir}' is missing its manifest at '{manifestKey}' " +
                "(possibly pruned or corrupted)",
                manifestKey);
        }

        var (manifest, _) = await SnapshotManifest.ReadCheckedAsync(fs, manifestKey, expectedChecksum, cancellationToken).ConfigureAwait(false);
        manifest.EnsureSchemaVersion();

        // `migrate` has checked the program against the release that wrote this (StateMigration), and every
        // manifest must be that release's, for that program.
        var migration = Migration.MigrationRead.Current;
        if (migration is not null)
        {
            migration.EnsureStamp(manifest, dir);
        }
        else
        {
            EngineStamp.EnsureAccepted(manifest.Stamp, dir);
        }

        if (manifest.PlanFingerprint != (migration is null ? circuit.PlanFingerprint : migration.AcceptedPlan))
        {
            throw new InvalidDataException(
                $"snapshot plan fingerprint mismatch: snapshot '{dir}' holds the state of another query, or of this " +
                "one planned differently. Either the program's tables, views, predicates, projections, constants or column " +
                "names differ from those it was written with, or a setting or compile option that shapes the plan does, such " +
                $"as {DbspNetSettings.Prefix}SIGNED_INPUTS or the SQL dialect. " +
                $"Recorded: {manifest.PlanFingerprint ?? "none"}; current: {circuit.PlanFingerprint ?? "none"}. Run the " +
                "program it was written with, under the settings it was written with, or start the program from empty state.");
        }

        var actual = SnapshotManifest.ComputeCircuitFingerprint(circuit);
        if (manifest.OperatorFingerprint != actual
            && manifest.OperatorFingerprint != SnapshotManifest.ComputeCircuitFingerprint(circuit, useAliases: true))
        {
            throw new InvalidDataException(
                $"snapshot operator fingerprint mismatch: the query is the same but compiled to other operators than when " +
                $"snapshot '{dir}' was written, or to operators that keep rows on other workers, so its state is laid out " +
                "differently. A setting or compile option that selects them, or other row counts, is the usual cause. " +
                $"Recorded: {manifest.OperatorFingerprint}; current: {actual}. Restore the settings it was written with, " +
                "or start the program from empty state.");
        }

        var actualSchema = SnapshotManifest.ComputeSchemaFingerprint(circuit);
        if (manifest.SchemaFingerprint != actualSchema)
        {
            throw new InvalidDataException(
                "snapshot schema fingerprint mismatch: the operators match but at least one stateful operator's " +
                $"row, key or value schema differs from when snapshot '{dir}' was written. " +
                $"Recorded: {manifest.SchemaFingerprint}; current: {actualSchema}. {RestoreAdvice}");
        }

        if (manifest.OperatorCount != circuit.Operators.Count)
        {
            throw new InvalidDataException(
                $"snapshot operator count mismatch: snapshot '{dir}' recorded {manifest.OperatorCount} operators, this " +
                $"circuit has {circuit.Operators.Count}. {RestoreAdvice}");
        }

        return manifest;
    }

    /// <summary>
    /// Restore <paramref name="circuit"/> from the operator files under <paramref name="dir"/>, as
    /// described by its already-validated <paramref name="manifest"/>. Returns the operators restored.
    /// </summary>
    internal static async ValueTask<int> LoadDirAsync(
        RootCircuit circuit,
        ITableFileSystem fs,
        string dir,
        SnapshotManifest manifest,
        int parallelism,
        CancellationToken cancellationToken)
    {
        // Restore the tick counter and the logical clock *before* loading
        // operators: a temporal-filter operator recomputes its emitted window
        // against the clock during LoadAsync, so the clock must already hold its
        // end-of-tick value or the post-load delta would be wrong.
        circuit.RestoreTickCount(manifest.Tick);
        circuit.RestoreLogicalTime(manifest.LogicalTime);

        // Another build's state, restored by the override, stays marked as such in every later snapshot.
        // Migrated state is this build's from here on.
        circuit.AcceptedStamps = Migration.MigrationRead.Current is not null ? [] : manifest.Stamp is { } stamp && stamp != EngineStamp.Current
            ? [.. (manifest.AcceptedStamps ?? []).Where(s => s != stamp), stamp]
            : manifest.AcceptedStamps ?? [];

        var restored = 0;
        var profile = ProfileLoad ? new List<(int, string, double)>(manifest.SnapshottedIndices.Count) : null;
        var files = SnapshotFiles.ForRead(dir, manifest.Files);

        if (parallelism > 1 && !ProfileLoad && manifest.SnapshottedIndices.Count > 1)
        {
            await RestoreConcurrentlyAsync(circuit, fs, dir, manifest, files, parallelism, cancellationToken)
                .ConfigureAwait(false);
            return manifest.SnapshottedIndices.Count;
        }

        // Stage apportionment inside deserialize (§11): the codecs and the operators' own
        // integrate/rebuild legs write into SnapshotRestoreProfile while this is set. Sequential
        // only — the counters are not thread-safe, and overlapping legs would not be readable.
        SnapshotRestoreProfile.Enabled = ProfileLoad;
        try
        {
            foreach (var i in manifest.SnapshottedIndices)
            {
                var s = Snapshottable(circuit, i);
                var ctx = new TableFileSystemSnapshotContext(fs, dir + "/op-" + i, files: files);
                if (profile is null)
                {
                    var t0 = ProfileSave ? System.Diagnostics.Stopwatch.GetTimestamp() : 0;
                    var a0 = ProfileSave ? GC.GetAllocatedBytesForCurrentThread() : 0;
                    await LoadOneAsync(circuit, i, s, ctx, cancellationToken).ConfigureAwait(false);
                    if (ProfileSave)
                    {
                        RestoreProfile.Enqueue((dir, i, circuit.Operators[i].GetType().Name,
                            System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalMilliseconds));
                        RestoreAlloc.Enqueue((circuit.Operators[i].GetType().Name, GC.GetAllocatedBytesForCurrentThread() - a0));
                    }
                }
                else
                {
                    var t0 = System.Diagnostics.Stopwatch.GetTimestamp();
                    await LoadOneAsync(circuit, i, s, ctx, cancellationToken).ConfigureAwait(false);
                    var ms = (System.Diagnostics.Stopwatch.GetTimestamp() - t0) * 1000.0
                        / System.Diagnostics.Stopwatch.Frequency;
                    profile.Add((i, circuit.Operators[i].GetType().Name, ms));
                }

                restored++;
            }
        }
        finally
        {
            SnapshotRestoreProfile.Enabled = false;
        }

        if (profile is not null)
        {
            _lastLoadProfile = profile;
        }

        return restored;
    }

    // One operator's load, recording which one ran out of memory for the budget report
    // (docs/design-memory-limits.md, D4); concurrent loads keep the first.
    private static async ValueTask LoadOneAsync(
        RootCircuit circuit, int i, ISnapshotable s, TableFileSystemSnapshotContext ctx, CancellationToken cancellationToken)
    {
        try
        {
            await s.LoadAsync(ctx, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e) is not null)
        {
            circuit.FaultSite.Capture(i, circuit.TickCount, e);
            throw;
        }
    }

    private static ISnapshotable Snapshottable(RootCircuit circuit, int i) =>
        circuit.Operators[i] as ISnapshotable
        ?? throw new InvalidDataException(
            $"snapshot expected operator {i} to be ISnapshotable, " +
            $"but actual type {circuit.Operators[i].GetType().Name} is not");

    private static async Task RestoreConcurrentlyAsync(
        RootCircuit circuit,
        ITableFileSystem fs,
        string current,
        SnapshotManifest manifest,
        SnapshotFiles files,
        int parallelism,
        CancellationToken cancellationToken)
    {
        Task? loads = null;
        try
        {
            loads = Parallel.ForEachAsync(
                manifest.SnapshottedIndices,
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = parallelism,
                    CancellationToken = cancellationToken,
                },
                async (i, ct) =>
                {
                    var s = Snapshottable(circuit, i);
                    var ctx = new TableFileSystemSnapshotContext(fs, current + "/op-" + i, files: files);
                    var t0 = ProfileSave ? System.Diagnostics.Stopwatch.GetTimestamp() : 0;
                    await LoadOneAsync(circuit, i, s, ctx, ct).ConfigureAwait(false);
                    if (ProfileSave)
                    {
                        RestoreProfile.Enqueue((current, i, circuit.Operators[i].GetType().Name,
                            System.Diagnostics.Stopwatch.GetElapsedTime(t0).TotalMilliseconds));
                    }
                });
            await loads.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The await rethrows one load's exception; an out-of-memory in another must still be mapped.
            // Inspected in the body, not a filter: an out-of-memory while inspecting must propagate too.
            if (loads is not null)
            {
                MemoryBudgetJoin.RethrowOutOfMemory(loads);
            }

            // A failing load must surface exactly as it does on the sequential path — callers
            // catch InvalidDataException / NotSupportedException from ReadAsync, not a wrapper.
            if (ex is AggregateException { InnerExceptions.Count: > 0 } aggregate)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(aggregate.InnerExceptions[0]).Throw();
            }

            throw;
        }
    }

    /// <summary>
    /// Convenience overload for the local filesystem case.
    /// </summary>
    public static ValueTask<int> ReadAsync(
        RootCircuit circuit,
        string snapshotDir,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(snapshotDir);
        return ReadAsync(circuit, new LocalTableFileSystem(snapshotDir), cancellationToken);
    }

    /// <summary>
    /// Local-filesystem overload of
    /// <see cref="ReadAsync(RootCircuit, ITableFileSystem, int, CancellationToken)"/>.
    /// </summary>
    public static ValueTask<int> ReadAsync(
        RootCircuit circuit,
        string snapshotDir,
        int parallelism,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(snapshotDir);
        return ReadAsync(circuit, new LocalTableFileSystem(snapshotDir), parallelism, cancellationToken);
    }

    /// <summary>
    /// The <see cref="SnapshotManifest.Metadata"/> recorded with the current snapshot
    /// (the section written by <see cref="WriteAsync(RootCircuit, ITableFileSystem, IReadOnlyDictionary{string, string}, int, CancellationToken)"/>),
    /// or <see langword="null"/> if no snapshot exists. Reads only the manifest — it
    /// does not restore operator state. Because the metadata lives in the same manifest
    /// as the tick, it is always consistent with the state <see cref="ReadAsync(RootCircuit, ITableFileSystem, CancellationToken)"/>
    /// restores from the same snapshot.
    /// </summary>
    public static async ValueTask<IReadOnlyDictionary<string, string>?> ReadMetadataAsync(
        ITableFileSystem fs, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        if (await TryReadPointerAsync(fs, cancellationToken).ConfigureAwait(false) is not var (current, marker))
        {
            return null;
        }

        var manifestKey = current + "/manifest.json";
        if (!await fs.ExistsAsync(manifestKey, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        // The manifest the pointer committed, not a re-sealed replacement (docs/design-robustness.md, Phase 2).
        var (manifest, _) = await SnapshotManifest.ReadCheckedAsync(fs, manifestKey, marker, cancellationToken).ConfigureAwait(false);
        return manifest.Metadata ?? new Dictionary<string, string>();
    }

    internal static string SnapDirName(long tick, int generation) =>
        generation == 0
            ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $"snap-{tick}")
            : string.Create(System.Globalization.CultureInfo.InvariantCulture, $"snap-{tick}.{generation}");

    internal static bool TryParseSnapDir(string name, out long tick, out int generation)
    {
        tick = 0;
        generation = 0;
        if (!name.StartsWith("snap-", StringComparison.Ordinal))
        {
            return false;
        }

        var rest = name.AsSpan("snap-".Length);
        var dot = rest.IndexOf('.');
        var tickPart = dot < 0 ? rest : rest[..dot];
        if (!long.TryParse(
                tickPart,
                System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture,
                out tick))
        {
            return false;
        }

        return dot < 0
            || (int.TryParse(
                    rest[(dot + 1)..],
                    System.Globalization.NumberStyles.None,
                    System.Globalization.CultureInfo.InvariantCulture,
                    out generation)
                && generation > 0);
    }

    /// <summary>The committed snapshot's tick, from the pointer, or null if there is none or it cannot be read
    /// (the restore that follows then fails, naming why). For the restore marker (docs/design-memory-limits.md, D5).</summary>
    internal static async ValueTask<long?> PointerTickAsync(ITableFileSystem fs, CancellationToken cancellationToken)
    {
        try
        {
            return await TryReadPointerAsync(fs, cancellationToken).ConfigureAwait(false) is var (name, _)
                && TryParseSnapDir(name, out var tick, out _)
                    ? tick
                    : null;
        }
        catch (Exception e) when (e is IOException or InvalidDataException or CorruptStateException)
        {
            return null;
        }
    }

    internal static async ValueTask<string?> TryReadCurrentPointerAsync(
        ITableFileSystem fs, CancellationToken cancellationToken) =>
        (await TryReadPointerAsync(fs, cancellationToken).ConfigureAwait(false))?.Name;

    /// <summary>
    /// The committed snapshot's directory and the checksum of its commit marker (<c>manifest.json</c>,
    /// or a parallel snapshot's <c>parallel.json</c>), or null if there is no pointer. The pointer is
    /// sealed (docs/design-robustness.md, Phase 2); a damaged one throws
    /// <see cref="CorruptStateException"/>, and one written before checksums is refused by name.
    /// </summary>
    internal static async ValueTask<(string Name, ulong MarkerChecksum)?> TryReadPointerAsync(
        ITableFileSystem fs, CancellationToken cancellationToken)
    {
        if (!await fs.ExistsAsync(CurrentKey, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var bytes = await fs.ReadAllBytesAsync(CurrentKey, cancellationToken).ConfigureAwait(false);
        ReadOnlyMemory<byte> payload;
        try
        {
            payload = SealedFile.Open(CurrentKey, bytes);
        }
        catch (CorruptStateException) when (TryParseSnapDir(System.Text.Encoding.UTF8.GetString(bytes).Trim(), out _, out _))
        {
            throw new InvalidDataException(
                $"the snapshot pointer names '{System.Text.Encoding.UTF8.GetString(bytes).Trim()}' without a checksum: it was " +
                "written before content checksums (docs/design-robustness.md, Phase 2), and this build does not read such " +
                "checkpoints, so start the program from empty state");
        }

        var text = System.Text.Encoding.UTF8.GetString(payload.Span);
        var tab = text.IndexOf('\t', StringComparison.Ordinal);
        if (tab < 0 || !TryParseSnapDir(text[..tab], out _, out _) || !ContentChecksum.TryParse(text.AsSpan(tab + 1), out var marker))
        {
            throw CorruptStateException.Framing(CurrentKey, 0, "the pointer is not '<snapshot>\\t<checksum>'");
        }

        return (text[..tab], marker);
    }

    internal static ValueTask WriteCurrentPointerAsync(
        ITableFileSystem fs, IDurableTableFileSystem? durable, string snapName, ulong markerChecksum, CancellationToken cancellationToken)
    {
        // A single atomic replace: there is never a moment with no pointer (the earlier
        // delete-then-rename left one, and a crash inside it made restore silently start fresh).
        var bytes = SealedFile.Seal(System.Text.Encoding.UTF8.GetBytes(snapName + "\t" + ContentChecksum.Format(markerChecksum)));
        return durable is not null
            ? durable.WriteAllBytesDurableAsync(CurrentKey, bytes, cancellationToken)
            : fs.WriteAllBytesAsync(CurrentKey, bytes, cancellationToken);
    }

    /// <summary>
    /// Keep <paramref name="current"/> plus the newest <paramref name="retainCount"/> - 1 complete
    /// snapshots before it, and delete every other snapshot directory. A directory is complete when
    /// its <paramref name="completeMarker"/> (the last file the commit writes before the pointer)
    /// exists.
    /// </summary>
    internal static async ValueTask PruneAsync(
        ITableFileSystem fs,
        (long Tick, int Gen) current,
        int retainCount,
        string completeMarker,
        CancellationToken cancellationToken)
    {
        var dirs = await ListSnapshotDirsAsync(fs, cancellationToken).ConfigureAwait(false);
        var keep = new HashSet<(long, int)> { current };

        // Walk back from the current snapshot, keeping complete ones (manifest present — written
        // only after the op files were durable). Anything ordered after `current` is an orphan of
        // a write that never committed, or a timeline abandoned by restoring an older snapshot.
        for (var i = dirs.Count - 1; i >= 0 && keep.Count < retainCount; i--)
        {
            var d = dirs[i];
            if (d.CompareTo(current) < 0
                && await fs.ExistsAsync(SnapDirName(d.Tick, d.Gen) + "/" + completeMarker, cancellationToken)
                    .ConfigureAwait(false))
            {
                keep.Add(d);
            }
        }

        foreach (var d in dirs)
        {
            if (keep.Contains(d))
            {
                continue;
            }

            // Delete every file under the snapshot's prefix. Best-effort: a failure here leaves
            // orphan files that the next prune retries, and never breaks ReadAsync.
            var prefix = SnapDirName(d.Tick, d.Gen) + "/";
            var toDelete = new List<string>();
            await foreach (var entry in fs.ListAsync(prefix, cancellationToken).ConfigureAwait(false))
            {
                toDelete.Add(entry.Path);
            }

            foreach (var path in toDelete)
            {
                try
                {
                    await fs.DeleteAsync(path, cancellationToken).ConfigureAwait(false);
                }
                catch (IOException)
                {
                }
            }
        }

        await Runs.RunSweep.SweepAsync(fs, keep.Select(d => SnapDirName(d.Item1, d.Item2)), cancellationToken).ConfigureAwait(false);
    }
}
