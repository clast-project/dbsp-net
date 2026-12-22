// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Core.IO;
using DbspNet.Persistence.IO.Local;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Persistence.Migration;

/// <summary>The program whose state is migrated, and how to compile it.</summary>
/// <param name="Options">The compile options for the metadata the checkpoint recorded: choices a restore
/// must repeat, broadcast joins for one.</param>
internal sealed record MigrationProgram(
    IReadOnlyList<string> Statements,
    ISet<string> OutputViews,
    Func<IReadOnlyDictionary<string, string>, CompileOptions?> Options,
    bool NumericStringCoercion = false,
    NullCollation NullCollation = NullCollation.High,
    SqlDialect Dialect = SqlDialect.Default);

/// <summary>What a migration did, or would do.</summary>
/// <param name="From">The stamp the old store was written under.</param>
/// <param name="Replanned">Whether this build plans the program differently, by listed rewrites.</param>
internal sealed record MigrationResult(string From, string To, long Tick, int Workers, int Operators, bool Replanned, bool Written);

/// <summary>State this build does not migrate: each reason on its own. The old store is untouched and
/// nothing was written.</summary>
internal sealed class MigrationRefusedException(IReadOnlyList<string> reasons)
    : Exception(string.Join(Environment.NewLine, reasons))
{
    public IReadOnlyList<string> Reasons { get; } = reasons;
}

/// <summary>The migration failed and left something on disk: the message says what, where, and what to do.</summary>
internal class MigrationLeftFilesException(string message, Exception cause) : IOException(message, cause);

/// <summary>The migrated checkpoint is on disk, whole and verified, but could be neither made durable under
/// the new directory's name nor safely taken away again.</summary>
/// <param name="at">Where it is: the new directory, or the temporary one beside it.</param>
internal sealed class MigrationNotDurableException(string at, string newDir, Exception cause) : MigrationLeftFilesException(
    $"'{at}' holds the migrated checkpoint, but it could be neither made durable nor safely removed, so after a power " +
    $"failure it may be damaged{(at == newDir ? "" : $", or be at '{newDir}'")}. Delete it and migrate again. {cause.Message}", cause);

/// <summary>
/// Moves a checkpoint of the previous release to this build (docs/persistence.md, "Migrating to the next
/// release"; issue #105): checks that the state is right for this build and this program, restores it and
/// writes it again as a checkpoint of this build in a new directory. The old directory is only read.
/// </summary>
/// <remarks>
/// There is one path, whether or not a format changed: load, then save. The new directory appears whole,
/// by a rename, after it has been verified. So it never exists half-written, which a deploy would take
/// for an empty store and start over from.
/// </remarks>
internal static class StateMigration
{
    /// <summary>Migrate <paramref name="oldDir"/> into <paramref name="newDir"/>. With
    /// <paramref name="check"/>, do everything but write.</summary>
    /// <exception cref="MigrationRefusedException">This build does not migrate that state.</exception>
    public static async Task<MigrationResult> RunAsync(
        MigrationProgram program, string oldDir, string newDir, bool check, CancellationToken cancellationToken = default)
    {
        var release = ThisRelease.From ?? throw Refused(
            "this build has no earlier release to migrate from: none had been made when it was built");
        oldDir = Path.TrimEndingDirectorySeparator(Path.GetFullPath(oldDir));
        newDir = Path.TrimEndingDirectorySeparator(Path.GetFullPath(newDir));
        CheckDirectories(oldDir, newDir);

        var old = new LocalTableFileSystem(oldDir);
        var read = new MigrationRead(release);

        // Held through the write: a restore is lazy, so saving reads the old store too.
        using var reading = read.Use();
        try
        {
            return await RunAsync(release, read, program, old, newDir, check, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (e is InvalidDataException or CorruptStateException)
        {
            throw Refused(e.Message);
        }
        finally
        {
            LocalReadHandles.InvalidateUnder(oldDir);
        }
    }

    private static async Task<MigrationResult> RunAsync(
        PreviousRelease release, MigrationRead read, MigrationProgram program, LocalTableFileSystem old, string newDir, bool check,
        CancellationToken cancellationToken)
    {
        // Cheap checks first: the store's shape and stamp, the journal, the program. Then every byte.
        var (current, parallelWorkers, manifest, metadata) = await ReadRecordedAsync(old, cancellationToken).ConfigureAwait(false);
        if (manifest.Stamp == EngineStamp.Current)
        {
            throw Refused($"{current} was written by this build ({manifest.Stamp}), which restores it directly: there is nothing to migrate");
        }

        read.EnsureStamp(manifest, current);
        await EnsureNoJournalPastAsync(old, manifest.Tick, cancellationToken).ConfigureAwait(false);
        await EnsureNoLogPastAsync(old, manifest.Tick, cancellationToken).ConfigureAwait(false);
        var options = program.Options(metadata);
        var replanned = CheckProgram(release, program, options, manifest.PlanFingerprint, current);
        read.AcceptedPlan = manifest.PlanFingerprint;

        await EnsureIntactAsync(old, cancellationToken).ConfigureAwait(false);

        var result = new MigrationResult(release.Stamp, EngineStamp.Current, manifest.Tick, parallelWorkers ?? 1, 0, replanned, !check);
        if (parallelWorkers is not { } workers)
        {
            var p = SqlProgram.Compile(
                program.Statements, program.OutputViews, ArrowSqlSnapshotCodecs.Instance, options,
                program.NumericStringCoercion, program.NullCollation, program.Dialect);
            result = result with { Operators = await Snapshot.ReadAsync(p.Circuit, old, cancellationToken).ConfigureAwait(false) };
            if (!check)
            {
                await WriteAsync(
                    newDir, async fs => await Snapshot.WriteAsync(p.Circuit, fs, metadata, 1, cancellationToken).ConfigureAwait(false),
                    cancellationToken).ConfigureAwait(false);
            }

            return result;
        }

        if (!SqlProgram.TryCompileParallel(
                program.Statements, program.OutputViews, workers, out var parallel, ArrowSqlSnapshotCodecs.Instance, options,
                program.NumericStringCoercion, program.NullCollation, program.Dialect))
        {
            throw Refused($"{current} was written by {workers} workers, and this build does not run the program in parallel");
        }

        using (parallel)
        {
            result = result with { Operators = await ParallelSnapshot.ReadAsync(parallel!.Circuit, old, cancellationToken).ConfigureAwait(false) };
            if (!check)
            {
                await WriteAsync(
                    newDir, async fs => await ParallelSnapshot.WriteAsync(parallel.Circuit, fs, metadata, 1, cancellationToken).ConfigureAwait(false),
                    cancellationToken).ConfigureAwait(false);
            }
        }

        return result;
    }

    private static MigrationRefusedException Refused(params string[] reasons) => new(reasons);

    private static void CheckDirectories(string oldDir, string newDir)
    {
        if (!Directory.Exists(oldDir))
        {
            throw Refused($"there is no checkpoint directory at '{oldDir}'");
        }

        var beside = Path.GetDirectoryName(newDir);
        if (!Directory.Exists(beside))
        {
            throw Refused($"the parent of '{newDir}' does not exist");
        }

        bool inside;
        try
        {
            inside = LocalDirectoryIdentity.IsWithin(Directory.Exists(newDir) ? newDir : beside, oldDir);
        }
        catch (IOException e)
        {
            throw Refused($"cannot tell whether '{newDir}' is inside '{oldDir}', which is only read: {e.Message}");
        }

        if (inside)
        {
            throw Refused($"the new directory '{newDir}' is inside the old one, which is only read");
        }

        // A link that leads nowhere is there too, though it does not "exist".
        if (Path.Exists(newDir) || new FileInfo(newDir).LinkTarget is not null)
        {
            throw Refused($"'{newDir}' exists; name a directory that does not (inside a mounted volume, a new subdirectory)");
        }
    }

    // The committed snapshot: its directory, worker count (null: a serial program's; a parallel one's may be 1),
    // (worker 0's) manifest and metadata. The restore checks the other workers' manifests the same way.
    private static async Task<(string Current, int? Workers, SnapshotManifest Manifest, IReadOnlyDictionary<string, string> Metadata)>
        ReadRecordedAsync(LocalTableFileSystem old, CancellationToken cancellationToken)
    {
        if (await Snapshot.TryReadPointerAsync(old, cancellationToken).ConfigureAwait(false) is not var (current, marker))
        {
            throw Refused(
                (await new TickJournal(old).BatchEndsAfterAsync(0, cancellationToken).ConfigureAwait(false)).Count > 0
                    ? "the store holds only a journal, which records neither the build nor the program. " + FinalCheckpoint
                    : await old.ExistsAsync(Snapshot.ManifestFile, cancellationToken).ConfigureAwait(false)
                        ? "this is a write-ahead log, which holds input and not state: any build replays it"
                        : $"there is no committed checkpoint in '{old.RootPath}'");
        }

        var parallelKey = current + "/" + ParallelSnapshot.ParallelManifestFile;
        if (!await old.ExistsAsync(parallelKey, cancellationToken).ConfigureAwait(false))
        {
            var (serial, _) = await SnapshotManifest.ReadCheckedAsync(old, current + "/" + Snapshot.ManifestFile, marker, cancellationToken)
                .ConfigureAwait(false);
            serial.EnsureSchemaVersion();
            return (current, null, serial, serial.Metadata ?? new Dictionary<string, string>());
        }

        var parallel = await ParallelSnapshotManifest.ReadCheckedAsync(old, parallelKey, marker, cancellationToken).ConfigureAwait(false);
        parallel.EnsureSchemaVersion(current);
        var (worker, _) = await SnapshotManifest.ReadCheckedAsync(
            old, current + "/worker-0/" + Snapshot.ManifestFile, parallel.WorkerChecksum(current, 0), cancellationToken).ConfigureAwait(false);
        worker.EnsureSchemaVersion();
        return (current, parallel.Workers, worker, parallel.Metadata ?? new Dictionary<string, string>());
    }

    private const string FinalCheckpoint =
        "Deploy the program on the release that wrote it, POST /checkpoint, stop that server and run migrate again.";

    // The journal says which source versions were read, not what they held; replaying them here would mix
    // this build's results into the old state's.
    private static async Task EnsureNoJournalPastAsync(LocalTableFileSystem old, long tick, CancellationToken cancellationToken)
    {
        var past = await new TickJournal(old).BatchEndsAfterAsync(tick, cancellationToken).ConfigureAwait(false);
        if (past.Count > 0)
        {
            throw Refused(string.Create(
                CultureInfo.InvariantCulture,
                $"the journal holds {past.Count} batch(es) after the checkpoint at tick {tick}, up to tick {past[^1]}. {FinalCheckpoint}"));
        }
    }

    // A WalRecorder's log may share the directory. What it holds past the checkpoint is input this would drop.
    private static async Task EnsureNoLogPastAsync(LocalTableFileSystem old, long tick, CancellationToken cancellationToken)
    {
        if (!await old.ExistsAsync(WalRecorder.ManifestKey, cancellationToken).ConfigureAwait(false))
        {
            // The top level alone: a log has no directories.
            foreach (var file in new DirectoryInfo(old.RootPath).EnumerateFiles())
            {
                if (CheckpointVerifier.MayHoldWalInput(file.Name, file.Length))
                {
                    throw Refused(
                        $"there are write-ahead log segments ('{file.Name}', ...) but no {WalRecorder.ManifestKey} to say what input they hold, " +
                        "which may be after the checkpoint");
                }
            }

            return;
        }

        var log = await WalManifest.ReadAsync(old, WalRecorder.ManifestKey, cancellationToken).ConfigureAwait(false);
        log.EnsureSchemaVersion();

        // Input the log does not count, though it is in the files. A segment that was never closed: its process ended,
        // or is still running. Or one newer than any named: the manifest could not be written when it was begun. (An
        // older one not named is left from a snapshot that covers it.)
        var newest = log.Segments.Select(s => s.Id).DefaultIfEmpty(-1).Max();
        foreach (var file in new DirectoryInfo(old.RootPath).EnumerateFiles())
        {
            if (CheckpointVerifier.SegmentId(file.Name) is { } id && file.Length > 0
                && (id > newest || log.Segments.Any(s => s.Id == id && s.Files is null)))
            {
                throw Refused(
                    $"the write-ahead log was not closed, and '{file.Name}' holds input it does not count, which may be after the checkpoint. If " +
                    "the program that writes it is running, stop it cleanly. If it crashed, open the log on the release that wrote it: that " +
                    "does not replay this input, so push it again. Then take a snapshot (WalRecorder.WriteSnapshotAsync), close it and run " +
                    "migrate again.");
            }
        }

        var end = log.Segments.Select(s => s.StartTick + s.Ticks).DefaultIfEmpty().Max();
        if (end > tick)
        {
            throw Refused(string.Create(
                CultureInfo.InvariantCulture,
                $"the write-ahead log holds input up to tick {end}, after the checkpoint at tick {tick}. Open it on the release that " +
                $"wrote it, take a snapshot (WalRecorder.WriteSnapshotAsync), close it and run migrate again."));
        }
    }

    // Whether the state is this program's, and right for this build. True if this build plans it differently.
    private static bool CheckProgram(
        PreviousRelease release, MigrationProgram program, CompileOptions? options, string? recorded, string snapshot)
    {
        var now = Compile(program, options, "this build");
        var migrating = Describe(program.Statements, now);
        var refusals = release.StateChanges.Where(c => c.Affects(migrating))
            .Select(c => $"{c.Id}: {c.Description}. The state may hold the old results, so start the program from empty state.")
            .ToList();

        var before = release.PlanningAsBefore(() => Compile(program, options, release.Stamp).Circuit.PlanFingerprint);
        if (before != recorded)
        {
            refusals.Add(
                $"snapshot '{snapshot}' holds the state of another program: its plan fingerprint is {recorded ?? "none"}, and this program's, " +
                $"planned as {release.Stamp} did, is {before ?? "none"}. Migrate with exactly the program it was deployed with. If it is, this " +
                "build plans it in a way its list of changes does not name: please report that.");
        }

        return refusals.Count > 0 ? throw new MigrationRefusedException(refusals) : now.Circuit.PlanFingerprint != recorded;
    }

    /// <summary>What a <see cref="StateChange"/> looks at in a compiled program.</summary>
    internal static MigratingProgram Describe(IEnumerable<string> statements, CompiledProgram compiled)
    {
        var queries = new Dictionary<string, SqlQuery>(StringComparer.Ordinal);
        foreach (var view in statements.Select(Parser.ParseStatement).OfType<CreateViewStatement>())
        {
            queries[view.ViewName] = view.Query;
        }

        return new MigratingProgram([.. compiled.Plans.Select(p => (p.View.ViewName, queries[p.View.ViewName], p.Optimized))]);
    }

    private static CompiledProgram Compile(MigrationProgram program, CompileOptions? options, string by)
    {
        try
        {
            // Serial, whatever wrote the state: the fingerprint is the same at every worker count.
            return SqlProgram.Compile(
                program.Statements, program.OutputViews, options: options, numericStringCoercion: program.NumericStringCoercion,
                nullCollation: program.NullCollation, dialect: program.Dialect);
        }
#pragma warning disable CA1031 // whatever the compiler refuses it for, the program cannot be migrated
        catch (Exception e) when (e is not OutOfMemoryException)
#pragma warning restore CA1031
        {
            throw Refused($"the program does not compile as {by} compiles it: {e.Message}");
        }
    }

    // Damage in the committed snapshot refuses. An older snapshot is not read, nor a run only it names: a
    // server killed while it pruned one leaves it partly deleted.
    private static async Task EnsureIntactAsync(ITableFileSystem fs, CancellationToken cancellationToken)
    {
        var report = await CheckpointVerifier.VerifyCurrentAsync(fs, cancellationToken).ConfigureAwait(false);
        var problems = report.Problems.Select(p => "damaged: " + p).ToList();
        if (problems.Count > 0)
        {
            throw new MigrationRefusedException(problems);
        }
    }

    /// <summary>What the name of a checkpoint being written begins with, until it is renamed into place.</summary>
    internal const string StagingPrefix = "dbspnet-migrating-";

    // Write beside the target, verify, then rename into place.
    private static async Task WriteAsync(string newDir, Func<ITableFileSystem, Task> write, CancellationToken cancellationToken)
    {
        // Not named after newDir, whose name may be as long as names can be.
        var partial = Path.Combine(Path.GetDirectoryName(newDir)!, StagingPrefix + Guid.NewGuid().ToString("N"));
        try
        {
            var fs = new LocalTableFileSystem(partial);
            using (CheckpointCleanup.Inline())
            {
                await write(fs).ConfigureAwait(false);
            }

            var report = await CheckpointVerifier.VerifyAsync(fs, quick: false, cancellationToken).ConfigureAwait(false);
            if (!report.Ok)
            {
                throw new IOException("the migrated checkpoint does not verify: " + string.Join("; ", report.Problems));
            }

            // Handles go with the files' old names, and any kept from a deleted directory of the new name.
            LocalReadHandles.InvalidateUnder(partial);
            LocalReadHandles.InvalidateUnder(newDir);
            Directory.Move(partial, newDir);
            MakeRenameDurable(partial, newDir);
        }
        catch (Exception e) when (e is not MigrationNotDurableException)
        {
            LocalReadHandles.InvalidateUnder(partial);
            try
            {
                if (Directory.Exists(partial))
                {
                    LocalFileFaults.Before(LocalFileOp.Delete, partial);
                    Directory.Delete(partial, recursive: true);
                }
            }
            catch (Exception cleanup) when (cleanup is IOException or UnauthorizedAccessException)
            {
                throw new MigrationLeftFilesException(
                    $"{e.Message} What was written so far could not be removed either ({cleanup.Message}): delete '{partial}'.", e);
            }

            throw;
        }
    }

    // Sync the directory newDir was renamed into. If that fails, rename it back, for the caller to delete: a
    // delete under its own name could stop half-way and leave what deploys as an empty store. So could a power
    // failure that undoes the rename back but not the delete: the rename back must be durable before it.
    private static void MakeRenameDurable(string partial, string newDir)
    {
        if (!Snapshot.Durable || Path.GetDirectoryName(newDir) is not { } parent)
        {
            return;
        }

        try
        {
            SyncRename(newDir);
        }
        catch (Exception e)
        {
            var at = newDir;
            try
            {
                LocalFileFaults.Before(LocalFileOp.Rename, partial);
                Directory.Move(newDir, partial);
                at = partial;
                SyncRename(partial);
            }
#pragma warning disable CA1031 // whatever it was: the caller deletes on any other exception
            catch (Exception)
#pragma warning restore CA1031
            {
                throw new MigrationNotDurableException(at, newDir, e);
            }

            throw;
        }

        void SyncRename(string renamed)
        {
            LocalFileFaults.Before(LocalFileOp.Sync, renamed);
            LocalDurability.SyncDirectory(parent);
            LocalDurability.Barrier(parent);
        }
    }
}
