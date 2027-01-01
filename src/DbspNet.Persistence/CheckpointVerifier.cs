// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text.Json;
using DbspNet.Core.IO;
using DbspNet.Persistence.Runs;

namespace DbspNet.Persistence;

/// <summary>One thing <see cref="CheckpointVerifier"/> found wrong: the file and what is wrong with it.</summary>
public sealed record VerifyProblem(string Path, string Message)
{
    public override string ToString() => $"{Path}: {Message}";
}

/// <summary>What <see cref="CheckpointVerifier.VerifyAsync"/> checked and found.</summary>
public sealed class VerifyReport
{
    /// <summary>Damage: a checksum that does not match, a file that is missing or malformed, a
    /// cross-reference that does not hold. Empty means everything checked is intact.</summary>
    public List<VerifyProblem> Problems { get; } = [];

    /// <summary>Things worth knowing that are not damage (an incomplete snapshot directory, runs no
    /// retained snapshot names).</summary>
    public List<string> Notes { get; } = [];

    /// <summary>Snapshot directories checked (committed ones; the current one first).</summary>
    public List<string> Snapshots { get; } = [];

    /// <summary>Files checked.</summary>
    public int Files { get; internal set; }

    /// <summary>Run blocks checked.</summary>
    public long Blocks { get; internal set; }

    /// <summary>Bytes whose checksums were computed.</summary>
    public long Bytes { get; internal set; }

    public bool Ok => Problems.Count == 0;
}

/// <summary>
/// Checks a checkpoint store offline, without compiling a program (docs/design-robustness.md,
/// Phase 2): every content checksum and every cross-reference. The pointer names a committed
/// snapshot and records its marker's checksum; each committed snapshot directory, serial or
/// parallel, has a sealed manifest (a parallel one's <c>parallel.json</c> records each worker
/// manifest's checksum, and every worker is at its tick); each manifest lists its files, which must
/// be there, nothing else, with the recorded length and checksum; each run index names runs and block
/// sets that exist and whose footers and blocks match their checksums. The tick journal must be
/// sealed and contiguous past the current snapshot. A WAL store (a top-level WAL manifest) is
/// checked segment by segment.
/// </summary>
public static class CheckpointVerifier
{
    private const string Pointer = "current.txt";

    /// <summary>Check <paramref name="fs"/>. With <paramref name="quick"/>, manifests, run footers
    /// and cross-references only: no op file or run block is read.</summary>
    public static ValueTask<VerifyReport> VerifyAsync(
        ITableFileSystem fs, bool quick = false, CancellationToken cancellationToken = default) =>
        VerifyAsync(fs, quick, currentOnly: false, cancellationToken);

    /// <summary>Check only the committed snapshot and what it names: not an older snapshot, a run only an
    /// older one names, or the journal.</summary>
    internal static ValueTask<VerifyReport> VerifyCurrentAsync(ITableFileSystem fs, CancellationToken cancellationToken) =>
        VerifyAsync(fs, quick: false, currentOnly: true, cancellationToken);

    private static async ValueTask<VerifyReport> VerifyAsync(
        ITableFileSystem fs, bool quick, bool currentOnly, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(fs);

        // A checkpoint's cleanup may still delete an older snapshot, whose files would be listed here and gone when they are read.
        await CheckpointCleanup.WaitAsync(fs).ConfigureAwait(false);
        var report = new VerifyReport();
        var all = new List<string>();
        var sizes = new Dictionary<string, long>(StringComparer.Ordinal);
        async Task List(string prefix)
        {
            await foreach (var e in fs.ListAsync(prefix, cancellationToken).ConfigureAwait(false))
            {
                all.Add(e.Path);
                sizes[e.Path] = e.Size;
            }
        }

        if (currentOnly && await Snapshot.TryReadPointerAsync(fs, cancellationToken).ConfigureAwait(false) is var (committed, _))
        {
            // Nothing else is even listed: what cannot be read there does not matter here.
            all.Add(Pointer);
            await List(committed + "/").ConfigureAwait(false);
        }
        else
        {
            await List(string.Empty).ConfigureAwait(false);
        }

        if (all.Contains("manifest.json") && !all.Contains(Pointer))
        {
            await VerifyWalAsync(fs, report, quick, cancellationToken).ConfigureAwait(false);
            return report;
        }

        // WAL segments with no manifest: a WAL store that lost it, not an empty store. Except a
        // first start's: WalRecorder creates segment 0's files before its first manifest, so a start
        // that fails in between (a full disk) or is killed there leaves them, empty (the writer
        // writes nothing before the first tick, and no tick runs before the manifest). Nothing was
        // recorded, and the next start begins fresh over them: a note, and the rest of the store is
        // still checked.
        var segments = all.Where(IsWalSegment).ToList();
        if (!all.Contains(Pointer) && segments.FirstOrDefault(p => MayHoldWalInput(p, sizes[p])) is { } segment)
        {
            report.Problems.Add(new VerifyProblem("manifest.json", $"missing: WAL segment files exist ('{segment}', ...) but no WAL manifest"));
            return report;
        }

        if (!all.Contains(Pointer) && segments.Count > 0)
        {
            report.Notes.Add(string.Create(CultureInfo.InvariantCulture,
                $"{segments.Count} empty WAL segment-0 file(s) and no WAL manifest: a first start that stopped before its first manifest; nothing was recorded"));
        }

        // Markers of an operation in progress (docs/design-memory-limits.md, D5): not damage, but a process ended
        // during it (or is running it now), cause unknown. The next restore reports and removes them.
        foreach (var key in (string[])[OperationMarkers.Checkpoint, OperationMarkers.Restore])
        {
            if (all.Contains(key))
            {
                // A note either way, never a problem: a marker that vanished since the listing was an operation
                // that finished; one that cannot be read is still a marker.
                string note;
                try
                {
                    note = OperationMarkers.Describe(key, await fs.ReadAllBytesAsync(key, cancellationToken).ConfigureAwait(false));
                }
                catch (FileNotFoundException)
                {
                    continue;
                }
                catch (Exception e) when (e is IOException or UnauthorizedAccessException)
                {
                    note = OperationMarkers.Unreadable(key, e);
                }

                report.Notes.Add(note + " (or one is running now)");
            }
        }

        // The pointer.
        string? current = null;
        ulong marker = 0;
        if (all.Contains(Pointer))
        {
            await Check(report, Pointer, async () =>
            {
                if (await Snapshot.TryReadPointerAsync(fs, cancellationToken).ConfigureAwait(false) is var (name, m))
                {
                    (current, marker) = (name, m);
                }
            }).ConfigureAwait(false);
        }

        // Every snapshot directory: committed ones checked whole, others noted.
        var dirs = all.Where(p => p.StartsWith("snap-", StringComparison.Ordinal) && p.Contains('/', StringComparison.Ordinal))
            .Select(p => p[..p.IndexOf('/', StringComparison.Ordinal)]).Distinct(StringComparer.Ordinal)
            .OrderBy(d => d == current ? 0 : 1).ThenBy(d => d, StringComparer.Ordinal).ToList();
        if (current is not null && !dirs.Contains(current))
        {
            report.Problems.Add(new VerifyProblem(Pointer, $"names '{current}', which does not exist"));
        }

        var referencedRuns = new HashSet<string>(StringComparer.Ordinal);
        var checkedRuns = new HashSet<string>(StringComparer.Ordinal);
        long? currentTick = null;
        var ticks = new List<long?>(); // each directory's, or null if unknown
        foreach (var dir in dirs)
        {
            var files = all.Where(p => p.StartsWith(dir + "/", StringComparison.Ordinal)).ToHashSet(StringComparer.Ordinal);
            var parallel = dir + "/" + ParallelSnapshot.ParallelManifestFile;
            var serial = dir + "/" + Snapshot.ManifestFile;
            if (!files.Contains(parallel) && !files.Contains(serial))
            {
                (dir == current ? report.Problems : null)?.Add(new VerifyProblem(dir, "the committed snapshot has no manifest"));
                report.Notes.Add($"{dir}: incomplete (no manifest; an interrupted write), not checked");
                ticks.Add(Snapshot.TryParseSnapDir(dir, out var named, out _) ? named : null);
                continue;
            }

            report.Snapshots.Add(dir);
            var expected = dir == current ? marker : (ulong?)null;
            long? tick = null;
            await Check(report, files.Contains(parallel) ? parallel : serial, async () =>
            {
                tick = files.Contains(parallel)
                    ? await VerifyParallelAsync(fs, dir, expected, files, report, referencedRuns, checkedRuns, quick, cancellationToken).ConfigureAwait(false)
                    : await VerifyDirAsync(fs, dir, expected, files, report, referencedRuns, checkedRuns, quick, cancellationToken).ConfigureAwait(false);
            }).ConfigureAwait(false);
            ticks.Add(tick);
            if (dir == current)
            {
                currentTick = tick;
            }
        }

        // No pointer, judged by the tick each manifest records, whatever its directory is called. Only a directory
        // without one is judged by its name, which is all it has.
        if (!all.Contains(Pointer) && all.Any(p => p.StartsWith("snap-", StringComparison.Ordinal)))
        {
            if (await UncommittedAsync(fs, ticks, cancellationToken).ConfigureAwait(false) is { } why)
            {
                report.Notes.Add($"no {Pointer}: {why}");
            }
            else
            {
                report.Problems.Add(new VerifyProblem(Pointer, "missing: snapshot directories exist but nothing is committed"));
            }
        }

        // Runs nothing retained names: compactions not yet adopted, writes that never committed.
        var orphanRuns = all.Count(p => p.StartsWith(RunSweep.RunsPrefix, StringComparison.Ordinal) && !referencedRuns.Contains(p));
        if (orphanRuns > 0)
        {
            report.Notes.Add(string.Create(CultureInfo.InvariantCulture, $"{orphanRuns} run file(s) under runs/ are named by no snapshot (not checked)"));
        }

        // The journal: every committed file sealed, and contiguous past the current snapshot (from
        // tick zero when nothing is committed: that is where recovery replays from).
        if (!currentOnly && all.Any(p => p.StartsWith(TickJournal.Prefix, StringComparison.Ordinal)))
        {
            var temporaries = all.Count(p => p.StartsWith(TickJournal.Prefix, StringComparison.Ordinal) && TickJournal.TryParseKey(p) is null);
            if (temporaries > 0)
            {
                report.Notes.Add(string.Create(CultureInfo.InvariantCulture, $"{temporaries} file(s) under {TickJournal.Prefix} are not journal files (an interrupted write's temporary; the journal ignores them)"));
            }

            foreach (var path in all.Where(p => p.StartsWith(TickJournal.Prefix, StringComparison.Ordinal) && TickJournal.TryParseKey(p) is not null))
            {
                await Check(report, path, async () =>
                {
                    var bytes = await fs.ReadAllBytesAsync(path, cancellationToken).ConfigureAwait(false);
                    SealedFile.Open(path, bytes);
                    report.Files++;
                    report.Bytes += bytes.Length;
                }).ConfigureAwait(false);
            }

            if ((all.Contains(Pointer) ? currentTick : 0) is { } t)
            {
                await Check(report, TickJournal.Prefix, async () =>
                    await new TickJournal(fs).ReadAfterAsync(t, cancellationToken).ConfigureAwait(false)).ConfigureAwait(false);
            }
        }

        return report;
    }

    /// <summary>Local-path convenience overload.</summary>
    public static ValueTask<VerifyReport> VerifyAsync(string directory, bool quick = false, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(directory);
        if (!Directory.Exists(directory))
        {
            throw new DirectoryNotFoundException($"no checkpoint directory at '{directory}'");
        }

        return VerifyAsync(new IO.Local.LocalTableFileSystem(directory), quick, cancellationToken);
    }

    // Snapshot directories and no pointer: why nothing can have been lost with it, or null when something may
    // have been (issue #185). A process killed in its first snapshot leaves the directory, and every restart
    // replays the journal from tick zero, so a store may go on so, whole, through any number of kills.
    // ticks: each directory's, or null if unknown (its manifest did not verify).
    private static async ValueTask<string?> UncommittedAsync(
        ITableFileSystem fs, List<long?> ticks, CancellationToken cancellationToken)
    {
        try
        {
            // The journal is cut only after a commit, so one that does not begin at the first tick (this throws)
            // says that a snapshot did commit.
            var journaled = await new TickJournal(fs).ReadAfterAsync(0, cancellationToken).ConfigureAwait(false);

            // With no journal there is nothing to tell a first snapshot that was interrupted from a committed one that
            // lost its pointer and its manifest. Nor does a journal that ends before the snapshot: a forced checkpoint
            // commits ticks that were never journaled, and may be killed before it cuts the journal. But if the journal
            // holds every tick up to the snapshot's, a restart loses nothing, whether it committed or not.
            return journaled.Count > 0 && ticks.TrueForAll(tick => tick <= journaled[^1].Tick)
                ? "no snapshot is committed, and the journal holds every tick from the first; a restart replays it"
                : null;
        }
        catch (Exception e) when (e is IOException or InvalidDataException or CorruptStateException or JsonException)
        {
            return null; // the journal's own check reports it
        }
    }

    // A parallel snapshot: parallel.json, then each worker's directory against its recorded checksum
    // and the snapshot's tick. Returns the tick.
    private static async ValueTask<long> VerifyParallelAsync(
        ITableFileSystem fs, string dir, ulong? expected, HashSet<string> files, VerifyReport report,
        HashSet<string> referencedRuns, HashSet<string> checkedRuns, bool quick, CancellationToken cancellationToken)
    {
        var key = dir + "/" + ParallelSnapshot.ParallelManifestFile;
        var manifest = await ParallelSnapshotManifest.ReadCheckedAsync(fs, key, expected, cancellationToken).ConfigureAwait(false);
        manifest.EnsureSchemaVersion(dir);
        report.Files++;
        if (manifest.WorkerManifests is not { } recorded || recorded.Count != manifest.Workers)
        {
            throw new InvalidDataException(string.Create(
                CultureInfo.InvariantCulture,
                $"records {manifest.WorkerManifests?.Count ?? 0} worker manifest checksums for {manifest.Workers} workers"));
        }

        var workerDirs = files.Select(p => p[(dir.Length + 1)..]).Where(r => r.StartsWith("worker-", StringComparison.Ordinal))
            .Select(r => r[..r.IndexOf('/', StringComparison.Ordinal)]).Distinct(StringComparer.Ordinal).Count();
        if (workerDirs != manifest.Workers)
        {
            report.Problems.Add(new VerifyProblem(dir, string.Create(
                CultureInfo.InvariantCulture, $"has {workerDirs} worker directories, its parallel.json says {manifest.Workers}")));
        }

        for (var w = 0; w < manifest.Workers; w++)
        {
            var worker = $"{dir}/worker-{w}";
            var workerFiles = files.Where(p => p.StartsWith(worker + "/", StringComparison.Ordinal)).ToHashSet(StringComparer.Ordinal);
            await Check(report, worker + "/" + Snapshot.ManifestFile, async () =>
            {
                var tick = await VerifyDirAsync(
                    fs, worker, manifest.WorkerChecksum(dir, w), workerFiles, report, referencedRuns, checkedRuns, quick, cancellationToken)
                    .ConfigureAwait(false);
                if (tick != manifest.Tick)
                {
                    throw new InvalidDataException(string.Create(
                        CultureInfo.InvariantCulture, $"worker {w} is at tick {tick}, the snapshot at {manifest.Tick}"));
                }
            }).ConfigureAwait(false);
        }

        var stray = files.Where(p => p != key && !p.StartsWith(dir + "/worker-", StringComparison.Ordinal));
        foreach (var p in stray)
        {
            report.Problems.Add(new VerifyProblem(p, "not part of the parallel snapshot"));
        }

        return manifest.Tick;
    }

    // One serial snapshot directory (or a parallel worker's): its manifest, every file it lists, the
    // runs its run index names. Returns the manifest's tick.
    private static async ValueTask<long> VerifyDirAsync(
        ITableFileSystem fs, string dir, ulong? expected, HashSet<string> files, VerifyReport report,
        HashSet<string> referencedRuns, HashSet<string> checkedRuns, bool quick, CancellationToken cancellationToken)
    {
        var manifestKey = dir + "/" + Snapshot.ManifestFile;
        var (manifest, _) = await SnapshotManifest.ReadCheckedAsync(fs, manifestKey, expected, cancellationToken).ConfigureAwait(false);
        if (manifest.SchemaVersion != SnapshotManifest.CurrentSchemaVersion)
        {
            throw new InvalidDataException(string.Create(
                CultureInfo.InvariantCulture,
                $"schema version {manifest.SchemaVersion}, this build reads {SnapshotManifest.CurrentSchemaVersion}"));
        }

        report.Files++; // its checksum against its parent's record: checked by ReadCheckedAsync

        var listed = manifest.Files ?? new Dictionary<string, FileDigest>();
        var digests = SnapshotFiles.ForRead(dir, listed);
        foreach (var (relative, digest) in listed)
        {
            var path = dir + "/" + relative;
            if (!files.Contains(path))
            {
                report.Problems.Add(new VerifyProblem(path, "listed in its manifest but missing"));
                continue;
            }

            if (relative == RunIndex.FileName)
            {
                await Check(report, path, async () =>
                {
                    var bytes = await fs.ReadAllBytesAsync(path, cancellationToken).ConfigureAwait(false);
                    digests.Verify(path, bytes);
                    report.Files++;
                    report.Bytes += bytes.Length;
                    var index = await RunIndex.ReadAsync(fs, dir, digests, cancellationToken).ConfigureAwait(false);
                    foreach (var run in index!.AllPaths)
                    {
                        referencedRuns.Add(run);
                        if (checkedRuns.Add(run))
                        {
                            await Check(report, run, () => VerifyRunOrBlockSetAsync(fs, run, report, referencedRuns, quick, cancellationToken))
                                .ConfigureAwait(false);
                        }
                    }
                }).ConfigureAwait(false);
                continue;
            }

            await Check(report, path, async () =>
            {
                if (quick)
                {
                    await using var f = await fs.OpenReadAsync(path, cancellationToken).ConfigureAwait(false);
                    var length = await f.GetLengthAsync(cancellationToken).ConfigureAwait(false);
                    if (length != digest.Length)
                    {
                        throw CorruptStateException.LengthMismatch(path, digest.Length, length);
                    }
                }
                else
                {
                    await using var f = await digests.OpenCheckedAsync(fs, path, cancellationToken).ConfigureAwait(false);
                    report.Bytes += digest.Length;
                }

                report.Files++;
            }).ConfigureAwait(false);
        }

        foreach (var path in files)
        {
            var relative = path[(dir.Length + 1)..];
            if (relative != Snapshot.ManifestFile && !listed.ContainsKey(relative))
            {
                report.Problems.Add(new VerifyProblem(path, "in the snapshot directory but not listed in its manifest"));
            }
        }

        return manifest.Tick;
    }

    // A run (footer, header, tail, and unless quick every block), or a block set's manifest (sealed,
    // and each block it names checked against the checksum it records).
    private static async Task VerifyRunOrBlockSetAsync(
        ITableFileSystem fs, string path, VerifyReport report, HashSet<string> referencedRuns, bool quick, CancellationToken cancellationToken)
    {
        if (path.EndsWith(".manifest", StringComparison.Ordinal))
        {
            var bytes = await fs.ReadAllBytesAsync(path, cancellationToken).ConfigureAwait(false);
            var (_, paths, blocks) = Blocks.BlockedTraceCheckpoint.ParseBlockSet(path, bytes);
            report.Files++;
            report.Bytes += bytes.Length;
            foreach (var p in paths)
            {
                referencedRuns.Add(p);
            }

            if (quick)
            {
                // No block is read, but every file the set names is there and holds each block's range.
                var lengths = new long[paths.Length];
                for (var f = 0; f < paths.Length; f++)
                {
                    await using var file = await fs.OpenReadAsync(paths[f], cancellationToken).ConfigureAwait(false);
                    lengths[f] = await file.GetLengthAsync(cancellationToken).ConfigureAwait(false);
                    report.Files++;
                }

                foreach (var (f, index) in blocks)
                {
                    if (index.Offset < 0 || index.Length < 0 || index.Offset + index.Length > lengths[f])
                    {
                        throw new CorruptStateException(paths[f], index.Offset, index.Length, string.Create(
                            CultureInfo.InvariantCulture,
                            $"block set '{path}' names bytes {index.Offset}..{index.Offset + index.Length} of '{paths[f]}', which is {lengths[f]} bytes"));
                    }
                }
            }
            else
            {
                foreach (var (f, index) in blocks)
                {
                    await using var file = await fs.OpenReadAsync(paths[f], cancellationToken).ConfigureAwait(false);
                    using var stored = await file.ReadAsync(new FileRange(index.Offset, index.Length), cancellationToken).ConfigureAwait(false);
                    index.Verify(paths[f], stored.Memory.Span);
                    report.Blocks++;
                    report.Bytes += index.Length;
                }
            }

            return;
        }

        await using var run = await RunReader.OpenForVerifyAsync(fs, path, cancellationToken).ConfigureAwait(false);
        report.Files++;
        if (!quick)
        {
            report.Bytes += await run.VerifyBlocksAsync(cancellationToken).ConfigureAwait(false);
            report.Blocks += run.Blocks.Count;
        }
    }

    private static async ValueTask VerifyWalAsync(ITableFileSystem fs, VerifyReport report, bool quick, CancellationToken cancellationToken)
    {
        WalManifest? manifest = null;
        await Check(report, "manifest.json", async () =>
        {
            manifest = await WalManifest.ReadAsync(fs, "manifest.json", cancellationToken).ConfigureAwait(false);
            if (manifest.SchemaVersion != WalManifest.CurrentSchemaVersion)
            {
                throw new InvalidDataException(string.Create(
                    CultureInfo.InvariantCulture, $"WAL schema version {manifest.SchemaVersion}, this build reads {WalManifest.CurrentSchemaVersion}"));
            }

            report.Files++;
        }).ConfigureAwait(false);
        if (manifest is null)
        {
            return;
        }

        report.Snapshots.Add("wal");

        // Segment files the manifest does not name. Ids are never reused, so one with a listed table
        // is a pruned segment whose best-effort delete did not happen, or a roll interrupted before
        // its manifest: replay ignores it (a note). A table the manifest does not list is a problem.
        var all = new List<string>();
        await foreach (var e in fs.ListAsync(string.Empty, cancellationToken).ConfigureAwait(false))
        {
            all.Add(e.Path);
        }

        var expected = manifest.Segments
            .SelectMany(seg => manifest.Tables.Select(t => string.Create(CultureInfo.InvariantCulture, $"{t}.{seg.Id}.arrows")))
            .ToHashSet(StringComparer.Ordinal);
        var tables = manifest.Tables.ToHashSet(StringComparer.Ordinal);
        var leftovers = 0;
        foreach (var path in all.Where(IsWalSegment).Where(p => !expected.Contains(p)))
        {
            var table = path[..path[..^".arrows".Length].LastIndexOf('.')];
            if (tables.Contains(table))
            {
                leftovers++;
            }
            else
            {
                report.Problems.Add(new VerifyProblem(path, $"a WAL segment file for table '{table}', which the WAL manifest does not list"));
            }
        }

        if (leftovers > 0)
        {
            report.Notes.Add(string.Create(CultureInfo.InvariantCulture, $"{leftovers} WAL segment file(s) the manifest does not name (a pruned segment not yet deleted, or an interrupted roll; replay ignores them; not checked)"));
        }
        foreach (var segment in manifest.Segments)
        {
            foreach (var table in manifest.Tables)
            {
                var key = string.Create(CultureInfo.InvariantCulture, $"{table}.{segment.Id}.arrows");
                await Check(report, key, async () =>
                {
                    if (segment.Files is null && segment.Ticks == 0)
                    {
                        return; // the open segment, nothing recorded yet: nothing a replay would decode
                    }

                    // A closed segment records its files' digests, with ticks or without.
                    var digest = segment.Files is { } d && d.TryGetValue(table, out var x)
                        ? x
                        : throw new InvalidDataException("a closed segment has no checksum in the manifest");
                    await using var file = await fs.OpenReadAsync(key, cancellationToken).ConfigureAwait(false);
                    if (quick)
                    {
                        var length = await file.GetLengthAsync(cancellationToken).ConfigureAwait(false);
                        if (segment.Unverified ? digest.Length < 0 || length < digest.Length : length != digest.Length)
                        {
                            throw CorruptStateException.LengthMismatch(key, digest.Length, length);
                        }
                    }
                    else if (segment.Unverified)
                    {
                        await ContentChecksum.VerifyPrefixAsync(file, key, digest.Length, digest.Checksum, cancellationToken).ConfigureAwait(false);
                        report.Bytes += digest.Length;
                    }
                    else
                    {
                        await ContentChecksum.VerifyFileAsync(file, key, digest.Length, digest.Checksum, cancellationToken).ConfigureAwait(false);
                        report.Bytes += digest.Length;
                    }

                    report.Files++;
                }).ConfigureAwait(false);
            }
        }
    }

    /// <summary>Whether a file is a WAL segment that may hold input: any but an empty one of segment 0, which a
    /// first start that stopped before its first manifest leaves.</summary>
    internal static bool MayHoldWalInput(string path, long size) => IsWalSegment(path) && !(SegmentId(path) == 0 && size == 0);

    // A WAL segment's name: <table>.<segment id>.arrows, at the top level.
    private static bool IsWalSegment(string path) =>
        !path.Contains('/', StringComparison.Ordinal) && path.EndsWith(".arrows", StringComparison.Ordinal) && SegmentId(path) is not null;

    /// <summary>The id of a <c>&lt;table&gt;.&lt;segment id&gt;.arrows</c> name, or null.</summary>
    internal static int? SegmentId(string path)
    {
        if (!path.EndsWith(".arrows", StringComparison.Ordinal))
        {
            return null;
        }

        var stem = path[..^".arrows".Length];
        var dot = stem.LastIndexOf('.');
        return dot > 0 && int.TryParse(stem.AsSpan(dot + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var id) ? id : null;
    }

    // Run one check; anything it throws about the data is a problem with that path, not a crash.
    private static async ValueTask Check(VerifyReport report, string path, Func<Task> check)
    {
        try
        {
            await check().ConfigureAwait(false);
        }
        catch (Exception e) when (e is IOException or InvalidDataException or JsonException or ArgumentException or InvalidOperationException
                                      or IndexOutOfRangeException or EndOfStreamException or FormatException or OverflowException)
        {
            report.Problems.Add(new VerifyProblem(e is CorruptStateException c ? c.Path : path, e.Message));
        }
    }
}
