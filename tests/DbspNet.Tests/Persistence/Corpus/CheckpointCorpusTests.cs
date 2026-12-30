// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Format compatibility (docs/persistence.md, "Format compatibility"; docs/design-robustness.md,
// Phase 2). What this build must do with a file follows from its format's version in its
// generation.json (CheckpointCorpus.Reads), so a generation is never edited and a format whose version
// did not move keeps being read from older generations. Required, for every entry of every generation
// in tests/checkpoint-corpus/:
//   1. an entry of the current generation, or of an older one whose every format is read: it passes `DbspNet.Server verify` (full and --quick),
//      restores with the current code, and the ticks after it match an uninterrupted run (the
//      oracle); a parallel entry also re-shards to another worker count and does the same. Only an
//      entry of an older generation, and only when this build plans or compiles its program to other
//      fingerprints, may be refused instead, for that;
//   2. an entry with a format not read: the restore is refused with an InvalidDataException saying
//      to start from empty state (never a CorruptStateException), and verify flags it;
//   3. every versioned file, through its own format's reader and version check: read if its version
//      is read, refused if not, so each format's check is reached with real bytes of each version;
//   4. the guard: a generation exists for exactly the formats this build writes, so a format version
//      cannot move past the corpus without a new generation, and its fingerprints are this build's, so
//      neither can the plan of a recipe program without a revision (scripts/regen-checkpoint-corpus.sh);
//   5. writing the corpus is deterministic: the same recipe writes the same bytes.
using System.Globalization;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.IO;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.IO.Local;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using Xunit.Abstractions;

namespace DbspNet.Tests.Persistence.Corpus;

[Collection(nameof(BlockedCheckpointTests))] // sets the process-wide cache budget and spiller
public class CheckpointCorpusTests(ITestOutputHelper output)
{
    private static string RepoRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "global.json")) && Directory.Exists(Path.Combine(dir.FullName, "docs")))
            {
                return dir.FullName;
            }
        }

        throw new DirectoryNotFoundException("repository root (global.json) not found above " + AppContext.BaseDirectory);
    }

    private static string CorpusRoot => Path.Combine(RepoRoot(), CheckpointCorpus.RootRelative);

    private static string[] GenerationDirs() =>
        [.. Directory.GetDirectories(CorpusRoot).Order(StringComparer.Ordinal)];

    public static TheoryData<string, string> CorpusEntries()
    {
        var data = new TheoryData<string, string>();
        foreach (var gen in GenerationDirs())
        {
            foreach (var entry in Directory.GetDirectories(gen).Order(StringComparer.Ordinal))
            {
                data.Add(Path.GetFileName(gen), Path.GetFileName(entry));
            }
        }

        return data;
    }

    public static TheoryData<string> RecipeEntries() => new(CheckpointCorpus.Entries.Select(e => e.Name));

    // ---------------------------------------------------------------- the guard

    [Fact]
    public void AGeneration_ExistsForTheFormatsThisBuildWrites()
    {
        var current = CheckpointCorpus.CurrentFormats();
        var name = CheckpointCorpus.GenerationName(current);
        Assert.True(
            CurrentGeneration() is not null,
            $"this build writes formats {name}, which the checkpoint corpus has no generation for. A persisted " +
            "format's version moved: run scripts/regen-checkpoint-corpus.sh to add the generation, and commit it " +
            "beside the older ones, as docs/persistence.md, \"Format compatibility\", says.");
        var gen = GenerationFile.Load(Path.Combine(CorpusRoot, CurrentGeneration()!));
        Assert.Equal(current, gen.Formats);
        Assert.Equal(CheckpointCorpus.Recipe, gen.Recipe);
    }

    [Theory]
    [MemberData(nameof(RecipeEntries))]
    public async Task TheCurrentGeneration_HoldsThisBuildsFingerprints(string name)
    {
        var current = CurrentGeneration();
        Assert.NotNull(current);
        var moved = await CheckpointCorpus.MovedFingerprintsAsync(
            CheckpointCorpus.Entries.Single(e => e.Name == name), Path.Combine(CorpusRoot, current, name));
        Assert.True(
            moved.Count == 0,
            $"this build plans or compiles a program of the checkpoint corpus differently than when {current} was " +
            $"written ({string.Join(", ", moved)}), so it refuses that state. If you meant to change that, run " +
            "scripts/regen-checkpoint-corpus.sh to add a revision, and commit it beside the older ones, as " +
            "docs/persistence.md, \"Format compatibility\", says.");
    }

    // The newest generation at the formats this build writes, or null.
    private static string? CurrentGeneration() =>
        CheckpointCorpus.Revisions(CorpusRoot, CheckpointCorpus.CurrentFormats()).LastOrDefault();

    /// <summary>
    /// A change to a plan and to no format gets a revision beside the generation it replaces; a
    /// generation whose fingerprints did not move is not written again, whatever its revision.
    /// </summary>
    [Fact]
    public async Task ARevision_IsWritten_OnlyWhenTheFingerprintsMoved()
    {
        var root = Path.Combine(Path.GetTempPath(), "dbspnet-corpus-" + Guid.NewGuid().ToString("N"));
        try
        {
            var name = CheckpointCorpus.GenerationName(CheckpointCorpus.CurrentFormats());
            CopyDirectory(Path.Combine(CorpusRoot, CurrentGeneration()!), Path.Combine(root, name));
            await Assert.ThrowsAsync<InvalidOperationException>(() => CheckpointCorpus.WriteRevisionAsync(root, force: false, TextWriter.Null));

            var fs = new LocalTableFileSystem(Path.Combine(root, name, "serial-runs"));
            var manifest = await SnapshotManifest.ReadAsync(fs, "snap-6/manifest.json");
            await (manifest with { PlanFingerprint = "another plan" }).WriteAsync(fs, "snap-6/manifest.json");
            var old = Contents(Path.Combine(root, name));

            var log = new StringWriter();
            Assert.Equal(Path.Combine(root, name + ".2"), await CheckpointCorpus.WriteRevisionAsync(root, force: false, log));
            Assert.Contains("serial-runs/snap-6/manifest.json", log.ToString(), StringComparison.Ordinal);
            Assert.Equal([name, name + ".2"], CheckpointCorpus.Revisions(root, CheckpointCorpus.CurrentFormats()));
            Assert.Equal(name + ".2", GenerationFile.Load(Path.Combine(root, name + ".2")).Generation);
            Assert.Equal(old, Contents(Path.Combine(root, name)));

            await Assert.ThrowsAsync<InvalidOperationException>(() => CheckpointCorpus.WriteRevisionAsync(root, force: false, TextWriter.Null));
            Assert.Equal(Path.Combine(root, name + ".2"), await CheckpointCorpus.WriteRevisionAsync(root, force: true, TextWriter.Null));
            Assert.Equal(old, Contents(Path.Combine(root, name)));
        }
        finally
        {
            if (Directory.Exists(root))
            {
                Directory.Delete(root, recursive: true);
            }
        }
    }

    private static SortedDictionary<string, string> Contents(string dir) => new(
        Directory.GetFiles(dir, "*", SearchOption.AllDirectories).ToDictionary(f => f, f => Convert.ToHexString(File.ReadAllBytes(f))),
        StringComparer.Ordinal);

    [Fact]
    public void EveryGeneration_IsNamedByItsFormats_AndHoldsEveryEntryOfItsRecipe()
    {
        var gens = GenerationDirs();
        Assert.NotEmpty(gens);
        foreach (var dir in gens)
        {
            var gen = GenerationFile.Load(dir);
            Assert.Equal(Path.GetFileName(dir), gen.Generation);
            Assert.Contains(gen.Generation, CheckpointCorpus.Revisions(CorpusRoot, gen.Formats)); // its formats' name, or a revision after it
            Assert.Equal(CheckpointCorpus.Recipe, gen.Recipe); // a recipe 2 would keep recipe 1 beside it
            Assert.Equal(CheckpointCorpus.CurrentFormats().Keys, gen.Formats.Keys);
            Assert.Equal(
                CheckpointCorpus.Entries.Select(e => e.Name).Order(StringComparer.Ordinal),
                Directory.GetDirectories(dir).Select(Path.GetFileName).Order(StringComparer.Ordinal));
        }

        // The policy's floor (docs/persistence.md, "Format compatibility"): until the first tagged
        // release, each format is read at the version this build writes. After it, add the one before.
        foreach (var (format, version) in CheckpointCorpus.CurrentFormats())
        {
            Assert.True(CheckpointCorpus.Reads(format, version), $"this build does not read {format} {version}, which it writes");
        }
    }

    // ---------------------------------------------------------------- determinism

    [Theory]
    [MemberData(nameof(RecipeEntries))]
    public async Task WritingAnEntry_IsDeterministic(string name)
    {
        var entry = CheckpointCorpus.Entries.Single(e => e.Name == name);
        var first = await CheckpointCorpus.WriteEntryAsync(entry);
        var second = await CheckpointCorpus.WriteEntryAsync(entry);
        Assert.Equal(first.Keys, second.Keys);
        foreach (var (path, bytes) in first)
        {
            Assert.True(bytes.AsSpan().SequenceEqual(second[path]), $"{name}: '{path}' differs between two writes");
        }
    }

    // ---------------------------------------------------------------- restore or refuse

    [Theory]
    [MemberData(nameof(CorpusEntries))]
    public async Task ACorpusEntry_RestoresAndContinues_OrIsRefused(string generation, string name)
    {
        var gen = GenerationFile.Load(Path.Combine(CorpusRoot, generation));
        var entry = CheckpointCorpus.Entries.Single(e => e.Name == name);
        var source = Path.Combine(CorpusRoot, generation, name);
        var copy = Path.Combine(Path.GetTempPath(), "dbspnet-corpus-" + Guid.NewGuid().ToString("N"));
        try
        {
            CopyDirectory(source, copy);
            var stores = entry.Kind == "wal"
                ? new[] { Path.Combine(copy, CheckpointCorpus.WalDir), Path.Combine(copy, CheckpointCorpus.WalSnapshotDir) }
                : [copy];
            foreach (var store in stores)
            {
                var unread = Unread(gen, store);
                foreach (var quick in new[] { false, true })
                {
                    var text = new StringWriter();
                    string[] args = quick ? [store, "--quick"] : [store];
                    var code = await DbspNet.Server.VerifyCommand.RunAsync(args, text);
                    Assert.True(
                        unread.Count == 0 ? code == 0 : code == 1,
                        $"{generation}/{name}: verify {string.Join(' ', args[1..])} of a store with {Describe(unread)} exited {code}:\n{text}");
                }
            }

            var unreadFormats = Unread(gen, copy);
            if (unreadFormats.Count == 0 && generation != CurrentGeneration()
                && await CheckpointCorpus.MovedFingerprintsAsync(entry, source) is { Count: > 0 } moved)
            {
                // Its bytes are read, but it is the state of a plan this build no longer makes. Either the
                // restore says so, or it takes the state (IFingerprintAlias) and must match the oracle.
                var e = await Record.ExceptionAsync(() => RestoreAndContinueAsync(entry, copy));
                Assert.True(
                    e is null || Refusal(e) is { } r && r.Message.Contains("fingerprint mismatch", StringComparison.Ordinal),
                    $"{generation}/{name}: expected a restore or a refusal of its fingerprints ({string.Join(", ", moved)}), got {e}");
                output.WriteLine($"{generation}/{name}: {(e is null ? "restored under other fingerprints" : "refused: " + Refusal(e)!.Message)}");
            }
            else if (unreadFormats.Count == 0)
            {
                await RestoreAndContinueAsync(entry, copy);
                if (entry.Workers > 1)
                {
                    // Re-shard the same entry to another worker count, then restore and continue there.
                    Directory.Delete(copy, recursive: true);
                    CopyDirectory(source, copy);
                    await RestoreAndContinueAsync(entry, copy, restoreWorkers: 2);
                }

                output.WriteLine($"{generation}/{name}: verified, restored, continued to the oracle");
            }
            else
            {
                // A refusal may come after part of the store is loaded (a WAL's or a journal's version is
                // checked after the snapshot it starts from): the deploy fails either way, and the
                // program never runs on that state.
                var e = await Record.ExceptionAsync(() => RestoreAndContinueAsync(entry, copy));
                var refusal = Refusal(e);
                Assert.True(refusal is not null, $"{generation}/{name}: with {Describe(unreadFormats)}, expected a refusal, got {(e is null ? "a restore" : e.ToString())}");
                Assert.Contains(CheckpointCorpus.RefusalText, refusal!.Message, StringComparison.Ordinal);
                output.WriteLine($"{generation}/{name}: refused ({Describe(unreadFormats)}): {refusal.Message}");
            }
        }
        finally
        {
            if (Directory.Exists(copy))
            {
                Directory.Delete(copy, recursive: true);
            }
        }
    }

    /// <summary>
    /// Every versioned file of every generation, read by its own format's reader and version check,
    /// as a store holding only that file would read it (a journal-only or a WAL-only store has no
    /// pointer; a restore of a whole store stops at the first file it refuses, so the other formats'
    /// checks would not see old bytes there). A file whose version this build reads must be read; one
    /// whose version it does not must be refused for its version, not read as damage. Between them,
    /// each generation's entries must reach every format.
    /// </summary>
    [Fact]
    public async Task EveryVersionedFile_IsReadOrRefused_ByItsOwnFormatsReader()
    {
        foreach (var genDir in GenerationDirs())
        {
            var gen = GenerationFile.Load(genDir);
            var reached = new SortedSet<string>(StringComparer.Ordinal);
            foreach (var root in Directory.GetDirectories(genDir).Order(StringComparer.Ordinal))
            {
                foreach (var (path, format, read) in VersionedFiles(root))
                {
                    var what = $"{gen.Generation}/{Path.GetFileName(root)}: '{path}' ({format} {(format == "pointer" ? string.Empty : gen.Formats[format])})";
                    var e = await Record.ExceptionAsync(read);
                    if (IsRead(gen, format))
                    {
                        Assert.True(e is null, $"{what} is a version this build reads, but reading it threw: {e}");
                    }
                    else
                    {
                        var refusal = Refusal(e);
                        Assert.True(refusal is not null, $"{what} was not refused for its version: {(e is null ? "it was read" : e.ToString())}");
                        Assert.Contains(CheckpointCorpus.RefusalText, refusal!.Message, StringComparison.Ordinal);
                    }

                    reached.Add(format);
                }
            }

            output.WriteLine($"{gen.Generation}: every versioned file read or refused by its own reader: {string.Join(", ", reached)}");
            Assert.Equal([.. gen.Formats.Keys.Append("pointer").Order(StringComparer.Ordinal)], reached);
        }
    }

    /// <summary>
    /// Version 8 recorded neither the build nor the query, so its refusal says what may be wrong with
    /// the state and not only that the version is old (issue #105).
    /// </summary>
    [Fact]
    public async Task AVersion8Snapshot_IsRefused_SayingWhatItsRowsMayHoldWrong()
    {
        var store = new LocalTableFileSystem(Path.Combine(CorpusRoot, "m8-p4-r6-b3-j2-w3", "serial-runs"));
        using var stamp = EngineStamp.Use(CheckpointCorpus.Stamp);
        var e = await Assert.ThrowsAsync<InvalidDataException>(
            async () => await Snapshot.ReadAsync(CheckpointCorpus.Mixed.Compile().Circuit, store));
        foreach (var part in new[]
                 {
                     "schema version 8", "FULL JOIN (#97)", "correlated scalar subqueries with no matching row (#98)", "NOT IN, IN or EXISTS subquery (#99)", "COUNT(i / z) (#102)",
                     "did not notice a changed predicate, projection or constant", CheckpointCorpus.RefusalText,
                 })
        {
            Assert.Contains(part, e.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// A sealed file whose damage falls on its version field, making it read as an older version, is
    /// damage (a CorruptStateException), not a refusal for its age: only a file without a seal line
    /// predates content checksums. One flipped bit in each sealed format's version.
    /// </summary>
    [Fact]
    public async Task ASealedFile_WithADamagedVersion_IsDamage_NotOld()
    {
        var current = CheckpointCorpus.GenerationName(CheckpointCorpus.CurrentFormats());
        var probed = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var source in Directory.GetDirectories(Path.Combine(CorpusRoot, current)).Order(StringComparer.Ordinal))
        {
            foreach (var (path, format, _) in VersionedFiles(source))
            {
                if (format is "pointer" or "run_file" || !probed.Add(format))
                {
                    continue; // the pointer has no version field; a run's is covered by its block checksums
                }

                var copy = Path.Combine(Path.GetTempPath(), "dbspnet-corpus-" + Guid.NewGuid().ToString("N"));
                try
                {
                    CopyDirectory(source, copy);
                    var file = Path.Combine(copy, path.Replace('/', Path.DirectorySeparatorChar));
                    var bytes = await File.ReadAllBytesAsync(file);
                    await File.WriteAllBytesAsync(file, OlderVersion(format, bytes));
                    var (_, _, read) = VersionedFiles(copy).Single(f => f.Path == path);
                    var e = await Record.ExceptionAsync(read);
                    Assert.True(
                        e is CorruptStateException,
                        $"'{path}' ({format}) with its version lowered by one bit: expected a CorruptStateException, got {(e is null ? "a read" : e.ToString())}");
                }
                finally
                {
                    if (Directory.Exists(copy))
                    {
                        Directory.Delete(copy, recursive: true);
                    }
                }
            }
        }

        Assert.Equal(["block_set", "journal", "parallel_manifest", "snapshot_manifest", "wal_manifest"], probed);
    }

    // bytes with one bit of its version field flipped, so it reads as an older version.
    private static byte[] OlderVersion(string format, byte[] bytes)
    {
        var copy = (byte[])bytes.Clone();
        if (format == "block_set")
        {
            copy[4] ^= (byte)(copy[4] & -copy[4]); // little-endian int32 after the magic
            return copy;
        }

        var key = format == "journal" ? "\"version\":"u8.ToArray() : "\"schema_version\":"u8.ToArray();
        var at = copy.AsSpan().IndexOf(key);
        Assert.True(at >= 0, $"no version field in a {format}");
        at += key.Length;
        while (copy[at] == (byte)' ')
        {
            at++;
        }

        var end = at;
        while (char.IsAsciiDigit((char)copy[end]))
        {
            end++;
        }

        // The first flip that leaves an older version the field could hold: 9 to 8, or 10 to "1 " (a '0' is one
        // bit from a space). Not 10 to 00, which is no JSON number.
        var version = int.Parse(copy.AsSpan(at, end - at), CultureInfo.InvariantCulture);
        for (var i = end - 1; i >= at; i--)
        {
            for (var bit = 1; bit < 256; bit <<= 1)
            {
                copy[i] ^= (byte)bit;
                var text = System.Text.Encoding.Latin1.GetString(copy, at, end - at).TrimEnd(' ');
                if ((text == "0" || (text.Length > 0 && text[0] != '0')) && text.All(char.IsAsciiDigit)
                    && int.Parse(text, CultureInfo.InvariantCulture) < version)
                {
                    return copy;
                }

                copy[i] ^= (byte)bit;
            }
        }

        throw new InvalidOperationException($"no one-bit flip makes a {format}'s version {version} older");
    }

    // Whether this build reads a format of this generation.
    private static bool IsRead(GenerationFile gen, string format) =>
        format == "pointer" ? CheckpointCorpus.ReadsPointer(gen.Formats) : CheckpointCorpus.Reads(format, gen.Formats[format]);

    // The formats of the store at root (its versioned files' formats) that this build does not read.
    private static SortedSet<string> Unread(GenerationFile gen, string root) =>
        new(VersionedFiles(root).Select(f => f.Format).Where(f => !IsRead(gen, f)), StringComparer.Ordinal);

    private static string Describe(SortedSet<string> unread) =>
        unread.Count == 0 ? "every format read" : "unread formats " + string.Join(", ", unread);

    /// <summary>
    /// The files under <paramref name="root"/> with a version of their own (and the pointer, which is
    /// refused when unsealed), each with its format and a read through that format's reader and version
    /// check, as production restores it. Op files, runs.txt and WAL segments have no version of their
    /// own: their manifest checks them.
    /// </summary>
    private static IEnumerable<(string Path, string Format, Func<Task> Read)> VersionedFiles(string root)
    {
        var fs = new LocalTableFileSystem(root);
        foreach (var file in Directory.GetFiles(root, "*", SearchOption.AllDirectories).Order(StringComparer.Ordinal))
        {
            var path = Path.GetRelativePath(root, file).Replace(Path.DirectorySeparatorChar, '/');
            var leaf = path[(path.LastIndexOf('/') + 1)..];
            var dir = path.Contains('/', StringComparison.Ordinal) ? path[..path.LastIndexOf('/')] : string.Empty;
            (string Format, Func<Task> Read)? probe = (path, leaf) switch
            {
                (_, "current.txt") => ("pointer", async () => await Snapshot.TryReadPointerAsync(new LocalTableFileSystem(Path.Combine(root, dir)), default)),
                (_, ParallelSnapshot.ParallelManifestFile) => ("parallel_manifest", async () => (await ParallelSnapshotManifest.ReadAsync(fs, path)).EnsureSchemaVersion(path)),
                (_, "manifest.json") when path.EndsWith("wal/manifest.json", StringComparison.Ordinal) || path == "manifest.json" =>
                    ("wal_manifest", async () => (await WalManifest.ReadAsync(fs, path)).EnsureSchemaVersion()),
                (_, Snapshot.ManifestFile) => ("snapshot_manifest", async () => (await SnapshotManifest.ReadAsync(fs, path)).EnsureSchemaVersion()),
                _ when path.StartsWith("journal/", StringComparison.Ordinal) =>
                    ("journal", async () => await new TickJournal(fs).ReadAfterAsync(long.Parse(leaf[..leaf.IndexOf('-', StringComparison.Ordinal)], System.Globalization.CultureInfo.InvariantCulture) - 1)),
                _ when path.Contains("runs/", StringComparison.Ordinal) && leaf.EndsWith(".manifest", StringComparison.Ordinal) =>
                    ("block_set", async () => BlockedTraceCheckpoint.ParseBlockSet(path, await fs.ReadAllBytesAsync(path))),
                _ when path.Contains("runs/", StringComparison.Ordinal) => ("run_file", async () => await (await RunReader.OpenForVerifyAsync(fs, path, default)).DisposeAsync()),
                _ => null,
            };

            if (probe is { } p)
            {
                yield return (path, p.Format, p.Read);
            }
        }
    }

    // The InvalidDataException behind e (a worker's, a task's), but not a CorruptStateException:
    // an old store is refused for its version, never read as damage.
    private static InvalidDataException? Refusal(Exception? e)
    {
        for (; e is not null; e = e.InnerException)
        {
            if (e is InvalidDataException ide)
            {
                return ide;
            }

            if (e is CorruptStateException)
            {
                return null;
            }

            if (e is AggregateException a)
            {
                return a.InnerExceptions.Select(Refusal).FirstOrDefault(x => x is not null);
            }
        }

        return null;
    }

    private static void CopyDirectory(string from, string to)
    {
        foreach (var file in Directory.GetFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }
    }

    // Restore the store at dir (a local copy: lazy restore reads its files in place) and run the
    // recipe's remaining ticks, comparing each with the oracle. Throws what the restore threw.
    private static async Task RestoreAndContinueAsync(CorpusEntry entry, string dir, int? restoreWorkers = null)
    {
        using var stamp = EngineStamp.Use(CheckpointCorpus.Stamp);
        BlockCache.Clear(); // nothing an earlier test read may stand in for a block of this store
        switch (entry.Kind)
        {
            case "snapshot" or "incremental" when entry.Workers == 1:
            {
                var recipe = CheckpointCorpus.ProgramNamed(entry.Program);
                var oracle = recipe.Oracle();
                var store = new SnapshotCheckpointStore(new LocalTableFileSystem(dir));
                var p = recipe.Compile();
                var restored = Restored(await store.TryRestoreAsync(p.Circuit, default));
                Assert.Equal(recipe.Before, restored);
                Assert.Equal(oracle[recipe.Before - 1], recipe.Digest(v => p.Outputs[v].CurrentView));
                for (var t = recipe.Before; t < recipe.Total; t++)
                {
                    recipe.Push(n => p.Table(n), t);
                    p.Step();
                    Assert.Equal(oracle[t], recipe.Digest(v => p.Outputs[v].CurrentView));
                }

                break;
            }

            case "snapshot":
            {
                var recipe = CheckpointCorpus.ProgramNamed(entry.Program);
                var oracle = recipe.Oracle();
                var store = new SnapshotCheckpointStore(new LocalTableFileSystem(dir));
                using var p = recipe.CompileParallel(restoreWorkers ?? entry.Workers);
                if (restoreWorkers is { } w && w != entry.Workers)
                {
                    Assert.Equal(entry.Workers, await store.ReshardAsync(p, default));
                }

                var restored = Restored(await store.TryRestoreAsync(p.Circuit, default));
                Assert.Equal(recipe.Before, restored);
                Assert.Equal(oracle[recipe.Before - 1], recipe.Digest(v => p.Outputs[v].CurrentView));
                for (var t = recipe.Before; t < recipe.Total; t++)
                {
                    recipe.Push(n => p.Table(n), t);
                    p.Step();
                    Assert.Equal(oracle[t], recipe.Digest(v => p.Outputs[v].CurrentView));
                }

                break;
            }

            case "journal":
            {
                var oracle = await CheckpointCorpus.JournalOracleAsync();
                var feed = new CheckpointCorpus.JournalFeed(CheckpointCorpus.JournalBefore);
                var p = CheckpointCorpus.CompileJournal();
                var store = new SnapshotCheckpointStore(new LocalTableFileSystem(dir));
                var r = await ProgramRunner.CreateAsync(p, feed.Connectors(), CheckpointCorpus.JournalOutputs(), store, CheckpointCorpus.JournalPolicy);
                var tick = await r.RestoreAsync();
                Assert.Equal(oracle[CheckpointCorpus.JournalBefore - 1].Tick, tick);
                Assert.Equal(oracle[CheckpointCorpus.JournalBefore - 1].Digest, CheckpointCorpus.JournalDigest(p));
                for (var i = CheckpointCorpus.JournalBefore; i < CheckpointCorpus.JournalTotal; i++)
                {
                    feed.Reveal(i);
                    await r.RunBatchAsync();
                    Assert.Equal(oracle[i].Tick, p.Circuit.TickCount);
                    Assert.Equal(oracle[i].Digest, CheckpointCorpus.JournalDigest(p));
                }

                break;
            }

            case "wal":
            {
                var recipe = CheckpointCorpus.ProgramNamed(entry.Program);
                var oracle = recipe.Oracle();
                var p = recipe.Compile();
                var wal = await WalRecorder.CreateAsync(
                    p, new LocalTableFileSystem(Path.Combine(dir, CheckpointCorpus.WalDir)), new LocalTableFileSystem(Path.Combine(dir, CheckpointCorpus.WalSnapshotDir)));
                await using (wal)
                {
                    Assert.Equal(recipe.Before, p.Circuit.TickCount);
                    Assert.Equal(oracle[recipe.Before - 1], recipe.Digest(v => p.Outputs[v].CurrentView));
                    for (var t = recipe.Before; t < recipe.Total; t++)
                    {
                        recipe.Push(n => p.Table(n), t);
                        await wal.StepAsync();
                        Assert.Equal(oracle[t], recipe.Digest(v => p.Outputs[v].CurrentView));
                    }
                }

                break;
            }

            default:
                throw new ArgumentException("no entry kind " + entry.Kind, nameof(entry));
        }
    }

    private static long Restored(CheckpointState? state) =>
        state?.Tick ?? throw new InvalidOperationException("nothing restored");
}
