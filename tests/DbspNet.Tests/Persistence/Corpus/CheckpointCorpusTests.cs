// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Format compatibility (docs/persistence.md, "Format compatibility"; docs/design-robustness.md,
// Phase 2). Required, for every entry of every generation in tests/checkpoint-corpus/:
//   1. a generation this build reads: the entry passes `DbspNet.Server verify` (full and --quick),
//      restores with the current code, and the ticks after it match an uninterrupted run (the
//      oracle); a parallel entry also re-shards to another worker count and does the same;
//   2. a generation this build no longer reads: the restore is refused with an InvalidDataException
//      saying why (generation.json's refusal text), before any tick is restored, and verify flags it;
//   3. the guard: a generation exists for exactly the formats this build writes, so a format version
//      cannot move past the corpus without a new generation (scripts/regen-checkpoint-corpus.sh);
//   4. writing the corpus is deterministic: the same recipe writes the same bytes.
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
        var dir = Path.Combine(CorpusRoot, name);
        Assert.True(
            Directory.Exists(dir),
            $"this build writes formats {name}, which the checkpoint corpus has no generation for. A persisted " +
            "format's version moved: run scripts/regen-checkpoint-corpus.sh to add the generation, and retire the " +
            "one it replaces in its generation.json (read: false, the refusal text) as docs/persistence.md, " +
            "\"Format compatibility\", says.");
        var gen = GenerationFile.Load(dir);
        Assert.Equal(current, gen.Formats);
        Assert.True(gen.Read, $"{name} is what this build writes, so it must be read");
        Assert.Equal(CheckpointCorpus.Recipe, gen.Recipe);
    }

    [Fact]
    public void EveryGeneration_IsNamedByItsFormats_AndHoldsEveryEntryOfItsRecipe()
    {
        var gens = GenerationDirs();
        Assert.NotEmpty(gens);
        foreach (var dir in gens)
        {
            var gen = GenerationFile.Load(dir);
            Assert.Equal(Path.GetFileName(dir), gen.Generation);
            Assert.Equal(gen.Generation, CheckpointCorpus.GenerationName(gen.Formats));
            Assert.Equal(CheckpointCorpus.Recipe, gen.Recipe); // a recipe 2 would keep recipe 1 beside it
            Assert.True(gen.Read || !string.IsNullOrWhiteSpace(gen.Refusal), $"{gen.Generation}: a generation not read names the refusal it expects");
            Assert.Equal(
                CheckpointCorpus.Entries.Select(e => e.Name).Order(StringComparer.Ordinal),
                Directory.GetDirectories(dir).Select(Path.GetFileName).Order(StringComparer.Ordinal));
        }

        // Every generation this build reads is the one it writes: until the first tagged release the
        // policy is to read the current generation only (docs/persistence.md, "Format compatibility").
        var current = CheckpointCorpus.GenerationName(CheckpointCorpus.CurrentFormats());
        Assert.Equal([current], gens.Select(GenerationFile.Load).Where(g => g.Read).Select(g => g.Generation));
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
                foreach (var quick in new[] { false, true })
                {
                    var text = new StringWriter();
                    string[] args = quick ? [store, "--quick"] : [store];
                    var code = await DbspNet.Server.VerifyCommand.RunAsync(args, text);
                    Assert.True(gen.Read ? code == 0 : code == 1, $"{generation}/{name}: verify {string.Join(' ', args[1..])} exited {code}:\n{text}");
                }
            }

            if (gen.Read)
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
                var e = await Record.ExceptionAsync(() => RestoreAndContinueAsync(entry, copy));
                var refusal = Refusal(e);
                Assert.True(refusal is not null, $"{generation}/{name}: expected a refusal, got {(e is null ? "a restore" : e.ToString())}");
                Assert.Contains(gen.Refusal!, refusal!.Message, StringComparison.Ordinal);
                output.WriteLine($"{generation}/{name}: refused: {refusal.Message}");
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
    /// A restore of an old store stops at the first file it reads (the pointer, usually), so the other
    /// formats' version checks never see old bytes there. This reads every versioned file of each
    /// refused generation with its own format's reader, as a store holding only that file would (a
    /// journal-only or a WAL-only store has no pointer), and each must be refused for its version, not
    /// read as damage. Between them the entries must reach every format.
    /// </summary>
    [Fact]
    public async Task ARefusedGeneration_IsRefusedByEveryFormatsOwnReader()
    {
        foreach (var genDir in GenerationDirs().Where(g => !GenerationFile.Load(g).Read))
        {
            var gen = GenerationFile.Load(genDir);
            var reached = new SortedSet<string>(StringComparer.Ordinal);
            foreach (var root in Directory.GetDirectories(genDir).Order(StringComparer.Ordinal))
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
                        (_, ParallelSnapshot.ParallelManifestFile) => ("parallel_manifest", async () => await ParallelSnapshotManifest.ReadAsync(fs, path)),
                        ("wal/manifest.json", _) => ("wal_manifest", async () => await WalManifest.ReadAsync(fs, path)),
                        (_, Snapshot.ManifestFile) => ("snapshot_manifest", async () => await SnapshotManifest.ReadAsync(fs, path)),
                        _ when path.StartsWith("journal/", StringComparison.Ordinal) => ("journal", async () => await new TickJournal(fs).ReadAfterAsync(0)),
                        _ when path.Contains("runs/", StringComparison.Ordinal) && leaf.EndsWith(".manifest", StringComparison.Ordinal) =>
                            ("block_set", async () => BlockedTraceCheckpoint.ParseBlockSet(path, await fs.ReadAllBytesAsync(path))),
                        _ when path.Contains("runs/", StringComparison.Ordinal) => ("run_file", async () => await (await RunReader.OpenForVerifyAsync(fs, path, default)).DisposeAsync()),
                        _ => null, // an op file, runs.txt or a WAL segment: no version of its own, checked through its manifest
                    };

                    if (probe is not { } p)
                    {
                        continue;
                    }

                    var what = $"{gen.Generation}/{Path.GetFileName(root)}: '{path}' ({p.Format})";
                    var e = await Record.ExceptionAsync(p.Read);
                    var refusal = Refusal(e);
                    Assert.True(refusal is not null, $"{what} was not refused for its version: {(e is null ? "it was read" : e.ToString())}");
                    Assert.Contains(gen.Refusal!, refusal!.Message, StringComparison.Ordinal);
                    reached.Add(p.Format);
                }
            }

            output.WriteLine($"{gen.Generation}: every versioned file refused by its own reader: {string.Join(", ", reached)}");
            Assert.Equal([.. gen.Formats.Keys.Append("pointer").Order(StringComparer.Ordinal)], reached);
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
        BlockCache.Clear(); // nothing an earlier test read may stand in for a block of this store
        switch (entry.Kind)
        {
            case "snapshot" or "incremental" when entry.Workers == 1:
            {
                var recipe = CheckpointCorpus.ProgramNamed(entry.Program);
                var oracle = recipe.Oracle();
                var store = new SnapshotCheckpointStore(new LocalTableFileSystem(dir));
                var p = recipe.Compile();
                var restored = await RestoreOrRefuseAsync(p.Circuit, () => store.TryRestoreAsync(p.Circuit, default));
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

                var restored = await RestoreOrRefuseAsync(p.Circuit.TickCount, () => store.TryRestoreAsync(p.Circuit, default), () => p.Circuit.TickCount);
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
                var tick = await RestoreOrRefuseAsync(p.Circuit, async () => await r.RestoreAsync());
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
                var wal = await RestoreOrRefuseAsync(p.Circuit, async () => await WalRecorder.CreateAsync(
                    p, new LocalTableFileSystem(Path.Combine(dir, CheckpointCorpus.WalDir)), new LocalTableFileSystem(Path.Combine(dir, CheckpointCorpus.WalSnapshotDir))));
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

    // Run a restore; if it throws, no tick may have been restored first (a refusal comes before state).
    private static Task<T> RestoreOrRefuseAsync<T>(Core.Circuit.RootCircuit circuit, Func<Task<T>> restore) =>
        RestoreOrRefuseAsync(circuit.TickCount, restore, () => circuit.TickCount);

    private static Task<long> RestoreOrRefuseAsync(Core.Circuit.RootCircuit circuit, Func<ValueTask<CheckpointState?>> restore) =>
        RestoreOrRefuseAsync(circuit.TickCount, async () => (await restore())?.Tick ?? throw new InvalidOperationException("nothing restored"), () => circuit.TickCount);

    private static Task<long> RestoreOrRefuseAsync(long before, Func<ValueTask<CheckpointState?>> restore, Func<long> tick) =>
        RestoreOrRefuseAsync(before, async () => (await restore())?.Tick ?? throw new InvalidOperationException("nothing restored"), tick);

    private static async Task<T> RestoreOrRefuseAsync<T>(long before, Func<Task<T>> restore, Func<long> tick)
    {
        try
        {
            return await restore();
        }
        catch (Exception e) when (Refusal(e) is not null)
        {
            Assert.True(before == tick(), string.Create(CultureInfo.InvariantCulture, $"the restore was refused after restoring tick {tick()}: {e.Message}"));
            throw;
        }
    }
}
