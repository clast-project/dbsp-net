// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Content checksums (docs/design-robustness.md, Phase 2; docs/persistence.md "Content checksums").
// Required: a corrupted byte anywhere in a checkpoint or a spill is detected, not read.
//   1. The sweep: real checkpoints (serial, parallel; runs and stream layouts; restore and reshard),
//      one bit flipped per trial anywhere in any file. Offline verify flags every flip. A restore
//      followed by more ticks either fails with a CorruptStateException naming the flipped file, or
//      (a block the remaining ticks never read, which verify did flag) matches the uncorrupted run.
//      Anything else (another exception, a wrong answer) fails the test.
//   2. Spill: a flipped bit in a spill file fails the step that reads it (or a later checkpoint),
//      as a CorruptStateException naming the file; the process carries on.
//   3. verify: a clean checkpoint is OK; a missing, an unlisted or a damaged file is named; the
//      server's `verify` subcommand exits 0, 1 or 2.
using System.Globalization;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Configuration;
using DbspNet.Core.IO;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.IO.Local;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using Xunit;
using Xunit.Abstractions;

namespace DbspNet.Tests.Persistence;

[Collection(nameof(BlockedCheckpointTests))] // sets the process-wide cache budget and spiller
[Trait("Category", "Corruption")]
public class ChecksumCorruptionTests(ITestOutputHelper output)
{
    /// <summary>Flips per configuration on a PR run; the nightly sets <c>DBSPNET_CORRUPTION_FLIPS</c>.</summary>
    internal const int PrFlips = 150;

    private static readonly string[] Sql =
    [
        "CREATE TABLE a (k INT NOT NULL, s VARCHAR, x BIGINT)",
        "CREATE TABLE b (k INT NOT NULL, t VARCHAR)",
        "CREATE VIEW j AS SELECT a.k, a.s, a.x, b.t FROM a JOIN b ON a.k = b.k",
        "CREATE VIEW g AS SELECT k, COUNT(*) AS n, SUM(x) AS sx, MAX(s) AS ms FROM a GROUP BY k",
        "CREATE VIEW d AS SELECT DISTINCT t FROM b",
        "CREATE VIEW top AS SELECT k, x FROM a ORDER BY x DESC, k LIMIT 5",
    ];

    private static readonly HashSet<string> Views = new(["j", "g", "d", "top"], StringComparer.Ordinal);

    private const int Before = 6;
    private const int After = 4;

    private static CompiledProgram Compile()
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 16, blockEntries: 64);
        return SqlProgram.Compile(Sql, Views, ArrowSqlSnapshotCodecs.Instance);
    }

    private static ParallelCompiledProgram CompileParallel(int workers)
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 16, blockEntries: 64);
        Assert.True(SqlProgram.TryCompileParallel(Sql, Views, workers, out var p, ArrowSqlSnapshotCodecs.Instance));
        return p!;
    }

    // Key 0 is a giant group in the first ticks (a run of many blocks); later ticks insert and delete around it.
    private static void Push(Func<string, dynamic> table, int tick)
    {
        var rng = new Random(tick);
        for (var i = 0; i < (tick < 3 ? 300 : 40); i++)
        {
            var giant = tick < 3;
            table("a").Insert(giant ? 0 : rng.Next(1, 12), (giant ? new string('g', 60) : "s") + tick + "-" + i, (long)rng.Next(100));
        }

        if (tick > 0)
        {
            var old = new Random(tick - 1);
            for (var i = 0; i < 6; i++)
            {
                var giant = tick - 1 < 3;
                table("a").Delete(giant ? 0 : old.Next(1, 12), (giant ? new string('g', 60) : "s") + (tick - 1) + "-" + i, (long)old.Next(100));
            }
        }

        table("b").Insert(rng.Next(0, 12), "t" + rng.Next(3));
        if (tick == 0)
        {
            table("b").Insert(0, "giant");
        }
    }

    private static string Digest(Func<string, ZSet<StructuralRow, Z64>> view) =>
        string.Join(
            "\n",
            Views.Order(StringComparer.Ordinal).Select(v => v + ": " + string.Join("; ", view(v)
                .Select(e => string.Join("|", Enumerable.Range(0, e.Key.Count).Select(i => FormattableString.Invariant($"{e.Key[i]}"))) + "#" + e.Value.Value)
                .Order(StringComparer.Ordinal))));

    /// <summary>One configuration of the sweep: how the checkpoint is written and how it is restored.</summary>
    public sealed record Config(string Name, bool Runs, int Workers, int RestoreWorkers, bool Raw = false)
    {
        public override string ToString() => Name;
    }

    public static TheoryData<string> Configs() => new(AllConfigs.Select(c => c.Name));

    private static readonly Config[] AllConfigs =
    [
        new("serial-runs", Runs: true, Workers: 1, RestoreWorkers: 1),
        new("serial-stream", Runs: false, Workers: 1, RestoreWorkers: 1),
        new("serial-runs-uncompressed", Runs: true, Workers: 1, RestoreWorkers: 1, Raw: true),
        new("parallel-runs", Runs: true, Workers: 3, RestoreWorkers: 3),
        new("parallel-stream", Runs: false, Workers: 3, RestoreWorkers: 3),
        new("reshard-runs", Runs: true, Workers: 3, RestoreWorkers: 2),
        new("reshard-stream", Runs: false, Workers: 2, RestoreWorkers: 4),
    ];

    private static Config Named(string name) => AllConfigs.Single(x => x.Name == name);

    // The checkpoint's files, and the digests after each later tick of the uninterrupted run.
    private static async Task<(Dictionary<string, byte[]> Files, List<string> Expected)> CheckpointAsync(Config c)
    {
        var fs = new InMemoryTableFileSystem();
        var store = new SnapshotCheckpointStore(fs);
        var expected = new List<string>();
        if (c.Workers == 1)
        {
            var p = Compile();
            for (var t = 0; t < Before; t++)
            {
                Push(n => p.Table(n), t);
                p.Step();
            }

            using (StateLayout.Use(c.Runs))
            using (c.Raw ? BlockCompression.Use(BlockCodec.None) : null)
            {
                await store.SaveAsync(p.Circuit, [], default);
            }

            for (var t = Before; t < Before + After; t++)
            {
                Push(n => p.Table(n), t);
                p.Step();
                expected.Add(Digest(v => p.Outputs[v].CurrentView));
            }
        }
        else
        {
            using var p = CompileParallel(c.Workers);
            for (var t = 0; t < Before; t++)
            {
                Push(n => p.Table(n), t);
                p.Step();
            }

            using (StateLayout.Use(c.Runs))
            {
                await store.SaveAsync(p.Circuit, [], default);
            }

            for (var t = Before; t < Before + After; t++)
            {
                Push(n => p.Table(n), t);
                p.Step();
                expected.Add(Digest(v => p.Outputs[v].CurrentView));
            }
        }

        var files = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        await foreach (var e in fs.ListAsync(string.Empty))
        {
            files[e.Path] = await fs.ReadAllBytesAsync(e.Path);
        }

        return (files, expected);
    }

    private static async Task<InMemoryTableFileSystem> StoreOfAsync(Dictionary<string, byte[]> files)
    {
        var fs = new InMemoryTableFileSystem();
        foreach (var (path, bytes) in files)
        {
            await fs.WriteAllBytesAsync(path, bytes.ToArray());
        }

        return fs;
    }

    // Restore from fs and run the later ticks; returns the digests (throws what the restore or a step threw).
    private static async Task<List<string>> RestoreAndRunAsync(Config c, ITableFileSystem fs, System.Runtime.CompilerServices.StrongBox<bool>? restored = null)
    {
        BlockCache.Clear(); // nothing read before may stand in for a damaged block
        var store = new SnapshotCheckpointStore(fs);
        var digests = new List<string>();
        if (c.Workers == 1)
        {
            var p = Compile();
            using (StateLayout.Use(c.Runs))
            {
                _ = await store.TryRestoreAsync(p.Circuit, default) ?? throw new InvalidOperationException("nothing restored");
            }

            restored?.Value = true;

            for (var t = Before; t < Before + After; t++)
            {
                Push(n => p.Table(n), t);
                p.Step();
                digests.Add(Digest(v => p.Outputs[v].CurrentView));
            }
        }
        else
        {
            using var p = CompileParallel(c.RestoreWorkers);
            using (StateLayout.Use(c.Runs))
            {
                await store.ReshardAsync(p, default);
                _ = await store.TryRestoreAsync(p.Circuit, default) ?? throw new InvalidOperationException("nothing restored");
            }

            restored?.Value = true;

            for (var t = Before; t < Before + After; t++)
            {
                Push(n => p.Table(n), t);
                p.Step();
                digests.Add(Digest(v => p.Outputs[v].CurrentView));
            }
        }

        return digests;
    }

    /// <summary>The CorruptStateException behind <paramref name="e"/> (a worker's, a step's), or null.</summary>
    internal static CorruptStateException? Corrupt(Exception? e)
    {
        for (; e is not null; e = e.InnerException)
        {
            if (e is CorruptStateException c)
            {
                return c;
            }

            if (e is AggregateException a)
            {
                return a.InnerExceptions.Select(Corrupt).FirstOrDefault(x => x is not null);
            }
        }

        return null;
    }

    [Theory]
    [MemberData(nameof(Configs))]
    public async Task EveryFlippedByte_IsDetected_NotRead(string config)
    {
        var c = Named(config);
        var flips = DbspNetSettings.Current.CorruptionFlips ?? PrFlips;
        var (files, expected) = await CheckpointAsync(c);

        // The clean checkpoint verifies, restores and goes on exactly.
        var clean = await CheckpointVerifier.VerifyAsync(await StoreOfAsync(files));
        Assert.True(clean.Ok, string.Join("\n", clean.Problems));
        Assert.Equal(expected, await RestoreAndRunAsync(c, await StoreOfAsync(files)));

        // The uncompressed configuration must hold uncompressed blocks (the codec override is per thread).
        var fsOf = await StoreOfAsync(files);
        var codecs = new HashSet<BlockCodec>();
        foreach (var run in files.Keys.Where(k => k.StartsWith(RunSweep.RunsPrefix, StringComparison.Ordinal)))
        {
            await using var reader = await RunReader.OpenForVerifyAsync(fsOf, run, default);
            codecs.UnionWith(reader.Blocks.Select(b => b.Codec));
        }

        if (c.Raw)
        {
            Assert.Equal([BlockCodec.None], codecs);
        }

        var paths = files.Keys.Order(StringComparer.Ordinal).ToArray();
        var total = files.Values.Sum(b => (long)b.Length);
        int detected = 0, inStep = 0, unread = 0;
        for (var i = 0; i < flips; i++)
        {
            // Half the flips pick a file (so small files are hit as often as big ones), half a byte.
            var r = new Random(i);
            string path;
            if (i % 2 == 0)
            {
                path = paths[r.Next(paths.Length)];
            }
            else
            {
                var at = r.NextInt64(total);
                path = paths.First(p => (at -= files[p].Length) < 0);
            }

            var bytes = files[path];
            if (bytes.Length == 0)
            {
                continue;
            }

            var offset = r.Next(bytes.Length);
            var bit = (byte)(1 << r.Next(8));
            var what = string.Create(CultureInfo.InvariantCulture, $"{config} flip {i}: '{path}' byte {offset} of {bytes.Length}, bit 0x{bit:x2}");
            var damaged = new Dictionary<string, byte[]>(files, StringComparer.Ordinal) { [path] = bytes.ToArray() };
            damaged[path][offset] ^= bit;

            var report = await CheckpointVerifier.VerifyAsync(await StoreOfAsync(damaged));
            Assert.False(report.Ok, $"{what}: verify found nothing");
            Assert.Contains(report.Problems, p => p.Path == path);

            List<string>? got = null;
            Exception? thrown = null;
            var restored = new System.Runtime.CompilerServices.StrongBox<bool>();
            try
            {
                got = await RestoreAndRunAsync(c, await StoreOfAsync(damaged), restored);
            }
            catch (Exception e)
            {
                thrown = e;
            }

            if (thrown is not null)
            {
                var corrupt = Corrupt(thrown) ?? throw new Xunit.Sdk.XunitException($"{what}: failed with something other than a CorruptStateException: {thrown}");
                Assert.True(corrupt.Path.EndsWith(path, StringComparison.Ordinal), $"{what}: the error names '{corrupt.Path}': {corrupt.Message}");
                Assert.InRange(corrupt.Offset, 0, bytes.Length);
                detected++;
                inStep += restored.Value ? 1 : 0;
            }
            else
            {
                // Never read: the damaged byte is in a block the later ticks did not touch (verify flagged it).
                Assert.True(expected.SequenceEqual(got!), $"{what}: a damaged checkpoint restored to a different answer");
                unread++;
            }
        }

        output.WriteLine($"{config}: {files.Count} files, {total:N0} bytes; {flips} flips: {detected} refused ({inStep} by a step after the restore), {unread} never read (verify flagged every one)");
        Assert.True(detected > 0, "no flip was refused: the sweep is not reaching the checks");

        // Under the run layout the restore is lazy: a damaged block is found by the step that reads it,
        // as that step's failure (a worker's, under parallel), not a crash elsewhere.
        if (c.Runs && c.Workers == c.RestoreWorkers && flips >= PrFlips) // a reshard reads every block up front
        {
            Assert.True(inStep > 0, "no damaged block was found by a step: the lazy reads are not checked");
        }
    }

    // ---- Spill ----

    [Fact]
    public async Task AFlippedByte_InASpillFile_FailsTheStepThatReadsIt()
    {
        var savedBudget = BlockCache.Budget;
        var savedSpiller = BlockAccess.Spiller;
        using var layout = StateLayout.Use(true);
        int detected = 0, detectedRaw = 0, unread = 0;
        try
        {
            // The twin: the same ticks, nothing spilled.
            var twin = Compile();
            var expected = new List<string>();
            for (var t = 0; t < Before + After; t++)
            {
                Push(n => twin.Table(n), t);
                twin.Step();
                expected.Add(Digest(v => twin.Outputs[v].CurrentView));
            }

            for (var trial = 0; trial < 16; trial++)
            {
                // Odd trials spill uncompressed blocks: a local file's block is read in place, by another path.
                using var codec = trial % 2 == 1 ? BlockCompression.Use(BlockCodec.None) : null;
                var dir = Path.Combine(Path.GetTempPath(), "dbspnet-spill-corrupt-" + Guid.NewGuid().ToString("N"));
                var spiller = new RunSpiller(dir, 0);
                BlockAccess.Spiller = spiller;
                BlockCache.Budget = 1; // every admitted body is evicted at once: every read goes to the file
                try
                {
                    var p = Compile();
                    for (var t = 0; t < Before; t++)
                    {
                        Push(n => p.Table(n), t);
                        p.Step();
                    }

                    // Only files a state trace holds: under forced step spilling (small blocks, spilled
                    // deltas) most files on disk are a delta's, or released and waiting for a sweep.
                    var spilled = spiller.StateFiles();
                    Assert.NotEmpty(spilled);
                    var r = new Random(trial);
                    var victim = spilled[r.Next(spilled.Length)];
                    var bytes = await File.ReadAllBytesAsync(victim);
                    var offset = r.Next(bytes.Length);
                    bytes[offset] ^= (byte)(1 << r.Next(8));

                    // Rewritten in place, behind the store: its kept read handle goes first, so the next
                    // read opens the damaged file afresh, whatever the handle shares.
                    LocalReadHandles.Invalidate(victim);
                    await File.WriteAllBytesAsync(victim, bytes);
                    BlockCache.Clear();

                    Exception? thrown = null;
                    try
                    {
                        for (var t = Before; t < Before + After; t++)
                        {
                            Push(n => p.Table(n), t);
                            p.Step();
                            Assert.Equal(expected[t], Digest(v => p.Outputs[v].CurrentView));
                        }

                        // A checkpoint reads every spilled block it copies.
                        await Snapshot.WriteAsync(p.Circuit, new InMemoryTableFileSystem(), retainCount: 1);
                    }
                    catch (Exception e) when (e is not Xunit.Sdk.XunitException)
                    {
                        thrown = e;
                    }

                    if (thrown is null)
                    {
                        unread++; // merged away before anything read it
                        continue;
                    }

                    var corrupt = Corrupt(thrown) ?? throw new Xunit.Sdk.XunitException($"trial {trial}: a damaged spill file failed with {thrown}");
                    Assert.Equal(Path.GetFileName(victim), Path.GetFileName(corrupt.Path));
                    detected++;
                    detectedRaw += trial % 2;
                }
                finally
                {
                    BlockAccess.Spiller = savedSpiller;
                    BlockCache.Clear();
                    GC.Collect();
                    GC.WaitForPendingFinalizers();
                    LocalReadHandles.InvalidateUnder(dir);
                    try
                    {
                        TestDirectory.Delete(dir);
                    }
                    catch (IOException)
                    {
                    }
                }
            }
        }
        finally
        {
            BlockAccess.Spiller = savedSpiller;
            BlockCache.Budget = savedBudget;
            BlockCache.Clear();
        }

        output.WriteLine($"spill: {detected} refused ({detectedRaw} uncompressed), {unread} merged away unread");
        Assert.True(detected > 0, "no damaged spill file was ever read");
        Assert.True(detectedRaw > 0, "no damaged uncompressed spill file was ever read");
    }

    // ---- verify ----

    [Fact]
    public async Task Verify_NamesAMissingAnUnlistedAndADamagedFile()
    {
        var (files, _) = await CheckpointAsync(Named("serial-stream")); // stream: op files in the snapshot directory
        var op = files.Keys.First(k => k.StartsWith("snap-", StringComparison.Ordinal) && k.Contains("/op-", StringComparison.Ordinal));

        var missing = new Dictionary<string, byte[]>(files, StringComparer.Ordinal);
        missing.Remove(op);
        var report = await CheckpointVerifier.VerifyAsync(await StoreOfAsync(missing));
        Assert.Contains(report.Problems, p => p.Path == op && p.Message.Contains("missing", StringComparison.Ordinal));

        // A byte appended: the recorded length's prefix still hashes right, so only the length can tell.
        var appended = new Dictionary<string, byte[]>(files, StringComparer.Ordinal) { [op] = [.. files[op], 0] };
        report = await CheckpointVerifier.VerifyAsync(await StoreOfAsync(appended));
        Assert.Contains(report.Problems, p => p.Path == op);
        Assert.False((await CheckpointVerifier.VerifyAsync(await StoreOfAsync(appended), quick: true)).Ok);

        var dir = op[..op.IndexOf('/', StringComparison.Ordinal)];
        var extra = new Dictionary<string, byte[]>(files, StringComparer.Ordinal) { [dir + "/stray.bin"] = [1, 2, 3] };
        report = await CheckpointVerifier.VerifyAsync(await StoreOfAsync(extra));
        Assert.Contains(report.Problems, p => p.Path == dir + "/stray.bin");

        (files, _) = await CheckpointAsync(Named("serial-runs")); // runs: the state is in runs/
        var run = files.Keys.First(k => k.StartsWith(RunSweep.RunsPrefix, StringComparison.Ordinal));
        var damaged = new Dictionary<string, byte[]>(files, StringComparer.Ordinal) { [run] = files[run].ToArray() };
        long first;
        await using (var reader = await RunReader.OpenForVerifyAsync(await StoreOfAsync(files), run, default))
        {
            first = reader.Blocks[0].Offset;
        }

        damaged[run][first + 1] ^= 0x10; // inside the first block
        report = await CheckpointVerifier.VerifyAsync(await StoreOfAsync(damaged));
        var problem = Assert.Single(report.Problems);
        Assert.Equal(run, problem.Path);
        Assert.Contains("run block", problem.Message, StringComparison.Ordinal);
        Assert.Contains(FormattableString.Invariant($"at offset {first} "), problem.Message, StringComparison.Ordinal);

        // --quick reads no block: the damaged block passes, the footer and cross-references are checked.
        Assert.True((await CheckpointVerifier.VerifyAsync(await StoreOfAsync(damaged), quick: true)).Ok);
    }

    /// <summary>A checkpoint's cleanup deletes the older snapshot in the background: verify must not list its files first and
    /// then find them gone.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Verify_WaitsForTheCleanupOfTheCheckpointBefore(bool runs)
    {
        var fs = new InMemoryTableFileSystem();
        var p = Compile();
        using (StateLayout.Use(runs))
        using (CheckpointCleanup.Inline())
        {
            for (var t = 0; t < 2; t++)
            {
                Push(n => p.Table(n), t);
                p.Step();
                await Snapshot.WriteAsync(p.Circuit, fs, retainCount: 2);
            }
        }

        var kept = await Snapshot.ListSnapshotsAsync(fs);
        Assert.Equal(2, kept.Count);
        var mayDelete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await CheckpointCleanup.RunAsync(
            fs,
            async ct =>
            {
                await mayDelete.Task;
                await Snapshot.PruneAsync(fs, (kept.Max(), 0), retainCount: 1, Snapshot.ManifestFile, ct);
            },
            default);

        // The in-memory store never waits, so a verify that is not done yet is waiting for the cleanup: each of two at a time.
        Task<VerifyReport>[] verify = [CheckpointVerifier.VerifyAsync(fs).AsTask(), CheckpointVerifier.VerifyAsync(fs).AsTask()];
        Assert.All(verify, v => Assert.False(v.IsCompleted));
        mayDelete.SetResult();
        Assert.All(await Task.WhenAll(verify), report => Assert.Empty(report.Problems));
        Assert.Equal([kept.Max()], await Snapshot.ListSnapshotsAsync(fs));
    }

    [Fact]
    public async Task VerifyQuick_ChecksTheFilesABlockSetNames()
    {
        // --quick reads no block, but a block set's data files must be there and hold its blocks. A
        // window store's large partitions checkpoint as a block set (WindowStoreCheckpointTests).
        CompiledProgram p;
        using (TraceBlocksMode.Use(join: true, window: true))
        using (TraceBlocksMode.UseChunks(promoteRows: 8, chunkRows: 4))
        {
            p = SqlProgram.Compile(
                ["CREATE TABLE w (a INT NOT NULL, b INT NOT NULL)",
                 "CREATE VIEW lg AS SELECT a, b, LAG(b) OVER (PARTITION BY a ORDER BY b) AS p FROM w"],
                new HashSet<string>(["lg"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
        }

        for (var b = 0; b < 40; b++)
        {
            p.Table("w").Insert(1, b);
        }

        p.Step();
        var store = new InMemoryTableFileSystem();
        using (StateLayout.Use(true))
        {
            await Snapshot.WriteAsync(p.Circuit, store);
        }

        await CheckpointCleanup.WaitAsync(store);
        var files = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        await foreach (var e in store.ListAsync(string.Empty))
        {
            files[e.Path] = await store.ReadAllBytesAsync(e.Path);
        }

        var set = files.Keys.Where(k => k.StartsWith(RunSweep.RunsPrefix, StringComparison.Ordinal) && k.EndsWith(".manifest", StringComparison.Ordinal))
            .Order(StringComparer.Ordinal).First();
        var (_, paths, _) = DbspNet.Persistence.Blocks.BlockedTraceCheckpoint.ParseBlockSet(set, files[set]);
        Assert.NotEmpty(paths);
        Assert.True((await CheckpointVerifier.VerifyAsync(await StoreOfAsync(files), quick: true)).Ok);

        var missing = new Dictionary<string, byte[]>(files, StringComparer.Ordinal);
        missing.Remove(paths[0]);
        var report = await CheckpointVerifier.VerifyAsync(await StoreOfAsync(missing), quick: true);
        Assert.Contains(report.Problems, x => x.Path == set || x.Path == paths[0]);

        var truncated = new Dictionary<string, byte[]>(files, StringComparer.Ordinal) { [paths[0]] = files[paths[0]][..1] };
        report = await CheckpointVerifier.VerifyAsync(await StoreOfAsync(truncated), quick: true);
        // The data file is also a run of the chain runs.txt lists, so its own footer check fails too;
        // the block set's check names the set, and holds even for a set naming a file outside its chain.
        Assert.Contains(report.Problems, x => x.Path == paths[0] && x.Message.Contains("block set '" + set + "'", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("serial-stream", false)]
    [InlineData("parallel-stream", false)]
    [InlineData("parallel-stream", true)]
    public async Task AManifestItsParentDidNotRecord_IsRefused(string config, bool topLevel)
    {
        // Each manifest is sealed, so a damaged one is caught by itself; one that is whole but not the
        // one its parent recorded (a stale copy, another snapshot's) is caught by the cross-reference:
        // a worker's manifest by parallel.json, parallel.json or a serial manifest by the pointer.
        var c = Named(config);
        var (files, _) = await CheckpointAsync(c);
        var fs = await StoreOfAsync(files);
        var snap = (await Snapshot.TryReadCurrentPointerAsync(fs, default))!;
        var key = topLevel
            ? snap + "/" + ParallelSnapshot.ParallelManifestFile
            : (c.Workers == 1 ? snap : snap + "/worker-1") + "/" + Snapshot.ManifestFile;
        await CheckpointForgery.EditSealedJsonAsync(fs, key, json => json["forged"] = 1);

        var report = await CheckpointVerifier.VerifyAsync(fs);
        Assert.Contains(report.Problems, p => p.Path == key);
        var e = Corrupt(await Record.ExceptionAsync(() => RestoreAndRunAsync(c, fs)));
        Assert.NotNull(e);
        Assert.Equal(key, e!.Path);
        Assert.Contains("named by its", e.Message, StringComparison.Ordinal);

        // The readers that look at the committed manifest without restoring check the pointer too:
        // metadata (a resume position, say) or a worker count from an uncommitted manifest is refused.
        if (c.Workers == 1)
        {
            Assert.Equal(key, (await Assert.ThrowsAsync<CorruptStateException>(async () => await Snapshot.ReadMetadataAsync(fs))).Path);
        }
        else if (topLevel)
        {
            Assert.Equal(key, (await Assert.ThrowsAsync<CorruptStateException>(async () => await ParallelSnapshot.ReadMetadataAsync(fs))).Path);
            Assert.Equal(key, (await Assert.ThrowsAsync<CorruptStateException>(async () => await ParallelSnapshot.RecordedWorkersAsync(fs))).Path);
        }
    }

    [Theory]
    [InlineData("serial-runs")]
    [InlineData("parallel-runs")]
    public async Task ARunIndexItsManifestDidNotRecord_IsRefused(string config)
    {
        // runs.txt is sealed, so a flip in it fails its seal; a whole one that is not the one its
        // manifest listed (an older snapshot's, say) is caught by the manifest's digest of it.
        var c = Named(config);
        var (files, _) = await CheckpointAsync(c);
        var fs = await StoreOfAsync(files);
        var snap = (await Snapshot.TryReadCurrentPointerAsync(fs, default))!;
        var key = (c.Workers == 1 ? snap : snap + "/worker-0") + "/" + RunIndex.FileName;
        // The same chains in another order, resealed: the same length, so only the checksum can tell.
        var lines = System.Text.Encoding.UTF8.GetString(SealedFile.Open(key, files[key]).Span).Split('\n');
        var chains = lines.Where(l => l.Length > 0).ToList();
        Assert.True(chains.Count > 1);
        chains.Reverse();
        var reordered = string.Join('\n', chains) + string.Concat(Enumerable.Repeat("\n", lines.Length - chains.Count));
        Assert.Equal(files[key].Length - SealedFile.SealBytes, System.Text.Encoding.UTF8.GetByteCount(reordered));
        await fs.WriteAllBytesAsync(key, SealedFile.Seal(System.Text.Encoding.UTF8.GetBytes(reordered), out _));

        var report = await CheckpointVerifier.VerifyAsync(fs);
        Assert.Contains(report.Problems, p => p.Path == key);
        var e = Corrupt(await Record.ExceptionAsync(() => RestoreAndRunAsync(c, fs)));
        Assert.NotNull(e);
        Assert.Equal(key, e!.Path);
    }

    [Fact]
    public async Task VerifyCommand_ExitCodes()
    {
        var (files, _) = await CheckpointAsync(Named("parallel-runs"));
        var dir = Path.Combine(Path.GetTempPath(), "dbspnet-verify-" + Guid.NewGuid().ToString("N"));
        try
        {
            var fs = new LocalTableFileSystem(dir);
            foreach (var (path, bytes) in files)
            {
                await fs.WriteAllBytesAsync(path, bytes);
            }

            var text = new StringWriter();
            Assert.Equal(0, await DbspNet.Server.VerifyCommand.RunAsync([dir], text));
            Assert.Contains("OK:", text.ToString(), StringComparison.Ordinal);

            var victim = files.Keys.First(k => k.EndsWith("/" + ParallelSnapshot.ParallelManifestFile, StringComparison.Ordinal));
            var bytes2 = files[victim].ToArray();
            bytes2[3] ^= 1;
            await fs.WriteAllBytesAsync(victim, bytes2);
            text = new StringWriter();
            Assert.Equal(1, await DbspNet.Server.VerifyCommand.RunAsync([dir, "--quick"], text));
            Assert.Contains("CORRUPT " + victim, text.ToString(), StringComparison.Ordinal);

            Assert.Equal(2, await DbspNet.Server.VerifyCommand.RunAsync([], new StringWriter()));
            Assert.Equal(2, await DbspNet.Server.VerifyCommand.RunAsync([dir + "-nope"], new StringWriter()));
        }
        finally
        {
            TestDirectory.Delete(dir);
        }
    }

    // ---- Journal and WAL ----

    [Fact]
    public async Task EveryFlippedByte_InTheJournal_IsRefused()
    {
        var fs = new InMemoryTableFileSystem();
        var journal = new TickJournal(fs);
        await journal.AppendAsync([new JournalTick(1, "t", "0"), new JournalTick(2, "t", "1")]);
        await journal.AppendAsync([new JournalTick(3, "u", "7", Clock: 42)]);
        var files = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        await foreach (var e in fs.ListAsync(string.Empty))
        {
            files[e.Path] = await fs.ReadAllBytesAsync(e.Path);
        }

        Assert.Equal(3, (await new TickJournal(await StoreOfAsync(files)).ReadAfterAsync(0)).Count);
        var flips = 0;
        foreach (var (path, bytes) in files)
        {
            for (var offset = 0; offset < bytes.Length; offset++)
            {
                var damaged = new Dictionary<string, byte[]>(files, StringComparer.Ordinal) { [path] = bytes.ToArray() };
                damaged[path][offset] ^= (byte)(1 << (offset % 8));
                var e = await Assert.ThrowsAsync<CorruptStateException>(async () => await new TickJournal(await StoreOfAsync(damaged)).ReadAfterAsync(0));
                Assert.Equal(path, e.Path);
                flips++;
            }
        }

        output.WriteLine($"journal: {files.Count} files, {flips} flips, every one refused");
    }

    [Fact]
    public async Task Verify_AJournalOnlyStore_FromTickZero_IgnoringTemporaries()
    {
        // No snapshot committed: recovery replays the journal from tick zero, so verify checks it from
        // there. An interrupted atomic write's temporary is ignored, as the journal ignores it.
        var fs = new InMemoryTableFileSystem();
        var journal = new TickJournal(fs);
        await journal.AppendAsync([new JournalTick(1, "t", "0"), new JournalTick(2, "t", "1")]);
        await journal.AppendAsync([new JournalTick(3, "u", "7")]);
        var files = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        await foreach (var e in fs.ListAsync(string.Empty))
        {
            files[e.Path] = await fs.ReadAllBytesAsync(e.Path);
        }

        var first = files.Keys.Order(StringComparer.Ordinal).First();
        var withTemp = new Dictionary<string, byte[]>(files, StringComparer.Ordinal) { [first + ".tmp-0123456789abcdef"] = files[first][..10] };
        var report = await CheckpointVerifier.VerifyAsync(await StoreOfAsync(withTemp));
        Assert.True(report.Ok, string.Join("; ", report.Problems));
        Assert.Contains(report.Notes, n => n.Contains("not journal files", StringComparison.Ordinal));

        var gap = new Dictionary<string, byte[]>(files, StringComparer.Ordinal);
        gap.Remove(first);
        report = await CheckpointVerifier.VerifyAsync(await StoreOfAsync(gap));
        Assert.Contains(report.Problems, p => p.Message.Contains("missing tick 1", StringComparison.Ordinal));
    }

    [Fact]
    public async Task EveryFlippedByte_InAWal_IsRefused()
    {
        string[] ddl = ["CREATE TABLE t (id INT NOT NULL, name VARCHAR)"];
        const string Query = "SELECT name, COUNT(*) FROM t GROUP BY name";
        var source = Path.Combine(Path.GetTempPath(), "dbspnet-wal-corrupt-" + Guid.NewGuid().ToString("N"));
        var copy = source + "-copy";
        try
        {
            // Two sessions: a closed segment and the one after it, both with ticks.
            for (var session = 0; session < 2; session++)
            {
                var query = Compile(ddl, Query);
                await using var wal = await WalRecorder.CreateAsync(query, source);
                for (var t = 0; t < 3; t++)
                {
                    query.Table("t").Insert((session * 10) + t, "n" + (t % 2));
                    await wal.StepAsync();
                }
            }

            Assert.True((await CheckpointVerifier.VerifyAsync(source)).Ok);
            await AWalStoresFilesAreAllChecked(source, copy);
            var files = Directory.GetFiles(source).Where(f => !f.EndsWith(".tmp", StringComparison.Ordinal)).Order(StringComparer.Ordinal).ToArray();
            var flips = 0;
            foreach (var file in files)
            {
                var bytes = await File.ReadAllBytesAsync(file);
                var r = new Random(flips);
                foreach (var offset in Enumerable.Range(0, 24).Select(_ => r.Next(bytes.Length)).Distinct())
                {
                    if (Directory.Exists(copy))
                    {
                        TestDirectory.Delete(copy);
                    }

                    Directory.CreateDirectory(copy);
                    foreach (var f in files)
                    {
                        File.Copy(f, Path.Combine(copy, Path.GetFileName(f)));
                    }

                    var damaged = bytes.ToArray();
                    damaged[offset] ^= (byte)(1 << r.Next(8));
                    await File.WriteAllBytesAsync(Path.Combine(copy, Path.GetFileName(file)), damaged);
                    var what = $"'{Path.GetFileName(file)}' byte {offset}";

                    Assert.False((await CheckpointVerifier.VerifyAsync(copy)).Ok, $"{what}: verify found nothing");
                    var e = await Assert.ThrowsAsync<CorruptStateException>(async () =>
                    {
                        await using var replay = await WalRecorder.CreateAsync(Compile(ddl, Query), copy);
                    });
                    Assert.Equal(Path.GetFileName(file), Path.GetFileName(e.Path));
                    flips++;
                }
            }

            output.WriteLine($"wal: {files.Length} files, {flips} flips, every one refused");
        }
        finally
        {
            foreach (var d in new[] { source, copy })
            {
                if (Directory.Exists(d))
                {
                    TestDirectory.Delete(d);
                }
            }
        }
    }

    // The WAL checks that are not about a flipped byte: a lost manifest, a truncated segment under
    // --quick, and a closed segment with no ticks (a session that never stepped).
    private static async Task AWalStoresFilesAreAllChecked(string source, string copy)
    {
        async Task<VerifyReport> VerifyCopyAsync(Action<string> damage, bool quick = false)
        {
            if (Directory.Exists(copy))
            {
                TestDirectory.Delete(copy);
            }

            Directory.CreateDirectory(copy);
            foreach (var f in Directory.GetFiles(source))
            {
                File.Copy(f, Path.Combine(copy, Path.GetFileName(f)));
            }

            damage(copy);
            return await CheckpointVerifier.VerifyAsync(copy, quick);
        }

        var segments = Directory.GetFiles(source, "*.arrows").Select(Path.GetFileName).Order(StringComparer.Ordinal).ToArray();
        Assert.NotEmpty(segments);

        var report = await VerifyCopyAsync(d => File.Delete(Path.Combine(d, "manifest.json")));
        Assert.Contains(report.Problems, p => p.Path == "manifest.json" && p.Message.Contains("no WAL manifest", StringComparison.Ordinal));

        var victim = segments[0]!;
        report = await VerifyCopyAsync(d => File.WriteAllBytes(Path.Combine(d, victim), []), quick: true);
        Assert.Contains(report.Problems, p => Path.GetFileName(p.Path) == victim);

        // A segment file the manifest does not name: a leftover id is a note, an unknown table a problem.
        report = await VerifyCopyAsync(d => File.Copy(Path.Combine(d, victim), Path.Combine(d, "t.999.arrows")));
        Assert.True(report.Ok, string.Join("; ", report.Problems));
        Assert.Contains(report.Notes, n => n.Contains("does not name", StringComparison.Ordinal));
        report = await VerifyCopyAsync(d => File.Copy(Path.Combine(d, victim), Path.Combine(d, "nosuch.1.arrows")));
        Assert.Contains(report.Problems, p => Path.GetFileName(p.Path) == "nosuch.1.arrows");
    }

    [Fact]
    public async Task Verify_AFirstStartStoppedBeforeItsManifest_IsANote_NotALostManifest()
    {
        // Nightly crash-loops, seed 1907354308: the disk filled while the first start created the
        // second table's segment-0 file, before the first manifest. The first table's file stays,
        // empty; nothing was recorded, and the next start begins fresh over it.
        string[] ddl = ["CREATE TABLE a (id INT NOT NULL)", "CREATE TABLE b (id INT NOT NULL)"];
        const string Query = "SELECT a.id FROM a JOIN b ON a.id = b.id";
        var fs = new IncrementalCheckpointTests.FailingFileSystem(new InMemoryTableFileSystem()) { FailAfter = 1 };
        await Assert.ThrowsAsync<IOException>(async () => await WalRecorder.CreateAsync(Compile(ddl, Query), fs));
        var left = await fs.ListAsync(string.Empty).ToListAsync();
        Assert.Equal(["a.0.arrows"], left.Select(f => f.Path));
        Assert.Equal(0, left[0].Size);

        var report = await CheckpointVerifier.VerifyAsync(fs);
        Assert.True(report.Ok, string.Join("; ", report.Problems));
        Assert.Contains(report.Notes, n => n.Contains("first start", StringComparison.Ordinal));

        // The next start begins fresh over it.
        fs.FailAfter = int.MaxValue;
        await using (await WalRecorder.CreateAsync(Compile(ddl, Query), fs))
        {
        }

        Assert.True((await CheckpointVerifier.VerifyAsync(fs)).Ok);

        // The note does not end the check: the rest of the store is still verified (a snapshot
        // directory with nothing committed is still a problem beside a first start's leftovers).
        var damaged = new InMemoryTableFileSystem();
        await damaged.WriteAllBytesAsync("a.0.arrows", Array.Empty<byte>());
        await damaged.WriteAllBytesAsync("snap-1/manifest.json", "{}"u8.ToArray());
        report = await CheckpointVerifier.VerifyAsync(damaged);
        Assert.Contains(report.Notes, n => n.Contains("first start", StringComparison.Ordinal));
        Assert.Contains(report.Problems, p => p.Path == "current.txt");

        // Anything else with no manifest is still a lost one: a segment past 0, or one with bytes.
        foreach (var (path, bytes) in new[] { ("a.1.arrows", Array.Empty<byte>()), ("a.0.arrows", new byte[] { 1 }) })
        {
            var lost = new InMemoryTableFileSystem();
            await lost.WriteAllBytesAsync("b.0.arrows", Array.Empty<byte>());
            await lost.WriteAllBytesAsync(path, bytes);
            report = await CheckpointVerifier.VerifyAsync(lost);
            Assert.Contains(report.Problems, p => p.Path == "manifest.json" && p.Message.Contains("no WAL manifest", StringComparison.Ordinal));
        }
    }

    /// <summary>Snapshot directories and no pointer (issue #185): a note when the journal still holds every tick from
    /// the first up to the snapshot's; otherwise the pointer may have been lost, and a problem.</summary>
    [Theory]
    [InlineData("snap-6/op-0/x", 1, 6, true)] // the first snapshot, interrupted
    [InlineData("snap-6/op-0/x", 0, 0, false)] // or a committed one that lost its manifest too: nothing tells
    [InlineData("snap-6/worker-0/manifest.json", 1, 6, true)] // a parallel one: its marker is parallel.json
    [InlineData("snap-6/manifest.json", 0, 0, false)]
    [InlineData("snap-6.1/parallel.json", 0, 0, false)]
    [InlineData("snap-6/manifest.json", 1, 6, false)] // its manifest does not open, so its tick is unknown
    [InlineData("snap-6/op-0/x", 4, 9, false)]
    [InlineData("snap-6/op-0/x", 1, 3, false)] // a forced checkpoint commits ticks that were never journaled
    [InlineData("snap-6.1/op-0/x", 1, 5, false)]
    [InlineData("snap-6/worker-0/manifest.json", 1, 5, false)]
    [InlineData("snap-6.1/op-0/x", 1, 6, true)]
    [InlineData("snap-x/op-0/x", 1, 6, false)] // no tick to compare
    public async Task Verify_SnapshotsAndNoPointer_IsAProblemOnlyIfSomethingMayBeLost(string file, int first, int last, bool ok)
    {
        var fs = new InMemoryTableFileSystem();
        await fs.WriteAllBytesAsync(file, "{}"u8.ToArray());
        if (last > 0)
        {
            await new TickJournal(fs).AppendAsync([.. Enumerable.Range(first, last - first + 1).Select(t => new JournalTick(t, "a", "0"))]);
        }

        var report = await CheckpointVerifier.VerifyAsync(fs);
        Assert.Equal(!ok, report.Problems.Any(p => p.Path == "current.txt"));
        Assert.Equal(ok, report.Notes.Any(n => n.StartsWith("no current.txt", StringComparison.Ordinal)));
    }

    /// <summary>As above, for a finished snapshot at tick 6: the tick its manifest records counts, not the one its
    /// directory is named for.</summary>
    [Theory]
    [InlineData("snap-6", 1, 6, true)]
    [InlineData("snap-6", 1, 5, false)] // the journal ends before the snapshot
    [InlineData("snap-6", 4, 9, false)] // it was cut: a snapshot did commit
    [InlineData("snap-4", 1, 5, false)]
    [InlineData("snap-4", 1, 6, true)]
    public async Task Verify_AFinishedSnapshotAndNoPointer_IsJudgedByItsManifestsTick(string dir, int first, int last, bool ok)
    {
        var written = new InMemoryTableFileSystem();
        var program = Compile(["CREATE TABLE t (id INT NOT NULL)"], "SELECT id FROM t");
        for (var i = 0; i < 6; i++)
        {
            program.Table("t").Insert(i);
            program.Step();
        }

        await Snapshot.WriteAsync(program.Circuit, written);
        var fs = new InMemoryTableFileSystem();
        foreach (var f in await written.ListAsync(string.Empty).ToListAsync())
        {
            if (f.Path != "current.txt")
            {
                await fs.WriteAllBytesAsync(f.Path.Replace("snap-6/", dir + "/", StringComparison.Ordinal), await written.ReadAllBytesAsync(f.Path));
            }
        }

        await new TickJournal(fs).AppendAsync([.. Enumerable.Range(first, last - first + 1).Select(t => new JournalTick(t, "a", "0"))]);

        var report = await CheckpointVerifier.VerifyAsync(fs);
        Assert.Contains(dir, report.Snapshots);
        Assert.True(ok == report.Ok, string.Join("; ", report.Problems));
        Assert.Equal(!ok, report.Problems.Any(p => p.Path == "current.txt"));
        Assert.Equal(ok, report.Notes.Any(n => n.StartsWith("no current.txt", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task Verify_AWalSegmentClosedWithNoTicks_IsChecked()
    {
        string[] ddl = ["CREATE TABLE t (id INT NOT NULL, name VARCHAR)"];
        const string Query = "SELECT name, COUNT(*) FROM t GROUP BY name";
        var dir = Path.Combine(Path.GetTempPath(), "dbspnet-wal-empty-" + Guid.NewGuid().ToString("N"));
        try
        {
            // A session with a tick, then one closed without any: its segment starts past tick 0, so replay
            // reaches it, as it does not one wholly within the snapshot (here, tick 0).
            var recorded = Compile(ddl, Query);
            await using (var wal = await WalRecorder.CreateAsync(recorded, dir))
            {
                recorded.Table("t").Insert(1, "a");
                await wal.StepAsync();
            }

            await using (await WalRecorder.CreateAsync(Compile(ddl, Query), dir))
            {
            }

            var manifest = await WalManifest.ReadAsync(new DbspNet.Persistence.IO.Local.LocalTableFileSystem(dir), "manifest.json");
            var closed = Assert.Single(manifest.Segments, s => s.Ticks == 0 && s.Files is { Count: > 0 });
            Assert.True((await CheckpointVerifier.VerifyAsync(dir)).Ok);

            var key = string.Create(CultureInfo.InvariantCulture, $"{manifest.Tables[0]}.{closed.Id}.arrows");

            // Replay checks it too, before decoding: it has no ticks, but its digest is recorded.
            var path = Path.Combine(dir, key);
            var clean = await File.ReadAllBytesAsync(path);
            Assert.NotEmpty(clean);
            var damaged = clean.ToArray();
            damaged[clean.Length / 2] ^= 0x04;
            await File.WriteAllBytesAsync(path, damaged);
            var e = await Assert.ThrowsAsync<CorruptStateException>(async () =>
            {
                await using var replay = await WalRecorder.CreateAsync(Compile(ddl, Query), dir);
            });
            Assert.Equal(key, Path.GetFileName(e.Path));
            await File.WriteAllBytesAsync(path, clean);

            File.Delete(path);
            var report = await CheckpointVerifier.VerifyAsync(dir);
            Assert.Contains(report.Problems, p => Path.GetFileName(p.Path) == key);
        }
        finally
        {
            if (Directory.Exists(dir))
            {
                TestDirectory.Delete(dir);
            }
        }
    }

    [Fact]
    public async Task AWalSnapshotThatFails_KeepsTheClosedSegmentsChecksums_AcrossARetryAndAClose()
    {
        // A snapshot closes the current segment before it writes; if the write fails, a retry must
        // not close it again (no files: empty digests) or record it twice, and a close after the
        // failure must leave a WAL that replays. No tick may be stepped while it is closed.
        string[] ddl = ["CREATE TABLE t (id INT NOT NULL, name VARCHAR)"];
        const string Query = "SELECT name, COUNT(*) FROM t GROUP BY name";
        // No retry; a retry that fails too; a retry that succeeds. Each then closes the recorder.
        foreach (var (retry, retryFails) in new[] { (false, false), (true, true), (true, false) })
        {
            var walFs = new InMemoryTableFileSystem();
            var snapFs = new IncrementalCheckpointTests.FailingFileSystem(new InMemoryTableFileSystem());
            var query = Compile(ddl, Query);
            var wal = await WalRecorder.CreateAsync(query, walFs, snapFs);
            for (var t = 0; t < 3; t++)
            {
                query.Table("t").Insert(t, "n" + (t % 2));
                await wal.StepAsync();
            }

            snapFs.FailAfter = snapFs.Mutations; // the snapshot's first write fails
            await Assert.ThrowsAsync<IOException>(async () => await wal.WriteSnapshotAsync());
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await wal.StepAsync());
            if (retry && retryFails)
            {
                snapFs.FailAfter = snapFs.Mutations;
                await Assert.ThrowsAsync<IOException>(async () => await wal.WriteSnapshotAsync());
            }
            else if (retry)
            {
                snapFs.FailAfter = int.MaxValue;
                await wal.WriteSnapshotAsync();
                query.Table("t").Insert(9, "n9");
                await wal.StepAsync();
            }

            snapFs.FailAfter = int.MaxValue;
            await wal.DisposeAsync();

            var manifest = await WalManifest.ReadAsync(walFs, "manifest.json");
            Assert.Equal(manifest.Segments.Count, manifest.Segments.Select(x => x.Id).Distinct().Count());
            Assert.All(manifest.Segments.Where(x => x.Ticks > 0), x => Assert.True(x.Files is { Count: > 0 }, $"segment {x.Id} has ticks but no checksums"));
            Assert.True((await CheckpointVerifier.VerifyAsync(walFs)).Ok);
            var restored = Compile(ddl, Query);
            await using var replay = await WalRecorder.CreateAsync(restored, walFs, snapFs);
            Assert.Equal(query.Circuit.TickCount, restored.Circuit.TickCount);
        }
    }

    private static CompiledQuery Compile(string[] ddl, string query)
    {
        var catalog = new DbspNet.Sql.Plan.Catalog();
        var resolver = new DbspNet.Sql.Plan.Resolver(catalog);
        foreach (var s in ddl)
        {
            resolver.Resolve(DbspNet.Sql.Parser.Parser.ParseStatement(s));
        }

        var plan = ((DbspNet.Sql.Plan.SelectPlan)resolver.Resolve(DbspNet.Sql.Parser.Parser.ParseStatement(query))).Query;
        return PlanToCircuit.Compile(plan, ArrowSqlSnapshotCodecs.Instance);
    }
}
