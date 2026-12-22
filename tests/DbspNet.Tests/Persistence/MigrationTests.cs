// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// `migrate` (docs/persistence.md, "Migrating to the next release"; issue #105, section 3) before a second
// release exists: a synthetic pair, 1.0.0 and 1.1.0, made with injected stamps and a test's own list of
// changes. The state of every checkpoint shape and of random programs must go on exactly as if the run had
// never been interrupted; and each way state can be wrong for the new build must be refused, with nothing
// written and the old store as it was.
using System.Text.Json;
using System.Text.Json.Nodes;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.IO;
using DbspNet.Persistence;
using DbspNet.Persistence.IO.Local;
using DbspNet.Persistence.Migration;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.EndToEnd.RandomPrograms;
using DbspNet.Tests.Persistence.Corpus;
using ProgramView = DbspNet.Tests.EndToEnd.RandomPrograms.ProgramView;

namespace DbspNet.Tests.Persistence;

public sealed class MigrationTests : IDisposable
{
    private const string N = "release 1.0.0";
    private const string Next = "release 1.1.0";

    private static readonly PreviousRelease Unchanged = new("1.0.0");

    private readonly string _root = Directory.CreateDirectory(
        Path.Combine(Path.GetTempPath(), "dbspnet-migrate-" + Guid.NewGuid().ToString("N"))).FullName;

    private string Old => Path.Combine(_root, "old");

    private string New => Path.Combine(_root, "new");

    // Where the new checkpoint is written before it is renamed.
    private string Staging => Path.Combine(_root, StateMigration.StagingPrefix);

    private const string StagingDirs = StateMigration.StagingPrefix + "*";

    public void Dispose() => Directory.Delete(_root, recursive: true);

    // ---------------------------------------------------------------- the small program

    private static readonly string[] Tables =
    [
        "CREATE TABLE a (g INT NOT NULL, v INT NOT NULL)",
        "CREATE TABLE b (g INT NOT NULL, w INT, x INT)",
    ];

    private const string Totals = "SELECT g, SUM(v) AS s FROM a WHERE v > 0 GROUP BY g";

    private static readonly HashSet<string> Out = new(["o"], StringComparer.Ordinal);

    private static MigrationProgram Program(string query, params string[] others) =>
        new([.. Tables, .. others, "CREATE VIEW o AS " + query], Out, _ => null);

    private static CompiledProgram Compile(MigrationProgram p) => SqlProgram.Compile(p.Statements, p.OutputViews, ArrowSqlSnapshotCodecs.Instance);

    private static void Push(CompiledProgram p, int from)
    {
        for (var i = from; i < from + 3; i++)
        {
            p.Table("a").Insert(i % 2, i);
            p.Table("b").Insert(i % 3, i, null);
        }

        p.Step();
    }

    private static string Rows(CompiledProgram p) =>
        string.Join(" ", p.Outputs["o"].CurrentView.Select(e => e.Key + "#" + e.Value.Value).Order(StringComparer.Ordinal));

    // Release 1.0.0's store of `query`, planned under `plan` if given.
    private async Task WriteAsync(string query, string stamp = N, Func<IDisposable>? plan = null, params string[] others)
    {
        CompiledProgram p;
        using (plan?.Invoke())
        {
            p = Compile(Program(query, others));
        }

        Push(p, 1);
        using var _ = EngineStamp.Use(stamp);
        await Snapshot.WriteAsync(p.Circuit, Old);
    }

    private async Task<MigrationResult> MigrateAsync(MigrationProgram program, PreviousRelease release, bool check = false, string by = Next)
    {
        using var stamp = EngineStamp.Use(by);
        using var from = ThisRelease.Use(release);
        return await StateMigration.RunAsync(program, Old, New, check);
    }

    // Refused, naming each reason; the old store is byte for byte as it was, and nothing was written.
    private async Task RefusedAsync(MigrationProgram program, PreviousRelease release, params string[] reasons)
    {
        var before = Files(Old);
        var e = await Assert.ThrowsAsync<MigrationRefusedException>(() => MigrateAsync(program, release));
        foreach (var reason in reasons)
        {
            Assert.Contains(reason, e.Message, StringComparison.Ordinal);
        }

        Assert.Equal(before, Files(Old));
        Assert.All(Directory.EnumerateFileSystemEntries(_root), d => Assert.Equal(Old, d));
    }

    // Migrated state, restored by the new release with the old store gone, goes on as an uninterrupted run.
    private async Task GoesOnAsync(MigrationProgram program)
    {
        Directory.Delete(Old, recursive: true);
        var expected = Compile(program);
        Push(expected, 1);
        using var stamp = EngineStamp.Use(Next);
        var p = Compile(program);
        await Snapshot.ReadAsync(p.Circuit, New);
        Assert.Equal(Rows(expected), Rows(p));
        Push(expected, 4);
        Push(p, 4);
        Assert.Equal(Rows(expected), Rows(p));
        Assert.Equal(expected.Circuit.TickCount, p.Circuit.TickCount);
    }

    private static SortedDictionary<string, string> Files(string dir) => new(
        Directory.Exists(dir)
            ? Directory.EnumerateFiles(dir, "*", SearchOption.AllDirectories)
                .ToDictionary(f => Path.GetRelativePath(dir, f), f => Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(File.ReadAllBytes(f))))
            : [],
        StringComparer.Ordinal);

    // ---------------------------------------------------------------- what is migrated

    public static TheoryData<string> SnapshotEntries() =>
        new(CheckpointCorpus.Entries.Where(e => e.Kind is "snapshot" or "incremental").Select(e => e.Name));

    /// <summary>Every checkpoint shape of the corpus: each layout and codec, a chain of runs, parallel, and
    /// window block sets. The old store is deleted before the new one is used, so nothing in it may still
    /// refer to the old.</summary>
    [Theory]
    [MemberData(nameof(SnapshotEntries))]
    public async Task EveryCheckpointShape_Migrates_AndGoesOnWithoutTheOldStore(string name)
    {
        var entry = CheckpointCorpus.Entries.Single(e => e.Name == name);
        var recipe = CheckpointCorpus.ProgramNamed(entry.Program);
        foreach (var (path, bytes) in await CheckpointCorpus.WriteEntryAsync(entry, N))
        {
            var file = Path.Combine(Old, path.Replace('/', Path.DirectorySeparatorChar));
            Directory.CreateDirectory(Path.GetDirectoryName(file)!);
            await File.WriteAllBytesAsync(file, bytes);
        }

        var before = Files(Old);
        var modes = recipe.Modes();
        try
        {
            using var layout = StateLayout.Use(entry.Runs);
            var result = await MigrateAsync(new MigrationProgram(recipe.Sql, recipe.ViewSet, _ => null), Unchanged);
            Assert.Equal((entry.Workers, recipe.Before, true, false), (result.Workers, result.Tick, result.Written, result.Replanned));
            Assert.True(result.Operators > 0);
        }
        finally
        {
            Array.ForEach(modes, m => m.Dispose());
        }

        Assert.Equal(before, Files(Old));
        Directory.Delete(Old, recursive: true);

        var oracle = recipe.Oracle();
        using var stamp = EngineStamp.Use(Next);
        var store = new SnapshotCheckpointStore(new LocalTableFileSystem(New));
        if (entry.Workers == 1)
        {
            var p = recipe.Compile();
            Assert.Equal(recipe.Before, (await store.TryRestoreAsync(p.Circuit, default))!.Tick);
            Assert.Empty(p.Circuit.AcceptedStamps);
            Assert.Equal(oracle[recipe.Before - 1], recipe.Digest(v => p.Outputs[v].CurrentView));
            for (var t = recipe.Before; t < recipe.Total; t++)
            {
                recipe.Push(n => p.Table(n), t);
                p.Step();
                Assert.Equal(oracle[t], recipe.Digest(v => p.Outputs[v].CurrentView));
                await store.SaveAsync(p.Circuit, [], default);
            }
        }
        else
        {
            using var p = recipe.CompileParallel(entry.Workers);
            Assert.Equal(recipe.Before, (await store.TryRestoreAsync(p.Circuit, default))!.Tick);
            Assert.Equal(oracle[recipe.Before - 1], recipe.Digest(v => p.Outputs[v].CurrentView));
            for (var t = recipe.Before; t < recipe.Total; t++)
            {
                recipe.Push(n => p.Table(n), t);
                p.Step();
                Assert.Equal(oracle[t], recipe.Digest(v => p.Outputs[v].CurrentView));
                await store.SaveAsync(p.Circuit, [], default);
            }
        }

        await store.FinishCleanupAsync();
        Assert.True((await CheckpointVerifier.VerifyAsync(New)).Ok);
    }

    /// <summary>Random programs, stopped half-way, migrated and continued, against the same run
    /// uninterrupted. Once release N exists, a nightly runs N's own binary for the first half
    /// (docs/persistence.md).</summary>
    [Theory]
    [InlineData("int", 1)]
    [InlineData("int", 2)]
    [InlineData("double", 1)]
    [InlineData("varchar", 2)]
    [InlineData("temporal", 1)]
    [InlineData("int", 1, true)] // a parallel program of one worker, whose store has the parallel layout
    public async Task RandomPrograms_Migrate_AndGoOn(string family, int workers, bool parallel = false)
    {
        const int Programs = 25;
        var migrated = 0;
        for (var i = 0; i < Programs; i++)
        {
            var program = RandomProgram.Generate(TypeFamily.ByName(family), 105_000_000 + i, signed: false);
            var statements = program.Statements.ToList();
            var views = new HashSet<string>(program.Views.Select(v => v.Name), StringComparer.Ordinal);
            (IProgramEngine Engine, Func<ValueTask<int>> Save, Func<ValueTask<int>> Restore)? Start()
            {
                if (workers == 1 && !parallel)
                {
                    var serial = SqlProgram.Compile(statements, views, ArrowSqlSnapshotCodecs.Instance);
                    return (new SerialProgramEngine(serial), () => Snapshot.WriteAsync(serial.Circuit, Old), () => Snapshot.ReadAsync(serial.Circuit, New));
                }

                return SqlProgram.TryCompileParallel(statements, views, workers, out var p, ArrowSqlSnapshotCodecs.Instance)
                    ? (new ParallelProgramEngine(p!), () => ParallelSnapshot.WriteAsync(p!.Circuit, Old), () => ParallelSnapshot.ReadAsync(p!.Circuit, New))
                    : null;
            }

            // The ticks from..to; false if the program ended in a data error on the way.
            bool Run(IProgramEngine engine, int from, int to)
            {
                for (var t = from; t < to; t++)
                {
                    foreach (var push in program.Ticks[t].Where(x => !x.Violates && engine.HasTable(x.Table)))
                    {
                        engine.Push(push.Table, push.Changes);
                    }

                    try
                    {
                        engine.Step();
                    }
                    catch (Exception)
                    {
                        return false;
                    }
                }

                return true;
            }

            try
            {
                if (Start() is not var (expected, _, _) || Start() is not var (writer, save, _) || Start() is not var (reader, _, restore))
                {
                    continue; // the program does not shard
                }

                using (expected)
                using (writer)
                using (reader)
                {
                    var half = program.Ticks.Count / 2;
                    if (!Run(expected, 0, half))
                    {
                        continue;
                    }

                    Assert.True(Run(writer, 0, half));
                    using (EngineStamp.Use(N))
                    {
                        await save();
                    }

                    await MigrateAsync(new MigrationProgram(statements, views, _ => null), Unchanged);
                    Directory.Delete(Old, recursive: true);
                    using (EngineStamp.Use(Next))
                    {
                        await restore();
                    }

                    Assert.All(views, v => Assert.Equal(expected.View(v), reader.View(v)));
                    var ends = Run(expected, half, program.Ticks.Count);
                    Assert.Equal(ends, Run(reader, half, program.Ticks.Count));
                    if (ends)
                    {
                        Assert.All(views, v => Assert.Equal(expected.View(v), reader.View(v)));
                    }

                    migrated++;
                }
            }
            catch (Exception e) when (CheckpointRefusal.IsIntervalState(e))
            {
                // Its state has no snapshot form at all.
            }
            finally
            {
                foreach (var d in new[] { Old, New }.Where(Directory.Exists))
                {
                    Directory.Delete(d, recursive: true);
                }
            }
        }

        Assert.True(migrated >= Programs / 2, $"only {migrated} of {Programs} programs were migrated");
    }

    /// <summary>`--check` says the same and writes nothing.</summary>
    [Fact]
    public async Task Check_DoesEverythingButWrite()
    {
        await WriteAsync(Totals);
        var before = Files(Old);
        var checkedOnly = await MigrateAsync(Program(Totals), Unchanged, check: true);
        Assert.False(checkedOnly.Written);
        Assert.False(Directory.Exists(New));
        Assert.Equal(before, Files(Old));
        Assert.Equal(checkedOnly with { Written = true }, await MigrateAsync(Program(Totals), Unchanged));
    }

    /// <summary>A build between releases migrates too, so the path runs before release day; what it writes
    /// is its own alone.</summary>
    [Fact]
    public async Task ABuildBetweenReleases_Migrates_AndOnlyItReadsTheResult()
    {
        await WriteAsync(Totals);
        await MigrateAsync(Program(Totals), Unchanged, by: "commit bbbb");
        using (EngineStamp.Use("commit bbbb"))
        {
            Assert.True(await Snapshot.ReadAsync(Compile(Program(Totals)).Circuit, New) > 0);
        }

        using var release = EngineStamp.Use(Next);
        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await Snapshot.ReadAsync(Compile(Program(Totals)).Circuit, New));
        Assert.Contains("Recorded: commit bbbb", e.Message, StringComparison.Ordinal);
    }

    /// <summary>The metadata (source offsets, compile choices) moves with the state, and the compile options
    /// come from it.</summary>
    [Fact]
    public async Task Metadata_MovesWithTheState_AndChoosesTheCompileOptions()
    {
        var metadata = new Dictionary<string, string> { ["connector.offsets"] = "[1]", ["compile.broadcast"] = "x" };
        var program = Program(Totals);
        var p = Compile(program);
        Push(p, 1);
        using (EngineStamp.Use(N))
        {
            await Snapshot.WriteAsync(p.Circuit, new LocalTableFileSystem(Old), metadata);
        }

        IReadOnlyDictionary<string, string>? given = null;
        await MigrateAsync(program with { Options = m => { given = m; return null; } }, Unchanged);
        Assert.Equal(metadata, given);
        Assert.Equal(metadata, await Snapshot.ReadMetadataAsync(new LocalTableFileSystem(New)));
    }

    // ---------------------------------------------------------------- the program check

    [Theory]
    [InlineData("SELECT g, SUM(v) AS s FROM a WHERE v > 1 GROUP BY g")]
    [InlineData("SELECT g, SUM(v) AS t FROM a WHERE v > 0 GROUP BY g")]
    public async Task AnotherProgramsState_IsRefused(string other)
    {
        await WriteAsync(Totals);
        await RefusedAsync(Program(other), Unchanged, "holds the state of another program", "exactly the program it was deployed with");
    }

    [Fact]
    public async Task AProgramThisBuildDoesNotCompile_IsRefused()
    {
        await WriteAsync(Totals);
        await RefusedAsync(Program("SELECT nope FROM a"), Unchanged, "the program does not compile as this build compiles it");
    }

    /// <summary>1.1.0's plan records have a property 1.0.0's did not. Listed, a program whose value means
    /// what 1.0.0 meant migrates; not listed, or with another value, it is refused.</summary>
    [Fact]
    public async Task APropertyThePlansGained_IsAcceptedWhereItMeansTheOldPlan()
    {
        var release = Unchanged with { PlanFields = [MigrationHistory.EmptyValue] };
        IDisposable AsRelease100() => EarlierPlans.Without([MigrationHistory.EmptyValue with { AsBefore = _ => true }]);

        const string Max = "SELECT a.g, (SELECT MAX(b.w) FROM b WHERE b.g = a.g) AS m FROM a";
        await WriteAsync(Max, plan: AsRelease100);
        await RefusedAsync(Program(Max), Unchanged, "holds the state of another program", "please report that");
        Assert.True((await MigrateAsync(Program(Max), release)).Replanned);
        await GoesOnAsync(Program(Max));

        Directory.Delete(New, recursive: true);
        const string Count = "SELECT a.g, (SELECT COUNT(*) FROM b WHERE b.g = a.g) AS m FROM a";
        await WriteAsync(Count, plan: AsRelease100);
        await RefusedAsync(Program(Count), release, "holds the state of another program");
    }

    // An optimizer change in 1.1.0: columns no one reads are dropped before a join, so it stores less.
    private static IDisposable NoJoinPruning()
    {
        JoinColumnPruningMode.Enabled = false;
        return new Undo(() => JoinColumnPruningMode.Enabled = true);
    }

    private sealed class Undo(Action undo) : IDisposable
    {
        public void Dispose() => undo();
    }

    /// <summary>A rewrite nobody listed looks like another program, and is refused. Listed as leaving state
    /// alone when it does not, it gets past that check and is refused by the layout's.</summary>
    [Fact]
    public async Task ARewrite_IsRefusedUnlisted_AndWhenWronglyListedAsNeutral()
    {
        const string Joined = "SELECT a.g, a.v FROM a JOIN b ON a.g = b.g";
        await WriteAsync(Joined, plan: NoJoinPruning);
        await RefusedAsync(Program(Joined), Unchanged, "holds the state of another program", "please report that");

        var listed = Unchanged with { Rewrites = [new PlanRewrite("#1", "wrong: the join's state is narrower", NoJoinPruning)] };
        await RefusedAsync(Program(Joined), listed, "fingerprint mismatch");
        Assert.True(JoinColumnPruningMode.Enabled); // the switch is back

        // A program the rewrite does not touch migrates with it listed.
        Directory.Delete(Old, recursive: true);
        await WriteAsync(Totals, plan: NoJoinPruning);
        Assert.False((await MigrateAsync(Program(Totals), listed)).Replanned);
        await GoesOnAsync(Program(Totals));
    }

    // ---------------------------------------------------------------- changed results

    /// <summary>A program a change affects is refused by that change's name, with every other reason; one it
    /// does not affect migrates.</summary>
    [Fact]
    public async Task AStateChange_RefusesTheProgramsItAffects_AndNoOther()
    {
        var release = Unchanged with { StateChanges = MigrationHistory.Changes };
        const string Full = "SELECT a.g, b.w FROM a FULL JOIN b ON a.g = b.g WHERE a.g = 1";
        await WriteAsync(Full);
        await RefusedAsync(Program(Full), release, "#97: ", "start the program from empty state");
        await RefusedAsync(Program(Full.Replace("= 1", "= 2", StringComparison.Ordinal)), release, "#97: ", "holds the state of another program");

        Directory.Delete(Old, recursive: true);
        const string NoFilter = "SELECT a.g, b.w FROM a FULL JOIN b ON a.g = b.g";
        await WriteAsync(NoFilter);
        await MigrateAsync(Program(NoFilter), release);
        await GoesOnAsync(Program(NoFilter));
    }

    /// <summary>The three entries, on their own shapes: what each flags wherever it sits in the program, and
    /// the neighbour it must not. scripts/migration-history.sh checks them against the old build.</summary>
    [Theory]
    [InlineData("SELECT a.g FROM a FULL JOIN b ON a.g = b.g WHERE b.w > 1", "#97")]
    [InlineData("SELECT a.g FROM a LEFT JOIN b ON a.g = b.g WHERE b.w > 1", "")]
    [InlineData("WITH q AS (SELECT a.g FROM a FULL JOIN b ON a.g = b.g WHERE b.w > 1) SELECT COUNT(*) AS n FROM q", "#97")]
    [InlineData("SELECT g FROM a UNION ALL SELECT s.g FROM (SELECT a.g FROM a FULL JOIN b ON a.g = b.g WHERE b.w > 1) s", "#97")]
    [InlineData("SELECT a.g, (SELECT COUNT(*) FROM b WHERE b.g = a.g) AS n FROM a", "#98")]
    [InlineData("SELECT a.g, (SELECT SUM(b.w) FROM b WHERE b.g = a.g) AS n FROM a", "")]
    [InlineData("SELECT * FROM a WHERE a.g NOT IN (SELECT b.w FROM b)", "#99")]
    [InlineData("SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g)", "#99")]
    [InlineData("SELECT a.g FROM a WHERE a.g NOT IN (SELECT b.w FROM b)", "")]
    [InlineData("SELECT * FROM a WHERE a.g = 1", "")]
    public void HistoryEntries_FlagTheirShapes(string query, string flags)
    {
        var program = Program(query);
        var described = StateMigration.Describe(program.Statements, Compile(program));
        Assert.Equal(flags, string.Join(" ", MigrationHistory.Changes.Where(c => c.Affects(described)).Select(c => c.Id)));
    }

    /// <summary>A view no output reads holds no state, so what is in it affects nothing.</summary>
    [Fact]
    public async Task AChangeInAnUnreadView_AffectsNothing()
    {
        const string Unread = "CREATE VIEW unread AS SELECT a.g, b.w FROM a FULL JOIN b ON a.g = b.g WHERE a.g = 1";
        await WriteAsync(Totals, others: Unread);
        await MigrateAsync(Program(Totals, Unread), Unchanged with { StateChanges = MigrationHistory.Changes });
        await GoesOnAsync(Program(Totals, Unread));
    }

    // ---------------------------------------------------------------- an older manifest

    // 1.0.0 wrote manifest version 5 (say), in which the tick was called "at".
    private const int OldVersion = 5;

    private static readonly OldManifest TickWasAt = new(ManifestFormat.Snapshot, OldVersion, m =>
    {
        m["tick"] = m["at"]!.DeepClone();
        m.Remove("at");
    });

    private static byte[] AsOldManifest(byte[] sealedBytes, bool withTick, out ulong checksum)
    {
        var json = JsonNode.Parse(SealedFile.Open("manifest.json", sealedBytes).Span)!.AsObject();
        json["schema_version"] = OldVersion;
        if (withTick)
        {
            json["at"] = json["tick"]!.DeepClone();
            json.Remove("tick");
        }

        return SealedFile.Seal(JsonSerializer.SerializeToUtf8Bytes(json), out checksum);
    }

    [Fact]
    public async Task AnOlderManifest_IsReadByItsListedReader_AndOnlyThen()
    {
        await WriteAsync(Totals);
        var manifest = Path.Combine(Old, "snap-1", "manifest.json");
        await File.WriteAllBytesAsync(manifest, AsOldManifest(await File.ReadAllBytesAsync(manifest), true, out var checksum));
        await Snapshot.WriteCurrentPointerAsync(new LocalTableFileSystem(Old), null, "snap-1", checksum, default);

        await RefusedAsync(Program(Totals), Unchanged, $"schema version {OldVersion} not supported");
        await MigrateAsync(Program(Totals), Unchanged with { OldManifests = [TickWasAt] });

        // Outside `migrate` nothing reads it, whatever the list says.
        using (ThisRelease.Use(Unchanged with { OldManifests = [TickWasAt] }))
        {
            await Assert.ThrowsAsync<InvalidDataException>(async () => await Snapshot.ReadAsync(Compile(Program(Totals)).Circuit, Old));
        }

        await GoesOnAsync(Program(Totals));
    }

    [Fact]
    public async Task OlderParallelManifests_AreReadByTheirListedReaders()
    {
        var program = Program(Totals);
        Assert.True(SqlProgram.TryCompileParallel(program.Statements, Out, 2, out var p, ArrowSqlSnapshotCodecs.Instance));
        using (p)
        using (EngineStamp.Use(N))
        {
            p!.Table("a").Insert(1, 3);
            p.Step();
            await ParallelSnapshot.WriteAsync(p.Circuit, Old);
        }

        var parallel = Path.Combine(Old, "snap-1", "parallel.json");
        await File.WriteAllBytesAsync(parallel, AsOldManifest(await File.ReadAllBytesAsync(parallel), true, out var checksum));
        await Snapshot.WriteCurrentPointerAsync(new LocalTableFileSystem(Old), null, "snap-1", checksum, default);

        await RefusedAsync(program, Unchanged, $"has schema version {OldVersion}, not supported");
        var result = await MigrateAsync(program, Unchanged with { OldManifests = [TickWasAt with { Format = ManifestFormat.Parallel }] });
        Assert.Equal((2, 1), (result.Workers, result.Tick));
    }

    // A damaged old manifest is damage, not something to upgrade.
    [Fact]
    public async Task AnOlderManifest_IsStillCheckedAgainstItsPointer()
    {
        await WriteAsync(Totals);
        var manifest = Path.Combine(Old, "snap-1", "manifest.json");
        await File.WriteAllBytesAsync(manifest, AsOldManifest(await File.ReadAllBytesAsync(manifest), true, out _));
        await RefusedAsync(Program(Totals), Unchanged with { OldManifests = [TickWasAt] }, "manifest named by its parent");
    }

    // ---------------------------------------------------------------- the store

    [Fact]
    public async Task BatchesOnlyInTheJournal_AreRefused()
    {
        await WriteAsync(Totals);
        var journal = new TickJournal(new LocalTableFileSystem(Old));

        // One the checkpoint covers, left by a truncation that did not finish, does not matter.
        await journal.AppendAsync([new JournalTick(1, "a", "0")]);
        await MigrateAsync(Program(Totals), Unchanged, check: true);

        await journal.AppendAsync([new JournalTick(2, "a", "1"), new JournalTick(3, "a", "2")]);
        await RefusedAsync(Program(Totals), Unchanged, "1 batch(es) after the checkpoint at tick 1, up to tick 3", "POST /checkpoint");

        File.Delete(Path.Combine(Old, "current.txt"));
        Directory.Delete(Path.Combine(Old, "snap-1"), recursive: true);
        await RefusedAsync(Program(Totals), Unchanged, "holds only a journal", "POST /checkpoint");
    }

    /// <summary>A WalRecorder's log may share the directory with its snapshots. Input it holds past the
    /// checkpoint is refused, not dropped; a log the checkpoint covers does not matter.</summary>
    [Fact]
    public async Task InputPastTheCheckpointInASharedLog_IsRefused()
    {
        async Task Record(int from, bool snapshot)
        {
            using var stamp = EngineStamp.Use(N);
            var p = Compile(Program(Totals));
            await using var wal = await WalRecorder.CreateAsync(p, Old, Old);
            for (var i = from; i < from + 3; i++)
            {
                p.Table("a").Insert(i % 2, i);
                p.Table("b").Insert(i % 3, i, null);
            }

            await wal.StepAsync();
            if (snapshot)
            {
                await wal.WriteSnapshotAsync();
            }
        }

        await Record(1, snapshot: true);
        await MigrateAsync(Program(Totals), Unchanged, check: true);
        await Record(4, snapshot: false);
        await RefusedAsync(Program(Totals), Unchanged, "holds input up to tick 2, after the checkpoint at tick 1", "WriteSnapshotAsync");
        await Record(7, snapshot: true);
        Assert.Equal(3, (await MigrateAsync(Program(Totals), Unchanged)).Tick);

        // A log that cannot be read may hold anything.
        Directory.Delete(New, recursive: true);
        var manifest = Path.Combine(Old, "manifest.json");
        await File.WriteAllTextAsync(manifest, "{}");
        await RefusedAsync(Program(Totals), Unchanged, "manifest.json");

        // So may one that lost its manifest, but not the empty files a first start leaves before it writes one.
        File.Delete(manifest);
        await RefusedAsync(Program(Totals), Unchanged, "but no manifest.json");
        foreach (var segment in Directory.EnumerateFiles(Old, "*.arrows").ToList())
        {
            File.Delete(segment);
        }

        var first = Path.Combine(Old, "a.0.arrows");
        await File.WriteAllTextAsync(first, "x");
        await RefusedAsync(Program(Totals), Unchanged, "but no manifest.json");
        await File.WriteAllTextAsync(first, "");
        await MigrateAsync(Program(Totals), Unchanged);
    }

    /// <summary>A log whose process ended without closing it counts no ticks of its last segment, whose files may
    /// hold input all the same.</summary>
    [Fact]
    public async Task ALogThatWasNotClosed_IsRefusedIfItHoldsInput()
    {
        using (EngineStamp.Use(N))
        {
            var p = Compile(Program(Totals));
            await using var wal = await WalRecorder.CreateAsync(p, Old, Old);
            p.Table("a").Insert(1, 1);
            await wal.StepAsync();
            await wal.WriteSnapshotAsync();

            // The store as a crash now would leave it: the new segment is open and empty.
            await MigrateAsync(Program(Totals), Unchanged, check: true);

            // And as a crash after another tick would, had its input reached the disk.
            var segment = Directory.EnumerateFiles(Old, "a.*.arrows").Single();
            var crashed = Path.Combine(_root, "crashed");
            foreach (var file in Directory.EnumerateFiles(Old, "*", SearchOption.AllDirectories))
            {
                var to = Path.Combine(crashed, Path.GetRelativePath(Old, file));
                Directory.CreateDirectory(Path.GetDirectoryName(to)!);
                if (new FileInfo(file).Length == 0)
                {
                    await File.WriteAllBytesAsync(to, []); // the open segment's, which the log holds locked
                }
                else
                {
                    File.Copy(file, to);
                }
            }

            await File.WriteAllTextAsync(Path.Combine(crashed, Path.GetFileName(segment)), "input");
            await wal.DisposeAsync();
            Directory.Delete(Old, recursive: true);
            Directory.Move(crashed, Old);
        }

        await RefusedAsync(Program(Totals), Unchanged, "was not closed", "push it again");
    }

    /// <summary>A segment newer than any the manifest names was begun when the manifest could not be written, and may
    /// hold input. An older one is left from a snapshot that covers it.</summary>
    [Fact]
    public async Task ASegmentTheLogDoesNotName_IsRefusedIfItIsNewer()
    {
        using (EngineStamp.Use(N))
        {
            var p = Compile(Program(Totals));
            await using var wal = await WalRecorder.CreateAsync(p, Old, Old);
            p.Table("a").Insert(1, 1);
            await wal.StepAsync();
            await wal.WriteSnapshotAsync();
        }

        await File.WriteAllTextAsync(Path.Combine(Old, "a.0.arrows"), "input");
        await File.WriteAllTextAsync(Path.Combine(Old, "a.2.arrows"), "");
        await MigrateAsync(Program(Totals), Unchanged, check: true);
        await File.WriteAllTextAsync(Path.Combine(Old, "a.2.arrows"), "input");
        await RefusedAsync(Program(Totals), Unchanged, "'a.2.arrows' holds input it does not count");
    }

    [Fact]
    public async Task AStoreWithNoCheckpoint_IsRefused()
    {
        await RefusedAsync(Program(Totals), Unchanged, "there is no checkpoint directory");
        Directory.CreateDirectory(Old);
        await RefusedAsync(Program(Totals), Unchanged, "there is no committed checkpoint");
        await File.WriteAllTextAsync(Path.Combine(Old, "manifest.json"), "{}");
        await RefusedAsync(Program(Totals), Unchanged, "write-ahead log");
    }

    [Theory]
    [InlineData("release 0.9.0", "migrates only from release 1.0.0")]
    [InlineData("release 1.0.0-rc1", "migrates only from release 1.0.0")]
    [InlineData("commit aaaa", "migrates only from release 1.0.0")]
    [InlineData(Next, "there is nothing to migrate")]
    public async Task OnlyThePreviousReleasesState_IsMigrated(string stamp, string reason)
    {
        await WriteAsync(Totals, stamp);
        await RefusedAsync(Program(Totals), Unchanged, reason);
    }

    [Fact]
    public async Task ABuildWithNoEarlierRelease_MigratesNothing()
    {
        await WriteAsync(Totals);
        if (ThisRelease.From is null)
        {
            var e = await Assert.ThrowsAsync<MigrationRefusedException>(() => StateMigration.RunAsync(Program(Totals), Old, New, check: false));
            Assert.Contains("no earlier release", e.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task StateAcceptedFromAnotherBuild_IsRefused()
    {
        var p = Compile(Program(Totals));
        Push(p, 1);
        p.Circuit.AcceptedStamps = ["commit aaaa"];
        using (EngineStamp.Use(N))
        {
            await Snapshot.WriteAsync(p.Circuit, Old);
        }

        await RefusedAsync(Program(Totals), Unchanged, "accepted by a development override: commit aaaa");
    }

    /// <summary>Each worker's manifest answers for its own state.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task OneWorkersStateAcceptedFromAnotherBuild_IsRefused(int worker)
    {
        var program = Program(Totals);
        Assert.True(SqlProgram.TryCompileParallel(program.Statements, program.OutputViews, 2, out var p, ArrowSqlSnapshotCodecs.Instance));
        using (p)
        {
            p!.Table("a").Push([(new object?[] { 1, 1 }, 1L), (new object?[] { 2, 1 }, 1L)]);
            p.Step();
            p.Circuit.Replicas[worker].AcceptedStamps = ["commit aaaa"];
            using var stamp = EngineStamp.Use(N);
            await ParallelSnapshot.WriteAsync(p.Circuit, Old);
        }

        await RefusedAsync(program, Unchanged, "accepted by a development override: commit aaaa");
    }

    [Fact]
    public async Task Damage_IsRefused_ExceptInAnOlderSnapshot()
    {
        await WriteAsync(Totals);
        await using (var older = File.Create(Path.Combine(Directory.CreateDirectory(Path.Combine(Old, "snap-0")).FullName, "manifest.json")))
        {
            older.Write("half deleted"u8);
        }

        await MigrateAsync(Program(Totals), Unchanged, check: true);
        var run = Directory.EnumerateFiles(Path.Combine(Old, "runs"), "*", SearchOption.AllDirectories).First();
        var bytes = await File.ReadAllBytesAsync(run);
        bytes[bytes.Length / 2] ^= 1;
        await File.WriteAllBytesAsync(run, bytes);
        await RefusedAsync(Program(Totals), Unchanged, "damaged: runs/");
    }

    /// <summary>An older snapshot shares runs/ with the committed one: damage in a run only it names does not
    /// matter.</summary>
    [Fact]
    public async Task DamageInARunOnlyAnOlderSnapshotNames_IsNoReasonToRefuse()
    {
        await WriteAsync(Totals);
        var p = Compile(Program(Totals));
        Push(p, 1);
        Push(p, 4);
        var alone = Path.Combine(_root, "alone"); // the second checkpoint in its own store, so it reuses no run
        using (EngineStamp.Use(N))
        {
            await Snapshot.WriteAsync(p.Circuit, alone);
        }

        foreach (var file in Directory.EnumerateFiles(alone, "*", SearchOption.AllDirectories).ToList())
        {
            var to = Path.Combine(Old, Path.GetRelativePath(alone, file));
            Directory.CreateDirectory(Path.GetDirectoryName(to)!);
            File.Move(file, to, overwrite: true); // the pointer
        }

        var run = Directory.EnumerateFiles(Path.Combine(Old, "runs", "snap-1"), "*", SearchOption.AllDirectories).First();
        var bytes = await File.ReadAllBytesAsync(run);
        bytes[bytes.Length / 2] ^= 1;
        await File.WriteAllBytesAsync(run, bytes);
        Assert.Contains((await CheckpointVerifier.VerifyAsync(Old)).Problems, x => x.Path.StartsWith("runs/snap-1/", StringComparison.Ordinal));
        Assert.Equal(2, (await MigrateAsync(Program(Totals), Unchanged)).Tick);
    }

    [Fact]
    public async Task TheNewDirectory_MustBeNew_AndOutsideTheOld()
    {
        await WriteAsync(Totals);
        using var stamp = EngineStamp.Use(Next);
        using var from = ThisRelease.Use(Unchanged);
        async Task Refused(string dir, string reason)
        {
            var e = await Assert.ThrowsAsync<MigrationRefusedException>(() => StateMigration.RunAsync(Program(Totals), Old, dir, check: false));
            Assert.Contains(reason, e.Message, StringComparison.Ordinal);
        }

        await Refused(Old, "is inside the old one");
        await Refused(Path.Combine(Old, "x"), "is inside the old one");
        await Refused(Directory.CreateDirectory(New).FullName, "exists");
        await Refused(Path.Combine(_root, "no", "where"), "does not exist");

        // Everything is inside the root, whose name already ends in a separator.
        var e = await Assert.ThrowsAsync<MigrationRefusedException>(
            () => StateMigration.RunAsync(Program(Totals), Path.GetPathRoot(_root)!, Old + "3", check: false));
        Assert.Contains("is inside the old one", e.Message, StringComparison.Ordinal);
        await StateMigration.RunAsync(Program(Totals), Old, Old + "2", check: false); // beside it, by a longer name
        Assert.True((await CheckpointVerifier.VerifyAsync(Old + "2")).Ok);
    }

    /// <summary>A link that leads into the old store does not hide that the new directory would be in it, wherever
    /// in either path it is; one that leads elsewhere is fine.</summary>
    [Fact]
    public async Task ALinkIntoTheOldDirectory_IsSeenThrough()
    {
        if (OperatingSystem.IsWindows())
        {
            return; // making a link needs a privilege there
        }

        await WriteAsync(Totals);
        var before = Files(Old);
        using var stamp = EngineStamp.Use(Next);
        using var from = ThisRelease.Use(Unchanged);
        string Link(string name, string target) => Directory.CreateSymbolicLink(Path.Combine(_root, name), target).FullName;
        var toOld = Link("to-old", Old);
        var toLink = Link("to-link", "to-old"); // relative, to another link
        var toRun = Link("to-runs", Path.Combine(toOld, "runs")); // through a link in the target's own path
        foreach (var (oldDir, newDir) in new[]
                 {
                     (Old, Path.Combine(toOld, "new")), (Old, Path.Combine(toLink, "new")), (Old, Path.Combine(toRun, "new")),
                     (toOld, Path.Combine(Old, "new")),
                 })
        {
            var e = await Assert.ThrowsAsync<MigrationRefusedException>(() => StateMigration.RunAsync(Program(Totals), oldDir, newDir, check: false));
            Assert.Contains("is inside the old one", e.Message, StringComparison.Ordinal);
        }

        Assert.Equal(before, Files(Old));
        var nowhere = Link("nowhere", Path.Combine(_root, "gone"));
        var there = await Assert.ThrowsAsync<MigrationRefusedException>(() => StateMigration.RunAsync(Program(Totals), Old, nowhere, check: false));
        Assert.Contains("exists; name a directory that does not", there.Message, StringComparison.Ordinal);

        var elsewhere = Link("elsewhere", Directory.CreateDirectory(Path.Combine(_root, "volume")).FullName);
        await StateMigration.RunAsync(Program(Totals), toOld, Path.Combine(elsewhere, "new"), check: false);
        Assert.True((await CheckpointVerifier.VerifyAsync(Path.Combine(_root, "volume", "new"))).Ok);
    }

    /// <summary>A name that differs only in case or in Unicode form is the old directory where the file system says
    /// so, and another one where it does not.</summary>
    [Theory]
    [InlineData("store", "STORE")]
    [InlineData("caf\u00e9", "cafe\u0301")]
    [InlineData("caf\u00e9", "CAFE\u0301")]
    public async Task ANameThatDiffersInCaseOrForm_IsTheOldDirectory_OnlyIfTheFileSystemSaysSo(string name, string alias)
    {
        await WriteAsync(Totals);
        using var stamp = EngineStamp.Use(Next);
        using var from = ThisRelease.Use(Unchanged);
        var old = Path.Combine(_root, name);
        Directory.Move(Old, old);
        var upper = Path.Combine(_root, alias);
        var newDir = Path.Combine(upper, "new");
        if (Directory.Exists(upper))
        {
            foreach (var (oldDir, inside) in new[] { (old, newDir), (upper, Path.Combine(old, "new")), (old, upper) })
            {
                var e = await Assert.ThrowsAsync<MigrationRefusedException>(() => StateMigration.RunAsync(Program(Totals), oldDir, inside, check: false));
                Assert.Contains("is inside the old one", e.Message, StringComparison.Ordinal);
            }

            return;
        }

        Directory.CreateDirectory(upper);
        await StateMigration.RunAsync(Program(Totals), old, newDir, check: false);
        Assert.True((await CheckpointVerifier.VerifyAsync(newDir)).Ok);
    }

    /// <summary>The device is part of a directory's identity: file systems number their inodes alike.</summary>
    [Fact]
    public void OnLinux_DirectoriesWithOneInodeNumber_AreToldApartByDevice()
    {
        if (OperatingSystem.IsLinux())
        {
            // The roots of both are inode 1.
            var (proc, sys) = (LocalDirectoryIdentity.DeviceAndInode("/proc"), LocalDirectoryIdentity.DeviceAndInode("/sys"));
            Assert.Equal(proc.Inode, sys.Inode);
            Assert.NotEqual(proc.Device, sys.Device);
            Assert.Equal(proc, LocalDirectoryIdentity.DeviceAndInode("/proc/sys/.."));
        }
    }

    /// <summary>A directory of the old store that is a link elsewhere (or is mounted elsewhere too, which a test
    /// cannot set up) is part of the store there as well.</summary>
    [Fact]
    public async Task ADirectoryOfTheOldStoreKeptElsewhere_IsStillInsideIt()
    {
        if (OperatingSystem.IsWindows())
        {
            return; // making a link needs a privilege there
        }

        await WriteAsync(Totals);
        using var stamp = EngineStamp.Use(Next);
        using var from = ThisRelease.Use(Unchanged);
        var volume = Directory.CreateDirectory(Path.Combine(_root, "volume")).FullName;
        var runs = Path.Combine(volume, "runs");
        Directory.Move(Path.Combine(Old, "runs"), runs);
        Directory.CreateSymbolicLink(Path.Combine(Old, "runs"), runs);
        Directory.CreateSymbolicLink(Path.Combine(Old, "loop"), Old); // is followed once
        var deeper = Directory.EnumerateDirectories(runs).First();
        foreach (var inside in new[] { runs, deeper })
        {
            var e = await Assert.ThrowsAsync<MigrationRefusedException>(
                () => StateMigration.RunAsync(Program(Totals), Old, Path.Combine(inside, "new"), check: false));
            Assert.Contains("is inside the old one", e.Message, StringComparison.Ordinal);
        }

        await StateMigration.RunAsync(Program(Totals), Old, Path.Combine(volume, "new"), check: false); // beside it
        Assert.True((await CheckpointVerifier.VerifyAsync(Path.Combine(volume, "new"))).Ok);
    }

    /// <summary>A parent that may be passed through but not listed does not hide which directory is which.</summary>
    [Fact]
    public async Task AParentThatCannotBeListed_HidesNothing()
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        await WriteAsync(Totals);
        using var stamp = EngineStamp.Use(Next);
        using var from = ThisRelease.Use(Unchanged);
        var parent = Directory.CreateDirectory(Path.Combine(_root, "parent")).FullName;
        var (old, outside) = (Path.Combine(parent, "old"), Directory.CreateDirectory(Path.Combine(parent, "out")).FullName);
        Directory.Move(Old, old);
        var locked = Path.Combine(old, "locked"); // nor can this one in the store, so only the way up shows what is in it
        var inLocked = Directory.CreateDirectory(Path.Combine(locked, "a", "b")).FullName;
        var link = Directory.CreateSymbolicLink(Path.Combine(_root, "to-locked"), inLocked).FullName;
        File.SetUnixFileMode(locked, UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        File.SetUnixFileMode(parent, UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        try
        {
            foreach (var inside in new[] { Path.Combine(old, "runs"), inLocked, link })
            {
                var e = await Assert.ThrowsAsync<MigrationRefusedException>(
                    () => StateMigration.RunAsync(Program(Totals), old, Path.Combine(inside, "new"), check: false));
                Assert.Contains("is inside the old one", e.Message, StringComparison.Ordinal);
            }

            await StateMigration.RunAsync(Program(Totals), old, Path.Combine(outside, "new"), check: false);
        }
        finally
        {
            File.SetUnixFileMode(parent, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
            File.SetUnixFileMode(locked, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        }
    }

    /// <summary>The Windows ways to name one directory twice.</summary>
    [Fact]
    public async Task OnWindows_ADevicePathIsTheSameDirectory()
    {
        if (!OperatingSystem.IsWindows())
        {
            return;
        }

        await WriteAsync(Totals);
        using var stamp = EngineStamp.Use(Next);
        using var from = ThisRelease.Use(Unchanged);
        foreach (var (oldDir, newDir) in new[] { (Old, @"\\?\" + Path.Combine(Old, "new")), (@"\\?\" + Old, Path.Combine(Old, "new")) })
        {
            var e = await Assert.ThrowsAsync<MigrationRefusedException>(() => StateMigration.RunAsync(Program(Totals), oldDir, newDir, check: false));
            Assert.Contains("is inside the old one", e.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>What migrating does not need, it does not enter: an old snapshot nobody can read is no reason to
    /// refuse.</summary>
    [Fact]
    public async Task AnUnreadableOlderSnapshot_DoesNotMatter()
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        await WriteAsync(Totals);
        var unreadable = new[] { Path.Combine(Old, "snap-0"), Path.Combine(Old, "runs", "snap-0") };
        foreach (var dir in unreadable)
        {
            Directory.CreateDirectory(dir);
            File.SetUnixFileMode(dir, UnixFileMode.None);
        }

        try
        {
            Assert.Equal(1, (await MigrateAsync(Program(Totals), Unchanged)).Tick);
        }
        finally
        {
            foreach (var dir in unreadable)
            {
                File.SetUnixFileMode(dir, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
            }
        }
    }

    /// <summary>Any name the file system takes will do, however long.</summary>
    [Fact]
    public async Task ANewDirectoryWithALongName_IsWritten()
    {
        await WriteAsync(Totals);
        using var stamp = EngineStamp.Use(Next);
        using var from = ThisRelease.Use(Unchanged);
        var newDir = Path.Combine(_root, new string('n', OperatingSystem.IsWindows() ? 100 : 250));
        await StateMigration.RunAsync(Program(Totals), Old, newDir, check: false);
        Assert.True((await CheckpointVerifier.VerifyAsync(newDir)).Ok);
    }

    /// <summary>The rename into place that cannot be made durable is undone; when that fails, or cannot be made
    /// durable either, the migrated checkpoint stays and the failure says where it is.</summary>
    [Theory]
    [InlineData("undone")]
    [InlineData("rename back fails")]
    [InlineData("rename back not durable")]
    [InlineData("rename back not durable, by another error")]
    public async Task ARenameThatCannotBeMadeDurable_IsUndone_OrReported(string undo)
    {
        await WriteAsync(Totals);
        var said = "";
        var renamed = false;
        LocalFileFaults.Mutating = (op, path) =>
        {
            if (op == LocalFileOp.Sync && path == New)
            {
                renamed = true;
                throw new IOException("sync failed");
            }

            if (renamed && undo == "rename back not durable, by another error" && op == LocalFileOp.Sync && path.StartsWith(Staging, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("not an I/O error");
            }

            if (renamed && path.StartsWith(Staging, StringComparison.Ordinal)
                && ((undo == "rename back fails" && op == LocalFileOp.Rename) || (undo == "rename back not durable" && op == LocalFileOp.Sync)))
            {
                throw new IOException("undo failed");
            }
        };
        try
        {
            var e = await Assert.ThrowsAnyAsync<IOException>(() => MigrateAsync(Program(Totals), Unchanged));
            Assert.Contains("sync failed", e.Message, StringComparison.Ordinal);
            Assert.Equal(undo != "undone", e is MigrationNotDurableException);
            said = e.Message;
        }
        finally
        {
            LocalFileFaults.Mutating = null;
        }

        Assert.True(renamed);
        var left = Directory.EnumerateDirectories(_root).SingleOrDefault(d => d != Old);
        Assert.Equal(undo switch { "undone" => null, "rename back fails" => New, _ => left }, left);
        Assert.Equal(undo == "undone", left is null);
        if (left is not null)
        {
            Assert.Contains($"'{left}'", said, StringComparison.Ordinal);
            Assert.Contains($"'{New}'", said, StringComparison.Ordinal);
            if (left != New)
            {
                Directory.Move(left, New);
            }

            await GoesOnAsync(Program(Totals)); // whole, as the message says
        }
    }

    /// <summary>A write that fails leaves nothing: a half-written directory with no pointer would deploy as an
    /// empty store and silently start over.</summary>
    [Fact]
    public async Task AFailedWrite_LeavesNothing()
    {
        await WriteAsync(Totals);
        var before = Files(Old);
        var writes = 0;
        LocalFileFaults.Mutating = (_, path) =>
        {
            if (path.StartsWith(Staging, StringComparison.Ordinal) && ++writes == 4)
            {
                throw new IOException("disk full");
            }
        };
        try
        {
            var e = await Assert.ThrowsAsync<IOException>(() => MigrateAsync(Program(Totals), Unchanged));
            Assert.Equal("disk full", e.Message);
        }
        finally
        {
            LocalFileFaults.Mutating = null;
        }

        Assert.Equal([Old], Directory.EnumerateFileSystemEntries(_root));
        Assert.Equal(before, Files(Old));
    }

    /// <summary>When what a failed write left cannot be removed either, the failure still says what went wrong
    /// first, and where the rest is.</summary>
    [Fact]
    public async Task AFailedWriteThatCannotBeRemoved_SaysBothAndWhere()
    {
        await WriteAsync(Totals);
        var writes = 0;
        LocalFileFaults.Mutating = (op, path) =>
        {
            if (path.StartsWith(Staging, StringComparison.Ordinal) && ++writes >= 4)
            {
                throw new IOException(op == LocalFileOp.Delete ? "no permission" : "disk full");
            }
        };
        try
        {
            var e = await Assert.ThrowsAsync<MigrationLeftFilesException>(() => MigrateAsync(Program(Totals), Unchanged));
            Assert.StartsWith("disk full", e.Message, StringComparison.Ordinal);
            Assert.Contains("no permission", e.Message, StringComparison.Ordinal);
            Assert.Contains($"'{Directory.EnumerateDirectories(_root).Single(d => d != Old)}'", e.Message, StringComparison.Ordinal);
        }
        finally
        {
            LocalFileFaults.Mutating = null;
        }
    }

    /// <summary>What was written is read back and checked before the new directory appears.</summary>
    [Fact]
    public async Task AWriteTheDiskChanged_IsCaughtBeforeTheNewDirectoryAppears()
    {
        await WriteAsync(Totals);
        var damaged = 0;
        LocalFileFaults.Mutating = (_, path) =>
        {
            // The state files are complete once the pointer is written.
            if (path.StartsWith(Staging, StringComparison.Ordinal) && path.Contains("current.txt", StringComparison.Ordinal)
                && Interlocked.Exchange(ref damaged, 1) == 0)
            {
                var partial = Directory.EnumerateDirectories(_root, StagingDirs).Single();
                var run = Directory.EnumerateFiles(Path.Combine(partial, "runs"), "*", SearchOption.AllDirectories).First();
                var bytes = File.ReadAllBytes(run);
                bytes[bytes.Length / 2] ^= 1;
                File.WriteAllBytes(run, bytes);
            }
        };
        try
        {
            var e = await Assert.ThrowsAnyAsync<Exception>(() => MigrateAsync(Program(Totals), Unchanged));
            Assert.Contains("the migrated checkpoint does not verify", e.Message, StringComparison.Ordinal);
        }
        finally
        {
            LocalFileFaults.Mutating = null;
        }

        Assert.Equal([Old], Directory.EnumerateFileSystemEntries(_root));
    }

    /// <summary>A plain restore of the previous release's state is refused still, and points here.</summary>
    [Fact]
    public async Task ARestoreOfThePreviousReleasesState_IsRefused_AndNamesMigrate()
    {
        await WriteAsync(Totals);
        using var stamp = EngineStamp.Use(Next);
        async Task<string> RefusalAsync() =>
            (await Assert.ThrowsAsync<InvalidDataException>(async () => await Snapshot.ReadAsync(Compile(Program(Totals)).Circuit, Old))).Message;
        Assert.DoesNotContain("migrate", await RefusalAsync(), StringComparison.Ordinal);
        using var from = ThisRelease.Use(Unchanged);
        Assert.Contains("DbspNet.Server migrate", await RefusalAsync(), StringComparison.Ordinal);
    }
}
