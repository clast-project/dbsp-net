// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// What a snapshot records about who wrote it (docs/persistence.md, "Format compatibility"; issue #105):
//   - the fingerprint of the whole optimized plan: a snapshot of another query is refused, however
//     small the difference, and the same program's restores in another process and at another W;
//   - the release stamp: a snapshot another build wrote is refused, unless the development override
//     names exactly that build, and then every later snapshot says so.
using System.Diagnostics;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Circuit;
using DbspNet.Core.IO;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.IO.Local;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Persistence;

public sealed class StateVersioningTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dbspnet-versioning-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_dir))
        {
            TestDirectory.Delete(_dir);
        }
    }

    private static readonly string[] Tables =
    [
        "CREATE TABLE a (g INT NOT NULL, v INT NOT NULL)",
        "CREATE TABLE b (g INT NOT NULL, w INT)",
    ];

    private static readonly HashSet<string> Out = new(["o"], StringComparer.Ordinal);

    private static string[] Program(string query) => [.. Tables, "CREATE VIEW o AS " + query];

    private static CompiledProgram Serial(string query) =>
        SqlProgram.Compile(Program(query), Out, ArrowSqlSnapshotCodecs.Instance);

    private static ParallelCompiledProgram Parallel(string query, int workers)
    {
        Assert.True(SqlProgram.TryCompileParallel(Program(query), Out, workers, out var p, ArrowSqlSnapshotCodecs.Instance));
        return p!;
    }

    private static CompiledProgram Drive(CompiledProgram p)
    {
        p.Table("a").Insert(1, 3);
        p.Table("a").Insert(2, 9);
        p.Table("b").Insert(1, 7);
        p.Step();
        return p;
    }

    private static string Rows(CompiledProgram p) => string.Join(" ", p.Outputs["o"].CurrentView.Select(e => e.Key.ToString()).Order(StringComparer.Ordinal));

    private static string Rows(ParallelCompiledProgram p) => string.Join(" ", p.Outputs["o"].CurrentView.Select(e => e.Key.ToString()).Order(StringComparer.Ordinal));

    // ---------------------------------------------------------------- another query's state

    /// <summary>Issue #105's three cases: each restored without an error before manifest 9.</summary>
    public static TheoryData<string, string> TheIssuesCases() => new()
    {
        { "SELECT g, v FROM a WHERE g = 1", "SELECT g, v FROM a WHERE g = 2" },
        { "SELECT g, v + 1 AS v FROM a", "SELECT g, v + 2 AS v FROM a" },
        { "SELECT g, SUM(v) AS s FROM a WHERE v > 0 GROUP BY g", "SELECT g, SUM(v) AS s FROM a WHERE v > 5 GROUP BY g" },
    };

    [Theory]
    [MemberData(nameof(TheIssuesCases))]
    public async Task AnotherQuerysSnapshot_IsRefused(string wrote, string restores)
    {
        var writer = Drive(Serial(wrote));
        await Snapshot.WriteAsync(writer.Circuit, _dir);

        // The operators are the same, so nothing but the plan fingerprint can tell.
        var reader = Serial(restores);
        Assert.Equal(
            SnapshotManifest.ComputeCircuitFingerprint(writer.Circuit), SnapshotManifest.ComputeCircuitFingerprint(reader.Circuit));
        Assert.Equal(
            SnapshotManifest.ComputeSchemaFingerprint(writer.Circuit), SnapshotManifest.ComputeSchemaFingerprint(reader.Circuit));

        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await Snapshot.ReadAsync(reader.Circuit, _dir));
        Assert.Contains("plan fingerprint mismatch", e.Message, StringComparison.Ordinal);
        Assert.Contains(writer.Circuit.PlanFingerprint!, e.Message, StringComparison.Ordinal);
        Assert.Contains(reader.Circuit.PlanFingerprint!, e.Message, StringComparison.Ordinal);
        Assert.Contains("start the program from empty state", e.Message, StringComparison.Ordinal);
        Assert.Equal(0, reader.Circuit.TickCount); // nothing restored
    }

    [Theory]
    [MemberData(nameof(TheIssuesCases))]
    public async Task AnotherQuerysParallelSnapshot_IsRefused_RestoredOrResharded(string wrote, string restores)
    {
        using (var writer = Parallel(wrote, 3))
        {
            writer.Table("a").Insert(1, 3);
            writer.Step();
            await ParallelSnapshot.WriteAsync(writer.Circuit, _dir);
        }

        using var same = Parallel(restores, 3);
        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelSnapshot.ReadAsync(same.Circuit, _dir));
        Assert.Contains("plan fingerprint mismatch", e.Message, StringComparison.Ordinal);

        using var fewer = Parallel(restores, 2);
        e = await Assert.ThrowsAsync<InvalidDataException>(
            async () => await ParallelReshard.RewriteAsync(new LocalTableFileSystem(_dir), fewer));
        Assert.Contains("plan fingerprint mismatch", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ASingleQuerysSnapshot_IsRefusedByAnother()
    {
        static CompiledQuery Compile(string query, CompileOptions? options = null) =>
            PlanToCircuit.Compile(Plan(query), ArrowSqlSnapshotCodecs.Instance, options ?? new CompileOptions { StoredOutput = true });

        var writer = Compile("SELECT g, SUM(v) AS s FROM a WHERE v > 0 GROUP BY g");
        writer.Table("a").Insert(1, 3);
        writer.Step();
        await Snapshot.WriteAsync(writer.Circuit, _dir);

        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await Snapshot.ReadAsync(
            Compile("SELECT g, SUM(v) AS s FROM a WHERE v > 5 GROUP BY g").Circuit, _dir));
        Assert.Contains("plan fingerprint mismatch", e.Message, StringComparison.Ordinal);

        // The same query compiled to other operators: laid out differently, so refused as that.
        e = await Assert.ThrowsAsync<InvalidDataException>(async () => await Snapshot.ReadAsync(
            Compile("SELECT g, SUM(v) AS s FROM a WHERE v > 0 GROUP BY g", new CompileOptions { StoredOutput = true, TraceFamily = TraceFamily.Spine }).Circuit, _dir));
        Assert.Contains("operator fingerprint mismatch", e.Message, StringComparison.Ordinal);
    }

    /// <summary>The same query under another plan-shaping setting: the refusal must not blame the query alone.</summary>
    [Fact]
    public async Task TheSameQueryPlannedUnderAnotherSetting_IsRefused_NamingTheSetting()
    {
        const string Q = "SELECT a.g, COUNT(*) AS n FROM a LEFT JOIN b ON a.g = b.g GROUP BY a.g";
        await Snapshot.WriteAsync(Drive(Serial(Q)).Circuit, _dir);

        CompiledProgram signed;
        SignedInputsMode.Enabled = true;
        try
        {
            signed = Serial(Q);
        }
        finally
        {
            SignedInputsMode.Reset();
        }

        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await Snapshot.ReadAsync(signed.Circuit, _dir));
        Assert.Contains("plan fingerprint mismatch", e.Message, StringComparison.Ordinal);
        Assert.Contains("DBSPNET_SIGNED_INPUTS", e.Message, StringComparison.Ordinal);
        Assert.Contains("under the settings it was written with", e.Message, StringComparison.Ordinal);
        await Snapshot.ReadAsync(Serial(Q).Circuit, _dir); // and that restores it
    }

    [Fact]
    public async Task AWalsSnapshot_GetsTheFullCheck_ThoughTheWalReplaysIntoAnotherQuery()
    {
        var wal = new InMemoryTableFileSystem();
        var snapshots = new InMemoryTableFileSystem();
        var first = Serial("SELECT g, v FROM a WHERE g = 1");
        await using (var recorder = await WalRecorder.CreateAsync(first, wal, snapshots))
        {
            first.Table("a").Insert(1, 3);
            first.Table("a").Insert(2, 9);
            await recorder.StepAsync();
        }

        // No snapshot: the recorded input replays into the changed query, as the WAL is meant to.
        var second = Serial("SELECT g, v FROM a WHERE g = 2");
        await using (var recorder = await WalRecorder.CreateAsync(second, wal, snapshots))
        {
            Assert.Equal("(2, 9)", Rows(second));
            await recorder.WriteSnapshotAsync();
        }

        var e = await Assert.ThrowsAsync<InvalidDataException>(
            async () => await WalRecorder.CreateAsync(Serial("SELECT g, v FROM a WHERE g = 1"), wal, snapshots));
        Assert.Contains("snapshot plan fingerprint mismatch", e.Message, StringComparison.Ordinal);
    }

    // ---------------------------------------------------------------- the same program's state

    // Every kind of thing a fingerprint could take from the process or the worker count: shared and
    // recursive-free CTEs, joins, padding, constants of each type.
    private const string Broad =
        "WITH c AS (SELECT g, SUM(v) AS s FROM a WHERE v > 0 GROUP BY g) " +
        "SELECT x.g, x.s, b.w, CASE WHEN x.s > 2.5 THEN 'big' ELSE 'small' END AS k, y.s AS s2 " +
        "FROM c x JOIN c y ON x.g = y.g LEFT JOIN b ON b.g = x.g";

    /// <summary>The child of the tests below: compile <see cref="Broad"/>, restore the snapshot at
    /// <paramref name="dir"/>, re-sharding it if it has another worker count, and print the plan's
    /// fingerprint and the view.</summary>
    internal static async Task<int> RestoreChildAsync(string dir, int workers)
    {
        var store = new SnapshotCheckpointStore(new LocalTableFileSystem(dir));
        if (workers == 1)
        {
            var p = Serial(Broad);
            await store.TryRestoreAsync(p.Circuit, default);
            Console.WriteLine($"{p.Circuit.PlanFingerprint} {p.Circuit.TickCount} {Rows(p)}");
            return 0;
        }

        using var q = Parallel(Broad, workers);
        await store.ReshardAsync(q, default);
        await store.TryRestoreAsync(q.Circuit, default);
        Console.WriteLine($"{q.Circuit.PlanFingerprint} {q.Circuit.TickCount} {Rows(q)}");
        return 0;
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(3, 3)]
    [InlineData(3, 2)]
    [InlineData(2, 4)]
    public async Task TheSameProgram_RestoresInAnotherProcess_AndAtAnotherWorkerCount(int wrote, int restores)
    {
        string expected;
        if (wrote == 1)
        {
            var p = Drive(Serial(Broad));
            await Snapshot.WriteAsync(p.Circuit, _dir);
            expected = $"{p.Circuit.PlanFingerprint} 1 {Rows(p)}";
        }
        else
        {
            using var p = Parallel(Broad, wrote);
            p.Table("a").Insert(1, 3);
            p.Table("a").Insert(2, 9);
            p.Table("b").Insert(1, 7);
            p.Step();
            await ParallelSnapshot.WriteAsync(p.Circuit, _dir);
            expected = $"{p.Circuit.PlanFingerprint} 1 {Rows(p)}";
        }

        var psi = new ProcessStartInfo(CrashLoops.CrashHarness.DotnetHost)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        foreach (var arg in new[] { typeof(StateVersioningTests).Assembly.Location, "restore-child", _dir, $"{restores}" })
        {
            psi.ArgumentList.Add(arg);
        }

        // Another culture: no number in the fingerprint may follow it.
        psi.Environment["LC_ALL"] = "de_DE.UTF-8";
        using var child = Process.Start(psi)!;
        var stdout = child.StandardOutput.ReadToEndAsync();
        var stderr = child.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(120));
        try
        {
            await child.WaitForExitAsync(timeout.Token);
        }
        catch (OperationCanceledException)
        {
            // Cancelling only stops the wait: the child would go on using the directory the test deletes.
            child.Kill(entireProcessTree: true);
            await child.WaitForExitAsync(CancellationToken.None);
            Assert.Fail($"the child did not end within 120 s; stderr: {await stderr}");
        }

        Assert.True(child.ExitCode == 0, $"exit {child.ExitCode}: {await stderr}");
        Assert.Equal(expected, (await stdout).Trim());
        Assert.Contains("(1, 3, 7, big, 3)", expected, StringComparison.Ordinal);
    }

    [Fact]
    public void TheFingerprint_IsTheSame_AtEveryWorkerCount_AndOnEveryCompile()
    {
        var serial = Serial(Broad).Circuit.PlanFingerprint;
        Assert.Matches("^[0-9a-f]{16}$", serial);
        Assert.Equal(serial, Serial(Broad).Circuit.PlanFingerprint);
        foreach (var workers in new[] { 1, 2, 5 })
        {
            using var p = Parallel(Broad, workers);
            Assert.All(p.Circuit.Replicas, r => Assert.Equal(serial, r.PlanFingerprint));
        }
    }

    [Fact]
    public void ARecursiveQuery_HasAFingerprint()
    {
        const string Closure = "WITH RECURSIVE r AS (SELECT g, v FROM a WHERE v > 0 UNION ALL SELECT r.g, a.v FROM r JOIN a ON r.v = a.g) SELECT g, v FROM r";
        Assert.Equal(Fingerprint(Closure), Fingerprint(Closure));
        Assert.NotEqual(Fingerprint(Closure), Fingerprint(Closure.Replace("v > 0", "v > 1", StringComparison.Ordinal)));
    }

    // ---------------------------------------------------------------- what counts

    private static LogicalPlan Plan(string query, SqlDialect dialect = SqlDialect.Default, string[]? tables = null)
    {
        var program = SqlProgram.Resolve([.. tables ?? Tables, "CREATE VIEW o AS " + query], Out, dialect: dialect);
        return PlanOptimizer.Optimize(program.Views[0].Query);
    }

    private static string Fingerprint(string query, SqlDialect dialect = SqlDialect.Default, string[]? tables = null) =>
        PlanFingerprint.OfQuery(Plan(query, dialect, tables));

    [Theory]
    // Expressions and constants.
    [InlineData("SELECT g FROM a WHERE v = 1", "SELECT g FROM a WHERE v <> 1")]
    [InlineData("SELECT g, 'x' AS c FROM a", "SELECT g, 'y' AS c FROM a")]
    [InlineData("SELECT g, 1.5 AS c FROM a", "SELECT g, 1.50 AS c FROM a")]
    [InlineData("SELECT g, 1e0 AS c FROM a", "SELECT g, 2e0 AS c FROM a")]
    [InlineData("SELECT g FROM a WHERE v IN (1, 2)", "SELECT g FROM a WHERE v IN (1, 3)")]
    [InlineData("SELECT g FROM a WHERE v IN (1, 2)", "SELECT g FROM a WHERE v NOT IN (1, 2)")]
    [InlineData("SELECT CASE WHEN v > 1 THEN 1 ELSE 0 END AS c FROM a", "SELECT CASE WHEN v > 1 THEN 1 ELSE 2 END AS c FROM a")]
    [InlineData("SELECT CAST(v AS BIGINT) AS c FROM a", "SELECT CAST(v AS DOUBLE) AS c FROM a")]
    [InlineData("SELECT g, v FROM a", "SELECT v AS g, g AS v FROM a")]
    // Aggregates, windows and TOP-K.
    [InlineData("SELECT g, SUM(v) AS s FROM a GROUP BY g", "SELECT g, MAX(v) AS s FROM a GROUP BY g")]
    [InlineData("SELECT g, SUM(v) AS s FROM a GROUP BY g", "SELECT g, SUM(g) AS s FROM a GROUP BY g")]
    [InlineData("SELECT g, APPROX_PERCENTILE(v, 0.5) AS s FROM a GROUP BY g", "SELECT g, APPROX_PERCENTILE(v, 0.9) AS s FROM a GROUP BY g")]
    [InlineData("SELECT g, v FROM a ORDER BY v LIMIT 3", "SELECT g, v FROM a ORDER BY v LIMIT 4")]
    [InlineData("SELECT g, v FROM a ORDER BY v LIMIT 3", "SELECT g, v FROM a ORDER BY v DESC LIMIT 3")]
    [InlineData("SELECT g, LAG(v, 1) OVER (PARTITION BY g ORDER BY v) AS p FROM a", "SELECT g, LAG(v, 2) OVER (PARTITION BY g ORDER BY v) AS p FROM a")]
    [InlineData("SELECT g, LAG(v, 1, 0) OVER (PARTITION BY g ORDER BY v) AS p FROM a", "SELECT g, LAG(v, 1, 9) OVER (PARTITION BY g ORDER BY v) AS p FROM a")]
    [InlineData("SELECT g, SUM(v) OVER (PARTITION BY g ORDER BY v RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) AS p FROM a",
        "SELECT g, SUM(v) OVER (PARTITION BY g ORDER BY v RANGE BETWEEN 6 PRECEDING AND CURRENT ROW) AS p FROM a")]
    // Joins: the kind, the residual, and the value an unmatched outer row is padded with (#98).
    [InlineData("SELECT a.g, b.w FROM a LEFT JOIN b ON a.g = b.g", "SELECT a.g, b.w FROM a FULL JOIN b ON a.g = b.g")]
    [InlineData("SELECT a.g, b.w FROM a LEFT JOIN b ON a.g = b.g AND a.v > b.w", "SELECT a.g, b.w FROM a LEFT JOIN b ON a.g = b.g AND a.v < b.w")]
    [InlineData("SELECT g, (SELECT COUNT(*) FROM b WHERE b.g = a.g) AS n FROM a", "SELECT g, (SELECT COUNT(*) + 1 FROM b WHERE b.g = a.g) AS n FROM a")]
    // Inside a CTE's body, which the compiler optimizes on its own.
    [InlineData("WITH c AS (SELECT g FROM a WHERE v > 1) SELECT x.g FROM c x JOIN c y ON x.g = y.g",
        "WITH c AS (SELECT g FROM a WHERE v > 2) SELECT x.g FROM c x JOIN c y ON x.g = y.g")]
    // Column names, and the order of conjuncts: strict, nothing is normalized.
    [InlineData("SELECT g, v AS x FROM a", "SELECT g, v AS y FROM a")]
    [InlineData("SELECT g FROM a WHERE g > 0 AND v > 1", "SELECT g FROM a WHERE v > 1 AND g > 0")]
    public void EveryPartOfTheQuery_Counts(string one, string other) =>
        Assert.NotEqual(Fingerprint(one), Fingerprint(other));

    [Fact]
    public void ACtesBody_IsFingerprinted_AsTheCompilerOptimizesIt()
    {
        // The optimizer leaves CTE bodies to the compiler, so a change to how it rewrites one shows
        // only in the optimized body.
        const string Body = "SELECT g FROM (SELECT g, v + 1 AS w FROM a) i WHERE w > 1";
        var plan = Plan($"WITH c AS ({Body}) SELECT x.g FROM c x JOIN c y ON x.g = y.g");
        var body = SqlProgram.Resolve([.. Tables, "CREATE VIEW o AS " + Body], Out).Views[0].Query;
        var written = PlanFingerprint.Describe(PlanOptimizer.OptimizeCteBody(body));
        Assert.NotEqual(written, PlanFingerprint.Describe(body));
        Assert.Contains("cte(" + written, PlanFingerprint.Describe(plan), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("SELECT x.g, SUM(x.v) AS s FROM a x GROUP BY x.g", "SELECT y.g, SUM(y.v) AS s FROM a y GROUP BY y.g")]
    [InlineData("WITH c AS (SELECT g FROM a) SELECT x.g FROM c x JOIN c y ON x.g = y.g", "WITH d AS (SELECT g FROM a) SELECT p.g FROM d p JOIN d q ON p.g = q.g")]
    public void NamesThatOnlyGuideLookup_DoNotCount(string one, string other) =>
        Assert.Equal(Fingerprint(one), Fingerprint(other));

    [Fact]
    public void TheTablesAndTheDialect_Count()
    {
        const string Q = "SELECT g, CAST(v AS DECIMAL(10,2)) / 3 AS d FROM a";
        var plain = Fingerprint(Q);
        Assert.NotEqual(plain, Fingerprint(Q, SqlDialect.Feldera));
        Assert.NotEqual(plain, Fingerprint(Q, tables: ["CREATE TABLE a (g INT NOT NULL, v INT)"]));
        Assert.NotEqual(plain, Fingerprint(Q, tables: ["CREATE TABLE a (g INT NOT NULL, v INT NOT NULL) WITH ('append_only' = 'true')"]));
        Assert.NotEqual(
            Fingerprint(Q, tables: ["CREATE TABLE a (g INT NOT NULL, v INT NOT NULL LATENESS 5)"]),
            Fingerprint(Q, tables: ["CREATE TABLE a (g INT NOT NULL, v INT NOT NULL LATENESS 6)"]));
    }

    /// <summary>A join whose pairs are spread over the workers keeps other state; every other join is written as it was
    /// before there was such a property.</summary>
    [Fact]
    public void AJoinsSpreadPairs_CountOnlyWhereTheyAreSpread()
    {
        static JoinPlan Join(string query) => Joins(Plan(query)).Single();
        static IEnumerable<JoinPlan> Joins(LogicalPlan plan) => plan switch
        {
            JoinPlan j => Joins(j.Left).Concat(Joins(j.Right)).Prepend(j),
            ProjectPlan p => Joins(p.Input),
            FilterPlan f => Joins(f.Input),
            _ => [],
        };

        var cross = Join("SELECT x.g FROM a x CROSS JOIN a y");
        Assert.False(cross.Spread);
        Assert.DoesNotContain("Spread", PlanFingerprint.Describe(cross), StringComparison.Ordinal);
        Assert.NotEqual(PlanFingerprint.OfQuery(cross), PlanFingerprint.OfQuery(cross with { Spread = true }));
        Assert.Contains("Spread=true", Fingerprinted("SELECT g FROM a x WHERE EXISTS (SELECT 1 FROM a y WHERE y.v < x.v)"), StringComparison.Ordinal);
        static string Fingerprinted(string query) => PlanFingerprint.Describe(Plan(query));
    }

    [Fact]
    public void ConstantsThatPrintAlike_AreDifferent()
    {
        static string Of(object value, SqlType type) => PlanFingerprint.OfQuery(new FilterPlan(
            new ScanPlan("t", Schema.Empty), new ResolvedLiteral(DbspNet.Sql.Parser.Ast.LiteralKind.Float, value, type)));

        var d = new SqlDoubleType(false);
        Assert.NotEqual(Of(0.0, d), Of(-0.0, d));
        Assert.NotEqual(Of(1, d), Of(1L, d));
        Assert.NotEqual(Of(1.0, d), Of(1.0f, d));

        // A string is written with its length: its text cannot imitate the structure around it.
        static string Two(string a, string b) => PlanFingerprint.Describe(new FilterPlan(
            new ScanPlan(a, Schema.Empty), new ResolvedFunctionCall(b, [], new SqlBooleanType(false))));
        Assert.NotEqual(Two("x;", "y"), Two("x", ";y"));
    }

    [Fact]
    public void OperatorNames_HoldNoAssemblyVersion()
    {
        var name = StableTypeName.Of(typeof(Dictionary<int, List<Utf8String?>[]>));
        Assert.DoesNotContain("Version=", name, StringComparison.Ordinal);
        Assert.Contains("DbspNet.Sql.TypeSystem.Utf8String", name, StringComparison.Ordinal);
        Assert.NotEqual(StableTypeName.Of(typeof(List<int>)), StableTypeName.Of(typeof(List<long>)));
        Assert.NotEqual(StableTypeName.Of(typeof(int[])), StableTypeName.Of(typeof(int[,])));
    }

    /// <summary>A hand-built circuit has no plan fingerprint, so its operators' names must tell apart the
    /// same-named types of two assemblies, though not two versions of one.</summary>
    [Fact]
    public void OperatorNames_SayWhichAssemblyATypeIsFrom()
    {
        static Type Row(string assembly, string version) => System.Reflection.Emit.AssemblyBuilder
            .DefineDynamicAssembly(
                new System.Reflection.AssemblyName(assembly) { Version = new Version(version) },
                System.Reflection.Emit.AssemblyBuilderAccess.Run)
            .DefineDynamicModule("Main").DefineType("Host.Row").CreateType();
        static string InAList(Type row) => StableTypeName.Of(typeof(List<>).MakeGenericType(row));

        var row = Row("HostA", "1.0");
        Assert.NotEqual(StableTypeName.Of(row), StableTypeName.Of(Row("HostB", "1.0")));
        Assert.NotEqual(InAList(row), InAList(Row("HostB", "1.0")));
        Assert.Equal(InAList(row), InAList(Row("HostA", "2.0")));
    }

    // ---------------------------------------------------------------- the release stamp

    private const string Query = "SELECT g, SUM(v) AS s FROM a GROUP BY g";

    private async Task WriteAsync(string stamp, string query = Query)
    {
        using var _ = EngineStamp.Use(stamp);
        await Snapshot.WriteAsync(Drive(Serial(query)).Circuit, _dir);
    }

    private async Task<SnapshotManifest> CurrentManifestAsync()
    {
        var fs = new LocalTableFileSystem(_dir);
        return await SnapshotManifest.ReadAsync(fs, await Snapshot.TryReadCurrentPointerAsync(fs, default) + "/" + Snapshot.ManifestFile);
    }

    [Fact]
    public async Task ThisBuild_HasAStamp_AndRecordsIt()
    {
        Assert.Matches("^(release .+|commit [0-9a-z]+(\\+dirty\\.[0-9a-f]{16})?|build [0-9a-f]{16})$", EngineStamp.Current);
        await Snapshot.WriteAsync(Drive(Serial(Query)).Circuit, _dir);
        var manifest = await CurrentManifestAsync();
        Assert.Equal(EngineStamp.Current, manifest.Stamp);
        Assert.Null(manifest.AcceptedStamps);
    }

    [Theory]
    [InlineData("commit aaaa", "commit bbbb")]
    [InlineData("commit aaaa", "commit aaaa+dirty.0123456789abcdef")]
    [InlineData("commit aaaa+dirty.0123456789abcdef", "commit aaaa+dirty.fedcba9876543210")]
    [InlineData("commit aaaa", "release 1.0.0")]
    [InlineData("release 1.0.0", "release 1.1.0")]
    public async Task AnotherBuildsSnapshot_IsRefused(string wrote, string restores)
    {
        await WriteAsync(wrote);
        var p = Serial(Query);
        using var _ = EngineStamp.Use(restores);
        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await Snapshot.ReadAsync(p.Circuit, _dir));
        Assert.Contains("release stamp mismatch", e.Message, StringComparison.Ordinal);
        Assert.Contains($"Recorded: {wrote}; this build: {restores}.", e.Message, StringComparison.Ordinal);
        Assert.Contains("start the program from empty state", e.Message, StringComparison.Ordinal);
        Assert.Equal(!restores.StartsWith("release", StringComparison.Ordinal), e.Message.Contains($"DBSPNET_ACCEPT_STAMP='{wrote}'", StringComparison.Ordinal));
        Assert.Equal(0, p.Circuit.TickCount);
    }

    [Fact]
    public async Task TheOverride_AcceptsExactlyTheStampItNames_LogsIt_AndLaterSnapshotsRecordIt()
    {
        await WriteAsync("commit aaaa");
        using (EngineStamp.Use("commit bbbb", accept: "commit cccc"))
        {
            await Assert.ThrowsAsync<InvalidDataException>(async () => await Snapshot.ReadAsync(Serial(Query).Circuit, _dir));
        }

        var log = new StringWriter();
        using (OperationMarkers.UseLog(log))
        using (EngineStamp.Use("commit bbbb", accept: "commit aaaa"))
        {
            var p = Serial(Query);
            await Snapshot.ReadAsync(p.Circuit, _dir);
            Assert.Equal("(1, 3) (2, 9)", Rows(p));
            Assert.Contains("written by 'commit aaaa', into 'commit bbbb'", log.ToString(), StringComparison.Ordinal);
            p.Step();
            await Snapshot.WriteAsync(p.Circuit, _dir);
        }

        // Its own snapshot now, whose state is still partly the other build's: it says so, also after a
        // plain restart and a second override.
        Assert.Equal("commit bbbb", (await CurrentManifestAsync()).Stamp);
        Assert.Equal(["commit aaaa"], (await CurrentManifestAsync()).AcceptedStamps);
        foreach (var (stamp, accept, expected) in new (string, string?, string[])[]
                 {
                     ("commit bbbb", null, ["commit aaaa"]),
                     ("commit dddd", "commit bbbb", ["commit aaaa", "commit bbbb"]),
                 })
        {
            using var quiet = OperationMarkers.UseLog(new StringWriter());
            using var _ = EngineStamp.Use(stamp, accept);
            var p = Serial(Query);
            await Snapshot.ReadAsync(p.Circuit, _dir);
            p.Step();
            await Snapshot.WriteAsync(p.Circuit, _dir);
            Assert.Equal(expected, (await CurrentManifestAsync()).AcceptedStamps);
        }
    }

    [Fact]
    public async Task TheOverride_SkipsOnlyTheStamp_AndAReleaseIgnoresIt()
    {
        await WriteAsync("commit aaaa");
        var log = new StringWriter();
        using (OperationMarkers.UseLog(log))
        using (EngineStamp.Use("commit bbbb", accept: "commit aaaa"))
        {
            var e = await Assert.ThrowsAsync<InvalidDataException>(
                async () => await Snapshot.ReadAsync(Serial(Query.Replace("SUM", "MAX", StringComparison.Ordinal)).Circuit, _dir));
            Assert.Contains("plan fingerprint mismatch", e.Message, StringComparison.Ordinal);
            Assert.Empty(log.ToString()); // it does not say it is restoring what it refuses
        }

        using (EngineStamp.Use("release 1.0.0", accept: "commit aaaa"))
        {
            var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await Snapshot.ReadAsync(Serial(Query).Circuit, _dir));
            Assert.Contains("DBSPNET_ACCEPT_STAMP is ignored by a release build", e.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task AParallelSnapshot_ChecksTheStamp_AndAReshardKeepsIt()
    {
        using (EngineStamp.Use("commit aaaa"))
        using (var writer = Parallel(Query, 3))
        {
            writer.Table("a").Insert(1, 3);
            writer.Step();
            await ParallelSnapshot.WriteAsync(writer.Circuit, _dir);
        }

        var fs = new LocalTableFileSystem(_dir);
        using var p = Parallel(Query, 2);
        using (EngineStamp.Use("commit bbbb"))
        {
            var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelReshard.RewriteAsync(fs, p));
            Assert.Contains("release stamp mismatch", e.Message, StringComparison.Ordinal);
        }

        var log = new StringWriter();
        using (OperationMarkers.UseLog(log))
        using (EngineStamp.Use("commit bbbb", accept: "commit aaaa"))
        {
            // The re-shard only moves rows, so the state is still aaaa's, and the restore checks it again.
            Assert.Equal(3, await ParallelReshard.RewriteAsync(fs, p));
            await ParallelSnapshot.ReadAsync(p.Circuit, _dir);
            Assert.Equal("(1, 3)", Rows(p));
            Assert.Equal(2, log.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries).Length); // once each, not per worker
        }

        Assert.All(p.Circuit.Replicas, r => Assert.Equal(["commit aaaa"], r.AcceptedStamps));

        // Worker 0's part passes every check and worker 1's does not: nothing is restored, so nothing is logged.
        var worker1 = Path.Combine(_dir, (await Snapshot.TryReadCurrentPointerAsync(fs, default))!, "worker-1", Snapshot.ManifestFile);
        var bytes = await File.ReadAllBytesAsync(worker1);
        bytes[bytes.Length / 2] ^= 1;
        await File.WriteAllBytesAsync(worker1, bytes);
        var refused = new StringWriter();
        using (OperationMarkers.UseLog(refused))
        using (EngineStamp.Use("commit bbbb", accept: "commit aaaa"))
        {
            using var two = Parallel(Query, 2);
            await Assert.ThrowsAnyAsync<Exception>(async () => await ParallelSnapshot.ReadAsync(two.Circuit, _dir));
            using var three = Parallel(Query, 3);
            await Assert.ThrowsAnyAsync<Exception>(async () => await ParallelReshard.RewriteAsync(fs, three));
        }

        Assert.Empty(refused.ToString());
    }

    [Theory]
    [InlineData("", "abc", "clean", "commit abc")]
    [InlineData("1.2.0", "abc", "clean", "release 1.2.0")]
    [InlineData("1.2.0", "abc", "dirty", "commit abc+dirty.HASH")] // changes make it no release
    [InlineData("", "abc", "dirty", "commit abc+dirty.HASH")]
    [InlineData("", "abc", "unknown", "commit abc+dirty.HASH")]
    [InlineData("", "", "unknown", "build HASH")]
    [InlineData("1.2.0", null, null, "build HASH")]
    public void TheStamp_SaysWhatTheSourceWas(string? release, string? commit, string? state, string expected) =>
        Assert.Equal(expected, EngineStamp.Describe(release, commit, state, () => "HASH"));

    /// <summary>The hash that tells two uncommitted edits apart covers every assembly the server is made of.</summary>
    [Fact]
    public void TheStampsHash_CoversEveryEngineAssembly()
    {
        var found = new SortedSet<string>(StringComparer.Ordinal);
        var next = new Queue<string>(["DbspNet.Server"]);
        while (next.TryDequeue(out var name))
        {
            if (found.Add(name))
            {
                foreach (var r in System.Reflection.Assembly.Load(name).GetReferencedAssemblies())
                {
                    if (r.Name!.StartsWith("DbspNet.", StringComparison.Ordinal))
                    {
                        next.Enqueue(r.Name);
                    }
                }
            }
        }

        Assert.Equal(found, new SortedSet<string>(EngineStamp.EngineAssemblies, StringComparer.Ordinal));
    }
}
