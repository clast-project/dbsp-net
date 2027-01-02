// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// A program over Delta tables on a cluster of processes, as TPC-DI is run there (docs/design-distributed.md, §6.5, "TPC-DI on a cluster"). Required:
//   1. it is compiled and fed as the engine that is shipped does it, and every batch's digests are those of the tables that the engine writes;
//   2. the digests of the processes' parts add up to the whole's, and a result that is another is found;
//   3. the data is only read.
using System.Text.Json;
using DbspNet.Arrow;
using DbspNet.Benchmarks;
using DbspNet.Cluster;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Server;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Connectors;
using DbspNet.Tests.Persistence;
using DbspNet.Tests.Persistence.CrashLoops;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO.Local;
using Xunit.Abstractions;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Circuit;

public sealed class ClusterDeltaProgramTests(ITestOutputHelper output) : IDisposable
{
    private const int Batches = 3;

    private readonly string _root = Directory.CreateTempSubdirectory("dbspnet-delta-cluster-").FullName;

    public void Dispose() => TestDirectory.Delete(_root);

    private string Data => Path.Combine(_root, "data");

    private string SpecPath => Path.Combine(_root, "spec.json");

    private static readonly SqlSchema Fact = new(
    [
        new SchemaColumn("id", new SqlIntegerType(false)), new SchemaColumn("code", new SqlIntegerType(true)),
        new SchemaColumn("amount", new SqlIntegerType(true)), new SchemaColumn("note", new SqlVarcharType(null, true)),
    ]);

    private static readonly SqlSchema Dim = new([new SchemaColumn("code", new SqlIntegerType(false)), new SchemaColumn("label", new SqlVarcharType(null, false))]);

    // Small enough to be broadcast, beside one that is not; equal rows; a rank whose rows move between workers; and a view without rows.
    private static readonly string[] Program =
    [
        "CREATE TABLE fact (id INT NOT NULL, code INT, amount INT, note VARCHAR)",
        "CREATE TABLE dim (code INT NOT NULL, label VARCHAR NOT NULL)",
        "CREATE VIEW joined AS SELECT f.id, d.label, CAST(f.amount AS DECIMAL(10, 2)) AS amount, f.note FROM fact f LEFT JOIN dim d ON f.code = d.code",
        "CREATE VIEW totals AS SELECT label, COUNT(*) AS n, SUM(amount) AS total, AVG(CAST(amount AS DOUBLE)) AS mean FROM joined GROUP BY label",
        "CREATE VIEW codes AS SELECT code FROM fact UNION ALL SELECT code FROM dim",
        "CREATE VIEW ranked AS SELECT id, amount, ROW_NUMBER() OVER (ORDER BY amount DESC, id) AS place FROM fact",
        "CREATE VIEW nothing AS SELECT id, note FROM fact WHERE id < 0",
        "CREATE VIEW stored AS SELECT note, COUNT(*) AS n FROM fact GROUP BY note",
    ];

    private static readonly string[] Written = ["joined", "totals", "codes", "ranked", "nothing"];

    private static object?[] FactRow(int id) =>
        [id, id % 7 == 0 ? null : id % 5, id % 11 == 0 ? null : id * 37 % 1000, id % 3 == 0 ? null : "note é " + (id % 4)];

    // As TPC-DI's: batch 1 in the log, the rows of later batches there too, and their commits held back.
    private async Task SeedAsync(int rows = 1500, object?[]? added = null, string? view = null)
    {
        // As a loader that knows nothing of NOT NULL writes it.
        var schema = added is null ? Fact : new SqlSchema([.. Fact.Columns.Select(c => c with { Type = c.Type.WithNullable(true) })]);
        await CreateAsync("batch1/dim", Dim, [.. Enumerable.Range(0, 4).Select(c => new object?[] { c, "label " + c })]);
        var fact = await CreateAsync("staging/fact", schema, [.. Enumerable.Range(0, rows).Select(FactRow)]);
        for (var batch = 2; batch <= Batches; batch++)
        {
            using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(fact));
            await table.WriteAsync([ArrowTestData.Batch(schema, [.. Enumerable.Range(batch * 10_000, batch * 10).Select(FactRow), .. added is null ? [] : new[] { added }])], DeltaWriteMode.Append, CancellationToken.None);
        }

        var pending = Directory.CreateDirectory(Path.Combine(fact, "_pending")).FullName;
        for (var version = 1; version < Batches; version++)
        {
            File.Move(Path.Combine(fact, "_delta_log", $"{version:D20}.json"), Path.Combine(pending, $"{version:D20}.json"));
        }

        await File.WriteAllTextAsync(SpecPath, JsonSerializer.Serialize(new
        {
            program = view is null ? Program : [.. Program, view],
            outputs = view is null ? Written.Append("stored") : Written.Append("stored").Append("more"),
            inputs = new[] { new { table = "fact", uri = "/data/raw/delta/staging/fact" }, new { table = "dim", uri = "/data/raw/delta/batch1/dim" } },
            output_bindings = Written.Select(v => new { view = v, uri = v }),
        }));
    }

    private async Task<string> CreateAsync(string name, SqlSchema schema, object?[][] rows)
    {
        var directory = Directory.CreateDirectory(Path.Combine(Data, name)).FullName;
        using var table = await DeltaTable.CreateOrReplaceAsync(new LocalTableFileSystem(directory), ArrowSchemaBridge.ToArrow(schema), [ArrowTestData.Batch(schema, rows)]);
        Assert.Equal(0, table.CurrentSnapshot.Version);
        return directory;
    }

    // What the engine writes, batch by batch, and what it ran.
    private async Task<(List<TpcdiGate.BatchDigest> Digests, DbspNetEngine Engine, IReadOnlyList<string> Order, long Ticks)> EngineAsync(int workers)
    {
        // Its own copy: the gate moves the commits.
        var (own, to) = (Path.Combine(_root, "engine-data"), Path.Combine(_root, "engine-output"));
        foreach (var file in Directory.EnumerateFiles(Data, "*", SearchOption.AllDirectories))
        {
            var copy = Path.Combine(own, Path.GetRelativePath(Data, file));
            Directory.CreateDirectory(Path.GetDirectoryName(copy)!);
            File.Copy(file, copy);
        }

        var engine = new DbspNetEngine(workers);
        var deployed = await engine.DeployAsync(TpcdiGate.Program(SpecPath, own, to));
        Assert.Equal(workers, deployed.Workers);
        var (digests, ticks) = (new List<TpcdiGate.BatchDigest>(), 0L);
        for (var batch = 1; batch <= Batches; batch++)
        {
            if (batch > 1)
            {
                TpcdiGate.PromotePendingCommits(Path.Combine(own, "staging"), batch - 1);
            }

            engine.Resume();
            ticks += (await engine.WaitAsync()).Ticks;
            var views = new SortedDictionary<string, TpcdiGate.ViewDigest>(StringComparer.Ordinal);
            foreach (var view in Written)
            {
                views[view] = await TpcdiGate.DigestViewAsync(Path.Combine(to, view));
            }

            digests.Add(new(batch, views));
        }

        return (digests, engine, deployed.InputOrder!, ticks);
    }

    private DeltaProgramWorkload Workload(int? batches = null) => new(new DeltaProgramWorkload.Arguments(SpecPath, Data, batches));

    /// <summary>The input as the launcher fixes it, the plan and the order are the engine's.</summary>
    [Fact]
    public async Task TheProgram_IsCompiledAndFedAsTheEngineDoesIt()
    {
        await SeedAsync();
        var (_, engine, order, ticks) = await EngineAsync(4);
        using var workload = Workload();
        var input = workload.Fix();
        Assert.Equal(new Dictionary<string, long> { ["dim"] = 4, ["fact"] = 1500 }, input.RowCounts!.OrderBy(c => c.Key).ToDictionary());
        Assert.Equal(["1/dim", "1/fact", "2/fact", "3/fact"], input.Ticks.Select(t => t.Version));
        Assert.Equal([4, 1500, 20, 30], input.Ticks.Select(t => Assert.Single(t.Tables).Rows));
        Assert.Equal(order, input.Ticks.Where(t => t.Version[0] == '1').Select(t => t.Tables[0].Table));
        Assert.Equal(ticks, input.Ticks.Count);

        using var program = workload.Compile(ExecutionShape.SingleProcess(4), input);
        var theirs = engine.DeployedParallel!;
        Assert.Equal(Operators(theirs.Circuit), Operators(program.Circuit));
        Assert.Contains(Operators(program.Circuit), o => o.Contains("Broadcast", StringComparison.Ordinal)); // the row counts have reached the compiler
        Assert.Equal(theirs.Outputs.Keys.Order(), program.Outputs.Keys.Order());
        theirs.Dispose();

        static List<string> Operators(ParallelCircuit circuit) => [.. circuit.Replicas[0].Operators.Select((o, i) => $"{circuit.Replicas[0].OperatorLabel(i)}: {o.GetType()}")];
    }

    /// <summary>The command, with its processes, over every kind of layout; and nothing of the data is changed.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EveryLayout_GivesWhatTheEngineWrites(bool delta)
    {
        await SeedAsync();
        var (expected, engine, _, _) = await EngineAsync(4);
        engine.DeployedParallel!.Dispose();
        var before = Contents();
        var (exit, said, results) = Command(Baseline(expected, factRows: 1500), delta ? ["--delta", "2x2"] : ["4", "1x4", "2x2"]);
        Assert.True(exit == 0, said);
        Assert.Contains("compared with ", said, StringComparison.Ordinal);
        Assert.DoesNotContain("NOT compared", said, StringComparison.Ordinal);
        Assert.Equal(before, Contents());
        Assert.Equal(delta ? ["2x2"] : ["4", "1x4", "2x2"], results.Select(r => r.Layout));
        Assert.All(results, r =>
        {
            Assert.Empty(TpcdiCluster.Differences("the engine", expected, r.Layout, r.Batches));
            Assert.Equal(["1/dim", "1/fact", "2/fact", "3/fact"], r.Ticks.Select(t => t.Version));
            Assert.All(r.Ticks, t => Assert.True(t is { Ingest: > 0, Step: > 0 } && t.Whole >= t.Ingest + t.Step));
            Assert.Equal(r.Layout == "2x2" ? 2 : 1, r.PeakRssGiB.Count(p => p > 0));
            Assert.Equal(delta ? Written.Order(StringComparer.Ordinal) : [], r.Written.Keys);
        });
    }

    /// <summary>Another result than the baseline's is named by its column. One over other data is not compared, and that is said.</summary>
    [Fact]
    public async Task AnotherResult_IsFound_AndOtherDataIsNotCompared()
    {
        await SeedAsync(rows: 200);
        var (expected, engine, _, _) = await EngineAsync(2);
        engine.DeployedParallel!.Dispose();
        var totals = expected[1].Views["totals"];
        totals.Columns["mean"] = totals.Columns["mean"] with { Hash = "0123456789abcdef" };
        var wrong = Baseline(expected, factRows: 200);
        var (exit, said, results) = Command(wrong, ["--batches", "2", "1x2"]);
        Assert.Equal(1, exit);
        Assert.Equal([1, 2], Assert.Single(results).Batches.Select(b => b.Batch));
        Assert.Contains("batch 2, totals: gold has 5 rows, 1x2 5; columns that differ: mean", said, StringComparison.Ordinal);
        Assert.Contains("1 difference(s)", said, StringComparison.Ordinal);

        (exit, said, _) = Command(Baseline(expected, factRows: 201), ["--batches", "1", "1x2"]);
        Assert.True(exit == 0, said);
        Assert.Contains("NOT compared with ", said, StringComparison.Ordinal);
        Assert.Contains("table fact has 200 rows in batch 1, and 201 there", said, StringComparison.Ordinal);
    }

    /// <summary>Where the engine would go on, and the processes of a cluster could not do the same: a row that is refused, a version that is gone, and a program that reads the clock.</summary>
    [Fact]
    public async Task WhatTheProcessesCouldNotDoTheSame_IsAnError()
    {
        await SeedAsync(rows: 20, added: [null, 1, 1, "no id"]);
        using (var workload = Workload())
        {
            var input = workload.Fix();
            Assert.Equal(21, input.Ticks[2].Tables[0].Rows);
            using var program = workload.Compile(ExecutionShape.SingleProcess(2), input);
            Assert.Equal(4, workload.Read(program, input.Ticks[0], input.Ticks[0].Tables[0]));
            Assert.Equal(20, workload.Read(program, input.Ticks[1], input.Ticks[1].Tables[0]));
            var refused = Assert.Throws<InvalidDataException>(() => workload.Read(program, input.Ticks[2], input.Ticks[2].Tables[0]));
            Assert.Contains("rows of version 1 of table fact were refused", refused.Message, StringComparison.Ordinal);

            var gone = new TableVersion("fact", $"{Batches}", null);
            Assert.Contains("table fact has no version 3", Assert.Throws<InvalidDataException>(() => workload.Read(program, input.Ticks[3], gone)).Message, StringComparison.Ordinal);
        }

        // And what the command says of a cluster whose process fails.
        var (exit, said, _) = Command(Baseline([], factRows: 20), ["2x1"]);
        Assert.Equal(1, exit);
        Assert.Contains("tpcdicluster: 2x1 failed: ", said, StringComparison.Ordinal);
        Assert.Contains("rows of version 1 of table fact were refused", said, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AProgramThatReadsTheClock_IsRefused()
    {
        await SeedAsync(rows: 20, view: "CREATE VIEW more AS SELECT id FROM fact WHERE TIMESTAMP '2020-01-01 00:00:00' <= NOW()");
        using var workload = Workload();
        var input = workload.Fix();
        Assert.Contains("NOW()", Assert.Throws<NotSupportedException>(() => workload.Compile(ExecutionShape.SingleProcess(2), input)).Message, StringComparison.Ordinal);
    }

    /// <summary>A commit that only deletes: the files' counts in the log do not say how many rows that is.</summary>
    [Fact]
    public async Task ACommitThatOnlyDeletes_IsReadWithoutACount()
    {
        await SeedAsync(rows: 20);
        var fact = Path.Combine(Data, "deleted");
        using (var table = await DeltaTable.CreateAsync(new LocalTableFileSystem(Directory.CreateDirectory(fact).FullName), ArrowSchemaBridge.ToArrow(Fact), enableDeletionVectors: true))
        {
            await table.WriteAsync([ArrowTestData.Batch(Fact, [.. Enumerable.Range(0, 20).Select(FactRow)])], DeltaWriteMode.Append, CancellationToken.None);
            await table.DeleteAsync(batch =>
            {
                var mask = new Apache.Arrow.BooleanArray.Builder();
                var ids = (Apache.Arrow.Int32Array)batch.Column(0);
                for (var i = 0; i < batch.Length; i++)
                {
                    mask.Append(ids.GetValue(i) < 3);
                }

                return mask.Build();
            });
            Assert.Contains(table.CurrentSnapshot.ActiveFiles.Values, f => f.DeletionVector is not null);
        }

        await File.WriteAllTextAsync(SpecPath, (await File.ReadAllTextAsync(SpecPath)).Replace("staging/fact", "deleted", StringComparison.Ordinal));
        using var workload = Workload();
        var input = workload.Fix();
        var versions = input.Ticks.Where(t => t.Tables[0].Table == "fact").ToList();
        Assert.Equal([0, 20, null], versions.Select(t => t.Tables[0].Rows)); // it was created without rows
        using var program = workload.Compile(ExecutionShape.SingleProcess(2), input);
        Assert.Equal([0, 20, 3], versions.Select(t => workload.Read(program, t, t.Tables[0])));
    }

    /// <summary>The process of a layout that is no cluster has no guard: it ends when its standard input does, which its launcher holds.</summary>
    [Fact]
    public async Task ThePlainProcess_EndsWithItsLauncher()
    {
        await SeedAsync(rows: 20);
        var (exit, said) = Run(endInput: true, [TpcdiCluster.WholeVerb, "2", new DeltaProgramWorkload.Arguments(SpecPath, Data).ToString(), _root]);
        Assert.Equal(1, exit);
        Assert.Contains("the launcher is gone", said, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-1")]
    [InlineData("two")]
    public async Task ANumberOfBatchesThatIsNone_IsAUsageError(string batches)
    {
        await SeedAsync(rows: 20);
        var (exit, said, results) = Command(Baseline([], factRows: 20), ["--batches", batches, "1"]);
        Assert.Equal(2, exit);
        Assert.Contains("what is --batches?", said, StringComparison.Ordinal);
        Assert.Empty(results);
    }

    private string Contents() => string.Join("\n", Directory.EnumerateFiles(Data, "*", SearchOption.AllDirectories).Order(StringComparer.Ordinal)
        .Select(f => $"{f} {Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(File.ReadAllBytes(f)))}"));

    private string Baseline(List<TpcdiGate.BatchDigest> digests, long factRows)
    {
        var path = Path.Combine(_root, "baseline.json");
        var inputs = new SortedDictionary<string, TpcdiGate.InputDigest>(StringComparer.Ordinal)
        {
            ["dim"] = new([4, 4, 4], 4, ""), ["fact"] = new([factRows, factRows + 20, factRows + 50], factRows + 50, ""),
        };
        File.WriteAllText(path, JsonSerializer.Serialize(new TpcdiGate.Baseline(1, 4, null, null, null, null, null, inputs, digests), TpcdiGate.Json));
        return path;
    }

    private (int Exit, string Said, List<TpcdiCluster.Result> Results) Command(string baseline, string[] more)
    {
        var results = Path.Combine(_root, "results.json");
        var (exit, said) = Run(endInput: false, ["tpcdicluster", Data, "--spec", SpecPath, "--baseline", baseline, "--out", results, .. more]);
        return (exit, said, File.Exists(results) ? JsonSerializer.Deserialize<List<TpcdiCluster.Result>>(File.ReadAllText(results), TpcdiGate.Json)! : []);
    }

    // The program of the benchmarks, until it has ended and all that it wrote is read.
    private (int Exit, string Said) Run(bool endInput, string[] arguments)
    {
        var start = new System.Diagnostics.ProcessStartInfo(CrashHarness.DotnetHost, [typeof(TpcdiCluster).Assembly.Location, .. arguments])
        {
            UseShellExecute = false, RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true,
        };
        using var process = System.Diagnostics.Process.Start(start)!;
        if (endInput)
        {
            process.StandardInput.Close();
        }

        var said = Task.WhenAll(process.StandardOutput.ReadToEndAsync(), process.StandardError.ReadToEndAsync());
        var ended = process.WaitForExit(HangGuard.Timeout);
        if (!ended)
        {
            process.Kill(entireProcessTree: true);
        }

        var read = said.Wait(HangGuard.Timeout);
        var all = read ? string.Join("\n", said.Result) : "";
        output.WriteLine(all);
        Assert.True(ended, "the command did not come to an end");
        Assert.True(read, "its output did not come to an end");
        return (process.ExitCode, all);
    }

    /// <summary>However the rows are divided, and if one part has a row less than nothing.</summary>
    [Fact]
    public void TheDigestsOfParts_AddUp()
    {
        object?[][] rows = [.. Enumerable.Range(0, 40).Select(FactRow)];
        TpcdiGate.ViewDigest Of(params (object?[][] Rows, long Weight)[] batches)
        {
            var digest = new TpcdiGate.TableDigest(perColumn: true);
            foreach (var (some, weight) in batches)
            {
                digest.Add(ArrowTestData.Batch(Fact, some), [.. some.Select(_ => weight)]);
            }

            return new(digest.Rows, TpcdiGate.Hex(digest.Hash), digest.Columns()!);
        }

        static string Text(TpcdiGate.ViewDigest digest) => JsonSerializer.Serialize(digest);
        var whole = Text(Of((rows, 1)));
        Assert.Equal(whole, Text(TpcdiGate.Sum([Of((rows[..7], 1)), Of((rows[7..], 1))])));
        Assert.Equal(whole, Text(TpcdiGate.Sum([Of((rows, 3)), Of((rows, -2))])));
        Assert.Equal(whole, Text(TpcdiGate.Sum([Of((rows, 1)), Of(([], 1))])));
        Assert.NotEqual(whole, Text(TpcdiGate.Sum([Of((rows[..7], 1)), Of((rows[8..], 1))])));
        Assert.NotEqual(whole, Text(TpcdiGate.Sum([Of((rows, 2)), Of((rows[1..], -1))])));
    }

    /// <summary>A process writes what its workers hold together: a row that one holds less than nothing is an error only if the others do not make up for it.</summary>
    [Fact]
    public void TheRowsOfAProcess_AreThoseOfItsWorkersTogether()
    {
        static KeyValuePair<StructuralRow, Z64> Row(int id, long weight) => new(new StructuralRow(id), new Z64(weight));
        static string Text(params KeyValuePair<StructuralRow, Z64>[][] workers) =>
            string.Join(" ", DeltaProgramWorkload.TableRows("v", workers).Select(r => $"{r.Key[0]}:{r.Value.Value}").Order(StringComparer.Ordinal));
        Assert.Equal("1:1 1:2 2:1", Text([Row(1, 2), Row(2, 1)], [Row(1, 1)]));
        Assert.Equal("1:1 3:1", Text([Row(1, 2), Row(2, 1)], [Row(1, -1), Row(2, -1), Row(3, 1)]));
        Assert.Contains("a row of view v less than nothing", Assert.Throws<NotSupportedException>(() => Text([Row(1, 1)], [Row(1, -2)])).Message, StringComparison.Ordinal);
    }

    /// <summary>A count that the log does not say is not zero: the data may be another than the baseline's.</summary>
    [Fact]
    public void ABaseline_IsNotComparedWithAnUnknownNumberOfRows()
    {
        static ClusterInput Input(long? second) => new(
            [new TickInput("1/t", null, [new TableVersion("t", "0", 20)]), new TickInput("2/t", null, [new TableVersion("t", "1", second)])], new Dictionary<string, long>());
        var inputs = new SortedDictionary<string, TpcdiGate.InputDigest>(StringComparer.Ordinal) { ["t"] = new([20, 20], 20, "") };
        var gold = new TpcdiGate.Baseline(1, 4, null, null, null, null, null, inputs, []);
        Assert.Null(TpcdiCluster.OtherInput(gold, Input(0)));
        Assert.Equal("table t has 21 rows in batch 2, and 20 there", TpcdiCluster.OtherInput(gold, Input(1)));
        Assert.Equal("the log of table t does not say how many rows came in batch 2", TpcdiCluster.OtherInput(gold, Input(null)));
    }

    /// <summary>A baseline that is read from a file has its columns in the order of the culture, and what is measured has them in ordinal order.</summary>
    [Fact]
    public void Columns_AreComparedByName()
    {
        var digest = new TpcdiGate.TableDigest(perColumn: true);
        var schema = new SqlSchema([new SchemaColumn("a", new SqlIntegerType(false)), new SchemaColumn("B", new SqlIntegerType(false))]);
        digest.Add(ArrowTestData.Batch(schema, [[1, 2]]));
        List<TpcdiGate.BatchDigest> measured = [new(1, new(StringComparer.Ordinal) { ["v"] = new(digest.Rows, TpcdiGate.Hex(digest.Hash), digest.Columns()!) })];
        var read = JsonSerializer.Deserialize<List<TpcdiGate.BatchDigest>>(JsonSerializer.Serialize(measured, TpcdiGate.Json), TpcdiGate.Json)!;
        Assert.Equal(["B", "a"], measured[0].Views["v"].Columns.Keys);
        Assert.Equal(["a", "B"], read[0].Views["v"].Columns.Keys);
        Assert.Empty(TpcdiCluster.Differences("gold", read, "1x2", measured));
    }

    [Theory]
    [InlineData("12", "0 1 2 3 4 5 6 7 8 9 10 11")]
    [InlineData("2x3", "0 1 2|3 4 5")]
    [InlineData("2x", null)]
    [InlineData("0x3", null)]
    [InlineData("1x2x3", null)]
    [InlineData("--deltas", null)]
    public void ALayout_IsProcessesAndTheirWorkers(string layout, string? groups) =>
        Assert.Equal(groups, TpcdiCluster.Parse(layout) is { } parsed ? string.Join("|", parsed.Select(g => string.Join(" ", g))) : null);

    /// <summary>The commits that are held back are read as if they were in the log, and nothing can be written.</summary>
    [Fact]
    public async Task HeldBackCommits_AreRead_AndNothingIsWritten()
    {
        await SeedAsync(rows: 20);
        var files = new HeldBackCommits(Path.Combine(Data, "staging/fact"));
        var log = new List<string>();
        await foreach (var file in files.ListAsync("_delta_log/"))
        {
            log.Add(file.Path);
        }

        string[] commits = [.. Enumerable.Range(0, Batches).Select(v => $"_delta_log/{v:D20}.json")];
        Assert.Equal(commits, log.Where(f => f.EndsWith(".json", StringComparison.Ordinal)));
        Assert.Equal(log.Order(StringComparer.Ordinal), log);
        Assert.True(await files.ExistsAsync(commits[2]));
        Assert.NotEmpty(await files.ReadAllBytesAsync(commits[2]));
        using var table = await DeltaTable.OpenAsync(files);
        Assert.Equal(Batches - 1, table.CurrentSnapshot.Version);
        await Assert.ThrowsAsync<NotSupportedException>(async () => await files.WriteAllBytesAsync("x", new byte[1]));
        await Assert.ThrowsAsync<NotSupportedException>(async () => await files.TryWriteAllBytesAsync("x", new byte[1]));
        await Assert.ThrowsAsync<NotSupportedException>(async () => await files.CreateAsync("x"));
        await Assert.ThrowsAsync<NotSupportedException>(async () => await files.DeleteAsync(commits[0]));
    }
}
