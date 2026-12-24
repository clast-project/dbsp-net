// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using DbspNet.Arrow;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Connectors.Abstractions;
using DbspNet.Persistence;
using DbspNet.Persistence.Migration;
using DbspNet.Server;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Persistence;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO.Local;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Connectors;

/// <summary>
/// The <see cref="DbspNetEngine"/> control service (DbspNet's pipeline-manager analogue),
/// driven through its deploy → resume → wait batch API over real local Delta tables. Each
/// batch's output sinks must equal a dependency-order batch re-computation, and the
/// per-batch <see cref="WaitResult"/> must report the outputs (all success). This is the
/// engine surface the ivm-bench dbt-server client will call.
/// </summary>
public sealed class DbspNetEngineTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-engine-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            TestDirectory.Delete(_root);
        }
    }

    private static readonly string[] ProgramSql =
    [
        "CREATE TABLE company (company_id INT NOT NULL, name_code INT NOT NULL, effective_ts INT NOT NULL)",
        "CREATE TABLE trade (trade_id INT NOT NULL, company_id INT NOT NULL, amount INT NOT NULL)",
        "CREATE VIEW company_current AS SELECT company_id, name_code FROM (" +
        "  SELECT company_id, name_code, " +
        "    CASE WHEN ROW_NUMBER() OVER (PARTITION BY company_id ORDER BY effective_ts DESC) = 1 THEN 1 ELSE 0 END AS is_current " +
        "  FROM company) s WHERE is_current = 1",
        "CREATE VIEW company_totals AS SELECT c.name_code, SUM(t.amount) AS total " +
        "  FROM trade t JOIN company_current c ON t.company_id = c.company_id GROUP BY c.name_code",
    ];

    private static readonly HashSet<string> OutputViews = new(StringComparer.Ordinal) { "company_totals" };

    private static SqlSchema CompanySchema() => new(
    [
        new SchemaColumn("company_id", new SqlIntegerType(false)),
        new SchemaColumn("name_code", new SqlIntegerType(false)),
        new SchemaColumn("effective_ts", new SqlIntegerType(false)),
    ]);

    private static SqlSchema TradeSchema() => new(
    [
        new SchemaColumn("trade_id", new SqlIntegerType(false)),
        new SchemaColumn("company_id", new SqlIntegerType(false)),
        new SchemaColumn("amount", new SqlIntegerType(false)),
    ]);

    private static async Task<DeltaTable> CreateTable(string dir, SqlSchema schema)
    {
        Directory.CreateDirectory(dir);
        return await DeltaTable.CreateAsync(
            new LocalTableFileSystem(dir), ArrowSchemaBridge.ToArrow(schema), cancellationToken: CancellationToken.None);
    }

    private static async Task Append(DeltaTable table, SqlSchema schema, List<object?[]> net, params object?[][] rows)
    {
        await table.WriteAsync(new[] { ArrowTestData.Batch(schema, rows) }, DeltaWriteMode.Append, CancellationToken.None);
        net.AddRange(rows);
    }

    private static ZSet<StructuralRow, Z64> NetOf(List<object?[]> rows)
    {
        var b = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var r in rows)
        {
            b.Add(new StructuralRow(r), Z64.One);
        }

        return b.Build();
    }

    private static ZSet<StructuralRow, Z64> BatchTotals(
        ResolvedProgram program, ZSet<StructuralRow, Z64> company, ZSet<StructuralRow, Z64> trade)
    {
        var tables = new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal)
        {
            ["company"] = company,
            ["trade"] = trade,
        };
        ZSet<StructuralRow, Z64> totals = ZSet<StructuralRow, Z64>.Empty;
        foreach (var v in program.Views)
        {
            var ctx = new BatchEvalContext(tables, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>());
            var r = BatchPlanEvaluator.Evaluate(v.Query, ctx);
            tables[v.ViewName] = r;
            if (v.ViewName == "company_totals")
            {
                totals = r;
            }
        }

        return totals;
    }

    private static async Task<ZSet<StructuralRow, Z64>> ReadTotals(string dir)
    {
        var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(dir), cancellationToken: CancellationToken.None);
        var b = new ZSetBuilder<StructuralRow, Z64>();
        await foreach (var batch in table.ReadAllAsync(null, CancellationToken.None))
        {
            var nameCode = (Int32Array)batch.Column(0);
            var total = (Int64Array)batch.Column(1);
            for (var i = 0; i < batch.Length; i++)
            {
                b.Add(new StructuralRow(new object?[] { nameCode.GetValue(i), total.GetValue(i) }), Z64.One);
            }
        }

        table.Dispose();
        return b.Build();
    }

    [Fact]
    public async Task Deploy_Resume_Wait_AcrossBatches_MatchesBatch()
    {
        var deploy = await RunTwoBatches(new DbspNetEngine(), ProgramSql, "serial");
        Assert.Equal(1, deploy.Workers);
        Assert.Null(deploy.SerialFallback);
    }

    /// <summary>With workers > 1 and a program whose every view shards, the engine runs the
    /// data-parallel program — Delta in, sharded push, gathered incremental Delta out — and the
    /// sink still equals the batch re-computation after every batch.</summary>
    [Fact]
    public async Task Workers4_ShardableProgram_RunsParallel_AndMatchesBatch()
    {
        var deploy = await RunTwoBatches(new DbspNetEngine(workers: 4), ProgramSql, "parallel");
        Assert.Equal(4, deploy.Workers);
        Assert.Null(deploy.SerialFallback);
    }

    /// <summary>A program with a view the parallel compile refuses (a recursive CTE) falls back to the
    /// serial program, says which view and construct blocked it, and stays correct.</summary>
    [Fact]
    public async Task Workers4_UnshardableProgram_FallsBackToSerial_AndMatchesBatch()
    {
        var sql = ProgramSql.Append(
            "CREATE VIEW chain AS WITH RECURSIVE r AS (SELECT company_id FROM company UNION ALL " +
            "SELECT company_id + 1 FROM r WHERE company_id < 5) SELECT company_id FROM r").ToArray();
        var deploy = await RunTwoBatches(
            new DbspNetEngine(workers: 4), sql, "fallback", storedViews: new[] { "chain" });
        Assert.Equal(1, deploy.Workers);
        Assert.NotNull(deploy.SerialFallback);
        Assert.Contains("chain", deploy.SerialFallback, StringComparison.Ordinal);
        Assert.Contains("recursive CTE", deploy.SerialFallback, StringComparison.Ordinal);
    }

    /// <summary>
    /// Checkpointing with workers > 1 runs the parallel program, and a redeploy resumes it. The
    /// redeploy asks for a different parallel worker count and gets it: the snapshot is re-sharded
    /// from 4 to 2 workers (docs/design-durable-state.md §1d), and after one more batch the sink
    /// equals a from-scratch run over the same sources.
    /// </summary>
    [Fact]
    public async Task Workers4_WithSnapshotDir_RunsParallel_AndARedeployAtAnotherWReshards()
    {
        var snapshotDir = Path.Combine(_root, "snap");
        var deploy = await RunTwoBatches(
            new DbspNetEngine(workers: 4, CheckpointPolicy.EveryBatch), ProgramSql, "persistent", snapshotDir: snapshotDir);
        Assert.True(deploy.Persistent);
        Assert.Equal(4, deploy.Workers);
        Assert.Null(deploy.SerialFallback);

        var resumed = await AppendThenRedeploy(new DbspNetEngine(workers: 2, CheckpointPolicy.EveryBatch), "persistent", snapshotDir);
        Assert.Equal(2, resumed.Workers);
        Assert.True(resumed.RestoredTick > 0);
        await AssertMatchesFromScratch("persistent");
    }

    /// <summary>A serial snapshot stays serial when the redeploy asks for workers.</summary>
    [Fact]
    public async Task SerialCheckpoint_RedeployWithWorkers_StaysSerial()
    {
        var snapshotDir = Path.Combine(_root, "snap1");
        var deploy = await RunTwoBatches(
            new DbspNetEngine(1, CheckpointPolicy.EveryBatch), ProgramSql, "persistent1", snapshotDir: snapshotDir);
        Assert.Equal(1, deploy.Workers);

        var resumed = await AppendThenRedeploy(new DbspNetEngine(workers: 4, CheckpointPolicy.EveryBatch), "persistent1", snapshotDir);
        Assert.Equal(1, resumed.Workers);
        Assert.True(resumed.RestoredTick > 0);
        await AssertMatchesFromScratch("persistent1");
    }

    /// <summary>
    /// The default policy (journal every batch, snapshot every 60 s) writes no snapshot in a run
    /// this short, so the persisted state is the tick journal alone: a redeploy replays it at the
    /// configured worker count, whatever W wrote it, and still matches a from-scratch run.
    /// </summary>
    [Theory]
    [InlineData(1, 4)]
    [InlineData(4, 2)]
    [InlineData(4, 1)]
    public async Task DefaultPolicy_JournalOnly_RedeployReplaysAtTheConfiguredWorkerCount(int before, int after)
    {
        var prefix = $"journal{before}{after}";
        var snapshotDir = Path.Combine(_root, "snap-" + prefix);
        var deploy = await RunTwoBatches(new DbspNetEngine(before), ProgramSql, prefix, snapshotDir: snapshotDir);
        Assert.Equal(before, deploy.Workers);
        Assert.False(File.Exists(Path.Combine(snapshotDir, "current.txt")));
        Assert.NotEmpty(Directory.EnumerateFiles(Path.Combine(snapshotDir, "journal")));

        var resumed = await AppendThenRedeploy(new DbspNetEngine(after), prefix, snapshotDir);
        Assert.Equal(after, resumed.Workers);
        Assert.True(resumed.RestoredTick > 0);
        await AssertMatchesFromScratch(prefix);
    }

    /// <summary>
    /// A move to the next release as an operator does it (docs/persistence.md, "Migrating to the next
    /// release"): the default policy leaves the batches in the journal alone, so `migrate` refuses until
    /// a POST /checkpoint; then the next release's server goes on from the migrated directory, the old one
    /// gone, and matches a from-scratch run.
    /// </summary>
    [Theory]
    [InlineData(1, 1)]
    [InlineData(4, 4)]
    [InlineData(4, 2)]
    public async Task CheckpointThenMigrate_TheNextReleaseGoesOn(int before, int after)
    {
        var prefix = $"migrate{before}{after}";
        var (oldDir, newDir) = (Path.Combine(_root, "old"), Path.Combine(_root, "new"));
        var totals = Path.Combine(_root, prefix, "out_totals");
        var specFile = Path.Combine(_root, "program.json");
        var engine = new DbspNetEngine(before);
        long tick;
        using (EngineStamp.Use("release 1.0.0"))
        {
            await RunTwoBatches(engine, ProgramSql, prefix, snapshotDir: oldDir);
        }

        // The body as a client posts it.
        await File.WriteAllTextAsync(specFile, System.Text.Json.JsonSerializer.Serialize(
            SpecFor(prefix, totals, oldDir), System.Text.Json.JsonSerializerOptions.Web));

        static string Relative(string path) => Path.GetRelativePath(Directory.GetCurrentDirectory(), path);
        async Task<(int Exit, string Output)> MigrateAsync(params string[] options)
        {
            using var stamp = EngineStamp.Use("release 1.1.0");
            using var from = ThisRelease.Use(new PreviousRelease("1.0.0"));
            var output = new StringWriter();
            return (await MigrateCommand.RunAsync([specFile, Relative(oldDir), Relative(newDir), .. options], output), output.ToString());
        }

        var (exit, said) = await MigrateAsync();
        Assert.Equal(1, exit);
        Assert.Contains("REFUSED", said, StringComparison.Ordinal);
        Assert.Contains("POST /checkpoint", said, StringComparison.Ordinal);
        Assert.Contains("Nothing was written.", said, StringComparison.Ordinal);

        using (EngineStamp.Use("release 1.0.0"))
        {
            tick = (await engine.CheckpointAsync()).Tick;
            Assert.Equal(engine.GetStats().TickCount, tick);

            // Nothing new to write: the same checkpoint.
            var pointer = await File.ReadAllTextAsync(Path.Combine(oldDir, "current.txt"));
            Assert.Equal(tick, (await engine.CheckpointAsync()).Tick);
            Assert.Equal(pointer, await File.ReadAllTextAsync(Path.Combine(oldDir, "current.txt")));
        }

        engine.DeployedParallel?.Dispose();
        (exit, said) = await MigrateAsync("--check");
        Assert.True(exit == 0, said);
        Assert.Contains("OK, can be migrated", said, StringComparison.Ordinal);
        Assert.False(Directory.Exists(newDir));
        (exit, said) = await MigrateAsync();
        Assert.True(exit == 0, said);
        Assert.Contains($"migrated: tick {tick}, {before} worker(s)", said, StringComparison.Ordinal);
        Assert.Contains($"snapshotDir '{newDir}'. Keep '{oldDir}'", said, StringComparison.Ordinal);
        TestDirectory.Delete(oldDir);

        using (EngineStamp.Use("release 1.1.0"))
        {
            var resumed = await AppendThenRedeploy(new DbspNetEngine(after), prefix, newDir);
            Assert.Equal((after, tick), (resumed.Workers, resumed.RestoredTick));
        }

        await AssertMatchesFromScratch(prefix);
    }

    [Theory]
    [InlineData]
    [InlineData("a", "b")]
    [InlineData("a", "b", "c", "d")]
    [InlineData("a", "b", "c", "--chek")]
    [InlineData("/no/such/file.json", "b", "c")]
    public async Task Migrate_CalledWrongly_ExitsWith2(params string[] args)
    {
        Assert.Equal(2, await MigrateCommand.RunAsync(args, new StringWriter()));
    }

    [Theory]
    [InlineData("null")]
    [InlineData("{\"program\":[]}")]
    [InlineData("{\"program\":[null],\"outputs\":[]}")]
    [InlineData("{\"program\":[],\"outputs\":[null]}")]
    [InlineData("{\"program\":[],\"outputs\":[{\"uri\":\"x\"}]}")]
    [InlineData("{\"program\":[],\"outputs\":[],\"storedViews\":[null]}")]
    public async Task Migrate_AProgramFileThatIsNotOne_ExitsWith2(string json)
    {
        var file = Path.Combine(_root, "bad.json");
        Directory.CreateDirectory(_root);
        await File.WriteAllTextAsync(file, json);
        var said = new StringWriter();
        Assert.Equal(2, await MigrateCommand.RunAsync([file, "b", "c"], said));
        Assert.Contains("cannot read the program", said.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Checkpoint_NeedsADeployedProgram_AndASnapshotDirectory()
    {
        var engine = new DbspNetEngine();
        Assert.Contains("deploy a program", (await Assert.ThrowsAsync<InvalidOperationException>(() => engine.CheckpointAsync())).Message, StringComparison.Ordinal);
        await RunTwoBatches(engine, ProgramSql, "nosnap");
        Assert.Contains("no snapshot directory", (await Assert.ThrowsAsync<InvalidOperationException>(() => engine.CheckpointAsync())).Message, StringComparison.Ordinal);
    }

    private ProgramSpec SpecFor(string prefix, string totalsDir, string? snapshotDir) => new(
        ProgramSql,
        new[]
        {
            new InputSpec("company", Path.Combine(_root, prefix, "company")),
            new InputSpec("trade", Path.Combine(_root, prefix, "trade")),
        },
        new[] { new OutputSpec("company_totals", totalsDir) },
        SnapshotDir: snapshotDir);

    // One more version on each source, then a new engine deployed over the same sources, sink and
    // checkpoint, and one batch run on it.
    private async Task<DeployResult> AppendThenRedeploy(DbspNetEngine engine, string prefix, string snapshotDir)
    {
        foreach (var (name, schema, row) in new[]
                 {
                     ("company", CompanySchema(), new object?[] { 4, 400, 1 }),
                     ("trade", TradeSchema(), new object?[] { 16, 1, 9 }),
                 })
        {
            using var table = await DeltaTable.OpenAsync(
                new LocalTableFileSystem(Path.Combine(_root, prefix, name)), cancellationToken: CancellationToken.None);
            await Append(table, schema, new List<object?[]>(), row);
        }

        var deploy = await engine.DeployAsync(SpecFor(prefix, Path.Combine(_root, prefix, "out_totals"), snapshotDir));
        engine.Resume();
        await engine.WaitAsync();
        return deploy;
    }

    private async Task AssertMatchesFromScratch(string prefix)
    {
        var scratchDir = Path.Combine(_root, prefix, "out_scratch");
        Directory.CreateDirectory(scratchDir);
        var scratch = new DbspNetEngine();
        await scratch.DeployAsync(SpecFor(prefix, scratchDir, snapshotDir: null));
        scratch.Resume();
        await scratch.WaitAsync();

        var expected = await ReadTotals(scratchDir);
        Assert.True(expected.Count > 0);
        Assert.True((await ReadTotals(Path.Combine(_root, prefix, "out_totals"))).Equals(expected));
    }

    private async Task<DeployResult> RunTwoBatches(
        DbspNetEngine engine, string[] sql, string prefix, string[]? storedViews = null, string? snapshotDir = null)
    {
        var companyDir = Path.Combine(_root, prefix, "company");
        var tradeDir = Path.Combine(_root, prefix, "trade");
        var totalsDir = Path.Combine(_root, prefix, "out_totals");
        Directory.CreateDirectory(totalsDir);

        var companyNet = new List<object?[]>();
        var tradeNet = new List<object?[]>();

        var company = await CreateTable(companyDir, CompanySchema());
        await Append(company, CompanySchema(), companyNet, new object?[] { 1, 100, 1 }, new object?[] { 2, 200, 1 });
        var trade = await CreateTable(tradeDir, TradeSchema());
        await Append(trade, TradeSchema(), tradeNet, new object?[] { 10, 1, 50 }, new object?[] { 11, 2, 30 });

        var resolved = SqlProgram.Resolve(sql, OutputViews);

        var spec = new ProgramSpec(
            sql,
            new[] { new InputSpec("company", companyDir), new InputSpec("trade", tradeDir) },
            new[] { new OutputSpec("company_totals", totalsDir) },
            SnapshotDir: snapshotDir,
            StoredViews: storedViews);

        var deploy = await engine.DeployAsync(spec);
        Assert.Equal(2, deploy.InputCount);
        Assert.Equal(1, deploy.OutputCount);

        // Batch 1.
        var resume1 = engine.Resume();
        Assert.True(resume1.ResumedAtEpochS > 0);
        var wait1 = await engine.WaitAsync();
        Assert.Contains(wait1.Outputs, o => o.View == "company_totals");
        Assert.All(wait1.Outputs, o => Assert.Equal("success", o.Status));
        // The batch's GC report covers this process (ivm-bench CI reads it from /wait).
        Assert.NotNull(wait1.Gc);
        Assert.Equal(Environment.ProcessorCount, wait1.Gc!.ProcessorCount);
        Assert.True(wait1.Gc.HeapCount >= 1);
        // Rounded to 10 ms: a two-row batch on a fast runner can round to 0 (seen on CI x64).
        Assert.True(wait1.Gc.ProcessCpuS >= 0);
        Assert.True((await ReadTotals(totalsDir)).Equals(BatchTotals(resolved, NetOf(companyNet), NetOf(tradeNet))));

        // Batch 2 (append): SCD2 update to company 1 + new trades.
        await Append(company, CompanySchema(), companyNet, new object?[] { 1, 101, 2 });
        await Append(trade, TradeSchema(), tradeNet, new object?[] { 12, 1, 20 }, new object?[] { 13, 2, 40 });

        engine.Resume();
        var wait2 = await engine.WaitAsync();
        Assert.True(wait2.Ticks >= 1);
        Assert.True((await ReadTotals(totalsDir)).Equals(BatchTotals(resolved, NetOf(companyNet), NetOf(tradeNet))));

        // Batch 3 (append): another company version, and a trade for a company with none.
        await Append(company, CompanySchema(), companyNet, new object?[] { 2, 201, 3 }, new object?[] { 3, 300, 1 });
        await Append(trade, TradeSchema(), tradeNet, new object?[] { 14, 3, 5 }, new object?[] { 15, 4, 7 });

        engine.Resume();
        await engine.WaitAsync();
        Assert.True((await ReadTotals(totalsDir)).Equals(BatchTotals(resolved, NetOf(companyNet), NetOf(tradeNet))));

        company.Dispose();
        trade.Dispose();
        return deploy;
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task FelderaSqlDialect_EpochCastAndDecimalDivision(int workers)
    {
        // The server compiles under SqlDialect.Feldera (issue #6): CAST(BIGINT AS TIMESTAMP)
        // reads milliseconds (ivm-bench's cdc_dsn → effective_timestamp) and DECIMAL division
        // truncates its quotient. Both serial and parallel compile sites must pass the dialect.
        var companyDir = Path.Combine(_root, $"d{workers}_company");
        var outDir = Path.Combine(_root, $"d{workers}_out");
        Directory.CreateDirectory(outDir);
        var company = await CreateTable(companyDir, CompanySchema());
        await Append(company, CompanySchema(), new List<object?[]>(), new object?[] { 1, 2, 6440 });

        var sql = new[]
        {
            ProgramSql[0],
            "CREATE VIEW probe AS SELECT company_id, CAST(effective_ts AS TIMESTAMP) AS ts, " +
            "CAST(name_code AS DECIMAL(10,0)) / 3 AS q FROM company",
        };
        var engine = new DbspNetEngine(workers: workers);
        await engine.DeployAsync(new ProgramSpec(
            sql, new[] { new InputSpec("company", companyDir) }, new[] { new OutputSpec("probe", outDir) }));
        engine.Resume();
        await engine.WaitAsync();

        var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(outDir), cancellationToken: CancellationToken.None);
        var rows = new List<(long Micros, string Q)>();
        await foreach (var batch in table.ReadAllAsync(null, CancellationToken.None))
        {
            var ts = (TimestampArray)batch.Column(1);
            var q = (Decimal128Array)batch.Column(2);
            for (var i = 0; i < batch.Length; i++)
            {
                rows.Add((ts.GetValue(i)!.Value, q.GetString(i)));
            }
        }

        table.Dispose();
        company.Dispose();
        var row = Assert.Single(rows);
        Assert.Equal(6_440_000L, row.Micros);       // 6440 ms, not 6440 µs
        Assert.Matches(@"^0\.6+$", row.Q);          // truncated, not ...7
    }

    /// <summary>
    /// Quarantine through the server (docs/design-data-errors.md, PR 3): a NULL in a NOT NULL column
    /// of a source row is stepped past, an output may be declared on error_view (written to Delta like
    /// any view), and <c>/stats</c> reports the table's ingest errors and its last message.
    /// </summary>
    [Fact]
    public async Task AQuarantinedRow_IsInStats_AndInAnErrorViewOutput()
    {
        var nullable = new SqlSchema([new SchemaColumn("company_id", new SqlIntegerType(true)), new SchemaColumn("name_code", new SqlIntegerType(true)), new SchemaColumn("effective_ts", new SqlIntegerType(true))]);
        var companyDir = Path.Combine(_root, "q_company");
        var tradeDir = Path.Combine(_root, "q_trade");
        var totalsDir = Path.Combine(_root, "q_totals");
        var errorsDir = Path.Combine(_root, "q_errors");
        Directory.CreateDirectory(totalsDir);
        Directory.CreateDirectory(errorsDir);
        var company = await CreateTable(companyDir, nullable);
        await Append(company, nullable, new List<object?[]>(), new object?[] { 1, 100, 1 }, new object?[] { 2, null, 1 });
        var trade = await CreateTable(tradeDir, TradeSchema());
        await Append(trade, TradeSchema(), new List<object?[]>(), new object?[] { 10, 1, 50 });

        var engine = new DbspNetEngine();
        await engine.DeployAsync(new ProgramSpec(
            ProgramSql,
            [new InputSpec("company", companyDir), new InputSpec("trade", tradeDir)],
            [new OutputSpec("company_totals", totalsDir), new OutputSpec(ErrorView.Name, errorsDir)]));
        engine.Resume();
        await engine.WaitAsync();

        var stats = engine.GetStats();
        Assert.False(stats.Poisoned);
        var company_ = Assert.Single(stats.IngestErrors!, s => s.Table == "company");
        Assert.Equal(1L, company_.IngestErrors);
        Assert.StartsWith("null_in_not_null: ", company_.LastError, StringComparison.Ordinal);
        Assert.Equal(1L, stats.Outputs.Single(o => o.View == ErrorView.Name).Rows);
        Assert.Equal(1L, stats.Outputs.Single(o => o.View == "company_totals").Rows);
    }

    /// <summary>
    /// A view declared `+stored: true` with no output connector must still be COMPUTED. ivm-bench
    /// has two (fact_market_history, daily_market_pulse): Feldera computes them and the benchmark
    /// measures that compute, only the Delta write is skipped. Because DbspNet prunes any view that
    /// is not an output — together with its whole upstream chain — leaving them out silently
    /// deleted work the benchmark was measuring (docs/comparison-feldera-decisions.md §6.3).
    /// </summary>
    [Fact]
    public async Task StoredViewsAreComputedThoughNotWritten()
    {
        var companyDir = Path.Combine(_root, "s_company");
        var tradeDir = Path.Combine(_root, "s_trade");
        var totalsDir = Path.Combine(_root, "s_out");
        Directory.CreateDirectory(totalsDir);

        var company = await CreateTable(companyDir, CompanySchema());
        await Append(company, CompanySchema(), new List<object?[]>(), new object?[] { 1, 100, 1 });
        var trade = await CreateTable(tradeDir, TradeSchema());
        await Append(trade, TradeSchema(), new List<object?[]>(), new object?[] { 10, 1, 50 });

        // company_current is read by company_totals, so it survives the prune either way; use a
        // view nothing else reads, which is the shape of fact_market_history / daily_market_pulse.
        var sql = ProgramSql.Append(
            "CREATE VIEW unbound_tally AS SELECT company_id, COUNT(*) AS n FROM company GROUP BY company_id").ToArray();
        var inputs = new[] { new InputSpec("company", companyDir), new InputSpec("trade", tradeDir) };
        var outputs = new[] { new OutputSpec("company_totals", totalsDir) };

        // The property is about the COMPILE SET, which DeployAsync fixes — no batch needed.
        var withoutStored = new DbspNetEngine();
        await withoutStored.DeployAsync(new ProgramSpec(sql, inputs, outputs));
        Assert.DoesNotContain(
            "unbound_tally", withoutStored.GetStats().Outputs.Select(o => o.View));

        var withStored = new DbspNetEngine();
        var deploy = await withStored.DeployAsync(new ProgramSpec(
            sql, inputs, outputs, SnapshotDir: null, StoredViews: new[] { "unbound_tally" }));

        // One Delta sink either way — the stored view is computed, not written.
        Assert.Equal(1, deploy.OutputCount);

        var views = withStored.GetStats().Outputs.Select(o => o.View).ToList();
        Assert.Contains("company_totals", views);
        Assert.Contains("unbound_tally", views);
    }

}
