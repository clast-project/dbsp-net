// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using DbspNet.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Persistence;
using EngineeredWood.DeltaLake.Table;
using Xunit;
using EwLocalFs = EngineeredWood.IO.Local.LocalTableFileSystem;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Connectors;

/// <summary>
/// Quarantine through the runners (docs/design-data-errors.md, PR 3): a version's bad rows go to
/// error_view with the source and offset they came from, its good rows are stepped, and the error
/// rows are state: a checkpoint carries them, a journal replay and a recovery log each exactly once,
/// and a restore under the other policy is refused.
/// </summary>
public sealed class QuarantineRunnerTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-quarantine-" + Guid.NewGuid().ToString("N"));

    public QuarantineRunnerTests() => IngestErrorPolicyMode.Current = IngestErrorPolicy.Quarantine;

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            TestDirectory.Delete(_root);
        }
    }

    private static readonly string[] ProgramSql =
    [
        "CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)",
        "CREATE VIEW totals AS SELECT a, SUM(b) AS s, COUNT(*) AS c FROM t GROUP BY a",
    ];

    private static readonly HashSet<string> Views = new(["totals", ErrorView.Name], StringComparer.Ordinal);

    private static SqlSchema TwoInts() =>
        new([new SchemaColumn("a", new SqlIntegerType(false)), new SchemaColumn("b", new SqlIntegerType(false))]);

    private static RecordBatch Rows(params (int A, int? B)[] rows) =>
        new RecordBatch.Builder()
            .Append("a", false, new Int32Array.Builder().AppendRange(rows.Select(r => r.A)).Build())
            .Append("b", true, Ints(rows.Select(r => r.B)))
            .Build();

    private static Int32Array Ints(IEnumerable<int?> values)
    {
        var b = new Int32Array.Builder();
        foreach (var v in values)
        {
            if (v is { } x)
            {
                b.Append(x);
            }
            else
            {
                b.AppendNull();
            }
        }

        return b.Build();
    }

    /// <summary>A source of versions, each a list of batches (with the weight errors a CDF projection
    /// would find).</summary>
    private sealed class Source(List<List<VersionBatch>> versions) : IInputConnector
    {
        public List<List<VersionBatch>> Versions { get; } = versions;

        public string Name => "t";

        public IConnectorOffset InitialOffset => LongOffset.Before;

        public IConnectorOffset ParseOffset(string serialized) => LongOffset.Parse(serialized);

        public ValueTask<SqlSchema> ResolveSchemaAsync(SqlSchema? declared, CancellationToken cancellationToken) =>
            ValueTask.FromResult(declared ?? TwoInts());

        public ValueTask<IConnectorOffset?> LatestOffsetAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult<IConnectorOffset?>(Versions.Count == 0 ? null : new LongOffset(Versions.Count - 1));

        public ValueTask<InputBatch?> NextAsync(IConnectorOffset from, CancellationToken cancellationToken)
        {
            var idx = ((LongOffset)from).Value + 1;
            return ValueTask.FromResult<InputBatch?>(idx >= Versions.Count
                ? null
                : new InputBatch(Content(Versions[(int)idx]), new LongOffset(idx), idx == Versions.Count - 1));
        }

        private static async IAsyncEnumerable<VersionBatch> Content(List<VersionBatch> batches)
        {
            foreach (var b in batches)
            {
                await Task.Yield();
                yield return b;
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static VersionBatch V(RecordBatch b) => new(b, Enumerable.Repeat(1L, b.Length).ToArray());

    // Version 0 is good; version 1's second batch holds a NULL in NOT NULL column b, its row 1 in the version.
    private static Source Faulted() => new(
    [
        [V(Rows((1, 10), (2, 5)))],
        [V(Rows((1, 20))), V(Rows((9, null), (4, 4))), V(Rows((3, 7)))],
    ]);

    private const string FaultedMetadata = """{"columns":{"a":9,"b":null},"weight":1,"source":"t","offset":"1","row":1}""";

    private static Dictionary<string, ZSet<StructuralRow, Z64>> Oracle(params (int A, int B)[] rows)
    {
        var p = SqlProgram.Compile(ProgramSql, new HashSet<string>(["totals"], StringComparer.Ordinal));
        p.Inputs["t"].Push(rows.Select(r => (new object?[] { r.A, r.B }, 1L)).ToList());
        p.Step();
        return new() { ["totals"] = p.Outputs["totals"].CurrentView };
    }

    private static readonly (int, int)[] GoodRows = [(1, 10), (2, 5), (1, 20), (4, 4), (3, 7)];

    private static async Task<ProgramRunner> Runner(int workers, IInputConnector source, object? store, CheckpointPolicy? policy, IOutputConnector[]? outputs = null)
    {
        if (workers == 1)
        {
            return await ProgramRunner.CreateAsync(
                SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance), [source], outputs ?? [], (ICheckpointStore?)store, policy);
        }

        Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out var pp, ArrowSqlSnapshotCodecs.Instance));
        return await ProgramRunner.CreateAsync(pp!, [source], outputs ?? [], (IParallelCheckpointStore?)store, policy);
    }

    private static ZSet<StructuralRow, Z64> Output(ProgramRunner r, string view) =>
        r.Program is { } p ? p.Outputs[view].CurrentView : r.ParallelProgram!.Outputs[view].CurrentView;

    private static void AssertQuarantined(ProgramRunner r)
    {
        var row = Assert.Single(Sql.IngestQuarantineTests.Rows(Output(r, ErrorView.Name)));
        Assert.Equal(("t", FaultedMetadata, 1L), (row.Table, row.Metadata, row.Weight));
        Assert.StartsWith("null_in_not_null: ", row.Message, StringComparison.Ordinal);
        var expected = Oracle(GoodRows)["totals"];
        Assert.True(expected.Equals(Output(r, "totals")), $"{FailStopTests.Show(Output(r, "totals"))} ≠ {FailStopTests.Show(expected)}");
    }

    /// <summary>A version with a bad row is stepped: its good rows in the views, the bad row in
    /// error_view with its source, the version's offset and its row in the version; counted in the stats.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task ABadRow_IsQuarantined_WithItsSourceAndOffset(int workers)
    {
        var r = await Runner(workers, Faulted(), null, null);
        try
        {
            await r.RunBatchAsync();
            Assert.False(r.Poisoned);
            AssertQuarantined(r);
            var stat = Assert.Single(r.IngestErrorStats());
            Assert.Equal(("t", 1L, 0L), (stat.Table, stat.IngestErrors, stat.LateRows));
            Assert.StartsWith("null_in_not_null: ", stat.LastError, StringComparison.Ordinal);
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    public static TheoryData<int, bool> Restarts() => new() { { 1, false }, { 1, true }, { 3, false }, { 3, true } };

    /// <summary>
    /// The error rows are state: a restart from the store (a snapshot that holds them, or a journal
    /// that replays the quarantined version, pushing it through quarantine again) holds each exactly once.
    /// </summary>
    [Theory]
    [MemberData(nameof(Restarts))]
    public async Task ARestart_HoldsEachErrorRowOnce(int workers, bool snapshot)
    {
        var fs = new InMemoryTableFileSystem();
        var policy = new CheckpointPolicy { Journal = true, SnapshotEveryBatches = snapshot ? 1 : 100 };
        var first = await Runner(workers, Faulted(), new SnapshotCheckpointStore(fs), policy);
        try
        {
            await first.RestoreAsync();
            await first.RunBatchAsync();
        }
        finally
        {
            first.ParallelProgram?.Dispose();
        }

        var second = await Runner(workers, Faulted(), new SnapshotCheckpointStore(fs), policy);
        try
        {
            await second.RestoreAsync();
            AssertQuarantined(second);
            Assert.Equal(0L, await second.RunBatchAsync());
            AssertQuarantined(second);
        }
        finally
        {
            second.ParallelProgram?.Dispose();
        }
    }

    /// <summary>RecoverAsync rebuilds the program and replays the journal: the quarantined version's
    /// error row is logged once in the recovered state.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task Recovery_LogsEachErrorRowOnce(int workers)
    {
        var r = await Runner(workers, Faulted(), new SnapshotCheckpointStore(new InMemoryTableFileSystem()), new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 100 });
        try
        {
            await r.RestoreAsync();
            await r.RunBatchAsync();
            await r.RecoverAsync();
            AssertQuarantined(r);
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// The policy rides in the snapshot: a restore under the other is refused, before a tick of the
    /// journal is replayed under the wrong one. A snapshot that records none (written before
    /// quarantine existed) restores under either.
    /// </summary>
    [Theory]
    [InlineData(1, true)]
    [InlineData(1, false)]
    [InlineData(3, true)]
    [InlineData(3, false)]
    public async Task ARestoreUnderTheOtherPolicy_IsRefused_UnlessTheSnapshotRecordsNone(int workers, bool recorded)
    {
        var fs = new InMemoryTableFileSystem();
        var store = new SnapshotCheckpointStore(fs);
        var source = new Source([[V(Rows((1, 10)))]]);
        var first = await Runner(workers, source, store, CheckpointPolicy.EveryBatch);
        try
        {
            Assert.Equal("quarantine", store.ProgramMetadata[SnapshotCheckpointStore.IngestErrorsMetadataKey]);
            if (!recorded)
            {
                store.ProgramMetadata.Remove(SnapshotCheckpointStore.IngestErrorsMetadataKey);
            }

            await first.RestoreAsync();
            await first.RunBatchAsync();
        }
        finally
        {
            first.ParallelProgram?.Dispose();
        }

        IngestErrorPolicyMode.Current = IngestErrorPolicy.Reject;
        var second = await Runner(workers, source, new SnapshotCheckpointStore(fs), CheckpointPolicy.EveryBatch);
        try
        {
            if (recorded)
            {
                var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await second.RestoreAsync());
                Assert.Contains("DBSPNET_INGEST_ERRORS=quarantine", e.Message, StringComparison.Ordinal);
            }
            else
            {
                Assert.Equal(1L, await second.RestoreAsync());
            }
        }
        finally
        {
            second.ParallelProgram?.Dispose();
        }
    }

    /// <summary>A journal without a snapshot, written under quarantine, replayed under reject: the
    /// quarantined tick is now rejected, a clean error that names the policy (not a silently
    /// different state).</summary>
    [Fact]
    public async Task AJournalReplayedUnderTheOtherPolicy_FailsCleanly()
    {
        var fs = new InMemoryTableFileSystem();
        var policy = new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 100 };
        var first = await Runner(1, Faulted(), new SnapshotCheckpointStore(fs), policy);
        await first.RestoreAsync();
        await first.RunBatchAsync();

        IngestErrorPolicyMode.Current = IngestErrorPolicy.Reject;
        var second = await Runner(1, Faulted(), new SnapshotCheckpointStore(fs), policy);
        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await second.RestoreAsync());
        Assert.Contains("DBSPNET_INGEST_ERRORS=reject", e.Message, StringComparison.Ordinal);
        Assert.IsType<InputContractException>(e.InnerException);
    }

    /// <summary>A change-data-feed row whose change type is unknown is a malformed weight: under
    /// quarantine an error row whose weight is null, under reject the whole version fails (and counts).</summary>
    [Theory]
    [InlineData(1, true)]
    [InlineData(1, false)]
    [InlineData(3, true)]
    [InlineData(3, false)]
    public async Task AMalformedChangeType_IsQuarantinedOrRejected(int workers, bool quarantine)
    {
        IngestErrorPolicyMode.Current = quarantine ? IngestErrorPolicy.Quarantine : IngestErrorPolicy.Reject;
        var batch = Rows((1, 10), (2, 5));
        var source = new Source([[new VersionBatch(batch, [1, 0])
        {
            WeightErrors = [IngestErrors.Row(IngestErrorCode.MalformedWeight, "unknown change type 'upsert'", "t", "_change_type", 1)],
        }]]);
        var r = await Runner(workers, source, null, null);
        try
        {
            if (!quarantine)
            {
                var e = await Assert.ThrowsAsync<InputContractException>(async () => await r.RunBatchAsync());
                Assert.Equal(IngestErrorCode.MalformedWeight, e.Code);
                Assert.Equal(1L, Assert.Single(r.IngestErrorStats()).IngestErrors);
                return;
            }

            await r.RunBatchAsync();
            Assert.True(Oracle((1, 10))["totals"].Equals(Output(r, "totals")));
            var row = Assert.Single(Sql.IngestQuarantineTests.Rows(Output(r, ErrorView.Name)));
            Assert.Equal("""{"columns":{"a":2,"b":5},"weight":null,"source":"t","offset":"0","row":1}""", row.Metadata);
            Assert.Equal("malformed_weight: unknown change type 'upsert' (column '_change_type')", row.Message);
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>An output on error_view is written like any view's: a Changelog Delta sink holds each
    /// error row once, with its three columns.</summary>
    [Fact]
    public async Task ErrorView_IsWrittenByAChangelogDeltaSink()
    {
        var sinkDir = Path.Combine(_root, "errors");
        Directory.CreateDirectory(sinkDir);
        var sink = new DeltaOutputConnector(ErrorView.Name, sinkDir, OutputMode.Changelog);
        var r = await Runner(1, Faulted(), new SnapshotCheckpointStore(new InMemoryTableFileSystem()), new CheckpointPolicy { Journal = true }, [sink]);
        await r.RestoreAsync();
        await r.RunBatchAsync();
        await sink.DisposeAsync();

        using var table = await DeltaTable.OpenAsync(new EwLocalFs(sinkDir));
        var rows = new List<string>();
        await foreach (var b in table.ReadAllAsync(null, CancellationToken.None))
        {
            for (var i = 0; i < b.Length; i++)
            {
                rows.Add(string.Join("|", Enumerable.Range(0, 3).Select(c => ((StringArray)b.Column(c)).GetString(i))));
            }
        }

        var row = Assert.Single(rows);
        Assert.StartsWith("t|null_in_not_null: ", row, StringComparison.Ordinal);
        Assert.EndsWith("|" + FaultedMetadata, row, StringComparison.Ordinal);
    }

    /// <summary>The single-query runner quarantines on both its drains (the pipelined one decodes on
    /// its reader thread, and the engine thread logs each batch's bad rows as it pushes them).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PipelineRunner_Quarantines_OnBothDrains(bool pipelined)
    {
        const string sql = "SELECT a, SUM(b) AS s FROM t GROUP BY a";
        var r = await PipelineRunner.CreateAsync(
            new Catalog(),
            new (IInputConnector, SqlSchema?)[] { (Faulted(), TwoInts()) },
            cat => PlanToCircuit.Compile(
                ((SelectPlan)new Resolver(cat).Resolve(DbspNet.Sql.Parser.Parser.ParseStatement(sql))).Query,
                options: new CompileOptions { StoredOutput = true }),
            System.Array.Empty<IOutputConnector>());
        Assert.Equal(2L, pipelined ? await r.DrainPipelinedAsync() : await r.DrainAsync());
        Assert.Equal(1L, r.Query.CurrentView.WeightOf(new StructuralRow([1, 30L])).Value);
        Assert.Equal(1L, r.Query.CurrentView.WeightOf(new StructuralRow([4, 4L])).Value);
        Assert.Equal(0L, r.Query.CurrentView.WeightOf(new StructuralRow([9, 0L])).Value);

        // The last tick's error rows: version 1's.
        var row = Assert.Single(Sql.IngestQuarantineTests.Rows(r.Query.Errors));
        Assert.Equal(FaultedMetadata, row.Metadata);
        Assert.Equal(1L, Assert.Single(r.IngestErrorStats()).IngestErrors);
    }

    // One version: a batch with a row error (a NULL in NOT NULL b), then a batch error (b as BIGINT).
    private static Source RowErrorThenBatchError() => new(
    [
        [
            V(Rows((1, 10), (9, null))),
            V(new RecordBatch.Builder()
                .Append("a", false, new Int32Array.Builder().Append(2).Build())
                .Append("b", false, new Int64Array.Builder().Append(5).Build())
                .Build()),
        ],
    ]);

    /// <summary>
    /// A version whose later batch has a batch error is rejected whole, on every drain: the earlier
    /// batch's quarantined row is neither counted nor logged, so the stats and the log hold the
    /// rejected batch only, and error_view nothing. (The pipelined drain checks the whole version
    /// on its reader before it pushes any of it.)
    /// </summary>
    [Theory]
    [InlineData("program", 1)]
    [InlineData("program", 3)]
    [InlineData("pipeline", 0)]
    [InlineData("pipelined", 0)]
    public async Task ALaterBatchError_RejectsTheVersion_AndCountsNoneOfItsRowErrors(string runner, int workers)
    {
        var logged = new List<string>();
        if (runner == "program")
        {
            var r = await Runner(workers, RowErrorThenBatchError(), null, null);
            try
            {
                var sink = r.Program?.ErrorSink ?? r.ParallelProgram!.ErrorSink;
                sink.Logged += (_, m) => logged.Add(m);
                await Assert.ThrowsAsync<InputContractException>(async () => await r.RunBatchAsync());
                Assert.False(r.Poisoned);
                Assert.Empty(Sql.IngestQuarantineTests.Rows(Output(r, ErrorView.Name)));
                AssertOnlyTheRejection(r.IngestErrorStats(), logged);
            }
            finally
            {
                r.ParallelProgram?.Dispose();
            }

            return;
        }

        const string sql = "SELECT a, SUM(b) AS s FROM t GROUP BY a";
        var p = await PipelineRunner.CreateAsync(
            new Catalog(),
            new (IInputConnector, SqlSchema?)[] { (RowErrorThenBatchError(), TwoInts()) },
            cat => PlanToCircuit.Compile(
                ((SelectPlan)new Resolver(cat).Resolve(DbspNet.Sql.Parser.Parser.ParseStatement(sql))).Query,
                options: new CompileOptions { StoredOutput = true }),
            System.Array.Empty<IOutputConnector>());
        p.Query.ErrorSink!.Logged += (_, m) => logged.Add(m);
        await Assert.ThrowsAsync<InputContractException>(async () =>
            _ = runner == "pipelined" ? await p.DrainPipelinedAsync() : await p.DrainAsync());
        AssertOnlyTheRejection(p.IngestErrorStats(), logged);
    }

    private static void AssertOnlyTheRejection(IReadOnlyList<IngestErrorStat> stats, List<string> logged)
    {
        var stat = Assert.Single(stats);
        Assert.Equal(1L, stat.IngestErrors);
        Assert.StartsWith("arrow_type: ", stat.LastError, StringComparison.Ordinal);
        Assert.StartsWith("arrow_type: ", Assert.Single(logged), StringComparison.Ordinal);
    }

    /// <summary>An Arrow IPC stream's NULL weight is a row error: quarantined with a null weight.</summary>
    [Fact]
    public void ArrowIpc_NullWeight_IsQuarantined()
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        var batch = new RecordBatch.Builder()
            .Append("a", false, new Int32Array.Builder().Append(1).Append(2).Build())
            .Append("b", false, new Int32Array.Builder().Append(10).Append(5).Build())
            .Append("__weight", true, new Int64Array.Builder().Append(1).AppendNull().Build())
            .Build();
        using var memory = new MemoryStream();
        using (var w = new Apache.Arrow.Ipc.ArrowStreamWriter(memory, batch.Schema, leaveOpen: true))
        {
            w.WriteRecordBatch(batch);
            w.WriteEnd();
        }

        memory.Position = 0;
        p.Inputs["t"].ReadArrowStream(memory);
        p.Step();
        Assert.True(Oracle((1, 10))["totals"].Equals(p.Outputs["totals"].CurrentView));
        var row = Assert.Single(Sql.IngestQuarantineTests.Rows(p.Outputs[ErrorView.Name].CurrentView));
        Assert.Equal("""{"columns":{"a":2,"b":5},"weight":null,"source":null,"offset":null,"row":1}""", row.Metadata);
        Assert.StartsWith("malformed_weight: ", row.Message, StringComparison.Ordinal);
    }

    /// <summary>The WAL records error_view's rows with the tables' (a replayed push carries only its
    /// good rows), so a reopened program holds each error row once.</summary>
    [Fact]
    public async Task Wal_ReplaysErrorViewRows_Once()
    {
        var wal = new InMemoryTableFileSystem();
        var p = SqlProgram.Compile(ProgramSql, Views);
        await using (var recorder = await WalRecorder.CreateAsync(p, wal))
        {
            p.Inputs["t"].Push([([1, 10], 1), ([9, null], 1)]);
            await recorder.StepAsync();
        }

        var again = SqlProgram.Compile(ProgramSql, Views);
        await using (await WalRecorder.CreateAsync(again, wal))
        {
            var row = Assert.Single(Sql.IngestQuarantineTests.Rows(again.Outputs[ErrorView.Name].CurrentView));
            Assert.Equal(1L, row.Weight);
            Assert.True(Oracle((1, 10))["totals"].Equals(again.Outputs["totals"].CurrentView));
        }
    }

    /// <summary>
    /// The WAL records error_view's input, which holds only ingest errors: a late row joins the
    /// error_view stream after it, so replaying the source pushes regenerates it once and it is never
    /// recorded. A reopened program holds each late row and each ingest error once, whether it replays
    /// the whole WAL or a snapshot plus the ticks after it.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Wal_ReplaysALateRow_Once(bool snapshot)
    {
        string[] sql = ["CREATE TABLE l (ts BIGINT NOT NULL LATENESS 10, x INT NOT NULL)", "CREATE VIEW v AS SELECT ts, SUM(x) AS s FROM l GROUP BY ts"];
        var outputs = new HashSet<string>(["v", ErrorView.Name], StringComparer.Ordinal);
        var wal = new InMemoryTableFileSystem();
        var snapshots = snapshot ? new InMemoryTableFileSystem() : null;
        var p = SqlProgram.Compile(sql, outputs, ArrowSqlSnapshotCodecs.Instance);
        await using (var recorder = await WalRecorder.CreateAsync(p, wal, snapshots))
        {
            p.Inputs["l"].Push([(new object?[] { 100L, 1 }, 1)]);
            await recorder.StepAsync();
            if (snapshot)
            {
                await recorder.WriteSnapshotAsync();
            }

            // A late row (50 < 100 - 10) and an ingest error (a NULL in NOT NULL x).
            p.Inputs["l"].Push([(new object?[] { 50L, 7 }, 1), (new object?[] { 95L, null }, 1), (new object?[] { 96L, 2 }, 1)]);
            await recorder.StepAsync();
            Assert.Equal(2, Sql.IngestQuarantineTests.Rows(p.Outputs[ErrorView.Name].CurrentView).Count);
        }

        var again = SqlProgram.Compile(sql, outputs, ArrowSqlSnapshotCodecs.Instance);
        await using (await WalRecorder.CreateAsync(again, wal, snapshots))
        {
            var rows = Sql.IngestQuarantineTests.Rows(again.Outputs[ErrorView.Name].CurrentView);
            Assert.Equal(2, rows.Count);
            Assert.All(rows, r => Assert.Equal(1L, r.Weight));
            Assert.Single(rows, r => r.Message.StartsWith("late_row: ", StringComparison.Ordinal));
            Assert.Single(rows, r => r.Message.StartsWith("null_in_not_null: ", StringComparison.Ordinal));
            Assert.True(p.Outputs["v"].CurrentView.Equals(again.Outputs["v"].CurrentView));
        }
    }

    /// <summary>The runner's log of ingest errors is rate-limited per table as Feldera's is: ten lines,
    /// then silence until a token is earned, then one line saying how many were suppressed.</summary>
    [Fact]
    public void ErrorLog_IsRateLimited_PerTable()
    {
        var lines = new List<string>();
        long now = 0;
        var log = new IngestErrorLog(lines.Add, () => now);
        for (var i = 0; i < 15; i++)
        {
            log.Log("t", "e" + i);
        }

        log.Log("u", "other");
        Assert.Equal(11, lines.Count);
        Assert.Equal("dbspnet: ingest error in table 't': e9", lines[9]);

        now += (long)(6.1 * System.Diagnostics.Stopwatch.Frequency);
        log.Log("t", "later");
        Assert.Equal(13, lines.Count);
        Assert.StartsWith("dbspnet: suppressed 5 ingest errors of table 't' in the last ", lines[11], StringComparison.Ordinal);
        Assert.Equal("dbspnet: ingest error in table 't': later", lines[12]);
    }
}
