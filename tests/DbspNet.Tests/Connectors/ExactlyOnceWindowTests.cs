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
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Circuit;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Persistence;
using EngineeredWood.DeltaLake.Table;
using SqlSchema = DbspNet.Sql.Plan.Schema;
using EwLocalFs = EngineeredWood.IO.Local.LocalTableFileSystem;

namespace DbspNet.Tests.Connectors;

/// <summary>
/// Exactly-once end to end (docs/design-robustness.md, Phase 2; docs/design-connectors.md,
/// "Exactly-once"), in process: Delta sources and Delta sinks under <see cref="ProgramRunner"/>,
/// a crash simulated at the output write (before or after it) or at the snapshot, then a fresh
/// runner over the same directories. The sink must equal an uninterrupted run's. The real-process
/// kills are in <c>Persistence/CrashLoops</c>.
/// </summary>
public sealed class ExactlyOnceWindowTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-eo-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            TestDirectory.Delete(_root);
        }
    }

    private static SqlSchema TwoInts() =>
        new([new SchemaColumn("a", new SqlIntegerType(false)), new SchemaColumn("b", new SqlIntegerType(false))]);

    private static readonly string[] Sql =
    [
        "CREATE TABLE x (a INT NOT NULL, b INT NOT NULL)",
        "CREATE TABLE y (a INT NOT NULL, b INT NOT NULL)",
        "CREATE VIEW u AS SELECT a, b FROM x UNION ALL SELECT a, b FROM y",
        "CREATE VIEW g AS SELECT b, COUNT(*) AS n FROM u GROUP BY b",
    ];

    // Each batch appends one version to x and one to y. Copies of a row and deletes included.
    private static readonly (object?[][] X, object?[][] Y)[] Script =
    [
        ([[1, 1], [2, 1], [2, 1]], [[10, 2]]),
        ([[3, 2]], [[11, 1], [12, 3]]),
        ([[4, 3], [4, 3]], [[13, 2]]),
        ([[5, 1]], [[14, 4]]),
        ([[6, 4]], [[15, 1]]),
    ];

    /// <summary>The store, passing its journal through, that crashes at its N-th snapshot.</summary>
    private sealed class CrashOnSave(SnapshotCheckpointStore inner, int failOn) : ICheckpointStore, ICheckpointJournalStore
    {
        private int _saves;

        public TickJournal Journal => inner.Journal;

        public ValueTask SaveAsync(RootCircuit circuit, IReadOnlyList<SourceCheckpoint> offsets, CancellationToken cancellationToken) =>
            ++_saves == failOn ? throw new IOException("simulated crash at the snapshot") : inner.SaveAsync(circuit, offsets, cancellationToken);

        public ValueTask<CheckpointState?> TryRestoreAsync(RootCircuit circuit, CancellationToken cancellationToken) =>
            inner.TryRestoreAsync(circuit, cancellationToken);
    }

    /// <summary>A sink that crashes at its N-th changelog write, before or after the inner write, or
    /// (<paramref name="atResume"/>) when the runner resumes it.</summary>
    private sealed class CrashOnWrite(IOutputConnector inner, int failOn, bool after, bool atResume = false) : IOutputConnector
    {
        private int _writes;

        public string ViewName => inner.ViewName;

        public OutputMode Mode => inner.Mode;

        public ValueTask BindSchemaAsync(SqlSchema viewSchema, CancellationToken cancellationToken) => inner.BindSchemaAsync(viewSchema, cancellationToken);

        public ValueTask WriteViewAsync(RecordBatch view, long[] weights, long tick, CancellationToken cancellationToken) =>
            inner.WriteViewAsync(view, weights, tick, cancellationToken);

        public async ValueTask WriteDeltaAsync(RecordBatch delta, long[] weights, long tick, CancellationToken cancellationToken)
        {
            var crash = ++_writes == failOn;
            if (crash && !after)
            {
                throw new IOException("simulated crash before the output write");
            }

            await inner.WriteDeltaAsync(delta, weights, tick, cancellationToken);
            if (crash)
            {
                throw new IOException("simulated crash after the output write");
            }
        }

        public ValueTask<long> ResumeChangelogAsync(bool fresh, CancellationToken cancellationToken) =>
            atResume ? throw new IOException("simulated crash at the resume") : inner.ResumeChangelogAsync(fresh, cancellationToken);

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }

    /// <summary>Delta sources x and y, appended to batch by batch.</summary>
    private sealed class Sources : IDisposable
    {
        private readonly DeltaTable _x;
        private readonly DeltaTable _y;

        private Sources(string root, DeltaTable x, DeltaTable y)
        {
            Root = root;
            _x = x;
            _y = y;
        }

        public string Root { get; }

        public int Appended { get; private set; }

        public static async Task<Sources> CreateAsync(string root)
        {
            async Task<DeltaTable> Table(string name)
            {
                var dir = Path.Combine(root, name);
                Directory.CreateDirectory(dir);
                return await DeltaTable.CreateAsync(new EwLocalFs(dir), ArrowSchemaBridge.ToArrow(TwoInts()));
            }

            return new Sources(root, await Table("x"), await Table("y"));
        }

        public async Task AppendAsync(object?[][]? x, object?[][]? y)
        {
            if (x is not null)
            {
                await _x.WriteAsync(new[] { ArrowTestData.Batch(TwoInts(), x) }, DeltaWriteMode.Append);
            }

            if (y is not null)
            {
                await _y.WriteAsync(new[] { ArrowTestData.Batch(TwoInts(), y) }, DeltaWriteMode.Append);
            }
        }

        public async Task AppendAsync(int batch)
        {
            await _x.WriteAsync(new[] { ArrowTestData.Batch(TwoInts(), Script[batch].X) }, DeltaWriteMode.Append);
            await _y.WriteAsync(new[] { ArrowTestData.Batch(TwoInts(), Script[batch].Y) }, DeltaWriteMode.Append);
            Appended = batch + 1;
        }

        public IInputConnector[] Connectors() =>
            [new DeltaInputConnector("x", Path.Combine(Root, "x")), new DeltaInputConnector("y", Path.Combine(Root, "y"))];

        public void Dispose()
        {
            _x.Dispose();
            _y.Dispose();
        }
    }

    // Run the script from where the sources are, in one runner (restored first); returns how many
    // batches completed before a crash, or the script's length.
    private static async Task<int> DriveAsync(
        Sources sources, string sinkDir, object? store, CheckpointPolicy? policy, Func<IOutputConnector, IOutputConnector>? wrap = null, string view = "u", bool catchUp = true)
    {
        Directory.CreateDirectory(sinkDir);
        var program = SqlProgram.Compile(Sql, new HashSet<string>([view], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
        var inputs = sources.Connectors();
        IOutputConnector sink = new DeltaOutputConnector(view, sinkDir, OutputMode.Changelog);
        sink = wrap?.Invoke(sink) ?? sink;
        var runner = await ProgramRunner.CreateAsync(program, inputs, [sink], (ICheckpointStore?)store, policy);
        try
        {
            await runner.RestoreAsync();

            // A batch whose versions were appended before a crash is drained by the first batch now.
            var done = Math.Max(0, sources.Appended - 1);
            if (sources.Appended > 0 && catchUp)
            {
                await runner.RunBatchAsync();
                done = sources.Appended;
            }

            while (sources.Appended < Script.Length)
            {
                await sources.AppendAsync(sources.Appended);
                await runner.RunBatchAsync();
                done = sources.Appended;
            }

            return done;
        }
        catch (IOException)
        {
            return -1;
        }
        finally
        {
            foreach (var c in inputs)
            {
                await c.DisposeAsync();
            }

            await sink.DisposeAsync();
        }
    }

    // Every change row of a changelog table, rendered without its batch id (__ts), sorted.
    private static async Task<List<string>> ChangeRows(string dir, bool withBatch = false)
    {
        using var table = await DeltaTable.OpenAsync(new EwLocalFs(dir));
        var rows = new List<string>();
        await foreach (var batch in table.ReadAllAsync(null, CancellationToken.None))
        {
            var columns = withBatch ? batch.ColumnCount : batch.ColumnCount - 1;
            for (var i = 0; i < batch.Length; i++)
            {
                rows.Add(string.Join(",", Enumerable.Range(0, columns).Select(c => batch.Column(c) switch
                {
                    Int32Array x => x.GetValue(i)?.ToString(System.Globalization.CultureInfo.InvariantCulture),
                    Int64Array x => x.GetValue(i)?.ToString(System.Globalization.CultureInfo.InvariantCulture),
                    StringArray x => x.GetString(i),
                    var x => x.GetType().Name,
                })));
            }
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    // The uninterrupted run's change rows, batch ids included.
    private async Task<List<string>> OracleAsync(string view)
    {
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "oracle-src"));
        var dir = Path.Combine(_root, "oracle");
        Assert.Equal(Script.Length, await DriveAsync(sources, dir, store: null, policy: null, view: view));
        return await ChangeRows(dir, withBatch: true);
    }

    public static TheoryData<string, int> Crashes() => new()
    {
        { "before-write", 1 }, { "after-write", 1 }, { "snapshot", 1 },
        { "before-write", 4 }, { "after-write", 4 }, { "snapshot", 2 },
    };

    [Theory]
    [MemberData(nameof(Crashes))]
    public async Task Changelog_CrashAroundTheWrite_NeitherLosesNorDuplicates_EveryBatch(string at, int n) =>
        await CrashAndRecover(at, n, CheckpointPolicy.EveryBatch);

    [Theory]
    [MemberData(nameof(Crashes))]
    public async Task Changelog_CrashAroundTheWrite_NeitherLosesNorDuplicates_JournalSnapshotEvery2(string at, int n) =>
        await CrashAndRecover(at, n, new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 2 });

    // The view is the grouped count, whose changes are deletes as well as inserts. The batch ids must
    // match too: the journal makes the restart cut its batches where the first run did.
    private async Task CrashAndRecover(string at, int n, CheckpointPolicy policy)
    {
        var expected = await OracleAsync("g");
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "src"));
        var sinkDir = Path.Combine(_root, "sink");
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var crashing = at == "snapshot" ? (object)new CrashOnSave(store, n) : store;
        Func<IOutputConnector, IOutputConnector>? wrap = at == "snapshot" ? null : s => new CrashOnWrite(s, n, after: at == "after-write");

        Assert.Equal(-1, await DriveAsync(sources, sinkDir, crashing, policy, wrap, "g"));
        Assert.Equal(Script.Length, await DriveAsync(sources, sinkDir, store, policy, view: "g"));

        Assert.Equal(expected, await ChangeRows(sinkDir, withBatch: true));
    }

    [Fact]
    public async Task Changelog_TwoCrashesInARow_StillExact()
    {
        var expected = await OracleAsync("u");
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "src"));
        var sinkDir = Path.Combine(_root, "sink");
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var policy = new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 3 };

        Assert.Equal(-1, await DriveAsync(sources, sinkDir, store, policy, s => new CrashOnWrite(s, 3, after: true)));
        Assert.Equal(-1, await DriveAsync(sources, sinkDir, store, policy, s => new CrashOnWrite(s, 1, after: true)));
        Assert.Equal(Script.Length, await DriveAsync(sources, sinkDir, store, policy));

        Assert.Equal(expected, await ChangeRows(sinkDir, withBatch: true));
    }

    [Fact]
    public async Task Changelog_ReplayedBatch_IsWrittenUnderItsOwnId_ThoughNewDataArrived()
    {
        // The batch journaled and not written before the crash comes back from the replay; the next
        // batch already has new versions to drain. The replayed batch must not merge into it.
        var expected = await OracleAsync("g");
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "src"));
        var sinkDir = Path.Combine(_root, "sink");
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var policy = new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 4 };

        Assert.Equal(-1, await DriveAsync(sources, sinkDir, store, policy, s => new CrashOnWrite(s, 2, after: false), "g"));
        Assert.Equal(Script.Length, await DriveAsync(sources, sinkDir, store, policy, view: "g", catchUp: false));

        Assert.Equal(expected, await ChangeRows(sinkDir, withBatch: true));
    }

    [Fact]
    public async Task Changelog_CopiesOfARow_AreThatManyChangeRows()
    {
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "src"));
        await sources.AppendAsync(0);
        var sinkDir = Path.Combine(_root, "sink");
        Directory.CreateDirectory(sinkDir);
        var program = SqlProgram.Compile(Sql, new HashSet<string>(["u"], StringComparer.Ordinal));
        var inputs = sources.Connectors();
        await using var sink = new DeltaOutputConnector("u", sinkDir, OutputMode.Changelog);
        var runner = await ProgramRunner.CreateAsync(program, inputs, [sink]);
        await runner.RunBatchAsync();
        foreach (var c in inputs)
        {
            await c.DisposeAsync();
        }

        // Batch 0 inserts (2,1) twice: two change rows, not one.
        Assert.Equal(["1,1,i", "10,2,i", "2,1,i", "2,1,i"], await ChangeRows(sinkDir));
    }

    [Fact]
    public async Task Changelog_FreshStart_DropsAnEarlierRunsRows()
    {
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "src"));
        var sinkDir = Path.Combine(_root, "sink");
        Assert.Equal(Script.Length, await DriveAsync(sources, sinkDir, store: null, policy: null));
        var first = await ChangeRows(sinkDir);

        // A new run from nothing (a new store) drains the whole history as one batch. The sink holds
        // that batch alone: not the first run's batches, nor nothing because it took the id for one.
        Assert.Equal(Script.Length, await DriveAsync(sources, sinkDir, new SnapshotCheckpointStore(new InMemoryTableFileSystem()), null));
        var again = await ChangeRows(sinkDir, withBatch: true);
        Assert.Equal(first, (await ChangeRows(sinkDir)));
        Assert.Single(again.Select(r => r[(r.LastIndexOf(',') + 1)..]).Distinct());
    }

    // A crash after a batch that read only y, then x gains a version before the restart: drained
    // afresh, round-robin would put x first and renumber the ticks, and a sink that dedups on the
    // batch id would skip x's change and take y's twice. The journal makes the restart replay
    // y's tick as it was.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Changelog_UnevenSources_CrashAfterTheWrite_NeitherLosesNorDuplicates(bool journalPolicy)
    {
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "src"));
        var sinkDir = Path.Combine(_root, "sink");
        Directory.CreateDirectory(sinkDir);
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var policy = journalPolicy ? new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 4 } : CheckpointPolicy.EveryBatch;

        async Task Batch(Func<IOutputConnector, IOutputConnector>? wrap = null)
        {
            var program = SqlProgram.Compile(Sql, new HashSet<string>(["u"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
            var inputs = sources.Connectors();
            IOutputConnector sink = new DeltaOutputConnector("u", sinkDir, OutputMode.Changelog);
            sink = wrap?.Invoke(sink) ?? sink;
            var runner = await ProgramRunner.CreateAsync(program, inputs, [sink], store, policy);
            try
            {
                await runner.RestoreAsync();
                await runner.RunBatchAsync();
            }
            finally
            {
                foreach (var c in inputs)
                {
                    await c.DisposeAsync();
                }

                await sink.DisposeAsync();
            }
        }

        await sources.AppendAsync([[1, 1]], [[10, 10]]);
        await Batch();
        await sources.AppendAsync(null, [[11, 11]]);
        await Assert.ThrowsAsync<IOException>(() => Batch(s => new CrashOnWrite(s, 1, after: true)));
        await sources.AppendAsync([[2, 2]], null);
        await Batch();

        Assert.Equal(["1,1,i", "10,10,i", "11,11,i", "2,2,i"], await ChangeRows(sinkDir));
    }

    [Fact]
    public async Task DeltaChangelog_ABatchItHolds_IsSkipped()
    {
        var sinkDir = Path.Combine(_root, "sink");
        Directory.CreateDirectory(sinkDir);
        var batch = ArrowTestData.Batch(TwoInts(), [[1, 1]]);
        await using (var sink = new DeltaOutputConnector("v", sinkDir, OutputMode.Changelog))
        {
            await sink.BindSchemaAsync(TwoInts(), CancellationToken.None);
            Assert.Equal(0, await sink.ResumeChangelogAsync(fresh: true, CancellationToken.None));
            await sink.WriteDeltaAsync(batch, [1], 5, CancellationToken.None);
            await sink.WriteDeltaAsync(batch, [1], 5, CancellationToken.None);
        }

        await using (var sink = new DeltaOutputConnector("v", sinkDir, OutputMode.Changelog))
        {
            await sink.BindSchemaAsync(TwoInts(), CancellationToken.None);
            Assert.Equal(5, await sink.ResumeChangelogAsync(fresh: false, CancellationToken.None));
            await sink.WriteDeltaAsync(batch, [1], 5, CancellationToken.None);
            await sink.WriteDeltaAsync(batch, [-1], 7, CancellationToken.None);
        }

        Assert.Equal(["1,1,i,5", "1,1,d,7"], (await ChangeRows(sinkDir, withBatch: true)).OrderBy(r => r[^1]));
    }

    [Fact]
    public async Task DeltaChangelog_AnotherWriterUnderTheSameAppId_FailsTheCommit()
    {
        var sinkDir = Path.Combine(_root, "sink");
        Directory.CreateDirectory(sinkDir);
        var batch = ArrowTestData.Batch(TwoInts(), [[1, 1]]);
        await using var first = new DeltaOutputConnector("v", sinkDir, OutputMode.Changelog);
        await first.BindSchemaAsync(TwoInts(), CancellationToken.None);
        await first.ResumeChangelogAsync(fresh: true, CancellationToken.None);
        await using var second = new DeltaOutputConnector("v", sinkDir, OutputMode.Changelog);
        await second.BindSchemaAsync(TwoInts(), CancellationToken.None);
        await second.ResumeChangelogAsync(fresh: false, CancellationToken.None);

        await first.WriteDeltaAsync(batch, [1], 3, CancellationToken.None);
        await Assert.ThrowsAsync<AppTransactionPreconditionException>(async () =>
            await second.WriteDeltaAsync(batch, [1], 4, CancellationToken.None));
    }

    [Fact]
    public async Task Changelog_CheckpointBeforeTheWrite_IsRefused()
    {
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "src"));
        await sources.AppendAsync(0);
        var sinkDir = Path.Combine(_root, "sink");
        Directory.CreateDirectory(sinkDir);
        var program = SqlProgram.Compile(Sql, new HashSet<string>(["u"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
        var inputs = sources.Connectors();
        await using var sink = new DeltaOutputConnector("u", sinkDir, OutputMode.Changelog);
        var runner = await ProgramRunner.CreateAsync(program, inputs, [sink], new SnapshotCheckpointStore(new InMemoryTableFileSystem()));
        await runner.DrainAsync();

        // The snapshot would drop the drained ticks from the journal before the sink holds them.
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await runner.CheckpointAsync());
        await runner.WriteOutputsAsync();
        await runner.CheckpointAsync();
        foreach (var c in inputs)
        {
            await c.DisposeAsync();
        }
    }

    // A restore queues the batches the sink lacks for the next write. A snapshot before that write
    // would drop them from the journal, and a crash after it would lose them for good.
    [Fact]
    public async Task Changelog_CheckpointBeforeReplayedBatchesAreWritten_IsRefused()
    {
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "src"));
        var sinkDir = Path.Combine(_root, "sink");
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var policy = new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 10 };

        // Batch 1 is written; batch 2 is journaled, and the crash comes before its write.
        Assert.Equal(-1, await DriveAsync(sources, sinkDir, store, policy, s => new CrashOnWrite(s, 2, after: false)));

        var program = SqlProgram.Compile(Sql, new HashSet<string>(["u"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
        var inputs = sources.Connectors();
        await using (var sink = new DeltaOutputConnector("u", sinkDir, OutputMode.Changelog))
        {
            var runner = await ProgramRunner.CreateAsync(program, inputs, [sink], store, policy);
            await runner.RestoreAsync();
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await runner.CheckpointAsync());
            await runner.WriteOutputsAsync();
            await runner.CheckpointAsync();
        }

        foreach (var c in inputs)
        {
            await c.DisposeAsync();
        }

        Assert.Equal(Script.Length, await DriveAsync(sources, sinkDir, store, policy));
        Assert.Equal(await OracleAsync("u"), await ChangeRows(sinkDir, withBatch: true));
    }

    // With a changelog output the journal is written before any output, so the last batch a restore replays may
    // have reached the changelog sink and not the one after it. A checkpoint does not wait for that, and loses
    // nothing: the next batch, by whichever process and with nothing to read, writes the other output whole.
    [Theory]
    [InlineData(OutputMode.Truncate)]
    [InlineData(OutputMode.Incremental)]
    public async Task Changelog_CheckpointAfterARestore_LeavesTheOtherOutputToTheNextBatch(OutputMode mode)
    {
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "src"));
        await sources.AppendAsync(0);
        var (uDir, gDir) = (Path.Combine(_root, "sink"), Path.Combine(_root, "g"));
        Directory.CreateDirectory(uDir);
        Directory.CreateDirectory(gDir);
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var policy = new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 10 };
        async Task Run(IOutputConnector other, Func<ProgramRunner, Task> body)
        {
            var program = SqlProgram.Compile(Sql, new HashSet<string>(["u", "g"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
            var inputs = sources.Connectors();
            await using var sink = new DeltaOutputConnector("u", uDir, OutputMode.Changelog);
            await using var g = other;
            await body(await ProgramRunner.CreateAsync(program, inputs, [sink, g], store, policy));
            foreach (var c in inputs)
            {
                await c.DisposeAsync();
            }
        }

        await Run(new FakeOutputConnector("g", OutputMode.Truncate) { FailAt = 1 }, async r =>
            await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync()));

        long tick = 0;
        await Run(new DeltaOutputConnector("g", gDir, mode), async r =>
        {
            tick = await r.RestoreAsync();
            Assert.True(tick > 0);
            await r.CheckpointAsync();
        });

        await Run(new DeltaOutputConnector("g", gDir, mode), async r =>
        {
            Assert.Equal(tick, await r.RestoreAsync());
            await r.RunBatchAsync();
            Assert.Equal(tick, r.TickCount);
            using var table = await DeltaTable.OpenAsync(new EwLocalFs(gDir));
            long rows = 0;
            await foreach (var batch in table.ReadAllAsync(null, CancellationToken.None))
            {
                rows += batch.Length;
            }

            Assert.True(rows > 0);
            Assert.Equal(r.ViewRowCounts().Single(v => v.Key == "g").Value, rows);
        });
    }

    // A runner started without a restore drops the sink's earlier rows at its first write. It must
    // do so before it journals that batch: a crash in between, then a restore that finds the batch
    // journaled, would resume the sink as it is and keep an earlier run's rows.
    [Fact]
    public async Task Changelog_UnrestoredRunner_CrashAtTheResume_StillStartsFresh()
    {
        using var sources = await Sources.CreateAsync(Path.Combine(_root, "src"));
        var sinkDir = Path.Combine(_root, "sink");
        Assert.Equal(Script.Length, await DriveAsync(sources, sinkDir, store: null, policy: null));
        var first = await ChangeRows(sinkDir);

        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var program = SqlProgram.Compile(Sql, new HashSet<string>(["u"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
        var inputs = sources.Connectors();
        await using (var sink = new CrashOnWrite(new DeltaOutputConnector("u", sinkDir, OutputMode.Changelog), 0, after: false, atResume: true))
        {
            var runner = await ProgramRunner.CreateAsync(program, inputs, [sink], store, CheckpointPolicy.EveryBatch);
            await runner.DrainAsync();
            await Assert.ThrowsAsync<IOException>(async () => await runner.WriteOutputsAsync());
        }

        foreach (var c in inputs)
        {
            await c.DisposeAsync();
        }

        Assert.Equal(Script.Length, await DriveAsync(sources, sinkDir, store, CheckpointPolicy.EveryBatch));
        Assert.Equal(first, await ChangeRows(sinkDir));
        Assert.Single((await ChangeRows(sinkDir, withBatch: true)).Select(r => r[(r.LastIndexOf(',') + 1)..]).Distinct());
    }

    [Fact]
    public async Task Changelog_StoreWithoutAJournal_IsRefused()
    {
        var program = SqlProgram.Compile(Sql, new HashSet<string>(["u"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
        var sink = new FakeOutputConnector("u", OutputMode.Changelog);
        await Assert.ThrowsAsync<ArgumentException>(async () => await ProgramRunner.CreateAsync(
            program,
            [new FakeInputConnector("x", TwoInts(), []), new FakeInputConnector("y", TwoInts(), [])],
            [sink],
            new NoJournalStore()));
    }

    private sealed class NoJournalStore : ICheckpointStore
    {
        public ValueTask SaveAsync(RootCircuit circuit, IReadOnlyList<SourceCheckpoint> offsets, CancellationToken cancellationToken) => default;

        public ValueTask<CheckpointState?> TryRestoreAsync(RootCircuit circuit, CancellationToken cancellationToken) => default;
    }

    // A view sink (Truncate, Incremental): the same crash, then one more batch. Idempotent already.
    [Theory]
    [InlineData(OutputMode.Truncate)]
    [InlineData(OutputMode.Incremental)]
    public async Task ViewSink_CrashBetweenWriteAndCheckpoint_EqualsTheView(OutputMode mode)
    {
        string[] sql = ["CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)", "CREATE VIEW v AS SELECT b, COUNT(*) AS n FROM t GROUP BY b"];
        var dir = Path.Combine(_root, "t");
        Directory.CreateDirectory(dir);
        using var table = await DeltaTable.CreateAsync(new EwLocalFs(dir), ArrowSchemaBridge.ToArrow(TwoInts()));
        var sinkDir = Path.Combine(_root, "sink");
        Directory.CreateDirectory(sinkDir);
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());

        async Task Batch(ICheckpointStore s)
        {
            var program = SqlProgram.Compile(sql, new HashSet<string>(["v"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
            var input = new DeltaInputConnector("t", dir);
            var sink = new DeltaOutputConnector("v", sinkDir, mode);
            var runner = await ProgramRunner.CreateAsync(program, [input], [sink], s);
            try
            {
                await runner.RestoreAsync();
                await runner.RunBatchAsync();
            }
            finally
            {
                await input.DisposeAsync();
                await sink.DisposeAsync();
            }
        }

        await table.WriteAsync(new[] { ArrowTestData.Batch(TwoInts(), [[1, 1], [2, 1], [3, 2]]) }, DeltaWriteMode.Append);
        await Batch(store);
        await table.WriteAsync(new[] { ArrowTestData.Batch(TwoInts(), [[4, 2], [5, 3]]) }, DeltaWriteMode.Append);
        await Assert.ThrowsAsync<IOException>(() => Batch(new CrashOnSave(store, failOn: 1)));
        await table.WriteAsync(new[] { ArrowTestData.Batch(TwoInts(), [[6, 3]]) }, DeltaWriteMode.Append);
        await Batch(store);

        using var sinkTable = await DeltaTable.OpenAsync(new EwLocalFs(sinkDir));
        var rows = new List<string>();
        await foreach (var b in sinkTable.ReadAllAsync(null, CancellationToken.None))
        {
            for (var i = 0; i < b.Length; i++)
            {
                rows.Add(FormattableString.Invariant($"{((Int32Array)b.Column(0)).GetValue(i)},{((Int64Array)b.Column(1)).GetValue(i)}"));
            }
        }

        rows.Sort(StringComparer.Ordinal);
        Assert.Equal(["1,2", "2,2", "3,2"], rows);
    }
}
