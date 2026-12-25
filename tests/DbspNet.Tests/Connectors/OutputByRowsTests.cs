// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Issue #71's third PR (docs/design-memory-limits.md §7.7): a full write by rows, and every truncate write, streamed
// one batch at a time. The oracle is the whole-view call the runner made before: the same program and input written
// through a sink that does not stream (a wrapper that hides BeginViewWriteAsync) must leave an identical table after
// every batch, for Incremental and Truncate outputs, serial and parallel, views as blocks or managed, and batch limits
// that cut a row's copies across batches.
using Apache.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO.Local;
using Xunit;
using static DbspNet.Tests.Connectors.OutputFromBlocksTests;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Connectors;

public sealed class OutputByRowsTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-outrows-" + Guid.NewGuid().ToString("N"));
    private readonly List<ProgramRunner> _runners = [];
    private readonly List<IOutputConnector> _outputs = [];

    public void Dispose()
    {
        foreach (var o in _outputs)
        {
            o.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }

        foreach (var runner in _runners)
        {
            runner.ParallelProgram?.Dispose();
        }

        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    private string Dir(string arm, string view)
    {
        var dir = Path.Combine(_root, arm, view);
        Directory.CreateDirectory(dir);
        return dir;
    }

    // whole: the sinks wrapped so they do not stream (the runner's whole-view calls). refuse: the Delta sink's streamed
    // append refuses the table (Truncate then writes one transactional write per batch; Incremental declines).
    private async Task<(ProgramRunner Runner, List<IOutputConnector> Outputs)> Runner(
        string arm, List<IReadOnlyList<(object?[] Row, long Weight)>> versions, int workers, OutputMode mode,
        bool whole = false, bool refuse = false, bool smallFiles = false)
    {
        var outputs = Views.Select(v =>
        {
            var delta = new DeltaOutputConnector(v, Dir(arm, v), mode)
            {
                RefuseStreamedAppend = refuse,
                AdjustOptions = smallFiles ? SmallFiles : null,
            };
            return whole ? (IOutputConnector)new WholeView(delta) : delta;
        }).ToList();
        _outputs.AddRange(outputs);
        IInputConnector[] inputs = [new FakeInputConnector("r", Input(), versions)];
        ProgramRunner runner;
        if (workers == 1)
        {
            runner = await ProgramRunner.CreateAsync(SqlProgram.Compile(OutputFromBlocksTests.Sql, new HashSet<string>(Views, StringComparer.Ordinal)), inputs, outputs);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(OutputFromBlocksTests.Sql, new HashSet<string>(Views, StringComparer.Ordinal), workers, out var parallel));
            runner = await ProgramRunner.CreateAsync(parallel!, inputs, outputs);
        }

        _runners.Add(runner);
        return (runner, outputs);
    }

    private async Task AssertSameTables(string a, string b, string when)
    {
        foreach (var view in Views)
        {
            var x = await ReadSink(Dir(a, view));
            var y = await ReadSink(Dir(b, view));
            Assert.True(Same(x, y), $"{when} view {view}:\n{a} {Show(x)}\n{b} {Show(y)}");
            Assert.Empty(await UncommittedFiles(Dir(a, view)));
        }
    }

    /// <summary>
    /// The write by rows (blocks off, or views not held as blocks) leaves the table the whole-view call leaves, after
    /// the first write and every incremental batch after it, Incremental and Truncate. A truncate write streams from
    /// the view's blocks when it can (R1). Batch limits of 1 and 7 rows cut a row's copies across batches; 1 byte makes
    /// every row its own batch.
    /// </summary>
    [Theory]
    [InlineData(1, 1, OutputMode.Incremental, true, 0, 0L)]
    [InlineData(2, 3, OutputMode.Incremental, true, 7, 0L)]
    [InlineData(3, 1, OutputMode.Incremental, false, 1, 0L)]
    [InlineData(4, 3, OutputMode.Incremental, false, 0, 1L)]
    [InlineData(5, 1, OutputMode.Truncate, true, 0, 0L)]
    [InlineData(6, 3, OutputMode.Truncate, true, 7, 0L)]
    [InlineData(7, 1, OutputMode.Truncate, false, 1, 0L)]
    [InlineData(8, 3, OutputMode.Truncate, false, 0, 1L)]
    public async Task AStreamedWriteByRows_LeavesTheTableAWholeWriteLeaves(
        int seed, int workers, OutputMode mode, bool viewsAsBlocks, int batchRows, long batchBytes)
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: viewsAsBlocks);
        using var limits = batchRows > 0 || batchBytes > 0
            ? ViewArrow.UseBatchLimits(batchRows > 0 ? batchRows : 1 << 20, batchBytes > 0 ? batchBytes : 64L << 20)
            : null;
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(seed);
        versions.Add(NextVersion(rng, live, 60));
        var rows = await Runner("rows", versions, workers, mode);
        rows.Runner.ViewBlocks = false;
        var whole = await Runner("whole", versions, workers, mode, whole: true);
        var wholeBatches = 0;
        whole.Runner.BeforeViewBatch = (_, _) => wholeBatches++;
        var blocks = mode == OutputMode.Truncate && viewsAsBlocks ? await Runner("blocks", versions, workers, mode) : default;
        for (var batch = 0; batch < 4; batch++)
        {
            await rows.Runner.RunBatchAsync();
            await whole.Runner.RunBatchAsync();
            await AssertSameTables("rows", "whole", $"batch {batch}");
            if (blocks.Runner is { } b)
            {
                await b.RunBatchAsync();
                await AssertSameTables("blocks", "whole", $"batch {batch}");
                Assert.Equal(Views.Length * (batch + 1), b.ViewBlockWrites);
            }

            var fullWrites = mode == OutputMode.Truncate ? Views.Length * (batch + 1) : Views.Length;
            Assert.Equal(fullWrites, rows.Runner.ViewRowWrites);
            Assert.Equal(0, rows.Runner.ViewBlockWrites);
            if (batch == 0 && (batchRows > 0 || batchBytes > 0))
            {
                Assert.True(rows.Runner.LastViewRowBatches > 1, $"batches {rows.Runner.LastViewRowBatches}");
            }

            versions.Add(NextVersion(rng, live, 20));
        }

        // A sink that does not stream gets the whole-view call, and no batch is built for it: nothing is built and then
        // declined.
        Assert.Equal(0, whole.Runner.ViewRowWrites + whole.Runner.ViewBlockWrites);
        Assert.Equal(0, whole.Runner.ViewRowDeclines + whole.Runner.ViewBlockDeclines);
        Assert.Equal(0, wholeBatches);
        Assert.True(((WholeView)whole.Outputs[0]).Calls > 0);
    }

    /// <summary>
    /// A truncate write to a table engineered-wood's streamed append refuses (identity columns, IcebergCompat; here
    /// forced) still streams, one transactional write per batch in one commit (T2), and leaves the whole write's table.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task ATruncateTableTheStreamedAppendRefuses_IsWrittenOneTransactionalWritePerBatch(int workers)
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var limits = ViewArrow.UseBatchLimits(5, 64L << 20);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(71);
        versions.Add(NextVersion(rng, live, 60));
        var refused = await Runner("refused", versions, workers, OutputMode.Truncate, refuse: true);
        var whole = await Runner("whole", versions, workers, OutputMode.Truncate, whole: true);
        for (var batch = 0; batch < 3; batch++)
        {
            await refused.Runner.RunBatchAsync();
            await whole.Runner.RunBatchAsync();
            await AssertSameTables("refused", "whole", $"batch {batch}");
            versions.Add(NextVersion(rng, live, 20));
        }

        Assert.All(refused.Outputs, o => Assert.True(((DeltaOutputConnector)o).LastTruncatePerBatch));
        Assert.True(refused.Runner.LastViewBlockBatches > 1);

        // A batch per transactional write: the last view's table holds at least one file per batch.
        var files = await new DeltaTableFiles(Dir("refused", Views[^1])).CountAsync();
        Assert.True(files >= refused.Runner.LastViewBlockBatches, $"{files} files for {refused.Runner.LastViewBlockBatches} batches");
    }

    /// <summary>
    /// A partitioned table in Truncate mode (refused in Incremental mode, #146) streams too: the streamed append refuses
    /// it, so each batch is one transactional write, which splits its rows by partition.
    /// </summary>
    [Fact]
    public async Task APartitionedTruncateTable_Streams()
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var limits = ViewArrow.UseBatchLimits(4, 64L << 20);
        string[] sql = ["CREATE TABLE r (k INT NOT NULL, b BIGINT, s VARCHAR)", "CREATE VIEW pv AS SELECT s, k FROM r"];
        var arrow = new Apache.Arrow.Schema.Builder()
            .Field(new Field("s", Apache.Arrow.Types.StringType.Default, true))
            .Field(new Field("k", Apache.Arrow.Types.Int32Type.Default, false))
            .Build();
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(81);
        versions.Add(NextVersion(rng, live, 40));
        var tables = new Dictionary<string, Dictionary<string, long>>(StringComparer.Ordinal);
        foreach (var arm in new[] { "streamed", "whole" })
        {
            var dir = Dir(arm, "pv");
            using (await DeltaTable.CreateAsync(new LocalTableFileSystem(dir), arrow, partitionColumns: ["k"]))
            {
            }

            var delta = new DeltaOutputConnector("pv", dir, OutputMode.Truncate);
            IOutputConnector output = arm == "whole" ? new WholeView(delta) : delta;
            _outputs.Add(output);
            var runner = await ProgramRunner.CreateAsync(
                SqlProgram.Compile(sql, new HashSet<string>(["pv"], StringComparer.Ordinal)),
                [new FakeInputConnector("r", Input(), versions)], [output]);
            await runner.RunBatchAsync();
            if (arm == "streamed")
            {
                Assert.Equal(1, runner.ViewBlockWrites);
                Assert.True(runner.LastViewBlockBatches > 1);
                Assert.True(delta.LastTruncatePerBatch);
            }

            tables[arm] = await ReadSink(dir);
            Assert.Empty(await UncommittedFiles(dir));
        }

        Assert.True(Same(tables["streamed"], tables["whole"]), $"streamed {Show(tables["streamed"])}\nwhole {Show(tables["whole"])}");
        Assert.NotEmpty(tables["whole"]);
    }

    /// <summary>
    /// A write by rows refused part way (a parallel view's negative count; here injected at the second batch) is
    /// abandoned, nothing committed and its files deleted, and the view is written whole instead.
    /// </summary>
    [Theory]
    [InlineData(1, OutputMode.Incremental)]
    [InlineData(3, OutputMode.Incremental)]
    [InlineData(1, OutputMode.Truncate)]
    [InlineData(3, OutputMode.Truncate)]
    public async Task AWriteByRowsRefusedPartWay_IsWrittenWhole(int workers, OutputMode mode)
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var limits = ViewArrow.UseBatchLimits(5, 64L << 20);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(91);
        versions.Add(NextVersion(rng, live, 60));
        var refused = await Runner("refused", versions, workers, mode, smallFiles: true);
        refused.Runner.ViewBlocks = false;
        var whole = await Runner("whole", versions, workers, mode, whole: true);
        using (ViewArrow.UseRefusalAtBatch(2))
        {
            await refused.Runner.RunBatchAsync();
        }

        await whole.Runner.RunBatchAsync();
        Assert.Equal(Views.Length, refused.Runner.ViewRowFallbacks);
        Assert.Equal(0, refused.Runner.ViewRowWrites);
        await AssertSameTables("refused", "whole", "batch 0");
        for (var batch = 1; batch < 3; batch++)
        {
            versions.Add(NextVersion(rng, live, 20));
            await refused.Runner.RunBatchAsync();
            await whole.Runner.RunBatchAsync();
            await AssertSameTables("refused", "whole", $"batch {batch}");
        }
    }

    /// <summary>
    /// docs/design-memory-limits.md §6.3 for a write by rows: an out-of-memory part way is the output write's budget
    /// error, naming the batch in flight, and poisons nothing. The session is abandoned: nothing committed, no file
    /// left. The next batch writes the view, as the whole write does.
    /// </summary>
    [Theory]
    [InlineData(1, OutputMode.Incremental)]
    [InlineData(3, OutputMode.Incremental)]
    [InlineData(1, OutputMode.Truncate)]
    [InlineData(3, OutputMode.Truncate)]
    public async Task AnOutOfMemoryPartWayByRows_IsTheBudgetError_AndTheRetryWritesTheView(int workers, OutputMode mode)
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var limits = ViewArrow.UseBatchLimits(5, 64L << 20);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(101);
        versions.Add(NextVersion(rng, live, 60));
        var oom = await Runner("oom", versions, workers, mode, smallFiles: true);
        oom.Runner.ViewBlocks = false;
        var whole = await Runner("whole", versions, workers, mode, whole: true);
        DbspNet.Core.Circuit.DbspMemoryBudgetException e;
        using (ViewArrow.UseOutOfMemoryAtBatch(3))
        {
            e = await Assert.ThrowsAsync<DbspNet.Core.Circuit.DbspMemoryBudgetException>(async () => await oom.Runner.RunBatchAsync());
        }

        Assert.Equal(DbspNet.Core.Circuit.MemoryBudgetPhase.OutputWrite, e.Phase);
        Assert.Equal(Views[0], e.View);
        Assert.Contains("In flight: batch 3 of its full write", e.Message, StringComparison.Ordinal);
        Assert.Contains("streams one batch at a time", e.Message, StringComparison.Ordinal);
        Assert.False(oom.Runner.Poisoned);
        Assert.Empty(await UncommittedFiles(Dir("oom", Views[0])));
        Assert.Empty(await ReadSink(Dir("oom", Views[0])));

        await whole.Runner.RunBatchAsync();
        versions.Add(NextVersion(rng, live, 20));
        await oom.Runner.RunBatchAsync();
        await whole.Runner.RunBatchAsync();
        await AssertSameTables("oom", "whole", "after the retry");
    }

    /// <summary>
    /// A failure after a truncate write's commit (the runner's own bookkeeping) fails the batch without poisoning: a
    /// Truncate sink keeps nothing between writes, so there is nothing to reset, and the next write replaces the table.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task AFailureAfterATruncateCommit_IsRetried(int workers)
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(111);
        versions.Add(NextVersion(rng, live, 40));
        var failed = await Runner("failed", versions, workers, OutputMode.Truncate);
        var whole = await Runner("whole", versions, workers, OutputMode.Truncate, whole: true);
        var armed = true;
        failed.Runner.AfterSinkCommit = view =>
        {
            if (armed && view == "bag")
            {
                armed = false;
#pragma warning disable CA2201 // an injected out-of-memory, as the memory-limit tests raise
                throw new OutOfMemoryException("injected: out of memory after the sink committed");
#pragma warning restore CA2201
            }
        };

        await Assert.ThrowsAsync<DbspNet.Core.Circuit.DbspMemoryBudgetException>(async () => await failed.Runner.RunBatchAsync());
        Assert.False(failed.Runner.Poisoned);
        await whole.Runner.RunBatchAsync();
        for (var batch = 0; batch < 2; batch++)
        {
            versions.Add(NextVersion(rng, live, 20));
            await failed.Runner.RunBatchAsync();
            await whole.Runner.RunBatchAsync();
            await AssertSameTables("failed", "whole", $"batch {batch}");
        }
    }

    /// <summary>
    /// The public contract (S3): a connector outside the engine that implements BeginViewWriteAsync gets the view in
    /// batches within the limits, with each row's key in Incremental mode and none in Truncate mode, and its batches
    /// add up to what the whole-view call carries. One that does not implement it gets the whole-view call.
    /// </summary>
    [Theory]
    [InlineData(1, OutputMode.Incremental)]
    [InlineData(3, OutputMode.Incremental)]
    [InlineData(1, OutputMode.Truncate)]
    [InlineData(3, OutputMode.Truncate)]
    public async Task AThirdPartySink_StreamsThroughThePublicContract(int workers, OutputMode mode)
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var limits = ViewArrow.UseBatchLimits(6, 64L << 20);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>> { NextVersion(new Random(121), [], 60) };
        var streamed = Views.Select(v => new RecordingSink(v, mode, streams: true)).ToList();
        var whole = Views.Select(v => new RecordingSink(v, mode, streams: false)).ToList();
        foreach (var sinks in new[] { streamed, whole })
        {
            IInputConnector[] inputs = [new FakeInputConnector("r", Input(), versions)];
            var outputs = sinks.Cast<IOutputConnector>().ToList();
            ProgramRunner runner;
            if (workers == 1)
            {
                runner = await ProgramRunner.CreateAsync(SqlProgram.Compile(OutputFromBlocksTests.Sql, new HashSet<string>(Views, StringComparer.Ordinal)), inputs, outputs);
            }
            else
            {
                Assert.True(SqlProgram.TryCompileParallel(OutputFromBlocksTests.Sql, new HashSet<string>(Views, StringComparer.Ordinal), workers, out var parallel));
                runner = await ProgramRunner.CreateAsync(parallel!, inputs, outputs);
            }

            _runners.Add(runner);
            await runner.RunBatchAsync();
        }

        for (var v = 0; v < Views.Length; v++)
        {
            var s = streamed[v];
            Assert.True(Same(s.Committed, whole[v].Committed), $"{Views[v]}: streamed {Show(s.Committed)}\nwhole {Show(whole[v].Committed)}");
            Assert.NotEmpty(s.Committed);
            Assert.Equal(0, s.WholeCalls);
            Assert.True(s.Batches > 1, $"{Views[v]}: {s.Batches} batches");
            Assert.All(s.BatchRows, n => Assert.InRange(n, 1, 6));
            Assert.Equal(mode == OutputMode.Incremental, s.Keyed);
            Assert.Equal(1, whole[v].WholeCalls);
            Assert.Equal(0, whole[v].Batches);
            Assert.True(whole[v].Begins > 0); // it implements the contract and declines, so the runner asks it first
        }
    }

    /// <summary>
    /// A parallel truncate write no longer leaves the formed view cached until the next step (the whole write used
    /// CurrentView, which caches it): nor does the streamed one, which never forms it.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AParallelTruncateWrite_LeavesNoFormedViewCached(bool streamed)
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>> { NextVersion(new Random(131), [], 40) };
        var (runner, _) = await Runner("cached", versions, 3, OutputMode.Truncate, whole: !streamed);
        await runner.RunBatchAsync();
        Assert.All(Views, v => Assert.False(runner.ParallelProgram!.Outputs[v].ViewFormed, v));
    }

    // ---- The row stream itself ----

    private static readonly SqlSchema AllKinds = new([
        new SchemaColumn("i", new SqlIntegerType(true)),
        new SchemaColumn("l", new SqlBigintType(true)),
        new SchemaColumn("r", new SqlRealType(true)),
        new SchemaColumn("d", new SqlDoubleType(true)),
        new SchemaColumn("b", new SqlBooleanType(true)),
        new SchemaColumn("s", new SqlVarcharType(null, true)),
        new SchemaColumn("dt", new SqlDateType(true)),
        new SchemaColumn("t", new SqlTimeType(true)),
        new SchemaColumn("ts", new SqlTimestampType(true)),
        new SchemaColumn("x", new SqlDecimalType(12, 2, true)),
    ]);

    private static StructuralRow KindsRow(int i) => new(
        i % 5 == 0 ? null : i,
        i % 7 == 0 ? null : (long)i * 1_000_003,
        i % 3 == 0 ? null : i / 3f,
        i % 4 == 0 ? null : i / 7.0,
        i % 6 == 0 ? null : i % 2 == 0,
        i % 8 == 0 ? null : Utf8String.Of(new string('é', i % 5) + i.ToString(System.Globalization.CultureInfo.InvariantCulture)),
        i % 9 == 0 ? null : new Date32(i),
        i % 10 == 0 ? null : new Time64(i * 1_000L),
        i % 11 == 0 ? null : new Timestamp(i * 1_000_000L),
        i % 12 == 0 ? null : new Clast.DatabaseDecimal.Values.Decimal128(i * 101));

    /// <summary>Every column kind, nulls included, comes out of a row stream's managed writers as Arrow's own builders
    /// make it (the whole write's columns).</summary>
    [Fact]
    public void ARowStream_WritesEveryColumnKind_AsTheArrowBuildersDo()
    {
        var rows = Enumerable.Range(0, 300).Select(KindsRow).ToList();
        var arrow = DbspNet.Arrow.ArrowSchemaBridge.ToArrow(AllKinds);
        var expected = DbspNet.Arrow.ArrowExtensions.ToArrowView(AllKinds, rows.Select(r => new KeyValuePair<StructuralRow, Z64>(r, new Z64(1)))).Rows;
        using var stream = RowStream.Open(AllKinds, arrow, [rows.Select(r => new KeyValuePair<StructuralRow, Z64>(r, new Z64(1)))], batchRows: 1 << 20);
        var batch = stream.Next()!;
        Assert.Equal(rows.Count, batch.Batch.Length);
        for (var i = 0; i < rows.Count; i++)
        {
            Assert.Equal(FormatRow(expected, i), FormatRow(batch.Batch, i));
        }

        Assert.Equal(ViewArrow.BufferBytes([.. Enumerable.Range(0, batch.Batch.ColumnCount).Select(batch.Batch.Column)]), batch.Bytes);

        // Last: the next batch reuses this one's buffers (native ones are freed).
        Assert.Null(stream.Next());
    }

    /// <summary>
    /// Several sources are merged in row-hash order, so batches cover ascending hash ranges; every copy of every row
    /// comes out, a count's copies cut across batches; each batch keeps to the byte limit, validity included (only a
    /// row larger than it makes a larger batch); and the last batch's rows are let go.
    /// </summary>
    [Theory]
    [InlineData(7, 1L << 20)]
    [InlineData(1000, 900L)]
    [InlineData(3, 1L)]
    public void ARowStream_MergesInHashOrder_ExpandsCounts_AndKeepsTheByteCut(int batchRows, long batchBytes)
    {
        var rng = new Random(batchRows);
        var all = Enumerable.Range(0, 400).Select(KindsRow).ToList();
        var sources = new List<List<KeyValuePair<StructuralRow, Z64>>> { new(), new(), new() };
        var expected = new Dictionary<string, long>(StringComparer.Ordinal);
        var arrow = DbspNet.Arrow.ArrowSchemaBridge.ToArrow(AllKinds);
        foreach (var row in all)
        {
            var count = rng.Next(1, 4);
            sources[rng.Next(3)].Add(new(row, new Z64(count)));
            var key = FormatRow(DbspNet.Arrow.ArrowExtensions.ToArrowView(AllKinds, [new KeyValuePair<StructuralRow, Z64>(row, new Z64(1))]).Rows, 0);
            expected[key] = expected.GetValueOrDefault(key) + count;
        }

        foreach (var s in sources)
        {
            s.Sort((a, b) => ((uint)a.Key.GetHashCode()).CompareTo((uint)b.Key.GetHashCode()));
        }

        var seen = new Dictionary<string, long>(StringComparer.Ordinal);
        using var stream = RowStream.Open(AllKinds, arrow, [.. sources], batchRows: batchRows, batchBytes: batchBytes);
        var last = 0u;
        var batches = 0;
        var total = expected.Values.Sum();
        while (stream.Next() is { } batch)
        {
            batches++;
            Assert.True(stream.Rows <= total, $"{stream.Rows} rows streamed of {total}"); // a repeated batch ends here
            Assert.InRange(batch.Batch.Length, 1, batchRows);
            Assert.True(batch.Bytes <= batchBytes || batch.Batch.Length == 1, $"batch of {batch.Batch.Length} rows holds {batch.Bytes} bytes");
            for (var i = 0; i < batch.Batch.Length; i++)
            {
                var hash = (uint)batch.Rows[i].GetHashCode();
                Assert.True(hash >= last, "out of hash order");
                last = hash;
                var key = FormatRow(batch.Batch, i);
                seen[key] = seen.GetValueOrDefault(key) + 1;
            }
        }

        Assert.False(stream.Refused);
        Assert.True(Same(expected, seen), $"expected {Show(expected)}\nseen {Show(seen)}");
        Assert.Equal(batches, stream.Batches);
        Assert.True(batches > 1);
    }

    /// <summary>
    /// A row stream's byte cut counts validity bitmaps: eight nullable BIGINT columns with nulls in every batch, cut
    /// where a bound without the validity bit would let one more row in and its buffers exceed the limit.
    /// </summary>
    [Fact]
    public void ARowStreamsByteCut_CountsItsValidityBitmaps()
    {
        var schema = new SqlSchema([.. Enumerable.Range(0, 8).Select(c => new SchemaColumn("c" + c.ToString(System.Globalization.CultureInfo.InvariantCulture), new SqlBigintType(true)))]);
        var arrow = DbspNet.Arrow.ArrowSchemaBridge.ToArrow(schema);
        var rows = Enumerable.Range(0, 1000)
            .Select(i => new KeyValuePair<StructuralRow, Z64>(
                new StructuralRow([.. Enumerable.Range(0, 8).Select(c => (i + c) % 3 == 0 ? null : (object?)(long)i)]), new Z64(1)))
            .ToList();

        // 100 rows: 6,400 bytes of values and 8 x 13 of validity, 6,504 in all. A bound without validity (64 a row
        // plus 40) admits 100 rows under 6,480; the bound with it (65 a row) admits 99, whose buffers hold 6,440.
        const long Limit = 6480;
        using var stream = RowStream.Open(schema, arrow, [rows], batchRows: 1 << 20, batchBytes: Limit);
        var batches = 0;
        while (stream.Next() is { } batch)
        {
            batches++;
            Assert.True(stream.Rows <= rows.Count, $"{stream.Rows} rows streamed of {rows.Count}"); // a repeated batch ends here
            Assert.True(batch.Bytes <= Limit, $"batch {batches} of {batch.Batch.Length} rows holds {batch.Bytes} bytes");
            Assert.Equal(ViewArrow.BufferBytes([.. Enumerable.Range(0, 8).Select(batch.Batch.Column)]), batch.Bytes);
        }

        Assert.True(batches >= 10);
    }

    /// <summary>A negative count is dropped from a single source (a view holds none; the whole writes dropped it), and
    /// refuses a merged stream, since another worker's count for the same row may cancel it.</summary>
    [Fact]
    public void ARowStream_DropsANegativeCountAlone_AndRefusesItInAMerge()
    {
        var arrow = DbspNet.Arrow.ArrowSchemaBridge.ToArrow(AllKinds);
        KeyValuePair<StructuralRow, Z64>[] rows = [new(KindsRow(1), new Z64(2)), new(KindsRow(2), new Z64(-1)), new(KindsRow(3), new Z64(1))];
        using (var single = RowStream.Open(AllKinds, arrow, [rows]))
        {
            Assert.Equal(3, single.Next()!.Batch.Length);
            Assert.False(single.Refused);
        }

        using var merged = RowStream.Open(AllKinds, arrow, [rows, [new(KindsRow(4), new Z64(1))]], batchRows: 1);
        while (merged.Next() is not null)
        {
            Assert.True(merged.Batches <= 4, "more batches than rows"); // a repeated batch ends here
        }

        Assert.True(merged.Refused);
    }

    /// <summary>
    /// Issue #150: over sources in hash order (each worker's blocked view read from its runs), equal rows are summed
    /// across the sources, so a worker's negative count meets the others' counts for the same row: a row cancelled
    /// across workers is absent, one at +2 and -1 is written once, one only negative is dropped, and rows colliding on
    /// the hash are summed apart. Nothing refuses, and batches still come in hash order. The same sources not in hash
    /// order refuse, and a sum past a long either way refuses.
    /// </summary>
    [Fact]
    public void ARowStream_OverSourcesInHashOrder_SumsEqualRowsAcrossThem()
    {
        var schema = new SqlSchema([new SchemaColumn("k", new SqlBigintType(false))]);
        var arrow = DbspNet.Arrow.ArrowSchemaBridge.ToArrow(schema);
        var (sources, expected) = SignedShards();
        IEnumerable<KeyValuePair<StructuralRow, Z64>> InHashOrder(Dictionary<StructuralRow, long> source) =>
            source.OrderBy(p => (uint)p.Key.GetHashCode()).Select(p => new KeyValuePair<StructuralRow, Z64>(p.Key, new Z64(p.Value))).ToList();

        using (var stream = RowStream.Open(schema, arrow, [.. sources.Select(InHashOrder)], batchRows: 7, hashOrdered: true))
        {
            var seen = new Dictionary<StructuralRow, long>();
            uint last = 0;
            while (stream.Next() is { } batch)
            {
                Assert.True(stream.Rows <= expected.Values.Sum(), $"{stream.Rows} rows streamed"); // a repeated batch ends here
                foreach (StructuralRow row in batch.Rows)
                {
                    var hash = (uint)row.GetHashCode();
                    Assert.True(hash >= last, $"hash {hash} after {last}");
                    last = hash;
                    seen[row] = seen.GetValueOrDefault(row) + 1;
                }
            }

            Assert.False(stream.Refused);
            Assert.Equal(ShowKeys(expected), ShowKeys(seen));
        }

        using (var unordered = RowStream.Open(schema, arrow, [.. sources.Select(InHashOrder)], batchRows: 7))
        {
            while (unordered.Next() is not null)
            {
                Assert.True(unordered.Rows <= expected.Values.Sum() + sources.Sum(s => s.Values.Where(w => w > 0).Sum()), "a repeated batch");
            }

            Assert.True(unordered.Refused);
        }

        // A sum past a long refuses either way, a negative one too rather than being dropped: the whole write's sum
        // rejects both.
        var (x, _) = HashCollision();
        foreach (var (a, b) in new[] { (long.MaxValue, 1L), (long.MinValue, -1L) })
        {
            using var overflow = RowStream.Open(schema, arrow, [[new(x, new Z64(a))], [new(x, new Z64(b))]], hashOrdered: true);
            Assert.Null(overflow.Next());
            Assert.True(overflow.Refused, $"{a} + {b}");
        }
    }

    /// <summary>Three workers' rows (single BIGINT keys) and their positive sums, for issue #150's streams: rows
    /// cancelled across two workers, rows at +2 on one and -1 on another, rows on one worker only, rows only negative,
    /// and two rows colliding on the hash (one at +3 and -1 on two workers, the other at +1 on a third).</summary>
    internal static (Dictionary<StructuralRow, long>[] Sources, Dictionary<StructuralRow, long> Expected) SignedShards()
    {
        var sources = Enumerable.Range(0, 3).Select(_ => new Dictionary<StructuralRow, long>()).ToArray();
        for (long i = -400; i < 0; i++)
        {
            var row = new StructuralRow(i);
            switch ((int)(-i % 4))
            {
                case 0:
                    sources[0][row] = 1;
                    sources[1][row] = -1;
                    break;
                case 1:
                    sources[1][row] = 2;
                    sources[2][row] = -1;
                    break;
                case 2:
                    sources[2][row] = 1;
                    break;
                default:
                    sources[0][row] = -1;
                    break;
            }
        }

        var (x, y) = HashCollision();
        sources[0][x] = 3;
        sources[2][x] = -1;
        sources[1][y] = 1;
        var expected = new Dictionary<StructuralRow, long>();
        foreach (var (row, weight) in sources.SelectMany(s => s))
        {
            expected[row] = expected.GetValueOrDefault(row) + weight;
        }

        return (sources, expected.Where(p => p.Value > 0).ToDictionary(p => p.Key, p => p.Value));
    }

    /// <summary>Two different single-BIGINT rows with the same hash (non-negative keys), found by search.</summary>
    internal static (StructuralRow A, StructuralRow B) HashCollision()
    {
        var seen = new Dictionary<int, long>();
        for (long i = 0; ; i++)
        {
            var hash = new StructuralRow(i).GetHashCode();
            if (seen.TryGetValue(hash, out var j))
            {
                return (new StructuralRow(j), new StructuralRow(i));
            }

            seen[hash] = i;
        }
    }

    private static string ShowKeys(Dictionary<StructuralRow, long> rows) =>
        string.Join(" ", rows.OrderBy(p => (long)p.Key[0]!).Select(p => $"{p.Key[0]}x{p.Value}"));

    /// <summary>
    /// Issue #150 end to end: a parallel view whose workers hold negative counts (a row and a never-inserted
    /// retraction, as signed inputs allow, that differ only in the column the view drops, so they sit on different
    /// workers) streams its full writes, from blocks and by rows, with no refusal, and leaves the table the whole-view
    /// call leaves, Incremental and Truncate, through later batches. Views not held as blocks cannot be read in hash
    /// order: their write by rows still refuses (here at its first batch) and is written whole, to the same table.
    /// </summary>
    [Theory]
    [InlineData(OutputMode.Incremental)]
    [InlineData(OutputMode.Truncate)]
    public async Task AParallelViewWithANegativeCountOnAWorker_StreamsItsFullWrites(OutputMode mode)
    {
        string[] sql = ["CREATE TABLE r (k INT NOT NULL, b BIGINT, s VARCHAR)", "CREATE VIEW proj AS SELECT k, b FROM r"];
        using var limits = ViewArrow.UseBatchLimits(7, 64L << 20);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var first = new List<(object?[] Row, long Weight)>();
        var second = new List<(object?[] Row, long Weight)>();
        for (var i = 0; i < 120; i++)
        {
            first.Add(([i % 5, (long)i, "x"], 1));
            switch (i % 3)
            {
                case 0:
                    // Cancelled once s is dropped; the missing insert arrives in the second version.
                    first.Add(([i % 5, (long)i, "y"], -1));
                    second.Add(([i % 5, (long)i, "y"], 1));
                    break;
                case 1:
                    first.Add(([i % 5, (long)i, "y"], 1));
                    break;
                default:
                    if (i % 2 == 0)
                    {
                        second.Add(([i % 5, (long)i, "x"], -1));
                    }

                    break;
            }
        }

        versions.Add(first);
        const int Workers = 3;
        var arms = new Dictionary<string, (ProgramRunner Runner, IOutputConnector Output)>(StringComparer.Ordinal);
        foreach (var arm in new[] { "blocks", "rows", "whole", "managed" })
        {
            using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: arm != "managed");
            var delta = new DeltaOutputConnector("proj", Dir(arm, "proj"), mode);
            IOutputConnector output = arm == "whole" ? new WholeView(delta) : delta;
            _outputs.Add(output);
            Assert.True(SqlProgram.TryCompileParallel(sql, new HashSet<string>(["proj"], StringComparer.Ordinal), Workers, out var parallel));
            var runner = await ProgramRunner.CreateAsync(parallel!, [new FakeInputConnector("r", Input(), versions)], [output]);
            _runners.Add(runner);
            runner.ViewBlocks = arm == "blocks";
            arms[arm] = (runner, output);
        }

        for (var batch = 0; batch < 3; batch++)
        {
            foreach (var (_, (runner, _)) in arms)
            {
                await runner.RunBatchAsync();
            }

            if (batch == 0)
            {
                // The case under test: some worker holds a negative count.
                Assert.Contains(
                    arms["blocks"].Runner.ParallelProgram!.Outputs["proj"].ShardViews.SelectMany(s => s), kv => kv.Value.Value < 0);
            }

            var whole = await ReadSink(Dir("whole", "proj"));
            Assert.NotEmpty(whole);
            foreach (var arm in new[] { "blocks", "rows", "managed" })
            {
                var table = await ReadSink(Dir(arm, "proj"));
                Assert.True(Same(table, whole), $"batch {batch} {arm}:\n{Show(table)}\nwhole {Show(whole)}");
                Assert.Empty(await UncommittedFiles(Dir(arm, "proj")));
            }

            var fullWrites = mode == OutputMode.Truncate ? batch + 1 : 1;
            Assert.Equal(fullWrites, arms["blocks"].Runner.ViewBlockWrites);
            Assert.Equal(0, arms["blocks"].Runner.ViewBlockFallbacks);
            Assert.Equal(fullWrites, arms["rows"].Runner.ViewRowWrites);
            Assert.Equal(0, arms["rows"].Runner.ViewRowFallbacks);
            // Refused at its first batch (before any sink call), so written whole. The second version's missing inserts
            // leave no worker negative, so later truncate writes stream.
            Assert.Equal(mode == OutputMode.Truncate ? batch : 0, arms["managed"].Runner.ViewRowWrites);
            versions.Add(batch == 0 ? second : []);
        }
    }

    /// <summary>
    /// The blocked index takes a write's row batches as runs of their own at once (it keeps no row until the commit):
    /// batches in hash order concatenate rather than merge, and every row's address is found after the commit. The
    /// managed index takes them as single adds.
    /// </summary>
    [Fact]
    public void AnIndex_TakesRowBatchesAsRunsAtOnce_AndConcatenatesThemInHashOrder()
    {
        var schema = new SqlSchema([new SchemaColumn("k", new SqlBigintType(false)), new SchemaColumn("s", new SqlVarcharType(null, true))]);
        var rows = Enumerable.Range(0, 640)
            .Select(i => new StructuralRow((long)i, Utf8String.Of("v" + i.ToString(System.Globalization.CultureInfo.InvariantCulture))))
            .OrderBy(r => (uint)r.GetHashCode())
            .ToList();
        foreach (var blocked in new[] { true, false })
        {
            var index = blocked ? OutputRowIndex.CreateBlocked(schema, freezeEntries: 1 << 20, blockEntries: 16) : OutputRowIndex.CreateManaged();
            const int Batches = 8;
            var per = rows.Count / Batches;
            for (var b = 0; b < Batches; b++)
            {
                var batch = rows.GetRange(b * per, per).Cast<object>().ToList();
                var addresses = Enumerable.Range(b * per, per).Select(i => (long)i).ToArray();
                index.AddRows(batch, addresses, per);
            }

            if (blocked)
            {
                // Integrated at once (nothing staged for the commit), and compacted by concatenation only: each batch
                // is a run, and every run that left the list was concatenated, none merged.
                var trace = index.Blocks!.Value.Trace;
                Assert.Equal(rows.Count, trace.RunEntries.Sum());
                Assert.True(trace.Concatenations > 0);
                Assert.Equal(Batches, trace.RunEntries.Count + trace.Concatenations);
            }

            index.Commit();
            Assert.Equal(rows.Count, index.Count);

            for (var i = 0; i < rows.Count; i++)
            {
                Assert.Equal([(long)i], index.AddressesOf(rows[i]));
            }
        }
    }

    /// <summary>A blocked view with rows not yet frozen streams its rows (a scratch run before the runs) rather than
    /// materializing the whole view, and they are the materialized view's rows.</summary>
    [Fact]
    public void StreamRows_WithAnUnfrozenLevel_StreamsTheViewsRows()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // the levels these assert stay unfrozen: at High or above every insert freezes (§5.28)
        var schema = BlockSchema.TryCreate(
            new SqlSchema([new SchemaColumn("k", new SqlBigintType(false))]), new SqlSchema([]))!;
        var trace = new BlockedIndexedTrace(schema, freezeEntries: 64, blockEntries: 8);
        trace.IntegrateRows(Z(Enumerable.Range(0, 100).Select(i => ((long)i, 1L))));
        trace.Freeze();
        trace.IntegrateRows(Z([(5L, 1L), (6L, -1L), (500L, 2L)]));
        Assert.True(trace.ManagedLevels > 0, "the second integration should wait in a managed level");
        var streamed = trace.StreamRows();
        Assert.NotNull(streamed);
        var expected = trace.MaterializeRows().ToDictionary(e => e.Key, e => e.Value.Value);
        var seen = streamed.ToDictionary(e => e.Key, e => e.Value.Value);
        Assert.Equal(expected.Count, seen.Count);
        Assert.All(expected, e => Assert.Equal(e.Value, seen[e.Key]));
        Assert.Equal(2, seen[new StructuralRow(5L)]);
        Assert.False(seen.ContainsKey(new StructuralRow(6L)));
    }

    /// <summary>
    /// Review of #147: the rows not yet frozen may sum past a long on their own while the total over the frozen runs
    /// fits (a frozen weight cancels the excess). Streaming declines (null), and the whole read gives the exact total,
    /// rather than the stream throwing on a weight the trace holds validly.
    /// </summary>
    [Fact]
    public void StreamRows_WhenTheUnfrozenRowsAloneOverflow_Declines()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // the levels these assert stay unfrozen: at High or above every insert freezes (§5.28)
        var schema = BlockSchema.TryCreate(
            new SqlSchema([new SchemaColumn("k", new SqlBigintType(false))]), new SqlSchema([]))!;
        var trace = new BlockedIndexedTrace(schema, freezeEntries: 64, blockEntries: 8);
        trace.IntegrateRows(Z([(1L, long.MinValue), (2L, 1L)]));
        trace.Freeze();
        trace.IntegrateRows(Z([(1L, long.MaxValue)]));
        trace.IntegrateRows(Z([(1L, 2L)]));
        Assert.True(trace.ManagedLevels > 0, "the later integrations should wait in managed levels");
        Assert.Null(trace.StreamRows());
        Assert.Null(trace.StreamEntries());
        var whole = trace.MaterializeRows().ToDictionary(e => e.Key, e => e.Value.Value);
        Assert.Equal(1L, whole[new StructuralRow(1L)]);
        Assert.Equal(1L, whole[new StructuralRow(2L)]);
    }

    private static ZSet<StructuralRow, Z64> Z(IEnumerable<(long Key, long Weight)> rows)
    {
        var b = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (k, w) in rows)
        {
            b.Add(new StructuralRow(k), new Z64(w));
        }

        return b.Build();
    }

    // The Delta table's active data files (its log replayed).
    private sealed class DeltaTableFiles(string dir)
    {
        public async Task<int> CountAsync()
        {
            using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(dir), cancellationToken: CancellationToken.None);
            return table.CurrentSnapshot.ActiveFiles.Count;
        }
    }

    /// <summary>A sink as a connector outside the engine sees it, without the streamed contract: forwards every call but
    /// <see cref="IOutputConnector.BeginViewWriteAsync"/>, so the runner makes the whole-view calls.</summary>
    private sealed class WholeView(IOutputConnector inner) : IOutputConnector
    {
        public int Calls { get; private set; }

        public string ViewName => inner.ViewName;

        public OutputMode Mode => inner.Mode;

        public ValueTask BindSchemaAsync(SqlSchema viewSchema, CancellationToken cancellationToken) => inner.BindSchemaAsync(viewSchema, cancellationToken);

        public ValueTask WriteViewAsync(RecordBatch view, long[] weights, long tick, CancellationToken cancellationToken)
        {
            Calls++;
            return inner.WriteViewAsync(view, weights, tick, cancellationToken);
        }

        public ValueTask WriteDeltaAsync(RecordBatch delta, long[] weights, long tick, CancellationToken cancellationToken) =>
            inner.WriteDeltaAsync(delta, weights, tick, cancellationToken);

        public ValueTask ApplyChangesAsync(
            RecordBatch inserts, IReadOnlyList<object> insertKeys, IReadOnlyList<(object Key, long Count)> deletes, long tick, CancellationToken cancellationToken)
        {
            Calls++;
            return inner.ApplyChangesAsync(inserts, insertKeys, deletes, tick, cancellationToken);
        }

        public ValueTask ResetAsync(CancellationToken cancellationToken) => inner.ResetAsync(cancellationToken);

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }

    /// <summary>An in-memory sink outside the engine: what it committed, formatted, and how it was written. With
    /// <c>streams</c> it implements the public streamed contract, copying each batch's rows before returning.</summary>
    private sealed class RecordingSink(string view, OutputMode mode, bool streams) : IOutputConnector
    {
        public Dictionary<string, long> Committed { get; private set; } = new(StringComparer.Ordinal);

        public int WholeCalls { get; private set; }

        public int Batches { get; private set; }

        public List<int> BatchRows { get; } = [];

        public bool Keyed { get; private set; }

        public int Begins { get; private set; }

        public string ViewName => view;

        public OutputMode Mode => mode;

        public ValueTask BindSchemaAsync(SqlSchema viewSchema, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask WriteViewAsync(RecordBatch view, long[] weights, long tick, CancellationToken cancellationToken)
        {
            WholeCalls++;
            Committed = Rows(view);
            return ValueTask.CompletedTask;
        }

        public ValueTask WriteDeltaAsync(RecordBatch delta, long[] weights, long tick, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask ApplyChangesAsync(
            RecordBatch inserts, IReadOnlyList<object> insertKeys, IReadOnlyList<(object Key, long Count)> deletes, long tick, CancellationToken cancellationToken)
        {
            WholeCalls++;
            Committed = Rows(inserts);
            return ValueTask.CompletedTask;
        }

        public ValueTask ResetAsync(CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask<IViewWriteSession?> BeginViewWriteAsync(long tick, CancellationToken cancellationToken)
        {
            Begins++;
            return ValueTask.FromResult<IViewWriteSession?>(streams ? new Session(this) : null);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private static Dictionary<string, long> Rows(RecordBatch batch)
        {
            var map = new Dictionary<string, long>(StringComparer.Ordinal);
            for (var i = 0; i < batch.Length; i++)
            {
                var key = FormatRow(batch, i);
                map[key] = map.GetValueOrDefault(key) + 1;
            }

            return map;
        }

        private sealed class Session(RecordingSink sink) : IViewWriteSession
        {
            private readonly Dictionary<string, long> _staged = new(StringComparer.Ordinal);

            public ValueTask AddAsync(RecordBatch batch, IReadOnlyList<object>? keys, CancellationToken cancellationToken)
            {
                Assert.Equal(sink.Mode == OutputMode.Incremental, keys is not null);
                if (keys is not null)
                {
                    Assert.Equal(batch.Length, keys.Count);
                    Assert.All(keys, k => Assert.IsType<StructuralRow>(k));
                }

                sink.Keyed = keys is not null;
                sink.Batches++;
                sink.BatchRows.Add(batch.Length);
                foreach (var (row, n) in Rows(batch))
                {
                    _staged[row] = _staged.GetValueOrDefault(row) + n;
                }

                return ValueTask.CompletedTask;
            }

            public ValueTask CompleteAsync(CancellationToken cancellationToken)
            {
                sink.Committed = new Dictionary<string, long>(_staged, StringComparer.Ordinal);
                return ValueTask.CompletedTask;
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
