// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Issue #148 (docs/design-memory-limits.md §7.8): PipelineRunner's truncate writes stream one batch at a time through
// ProgramRunner's streamed full write (FullViewWriter). The oracle is the whole-view call: the same query and input
// written through a Delta sink wrapped so it does not stream must leave an identical table. The pipelined drain no longer
// writes behind (the stream reads the view, which the next step changes), and an out-of-memory in the write is the output
// write's budget error, which poisons nothing.
using Apache.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;
using static DbspNet.Tests.Connectors.OutputFromBlocksTests;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Connectors;

public sealed class PipelineRunnerStreamingTests : IDisposable
{
    // A bag view (duplicate rows written as copies) and an aggregate.
    private const string Bag = "SELECT a, b FROM t WHERE b > 1";
    private const string Agg = "SELECT a, SUM(b) AS s, COUNT(*) AS c FROM t GROUP BY a";

    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-pipestream-" + Guid.NewGuid().ToString("N"));
    private readonly List<IOutputConnector> _outputs = [];

    public void Dispose()
    {
        foreach (var o in _outputs)
        {
            o.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }

        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    private string Dir(string arm, int output)
    {
        var dir = Path.Combine(_root, arm, "v" + output);
        Directory.CreateDirectory(dir);
        return dir;
    }

    private static SqlSchema TwoInts() =>
        new([new SchemaColumn("a", new SqlIntegerType(false)), new SchemaColumn("b", new SqlIntegerType(false))]);

    // Random insert/delete versions, with duplicate rows: deletes remove a copy that is present.
    private static List<IReadOnlyList<(object?[] Row, long Weight)>> Versions(int seed, int count = 5, int rows = 40)
    {
        var rng = new Random(seed);
        var live = new List<object?[]>();
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        for (var v = 0; v < count; v++)
        {
            var version = new List<(object?[] Row, long Weight)>();
            for (var i = 0; i < rows; i++)
            {
                if (live.Count > 0 && rng.Next(4) == 0)
                {
                    var at = rng.Next(live.Count);
                    version.Add((live[at], -1));
                    live.RemoveAt(at);
                }
                else
                {
                    object?[] row = [(long)rng.Next(12), (long)rng.Next(5)];
                    version.Add((row, 1));
                    live.Add(row);
                }
            }

            versions.Add(version);
        }

        return versions;
    }

    private static Task<PipelineRunner> Create(
        string sql, List<IReadOnlyList<(object?[] Row, long Weight)>> versions, IReadOnlyList<IOutputConnector> outputs,
        ICheckpointStore? checkpoint = null) =>
        PipelineRunner.CreateAsync(
            new Catalog(),
            new (IInputConnector, SqlSchema?)[] { (new FakeInputConnector("t", TwoInts(), versions), TwoInts()) },
            cat => PlanToCircuit.Compile(
                ((SelectPlan)new Resolver(cat).Resolve(DbspNet.Sql.Parser.Parser.ParseStatement(sql))).Query,
                checkpoint is null ? null : ArrowSqlSnapshotCodecs.Instance,
                new CompileOptions { StoredOutput = true }),
            outputs,
            checkpoint).AsTask();

    // Two Delta outputs of the query's view, streaming or wrapped so they do not.
    private List<IOutputConnector> Deltas(string arm, bool whole)
    {
        var outputs = Enumerable.Range(0, 2).Select(i =>
        {
            var delta = new DeltaOutputConnector("v", Dir(arm, i), OutputMode.Truncate);
            return whole ? (IOutputConnector)new WholeView(delta) : delta;
        }).ToList();
        _outputs.AddRange(outputs);
        return outputs;
    }

    private static ValueTask<long> Drain(PipelineRunner runner, bool pipelined) =>
        pipelined ? runner.DrainPipelinedAsync() : runner.DrainAsync();

    private async Task AssertSameTables(string a, string b)
    {
        for (var i = 0; i < 2; i++)
        {
            var x = await ReadSink(Dir(a, i));
            var y = await ReadSink(Dir(b, i));
            Assert.True(Same(x, y), $"output {i}:\n{a} {Show(x)}\n{b} {Show(y)}");
            Assert.NotEmpty(x);
            Assert.Empty(await UncommittedFiles(Dir(a, i)));
        }
    }

    /// <summary>
    /// Every truncate write streams, from the view's blocks when it is held as blocks, else by rows, and leaves the table
    /// the whole-view call leaves, both drains, a bag view and an aggregate, with batch limits that cut a row's copies
    /// across batches. Each output streams on its own; the batch buffers go when the output write ends.
    /// </summary>
    [Theory]
    [InlineData(Bag, false, true, 3)]
    [InlineData(Bag, true, true, 3)]
    [InlineData(Bag, false, false, 2)]
    [InlineData(Bag, true, false, 7)]
    [InlineData(Agg, false, true, 1)]
    [InlineData(Agg, true, false, 4)]
    public async Task TruncateWrites_Stream_AndLeaveTheTableAWholeWriteLeaves(string sql, bool pipelined, bool viewAsBlocks, int batchRows)
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: viewAsBlocks);
        using var limits = ViewArrow.UseBatchLimits(batchRows, 64L << 20);
        var versions = Versions(sql.Length + batchRows);
        var streamed = await Create(sql, versions, Deltas("streamed", whole: false));
        var whole = await Create(sql, versions, Deltas("whole", whole: true));
        var batches = 0;
        streamed.FullWriter.BeforeViewBatch = (_, _) => batches++;

        Assert.Equal(versions.Count, await Drain(streamed, pipelined));
        Assert.Equal(versions.Count, await Drain(whole, pipelined));
        await AssertSameTables("streamed", "whole");

        // One streamed write per output per tick, from blocks or rows as the view is held; none falls back or declines.
        var writes = 2 * versions.Count;
        var w = streamed.FullWriter;
        Assert.Equal(viewAsBlocks ? writes : 0, w.ViewBlockWrites);
        Assert.Equal(viewAsBlocks ? 0 : writes, w.ViewRowWrites);
        Assert.Equal(0, w.ViewBlockFallbacks + w.ViewBlockDeclines + w.ViewRowFallbacks + w.ViewRowDeclines);
        Assert.True((viewAsBlocks ? w.LastViewBlockBatches : w.LastViewRowBatches) > 1, "the last write was one batch");
        Assert.True(batches > writes, $"{batches} batches for {writes} writes");
        Assert.False(w.HoldsBuffers);

        // The whole arm made one whole-view call per output per tick and built no batch.
        Assert.All(_outputs.OfType<WholeView>(), o => Assert.Equal(versions.Count, o.Calls));
        Assert.Equal(0, whole.FullWriter.ViewBlockWrites + whole.FullWriter.ViewRowWrites);
    }

    /// <summary>
    /// The pipelined drain writes each tick's outputs on the engine thread before the next step (no write-behind): every
    /// batch of a write goes to the sink while the engine is still at the write's tick, so the stream reads one view. A
    /// sink that yields between batches would see later ticks if the write ran behind the next step.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ThePipelinedDrain_WritesEachTickBeforeTheNextStep(bool viewAsBlocks)
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: viewAsBlocks);
        using var limits = ViewArrow.UseBatchLimits(2, 64L << 20);
        var versions = Versions(17, count: 6);
        var sink = new TickSink();
        var runner = await Create(Bag, versions, [sink]);
        sink.Runner = runner;

        Assert.Equal(versions.Count, await runner.DrainPipelinedAsync());
        Assert.Equal(Enumerable.Range(1, versions.Count).Select(t => (long)t), sink.Begun);
        Assert.True(sink.Batches > versions.Count, $"{sink.Batches} batches");
        Assert.Empty(sink.Mismatches);
        Assert.Equal(versions.Count, sink.Completed);
    }

    /// <summary>
    /// An out-of-memory part way through a streamed write is the output write's budget error (§6.3): it names the view
    /// and the batch, says how to retry, and poisons nothing. The session is abandoned (no file left, the table as it
    /// was). The next drain with no new input, or a checkpoint, writes the view first, as the whole write does.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task AnOutOfMemoryPartWay_IsTheBudgetError_AndTheRetryCatchesUp(bool pipelined, bool viaCheckpoint)
    {
        using var traces = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var limits = ViewArrow.UseBatchLimits(3, 64L << 20);
        var all = Versions(29);
        var versions = all.Take(1).ToList(); // the source reads this list as it grows
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var oom = await Create(Bag, versions, Deltas("oom", whole: false), store);
        var whole = await Create(Bag, versions, Deltas("whole", whole: true));

        DbspNet.Core.Circuit.DbspMemoryBudgetException e;
        using (ViewArrow.UseOutOfMemoryAtBatch(3))
        {
            e = await Assert.ThrowsAsync<DbspNet.Core.Circuit.DbspMemoryBudgetException>(async () => await Drain(oom, pipelined));
        }

        Assert.Equal(DbspNet.Core.Circuit.MemoryBudgetPhase.OutputWrite, e.Phase);
        Assert.Equal("v", e.View);
        Assert.True(e.ViewBytes > 0);
        Assert.Contains("In flight: batch 3 of its full write", e.Message, StringComparison.Ordinal);
        Assert.Contains("PipelineRunner's next drain or checkpoint", e.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("recover", e.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Null(oom.Fault);
        Assert.False(oom.FullWriter.HoldsBuffers);
        Assert.Equal(1, oom.Query.Circuit.TickCount);
        Assert.Empty(await UncommittedFiles(Dir("oom", 0)));
        Assert.Empty(await ReadSink(Dir("oom", 0)));

        // No new input: the retry only writes the view.
        if (viaCheckpoint)
        {
            await oom.CheckpointAsync();
        }
        else
        {
            Assert.Equal(0, await oom.DrainAsync());
        }

        await whole.DrainAsync();
        await AssertSameTables("oom", "whole");

        // The rest of the input then streams to the same tables as the whole write.
        versions.AddRange(all.Skip(1));
        await Drain(oom, pipelined);
        await Drain(whole, pipelined);
        await AssertSameTables("oom", "whole");
    }

    /// <summary>A Delta sink as a connector outside the engine sees it: forwards every call but BeginViewWriteAsync, so
    /// the runner makes the whole-view call.</summary>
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

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }

    /// <summary>A streaming sink that yields before each batch and records the engine's tick at every call of a write.</summary>
    private sealed class TickSink : IOutputConnector
    {
        public PipelineRunner? Runner { get; set; }

        public List<long> Begun { get; } = [];

        public List<string> Mismatches { get; } = [];

        public int Batches { get; private set; }

        public int Completed { get; private set; }

        public string ViewName => "v";

        public OutputMode Mode => OutputMode.Truncate;

        public ValueTask BindSchemaAsync(SqlSchema viewSchema, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask WriteViewAsync(RecordBatch view, long[] weights, long tick, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("a streaming sink gets no whole-view call");

        public ValueTask WriteDeltaAsync(RecordBatch delta, long[] weights, long tick, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask<IViewWriteSession?> BeginViewWriteAsync(long tick, CancellationToken cancellationToken)
        {
            Begun.Add(tick);
            return ValueTask.FromResult<IViewWriteSession?>(new Session(this, tick));
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private void Check(long tick, string call)
        {
            var now = Runner!.Query.Circuit.TickCount;
            if (now != tick)
            {
                Mismatches.Add($"{call} of tick {tick}'s write at tick {now}");
            }
        }

        private sealed class Session(TickSink sink, long tick) : IViewWriteSession
        {
            public async ValueTask AddAsync(RecordBatch batch, IReadOnlyList<object>? keys, CancellationToken cancellationToken)
            {
                // Long enough for a step that ran behind this write to finish.
                await Task.Delay(5, cancellationToken);
                sink.Batches++;
                sink.Check(tick, "batch " + sink.Batches);
            }

            public async ValueTask CompleteAsync(CancellationToken cancellationToken)
            {
                await Task.Delay(5, cancellationToken);
                sink.Completed++;
                sink.Check(tick, "the commit");
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
