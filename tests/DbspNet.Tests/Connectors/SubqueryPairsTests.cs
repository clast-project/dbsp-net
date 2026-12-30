// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using DbspNet.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Circuit;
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
/// <c>DBSPNET_SUBQUERY_PAIRS</c> in a parallel deploy (<see cref="SubqueryPairs"/>): a checkpoint records that the pairs
/// were gathered, and a restore compiles as the checkpoint was written, whatever the setting is by then.
/// </summary>
public sealed class SubqueryPairsTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-pairs-" + Guid.NewGuid().ToString("N"));
    private readonly List<int> _asks = [];
    private readonly List<int> _items = [];

    public void Dispose()
    {
        if (Directory.Exists(_root))
        {
            TestDirectory.Delete(_root);
        }
    }

    private static readonly SqlSchema Schema = new([new SchemaColumn("v", new SqlIntegerType(false))]);

    private ProgramSpec Spec(string snapshotDir) => new(
        [
            "CREATE TABLE asks (v INT NOT NULL)",
            "CREATE TABLE items (v INT NOT NULL)",
            "CREATE VIEW less AS SELECT asks.v, (SELECT COUNT(*) FROM items WHERE items.v < asks.v) AS n FROM asks",
        ],
        [new InputSpec("asks", Path.Combine(_root, "asks")), new InputSpec("items", Path.Combine(_root, "items"))],
        [new OutputSpec("less", Path.Combine(_root, "out"))],
        SnapshotDir: snapshotDir);

    /// <summary>Spread, a table as small as these two is on every worker.</summary>
    [Theory]
    [InlineData(false, 0, 2, 2)]
    [InlineData(false, 1000, 4, 1)]
    [InlineData(true, 1000, 1, 1)]
    public async Task AFreshDeploy_DoesAsTheSettingSays(bool gather, long broadcastMaxRows, int rows, int columns)
    {
        await Seed();
        var engine = new DbspNetEngine(workers: 4, broadcastMaxRows: broadcastMaxRows, gatherSubqueryPairs: gather);
        await engine.DeployAsync(Spec(Path.Combine(_root, "snap")));
        Assert.Equal(new WorkerGrid(rows, columns), Grid(engine, 4));
        await RunBatch(engine);
        await AssertCounts();
    }

    /// <summary>At the same number of workers and at another one; the checkpoint after that says the same. The second
    /// engine would broadcast the tables too.</summary>
    [Theory]
    [InlineData(true, 4)]
    [InlineData(true, 6)]
    [InlineData(false, 4)]
    [InlineData(false, 6)]
    public async Task ARestore_CompilesAsTheCheckpointWasWritten(bool gathered, int workers)
    {
        var snapshots = Path.Combine(_root, "snap");
        await Seed();
        var first = new DbspNetEngine(workers: 4, CheckpointPolicy.EveryBatch, broadcastMaxRows: 0, gatherSubqueryPairs: gathered);
        await first.DeployAsync(Spec(snapshots));
        await RunBatch(first);
        Assert.Equal(gathered ? "gather" : null, await Recorded(snapshots));

        await Append("items", _items, 3, 40);
        await Append("asks", _asks, 6);
        var second = new DbspNetEngine(workers, CheckpointPolicy.EveryBatch, gatherSubqueryPairs: !gathered);
        Assert.True((await second.DeployAsync(Spec(snapshots))).RestoredTick > 0);
        Assert.Equal(gathered ? WorkerGrid.OneWorker : WorkerGrid.Of(workers), Grid(second, workers));
        await RunBatch(second);
        await AssertCounts();
        Assert.Equal(gathered ? "gather" : null, await Recorded(snapshots));
    }

    /// <summary>A migration compiles the program as its checkpoint was written too.</summary>
    [Fact]
    public void AMigration_ReadsTheChoiceInTheCheckpoint()
    {
        Assert.False(MigrateCommand.OptionsFor(new Dictionary<string, string>()).GatherSubqueryPairs);
        Assert.True(MigrateCommand.OptionsFor(new Dictionary<string, string> { [SubqueryPairs.MetadataKey] = "gather" }).GatherSubqueryPairs);
    }

    // Where the parallel program keeps the pairs of its one subquery.
    private static WorkerGrid Grid(DbspNetEngine engine, int workers) =>
        Assert.Single(engine.DeployedParallel!.ReshardSpecs.Values.SelectMany(s => s.Files)
            .Select(f => f.Placement).OfType<ReshardPlacement.OnLine>().Select(l => l.Lines(workers).Grid).Distinct());

    private async Task Seed()
    {
        Directory.CreateDirectory(Path.Combine(_root, "out"));
        foreach (var name in new[] { "asks", "items" })
        {
            var dir = Path.Combine(_root, name);
            Directory.CreateDirectory(dir);
            using var table = await DeltaTable.CreateAsync(
                new LocalTableFileSystem(dir), ArrowSchemaBridge.ToArrow(Schema), cancellationToken: CancellationToken.None);
        }

        await Append("asks", _asks, [.. Enumerable.Range(0, 12)]);
        await Append("items", _items, 1, 4, 4, 9, 30);
    }

    private async Task Append(string name, List<int> net, params int[] rows)
    {
        using var table = await DeltaTable.OpenAsync(
            new LocalTableFileSystem(Path.Combine(_root, name)), cancellationToken: CancellationToken.None);
        await table.WriteAsync(
            [ArrowTestData.Batch(Schema, [.. rows.Select(v => new object?[] { v })])], DeltaWriteMode.Append, CancellationToken.None);
        net.AddRange(rows);
    }

    private static async Task RunBatch(DbspNetEngine engine)
    {
        engine.Resume();
        var wait = await engine.WaitAsync();
        Assert.All(wait.Outputs, o => Assert.Equal("success", o.Status));
    }

    private async Task AssertCounts()
    {
        var actual = new List<(int, long)>();
        using var table = await DeltaTable.OpenAsync(
            new LocalTableFileSystem(Path.Combine(_root, "out")), cancellationToken: CancellationToken.None);
        await foreach (var batch in table.ReadAllAsync(null, CancellationToken.None))
        {
            for (var i = 0; i < batch.Length; i++)
            {
                actual.Add((((Int32Array)batch.Column(0)).GetValue(i)!.Value, ((Int64Array)batch.Column(1)).GetValue(i)!.Value));
            }
        }

        Assert.Equal(_asks.Select(a => (a, (long)_items.Count(i => i < a))).Order(), actual.Order());
    }

    private static async Task<string?> Recorded(string snapshotDir)
    {
        var metadata = await new SnapshotCheckpointStore(new DbspNet.Persistence.IO.Local.LocalTableFileSystem(snapshotDir)).RecordedParallelMetadataAsync();
        Assert.NotNull(metadata);
        return metadata!.GetValueOrDefault(SubqueryPairs.MetadataKey);
    }
}
