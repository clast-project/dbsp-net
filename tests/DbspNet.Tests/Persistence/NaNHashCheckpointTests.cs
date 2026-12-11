// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Persistence;

/// <summary>
/// Every NaN now hashes alike (docs/input-contract.md row K). A checkpoint written before that
/// holds NaN rows under their old hashes: a run file's index and Bloom filter, and a parallel
/// snapshot's placement of keys on workers. Neither can be told apart from a NaN-free checkpoint
/// without reading all of it, so both kinds written before the change are refused.
/// </summary>
public class NaNHashCheckpointTests
{
    private static readonly Schema RowSchema = new([new SchemaColumn("k", new SqlIntegerType(false))]);

    /// <summary>The fingerprint row before the change: no NaN cell.</summary>
    private static readonly StructuralRow OldFingerprintRow = new(
        7, 1L, true, 1.5, Utf8String.Of("a"), new Date32(1), new Timestamp(1), new Time64(1),
        new Decimal128((Int128)1), null);

    [Fact]
    public void FingerprintRow_HoldsANaN_WhosePayloadIsNotDotNetsNaN()
    {
        var nan = Assert.Single(Enumerable.Range(0, RunFile.FingerprintRow.Count).Select(i => RunFile.FingerprintRow[i]).OfType<double>(), double.IsNaN);
        Assert.NotEqual(BitConverter.DoubleToInt64Bits(double.NaN), BitConverter.DoubleToInt64Bits(nan));
    }

    [Fact]
    public async Task RunWrittenBeforeTheChange_IsRefused()
    {
        var fs = new InMemoryTableFileSystem();
        var format = (BlockSchema)TraceBlockFormats.Create(RowSchema, Schema.Empty)!;
        StructuralRow[] keys = [new(1)];
        var block = format.Encode(keys, [BlockedIndexedTrace.NoValue], [1L], [keys[0].GetHashCode()], 1);
        await using (var w = await RunStreamWriter.CreateAsync(
            fs, "old.run", format.Codec.RunSchema, RunFile.Kind.Indexed, OldFingerprintRow.GetHashCode(), CancellationToken.None))
        {
            await w.AppendRawAsync(block.Message, [(uint)keys[0].GetHashCode()], 1, 1, CancellationToken.None);
            await w.FinishAsync(CancellationToken.None);
        }

        var e = await Assert.ThrowsAsync<InvalidDataException>(
            async () => await RunReader.OpenDetachedAsync(fs, "old.run", r => r.GetHashCode()));
        Assert.Contains("different hash function", e.Message);
    }

    [Fact]
    public async Task ParallelSnapshotWrittenBeforeTheChange_IsRefused()
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE t (k INT NOT NULL, x DOUBLE NOT NULL)"));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT x, COUNT(*) FROM t GROUP BY x"))).Query;
        var fs = new InMemoryTableFileSystem();

        using (var producer = Compile(plan))
        {
            producer.Table("t").Insert(1, double.NaN);
            producer.Step();
            await ParallelSnapshot.WriteAsync(producer.Circuit, fs);
        }

        // The snapshot restores as written...
        using (var consumer = Compile(plan))
        {
            await ParallelSnapshot.ReadAsync(consumer.Circuit, fs);
        }

        // ...but not once its manifest is the old kind, which has no partition-hash fingerprint.
        var key = await Snapshot.TryReadCurrentPointerAsync(fs, CancellationToken.None) + "/" + ParallelSnapshot.ParallelManifestFile;
        var manifest = await ParallelSnapshotManifest.ReadAsync(fs, key);
        Assert.Equal(StablePartitionHash.Fingerprint, manifest.PartitionHash);

        // A build from before the fingerprint reads only schema version 2, so it refuses this
        // snapshot rather than ignore the field and route NaN keys by its old hash.
        Assert.Equal(ParallelSnapshotManifest.CurrentSchemaVersion, manifest.SchemaVersion);

        using var old = Compile(plan);
        await CheckpointForgery.RepointAsync(fs, await (manifest with { PartitionHash = null }).WriteAsync(fs, key));
        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelSnapshot.ReadAsync(old.Circuit, fs));
        Assert.Contains("partitioned by a different hash", e.Message);

        // What a build from before the fingerprint wrote: version 2, no fingerprint.
        await CheckpointForgery.RepointAsync(fs, await (manifest with { SchemaVersion = 2, PartitionHash = null }).WriteAsync(fs, key));
        e = await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelSnapshot.ReadAsync(old.Circuit, fs));
        Assert.Contains("predates the partition-hash fingerprint", e.Message);
    }

    [Fact]
    public void EverySqlParallelCompile_RecordsTheSqlPartitionHash()
    {
        string[] ddl = ["CREATE TABLE t (k INT NOT NULL, x DOUBLE NOT NULL)", "CREATE VIEW v AS SELECT x, COUNT(*) AS c FROM t GROUP BY x"];
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(ddl[0]));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT x, COUNT(*) FROM t GROUP BY x"))).Query;

        using var typed = Compile(plan);
        Assert.True(PlanToCircuit.TryCompileParallel(plan, 2, out var structural));
        using var s = structural;
        Assert.True(SqlProgram.TryCompileParallel(ddl, new HashSet<string> { "v" }, 2, out var program));
        using var p = program;
        Assert.All(
            [typed.Circuit, structural!.Circuit, program!.Circuit],
            c => Assert.Equal(StablePartitionHash.Fingerprint, c.PartitionFingerprint));
    }

    [Fact]
    public async Task SnapshotOfAnotherPartitionFunction_IsRefused()
    {
        // The check is the circuit's, not SQL's: a hand-set fingerprint is recorded and compared.
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE t (k INT NOT NULL, x DOUBLE NOT NULL)"));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT k, COUNT(*) FROM t GROUP BY k"))).Query;
        var fs = new InMemoryTableFileSystem();
        using (var producer = Compile(plan))
        {
            producer.Circuit.PartitionFingerprint = 42;
            producer.Table("t").Insert(1, 1.0);
            producer.Step();
            await ParallelSnapshot.WriteAsync(producer.Circuit, fs);
        }

        using (var same = Compile(plan))
        {
            same.Circuit.PartitionFingerprint = 42;
            await ParallelSnapshot.ReadAsync(same.Circuit, fs);
        }

        using var other = Compile(plan);
        var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelSnapshot.ReadAsync(other.Circuit, fs));
        Assert.Contains("recorded 42", e.Message);
    }

    [Fact]
    public async Task ReshardOfASnapshotWrittenBeforeTheChange_IsRefused()
    {
        string[] sql = ["CREATE TABLE t (k INT NOT NULL, x DOUBLE NOT NULL)", "CREATE VIEW v AS SELECT x, COUNT(*) AS c FROM t GROUP BY x"];
        var views = new HashSet<string> { "v" };
        var fs = new InMemoryTableFileSystem();
        Assert.True(SqlProgram.TryCompileParallel(sql, views, 2, out var producer, ArrowSqlSnapshotCodecs.Instance));
        using (producer)
        {
            producer!.Table("t").Insert(1, double.NaN);
            producer.Step();
            await ParallelSnapshot.WriteAsync(producer.Circuit, fs);
        }

        var key = await Snapshot.TryReadCurrentPointerAsync(fs, CancellationToken.None) + "/" + ParallelSnapshot.ParallelManifestFile;
        var manifest = await ParallelSnapshotManifest.ReadAsync(fs, key);
        await CheckpointForgery.RepointAsync(fs, await (manifest with { SchemaVersion = 2, PartitionHash = null }).WriteAsync(fs, key));

        // Even a circuit whose fingerprint is unset, which an absent one would otherwise match.
        Assert.True(SqlProgram.TryCompileParallel(sql, views, 3, out var restored, ArrowSqlSnapshotCodecs.Instance));
        using (restored)
        {
            restored!.Circuit.PartitionFingerprint = null;
            var e = await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelReshard.RewriteAsync(fs, restored));
            Assert.Contains("predates the partition-hash fingerprint", e.Message);
        }
    }

    [Fact]
    public async Task StreamLayoutSnapshotWrittenBeforeTheChange_IsRefused()
    {
        // The stream layout writes no run files, so only the manifest's schema version can refuse
        // state from before the change: here a sketch that hashed each NaN payload apart.
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE t (k INT NOT NULL, x DOUBLE NOT NULL)"));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT APPROX_COUNT_DISTINCT(x) FROM t"))).Query;
        var fs = new InMemoryTableFileSystem();
        using var layout = DbspNet.Persistence.Runs.StateLayout.Use(false);

        var producer = PlanToCircuit.Compile(plan, ArrowSqlSnapshotCodecs.Instance);
        producer.Table("t").Insert(1, double.NaN);
        producer.Step();
        await Snapshot.WriteAsync(producer.Circuit, fs);

        // The snapshot restores as written...
        await Snapshot.ReadAsync(PlanToCircuit.Compile(plan, ArrowSqlSnapshotCodecs.Instance).Circuit, fs);

        // ...but not as the version a build from before the change wrote.
        var key = await Snapshot.TryReadCurrentPointerAsync(fs, CancellationToken.None) + "/" + Snapshot.ManifestFile;
        var manifest = await SnapshotManifest.ReadAsync(fs, key);
        Assert.Equal(SnapshotManifest.CurrentSchemaVersion, manifest.SchemaVersion);
        await CheckpointForgery.RepointAsync(fs, await (manifest with { SchemaVersion = 4 }).WriteAsync(fs, key));
        var e = await Assert.ThrowsAsync<InvalidDataException>(
            async () => await Snapshot.ReadAsync(PlanToCircuit.Compile(plan, ArrowSqlSnapshotCodecs.Instance).Circuit, fs));
        Assert.Contains("predates NaN-equal hashing", e.Message);
    }

    /// <summary>
    /// Version 6 refuses a version-5 snapshot: the DuckDB reference oracle's fixes changed results
    /// held in operator state (BOOLEAN text here: a restored 'True' row would never be retracted by
    /// a delete that now emits 'TRUE'). Found by Copilot's review of #28.
    /// </summary>
    [Fact]
    public async Task SchemaVersion5_IsRefused_WithItsReason()
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE t (k INT, b BOOLEAN)"));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT k, CAST(b AS VARCHAR) AS s FROM t"))).Query;
        var fs = new InMemoryTableFileSystem();
        using var layout = DbspNet.Persistence.Runs.StateLayout.Use(false);

        var producer = PlanToCircuit.Compile(plan, ArrowSqlSnapshotCodecs.Instance);
        producer.Table("t").Insert(1, true);
        producer.Step();
        await Snapshot.WriteAsync(producer.Circuit, fs);

        var key = await Snapshot.TryReadCurrentPointerAsync(fs, CancellationToken.None) + "/" + Snapshot.ManifestFile;
        var manifest = await SnapshotManifest.ReadAsync(fs, key);
        Assert.Equal(SnapshotManifest.CurrentSchemaVersion, manifest.SchemaVersion);
        await CheckpointForgery.RepointAsync(fs, await (manifest with { SchemaVersion = 5 }).WriteAsync(fs, key));
        var e = await Assert.ThrowsAsync<InvalidDataException>(
            async () => await Snapshot.ReadAsync(PlanToCircuit.Compile(plan, ArrowSqlSnapshotCodecs.Instance).Circuit, fs));
        Assert.Contains("predates the SQL result changes", e.Message);

        // A parallel snapshot is refused through its workers' manifests, which are serial ones.
        var nanPlan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT k, COUNT(*) FROM t GROUP BY k"))).Query;
        var pfs = new InMemoryTableFileSystem();
        using (var producerW = Compile(nanPlan))
        {
            producerW.Table("t").Insert(1, true);
            producerW.Step();
            await ParallelSnapshot.WriteAsync(producerW.Circuit, pfs);
        }

        var workerKey = await Snapshot.TryReadCurrentPointerAsync(pfs, CancellationToken.None) + "/worker-1/" + Snapshot.ManifestFile;
        var workerManifest = await SnapshotManifest.ReadAsync(pfs, workerKey);
        Assert.Equal(SnapshotManifest.CurrentSchemaVersion, workerManifest.SchemaVersion);
        await (workerManifest with { SchemaVersion = 5 }).WriteAsync(pfs, workerKey);
        using var consumerW = Compile(nanPlan);
        e = await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelSnapshot.ReadAsync(consumerW.Circuit, pfs));
        Assert.Contains("predates the SQL result changes", e.Message);
    }

    private static ParallelTypedCompiledQuery Compile(LogicalPlan plan)
    {
        Assert.True(TypedPlanCompiler.TryCompileParallel(plan, 3, out var q, ArrowSqlSnapshotCodecs.Instance));
        return q!;
    }
}
