// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Reflection;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Persistence;
using DbspNet.Persistence.IO.Local;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Circuit;

/// <summary>
/// The global and the local worker count (docs/design-distributed.md §6.5, seam 1). In one process they are equal, so a
/// site that reads the wrong one shows only when a process hosts some of the workers. Such a circuit has no transport
/// yet, but it can be built: its replicas must be the ones the whole circuit has at the same global ids, and everything
/// that would need the other workers must refuse, not answer from its own share.
/// </summary>
public class ExecutionShapeTests
{
    private static readonly string[] Tables =
    [
        "CREATE TABLE a (k INT NOT NULL, v INT, s VARCHAR)",
        "CREATE TABLE b (k INT NOT NULL, w INT)",
        "CREATE TABLE e (k INT, t BIGINT NOT NULL LATENESS 10)",
    ];

    public static TheoryData<string> Queries => new()
    {
        "SELECT k, v + 1 AS v FROM a WHERE v > 0",
        "SELECT k, SUM(v) AS s FROM a GROUP BY k",
        "SELECT COUNT(*) AS n FROM a",
        "SELECT DISTINCT s FROM a",
        "SELECT a.k, a.v, b.w FROM a JOIN b ON a.k = b.k",
        "SELECT a.k, SUM(b.w) AS w FROM a LEFT JOIN b ON a.k = b.k GROUP BY a.k",
        "SELECT a.v, b.w FROM a FULL JOIN b ON a.k = b.k",
        "SELECT v FROM a WHERE v NOT IN (SELECT w FROM b)",
        "SELECT k, v, RANK() OVER (PARTITION BY k ORDER BY v) AS r FROM a",
        "SELECT k, v, RANK() OVER (ORDER BY v) AS r FROM a",
        "SELECT k, v FROM a WHERE v > (SELECT AVG(w) FROM b)",
        "SELECT t, COUNT(*) AS n FROM e GROUP BY t",
    };

    private static readonly int[][] Processes = [[0], [1], [0, 1], [2, 3], [1, 3]];

    private static ParallelCompiledProgram Compile(string query, ExecutionShape shape)
    {
        Assert.True(SqlProgram.TryCompileParallel(
            [.. Tables, "CREATE VIEW q AS " + query], new HashSet<string> { "q" }, shape, out var program,
            ArrowSqlSnapshotCodecs.Instance));
        return program!;
    }

    private static LogicalPlan Plan(string query)
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        foreach (var ddl in Tables)
        {
            resolver.Resolve(Parser.ParseStatement(ddl));
        }

        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
    }

    // The exchange ports an operator holds (a range rank holds three).
    private static IExchangePort[] Ports(IOperator op) =>
        [.. op.GetType().GetFields(BindingFlags.Instance | BindingFlags.NonPublic).Select(f => f.GetValue(op)).OfType<IExchangePort>()];

    // The worker id and count an operator keeps for itself, besides its ports' (a range rank's range is its worker's).
    private static string Own(IOperator op) => string.Join(",", new[] { "_worker", "_workers" }.Select(name =>
        op.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)?.GetValue(op)));

    // An operator, with the exchanges it takes part in, and the global worker id and count it does so as.
    private static string[] Describe(RootCircuit replica) =>
        [.. replica.Operators.Select(o =>
            $"{o.GetType()} {Own(o)} {string.Join(",", Ports(o).Select(p => $"{p.Exchange.Id}:{p.Exchange.Label} worker={p.Worker.GlobalId} of {p.Workers}"))}")];

    // Every exchange of the circuit is reached through a port, as the local worker it was built for.
    private static void AssertPorts(ParallelCircuit circuit, int localIndex)
    {
        var ports = circuit.Replicas[localIndex].Operators.SelectMany(Ports).ToArray();
        Assert.Equal(circuit.Exchanges.Select(e => e.Id), ports.Select(p => p.Exchange.Id).Order());
        Assert.All(ports, p => Assert.Equal(localIndex, p.Worker.LocalIndex));

        // An exchange operator records in the profiler's slot of its local index.
        foreach (var op in circuit.Replicas[localIndex].Operators)
        {
            if (op.GetType().GetField("_slot", BindingFlags.Instance | BindingFlags.NonPublic) is { } slot)
            {
                Assert.Equal(localIndex, slot.GetValue(op));
            }
        }
    }

    [Theory]
    [MemberData(nameof(Queries))]
    public void AProcessBuildsTheReplicasOfItsWorkers(string query)
    {
        using var whole = Compile(query, ExecutionShape.SingleProcess(4));
        foreach (var ids in Processes)
        {
            using var part = Compile(query, ExecutionShape.Partial(4, ids));
            Assert.Equal(4, part.Workers);
            Assert.Equal(ids.Length, part.Circuit.Replicas.Count);
            for (var i = 0; i < ids.Length; i++)
            {
                Assert.Equal(Describe(whole.Circuit.Replicas[ids[i]]), Describe(part.Circuit.Replicas[i]));
                Assert.Equal(ids[i], part.Circuit.Progress[i].Worker);
                AssertPorts(part.Circuit, i);
            }

            // Recorded once, while building the first local replica, whichever worker that is.
            Assert.Equal(whole.ReshardSpecs.Keys.Order(), part.ReshardSpecs.Keys.Order());
            Assert.Equal(whole.Circuit.Exchanges.Select(c => c.Label), part.Circuit.Exchanges.Select(c => c.Label));
        }
    }

    [Theory]
    [InlineData("SELECT a.k, a.v, b.w FROM a JOIN b ON a.k = b.k")]
    [InlineData("SELECT k, COUNT(*) AS n FROM a GROUP BY k")]
    [InlineData("SELECT DISTINCT s FROM a")]
    public void TypedCompile_AProcessBuildsTheReplicasOfItsWorkers(string query)
    {
        var plan = Plan(query);
        Assert.True(TypedPlanCompiler.TryCompileParallel(plan, ExecutionShape.SingleProcess(4), out var whole));
        using var _ = whole;
        foreach (var ids in Processes)
        {
            Assert.True(TypedPlanCompiler.TryCompileParallel(plan, ExecutionShape.Partial(4, ids), out var part));
            using var __ = part;
            Assert.Equal(4, part!.Workers);
            for (var i = 0; i < ids.Length; i++)
            {
                Assert.Equal(Describe(whole!.Circuit.Replicas[ids[i]]), Describe(part.Circuit.Replicas[i]));
                AssertPorts(part.Circuit, i);
            }
        }
    }

    [Theory]
    [InlineData(new[] { 0 }, new[] { 7 })]
    [InlineData(new[] { 1 }, new[] { 0 })]
    [InlineData(new[] { 2, 3 }, new[] { 0, 0 })]
    public void OnlyGlobalWorkerZeroEmitsTheFirstTick(int[] ids, int[] expected)
    {
        var outputs = new List<OutputHandle<int>>();
        using var pc = ParallelCircuit.Build(
            ExecutionShape.Partial(4, ids), b => outputs.Add(b.Output(b.FirstTick(7, 0))));
        foreach (var replica in pc.Replicas)
        {
            replica.Step();
        }

        Assert.Equal(expected, outputs.Select(o => o.Current));
    }

    [Fact]
    public void AGlobalMaxFoldsTheLocalWorkers()
    {
        // Slots by global id would be out of range; a slot for every global worker would leave some empty.
        var frontiers = new List<MutableFrontier>();
        using var pc = ParallelCircuit.Build(ExecutionShape.Partial(4, 2, 3), b =>
        {
            var (_, s) = b.ZSetInput<int, Z64>("in");
            var frontier = new MutableFrontier();
            frontiers.Add(frontier);
            b.Output(b.EnforceLateness(s, x => (long)x, 10, frontier), "out");
        });
        pc.WorkerInput<ZSet<int, Z64>>("in", 2).Push(ZSet.FromEntries([(100, Z64.One)]));
        pc.WorkerInput<ZSet<int, Z64>>("in", 3).Push(ZSet.FromEntries([(200, Z64.One)]));
        foreach (var replica in pc.Replicas)
        {
            replica.Step();
        }

        Assert.Equal([90L, 190L], frontiers.Select(f => f.Value));

        // The partial that goes with "done" (StepBoundaryTests combines them over processes).
        Assert.Equal(CollectiveValue.Of(200), Assert.Single(pc.Boundary.Fold(1).Partials));
        Assert.Equal([90L, 190L], frontiers.Select(f => f.Value));
    }

    [Fact]
    public void PortsAreNamedByGlobalId()
    {
        using var pc = ParallelCircuit.Build(ExecutionShape.Partial(4, 1, 2, 3), b =>
            b.Output(b.Input(0, (x, y) => x + y, "in").Stream, "out"));
        for (var w = 1; w < 4; w++)
        {
            pc.WorkerInput<int>("in", w).Push(w);
        }

        foreach (var replica in pc.Replicas)
        {
            replica.Step();
        }

        for (var i = 0; i < 3; i++)
        {
            Assert.Equal(i + 1, ((OutputHandle<int>)pc.Replicas[i].FindNamedPort("out")!).Current);
            Assert.Equal(i + 1, pc.WorkerOutput<int>("out", i + 1).Current);
        }

        Assert.Throws<NotSupportedException>(() => pc.WorkerInput<int>("in", 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => pc.WorkerInput<int>("in", 4));
    }

    [Fact]
    public async Task WhatNeedsEveryWorker_RefusesAPartialCircuit()
    {
        // One local worker is the dangerous case: each of these has a one-worker shortcut.
        using var p = Compile("SELECT k, SUM(v) AS s FROM a GROUP BY k", ExecutionShape.Partial(4, 1));
        var view = p.Outputs["q"];
        Assert.Throws<NotSupportedException>(() => p.Step());
        Assert.Throws<NotSupportedException>(() => p.Table("a").Insert(1, 2, "x"));
        Assert.Throws<NotSupportedException>(() => view.CurrentView);
        Assert.Throws<NotSupportedException>(() => view.CurrentDelta);
        Assert.Throws<NotSupportedException>(() => view.RowCount);
        Assert.Throws<NotSupportedException>(() => view.EnumerateView());

        var dir = Directory.CreateTempSubdirectory("dbspnet-shape");
        try
        {
            await Assert.ThrowsAsync<NotSupportedException>(
                async () => await ParallelSnapshot.WriteAsync(p.Circuit, new LocalTableFileSystem(dir.FullName), null));
            Assert.Empty(dir.EnumerateFileSystemInfos());

            using var whole = Compile("SELECT k, SUM(v) AS s FROM a GROUP BY k", ExecutionShape.SingleProcess(4));
            whole.Step();
            await ParallelSnapshot.WriteAsync(whole.Circuit, new LocalTableFileSystem(dir.FullName), null);
            await Assert.ThrowsAsync<NotSupportedException>(
                async () => await ParallelSnapshot.ReadAsync(p.Circuit, new LocalTableFileSystem(dir.FullName)));
        }
        finally
        {
            dir.Delete(recursive: true);
        }
    }

    /// <summary>A partial circuit is told that it is partial, whatever the store holds: nothing there, a snapshot at another
    /// worker count, or a manifest that cannot be read.</summary>
    [Theory]
    [InlineData("empty")]
    [InlineData("other-w")]
    [InlineData("corrupt")]
    public async Task RestoreAndReshard_RefuseAPartialCircuit_BeforeReadingAManifest(string store)
    {
        const string Query = "SELECT k, SUM(v) AS s FROM a GROUP BY k";
        using var p = Compile(Query, ExecutionShape.Partial(4, 1));
        var dir = Directory.CreateTempSubdirectory("dbspnet-shape");
        try
        {
            var fs = new LocalTableFileSystem(dir.FullName);
            if (store != "empty")
            {
                using var other = Compile(Query, ExecutionShape.SingleProcess(2));
                other.Step();
                await ParallelSnapshot.WriteAsync(other.Circuit, fs, null);
            }

            if (store == "corrupt")
            {
                var manifest = Assert.Single(Directory.GetFiles(dir.FullName, ParallelSnapshot.ParallelManifestFile, SearchOption.AllDirectories));
                await File.WriteAllTextAsync(manifest, "not a manifest");
            }

            var before = Directory.GetFiles(dir.FullName, "*", SearchOption.AllDirectories).Order().ToArray();
            await Assert.ThrowsAsync<NotSupportedException>(async () => await ParallelSnapshot.ReadAsync(p.Circuit, fs));
            await Assert.ThrowsAsync<NotSupportedException>(async () => await ParallelReshard.RewriteAsync(fs, p));
            Assert.Equal(before, Directory.GetFiles(dir.FullName, "*", SearchOption.AllDirectories).Order());
        }
        finally
        {
            dir.Delete(recursive: true);
        }
    }

    [Fact]
    public void ARowThatWouldBeQuarantined_IsRefusedToo()
    {
        // The input contract's check comes before the push, and a bad row stops there.
        var options = new CompileOptions { IngestErrors = IngestErrorPolicy.Quarantine };
        var shape = ExecutionShape.Partial(4, 1);
        const string Query = "SELECT k, COUNT(*) AS n FROM a GROUP BY k";
        Assert.True(SqlProgram.TryCompileParallel(
            [.. Tables, "CREATE VIEW q AS " + Query], new HashSet<string> { "q" }, shape, out var program, options: options));
        using var p = program!;
        var a = p.Table("a");
        Assert.Throws<NotSupportedException>(() => a.Insert(null, 1, "x"));
        Assert.Throws<NotSupportedException>(() => a.Delete(null, 1, "x"));
        Assert.Throws<NotSupportedException>(() => a.Push([([null, 1, "x"], 1L)]));
        Assert.Throws<NotSupportedException>(() => a.PushColumns([[null], [1], ["x"]], null, 1));
        Assert.Throws<NotSupportedException>(() => a.PushColumnBlocks(1, null, (_, _) => [[null], [1], ["x"]]));
        Assert.All(p.IngestErrorStats(), s => Assert.Equal(0, s.IngestErrors));

        Assert.True(TypedPlanCompiler.TryCompileParallel(Plan(Query), shape, out var typed, options: options));
        using var t = typed!;
        Assert.Throws<NotSupportedException>(() => t.Table("a").Insert(null, 1, "x"));
        Assert.Throws<NotSupportedException>(() => t.Table("a").Push([([null, 1, "x"], 1L)]));
    }

    [Fact]
    public void Partial_RejectsBadIds()
    {
        Assert.Throws<ArgumentException>(() => ExecutionShape.Partial(4));
        Assert.Throws<ArgumentException>(() => ExecutionShape.Partial(4, 4));
        Assert.Throws<ArgumentException>(() => ExecutionShape.Partial(4, 2, 1));
        Assert.Throws<ArgumentException>(() => ExecutionShape.Partial(4, 1, 1));
        Assert.Throws<ArgumentException>(() => ExecutionShape.Partial(4, -1));
        Assert.True(ExecutionShape.Partial(2, 0, 1).IsWhole);
    }
}
