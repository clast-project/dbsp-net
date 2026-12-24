// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Connectors;

[CollectionDefinition(nameof(FailStopTests), DisableParallelization = true)]
public sealed class FailStopCollection
{
}

/// <summary>
/// Fail-stop plus restore (docs/design-robustness.md, Phase 3). A step that throws poisons the circuit
/// and the runner: every later step, write, commit, checkpoint and restore is refused with
/// <see cref="DbspPoisonedException"/>, and nothing partly stepped is ever persisted. The runner
/// recovers with <see cref="ProgramRunner.RecoverAsync"/> (compile again, restore, replay) and ends
/// equal to an uninterrupted run. Faults come from <see cref="StepFaults"/>, the step's test hook,
/// which is process-wide: hence the non-parallel collection.
/// </summary>
[Collection(nameof(FailStopTests))]
public sealed class FailStopTests : IDisposable
{
    internal static readonly string[] ProgramSql =
    [
        "CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)",
        "CREATE VIEW totals AS SELECT a, SUM(b) AS s, COUNT(*) AS c FROM t GROUP BY a",
        "CREATE VIEW distinct_a AS SELECT DISTINCT a FROM t",
    ];

    internal static readonly HashSet<string> Views = new(["totals", "distinct_a"], StringComparer.Ordinal);

    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-failstop-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        StepFaults.Hook = null;
        if (Directory.Exists(_root))
        {
            if (!OperatingSystem.IsWindows())
            {
                foreach (var dir in Directory.GetDirectories(_root, "*", SearchOption.AllDirectories))
                {
                    File.SetUnixFileMode(dir, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
                }
            }

            Directory.Delete(_root, recursive: true);
        }
    }

    internal static SqlSchema TwoInts() =>
        new([new SchemaColumn("a", new SqlIntegerType(false)), new SchemaColumn("b", new SqlIntegerType(false))]);

    internal static List<IReadOnlyList<(object?[] Row, long Weight)>> Versions() =>
    [
        [(new object?[] { 1, 10 }, 1L), (new object?[] { 2, 5 }, 1L)],
        [(new object?[] { 1, 20 }, 1L), (new object?[] { 3, 7 }, 1L)],
        [(new object?[] { 2, 5 }, -1L), (new object?[] { 1, 1 }, 1L)],
        [(new object?[] { 3, 100 }, 1L)],
    ];

    internal sealed class InjectedFault(string message) : Exception(message);

    /// <summary>Throw once, at <paramref name="point"/> of operator <paramref name="op"/> (from the end
    /// when negative), in the step that starts at tick <paramref name="tick"/>, on a circuit
    /// <paramref name="only"/> accepts. Returns a probe: whether it fired.</summary>
    internal static Func<bool> FaultOnce(
        long tick, int op, Func<RootCircuit, bool> only, StepFaultPoint point = StepFaultPoint.BeforeOperator)
    {
        var fired = 0;
        StepFaults.Hook = (c, i, at) =>
        {
            var target = op >= 0 ? op : c.Operators.Count + op;
            if (at == point && c.TickCount == tick && i == target && only(c)
                && Interlocked.Exchange(ref fired, 1) == 0)
            {
                throw new InjectedFault($"injected at tick {tick}, operator {i} ({c.Operators[i].GetType().Name}), {point}");
            }
        };
        return () => Volatile.Read(ref fired) == 1;
    }

    internal static string Show(ZSet<StructuralRow, Z64> z) =>
        string.Join(", ", z.Select(kv => $"{kv.Key}×{kv.Value.Value}").OrderBy(x => x, StringComparer.Ordinal));

    /// <summary>The views after every version, uninterrupted.</summary>
    private static Dictionary<string, ZSet<StructuralRow, Z64>> Oracle(int versions = 4)
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        foreach (var v in Versions().Take(versions))
        {
            p.Inputs["t"].Push(v);
            p.Step();
        }

        return Views.ToDictionary(v => v, v => p.Outputs[v].CurrentView, StringComparer.Ordinal);
    }

    private static void AssertOracle(Func<string, ZSet<StructuralRow, Z64>> view, int versions = 4)
    {
        foreach (var (name, expected) in Oracle(versions))
        {
            Assert.True(expected.Equals(view(name)), $"{name}:\n  got    {Show(view(name))}\n  oracle {Show(expected)}");
        }
    }

    private static Exception Root(Exception e) => e is AggregateException a ? Root(a.InnerExceptions[0]) : e;

    public static TheoryData<string> Policies() => new(["none", "batch", "journal"]);

    private static (SnapshotCheckpointStore? Store, CheckpointPolicy? Policy) Store(string policy) => policy switch
    {
        "none" => (null, null),
        "batch" => (new SnapshotCheckpointStore(new InMemoryTableFileSystem()), CheckpointPolicy.EveryBatch),
        _ => (new SnapshotCheckpointStore(new InMemoryTableFileSystem()), new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 3 }),
    };

    /// <summary>
    /// Serial: a step that throws mid-batch poisons the runner. Every call that would step, write,
    /// commit, checkpoint or restore is refused with the fault inside, and the circuit refuses to step
    /// or be snapshotted. <see cref="ProgramRunner.RecoverAsync"/> compiles a new program, restores the
    /// last commit (or starts over without a store) and the next batch ends equal to the oracle.
    /// </summary>
    [Theory]
    [MemberData(nameof(Policies))]
    public async Task Serial_FailedStep_RefusesEverything_ThenRecovers(string policy)
    {
        var (store, checkpointPolicy) = Store(policy);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var all = Versions();
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [], store, checkpointPolicy);
        await r.RestoreAsync();
        versions.AddRange(all.Take(2));
        await r.RunBatchAsync();
        versions.AddRange(all.Skip(2));

        var fired = FaultOnce(tick: 3, op: -2, only: c => ReferenceEquals(c, p.Circuit));
        await Assert.ThrowsAsync<InjectedFault>(async () => await r.RunBatchAsync());
        Assert.True(fired());
        Assert.True(r.Poisoned);
        Assert.IsType<InjectedFault>(r.Fault);
        Assert.IsType<InjectedFault>(p.Circuit.Fault);

        foreach (var call in new Func<Task>[]
        {
            async () => await r.RunBatchAsync(),
            async () => await r.DrainAsync(),
            async () => await r.WriteOutputsAsync(),
            async () => await r.CommitBatchAsync(),
            async () => await r.CheckpointAsync(),
            async () => await r.RestoreAsync(),
            () => { p.Step(); return Task.CompletedTask; },
            async () => await Snapshot.WriteAsync(p.Circuit, new InMemoryTableFileSystem()),
        })
        {
            var refused = await Assert.ThrowsAsync<DbspPoisonedException>(call);
            Assert.IsType<InjectedFault>(refused.InnerException);
        }

        var restored = await r.RecoverAsync();
        Assert.False(r.Poisoned);
        Assert.Equal(policy == "none" ? 0 : 2, restored);
        Assert.NotSame(p, r.Program);
        await r.RunBatchAsync();
        AssertOracle(v => r.Program!.Outputs[v].CurrentView);

        // And it goes on, durable again: a restart from the store lands on the oracle too.
        if (store is not null)
        {
            var p2 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
            var r2 = await ProgramRunner.CreateAsync(p2, [new FakeInputConnector("t", TwoInts(), versions)], [], store, checkpointPolicy);
            await r2.RestoreAsync();
            AssertOracle(v => p2.Outputs[v].CurrentView);
        }
    }

    /// <summary>Parallel, worker k throws at tick t, before an operator or inside an exchange (after
    /// publishing, while its peers wait). W=1 poisons too (it used not to). Recovery stops the old
    /// workers and ends equal to the serial oracle.</summary>
    [Theory]
    [InlineData(1, "batch", false)]
    [InlineData(2, "none", false)]
    [InlineData(2, "batch", false)]
    [InlineData(2, "journal", false)]
    [InlineData(3, "journal", true)]
    public async Task Parallel_WorkerFault_RefusesEverything_ThenRecovers(int workers, string policy, bool inExchange)
    {
        var point = inExchange ? StepFaultPoint.InExchange : StepFaultPoint.BeforeOperator;
        var (store, checkpointPolicy) = Store(policy);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var all = Versions();
        Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out var p, ArrowSqlSnapshotCodecs.Instance));
        var r = await ProgramRunner.CreateAsync(p!, [new FakeInputConnector("t", TwoInts(), versions)], [], store, checkpointPolicy);
        try
        {
            versions.AddRange(all.Take(2));
            await r.RunBatchAsync();
            versions.AddRange(all.Skip(2));

            var victim = p!.Circuit.Replicas[workers - 1];
            var exchange = point == StepFaultPoint.InExchange
                ? victim.Operators.ToList().FindIndex(o => o.GetType().Name.StartsWith("Exchange", StringComparison.Ordinal))
                : -2;
            Assert.True(exchange != -1, "no exchange operator in the parallel program");
            var fired = FaultOnce(tick: 3, op: exchange, only: c => ReferenceEquals(c, victim), point);
            var e = await Assert.ThrowsAnyAsync<Exception>(async () => await r.RunBatchAsync());
            Assert.True(fired());
            Assert.IsType<InjectedFault>(Root(e));
            Assert.True(r.Poisoned);
            await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.RunBatchAsync());
            await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.CheckpointAsync());
            Assert.Throws<DbspPoisonedException>(() => p.Step());
            await Assert.ThrowsAsync<DbspPoisonedException>(async () => await ParallelSnapshot.WriteAsync(p.Circuit, new InMemoryTableFileSystem()));

            await r.RecoverAsync();
            Assert.Throws<ObjectDisposedException>(() => p.Step()); // the old workers are stopped
            Assert.NotSame(p, r.ParallelProgram);
            await r.RunBatchAsync();
            AssertOracle(v => r.ParallelProgram!.Outputs[v].CurrentView);
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>A recovery holds no reference to the program it replaced, so repeated recoveries do
    /// not accumulate state.</summary>
    [Fact]
    public async Task Recover_ReleasesTheOldProgram()
    {
        var (r, old) = await RunnerWithWeakProgram();
        FaultOnce(tick: 1, op: -2, only: _ => true);
        await Assert.ThrowsAsync<InjectedFault>(async () => await r.RunBatchAsync());
        StepFaults.Hook = null;
        await r.RecoverAsync();
        for (var i = 0; i < 3 && old.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        Assert.False(old.IsAlive, "the replaced program is still reachable after a recovery");
        await r.RunBatchAsync();
        AssertOracle(v => r.Program!.Outputs[v].CurrentView);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<(ProgramRunner, WeakReference)> RunnerWithWeakProgram()
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), Versions())], []);
        return (r, new WeakReference(p));
    }

    /// <summary>A step with no input poisons the runner too: the start tick (a program steps once over
    /// empty tables before any input), and a clock program's clock-only tick. Then it recovers.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InputlessStepFault_Poisons_ThenRecovers(bool clock)
    {
        string[] sql = clock
            ?
            [
                "CREATE TABLE e (id INT NOT NULL, ts TIMESTAMP NOT NULL)",
                "CREATE VIEW recent AS SELECT id, ts FROM e WHERE ts > NOW() - INTERVAL '10' SECOND",
            ]
            : [.. ProgramSql];
        var views = clock ? new HashSet<string>(["recent"], StringComparer.Ordinal) : Views;
        var table = clock ? "e" : "t";
        var p = SqlProgram.Compile(sql, views, ArrowSqlSnapshotCodecs.Instance);
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var input = new FakeInputConnector(table, p.Inputs[table].Schema, []);
        var r = clock
            ? await ProgramRunner.CreateAsync(p, [input], [], store, clock: new ProgramClock(new FixedTime()))
            : await ProgramRunner.CreateAsync(p, [input], [], store);
        var fired = FaultOnce(tick: 0, op: 0, only: c => ReferenceEquals(c, p.Circuit));
        try
        {
            await Assert.ThrowsAsync<InjectedFault>(async () => await r.RunBatchAsync());
            Assert.True(fired());
            Assert.True(r.Poisoned);
            await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.RunBatchAsync());
        }
        finally
        {
            StepFaults.Hook = null;
        }

        Assert.Equal(0, await r.RecoverAsync());
        Assert.False(r.Poisoned);
        await r.RunBatchAsync();
        Assert.Equal(1, r.TickCount);
    }

    private sealed class FixedTime : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddSeconds(1_000);
    }

    /// <summary>RecoverAsync on a healthy runner starts over from the last commit; one compiled from
    /// plans (no SQL to compile again) refuses, and stays usable.</summary>
    [Fact]
    public async Task Recover_WhenHealthy_StartsOver_AndAPlanCompiledProgramRefuses()
    {
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), Versions())], [], store);
        await r.RunBatchAsync();
        Assert.Equal(4, await r.RecoverAsync());
        AssertOracle(v => r.Program!.Outputs[v].CurrentView);

        var resolved = SqlProgram.Resolve(ProgramSql, Views);
        var fromPlans = PlanToCircuit.CompileProgram(resolved.Tables, resolved.Views);
        var r2 = await ProgramRunner.CreateAsync(fromPlans, [new FakeInputConnector("t", TwoInts(), Versions())], []);
        await Assert.ThrowsAsync<NotSupportedException>(async () => await r2.RecoverAsync());
        Assert.False(r2.Poisoned);
        await r2.RunBatchAsync();
        AssertOracle(v => fromPlans.Outputs[v].CurrentView);
    }

    /// <summary>A restore that fails part-way poisons the runner (some operators are loaded, some
    /// ticks replayed); a recovery that fails stays poisoned; a later one succeeds.</summary>
    [Fact]
    public async Task FailedRestoreOrRecovery_Poisons_ThenARetrySucceeds()
    {
        var inner = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(2));
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [], inner);
        await r.RunBatchAsync();

        var flaky = new FlakyRestoreStore(inner) { Failures = 2 };
        var p2 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r2 = await ProgramRunner.CreateAsync(p2, [new FakeInputConnector("t", TwoInts(), versions)], [], flaky);
        await Assert.ThrowsAsync<IOException>(async () => await r2.RestoreAsync());
        Assert.True(r2.Poisoned);
        await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r2.RunBatchAsync());
        await Assert.ThrowsAsync<IOException>(async () => await r2.RecoverAsync());
        Assert.True(r2.Poisoned);
        Assert.Equal(2, await r2.RecoverAsync());
        versions.AddRange(Versions().Skip(2));
        await r2.RunBatchAsync();
        AssertOracle(v => r2.Program!.Outputs[v].CurrentView);
    }

    private sealed class FlakyRestoreStore(ICheckpointStore inner) : ICheckpointStore
    {
        public int Failures { get; set; }

        public ValueTask SaveAsync(RootCircuit circuit, IReadOnlyList<SourceCheckpoint> offsets, CancellationToken cancellationToken) =>
            inner.SaveAsync(circuit, offsets, cancellationToken);

        public ValueTask<CheckpointState?> TryRestoreAsync(RootCircuit circuit, CancellationToken cancellationToken) =>
            Failures-- > 0 ? throw new IOException("injected: restore read failed") : inner.TryRestoreAsync(circuit, cancellationToken);
    }

    /// <summary>A version whose content fails after part of it was pushed poisons the runner (the
    /// queued rows would enter the next step); a read that fails before any push does not, and the
    /// same runner's next batch reads it again.</summary>
    [Fact]
    public async Task PushFailure_Poisons_ReadFailureBeforePush_IsRetriable()
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        var source = new FlakySource(new FakeInputConnector("t", TwoInts(), Versions())) { FailNext = 2 };
        var r = await ProgramRunner.CreateAsync(p, [source], []);
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
        Assert.False(r.Poisoned);

        // Content that fails before its first batch has pushed nothing either.
        source.FailContentFirst = 1;
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
        Assert.False(r.Poisoned);

        source.FailContent = 3;
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
        Assert.True(r.Poisoned);
        await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.RunBatchAsync());
        await r.RecoverAsync();
        await r.RunBatchAsync();
        AssertOracle(v => r.Program!.Outputs[v].CurrentView);
    }

    private sealed class FlakySource(IInputConnector inner) : IInputConnector
    {
        private int _calls;

        /// <summary>The NextAsync call (1-based, counted from now on) that throws before returning.</summary>
        public int FailNext { get; set; }

        /// <summary>The NextAsync call whose content throws after its first batch.</summary>
        public int FailContent { get; set; }

        /// <summary>The NextAsync call whose content throws before its first batch.</summary>
        public int FailContentFirst { get; set; }

        public string Name => inner.Name;

        public IConnectorOffset InitialOffset => inner.InitialOffset;

        public IConnectorOffset ParseOffset(string serialized) => inner.ParseOffset(serialized);

        public ValueTask<SqlSchema> ResolveSchemaAsync(SqlSchema? declared, CancellationToken cancellationToken) =>
            inner.ResolveSchemaAsync(declared, cancellationToken);

        public ValueTask<IConnectorOffset?> LatestOffsetAsync(CancellationToken cancellationToken) =>
            inner.LatestOffsetAsync(cancellationToken);

        public async ValueTask<InputBatch?> NextAsync(IConnectorOffset from, CancellationToken cancellationToken)
        {
            _calls++;
            if (_calls == FailNext)
            {
                FailNext = 0;
                _calls = 0;
                throw new IOException("injected: source read failed");
            }

            var batch = await inner.NextAsync(from, cancellationToken);
            if (batch is not null && _calls == FailContentFirst)
            {
                FailContentFirst = 0;
                _calls = 0;
                return batch with { Content = FailFirst() };
            }

            if (batch is not null && _calls == FailContent)
            {
                FailContent = 0;
                return batch with { Content = ThenFail(batch.Content) };
            }

            return batch;
        }

        // Fails before it yields anything, as a source whose first read fails.
        private static async IAsyncEnumerable<VersionBatch> FailFirst()
        {
            await Task.Yield();
            if (Environment.ProcessorCount > 0)
            {
                throw new IOException("injected: source read failed before the first batch");
            }

            yield break;
        }

        private static async IAsyncEnumerable<VersionBatch> ThenFail(IAsyncEnumerable<VersionBatch> content)
        {
            await foreach (var vb in content)
            {
                yield return vb;
                break;
            }

            throw new IOException("injected: source read failed mid-version");
        }

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }

    /// <summary>PipelineRunner fails stop: after a failed step it refuses to drain or checkpoint, and
    /// a new runner restored from the checkpoint ends equal to the oracle.</summary>
    [Fact]
    public async Task PipelineRunner_FailedStep_Refuses_ANewRunnerRestores()
    {
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        const string sql = "SELECT a, SUM(b) AS s, COUNT(*) AS c FROM t GROUP BY a";
        async Task<PipelineRunner> Create() => await PipelineRunner.CreateAsync(
            new Catalog(),
            new (IInputConnector, SqlSchema?)[] { (new FakeInputConnector("t", TwoInts(), Versions()), TwoInts()) },
            cat => PlanToCircuit.Compile(
                ((SelectPlan)new Resolver(cat).Resolve(DbspNet.Sql.Parser.Parser.ParseStatement(sql))).Query,
                ArrowSqlSnapshotCodecs.Instance,
                new CompileOptions { StoredOutput = true }),
            System.Array.Empty<IOutputConnector>(),
            store);

        var r = await Create();
        FaultOnce(tick: 2, op: -2, only: c => ReferenceEquals(c, r.Query.Circuit));
        await Assert.ThrowsAsync<InjectedFault>(async () => await r.DrainAsync());
        Assert.IsType<InjectedFault>(r.Fault);
        await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.DrainAsync());
        await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.DrainPipelinedAsync());
        await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.CheckpointAsync());

        var r2 = await Create();
        await r2.RestoreAsync();
        await r2.DrainAsync();
        Assert.True(Oracle()["totals"].Equals(r2.Query.CurrentView), Show(r2.Query.CurrentView));
    }

    /// <summary>A read that fails after some versions were stepped leaves the runner usable, its cursors past what
    /// the sinks hold: a commit or checkpoint is refused until a batch has written the outputs. One that fails
    /// before any step changed nothing, and refuses nothing.</summary>
    [Theory]
    [InlineData("batch")]
    [InlineData("journal")]
    public async Task FailedDrain_RefusesCommit_OnceItHasStepped(string policy)
    {
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var checkpointPolicy = policy == "batch" ? CheckpointPolicy.EveryBatch : new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 100 };
        var sink = new FakeOutputConnector("totals", OutputMode.Truncate);
        var source = new FlakySource(new FakeInputConnector("t", TwoInts(), Versions())) { FailNext = 1 };
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [source], [sink], store, checkpointPolicy);
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
        Assert.Equal(0, r.TickCount);
        await r.CommitBatchAsync();

        source.FailNext = 3;
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
        Assert.False(r.Poisoned);
        Assert.Equal(2, r.TickCount);
        Assert.Empty(sink.Writes);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await r.CommitBatchAsync());
        Assert.Contains("run a batch", (await Assert.ThrowsAsync<InvalidOperationException>(async () => await r.CheckpointAsync())).Message, StringComparison.Ordinal);

        await r.RunBatchAsync();
        Assert.Equal(4, sink.Writes[^1].Tick);
        await r.CheckpointAsync();
        AssertOracle(v => p.Outputs[v].CurrentView);

        var p2 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r2 = await ProgramRunner.CreateAsync(p2, [new FakeInputConnector("t", TwoInts(), Versions())], [], store, checkpointPolicy);
        Assert.Equal(4, await r2.RestoreAsync());
    }

    /// <summary>A program with no outputs has no sink to be behind: what it took before a failed read may be
    /// checkpointed.</summary>
    [Fact]
    public async Task FailedDrain_OfAProgramWithNoOutputs_MayBeCheckpointed()
    {
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var source = new FlakySource(new FakeInputConnector("t", TwoInts(), Versions())) { FailNext = 3 };
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [source], [], store, CheckpointPolicy.EveryBatch);
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
        await r.CheckpointAsync();

        var p2 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r2 = await ProgramRunner.CreateAsync(p2, [new FakeInputConnector("t", TwoInts(), Versions())], [], store, CheckpointPolicy.EveryBatch);
        Assert.Equal(2, await r2.RestoreAsync());
        AssertOracle(v => p2.Outputs[v].CurrentView, versions: 2);
    }

    /// <summary>An idle batch writes the outputs again. One whose write fails is refused a checkpoint though the
    /// last one is of the same tick, so that nobody takes the sinks for whole.</summary>
    [Fact]
    public async Task FailedIdleWrite_RefusesACheckpoint_AtTheTickOfTheLast()
    {
        var sink = new FakeOutputConnector("totals", OutputMode.Truncate) { FailAt = 2 };
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(
            p, [new FakeInputConnector("t", TwoInts(), Versions())], [sink], new SnapshotCheckpointStore(new InMemoryTableFileSystem()), CheckpointPolicy.EveryBatch);
        await r.RunBatchAsync();
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
        Assert.Equal(4, r.TickCount);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await r.CheckpointAsync());
        await r.RunBatchAsync();
        await r.CheckpointAsync();

        // A recovery starts over, as a restart does: the first batch after it writes the output whole.
        sink.FailAt = 4;
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
        await r.RecoverAsync();
        await r.CheckpointAsync();
        var writes = sink.Writes.Count;
        await r.RunBatchAsync();
        Assert.Equal((writes + 1, sink.Writes[0]), (sink.Writes.Count, sink.Writes[^1]));
    }

    /// <summary>After an output write fails, the sinks are behind the engine: a commit or checkpoint
    /// is refused (it would record cursors past what they hold, and a restart would skip the batch)
    /// until a WriteOutputsAsync succeeds; then the commit goes through and a restart lands on it.</summary>
    [Theory]
    [InlineData("batch")]
    [InlineData("journal")]
    public async Task FailedOutputWrite_RefusesCommit_UntilAWriteSucceeds(string policy)
    {
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var checkpointPolicy = policy == "batch" ? CheckpointPolicy.EveryBatch : new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 1 };
        var sink = new FakeOutputConnector("totals", OutputMode.Truncate) { FailAt = 1 };
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), Versions())], [sink], store, checkpointPolicy);
        await r.DrainAsync();
        await Assert.ThrowsAsync<IOException>(async () => await r.WriteOutputsAsync());
        Assert.False(r.Poisoned);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await r.CommitBatchAsync());
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await r.CheckpointAsync());

        await r.WriteOutputsAsync();
        Assert.Equal(r.TickCount, sink.Writes[^1].Tick);
        await r.CommitBatchAsync();

        var p2 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r2 = await ProgramRunner.CreateAsync(p2, [new FakeInputConnector("t", TwoInts(), Versions())], [], store, checkpointPolicy);
        Assert.Equal(r.TickCount, await r2.RestoreAsync());
    }

    /// <summary>PipelineRunner: a failed output write does not poison (the engine's state is intact),
    /// and leaves the sink behind the engine. The next drain, even with no new input, or checkpoint
    /// writes the current view first, so the sink catches up and no checkpoint records cursors past
    /// what it holds. With write-behind the failure surfaces at the final flush.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task PipelineRunner_FailedWrite_CatchesUpOnRetry(bool pipelined, bool viaCheckpoint)
    {
        const string sql = "SELECT a, SUM(b) AS s, COUNT(*) AS c FROM t GROUP BY a";
        var sink = new FakeOutputConnector("q", OutputMode.Truncate) { FailAt = Versions().Count };
        var r = await PipelineRunner.CreateAsync(
            new Catalog(),
            new (IInputConnector, SqlSchema?)[] { (new FakeInputConnector("t", TwoInts(), Versions()), TwoInts()) },
            cat => PlanToCircuit.Compile(
                ((SelectPlan)new Resolver(cat).Resolve(DbspNet.Sql.Parser.Parser.ParseStatement(sql))).Query,
                ArrowSqlSnapshotCodecs.Instance,
                new CompileOptions { StoredOutput = true }),
            new IOutputConnector[] { sink },
            new SnapshotCheckpointStore(new InMemoryTableFileSystem()),
            checkpointEveryTicks: 100);

        await Assert.ThrowsAsync<IOException>(async () =>
        {
            if (pipelined)
            {
                await r.DrainPipelinedAsync();
            }
            else
            {
                await r.DrainAsync();
            }
        });
        Assert.Null(r.Fault);
        var tick = r.Query.Circuit.TickCount;
        Assert.NotEqual(tick, sink.Writes[^1].Tick);

        if (viaCheckpoint)
        {
            await r.CheckpointAsync();
        }
        else
        {
            Assert.Equal(0, await r.DrainAsync());
        }

        Assert.Equal(tick, sink.Writes[^1].Tick);
        Assert.Equal(Oracle()["totals"].Count, sink.Writes[^1].RowCount);
    }

    /// <summary>PipelineRunner: a restore that fails part-way poisons (a new runner restores); a
    /// version whose content fails before its first batch pushed nothing, so the same runner retries.</summary>
    [Fact]
    public async Task PipelineRunner_FailedRestorePoisons_ReadFailureBeforePushIsRetriable()
    {
        const string sql = "SELECT a, SUM(b) AS s, COUNT(*) AS c FROM t GROUP BY a";
        async Task<PipelineRunner> Create(IInputConnector source, ICheckpointStore? store) => await PipelineRunner.CreateAsync(
            new Catalog(),
            new (IInputConnector, SqlSchema?)[] { (source, TwoInts()) },
            cat => PlanToCircuit.Compile(
                ((SelectPlan)new Resolver(cat).Resolve(DbspNet.Sql.Parser.Parser.ParseStatement(sql))).Query,
                ArrowSqlSnapshotCodecs.Instance,
                new CompileOptions { StoredOutput = true }),
            System.Array.Empty<IOutputConnector>(),
            store);

        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var first = await Create(new FakeInputConnector("t", TwoInts(), Versions()), store);
        await first.DrainAsync();
        await first.CheckpointAsync();

        var r = await Create(new FakeInputConnector("t", TwoInts(), Versions()), new FlakyRestoreStore(store) { Failures = 1 });
        await Assert.ThrowsAsync<IOException>(async () => await r.RestoreAsync());
        Assert.IsType<IOException>(r.Fault);
        await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.RestoreAsync());
        await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.DrainAsync());

        var source = new FlakySource(new FakeInputConnector("t", TwoInts(), Versions())) { FailContentFirst = 2 };
        var r2 = await Create(source, null);
        await Assert.ThrowsAsync<IOException>(async () => await r2.DrainAsync());
        Assert.Null(r2.Fault);
        await r2.DrainAsync();
        Assert.True(Oracle()["totals"].Equals(r2.Query.CurrentView), Show(r2.Query.CurrentView));
    }

    /// <summary>A recovery selects the same output views as the first compile, even when the caller's
    /// set matched them under another comparer (here, ignoring case).</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task Recover_KeepsOutputViewsNamedInAnotherCase(int workers)
    {
        var views = new HashSet<string>(["TOTALS", "Distinct_A"], StringComparer.OrdinalIgnoreCase);
        var input = new FakeInputConnector("t", TwoInts(), Versions());
        ProgramRunner r;
        if (workers == 1)
        {
            r = await ProgramRunner.CreateAsync(SqlProgram.Compile(ProgramSql, views), [input], []);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(ProgramSql, views, workers, out var pp));
            r = await ProgramRunner.CreateAsync(pp!, [input], []);
        }

        try
        {
            await r.RunBatchAsync();
            Assert.Equal(0, await r.RecoverAsync());
            await r.RunBatchAsync();
            AssertOracle(v => r.Program is { } p ? p.Outputs[v].CurrentView : r.ParallelProgram!.Outputs[v].CurrentView);
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>WalRecorder fails stop. The failed tick's input was recorded before its step and stays
    /// recorded; the next StepAsync is refused before it records anything, and so is a snapshot.
    /// Reopening the WAL replays the failed tick, so the host goes on from the tick after it.</summary>
    [Fact]
    public async Task WalRecorder_FailedStep_Refuses_ReopenReplaysTheFailedTick()
    {
        var walFs = new InMemoryTableFileSystem();
        var snapFs = new InMemoryTableFileSystem();
        var all = Versions();
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var wal = await WalRecorder.CreateAsync(p, walFs, snapFs);
        FaultOnce(tick: 2, op: -2, only: c => ReferenceEquals(c, p.Circuit));
        for (var i = 0; i < 2; i++)
        {
            p.Inputs["t"].Push(all[i]);
            await wal.StepAsync();
        }

        p.Inputs["t"].Push(all[2]);
        await Assert.ThrowsAsync<InjectedFault>(async () => await wal.StepAsync());
        p.Inputs["t"].Push(all[3]);
        await Assert.ThrowsAsync<DbspPoisonedException>(async () => await wal.StepAsync());
        await Assert.ThrowsAsync<DbspPoisonedException>(async () => await wal.WriteSnapshotAsync());
        await wal.DisposeAsync();

        var p2 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        await using var reopened = await WalRecorder.CreateAsync(p2, walFs, snapFs);
        Assert.Equal(3, p2.Circuit.TickCount);
        AssertOracle(v => p2.Outputs[v].CurrentView, versions: 3);
        p2.Inputs["t"].Push(all[3]);
        await reopened.StepAsync();
        AssertOracle(v => p2.Outputs[v].CurrentView);
    }

    /// <summary>
    /// DbspNetEngine: /wait reports the failed batch; /resume is then refused (409), /stats says
    /// poisoned and reads nothing from the program, and POST /recover restores the last checkpoint
    /// (or starts over without one); the next batch's Incremental Delta sink equals the oracle.
    /// </summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(1, true)]
    [InlineData(2, false)]
    [InlineData(2, true)]
    public async Task DbspNetEngine_FailedBatch_RefusesResume_UntilRecover(int workers, bool snapshots)
    {
        var dir = Path.Combine(_root, $"engine-{workers}-{snapshots}");
        var inDir = Path.Combine(dir, "t");
        var outDir = Path.Combine(dir, "totals");
        Directory.CreateDirectory(inDir);
        Directory.CreateDirectory(outDir);
        using var table = await EngineeredWood.DeltaLake.Table.DeltaTable.CreateAsync(
            new EngineeredWood.IO.Local.LocalTableFileSystem(inDir), DbspNet.Arrow.ArrowSchemaBridge.ToArrow(TwoInts()),
            cancellationToken: CancellationToken.None);
        var inserts = Versions().Select(v => v.Where(r => r.Weight > 0).Select(r => r.Row).ToList()).ToList();
        async Task Append(int v) => await table.WriteAsync(
            new[] { ArrowTestData.Batch(TwoInts(), inserts[v]) }, EngineeredWood.DeltaLake.Table.DeltaWriteMode.Append, CancellationToken.None);

        var engine = new DbspNet.Server.DbspNetEngine(workers, CheckpointPolicy.EveryBatch);
        await engine.DeployAsync(new DbspNet.Server.ProgramSpec(
            ProgramSql,
            new[] { new DbspNet.Server.InputSpec("t", inDir) },
            new[] { new DbspNet.Server.OutputSpec("totals", outDir) },
            SnapshotDir: snapshots ? Path.Combine(dir, "snap") : null));
        await Append(0);
        engine.Resume();
        await engine.WaitAsync();

        await Append(1);
        var tick = engine.GetStats().TickCount;
        var replicas = engine.DeployedParallel?.Circuit.Replicas;
        FaultOnce(tick, op: -2, only: c => replicas is null || ReferenceEquals(c, replicas[^1]));
        engine.Resume();
        var e = await Assert.ThrowsAnyAsync<Exception>(() => engine.WaitAsync());
        Assert.IsType<InjectedFault>(Root(e));

        Assert.Throws<DbspPoisonedException>(() => engine.Resume());
        var stats = engine.GetStats();
        Assert.True(stats.Poisoned);
        Assert.Contains("injected", stats.Fault, StringComparison.Ordinal);
        Assert.Empty(stats.Outputs);

        var recovered = await engine.RecoverAsync();
        Assert.Equal(snapshots ? tick : 0, recovered.RestoredTick);
        Assert.False(engine.GetStats().Poisoned);
        await Append(3);
        engine.Resume();
        await engine.WaitAsync();

        var oracle = SqlProgram.Compile(ProgramSql, Views);
        oracle.Inputs["t"].Push(new[] { 0, 1, 3 }.SelectMany(v => inserts[v]).Select(r => (r, 1L)).ToList());
        oracle.Step();
        var sink = await ReadDelta(outDir);
        var expected = Render(oracle.Outputs["totals"].CurrentView);
        Assert.Equal(expected, sink);
        engine.DeployedParallel?.Dispose();
    }

    /// <summary>The server releases the old parallel program when a recovery starts: a recovery that
    /// fails (here, on a damaged snapshot) leaves it unreachable, and a later one succeeds.</summary>
    [Fact]
    public async Task DbspNetEngine_FailedRecovery_ReleasesTheOldProgram()
    {
        var dir = Path.Combine(_root, "engine-failed-recovery");
        var inDir = Path.Combine(dir, "t");
        var snap = Path.Combine(dir, "snap");
        Directory.CreateDirectory(inDir);
        using (var table = await EngineeredWood.DeltaLake.Table.DeltaTable.CreateAsync(
            new EngineeredWood.IO.Local.LocalTableFileSystem(inDir), DbspNet.Arrow.ArrowSchemaBridge.ToArrow(TwoInts()),
            cancellationToken: CancellationToken.None))
        {
            var rows = Versions()[0].Where(r => r.Weight > 0).Select(r => r.Row).ToList();
            await table.WriteAsync(new[] { ArrowTestData.Batch(TwoInts(), rows) }, EngineeredWood.DeltaLake.Table.DeltaWriteMode.Append, CancellationToken.None);
        }

        var engine = new DbspNet.Server.DbspNetEngine(2, CheckpointPolicy.EveryBatch);
        await engine.DeployAsync(new DbspNet.Server.ProgramSpec(
            ProgramSql, new[] { new DbspNet.Server.InputSpec("t", inDir) }, [], SnapshotDir: snap));
        engine.Resume();
        await engine.WaitAsync();
        var old = WeakDeployed(engine);

        // Damage every file of the snapshot: its restore fails its checksums.
        foreach (var f in Directory.EnumerateFiles(snap, "*", SearchOption.AllDirectories))
        {
            await File.WriteAllBytesAsync(f, [1, 2, 3]);
        }

        await Assert.ThrowsAnyAsync<Exception>(() => engine.RecoverAsync());
        Assert.True(engine.GetStats().Poisoned);
        for (var i = 0; i < 3 && old.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        Assert.False(old.IsAlive, "a failed recovery keeps the old parallel program reachable");

        Directory.Delete(snap, recursive: true);
        Assert.Equal(0, (await engine.RecoverAsync()).RestoredTick);
        Assert.False(engine.GetStats().Poisoned);
        engine.DeployedParallel?.Dispose();
    }

    /// DbspNetEngine: while a recovery rebuilds the runner, /wait and /deploy are refused (a wait
    /// would read the half-built runner, a deploy would replace the runner under it); both work again
    /// once the recovery returns.
    [Fact]
    public async Task DbspNetEngine_RecoveryInFlight_RefusesWaitAndDeploy()
    {
        var (engine, spec) = await EngineWithOneBatch("engine-recovery-in-flight");
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ticks = engine.GetStats().TickCount;
        engine.PauseForTest = step => step == "recover" ? hold.Task : Task.CompletedTask;

        var recovery = engine.RecoverAsync();
        Assert.False(recovery.IsCompleted);
        var wait = await Assert.ThrowsAsync<InvalidOperationException>(() => engine.WaitAsync());
        Assert.Contains("recovery is running", wait.Message, StringComparison.Ordinal);
        var deploy = await Assert.ThrowsAsync<InvalidOperationException>(() => engine.DeployAsync(spec));
        Assert.Contains("recovery is running", deploy.Message, StringComparison.Ordinal);

        hold.SetResult();
        Assert.Equal(ticks, (await recovery).RestoredTick);
        await engine.WaitAsync();
        await engine.DeployAsync(spec);
    }

    /// DbspNetEngine: while a checkpoint reads the operators, nothing may change them, and /stats leaves
    /// out what it would read from them; everything works again once it returns.
    [Fact]
    public async Task DbspNetEngine_CheckpointInFlight_RefusesEverythingElse()
    {
        var (engine, spec) = await EngineWithOneBatch("engine-checkpoint-in-flight");
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        engine.PauseForTest = step => step == "checkpoint" ? hold.Task : Task.CompletedTask;

        using var gaveUp = new CancellationTokenSource();
        var cancelled = engine.CheckpointAsync(gaveUp.Token);
        await gaveUp.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);

        // The caller is gone; the checkpoint is not.
        foreach (var refused in new Func<Task>[]
                 {
                     () => engine.CheckpointAsync(), () => engine.WaitAsync(), () => engine.DeployAsync(spec), () => engine.RecoverAsync(),
                     () => { engine.Resume(); return Task.CompletedTask; },
                 })
        {
            // One that is not refused would wait for the checkpoint held here.
            var e = await Assert.ThrowsAsync<InvalidOperationException>(() => refused().WaitAsync(TimeSpan.FromSeconds(30)));
            Assert.Contains("checkpoint is running", e.Message, StringComparison.Ordinal);
        }

        Assert.Null(engine.GetStats().Memory);
        hold.SetResult();
        for (var i = 0; engine.GetStats().Memory is null; i++)
        {
            Assert.True(i < 1000, "the checkpoint did not end");
            await Task.Delay(10);
        }

        engine.Resume();
        await engine.WaitAsync();
        await engine.DeployAsync(spec);
    }

    /// DbspNetEngine: no checkpoint while a deploy may be reading the store or about to publish what it read,
    /// even one that began before the checkpoint; afterwards there is, whether the deploy succeeded or not.
    [Fact]
    public async Task DbspNetEngine_Checkpoint_IsRefusedDuringADeploy()
    {
        var (engine, spec) = await EngineWithOneBatch("engine-checkpoint-during-deploy");
        var ticks = engine.GetStats().TickCount;
        foreach (var fails in new[] { true, false })
        {
            var restored = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            engine.PauseForTest = step =>
            {
                if (step != "deploy")
                {
                    return Task.CompletedTask;
                }

                restored.SetResult();
                return release.Task;
            };
            var deploy = engine.DeployAsync(spec);
            await restored.Task;
            var e = await Assert.ThrowsAsync<InvalidOperationException>(() => engine.CheckpointAsync());
            Assert.Contains("a deploy is running", e.Message, StringComparison.Ordinal);
            if (fails)
            {
                release.SetException(new IOException("deploy failed"));
                await Assert.ThrowsAsync<IOException>(() => deploy);
            }
            else
            {
                release.SetResult();
                await deploy;
            }

            Assert.Equal(ticks, (await engine.CheckpointAsync()).Tick);
        }
    }

    /// DbspNetEngine: no checkpoint during a batch or a recovery.
    [Fact]
    public async Task DbspNetEngine_Checkpoint_IsRefusedDuringARecovery()
    {
        var (engine, _) = await EngineWithOneBatch("engine-checkpoint-during-recovery");
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        engine.PauseForTest = step => step == "recover" ? hold.Task : Task.CompletedTask;
        var recovery = engine.RecoverAsync();
        Assert.Contains("a batch or a recovery is running", (await Assert.ThrowsAsync<InvalidOperationException>(() => engine.CheckpointAsync())).Message, StringComparison.Ordinal);
        hold.SetResult();
        await recovery;
        await engine.CheckpointAsync();
    }

    /// DbspNetEngine: a recovery that starts while a deploy is compiling keeps the runner; the deploy
    /// is refused when it would publish its own, and the engine stays on the recovered program.
    [Fact]
    public async Task DbspNetEngine_RecoveryDuringDeploy_RefusesThePublish()
    {
        var (engine, spec) = await EngineWithOneBatch("engine-recovery-during-deploy");
        var ticks = engine.GetStats().TickCount;
        var deployHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseDeploy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseRecovery = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        engine.PauseForTest = step =>
        {
            if (step == "recover")
            {
                return releaseRecovery.Task;
            }

            deployHeld.SetResult();
            return releaseDeploy.Task;
        };

        var deploy = engine.DeployAsync(spec);
        await deployHeld.Task;
        var recovery = engine.RecoverAsync();
        releaseDeploy.SetResult();
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => deploy);
        Assert.Contains("recovery is running", refused.Message, StringComparison.Ordinal);

        releaseRecovery.SetResult();
        Assert.Equal(ticks, (await recovery).RestoredTick);
        Assert.Equal(ticks, engine.GetStats().TickCount);
    }

    private async Task<(DbspNet.Server.DbspNetEngine Engine, DbspNet.Server.ProgramSpec Spec)> EngineWithOneBatch(string name)
    {
        var dir = Path.Combine(_root, name);
        var inDir = Path.Combine(dir, "t");
        Directory.CreateDirectory(inDir);
        using (var table = await EngineeredWood.DeltaLake.Table.DeltaTable.CreateAsync(
            new EngineeredWood.IO.Local.LocalTableFileSystem(inDir), DbspNet.Arrow.ArrowSchemaBridge.ToArrow(TwoInts()),
            cancellationToken: CancellationToken.None))
        {
            var rows = Versions()[0].Where(r => r.Weight > 0).Select(r => r.Row).ToList();
            await table.WriteAsync(new[] { ArrowTestData.Batch(TwoInts(), rows) }, EngineeredWood.DeltaLake.Table.DeltaWriteMode.Append, CancellationToken.None);
        }

        var engine = new DbspNet.Server.DbspNetEngine(1, CheckpointPolicy.EveryBatch);
        var spec = new DbspNet.Server.ProgramSpec(
            ProgramSql, new[] { new DbspNet.Server.InputSpec("t", inDir) }, [], SnapshotDir: Path.Combine(dir, "snap"));
        await engine.DeployAsync(spec);
        engine.Resume();
        await engine.WaitAsync();
        return (engine, spec);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference WeakDeployed(DbspNet.Server.DbspNetEngine engine) => new(engine.DeployedParallel!);

    private static List<string> Render(ZSet<StructuralRow, Z64> view) =>
        view.SelectMany(kv => Enumerable.Repeat(string.Join("|", Enumerable.Range(0, kv.Key.Count).Select(i => Convert.ToString(kv.Key[i], System.Globalization.CultureInfo.InvariantCulture))), (int)kv.Value.Value))
            .OrderBy(x => x, StringComparer.Ordinal).ToList();

    private static async Task<List<string>> ReadDelta(string dir)
    {
        using var table = await EngineeredWood.DeltaLake.Table.DeltaTable.OpenAsync(
            new EngineeredWood.IO.Local.LocalTableFileSystem(dir), cancellationToken: CancellationToken.None);
        var rows = new List<string>();
        await foreach (var batch in table.ReadAllAsync(null, CancellationToken.None))
        {
            for (var i = 0; i < batch.Length; i++)
            {
                rows.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(c => batch.Column(c) switch
                {
                    Int32Array a => a.GetValue(i)?.ToString(System.Globalization.CultureInfo.InvariantCulture),
                    Int64Array a => a.GetValue(i)?.ToString(System.Globalization.CultureInfo.InvariantCulture),
                    var other => throw new InvalidOperationException(other.GetType().Name),
                })));
            }
        }

        return rows.OrderBy(x => x, StringComparer.Ordinal).ToList();
    }

    /// <summary>A failed Incremental write is not a step failure: the runner is not poisoned, and the
    /// next write carries the whole view, which the sink takes as a first write. Before, the runner
    /// had dropped the failed write's change and the sink stayed wrong.</summary>
    [Fact]
    public async Task IncrementalWrite_Fails_NextWriteRewritesTheView()
    {
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var all = Versions();
        var p = SqlProgram.Compile(ProgramSql, Views);
        var sink = new FlakyIncrementalSink("totals") { FailOnWrite = 2 };
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [sink]);
        versions.Add(all[0]);
        await r.RunBatchAsync();
        versions.Add(all[1]);
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
        Assert.False(r.Poisoned);
        versions.Add(all[2]);
        versions.Add(all[3]);
        await r.RunBatchAsync();
        Assert.True(sink.Rows.Equals(p.Outputs["totals"].CurrentView), $"sink {Show(sink.Rows)}\nview {Show(p.Outputs["totals"].CurrentView)}");
        Assert.Equal(2, sink.FirstWrites);
    }

    /// <summary>The Delta sink changes its row index before its commit; when the commit fails (here, a
    /// read-only log directory) the index named files no commit holds. Now the sink forgets the index
    /// and its next write truncates and rewrites, so it equals the view.</summary>
    [Fact]
    public async Task DeltaIncrementalCommit_Fails_NextWriteRewritesTheView()
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        var dir = Path.Combine(_root, "delta-sink");
        Directory.CreateDirectory(dir);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var all = Versions();
        var p = SqlProgram.Compile(ProgramSql, Views);
        await using var sink = new DeltaOutputConnector("totals", dir, OutputMode.Incremental);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [sink]);
        versions.Add(all[0]);
        versions.Add(all[1]);
        await r.RunBatchAsync();

        var log = Path.Combine(dir, "_delta_log");
        versions.Add(all[2]);
        File.SetUnixFileMode(log, UnixFileMode.UserRead | UnixFileMode.UserExecute);
        try
        {
            if (CanWrite(log))
            {
                return; // running as root: permissions do not bind
            }

            await Assert.ThrowsAnyAsync<Exception>(async () => await r.RunBatchAsync());
        }
        finally
        {
            File.SetUnixFileMode(log, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        }

        Assert.False(r.Poisoned);
        versions.Add(all[3]);
        await r.RunBatchAsync();
        Assert.Equal(Render(p.Outputs["totals"].CurrentView), await ReadDelta(dir));
    }

    private static bool CanWrite(string dir)
    {
        try
        {
            var probe = Path.Combine(dir, "probe");
            File.WriteAllText(probe, "x");
            File.Delete(probe);
            return true;
        }
        catch (UnauthorizedAccessException)
        {
            return false;
        }
    }

    /// <summary>A failure in the changelog setup before any view is written (the sink's resume, here) leaves
    /// the outputs behind like a failed write: the commit is refused until a write succeeds, and the retry
    /// writes the batch. Before, the setup ran ahead of the guard, and the commit went through
    /// (docs/design-memory-limits.md §6.4).</summary>
    [Fact]
    public async Task ChangelogSetup_Fails_BlocksTheCommit_UntilAWriteSucceeds()
    {
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var policy = new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 100 };
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(1));
        var sink = new ChangelogSink("totals") { FailResume = 1 };
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [sink], store, policy);
        await r.DrainAsync();
        await Assert.ThrowsAsync<IOException>(async () => await r.WriteOutputsAsync());
        Assert.False(r.Poisoned);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await r.CommitBatchAsync());

        await r.WriteOutputsAsync();
        await r.CommitBatchAsync();
        Assert.Equal(Render(p.Outputs["totals"].CurrentView), Render(sink.Sum));
    }

    /// <summary>A replayed changelog batch is dequeued only once written: a write that fails is
    /// retried with the same batch, and the sink adds up to the view. Before, the failed batch was
    /// dropped from the queue and never written.</summary>
    [Fact]
    public async Task ReplayedChangelogWrite_Fails_IsRetried()
    {
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var policy = new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 100 };
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var all = Versions();
        var sink = new ChangelogSink("totals");
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [sink], store, policy);
        versions.Add(all[0]);
        await r.RunBatchAsync();
        versions.Add(all[1]);
        sink.Fail = 1; // the batch is journaled, then its write fails: the sink lacks it
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());

        // A restart: the restore replays the journaled batch the sink lacks and queues it.
        var p2 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r2 = await ProgramRunner.CreateAsync(p2, [new FakeInputConnector("t", TwoInts(), versions)], [sink], store, policy);
        await r2.RestoreAsync();
        sink.Fail = 1;
        await Assert.ThrowsAsync<IOException>(async () => await r2.WriteOutputsAsync());
        await r2.WriteOutputsAsync();
        await r2.CommitBatchAsync();
        versions.AddRange(all.Skip(2));
        await r2.RunBatchAsync();
        Assert.Equal(Render(p2.Outputs["totals"].CurrentView), Render(sink.Sum));
    }

    /// <summary>A changelog write that fails keeps its batch and its id, in every changelog output (the
    /// one that failed, and those after it, not yet written): a retry through RunBatchAsync (which drains
    /// the next version first) writes each under its own id before the next batch, so the sinks' batches
    /// are those of a run with no failure. Before, they were merged into the next batch under its id.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task ChangelogWrite_Fails_RetryKeepsTheBatchAndItsId(int failing)
    {
        async Task<List<string>> Run(bool fail)
        {
            var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
            var policy = new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 100 };
            var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
            var all = Versions();
            ChangelogSink[] sinks = [new ChangelogSink("totals"), new ChangelogSink("distinct_a")];
            var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
            var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], sinks, store, policy);
            versions.Add(all[0]);
            await r.RunBatchAsync();
            versions.Add(all[1]);
            if (fail)
            {
                sinks[failing].Fail = 1;
                await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
                Assert.False(r.Poisoned);
            }
            else
            {
                await r.RunBatchAsync();
            }

            versions.Add(all[2]);
            await r.RunBatchAsync();
            foreach (var sink in sinks)
            {
                Assert.Equal(Render(p.Outputs[sink.ViewName].CurrentView), Render(sink.Sum));
            }

            return [.. sinks.SelectMany(s => s.Batches.Select(b => s.ViewName + " " + b))];
        }

        Assert.Equal(await Run(fail: false), await Run(fail: true));
    }

    /// <summary>An Incremental connector that does not implement ResetAsync cannot be told to start
    /// over: a recovery fails loudly (and the runner stays poisoned) rather than send it the whole view
    /// as a change.</summary>
    [Fact]
    public async Task Recover_IncrementalConnectorWithoutReset_FailsLoudly()
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), Versions())], [new NoResetIncrementalSink("totals")]);
        await r.RunBatchAsync();
        var e = await Assert.ThrowsAsync<NotSupportedException>(async () => await r.RecoverAsync());
        Assert.Contains("ResetAsync", e.Message, StringComparison.Ordinal);
        Assert.True(r.Poisoned);
    }

    /// <summary>Issue #71 review (design-memory-limits.md §7.6): the runner fails after an Incremental sink committed
    /// its write, and the sink cannot be reset, so it would take the retry's whole view as a change. The runner is
    /// poisoned, and the out-of-memory is not mapped to the output write's budget error, which says nothing is
    /// poisoned and suggests a retry in place.</summary>
    [Fact]
    public async Task AFailureAfterTheCommit_WithASinkThatCannotReset_PoisonsTheRunner()
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), Versions())], [new NoResetIncrementalSink("totals")]);
        r.AfterSinkCommit = _ =>
        {
#pragma warning disable CA2201 // an injected out-of-memory, as the memory-limit tests raise
            throw new OutOfMemoryException("injected: out of memory after the sink committed");
#pragma warning restore CA2201
        };

        var e = await Assert.ThrowsAnyAsync<Exception>(async () => await r.RunBatchAsync());
        Assert.IsNotType<DbspNet.Core.Circuit.DbspMemoryBudgetException>(e);
        Assert.NotNull(DbspNet.Core.Circuit.MemoryBudget.FindOutOfMemory(e));
        Assert.True(r.Poisoned);
        r.AfterSinkCommit = null;
        await Assert.ThrowsAsync<DbspNet.Core.Circuit.DbspPoisonedException>(async () => await r.RunBatchAsync());
    }

    /// <summary>Issue #71 review (design-memory-limits.md §7.6): an output write that fails after a view's write
    /// returned (a later view's out-of-memory here; the runner's trace line after the write leaves the same state)
    /// leaves that view written: the runner counts it written, as the sink does, so the retry sends it only the
    /// changes since, with no reset and no duplicates. The failed view's retry is a first write.</summary>
    [Fact]
    public async Task AFailureAfterAViewsWriteReturned_LeavesThatViewWritten()
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(1));
        var totals = new FlakyIncrementalSink("totals");
#pragma warning disable CA2201 // an injected out-of-memory, as the memory-limit tests raise
        var distinct = new FlakyIncrementalSink("distinct_a") { FailOnWrite = 2, Failure = () => new OutOfMemoryException("injected") };
#pragma warning restore CA2201
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [totals, distinct]);
        await r.RunBatchAsync();

        versions.Add(Versions()[1]);
        var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RunBatchAsync());
        Assert.Equal(MemoryBudgetPhase.OutputWrite, e.Phase);
        Assert.False(r.Poisoned);
        Assert.True(totals.Rows.Equals(p.Outputs["totals"].CurrentView), "totals was not written before the failure");

        versions.Add(Versions()[2]);
        await r.RunBatchAsync();
        Assert.True(totals.Rows.Equals(p.Outputs["totals"].CurrentView));
        Assert.True(distinct.Rows.Equals(p.Outputs["distinct_a"].CurrentView));
        Assert.Equal(1, totals.FirstWrites);
        Assert.Equal(2, distinct.FirstWrites);
    }

    private sealed class NoResetIncrementalSink(string view) : IOutputConnector
    {
        public string ViewName { get; } = view;

        public OutputMode Mode => OutputMode.Incremental;

        public ValueTask BindSchemaAsync(SqlSchema viewSchema, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask WriteViewAsync(RecordBatch view, long[] weights, long tick, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask WriteDeltaAsync(RecordBatch delta, long[] weights, long tick, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask ApplyChangesAsync(
            RecordBatch inserts, IReadOnlyList<object> insertKeys, IReadOnlyList<(object Key, long Count)> deletes, long tick, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class ChangelogSink(string view) : IOutputConnector
    {
        private readonly List<(long Id, ZSet<StructuralRow, Z64> Rows)> _batches = [];

        /// <summary>Each batch written, as its id and its rows.</summary>
        public List<string> Batches => [.. _batches.Select(b => b.Id.ToString(System.Globalization.CultureInfo.InvariantCulture) + ": " + Show(b.Rows))];

        public int Fail { get; set; }

        /// <summary>Resumes that fail before one succeeds.</summary>
        public int FailResume { get; set; }

        public string ViewName { get; } = view;

        public OutputMode Mode => OutputMode.Changelog;

        public ZSet<StructuralRow, Z64> Sum
        {
            get
            {
                var b = new ZSetBuilder<StructuralRow, Z64>();
                foreach (var (_, rows) in _batches)
                {
                    foreach (var kv in rows)
                    {
                        b.Add(kv.Key, kv.Value);
                    }
                }

                return b.Build();
            }
        }

        public ValueTask BindSchemaAsync(SqlSchema viewSchema, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask WriteViewAsync(RecordBatch view, long[] weights, long tick, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask<long> ResumeChangelogAsync(bool fresh, CancellationToken cancellationToken)
        {
            if (FailResume > 0)
            {
                FailResume--;
                throw new IOException("injected: sink resume failed");
            }

            if (fresh)
            {
                _batches.Clear();
            }

            return ValueTask.FromResult(_batches.Count == 0 ? 0 : _batches[^1].Id);
        }

        public ValueTask WriteDeltaAsync(RecordBatch delta, long[] weights, long tick, CancellationToken cancellationToken)
        {
            if (Fail > 0)
            {
                Fail--;
                throw new IOException("injected: sink write failed");
            }

            if (_batches.Count > 0 && _batches[^1].Id >= tick)
            {
                return ValueTask.CompletedTask; // held already
            }

            var b = new ZSetBuilder<StructuralRow, Z64>();
            for (var i = 0; i < delta.Length; i++)
            {
                var cells = new object?[delta.ColumnCount];
                for (var c = 0; c < cells.Length; c++)
                {
                    cells[c] = delta.Column(c) switch
                    {
                        Int32Array a => a.GetValue(i),
                        Int64Array a => a.GetValue(i),
                        var other => throw new InvalidOperationException(other.GetType().Name),
                    };
                }

                b.Add(new StructuralRow(cells), new Z64(weights[i]));
            }

            _batches.Add((tick, b.Build()));
            return ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>An Incremental sink held in memory, which follows the contract: after a call that
    /// throws, its next call is a first write (truncate, then the whole view).</summary>
    internal sealed class FlakyIncrementalSink(string view) : IOutputConnector
    {
        private int _writes;
        private bool _started;
        private ZSet<StructuralRow, Z64> _rows = ZSet<StructuralRow, Z64>.Empty;

        public int FailOnWrite { get; set; }

        /// <summary>What the failing write throws; null: an <see cref="IOException"/>.</summary>
        public Func<Exception>? Failure { get; set; }

        public int FirstWrites { get; private set; }

        public string ViewName { get; } = view;

        public OutputMode Mode => OutputMode.Incremental;

        public ZSet<StructuralRow, Z64> Rows => _rows;

        public ValueTask BindSchemaAsync(SqlSchema viewSchema, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask WriteViewAsync(RecordBatch view, long[] weights, long tick, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask WriteDeltaAsync(RecordBatch delta, long[] weights, long tick, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask ResetAsync(CancellationToken cancellationToken)
        {
            _started = false;
            return ValueTask.CompletedTask;
        }

        public ValueTask ApplyChangesAsync(
            RecordBatch inserts, IReadOnlyList<object> insertKeys, IReadOnlyList<(object Key, long Count)> deletes,
            long tick, CancellationToken cancellationToken)
        {
            if (++_writes == FailOnWrite)
            {
                _started = false;
                throw Failure?.Invoke() ?? new IOException("injected: no space left on device");
            }

            var next = new ZSetBuilder<StructuralRow, Z64>();
            if (_started)
            {
                foreach (var kv in _rows)
                {
                    next.Add(kv.Key, kv.Value);
                }
            }
            else
            {
                FirstWrites++;
            }

            foreach (var key in insertKeys)
            {
                next.Add((StructuralRow)key, Z64.One);
            }

            foreach (var (key, count) in deletes)
            {
                next.Add((StructuralRow)key, new Z64(-count));
            }

            _rows = next.Build();
            _started = true;
            return ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
