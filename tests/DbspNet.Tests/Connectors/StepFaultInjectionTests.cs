// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Connectors;

/// <summary>
/// The fail-stop injection harness (docs/design-robustness.md, Phase 3): an exception before every
/// kind of operator, serial and at W=2 (worker k throws at tick t), and inside every exchange after
/// the worker published (its peers waiting on it). Each faulted run must poison the runner, recover
/// with <see cref="ProgramRunner.RecoverAsync"/>, and end equal to an uninterrupted serial run.
/// Deterministic faults (data errors) must fail again, identically, on every recovery, and never
/// leave a wrong answer. <see cref="CoverageGuard_EveryOperatorKindIsFaultedOrExempt"/> keeps the
/// case table honest: a new operator kind needs a case or a reasoned exemption.
/// </summary>
[Collection(nameof(FailStopTests))]
public sealed class StepFaultInjectionTests : IDisposable
{
    public void Dispose() => StepFaults.Hook = null;

    private const long Sec = 1_000_000L;
    private const long ClockAt = 1_000 * Sec;
    private const int Batches = 5;
    private const int FaultBatch = 2;

    private static readonly string[] TU =
    [
        "CREATE TABLE t (k INT NOT NULL, g INT NOT NULL, v DOUBLE NOT NULL)",
        "CREATE TABLE u (k INT NOT NULL, w BIGINT NOT NULL)",
    ];

    // Codecs: compiled with snapshot codecs, so checkpoints hold state. Without (a shared arrangement is
    // built only for a program that does not checkpoint), runs recover from the sources' start.
    internal sealed record Case(string Name, string[] Tables, string[] Views, string Family = "flat", CompileOptions? Options = null, bool Codecs = true);

    // Each case is one program; together they build every operator kind the SQL path can build.
    private static readonly Case[] Cases =
    [
        new("relational", TU,
        [
            "CREATE VIEW filt AS SELECT k, v * 2 AS v2 FROM t WHERE g <> 1",
            "CREATE VIEW dist AS SELECT DISTINCT g FROM t",
            "CREATE VIEW agg AS SELECT k, SUM(w) AS s, COUNT(*) AS c, MIN(w) AS lo, MAX(w) AS hi FROM u GROUP BY k",
            "CREATE VIEW aggf AS SELECT g, AVG(v) AS a, COUNT(DISTINCT k) AS cd FROM t GROUP BY g",
            "CREATE VIEW glob AS SELECT COUNT(*) AS n, SUM(w) AS s FROM u",
            "CREATE VIEW j AS SELECT t.k AS k, t.v AS v, u.w AS w FROM t JOIN u ON t.k = u.k",
            "CREATE VIEW lj AS SELECT t.k AS k, t.v AS v, u.w AS w FROM t LEFT JOIN u ON t.k = u.k",
            "CREATE VIEW fj AS SELECT t.k AS k, t.v AS v, u.w AS w FROM t FULL OUTER JOIN u ON t.k = u.k",
            "CREATE VIEW un AS SELECT k FROM t UNION SELECT k FROM u",
        ]),
        new("scalar_filter", TU,
        [
            "CREATE VIEW sf AS SELECT k, v FROM t WHERE v > (SELECT COUNT(*) FROM u)",
            "CREATE VIEW sfc AS SELECT k, v FROM t WHERE v > (SELECT COUNT(*) FROM u WHERE u.k = t.k)",
        ]),
        // No equality links the subquery to the outer row: its pairs go through the grid exchange at W=2.
        new("pairs", TU,
        [
            "CREATE VIEW pc AS SELECT k, v, (SELECT COUNT(*) FROM u WHERE u.k < t.k) AS n FROM t",
        ]),
        new("windows", ["CREATE TABLE t (k INT NOT NULL, g INT NOT NULL, v DOUBLE NOT NULL)"],
        [
            "CREATE VIEW wagg AS SELECT k, g, SUM(v) OVER (PARTITION BY g ORDER BY k) AS rs FROM t",
            "CREATE VIEW woff AS SELECT k, g, LAG(v) OVER (PARTITION BY g ORDER BY k, v) AS prv, LEAD(v) OVER (PARTITION BY g ORDER BY k, v) AS nxt FROM t",
            "CREATE VIEW rnk AS SELECT k, g, RANK() OVER (PARTITION BY g ORDER BY v DESC, k) AS r FROM t",
            "CREATE VIEW grnk AS SELECT k, RANK() OVER (ORDER BY v DESC, k) AS r FROM t",
            "CREATE VIEW topk AS SELECT k, v FROM t ORDER BY v DESC, k LIMIT 3",
            "CREATE VIEW ptopk AS SELECT k, g, v FROM (SELECT k, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC, k) AS rn FROM t) AS ranked WHERE rn <= 2",
        ]),
        new("star", TU,
        [
            "CREATE VIEW star AS SELECT t.k AS k, u1.w AS w1, u2.w AS w2 FROM t LEFT JOIN u u1 ON t.k = u1.k LEFT JOIN u u2 ON t.g = u2.k",
            "CREATE VIEW bj AS SELECT t.k AS k, u.w AS w FROM t JOIN u ON t.k = u.k",
        ],
        Options: new CompileOptions
        {
            BroadcastMaxRows = 100,
            RelationRowCounts = new Dictionary<string, long>(StringComparer.Ordinal) { ["t"] = 10_000_000, ["u"] = 10 },
        }),
        new("joins", TU,
        [
            "CREATE VIEW j1 AS SELECT t.k AS k, t.v AS v, u.w AS w FROM t JOIN u ON t.k = u.k",
            "CREATE VIEW j2 AS SELECT t.k AS x, u.w AS w FROM t JOIN u ON t.k = u.k UNION ALL SELECT t2.g AS x, u.w AS w FROM t t2 JOIN u ON t2.g = u.k",
        ],
        Options: new CompileOptions { CoalesceJoinExchange = true }),
        new("shared", TU,
        [
            "CREATE VIEW j2 AS SELECT t.k AS x, u.w AS w FROM t JOIN u ON t.k = u.k UNION ALL SELECT t2.g AS x, u.w AS w FROM t t2 JOIN u ON t2.g = u.k",
        ],
        Options: new CompileOptions { ShareArrangements = true },
        Codecs: false),
        new("setops", TU,
        [
            "CREATE VIEW ex AS SELECT k FROM t EXCEPT SELECT k FROM u",
            "CREATE VIEW isect AS SELECT k FROM t INTERSECT SELECT k FROM u",
        ]),
        new("temporal", ["CREATE TABLE e (id INT NOT NULL, ts TIMESTAMP NOT NULL)"],
        [
            "CREATE VIEW recent AS SELECT id, ts FROM e WHERE ts > NOW() - INTERVAL '10' SECOND",
        ]),
        new("lateness", ["CREATE TABLE l (ts BIGINT NOT NULL LATENESS 10, x INT NOT NULL)"],
        [
            "CREATE VIEW lsum AS SELECT ts, SUM(x) AS s FROM l GROUP BY ts",

            // A view over error_view, which the late rows feed (LateErrorOperator).
            "CREATE VIEW lerr AS SELECT table_or_view_name, COUNT(*) AS n FROM error_view GROUP BY table_or_view_name",
        ]),
        new("recursive", ["CREATE TABLE edges (src INT NOT NULL, dst INT NOT NULL)"],
        [
            "CREATE VIEW reach AS WITH RECURSIVE r AS (SELECT src, dst FROM edges UNION ALL SELECT r.src, e.dst FROM r JOIN edges e ON r.dst = e.src) SELECT src, dst FROM r",
        ]),
    ];

    // The relational and window cases again in the other trace families.
    private static IEnumerable<Case> AllCases() =>
        Cases.Concat(Cases.Where(c => c.Name is "relational" or "windows" or "shared").SelectMany(c => new[]
        {
            c with { Name = c.Name + "/spine", Family = "spine" },
            c with { Name = c.Name + "/blocks", Family = "blocks" },
        })).Concat(Cases.Where(c => c.Name is "relational" or "pairs").Select(c => c with { Name = c.Name + "/spill", Family = "spill" }));

    public static TheoryData<string, int> Runs()
    {
        var data = new TheoryData<string, int>();
        foreach (var c in AllCases())
        {
            data.Add(c.Name, 1);
            data.Add(c.Name, 2);
        }

        return data;
    }

    private static Case Named(string name) => AllCases().Single(c => c.Name == name);

    // Blocks: traces held as blocks, frozen and cut tiny. Spill: blocks, and mid-step spilling at a few
    // rows, so a fault can land between spills (docs/design-bounded-memory.md).
    private static IDisposable Mode(Case c) => c.Family switch
    {
        "blocks" => TraceBlocksMode.Use(join: true, freezeEntries: 4, blockEntries: 2, window: true),
        "spill" => new Both(
            TraceBlocksMode.Use(join: true, freezeEntries: 4, blockEntries: 2, window: true),
            SpillSettings.UseStepSpill(rows: 4, forcedChunk: 4)),
        _ => TraceBlocksMode.Use(join: false),
    };

    private sealed class Both(IDisposable first, IDisposable second) : IDisposable
    {
        public void Dispose()
        {
            second.Dispose();
            first.Dispose();
        }
    }

    private static HashSet<string> ViewNames(Case c) =>
        new(c.Views.Select(v => v.Split(' ')[2]), StringComparer.Ordinal);

    private static CompileOptions Options(Case c) =>
        (c.Options ?? new CompileOptions()) with { TraceFamily = c.Family == "spine" ? TraceFamily.Spine : TraceFamily.Flat };

    private static CompiledProgram Serial(Case c) =>
        SqlProgram.Compile([.. c.Tables, .. c.Views], ViewNames(c), c.Codecs ? ArrowSqlSnapshotCodecs.Instance : null, Options(c));

    private static ParallelCompiledProgram? Parallel(Case c, int workers) =>
        SqlProgram.TryCompileParallel([.. c.Tables, .. c.Views], ViewNames(c), workers, out var p, c.Codecs ? ArrowSqlSnapshotCodecs.Instance : null, Options(c))
            ? p
            : null;

    // Seeded versions per table, one per batch: inserts and deletes of live rows, repeated rows.
    private static Dictionary<string, List<IReadOnlyList<(object?[] Row, long Weight)>>> Data(Case c, CompiledProgram schemaSource)
    {
        var rng = new Random(StableHash.Of(c.Name.Split('/')[0]));
        var data = new Dictionary<string, List<IReadOnlyList<(object?[] Row, long Weight)>>>(StringComparer.Ordinal);
        foreach (var (table, input) in schemaSource.Inputs.OrderBy(kv => kv.Key, StringComparer.Ordinal))
        {
            var live = new List<object?[]>();
            var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
            for (var b = 0; b < Batches; b++)
            {
                var version = new List<(object?[] Row, long Weight)>();
                for (var i = rng.Next(1, 6); i > 0; i--)
                {
                    if (live.Count > 0 && rng.Next(4) == 0)
                    {
                        var idx = rng.Next(live.Count);
                        version.Add((live[idx], -1));
                        live.RemoveAt(idx);
                        continue;
                    }

                    var row = live.Count > 0 && rng.Next(5) == 0
                        ? live[rng.Next(live.Count)]
                        : input.Schema.Columns.Select(col => Value(table, col, b, rng)).ToArray();
                    if (table == "edges")
                    {
                        row[1] = (int)row[0]! + 1 + rng.Next(3); // acyclic: the UNION ALL closure is finite
                    }

                    version.Add((row, 1));
                    live.Add(row);
                }

                versions.Add(version);
            }

            data[table] = versions;
        }

        return data;
    }

    private static object? Value(string table, SchemaColumn col, int batch, Random rng) => col.Type switch
    {
        SqlIntegerType => rng.Next(0, 5),
        SqlBigintType when table == "l" => (long)(batch * 10 + rng.Next(0, 25)),
        SqlBigintType => (long)rng.Next(0, 1000),
        SqlDoubleType => new[] { 0.5, 1.5, 2.5, 1.0, 1e16 }[rng.Next(5)],
        SqlTimestampType => new Timestamp(ClockAt - rng.Next(-5, 20) * Sec),
        _ => throw new NotSupportedException(col.Type.ToString()),
    };

    private sealed class ManualTime : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddTicks(ClockAt * 10);
    }

    private static string Render(Func<string, (ZSet<StructuralRow, Core.Algebra.Z64> View, int Columns)> view, IEnumerable<string> names) =>
        string.Join("\n", names.OrderBy(n => n, StringComparer.Ordinal).Select(n =>
        {
            var (z, columns) = view(n);
            return n + ": " + string.Join(", ", z.Select(kv => string.Join("|", Enumerable.Range(0, columns).Select(i => kv.Key[i] switch
            {
                null => "<null>",
                double d => d.ToString("R", System.Globalization.CultureInfo.InvariantCulture),
                var o => Convert.ToString(o, System.Globalization.CultureInfo.InvariantCulture),
            })) + "×" + kv.Value.Value).OrderBy(x => x, StringComparer.Ordinal));
        }));

    private sealed class Driver : IAsyncDisposable
    {
        private readonly Dictionary<string, List<IReadOnlyList<(object?[] Row, long Weight)>>> _data;
        private readonly Dictionary<string, List<IReadOnlyList<(object?[] Row, long Weight)>>> _visible;
        private int _batch;

        private Driver(ProgramRunner runner, Dictionary<string, List<IReadOnlyList<(object?[] Row, long Weight)>>> data,
            Dictionary<string, List<IReadOnlyList<(object?[] Row, long Weight)>>> visible, HashSet<string> views)
        {
            Runner = runner;
            _data = data;
            _visible = visible;
            Views = views;
        }

        public ProgramRunner Runner { get; }

        public HashSet<string> Views { get; }

        public static async Task<Driver> CreateAsync(Case c, int workers, string policy)
        {
            var serial = workers == 1 ? Serial(c) : null;
            var parallel = workers > 1 ? Parallel(c, workers) ?? throw new InvalidOperationException("does not shard") : null;
            var data = Data(c, serial ?? Serial(c));
            var visible = data.Keys.ToDictionary(k => k, _ => new List<IReadOnlyList<(object?[] Row, long Weight)>>(), StringComparer.Ordinal);
            var schemas = (serial ?? Serial(c)).Inputs.ToDictionary(kv => kv.Key, kv => kv.Value.Schema, StringComparer.Ordinal);
            var inputs = data.Keys.Select(t => (IInputConnector)new FakeInputConnector(t, schemas[t], visible[t])).ToList();
            var store = policy == "none" ? null : new SnapshotCheckpointStore(new InMemoryTableFileSystem());
            var checkpointPolicy = policy switch
            {
                "none" => null,
                "batch" => CheckpointPolicy.EveryBatch,
                _ => new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 2 },
            };
            var clock = new ProgramClock(new ManualTime());
            var runner = serial is not null
                ? await ProgramRunner.CreateAsync(serial, inputs, [], store, checkpointPolicy, clock)
                : await ProgramRunner.CreateAsync(parallel!, inputs, [], store, checkpointPolicy, clock);
            return new Driver(runner, data, visible, ViewNames(c));
        }

        public bool Done => _batch == Batches;

        /// <summary>Reveal the next batch's versions and run it.</summary>
        public async Task NextAsync()
        {
            foreach (var (table, versions) in _data)
            {
                _visible[table].Add(versions[_batch]);
            }

            _batch++;
            await Runner.RunBatchAsync();
        }

        public string Render() => StepFaultInjectionTests.Render(
            v => Runner.Program is { } p
                ? (p.Outputs[v].CurrentView, p.Outputs[v].Schema.Count)
                : (Runner.ParallelProgram!.Outputs[v].CurrentView, Runner.ParallelProgram!.Outputs[v].Schema.Count),
            Views);

        public IReadOnlyList<RootCircuit> Circuits() =>
            Runner.Program is { } p ? [p.Circuit] : Runner.ParallelProgram!.Circuit.Replicas;

        public ValueTask DisposeAsync()
        {
            Runner.ParallelProgram?.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    private static async Task<string> OracleAsync(Case c)
    {
        await using var d = await Driver.CreateAsync(c, 1, "none");
        while (!d.Done)
        {
            await d.NextAsync();
        }

        return d.Render();
    }

    private static string Strip(string name)
    {
        var tick = name.IndexOf('`');
        return tick >= 0 ? name[..tick] : name;
    }

    private static readonly string[] PolicyCycle = ["batch", "journal", "none"];

    /// <summary>
    /// For each operator kind in the case's circuit (its first instance), and at W&gt;1 for each
    /// exchange kind inside the exchange too: worker W−1 (or the serial circuit) throws in the first
    /// step of batch <see cref="FaultBatch"/>. The run must refuse the next batch, recover, finish,
    /// and equal the uninterrupted serial run. Checkpoint policies rotate over the kinds.
    /// </summary>
    [Theory]
    [MemberData(nameof(Runs))]
    public async Task FaultInEveryOperatorKind_RecoversToTheOracle(string name, int workers)
    {
        var c = Named(name);
        using var mode = Mode(c);
        if (workers > 1)
        {
            using var probe = Parallel(c, workers);
            if (probe is null)
            {
                return; // a serial-only program (recursion): the serial run covers it
            }
        }

        var oracle = await OracleAsync(c);
        IReadOnlyList<(int Op, string Kind, StepFaultPoint Point)> targets;
        await using (var shape = await Driver.CreateAsync(c, workers, "none"))
        {
            var ops = shape.Circuits()[0].Operators;
            var first = ops.Select((o, i) => (Kind: Strip(o.GetType().Name), Op: i)).GroupBy(x => x.Kind).Select(g => g.First()).ToList();
            targets = [.. first.Select(x => (x.Op, x.Kind, StepFaultPoint.BeforeOperator)),
                .. first.Where(x => workers > 1 && x.Kind.Contains("Exchange", StringComparison.Ordinal))
                    .Select(x => (x.Op, x.Kind, StepFaultPoint.InExchange))];
        }

        Assert.NotEmpty(targets);
        var k = 0;
        foreach (var (op, kind, point) in targets)
        {
            var policy = c.Codecs ? PolicyCycle[k++ % PolicyCycle.Length] : "none";
            var what = $"{name} W={workers} {kind} (op {op}, {point}, policy {policy})";
            await using var d = await Driver.CreateAsync(c, workers, policy);
            for (var b = 0; b < FaultBatch; b++)
            {
                await d.NextAsync();
            }

            var victim = d.Circuits()[^1];
            var fired = FailStopTests.FaultOnce(d.Runner.TickCount, op, only: x => ReferenceEquals(x, victim), point);
            var e = await Record.ExceptionAsync(d.NextAsync);
            StepFaults.Hook = null;
            Assert.True(fired(), $"{what}: the fault did not fire");
            Assert.True(e is not null && Root(e) is FailStopTests.InjectedFault, $"{what}: threw {e}");
            Assert.True(d.Runner.Poisoned, what);
            await Assert.ThrowsAsync<DbspPoisonedException>(async () => await d.Runner.RunBatchAsync());

            await d.Runner.RecoverAsync();
            await d.Runner.RunBatchAsync(); // the failed batch, again
            while (!d.Done)
            {
                await d.NextAsync();
            }

            Assert.True(oracle == d.Render(), $"{what}:\n--- got\n{d.Render()}\n--- oracle\n{oracle}");
        }
    }

    public static TheoryData<string, int> HangRuns()
    {
        var data = new TheoryData<string, int>();
        foreach (var c in AllCases())
        {
            data.Add(c.Name, 2);
            if (c.Name is "relational" or "windows")
            {
                data.Add(c.Name, 3);
            }
        }

        return data;
    }

    /// <summary>
    /// Hang detection (docs/design-robustness.md, Phase 3) at every exchange kind the case builds (its
    /// first instance; a global rank's exchanges are inside its operator): worker W−1 deadlocks (it leaves
    /// its step inside the exchange, its peers waiting there) and, separately, stalls (it blocks before the
    /// exchange operator, with a stall timeout on the test's clock). Each fails the batch with
    /// <see cref="DbspHangException"/>, recovers, and ends equal to the uninterrupted serial run; a stalled
    /// worker is abandoned, and exits once released. Checkpoint policies rotate.
    /// </summary>
    [Theory]
    [MemberData(nameof(HangRuns))]
    public async Task HangInEveryExchangeKind_IsDetected_ThenRecovers(string name, int workers)
    {
        var c = Named(name);
        using var mode = Mode(c);
        using (var probe = Parallel(c, workers))
        {
            if (probe is null)
            {
                return; // a serial-only program: nothing exchanges
            }
        }

        var oracle = await OracleAsync(c);
        List<(int Op, string Kind)> exchanges;
        await using (var shape = await Driver.CreateAsync(c, workers, "none"))
        {
            exchanges = shape.Circuits()[0].Operators
                .Select((o, i) => (Op: i, Kind: Strip(o.GetType().Name)))
                .Where(x => x.Kind.Contains("Exchange", StringComparison.Ordinal) || x.Kind == "RangeRankOp")
                .GroupBy(x => x.Kind).Select(g => g.First()).ToList();
        }

        if (exchanges.Count == 0)
        {
            return; // nothing rendezvous (a temporal filter shards and never exchanges)
        }

        var k = 0;
        foreach (var (op, kind) in exchanges)
        {
            foreach (var stall in new[] { false, true })
            {
                var policy = c.Codecs ? PolicyCycle[k++ % PolicyCycle.Length] : "none";
                var what = $"{name} W={workers} {kind} (op {op}, {(stall ? "stall" : "deadlock")}, policy {policy})";
                var abandonedBefore = ParallelCircuit.AbandonedWorkers;
                using var harness = new HangHarness();
                using var block = new HangHarness.Block();
                await using var d = await Driver.CreateAsync(c, workers, policy);
                for (var b = 0; b < FaultBatch; b++)
                {
                    await d.NextAsync();
                }

                Exception? e;
                if (stall)
                {
                    block.Arm(d.Runner.TickCount, op, workers - 1, StepFaultPoint.BeforeOperator);
                    HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(60);
                    var batch = Task.Run(d.NextAsync);
                    block.WaitEntered();
                    var circuit = d.Runner.ParallelProgram!.Circuit;
                    HangHarness.WaitForPeers(circuit, Enumerable.Range(0, workers - 1), what + ": the peers to wait");
                    harness.MoveClock();
                    e = await Record.ExceptionAsync(() => HangHarness.Bounded(batch));
                }
                else
                {
                    var fired = HangHarness.SkipOnce(d.Runner.TickCount, op, workers - 1, StepFaultPoint.InExchange);
                    e = await Record.ExceptionAsync(() => HangHarness.Bounded(d.NextAsync()));
                    Assert.True(fired(), $"{what}: the skip did not fire");
                }

                var hang = e is null ? null : Root(e) as DbspHangException;
                Assert.True(hang is not null, $"{what}: threw {e}");
                Assert.Equal(stall ? [workers - 1] : [], hang.Abandoned);
                Assert.True(d.Runner.Poisoned, what);
                StepFaults.Hook = null;

                await HangHarness.Bounded(d.Runner.RecoverAsync().AsTask());
                await d.Runner.RunBatchAsync(); // the failed batch, again
                while (!d.Done)
                {
                    await d.NextAsync();
                }

                Assert.True(oracle == d.Render(), $"{what}:\n--- got\n{d.Render()}\n--- oracle\n{oracle}");
                block.Release();
                HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore, what + ": the abandoned worker to exit");
            }
        }
    }

    public static TheoryData<string, int> DataErrors()
    {
        var data = new TheoryData<string, int>();
        foreach (var kind in new[] { "divide", "cast", "subquery" })
        {
            data.Add(kind, 1);
            if (kind != "subquery")
            {
                data.Add(kind, 2); // a scalar subquery does not shard
            }
        }

        return data;
    }

    /// <summary>
    /// A deterministic fault, a data error inside an expression (integer division by zero, a failed
    /// cast, a scalar subquery with two rows), fails its batch on every attempt: each recovery
    /// restores the last commit, the views equal the oracle there (nothing of the failed batch shows),
    /// and the batch fails again with the same error. Never a wrong answer, never an advance past it.
    /// What to do with the row instead is the data-error policy (Phase 3, a separate item).
    /// </summary>
    [Theory]
    [MemberData(nameof(DataErrors))]
    public async Task DataError_FailsTheSameWayOnEveryRecovery(string kind, int workers)
    {
        string[] sql =
        [
            "CREATE TABLE t (k INT NOT NULL, g INT NOT NULL, s VARCHAR NOT NULL)",
            "CREATE TABLE u (k INT NOT NULL, w BIGINT NOT NULL)",
            kind switch
            {
                "divide" => "CREATE VIEW q AS SELECT k, 100 / g AS r FROM t",
                "cast" => "CREATE VIEW q AS SELECT k, CAST(s AS INT) AS r FROM t",
                _ => "CREATE VIEW q AS SELECT k, (SELECT w FROM u WHERE u.k = 0) AS r FROM t",
            },
            "CREATE VIEW n AS SELECT COUNT(*) AS c FROM t",
        ];
        var views = new HashSet<string>(["q", "n"], StringComparer.Ordinal);
        object?[] Good(int i) => [i, i + 1, (i * 7).ToString(System.Globalization.CultureInfo.InvariantCulture)];
        object?[] bad = kind switch
        {
            "divide" => [9, 0, "1"],
            "cast" => [9, 1, "not a number"],
            _ => [9, 1, "1"],
        };
        var t = new List<IReadOnlyList<(object?[] Row, long Weight)>> { new[] { (Good(1), 1L) }, new[] { (Good(2), 1L) }, new[] { (Good(3), 1L), (bad, 1L) } };
        var u = new List<IReadOnlyList<(object?[] Row, long Weight)>>
        {
            new[] { (new object?[] { 0, 5L }, 1L) }, new[] { (new object?[] { 1, 6L }, 1L) },
            new[] { (new object?[] { kind == "subquery" ? 0 : 2, 7L }, 1L) },
        };

        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        ProgramRunner runner;
        var tVisible = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var uVisible = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var serial = SqlProgram.Compile(sql, views, ArrowSqlSnapshotCodecs.Instance);
        IInputConnector[] inputs = [new FakeInputConnector("t", serial.Inputs["t"].Schema, tVisible), new FakeInputConnector("u", serial.Inputs["u"].Schema, uVisible)];
        if (workers == 1)
        {
            runner = await ProgramRunner.CreateAsync(serial, inputs, [], store);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(sql, views, workers, out var parallel, ArrowSqlSnapshotCodecs.Instance));
            runner = await ProgramRunner.CreateAsync(parallel!, inputs, [], store);
        }

        try
        {
            for (var b = 0; b < 2; b++)
            {
                tVisible.Add(t[b]);
                uVisible.Add(u[b]);
                await runner.RunBatchAsync();
            }

            var committed = Render(runner, views);
            tVisible.Add(t[2]);
            uVisible.Add(u[2]);
            var first = Root(await Assert.ThrowsAnyAsync<Exception>(async () => await runner.RunBatchAsync()));
            Assert.True(runner.Poisoned);
            for (var attempt = 0; attempt < 2; attempt++)
            {
                Assert.Equal(4, await runner.RecoverAsync());
                Assert.Equal(committed, Render(runner, views));
                var again = Root(await Assert.ThrowsAnyAsync<Exception>(async () => await runner.RunBatchAsync()));
                Assert.Equal(first.GetType(), again.GetType());
                Assert.Equal(first.Message, again.Message);
            }
        }
        finally
        {
            runner.ParallelProgram?.Dispose();
        }
    }

    private static string Render(ProgramRunner r, HashSet<string> views) => Render(
        v => r.Program is { } p
            ? (p.Outputs[v].CurrentView, p.Outputs[v].Schema.Count)
            : (r.ParallelProgram!.Outputs[v].CurrentView, r.ParallelProgram!.Outputs[v].Schema.Count),
        views);

    private static Exception Root(Exception e) => e is AggregateException a ? Root(a.InnerExceptions[0]) : e;

    /// <summary>
    /// The harness must not quietly stop covering operator kinds. Every <see cref="IOperator"/> in
    /// Core is built by some case (serial or W=2) or is exempt with a reason.
    /// </summary>
    [Fact]
    public void CoverageGuard_EveryOperatorKindIsFaultedOrExempt()
    {
        var exempt = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["LinearAggregateOp"] = "typed single-query path only; the program path (what a runner drives) compiles structurally",
            ["PartitionedTopKOp"] = "the Legacy state arm of PartitionedTopKStateMode, off by default; its step and state are the compact op's",
            ["PartitionedTopKNarrowOp"] = "a narrowed variant the planner picks by shape, not selectable from SQL directly",
            ["FixpointOperator"] = "the naive fixpoint; the SQL compiler builds the semi-naive one (covered here), and the " +
                                   "naive one is built only by Core's own tests",
            ["DelayOp"] = "the z^-1 primitive; no SQL plan builds it (integration and differentiation are their own operators)",
        };

        var kinds = typeof(RootCircuit).Assembly.GetTypes()
            .Concat(typeof(SqlProgram).Assembly.GetTypes())
            .Where(t => t is { IsAbstract: false, IsInterface: false } && typeof(IOperator).IsAssignableFrom(t))
            .Select(t => Strip(t.Name))
            .ToHashSet(StringComparer.Ordinal);

        var covered = new HashSet<string>(StringComparer.Ordinal);
        foreach (var c in AllCases())
        {
            using var mode = Mode(c);
            covered.UnionWith(Serial(c).Circuit.Operators.Select(o => Strip(o.GetType().Name)));
            using var parallel = Parallel(c, 2);
            if (parallel is not null)
            {
                covered.UnionWith(parallel.Circuit.Replicas[0].Operators.Select(o => Strip(o.GetType().Name)));
            }
        }

        var uncovered = kinds.Where(n => !covered.Contains(n) && !exempt.ContainsKey(n)).OrderBy(n => n, StringComparer.Ordinal).ToList();
        Assert.True(
            uncovered.Count == 0,
            "these operator kinds are built by no fault-injection case and have no exemption — add a case, or an exemption with a reason:\n  "
            + string.Join("\n  ", uncovered) + "\n(covered: " + string.Join(", ", covered.OrderBy(x => x, StringComparer.Ordinal)) + ")");

        var stale = exempt.Keys.Where(k => !kinds.Contains(k) || covered.Contains(k)).ToList();
        Assert.True(stale.Count == 0, "these exemptions name no operator kind, or one a case now covers:\n  " + string.Join("\n  ", stale));
    }
}
