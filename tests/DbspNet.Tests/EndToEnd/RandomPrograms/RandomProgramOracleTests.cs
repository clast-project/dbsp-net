// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using DbspNet.Arrow;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// The oracles' own rules: what counts as an error every run agrees on, that the runner oracle
/// steps as the runner does, and that the in-memory sink checks what it decodes. A lax oracle
/// passes while the engine is wrong, so each rule has a test that fails with the rule undone.
/// </summary>
public sealed class RandomProgramOracleTests
{
    [Fact]
    public void AgreedError_IsOneRecognizedDataError_WithOneMessage()
    {
        var overflow = new OverflowException("The result does not fit NUMERIC(9,2).");
        Assert.Equal("OverflowException: The result does not fit NUMERIC(9,2).",
            ProgramOracle.AgreedError([overflow, new OverflowException(overflow.Message), new AggregateException(new OverflowException(overflow.Message))]));
        Assert.Equal("InputContractException: a scalar subquery returned more than one row (2)",
            ProgramOracle.AgreedError([new InputContractException("a scalar subquery returned more than one row (2)"), new InputContractException("a scalar subquery returned more than one row (2)")]));

        // A parallel step where two workers threw the same error (found by seed 48117826128, W=2).
        Assert.Equal("ArithmeticException: Function does not accept floating point Not-a-Number values.",
            ProgramOracle.AgreedError([
                new ArithmeticException("Function does not accept floating point Not-a-Number values."),
                new AggregateException(
                    new ArithmeticException("Function does not accept floating point Not-a-Number values."),
                    new ArithmeticException("Function does not accept floating point Not-a-Number values.")),
            ]));
        Assert.Null(ProgramOracle.AgreedError([overflow, new AggregateException(new OverflowException(overflow.Message), new InvalidCastException("x"))]));

        // An unrelated failure beside the expected one, two different errors, or a bug-class error
        // everywhere is not agreement.
        Assert.Null(ProgramOracle.AgreedError([overflow, CaughtNullReference()]));
        Assert.Null(ProgramOracle.AgreedError([overflow, new OverflowException("Arithmetic operation resulted in an overflow.")]));
        Assert.Null(ProgramOracle.AgreedError([overflow, new DivideByZeroException(overflow.Message)]));
        Assert.Null(ProgramOracle.AgreedError([new InvalidCastException("x"), new InvalidCastException("x")]));
    }

    private static Exception CaughtNullReference()
    {
        try
        {
            string? s = Environment.ProcessorCount < 0 ? "" : null;
            return new InvalidOperationException(s!.Length.ToString(System.Globalization.CultureInfo.InvariantCulture));
        }
        catch (NullReferenceException ex)
        {
            return ex;
        }
    }

    /// <summary>
    /// A version that makes a view fail and a later version in the same runner batch that removes
    /// the offending row: the runners fail on the first one's step, so the oracle must step version
    /// by version too, not evaluate the batch's final snapshot (which is fine).
    /// </summary>
    [Fact]
    public async Task RunnerOracle_StepsVersionByVersion_SoATransientErrorIsAgreed()
    {
        // The first runner batch takes ticks 0 and 1 together (the grouping is the seed's).
        var seed = Enumerable.Range(0, 100).First(s => new Random(s ^ 0x5bd1e995).Next(1, 4) >= 2);
        var family = TypeFamily.ByName("int");
        var sql = "SELECT k, CAST(y AS DECIMAL(9,2)) AS e FROM a";
        object?[] big = [1, 1, 1099511627776L, 0];
        var program = new RandomProgram(
            family,
            seed,
            Signed: false,
            [new ProgramView("v1", sql, sql)],
            [[new Push("a", [(big, 1)])], [new Push("a", [(big, -1)])]]);

        var outcome = await RunnerOracle.RunAsync(program, workers: 2);
        Assert.Null(outcome.Divergence);
        Assert.StartsWith("OverflowException:", outcome.AgreedError);
    }

    [Fact]
    public async Task MemorySink_RejectsACopyThatDecodesAsADifferentRow()
    {
        var schema = SqlProgram.Compile(["CREATE TABLE t (k INT)", "CREATE VIEW v AS SELECT k FROM t"], new HashSet<string> { "v" })
            .Outputs["v"].Schema;
        RecordBatch Batch(params object?[] cells) =>
            new(ArrowSchemaBridge.ToArrow(schema), [ArrowColumns.Build(schema[0].Type, cells)], cells.Length);

        var sink = new RunnerOracle.MemorySink("v");
        await sink.BindSchemaAsync(schema, default);
        await sink.ApplyChangesAsync(Batch(1, 1), ["key", "key"], [], 0, default);
        Assert.Equal(2, sink.Contents["(n1)"]);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await sink.ApplyChangesAsync(Batch(2), ["key"], [], 1, default));
    }

    // ---- Checkpoint chaos (docs/design-robustness.md, Phase 1) ----

    private static RandomProgram StatefulProgram(int ticks = 4)
    {
        var sql = "SELECT k, COUNT(*) AS n, SUM(x) AS s FROM a GROUP BY k";
        var stream = Enumerable.Range(0, ticks)
            .Select(t => (IReadOnlyList<Push>)[new Push("a", [(new object?[] { t % 2, t, t * 10L, 0 }, 1L), (new object?[] { 7, t, 1L, 1 }, 1L)])])
            .ToList();
        return new RandomProgram(TypeFamily.ByName("int"), 3, Signed: false, [new ProgramView("v1", sql, sql)], stream);
    }

    [Fact]
    public void Chaos_ARestoreThatLosesTheState_IsADivergence()
    {
        var program = StatefulProgram();
        var plan = new ChaosPlan(
            [new ChaosEvent(0, Runs: true, ChaosAction.Restore, 1)],
            [new ChaosEvent(1, Runs: false, ChaosAction.Reshard, 3)]);

        var ok = ProgramOracle.Run(program, workers: 2, plan);
        Assert.Null(ok.Divergence);
        Assert.Equal(2, ok.ChaosEvents);

        // The rule undone: a fresh engine that never restores. The comparison must notice, for the
        // serial engine and, on its own, for the parallel one.
        var lost = ProgramOracle.Run(program, workers: 2, plan with { Sabotage = ChaosSabotage.SkipRestore });
        Assert.Contains("tick 0, view v1: checkpointed serial program", lost.Divergence, StringComparison.Ordinal);

        var parallelOnly = new ChaosPlan([], plan.Parallel) { Sabotage = ChaosSabotage.SkipRestore };
        var lostParallel = ProgramOracle.Run(program, workers: 2, parallelOnly);
        Assert.Contains("tick 1, view v1: checkpointed parallel program W=2", lostParallel.Divergence, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true, "SkipRestore", "batch 0: an error in some runs only", "restarted at tick 0, the last commit was at tick")]
    [InlineData(false, "SkipRestore", "batch 0: an error in some runs only", "restarted at tick 0, the last commit was at tick")]
    [InlineData(true, "CorruptAfterRestart", "batch 1, view v1: checkpointed parallel runner W=2", "≠ serial runner")]
    [InlineData(false, "CorruptAfterRestart", "batch 1, view v1: checkpointed serial runner", "≠ serial runner")]
    public async Task Chaos_ABrokenRunnerRestart_IsADivergence(bool parallel, string sabotageName, string where, string what)
    {
        // Six ticks; the seed's batching gives at least two batches, so an event after batch 0 has a
        // batch after it. Snapshot every batch, so the restart restores state rather than replaying.
        var sabotage = Enum.Parse<ChaosSabotage>(sabotageName);
        var program = StatefulProgram(ticks: 6);
        ChaosPlan Plan(int batches, ChaosSabotage s)
        {
            Assert.True(batches >= 2, $"{batches} batches");
            IReadOnlyList<ChaosEvent> events = [new ChaosEvent(0, Runs: true, parallel ? ChaosAction.Reshard : ChaosAction.Restore, parallel ? 3 : 1)];
            return new ChaosPlan(parallel ? [] : events, parallel ? events : [])
            {
                Policies = [new RunnerPolicy(false, null), new RunnerPolicy(false, null)],
                Sabotage = s,
            };
        }

        var ok = await RunnerOracle.RunAsync(program, workers: 2, chaos: true, planForTest: b => Plan(b, ChaosSabotage.None));
        Assert.Null(ok.Divergence);
        Assert.Equal(1, ok.ChaosEvents);

        var broken = await RunnerOracle.RunAsync(program, workers: 2, chaos: true, planForTest: b => Plan(b, sabotage));
        Assert.True(
            broken.Divergence?.Contains(where, StringComparison.Ordinal) == true && broken.Divergence.Contains(what, StringComparison.Ordinal),
            broken.Divergence ?? "no divergence");
    }

    [Fact]
    public void ChaosRefusal_IsOnlyTheIntervalStateCompile()
    {
        // The INTERVAL-in-state refusal is counted, not failed (found by seed 48200000214).
        var sql = "SELECT k, y - CAST(x AS TIMESTAMP) AS g, COUNT(*) AS c FROM a GROUP BY k, y - CAST(x AS TIMESTAMP)";
        var program = new RandomProgram(
            TypeFamily.ByName("temporal"), 1, Signed: false, [new ProgramView("v1", sql, sql)],
            [[new Push("a", [(new object?[] { 1, DbspNet.Sql.TypeSystem.Date32.Parse("2024-01-01"), DbspNet.Sql.TypeSystem.Timestamp.Parse("2024-01-02 03:00:00"), 0 }, 1L)])]]);
        var o = ProgramOracle.Run(program, 2, ChaosPlan.ForEngines(program, 2));
        Assert.Null(o.Divergence);
        Assert.Contains(CheckpointRefusal.IntervalState, o.Refused);

        Assert.True(CheckpointRefusal.IsIntervalState(new NotSupportedException("no Arrow mapping for SQL type INTERVAL DAY TO SECOND")));
        Assert.False(CheckpointRefusal.IsIntervalState(new NotSupportedException("no Arrow mapping for SQL type DECIMAL(40,2)")));
        Assert.False(CheckpointRefusal.IsIntervalState(new InvalidOperationException("no Arrow mapping for SQL type INTERVAL DAY TO SECOND")));
    }

    [Fact]
    public void ChaosPlan_IsAFunctionOfTheSeed_AndCoversEveryKindOfEvent()
    {
        var family = TypeFamily.ByName("decimal");
        var kinds = new HashSet<string>(StringComparer.Ordinal);
        for (var seed = 0L; seed < 400; seed++)
        {
            var program = RandomProgram.Generate(family, seed, signed: false);
            var workers = RandomProgramTests.Workers(seed);
            var plan = ChaosPlan.ForEngines(program, workers);
            Assert.Equal(plan.ToString(), ChaosPlan.ForEngines(RandomProgram.Generate(family, seed, signed: false), workers).ToString());
            var runner = ChaosPlan.ForRunners(program, 6, workers);
            Assert.Equal(runner.ToString(), ChaosPlan.ForRunners(program, 6, workers).ToString());

            Check(plan.Serial, program.Ticks.Count, 1, runnerPlan: false);
            Check(plan.Parallel, program.Ticks.Count, workers, runnerPlan: false);
            Check(runner.Serial, 5, 1, runnerPlan: true);
            Check(runner.Parallel, 5, workers, runnerPlan: true);
            Assert.All(plan.Serial.Concat(plan.Parallel), e => Assert.True(e.Commit));
            foreach (var p in runner.Policies)
            {
                kinds.Add("policy " + p);
            }
        }

        // Both layouts, both actions, crashes before and after the commit, and the three policy shapes.
        foreach (var expected in new[] { "runs", "stream", "Restore", "Reshard", "commit", "uncommitted", "serial", "parallel" })
        {
            Assert.Contains(expected, kinds);
        }

        Assert.Contains(kinds, k => k == "policy snapshot every batch");
        Assert.Contains(kinds, k => k.StartsWith("policy journal, snapshot every", StringComparison.Ordinal));
        Assert.Contains(kinds, k => k == "policy journal only");

        void Check(IReadOnlyList<ChaosEvent> events, int points, int workers, bool runnerPlan)
        {
            Assert.InRange(events.Count, points == 0 ? 0 : 1, 2);
            var w = workers;
            for (var i = 0; i < events.Count; i++)
            {
                var e = events[i];
                Assert.InRange(e.At, 0, points - 1);
                Assert.True(i == 0 || e.At > events[i - 1].At);
                if (e.Action == ChaosAction.Reshard)
                {
                    Assert.True(workers > 1, "a serial engine re-sharded");
                    Assert.NotEqual(w, e.Workers);
                    Assert.InRange(e.Workers, 2, 5);
                }
                else
                {
                    Assert.Equal(w, e.Workers);
                }

                w = e.Workers;
                kinds.Add(e.Runs ? "runs" : "stream");
                kinds.Add(e.Action.ToString());
                kinds.Add(workers > 1 ? "parallel" : "serial");
                if (runnerPlan)
                {
                    kinds.Add(e.Commit ? "commit" : "uncommitted");
                }
            }
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ChaosCheckpoint_IsWrittenInTheEventsLayout(bool runs)
    {
        var program = StatefulProgram();
        var statements = program.Statements.ToList();
        var views = new HashSet<string>(["v1"], StringComparer.Ordinal);
        using var engine = new CheckpointedSerialEngine(statements, views, [new ChaosEvent(1, runs, ChaosAction.Restore, 1)]);
        foreach (var tick in program.Ticks)
        {
            foreach (var push in tick)
            {
                engine.Push(push.Table, push.Changes);
            }

            engine.Step();
        }

        Assert.Equal(1, engine.Executed);
        var runFiles = 0;
        await foreach (var _ in engine.FileSystem.ListAsync(DbspNet.Persistence.Runs.RunSweep.RunsPrefix))
        {
            runFiles++;
        }

        Assert.True(runs ? runFiles > 0 : runFiles == 0, $"{runFiles} run files after a checkpoint in the {(runs ? "run" : "stream")} layout");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ChaosReshard_IsWrittenInTheEventsLayout(bool runs)
    {
        // The re-shard rewrites the checkpoint, and the rewrite takes its layout from StateLayout too,
        // so a stream event must stay stream through the rewrite whatever the environment's default
        // (PR #27 review: the rewrite ran outside the event's layout scope).
        var program = StatefulProgram();
        var views = new HashSet<string>(["v1"], StringComparer.Ordinal);
        using var engine = CheckpointedParallelEngine.TryCreate(
            program.Statements.ToList(), views, 2, [new ChaosEvent(0, runs, ChaosAction.Reshard, 3)])!;
        using (DbspNet.Persistence.Runs.StateLayout.Use(!runs))
        {
            foreach (var tick in program.Ticks)
            {
                foreach (var push in tick)
                {
                    engine.Push(push.Table, push.Changes);
                }

                engine.Step();
            }
        }

        Assert.Equal(1, engine.Executed);
        Assert.Equal(3, engine.Workers);
        var runFiles = 0;
        await foreach (var _ in engine.FileSystem.ListAsync(DbspNet.Persistence.Runs.RunSweep.RunsPrefix))
        {
            runFiles++;
        }

        Assert.True(runs ? runFiles > 0 : runFiles == 0, $"{runFiles} run files after a re-shard in the {(runs ? "run" : "stream")} layout");
    }

    /// <summary>
    /// A runner that crashed before committing batch 0 must redo batch 0 on its own, as the
    /// uninterrupted runner drained it, before it sees batch 1's versions. Drained together, round
    /// robin, the versions a+, a- (batch 0) and b+ (batch 1) run as a+, b+, a-: the join then meets a
    /// row pair that never coexisted, and its division by zero fails that runner only (PR #27 review).
    /// </summary>
    [Fact]
    public async Task Chaos_ARunnerBehindRedoesItsBatchAlone_BeforeTheNextBatchArrives()
    {
        var family = TypeFamily.ByName("int");
        var sql = "SELECT a.k, a.y / (b.w - a.z) AS e FROM a JOIN b ON a.k = b.k";
        object?[] row = [1, 1, 5L, 3];
        var program = new RandomProgram(
            family,
            Enumerable.Range(0, 100).First(s => new Random(s ^ 0x5bd1e995).Next(1, 4) == 2),
            Signed: false,
            [new ProgramView("v1", sql, sql)],
            [[new Push("a", [(row, 1L)])], [new Push("a", [(row, -1L)])], [new Push("b", [(new object?[] { 1, 1, 3 }, 1L)])]]);
        var plan = new ChaosPlan([new ChaosEvent(0, Runs: true, ChaosAction.Restore, 1, Commit: false)], [])
        {
            Policies = [new RunnerPolicy(false, null), new RunnerPolicy(false, null)],
        };

        var o = await RunnerOracle.RunAsync(program, workers: 2, chaos: true, planForTest: batches =>
        {
            Assert.Equal(2, batches);
            return plan;
        });
        Assert.Null(o.Divergence);
        Assert.Null(o.AgreedError);
        Assert.Equal(1, o.ChaosEvents);
    }

    [Fact]
    public async Task RunnerChaos_FailureMessagePlan_IsThePlanTheRunUsed()
    {
        // A runner-chaos failure prints RunnerOracle.PlanFor; the run must have used exactly that plan
        // (the same batch partition, seed and worker count). PR #27 review round 2.
        var family = TypeFamily.ByName("varchar");
        var compared = 0;
        for (var seed = 1L; seed <= 40; seed++)
        {
            var program = RandomProgram.Generate(family, seed, signed: false);
            var workers = RandomProgramTests.Workers(seed);
            var o = await RunnerOracle.RunAsync(program, workers, chaos: true);
            Assert.Null(o.Divergence);
            if (o.Plan is null)
            {
                continue; // refused before a plan was drawn (no parallel compile, INTERVAL view)
            }

            Assert.Equal(RunnerOracle.PlanFor(program, workers).ToString(), o.Plan.ToString());
            compared++;
        }

        Assert.True(compared >= 30, $"{compared} plans compared");
    }

    [Fact]
    public void ChaosReshard_MovesTheEngineToTheEventsWorkerCount()
    {
        var program = StatefulProgram();
        var statements = program.Statements.ToList();
        var views = new HashSet<string>(["v1"], StringComparer.Ordinal);
        using var engine = CheckpointedParallelEngine.TryCreate(
            statements, views, 2, [new ChaosEvent(0, true, ChaosAction.Reshard, 5), new ChaosEvent(2, false, ChaosAction.Reshard, 3)])!;
        var workers = new List<int>();
        foreach (var tick in program.Ticks)
        {
            foreach (var push in tick)
            {
                engine.Push(push.Table, push.Changes);
            }

            engine.Step();
            workers.Add(engine.Workers);
        }

        Assert.Equal([5, 5, 3, 3], workers);
        Assert.Equal(2, engine.Executed);
    }

    // ---- The DuckDB reference oracle (docs/design-robustness.md, Phase 1, oracle 3) ----

    private static Clast.DatabaseDecimal.Values.Decimal128 Dec(string text, int precision, int scale) =>
        Clast.DatabaseDecimal.Text.DecimalText.ParseDecimal128(text.AsSpan(), Clast.DatabaseDecimal.DecimalType.Numeric(precision, scale));

    private static RandomProgram Reference(string family, string sql, params object?[][] rows) =>
        new(TypeFamily.ByName(family), 0, Signed: false, [new ProgramView("v1", sql, sql)], [[new Push("a", [.. rows.Select(r => (r, 1L))])]]);

    /// <summary>The comparison diverges, or cannot run (DuckDB refuses the translated DDL).</summary>
    private static bool Diverges(RandomProgram program, DuckDbDialect dialect)
    {
        try
        {
            return DuckDbReference.Run(program, dialect: dialect).Diverged;
        }
        catch (DuckDB.NET.Data.DuckDBException)
        {
            return true;
        }
    }

    /// <summary>A program each dialect entry is needed for: it agrees with the entry and diverges without it.</summary>
    private static readonly Dictionary<string, RandomProgram> EntryPrograms = new(StringComparer.Ordinal)
    {
        ["append-only"] = Reference("int", "SELECT k, x FROM a", [1, 2, 3L, 0]),
        ["regexp-like"] = Reference("varchar", "SELECT k FROM a WHERE REGEXP_LIKE(x, '^[ab]')", [1, "ab", "b", 0], [2, "c", "b", 0]),
        ["similar-to"] = Reference("varchar", "SELECT k FROM a WHERE x SIMILAR TO '(a|b)%'", [1, "ab", "b", 0]),
        ["integer-division"] = Reference("int", "SELECT k, x / NULLIF(z, 0) AS e FROM a", [1, 7, 0L, 2]),
        ["boolean-text"] = Reference("boolean", "SELECT k, CAST(x AS VARCHAR) AS e FROM a", [1, true, false, 0]),
        ["decimal-avg"] = Reference("decimal", "SELECT k, AVG(x) AS m FROM a GROUP BY k", [1, Dec("1.00", 9, 2), Dec("1", 12, 4), 0], [1, Dec("2.00", 9, 2), Dec("1", 12, 4), 0]),
        ["decimal-division"] = Reference("decimal", "SELECT k, x / NULLIF(y, 0) AS e FROM a", [1, Dec("1.00", 9, 2), Dec("3", 12, 4), 0]),
        ["double-text"] = Reference("double", "SELECT k, CAST(x AS VARCHAR) AS e FROM a", [1, 1e300, 0.0, 0]),
        ["double-sign"] = Reference("double", "SELECT k, SIGN(x) AS g FROM a", [1, double.NaN, 0.0, 0], [2, -1.5, 0.0, 0]),
        ["double-division-zero"] = Reference("double", "SELECT k, y / x AS e FROM a", [1, -0.0, 0.5, 0]),
        ["decimal-multiply-int64"] = Reference("decimal", "SELECT k, x * y AS g FROM a", [1, Dec("1234567.89", 9, 2), Dec("12345678.1234", 12, 4), 0]),
        ["decimal-sum-type"] = Reference("decimal", "SELECT k, SUM(y) AS s FROM a GROUP BY k", [1, Dec("1.00", 9, 2), Dec("99999999.9999", 12, 4), 0], [1, Dec("2.00", 9, 2), Dec("99999999.9999", 12, 4), 0]),
        ["null-order"] = Reference("int", "SELECT k, x FROM a ORDER BY x DESC LIMIT 1", [1, null, 0L, 0], [2, 5, 0L, 0]),
    };

    public static TheoryData<string> DialectEntries() => [.. EntryPrograms.Keys];

    [Theory]
    [MemberData(nameof(DialectEntries))]
    public void Reference_EveryDialectEntry_IsNeeded(string id)
    {
        var program = EntryPrograms[id];
        var divergence = DuckDbReference.Run(program).Divergence;
        Assert.True(divergence is null, divergence);
        Assert.False(Diverges(program, DuckDbDialect.Default));
        Assert.True(Diverges(program, DuckDbDialect.Default.Without(id)));
    }

    /// <summary>
    /// The reference must not be DuckDB 1.5.6, whose filter pushdown dropped every row of
    /// <c>WHERE x IS NOT TRUE OR x IS TRUE</c> when x was NULL in every row (nightly random-programs on
    /// #29, seed 48358842543). Such a predicate is TRUE for NULL. DuckDB 2.0.1 answers it.
    /// </summary>
    [Fact]
    public void Reference_KeepsANullRow_ThatIsNotTrueOrIsTrueAccepts()
    {
        using var c = new DuckDB.NET.Data.DuckDBConnection("DataSource=:memory:");
        c.Open();
        foreach (var sql in new[] { "CREATE TABLE a (k INT, x BOOLEAN)", "INSERT INTO a VALUES (1, NULL)" })
        {
            using var cmd = c.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }

        foreach (var where in new[] { "x IS NOT TRUE OR x IS TRUE", "x IS NOT FALSE OR x IS FALSE" })
        {
            using var q = c.CreateCommand();
            q.CommandText = $"SELECT COUNT(*) FROM a WHERE {where}";
            Assert.Equal(1L, Convert.ToInt64(q.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture));
        }
    }

    /// <summary>The random programs' join filters put each predicate in parentheses, which stay outside
    /// the rewritten call.</summary>
    [Fact]
    public void Reference_SimilarTo_InParentheses_IsRewritten()
    {
        var program = Reference("varchar", "SELECT a.k FROM a WHERE (a.x SIMILAR TO '(a|b)%') AND (a.k = 1)", [1, "ab", "b", 0]);
        Assert.Null(DuckDbReference.Run(program).Divergence);
    }

    /// <summary>REGEXP_REPLACE without the 'g' flag replaces the first match, ours and DuckDB's alike
    /// (PostgreSQL's rule), so the comparison takes it untranslated. Feldera replaces every match: an
    /// open question in docs/design-robustness.md.</summary>
    [Fact]
    public void Reference_RegexpReplace_ReplacesTheFirstMatch_AsDuckDbDoes()
    {
        var o = DuckDbReference.Run(Reference("varchar", "SELECT k, REGEXP_REPLACE(x, 'a', 'Q') AS e FROM a", [1, "a%a", "b", 0]));
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.Equal(1, o.Compared);
    }

    /// <summary>An error-only difference excuses one side's failure, not the view: with nothing failing,
    /// the view is compared.</summary>
    [Theory]
    [InlineData("decimal", "SELECT k, x * y AS g FROM a")]
    public void Reference_AnErrorOnlyDifference_StillComparesTheView(string family, string sql)
    {
        object?[] row = [1, Dec("1.50", 9, 2), Dec("2.0001", 12, 4), 0];
        var o = DuckDbReference.Run(Reference(family, sql, row));
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.Equal(1, o.Compared);
        Assert.Empty(o.Excluded);
    }

    /// <summary>Every entry has a program above, except the thread count, which changes no result.</summary>
    [Fact]
    public void Reference_EveryDialectEntry_IsChecked()
    {
        var checkedIds = EntryPrograms.Keys.Append("threads");
        Assert.Equal(DuckDbDialect.Default.Ids.Order(StringComparer.Ordinal), checkedIds.Order(StringComparer.Ordinal));
    }

    [Fact]
    public void Reference_ExactNumerics_CompareByValue()
    {
        var bigint = new SqlBigintType(true);
        Assert.Equal(DuckDbReference.OurKey(5L, bigint), DuckDbReference.DuckValueKey(new System.Numerics.BigInteger(5), "HugeInt", bigint));
        Assert.Equal(DuckDbReference.OurKey(-7L, bigint), DuckDbReference.DuckValueKey((Int128)(-7), "HugeInt", bigint)); // the 2.0 client
        Assert.Equal(DuckDbReference.OurKey(7L, bigint), DuckDbReference.DuckValueKey((UInt128)7, "UHugeInt", bigint));
        Assert.Equal(DuckDbReference.OurKey(5, new SqlIntegerType(true)), DuckDbReference.DuckValueKey((sbyte)5, "TinyInt", bigint));
        var d92 = new SqlDecimalType(9, 2, true);
        Assert.Equal(DuckDbReference.OurKey(Dec("1.25", 9, 2), d92), DuckDbReference.DuckValueKey(1.2500m, "Decimal", d92));
        Assert.Equal(DuckDbReference.OurKey(Dec("-3.00", 9, 2), d92), DuckDbReference.DuckValueKey(-3L, "BigInt", d92));
        Assert.NotEqual(DuckDbReference.OurKey(Dec("1.25", 9, 2), d92), DuckDbReference.DuckValueKey(1.26m, "Decimal", d92));

        // A DOUBLE is not an exact numeric.
        Assert.NotEqual(DuckDbReference.OurKey(1.0, new SqlDoubleType(true)), DuckDbReference.DuckValueKey(1m, "Decimal", d92));
    }

    [Fact]
    public void Reference_ATimestampAtMidnight_IsADate_OnlyForADateColumn()
    {
        var date = new SqlDateType(true);
        var stamp = new SqlTimestampType(true);
        Assert.Equal(DuckDbReference.OurKey(Date32.Parse("2023-01-31"), date),
            DuckDbReference.DuckValueKey(new DateTime(2023, 1, 31), "Timestamp", date));
        Assert.NotEqual(DuckDbReference.OurKey(Date32.Parse("2023-01-31"), date),
            DuckDbReference.DuckValueKey(new DateTime(2023, 1, 31, 1, 0, 0), "Timestamp", date));
        Assert.Equal(DuckDbReference.OurKey(Timestamp.Parse("2023-01-31 00:00:00"), stamp),
            DuckDbReference.DuckValueKey(new DateTime(2023, 1, 31), "Timestamp", stamp));
    }

    /// <summary>A DuckDB INTERVAL keeps days apart from microseconds; ours folds them in.</summary>
    [Fact]
    public void Reference_IntervalDays_FoldIntoMicroseconds()
    {
        var program = Reference("temporal", "SELECT k, y - CAST(x AS TIMESTAMP) AS d FROM a",
            [1, Date32.Parse("2023-01-01"), Timestamp.Parse("2023-01-03 04:05:06"), 0]);
        var o = DuckDbReference.Run(program);
        Assert.Null(o.Divergence);
        Assert.Equal(1, o.Compared);
    }

    [Fact]
    public void Reference_OneSideFailingAlone_IsADivergence()
    {
        var ok = Reference("int", "SELECT k, x FROM a", [1, 2, 3L, 0]);
        var ours = DuckDbReference.Run(ok, ours: _ => throw new OverflowException("injected"));
        Assert.Contains("the batch oracle failed and DuckDB did not", ours.Divergence, StringComparison.Ordinal);

        var overflow = Reference("int", "SELECT k, x * 2 AS e FROM a", [1, int.MaxValue, 0L, 0]);
        var both = DuckDbReference.Run(overflow);
        Assert.Null(both.Divergence);
        Assert.Equal(1, both.BothFailed);

        var duck = DuckDbReference.Run(overflow, ours: _ => ZSet<StructuralRow, Z64>.Empty);
        Assert.Contains("DuckDB failed and the batch oracle did not", duck.Divergence, StringComparison.Ordinal);
    }

    /// <summary>DuckDB prunes a column the second view does not read, so it may never evaluate what
    /// failed: a view over a view both failed on is counted, not compared.</summary>
    [Fact]
    public void Reference_AViewOverAFailedView_IsNotCompared()
    {
        var v1 = "SELECT k, x * 2 AS e FROM a";
        var v2 = "SELECT k FROM v1";
        var program = new RandomProgram(TypeFamily.ByName("int"), 0, Signed: false,
            [new ProgramView("v1", v1, v1), new ProgramView("v2", v2, $"WITH v1 AS ({v1}) {v2}")],
            [[new Push("a", [([1, int.MaxValue, 0L, 0], 1L)])]]);
        var o = DuckDbReference.Run(program);
        Assert.Null(o.Divergence);
        Assert.Equal((1, 1, 0), (o.BothFailed, o.OverFailed, o.Compared));
    }

    [Fact]
    public void Reference_ANegativeFinalWeight_SkipsTheProgram()
    {
        var sql = "SELECT k, x FROM a";
        var program = new RandomProgram(TypeFamily.ByName("int"), 0, Signed: true, [new ProgramView("v1", sql, sql)],
            [[new Push("a", [([1, 2, 3L, 0], -1L)])]]);
        var o = DuckDbReference.Run(program);
        Assert.Null(o.Divergence);
        Assert.NotNull(o.Skipped);
        Assert.Equal(0, o.Compared);
    }

    /// <summary>A row of weight 2 is loaded twice, and the comparison sees the multiplicity.</summary>
    [Fact]
    public void Reference_LoadsABag_AndComparesMultiplicities()
    {
        var sql = "SELECT k, x FROM a";
        var program = new RandomProgram(TypeFamily.ByName("int"), 0, Signed: false, [new ProgramView("v1", sql, sql)],
            [[new Push("a", [([1, 2, 3L, 0], 2L)])]]);
        var o = DuckDbReference.Run(program);
        Assert.Null(o.Divergence);
        Assert.Equal(1, o.Compared);

        var once = DuckDbReference.Run(program, ours: _ => ZSet.Singleton(new StructuralRow([1, 2]), new Z64(1)));
        Assert.Contains("expected x1, got x2", once.Divergence, StringComparison.Ordinal);
    }
}
