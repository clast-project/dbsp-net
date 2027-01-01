// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Reflection;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A filter and projection over a scalar subquery's join run inside the join (<see cref="FilteredScalarJoinOp"/>,
/// issue #165). Answers are computed here from the raw rows, tick by tick, over random tables with NULLs, scalars
/// that become empty, deletes and re-inserts, and predicates that raise.
/// </summary>
public class ScalarFilterFoldTests
{
    public sealed record Outer(long Id, long? K, long? Amt);

    public sealed record Inner(long Id, long? K, long? Qty);

    /// <summary>One query and its answer: the value shown for an outer row that passes, else no value. Throws
    /// where SQL raises.</summary>
    private sealed record Case(
        string Sql, Func<Outer, IReadOnlyList<Inner>, (bool Passes, long? Shown)> Answer, bool Raises = false, bool KeysMatch = false,
        bool HasUnaskedKeys = false);

    private static long? Sum(IEnumerable<Inner> rows)
    {
        var values = rows.Where(r => r.Qty is not null).Select(r => r.Qty!.Value).ToList();
        return values.Count == 0 ? null : values.Sum();
    }

    private static IEnumerable<Inner> Matching(Outer o, IReadOnlyList<Inner> i) => i.Where(r => r.K is not null && r.K == o.K);

    private const string From = "SELECT o.id, o.amt FROM o WHERE ";

    private static long? Max(Outer o, IReadOnlyList<Inner> i) => Matching(o, i).Max(r => r.Qty);

    private static Case Filter(
        string where, Func<Outer, IReadOnlyList<Inner>, bool> passes, bool raises = false, bool keysMatch = false, bool unasked = false) =>
        new(From + where, (o, i) => (passes(o, i), o.Amt), raises, keysMatch, unasked);

    private static readonly Dictionary<string, Case> Cases = new(StringComparer.Ordinal)
    {
        ["gt"] = Filter("o.amt * 3 > (SELECT SUM(i.qty) FROM i)", (o, i) => o.Amt * 3 > Sum(i)),
        ["lt_flipped"] = Filter("(SELECT SUM(i.qty) FROM i) >= o.amt", (o, i) => Sum(i) >= o.Amt),
        ["between_one"] = new(
            "SELECT x.id, x.amt FROM (SELECT o.id, o.amt, (SELECT SUM(i.qty) FROM i) AS s FROM o) x WHERE x.amt BETWEEN x.s - 1 AND x.s + 1",
            (o, i) => (o.Amt >= Sum(i) - 1 && o.Amt <= Sum(i) + 1, o.Amt)),
        ["eq"] = Filter("o.amt = (SELECT MAX(i.qty) FROM i)", (o, i) => o.Amt is { } a && a == i.Max(r => r.Qty)),
        ["no_row"] = Filter("o.amt > (SELECT SUM(i.qty) FROM i HAVING COUNT(*) > 2)", (o, i) => i.Count > 2 && o.Amt > Sum(i)),
        ["is_null"] = Filter("(SELECT SUM(i.qty) FROM i) IS NULL OR o.amt > (SELECT SUM(i.qty) FROM i)", (o, i) => Sum(i) is null || o.Amt > Sum(i)),
        ["or"] = Filter("o.amt + (SELECT SUM(i.qty) FROM i) > 3 OR o.k = 1", (o, i) => o.Amt + Sum(i) > 3 || o.K == 1),
        ["and"] = Filter("o.k = 1 AND o.amt > (SELECT SUM(i.qty) FROM i)", (o, i) => o.K == 1 && o.Amt > Sum(i)),
        ["between_two"] = Filter(
            "o.amt >= (SELECT MIN(i.qty) FROM i) AND o.amt <= (SELECT MAX(i.qty) FROM i)", (o, i) => o.Amt >= i.Min(r => r.Qty) && o.Amt <= i.Max(r => r.Qty)),
        ["corr"] = Filter("o.amt * 2 > (SELECT SUM(i.qty) FROM i WHERE i.k = o.k)", (o, i) => o.Amt * 2 > Sum(Matching(o, i))),
        ["corr_count"] = Filter("o.amt > (SELECT COUNT(*) FROM i WHERE i.k = o.k)", (o, i) => o.Amt > Matching(o, i).LongCount()),
        ["corr_and_not"] = Filter(
            "o.amt > (SELECT COUNT(*) FROM i WHERE i.k = o.k) AND o.amt < (SELECT SUM(i.qty) FROM i)",
            (o, i) => o.Amt > Matching(o, i).LongCount() && o.Amt < Sum(i)),

        // Predicates on outer columns alone run below the join (PlanOptimizer.PushFilterPastScalarJoin).
        ["outer_or"] = Filter(
            "(o.k = 1 OR o.amt IS NULL OR o.id IN (3, 5)) AND COALESCE(o.amt, 1) > (SELECT SUM(i.qty) FROM i)",
            (o, i) => (o.K == 1 || o.Amt is null || o.Id is 3 or 5) && (o.Amt ?? 1) > Sum(i)),
        ["outer_corr"] = Filter(
            "o.k <> 1 AND o.amt > (SELECT COUNT(*) FROM i WHERE i.k = o.k) AND o.amt < 5",
            (o, i) => o.K is not null and not 1 && o.Amt > Matching(o, i).LongCount() && o.Amt < 5),
        ["outer_null_key"] = Filter(
            "o.k IS NULL AND o.amt > (SELECT COUNT(*) FROM i WHERE i.k = o.k)", (o, i) => o.K is null && o.Amt > 0),
        ["outer_two_scalars"] = Filter(
            "o.amt < 5 AND o.amt > (SELECT COUNT(*) FROM i WHERE i.k = o.k) AND o.amt < (SELECT SUM(i.qty) FROM i)",
            (o, i) => o.Amt < 5 && o.Amt > Matching(o, i).LongCount() && o.Amt < Sum(i)),

        // No filter is left above the join.
        ["outer_only"] = new(
            "SELECT x.id, x.amt FROM (SELECT o.id, o.k, o.amt, (SELECT SUM(i.qty) FROM i) AS s FROM o) x WHERE x.k = 1", (o, _) => (o.K == 1, o.Amt)),
        ["outer_only_corr"] = new(
            "SELECT x.id, x.amt FROM (SELECT o.id, o.k, o.amt, (SELECT SUM(i.qty) FROM i WHERE i.k = o.k) AS s FROM o) x WHERE x.amt > 0",
            (o, _) => (o.Amt > 0, o.Amt)),

        // Nor here, and nothing reads the scalar: a group that loses its last inner row still makes it raise.
        ["raise_unread"] = new(
            "SELECT x.id, x.amt FROM (SELECT o.id, o.amt, (SELECT 12 / COUNT(*) FROM i WHERE i.k = o.k) AS s FROM o) x",
            (o, i) => (12 / Matching(o, i).LongCount() >= 0, o.Amt), Raises: true, KeysMatch: true),

        // The rows with amt = 0 are dropped before anything divides by it, wherever the predicate is written.
        ["outer_guards"] = Filter(
            "12 / o.amt > (SELECT SUM(i.qty) FROM i) AND o.amt <> 0", (o, i) => o.Amt is not (null or 0) && 12 / o.Amt > Sum(i)),

        // One that may raise stays above, and raises for the rows that reach it.
        ["raise_beside"] = Filter(
            "o.k = 1 AND 12 / o.amt > 2 AND o.amt > (SELECT SUM(i.qty) FROM i)",
            (o, i) => o.K == 1 && 12 / o.Amt > 2 && o.Amt > Sum(i), raises: true),

        // The filter sits above a derived table's projection.
        ["computed"] = new(
            "SELECT x.id, x.a + 1 AS amt FROM (SELECT o.id, o.amt * 2 AS a FROM o) x WHERE x.a > (SELECT SUM(i.qty) FROM i)",
            (o, i) => (o.Amt * 2 > Sum(i), (o.Amt * 2) + 1)),
        ["raise_outer"] = Filter("12 / o.amt > (SELECT SUM(i.qty) FROM i)", (o, i) => (o.Amt is { } a ? 12 / a : null) > Sum(i), raises: true),
        ["raise_scalar"] = Filter("o.amt > 12 / (SELECT COUNT(*) FROM i)", (o, i) => 12 / i.Count is var t && o.Amt > t, raises: true),
        ["raise_pair"] = Filter(
            "12 / (o.amt + (SELECT COUNT(*) FROM i) - 4) > 2", (o, i) => (o.Amt + i.Count - 4 is { } d ? 12 / d : null) > 2, raises: true),
        ["raise_empty"] = Filter(
            "o.amt > (SELECT 12 / COUNT(*) FROM i WHERE i.k = o.k)", (o, i) => 12 / Matching(o, i).LongCount() is var t && o.Amt > t, raises: true, keysMatch: true),
        ["raise_select"] = new(
            "SELECT o.id, 12 / o.amt AS amt FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i)",
            (o, i) => o.Amt > Sum(i) ? (true, 12 / o.Amt) : (false, null), Raises: true),

        // The join computes the scalar, for the keys of o only (issue #183): half the keys of i are not among them.
        ["computed_shown"] = new(
            "SELECT o.id, (SELECT 12 / (MAX(i.qty) - 4) FROM i WHERE i.k = o.k) AS amt FROM o",
            (o, i) => (true, 12 / (Max(o, i) - 4)), HasUnaskedKeys: true),
        ["computed_of_two"] = new(
            "SELECT o.id, (SELECT SUM(i.qty) * 10 + 12 / (MAX(i.qty) - 4) + COUNT(*) FROM i WHERE i.k = o.k) AS amt FROM o",
            (o, i) => (true, (Sum(Matching(o, i)) * 10) + (12 / (Max(o, i) - 4)) + Matching(o, i).LongCount()), HasUnaskedKeys: true),
        ["computed_twice"] = new(
            "SELECT o.id, (SELECT SUM(i.qty) + 1 FROM i WHERE i.k = o.k) * 100 + o.amt AS amt FROM o WHERE o.amt < 5",
            (o, i) => (o.Amt < 5, ((Sum(Matching(o, i)) + 1) * 100) + o.Amt), HasUnaskedKeys: true),
        ["computed_compared"] = Filter(
            "o.amt > (SELECT 12 / (MAX(i.qty) - 4) FROM i WHERE i.k = o.k)", (o, i) => o.Amt > 12 / (Max(o, i) - 4),
            unasked: true),
        ["computed_predicate"] = Filter(
            "(SELECT 12 / (MAX(i.qty) - 4) FROM i WHERE i.k = o.k) < -4", (o, i) => 12 / (Max(o, i) - 4) < -4, unasked: true),
        ["computed_predicate_shown"] = new(
            "SELECT o.id, CASE WHEN (SELECT 12 / (MAX(i.qty) - 4) FROM i WHERE i.k = o.k) < -4 THEN 1 ELSE 0 END AS amt FROM o",
            (o, i) => (true, 12 / (Max(o, i) - 4) < -4 ? 1 : 0), HasUnaskedKeys: true),
        ["computed_over_none"] = new(
            "SELECT o.id, (SELECT COALESCE(SUM(i.qty), 7) + 1 FROM i WHERE i.k = o.k) AS amt FROM o",
            (o, i) => (true, (Sum(Matching(o, i)) ?? 7) + 1), HasUnaskedKeys: true),
    };

    public static TheoryData<string> Names => [.. Cases.Keys];

    private static readonly HashSet<string> Output = ["v"];

    private static string[] Program(string view) =>
    [
        "CREATE TABLE o (id BIGINT NOT NULL, k BIGINT, amt BIGINT)",
        "CREATE TABLE i (id BIGINT NOT NULL, k BIGINT, qty BIGINT)",
        "CREATE VIEW v AS " + view,
    ];

    /// <summary>A tick's changes and the view after it; no view when the step must raise.</summary>
    private sealed record Tick(List<(object?[], long)> O, List<(object?[], long)> I, string? View);

    private static string Show(IEnumerable<(long Id, long? Shown)> rows) =>
        string.Join(" ", rows.Select(r => $"{r.Id}:{r.Shown?.ToString(CultureInfo.InvariantCulture) ?? "NULL"}").Order(StringComparer.Ordinal));

    private static string Show(ZSet<StructuralRow, Z64> view)
    {
        Assert.All(view, e => Assert.Equal(1, e.Value.Value));
        return Show(view.Select(e => ((long)e.Key[0]!, e.Key[1] is { } shown ? Convert.ToInt64(shown, CultureInfo.InvariantCulture) : (long?)null)));
    }

    // Up to the first tick that must raise.
    private static List<Tick> Ticks(Case c, int seed)
    {
        var rng = new Random(seed);
        var (outer, inner) = (new List<Outer>(), new List<Inner>());
        long id = 0;
        long? Key() => !c.KeysMatch && rng.Next(6) == 0 ? null : rng.Next(3);
        long? InnerKey() => c.HasUnaskedKeys ? rng.Next(7) is var k && k == 6 ? null : k : Key();
        long? Amount(int lo, int hi) => rng.Next(6) == 0 ? null : rng.Next(lo, hi);
        long? Amt() => Amount(-6, 7) is { } a ? (c.Raises && a == 0 && rng.Next(40) > 0 ? 1 : a) : null;
        var ticks = new List<Tick>();
        for (var t = 0; t < 30; t++)
        {
            var (to, ti) = (new List<(object?[], long)>(), new List<(object?[], long)>());
            void O(Outer o, long w)
            {
                to.Add(([o.Id, o.K, o.Amt], w));
                if (w > 0)
                {
                    outer.Add(o);
                }
                else
                {
                    outer.Remove(o);
                }
            }

            void I(Inner i, long w)
            {
                ti.Add(([i.Id, i.K, i.Qty], w));
                if (w > 0)
                {
                    inner.Add(i);
                }
                else
                {
                    inner.Remove(i);
                }
            }

            for (var n = rng.Next(t == 0 ? 20 : 4); n > 0; n--)
            {
                O(new Outer(id++, Key(), Amt()), 1);
            }

            for (var n = rng.Next(3); n > 0 && outer.Count > 0; n--)
            {
                O(outer[rng.Next(outer.Count)], -1);
            }

            for (var n = rng.Next(t == 0 ? 12 : 3) + (c.KeysMatch && t == 0 ? 12 : 0); n > 0; n--)
            {
                // A maximum of 4 raises: often for a key that is not asked for, seldom for one that is.
                var (k, qty) = (InnerKey(), Amount(-3, 5));
                I(new Inner(id++, k, c.HasUnaskedKeys && k < 3 && qty == 4 && rng.Next(15) > 0 ? 3 : qty), 1);
            }

            for (var n = rng.Next(12) == 0 ? inner.Count : rng.Next(3); n > 0 && inner.Count > 0; n--)
            {
                I(inner[rng.Next(inner.Count)], -1);
            }

            string? view = null;
            try
            {
                view = Show(outer.Select(o => (o.Id, Answer: c.Answer(o, inner))).Where(r => r.Answer.Passes).Select(r => (r.Id, r.Answer.Shown)));
            }
            catch (DivideByZeroException)
            {
            }

            ticks.Add(new Tick(to, ti, view));
            if (view is null)
            {
                break;
            }
        }

        return ticks;
    }

    // A program of any worker count (0: serial).
    private sealed class Run(string[] sql, int workers, CompileOptions? options = null) : IDisposable
    {
        private readonly CompiledProgram? _serial = workers == 0 ? SqlProgram.Compile(sql, Output, ArrowSqlSnapshotCodecs.Instance, options) : null;
        private readonly ParallelCompiledProgram? _parallel = workers == 0 ? null
            : SqlProgram.TryCompileParallel(sql, Output, workers, out var p, ArrowSqlSnapshotCodecs.Instance, options) ? p
            : throw new InvalidOperationException("does not compile in parallel");

        public IReadOnlyList<RootCircuit> Circuits => _serial is null ? _parallel!.Circuit.Replicas : [_serial.Circuit];

        public CompiledProgram Serial => _serial!;

        public ParallelCompiledProgram Parallel => _parallel!;

        public List<FilteredScalarJoinOp> Folds => [.. Circuits[0].Operators.OfType<FilteredScalarJoinOp>()];

        public string Step(List<(object?[], long)> o, List<(object?[], long)> i)
        {
            if (_serial is not null)
            {
                _serial.Table("o").Push(o);
                _serial.Table("i").Push(i);
                _serial.Step();
                return Show(_serial.Outputs["v"].CurrentView);
            }

            _parallel!.Table("o").Push(o);
            _parallel.Table("i").Push(i);
            _parallel.Step();
            return Show(_parallel.Outputs["v"].CurrentView);
        }

        public void Dispose() => _parallel?.Dispose();
    }

    private static void Check(Case c, int seed, int workers)
    {
        using var run = new Run(Program(c.Sql), workers);
        Assert.Single(run.Folds);
        var t = 0;
        foreach (var tick in Ticks(c, seed))
        {
            if (tick.View is null)
            {
                var error = Assert.ThrowsAny<Exception>(() => run.Step(tick.O, tick.I));
                Assert.Contains(nameof(DivideByZeroException), error.ToString(), StringComparison.Ordinal);
                return;
            }

            Assert.True(tick.View == run.Step(tick.O, tick.I), $"seed {seed}, W={workers}, tick {t}: the view must be [{tick.View}]");
            t++;
        }
    }

    [Theory]
    [MemberData(nameof(Names))]
    public void MatchesTheAnswerFromTheRows(string name)
    {
        for (var seed = 0; seed < 25; seed++)
        {
            foreach (var workers in new[] { 0, 1, 3 })
            {
                Check(Cases[name], seed, workers);
            }
        }
    }

    /// <summary>The same with small block runs, so rows and their deletes wait in several levels; with managed
    /// traces; and with every delta written as blocks.</summary>
    [Theory]
    [MemberData(nameof(Names))]
    public void MatchesTheAnswerFromTheRows_OnEveryTrace(string name)
    {
        for (var seed = 100; seed < 110; seed++)
        {
            using (TraceBlocksMode.Use(join: true, freezeEntries: 3, blockEntries: 2))
            {
                Check(Cases[name], seed, 0);
            }

            using (TraceBlocksMode.Use(join: false))
            {
                Check(Cases[name], seed, 0);
            }

            using (SpillSettings.UseStepSpill(0))
            {
                Check(Cases[name], seed, 2);
            }
        }
    }

    /// <summary>A row that would pass the new scalar and then raise in the projection, deleted in the tick the
    /// scalar moves, is in no view: the step does not raise.</summary>
    [Fact]
    public void AProjectionError_OfADeletedRow_IsNotRaised()
    {
        using var run = new Run(Program(Cases["raise_select"].Sql), 0);
        Assert.Equal("1:2", run.Step([([0L, 1L, 0L], 1), ([1L, 1L, 5L], 1)], [([2L, 1L, 1L], 1)]));
        Assert.Equal("1:2", run.Step([([0L, 1L, 0L], -1)], [([3L, 1L, -2L], 1)]));
    }

    /// <summary>The same for the filter: 4 - 4 with the new count, for a row that goes as the count moves.</summary>
    [Fact]
    public void AFilterError_OfADeletedRow_IsNotRaised()
    {
        using var run = new Run(Program(Cases["raise_pair"].Sql), 0);
        Assert.Equal("1:7", run.Step([([0L, 1L, 2L], 1), ([1L, 1L, 7L], 1)], [([2L, 1L, 1L], 1)]));
        Assert.Equal(string.Empty, run.Step([([0L, 1L, 2L], -1)], [([3L, 1L, 1L], 1)]));
    }

    /// <summary>A move emits the rows whose answer changes, and builds none of the others. Of an ordered outer side it reads
    /// only the rows from 500 to 503.</summary>
    [Theory]
    [InlineData("SELECT o.id, o.amt FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i)", 4)]
    [InlineData("SELECT o.id, o.amt FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i) OR o.id = 2000", 1000)]
    [InlineData("SELECT o.id, o.amt FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i WHERE i.k = o.k)", 1000)]
    public void AMove_EmitsOnlyTheRowsThatChange(string sql, int scanned)
    {
        using var run = new Run(Program(sql), 0);
        run.Step([.. Enumerable.Range(0, 1000).Select(n => (new object?[] { (long)n, 1L, (long)n }, 1L))], [([0L, 1L, 500L], 1)]);
        Assert.Equal(0, run.Folds[0].ScannedRows);
        var view = run.Step([], [([1L, 1L, 3L], 1)]);
        Assert.Equal(496, view.Split(' ').Length);
        Assert.Equal(scanned, run.Folds[0].ScannedRows);
        Assert.InRange(run.Circuits[0].CollectStats().Max(s => s.LastOutputRows), 3, 3);
    }

    /// <summary>A scalar the join computes, and a predicate on it: while the answer stays, no outer row is read, whatever
    /// the aggregates do.</summary>
    [Theory]
    [InlineData("SELECT o.id, o.amt FROM o WHERE (SELECT 2 * SUM(i.qty) FROM i WHERE i.k = o.k) > 5", "0:0 1:1")]
    [InlineData("SELECT o.id, CASE WHEN (SELECT 2 * SUM(i.qty) FROM i WHERE i.k = o.k) > 5 THEN 1 ELSE 0 END AS amt FROM o", "0:1 1:1")]
    [InlineData("SELECT o.id, (SELECT SUM(i.qty) / COUNT(*) FROM i WHERE i.k = o.k) AS amt FROM o", "0:500 1:500")]
    public void AComputedScalar_ThatStays_ReadsNoOuterRow(string sql, string first)
    {
        using var run = new Run(Program(sql), 0);
        Assert.Equal(first, run.Step([([0L, 1L, 0L], 1), ([1L, 1L, 1L], 1)], [([0L, 1L, 500L], 1)]));
        var scanned = Assert.Single(run.Folds).ScannedRows;
        Assert.Equal(first, run.Step([], [([1L, 1L, 501L], 1)]));
        Assert.Equal(scanned, run.Folds[0].ScannedRows);
        Assert.Equal(0, run.Folds[0].LastOutputRows);
    }

    /// <summary>Nothing is computed for a key without outer rows, so nothing is raised and caught there either.</summary>
    [Fact]
    public void AnUnaskedKey_IsNotComputed()
    {
        using var run = new Run(Program("SELECT o.id, (SELECT 6 / COUNT(i.qty) FROM i WHERE i.k = o.k) AS amt FROM o"), 0);
        var (thread, thrown) = (Environment.CurrentManagedThreadId, 0);
        void Count(object? sender, System.Runtime.ExceptionServices.FirstChanceExceptionEventArgs e) =>
            thrown += e.Exception is DivideByZeroException && Environment.CurrentManagedThreadId == thread ? 1 : 0;
        AppDomain.CurrentDomain.FirstChanceException += Count;
        try
        {
            Assert.Equal("1:6", run.Step(
                [([1L, 0L, 1L], 1)],
                [([0L, 0L, 1L], 1), .. Enumerable.Range(1, 100).Select(n => (new object?[] { (long)n, (long)n, null }, 1L))]));
            Assert.Equal(string.Empty, run.Step([([1L, 0L, 1L], -1)], [([0L, 0L, 1L], -1), ([0L, 0L, null], 1)]));
        }
        finally
        {
            AppDomain.CurrentDomain.FirstChanceException -= Count;
        }

        Assert.InRange(thrown, 0, 2); // a key without a row in i, and key 0 when its last asker leaves; not the other hundred
        Assert.ThrowsAny<Exception>(() => run.Step([([2L, 0L, 1L], 1)], []));
    }

    /// <summary>Nor in a subquery that is itself evaluated for the outer rows' values.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public void AnUnaskedKey_OfANestedSubquery_IsNotComputed(int workers)
    {
        const string Sql = "SELECT o.id, (SELECT SUM((SELECT 6 / COUNT(i.qty) FROM i WHERE i.k = p.k)) FROM o AS p WHERE p.k = o.k AND p.amt < o.amt) AS amt FROM o";
        using var run = new Run(Program(Sql), workers);
        Assert.Equal("1:6 2:NULL", run.Step(
            [([1L, 0L, 5L], 1), ([2L, 0L, 3L], 1)],
            [([0L, 0L, 1L], 1), .. Enumerable.Range(1, 9).Select(n => (new object?[] { (long)n, (long)n, null }, 1L))]));
        Assert.Equal("1:3 2:NULL 3:6", run.Step([([3L, 0L, 6L], 1)], [([10L, 0L, 1L], 1)]));
        Assert.ThrowsAny<Exception>(() => run.Step([([4L, 1L, 1L], 1), ([5L, 1L, 2L], 1)], []));
    }

    /// <summary>An outer row and its count in one tick: the row that leaves as the count drops to zero, and the one that
    /// comes as it leaves zero, raise nothing; a row that stays does.</summary>
    [Theory]
    [InlineData(0, false)]
    [InlineData(0, true)]
    [InlineData(2, false)]
    [InlineData(2, true)]
    public void ARowAndItsCount_InOneTick(int workers, bool blocks)
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low);
        using var _ = TraceBlocksMode.Use(join: blocks, freezeEntries: 100); // the rows stay in levels, not in runs yet
        const string Sql = "SELECT o.id, (SELECT 6 / COUNT(i.qty) FROM i WHERE i.k = o.k) AS amt FROM o";
        var some = new object?[] { 0L, 7L, 8L };
        var none = new object?[] { 0L, 7L, null };
        using var run = new Run(Program(Sql), workers);
        Assert.Equal("1:6", run.Step([([1L, 7L, 0L], 1)], [(some, 1)]));
        Assert.Equal(string.Empty, run.Step([([1L, 7L, 0L], -1)], [(some, -1), (none, 1)]));
        Assert.Equal("2:6", run.Step([([2L, 7L, 0L], 1)], [(none, -1), (some, 1)]));
        Assert.Equal("3:6", run.Step([([2L, 7L, 0L], -1), ([3L, 7L, 0L], 1)], []));
        Assert.ThrowsAny<Exception>(() => run.Step([], [(some, -1), (none, 1)]));
    }

    /// <summary>What stays a join and a filter: a view that shows the scalar, or no filter.</summary>
    [Theory]
    [InlineData("SELECT o.id, (SELECT SUM(i.qty) FROM i) AS amt FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i)")]
    [InlineData("SELECT o.id, (SELECT SUM(i.qty) FROM i) AS amt FROM o")]
    [InlineData("WITH x AS (SELECT o.id, o.amt, (SELECT SUM(i.qty) FROM i) AS s FROM o) SELECT a.id, a.s AS amt FROM x a WHERE a.amt > a.s")]
    public void AShownScalar_IsNotFolded(string sql)
    {
        var (o, i) = (new List<(object?[], long)> { ([1L, 1L, 5L], 1), ([2L, 1L, 2L], 1) }, new List<(object?[], long)> { ([1L, 1L, 3L], 1) });
        using var run = new Run(Program(sql), 0);
        var first = run.Step(o, i);
        Assert.Contains("1:3", first, StringComparison.Ordinal);
        Assert.Contains("1:4", run.Step([], [([2L, 1L, 1L], 1)]), StringComparison.Ordinal);
        Assert.Empty(run.Folds);
    }

    /// <summary>The spine traces keep their own join.</summary>
    [Fact]
    public void Spine_KeepsItsJoin()
    {
        using var run = new Run(Program(Cases["gt"].Sql), 0, new CompileOptions { TraceFamily = TraceFamily.Spine });
        Assert.Empty(run.Folds);
    }

    /// <summary>But not where the join computes the scalar: only this operator asks for it by key.</summary>
    [Theory]
    [InlineData("computed_shown")]
    [InlineData("computed_compared")]
    public void Spine_ComputesAScalarHere(string name)
    {
        for (var seed = 0; seed < 10; seed++)
        {
            using var run = new Run(Program(Cases[name].Sql), 0, new CompileOptions { TraceFamily = TraceFamily.Spine });
            Assert.Single(run.Folds);
            foreach (var tick in Ticks(Cases[name], seed).Where(t => t.View is not null))
            {
                Assert.Equal(tick.View, run.Step(tick.O, tick.I));
            }
        }
    }

    /// <summary>Under signed inputs a scalar can be several rows whose weights cancel, which the operator, reading
    /// one row, would get wrong. An aggregate is always one row.</summary>
    [Fact]
    public void SignedInputs_FoldOnlyAScalarThatIsOneRow()
    {
        SignedInputsMode.Enabled = true;
        try
        {
            using var rows = new Run(Program("SELECT o.id, o.amt FROM o WHERE o.amt > (SELECT i.qty FROM i)"), 0);
            Assert.Empty(rows.Folds);
            Assert.Equal(string.Empty, rows.Step([([1L, 1L, 5L], 1)], [([1L, 1L, 1L], 1), ([2L, 1L, 2L], -1)]));
            using var sum = new Run(Program(Cases["gt"].Sql), 0);
            Assert.Single(sum.Folds);
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    /// <summary>Rows that stop passing are retracted at their weights, which a long may not hold negated: only the
    /// sum over the rows that project alike must fit.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SignedInputs_RetractTheSmallestWeight(bool correlated)
    {
        SignedInputsMode.Enabled = true;
        try
        {
            using var run = new Run(
                Program($"SELECT o.k AS id, o.amt FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i{(correlated ? " WHERE i.k = o.k" : string.Empty)})"), 0);
            Assert.Single(run.Folds);
            List<(object?[], long)> o = [([1L, 1L, 5L], long.MinValue), ([2L, 1L, 5L], 1L << 62), ([3L, 1L, 5L], 1L << 62)];
            Assert.Equal(string.Empty, run.Step(o, [([1L, 1L, 3L], 1)]));
            Assert.Equal(string.Empty, run.Step([], [([2L, 1L, 4L], 1)]));
            Assert.Equal(3, run.Folds[0].ScannedRows);

            // Passing again, they are inserted at the same weights.
            Assert.Equal(string.Empty, run.Step([], [([2L, 1L, 4L], -1)]));
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    /// <summary>Rows with a NULL correlation key add up with the others: only the sum must fit a long.</summary>
    [Fact]
    public void SignedInputs_NullKeysCancelKeyedRows()
    {
        SignedInputsMode.Enabled = true;
        try
        {
            using var run = new Run(Program("SELECT 1 AS id, o.amt FROM o WHERE o.id + (SELECT COUNT(*) FROM i WHERE i.k = o.k) > 0"), 0);
            Assert.Single(run.Folds);
            List<(object?[], long)> o = [([1L, 1L, 5L], 1L << 62), ([2L, 1L, 5L], 1L << 62), ([3L, null, 5L], long.MinValue)];
            Assert.Equal(string.Empty, run.Step(o, []));
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    /// <summary>A value over no rows that raises is computed once, not for every key that has none yet.</summary>
    [Fact]
    public void AnEmptyValueThatRaises_IsComputedOnce()
    {
        using var run = new Run(Program(Cases["raise_empty"].Sql), 0);
        var (thread, thrown) = (Environment.CurrentManagedThreadId, 0);
        void Count(object? sender, System.Runtime.ExceptionServices.FirstChanceExceptionEventArgs e) =>
            thrown += e.Exception is DivideByZeroException && Environment.CurrentManagedThreadId == thread ? 1 : 0;
        AppDomain.CurrentDomain.FirstChanceException += Count;
        try
        {
            run.Step([], [.. Enumerable.Range(0, 100).Select(n => (new object?[] { (long)n, (long)n, 1L }, 1L))]);
        }
        finally
        {
            AppDomain.CurrentDomain.FirstChanceException -= Count;
        }

        Assert.InRange(thrown, 0, 1);
    }

    /// <summary>Whatever reads the join, its rows and those of the operators after it have the block format that
    /// lets a bulk delta spill.</summary>
    [Theory]
    [InlineData("SELECT o.id, o.amt FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i)")]
    [InlineData("SELECT o.id, o.amt FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i WHERE i.k = o.k)")]
    [InlineData("SELECT x.k AS id, COUNT(*) AS amt FROM (SELECT o.k FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i)) x GROUP BY x.k")]
    [InlineData("SELECT x.k AS id, COUNT(*) AS amt FROM (SELECT o.k, o.amt + 1 AS a FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i WHERE i.k = o.k)) x WHERE x.a > 2 GROUP BY x.k")]
    public void ItsDeltas_CanSpill(string sql)
    {
        using var spill = SpillSettings.UseStepSpill(0);
        foreach (var workers in new[] { 0, 2 })
        {
            using var run = new Run(Program(sql), workers);
            var operators = run.Circuits[0].Operators.SkipWhile(op => op is not FilteredScalarJoinOp)
                .Where(op => !op.GetType().Name.StartsWith("IntegrateOp", StringComparison.Ordinal)).ToList(); // the view, not a delta
            var streams = operators
                .SelectMany(op => op.GetType().GetFields(BindingFlags.Instance | BindingFlags.NonPublic)
                    .Where(f => f.Name == "_output" && f.FieldType == typeof(Stream<ZSet<StructuralRow, Z64>>))
                    .Select(f => (Name: $"W={workers} {op.GetType().Name}.{f.Name}", Stream: (Stream<ZSet<StructuralRow, Z64>>)f.GetValue(op)!)))
                .ToList();
            Assert.Contains(streams, s => s.Name.Contains(nameof(FilteredScalarJoinOp), StringComparison.Ordinal));
            Assert.Equal([], streams.Where(s => s.Stream.DeltaFormat is null).Select(s => s.Name));
        }
    }

    /// <summary>A checkpoint restores, at the same worker count and re-sharded to another.</summary>
    [Theory]
    [InlineData("gt", 2, 2)]
    [InlineData("gt", 2, 3)]
    [InlineData("gt", 4, 2)]
    [InlineData("or", 2, 3)]
    [InlineData("between_one", 2, 3)]
    [InlineData("between_one", 4, 2)]
    [InlineData("corr_count", 2, 2)]
    [InlineData("corr_count", 2, 3)]
    [InlineData("corr_count", 4, 2)]
    [InlineData("between_two", 3, 2)]
    [InlineData("computed_of_two", 2, 2)]
    [InlineData("computed_of_two", 2, 3)]
    [InlineData("computed_of_two", 4, 2)]
    public async Task ACheckpoint_GoesOn(string name, int from, int to)
    {
        for (var seed = 0; seed < 5; seed++)
        {
            var ticks = Ticks(Cases[name], seed);
            var fs = new InMemoryTableFileSystem();
            using (var before = new Run(Program(Cases[name].Sql), from))
            {
                foreach (var tick in ticks.Take(12).Where(t => t.View is not null))
                {
                    Assert.Equal(tick.View, before.Step(tick.O, tick.I));
                }

                await ParallelSnapshot.WriteAsync(before.Parallel.Circuit, fs);
            }

            using var after = new Run(Program(Cases[name].Sql), to);
            if (from != to)
            {
                await ParallelReshard.RewriteAsync(fs, after.Parallel);
            }

            await ParallelSnapshot.ReadAsync(after.Parallel.Circuit, fs);
            foreach (var tick in ticks.Skip(12).Where(t => t.View is not null))
            {
                Assert.Equal(tick.View, after.Step(tick.O, tick.I));
            }
        }
    }

    /// <summary>With no filter the join reads its stored outer rows only when a scalar becomes an error, so only that
    /// tells whether a checkpoint brought them back: the step fails for a restored row, unless the row goes too.</summary>
    [Theory]
    [InlineData(2, 2)]
    [InlineData(2, 3)]
    [InlineData(4, 2)]
    public async Task ACheckpoint_KeepsTheRowsAnErrorIsRaisedFor(int from, int to)
    {
        const int Keys = 8;
        var sql = Program(Cases["raise_unread"].Sql);
        var fs = new InMemoryTableFileSystem();
        using (var before = new Run(sql, from))
        {
            before.Step(
                [.. Enumerable.Range(0, Keys).Select(k => (new object?[] { (long)k, (long)k, 1L }, 1L))],
                [.. Enumerable.Range(0, Keys).Select(k => (new object?[] { (long)k, (long)k, 1L }, 1L))]);
            await ParallelSnapshot.WriteAsync(before.Parallel.Circuit, fs);
        }

        if (from != to)
        {
            using var target = new Run(sql, to);
            await ParallelReshard.RewriteAsync(fs, target.Parallel);
        }

        for (var k = 0L; k < Keys; k++)
        {
            foreach (var rowGoesToo in new[] { false, true })
            {
                using var after = new Run(sql, to);
                Assert.Single(after.Folds);
                await ParallelSnapshot.ReadAsync(after.Parallel.Circuit, fs);
                List<(object?[], long)> outer = rowGoesToo ? [([k, k, 1L], -1)] : [];
                var error = Record.Exception(() => after.Step(outer, [([k, k, 1L], -1)]));
                Assert.True(rowGoesToo == error is null, $"key {k}, row goes too: {rowGoesToo}: {error}");
                if (error is not null)
                {
                    Assert.Contains(nameof(DivideByZeroException), error.ToString(), StringComparison.Ordinal);
                }
            }
        }
    }
}
