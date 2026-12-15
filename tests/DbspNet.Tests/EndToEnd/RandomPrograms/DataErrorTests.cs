// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Plan;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// One test per data-error class of docs/design-data-errors.md, inside expressions: each case runs on
/// every engine (the serial and parallel programs, the structural, typed and parallel typed queries)
/// and the batch oracle, in the dialect named, and every one must end in the same value or the same
/// clean error. The tables are the edge families' (<see cref="TypeFamily.Edge"/>):
/// <c>a (k INT, x, y, z INT)</c> and <c>b (k INT, x, w INT)</c>, with x VARCHAR and y BIGINT in
/// edge-text, x DATE and y TIMESTAMP in edge-time, x DECIMAL(4,2) and y DECIMAL(38,0) in edge-decimal.
/// </summary>
public sealed class DataErrorTests
{
    private const string Overflow = "error OverflowException: Arithmetic operation resulted in an overflow.";
    private const string DivideByZero = "error DivideByZeroException: Attempted to divide by zero.";
    private const string DateRange = "error OverflowException: DATE out of range (0001-01-01 to 9999-12-31)";
    private const string TimestampRange = "error OverflowException: TIMESTAMP out of range (0001-01-01 to 9999-12-31)";

    private static readonly string Nines = new('9', 38);

    private static (object?[] Row, long Weight) A(int? k, object? x, object? y, int? z = 1, long w = 1) => ([k, x, y, z], w);

    private static (object?[] Row, long Weight) B(int? k, object? x, int? w = 1) => ([k, x, w], 1);

    private static Clast.DatabaseDecimal.Values.Decimal128 Dec(string text, int precision, int scale)
        => Clast.DatabaseDecimal.Text.DecimalText.ParseDecimal128(text.AsSpan(), Clast.DatabaseDecimal.DecimalType.Numeric(precision, scale));

    private static Date32 Date(string text) => Date32.Parse(text);

    private static Timestamp Stamp(string text) => Timestamp.Parse(text);

    /// <summary>Every engine's result after the ticks: the view's rows (<c>(cells)xweight</c>), or the first
    /// error (<c>error Type: message</c>; a parallel step's AggregateException by its first worker's).</summary>
    private static Dictionary<string, string> RunAll(string family, string sql, bool signed, bool typedMayRefuse, params (string Table, (object?[] Row, long Weight)[] Rows)[][] ticks)
    {
        SignedInputsMode.Enabled = signed;
        try
        {
            return RunAllUnderMode(family, sql, signed, typedMayRefuse, ticks);
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    private static Dictionary<string, string> RunAllUnderMode(string family, string sql, bool signed, bool typedMayRefuse, (string Table, (object?[] Row, long Weight)[] Rows)[][] ticks)
    {
        var fam = TypeFamily.ByName(family);
        var program = new RandomProgram(
            fam, 0, signed, [new ProgramView("v", sql, sql)],
            [.. ticks.Select(t => (IReadOnlyList<Push>)[.. t.Select(p => new Push(p.Table, p.Rows))])]);
        var views = new HashSet<string>(["v"], StringComparer.Ordinal);
        var engines = new List<IProgramEngine> { new SerialProgramEngine(SqlProgram.Compile(program.Statements.ToList(), views, dialect: fam.Dialect)) };
        Assert.True(SqlProgram.TryCompileParallel(program.Statements.ToList(), views, 2, out var parallel, dialect: fam.Dialect));
        engines.Add(new ParallelProgramEngine(parallel!));
        foreach (var kind in Enum.GetValues<SingleQueryEngine.Kind>())
        {
            // Every case must compile on the typed path too: an error check only one compiler has is
            // what this file is for. A plan the typed compiler doesn't cover (a non-equi join residual)
            // falls back, as in production; the case says so.
            if (SingleQueryEngine.TryCreate(program, kind, 2) is { } query)
            {
                engines.Add(query);
            }
            else if (!typedMayRefuse)
            {
                throw new InvalidOperationException($"{kind} refused {sql}");
            }
        }

        var results = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var engine in engines)
        {
            using (engine)
            {
                results[engine.Label] = Outcome(() =>
                {
                    foreach (var tick in program.Ticks)
                    {
                        foreach (var push in tick)
                        {
                            engine.Push(push.Table, push.Changes);
                        }

                        engine.Step();
                    }

                    return engine.View("v");
                });
            }
        }

        var oracle = new BatchOracle(program);
        results["batch oracle"] = Outcome(() =>
        {
            SortedDictionary<string, long> view = [];
            foreach (var tick in program.Ticks)
            {
                foreach (var push in tick)
                {
                    oracle.Push(push.Table, push.Changes);
                }

                view = oracle.View("v");
            }

            return view;
        });
        return results;
    }

    private static string Outcome(Func<SortedDictionary<string, long>> run)
    {
        try
        {
            return string.Join(" ", run().Select(kv => $"{kv.Key}x{kv.Value}"));
        }
        catch (Exception e)
        {
            var root = ProgramOracle.Root(e);
            while (root is AggregateException { InnerExceptions.Count: > 0 } a)
            {
                root = a.InnerExceptions[0];
            }

            return $"error {root.GetType().Name}: {root.Message}";
        }
    }

    /// <summary>Every engine ends in <paramref name="expected"/>; an expected error may be given by its
    /// prefix (a .NET parser's position text follows), but every engine's message must still be the same.</summary>
    private static void Expect(string expected, string family, string sql, params (string Table, (object?[] Row, long Weight)[] Rows)[][] ticks)
        => ExpectUnder(signed: false, typedMayRefuse: false, expected, family, sql, ticks);

    /// <summary><see cref="Expect"/> for a plan the typed compiler doesn't cover (it falls back, as in
    /// production): DATEADD, a pattern from a column, Feldera's integer AVG.</summary>
    private static void ExpectFallback(string expected, string family, string sql, params (string Table, (object?[] Row, long Weight)[] Rows)[][] ticks)
        => ExpectUnder(signed: false, typedMayRefuse: true, expected, family, sql, ticks);

    private static void ExpectUnder(bool signed, bool typedMayRefuse, string expected, string family, string sql, params (string Table, (object?[] Row, long Weight)[] Rows)[][] ticks)
    {
        var results = RunAll(family, sql, signed, typedMayRefuse, ticks);
        var first = results["batch oracle"];
        Assert.All(results, r => Assert.True(r.Value == first, $"{r.Key}: {r.Value}\nbatch oracle: {first}"));
        if (expected.StartsWith("error ", StringComparison.Ordinal))
        {
            Assert.StartsWith(expected, first, StringComparison.Ordinal);
        }
        else
        {
            Assert.Equal(expected, first);
        }
    }

    private static (string, (object?[] Row, long Weight)[])[] Tick(string table, params (object?[] Row, long Weight)[] rows) => [(table, rows)];

    // ---------------------------------------------------------------- integer overflow

    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void BigintArithmetic_Overflows_Cleanly(string family)
    {
        Expect(Overflow, family, "SELECT k, y + y AS r FROM a", Tick("a", A(1, "a", long.MaxValue)));
        Expect(Overflow, family, "SELECT k, -y AS r FROM a", Tick("a", A(1, "a", long.MinValue)));
        Expect(Overflow, family, "SELECT k, y * 2 AS r FROM a", Tick("a", A(1, "a", long.MaxValue)));
    }

    /// <summary>A BIGINT SUM is exact until the group's result, which must fit (as Feldera checks its
    /// final cast): MAX + MAX − MAX is MAX in any order, and one past MAX is an overflow.</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void BigintSum_DoesNotDependOnRowOrder_AndOverflowsOnlyOnItsResult(string family)
    {
        Expect("(n9223372036854775807)x1", family, "SELECT SUM(y) AS s FROM a",
            Tick("a", A(1, "a", long.MaxValue), A(2, "a", long.MaxValue), A(3, "a", -long.MaxValue)));
        // Incrementally: tick 1's delta (+MAX, −MAX) overflows if each row is checked as it is added.
        Expect("(n1, n9223372036854775807)x1", family, "SELECT k, SUM(y) AS s FROM a GROUP BY k",
            Tick("a", A(1, "a", long.MaxValue)),
            Tick("a", A(1, "b", long.MaxValue), A(1, "c", -long.MaxValue)));
        Expect(Overflow, family, "SELECT SUM(y) AS s FROM a", Tick("a", A(1, "a", long.MaxValue), A(2, "a", 1L)));
    }

    /// <summary>AVG of a BIGINT keeps its sum exactly: a 7 beside MAX survives MAX's retraction (a double
    /// running total left 0). DOUBLE in the default dialect, BIGINT in Feldera's.</summary>
    [Theory]
    [InlineData("edge-text", "(d7)x1")]
    [InlineData("edge-text-feldera", "(n7)x1")]
    public void AvgOfBigint_IsExact_AcrossARetraction(string family, string expected)
    {
        ExpectFallback(expected, family, "SELECT AVG(y) AS av FROM a",
            Tick("a", A(1, "a", long.MaxValue)),
            [("a", [A(2, "b", 7L), A(1, "a", long.MaxValue, w: -1)])]);
    }

    /// <summary>One tick of MAX, −MAX, 7 and 1: the mean is 2. A double running total keeps 7 and 1
    /// only if MAX and −MAX happen to cancel before them; the batch oracle's SqlAvgAggregator sums
    /// whatever order its Z-set iterates in, so it must be exact as well.</summary>
    [Theory]
    [InlineData("edge-text", "(d2)x1")]
    [InlineData("edge-text-feldera", "(n2)x1")]
    public void AvgOfBigint_IsExact_InOneBatch(string family, string expected)
    {
        ExpectFallback(expected, family, "SELECT AVG(y) AS av FROM a",
            Tick("a", A(1, "a", long.MaxValue), A(2, "b", 7L), A(3, "c", -long.MaxValue), A(4, "d", 1L)));
    }

    /// <summary>Beside MIN the aggregate is not linear, so AVG runs on the trace-backed aggregators
    /// (TypedAvgIntegerAggregator, SqlAvgAggregator): exact there too.</summary>
    [Theory]
    [InlineData("edge-text", "(d7, n7)x1")]
    [InlineData("edge-text-feldera", "(n7, n7)x1")]
    public void AvgOfBigint_IsExact_OnTheTraceBackedAggregate(string family, string expected)
    {
        ExpectFallback(expected, family, "SELECT AVG(y) AS av, MIN(y) AS mn FROM a",
            Tick("a", A(1, "a", long.MaxValue)),
            [("a", [A(2, "b", 7L), A(1, "a", long.MaxValue, w: -1)])]);
    }

    /// <summary>Under signed inputs, ticks of +MAX×MAX and MIN×−MAX keep the count small while the exact
    /// sum grows by ~2^126 each: by the third it doesn't fit Int128. Every engine and the batch oracle end
    /// in a clean overflow, not a wrapped mean (#48 review), whichever check meets it first: the AVG's
    /// checked sum, the narrowing of the mean, or the Z-set weight arithmetic over the group.</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void SignedInputs_AnExactAvgSumThatOutgrowsInt128_IsAnOverflow(string family)
    {
        ExpectUnder(signed: true, typedMayRefuse: true, Overflow, family, "SELECT AVG(y) AS av FROM a",
            Tick("a", A(1, "a", long.MaxValue, w: long.MaxValue)),
            Tick("a", A(2, "b", long.MinValue, w: -long.MaxValue)),
            Tick("a", A(3, "c", long.MaxValue, w: long.MaxValue)));
    }

    /// <summary>Under signed inputs a NULL row of weight −MAX keeps the group's total weight (which the
    /// Z-set arithmetic checks) in range while the non-NULL count reaches 2·MAX: COUNT(y) was −2 and
    /// AVG(y) −3.7e19 on every engine. The aggregates' counts are checked: a clean overflow (#48 review).</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void SignedInputs_ANonNullCountPastTheRange_IsAnOverflow(string family)
    {
        var rows = Tick("a", A(1, "a", 3L, w: long.MaxValue), A(1, "c", null, w: -long.MaxValue), A(1, "b", 5L, w: long.MaxValue));
        foreach (var sql in new[]
        {
            "SELECT COUNT(y) AS r FROM a",
            "SELECT AVG(y) AS r FROM a",
            "SELECT AVG(CAST(y AS DOUBLE)) AS r FROM a",
            "SELECT k, AVG(y) AS r FROM a GROUP BY k",
        })
        {
            ExpectUnder(signed: true, typedMayRefuse: true, Overflow, family, sql, rows);
        }
    }

    // ---------------------------------------------------------------- weight and count arithmetic (#49)

    private static readonly string[] CountQueries =
    [
        "SELECT COUNT(*) AS r FROM a",
        "SELECT COUNT(y) AS r FROM a",
        "SELECT k, COUNT(*) AS r FROM a GROUP BY k",
        "SELECT k, COUNT(y) AS r FROM a GROUP BY k",
    ];

    /// <summary>#49's reproduction: a count at MAX gets +1 on one row and −1 on another in one tick. The
    /// count is MAX, whichever row is visited first: a delta is summed exactly, then narrowed once.</summary>
    [Theory]
    [InlineData("edge-text", false)]
    [InlineData("edge-text", true)]
    [InlineData("edge-text-feldera", false)]
    public void SignedInputs_ACountAtMax_GetsPlusOneAndMinusOne_InEitherOrder(string family, bool minusFirst)
    {
        (object?[] Row, long Weight)[] tick1 = minusFirst
            ? [A(1, "c", 7L, w: -1), A(1, "b", 5L, w: 1)]
            : [A(1, "b", 5L, w: 1), A(1, "c", 7L, w: -1)];
        foreach (var sql in CountQueries)
        {
            var expected = sql.StartsWith("SELECT k", StringComparison.Ordinal) ? "(n1, n9223372036854775807)x1" : "(n9223372036854775807)x1";
            ExpectUnder(signed: true, typedMayRefuse: false, expected, family, sql,
                Tick("a", A(1, "a", 3L, w: long.MaxValue)), [("a", tick1)]);
        }
    }

    /// <summary>The same in one tick: MAX, +1 and −1 on three rows, in each order.</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void SignedInputs_ACountThatFits_DoesNotDependOnRowOrder_InOneTick(string family)
    {
        var rows = new[] { A(1, "a", 3L, w: long.MaxValue), A(1, "b", 5L, w: 1), A(1, "c", 7L, w: -1) };
        foreach (var order in new[] { new[] { 0, 1, 2 }, [1, 0, 2], [1, 2, 0], [2, 1, 0] })
        {
            foreach (var sql in CountQueries)
            {
                var expected = sql.StartsWith("SELECT k", StringComparison.Ordinal) ? "(n1, n9223372036854775807)x1" : "(n9223372036854775807)x1";
                ExpectUnder(signed: true, typedMayRefuse: false, expected, family, sql, Tick("a", [.. order.Select(i => rows[i])]));
            }
        }
    }

    /// <summary>A SUM tracks how many rows it has (an all-NULL or empty group's SUM is NULL): that count is
    /// summed exactly too. At MAX, +1 on one row and −1 on another leave SUM(y) = 0 in either order.</summary>
    [Theory]
    [InlineData("edge-text", false)]
    [InlineData("edge-text", true)]
    [InlineData("edge-text-feldera", false)]
    public void SignedInputs_ASumsRowCountAtMax_GetsPlusOneAndMinusOne_InEitherOrder(string family, bool minusFirst)
    {
        (object?[] Row, long Weight)[] tick1 = minusFirst
            ? [A(1, "c", 0L, w: -1), A(1, "b", 0L, w: 1)]
            : [A(1, "b", 0L, w: 1), A(1, "c", 0L, w: -1)];
        foreach (var sql in new[] { "SELECT SUM(y) AS r FROM a", "SELECT k, SUM(y) AS r FROM a GROUP BY k" })
        {
            var expected = sql.StartsWith("SELECT k", StringComparison.Ordinal) ? "(n1, n0)x1" : "(n0)x1";
            ExpectUnder(signed: true, typedMayRefuse: false, expected, family, sql,
                Tick("a", A(1, "a", 0L, w: long.MaxValue)), [("a", tick1)]);
        }
    }

    /// <summary>A count that really is past MAX (MAX, then +1, +1, −1) is one clean overflow, in any order.</summary>
    [Theory]
    [InlineData("edge-text", false)]
    [InlineData("edge-text", true)]
    [InlineData("edge-text-feldera", false)]
    public void SignedInputs_ACountPastMax_IsAnOverflow_InEitherOrder(string family, bool minusFirst)
    {
        (object?[] Row, long Weight)[] tick1 = minusFirst
            ? [A(1, "d", 9L, w: -1), A(1, "b", 5L, w: 1), A(1, "c", 7L, w: 1)]
            : [A(1, "b", 5L, w: 1), A(1, "c", 7L, w: 1), A(1, "d", 9L, w: -1)];
        foreach (var sql in CountQueries)
        {
            ExpectUnder(signed: true, typedMayRefuse: false, Overflow, family, sql,
                Tick("a", A(1, "a", 3L, w: long.MaxValue)), [("a", tick1)]);
        }
    }

    /// <summary>Under signed inputs a NOT NULL argument's count cancels only with the group's weight, so
    /// the group has no row (here the empty-input default, NULL): the aggregate's own zero-count result
    /// is never output. A guard: TypedAvgIntegerAggregator returns NULL there anyway (#48 review).</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void SignedInputs_AnAvgWhoseCountCancels_IsNull(string family)
    {
        ExpectUnder(signed: true, typedMayRefuse: true, "(∅)x1", family, "SELECT AVG(COALESCE(y, 0)) AS av FROM a",
            Tick("a", A(1, "a", 5L), A(2, "b", 7L, w: -1)));
    }

    /// <summary>Under signed inputs a group whose weights cancel is still folded by the incremental
    /// aggregate, so a SUM that doesn't fit raises there; the batch oracle must raise it too.</summary>
    [Fact]
    public void SignedInputs_ACancellingGroupsSum_ThatDoesNotFit_RaisesEverywhere()
    {
        ExpectUnder(signed: true, typedMayRefuse: false, "error OverflowException: The result does not fit NUMERIC(38,0).", "edge-decimal-feldera",
            "SELECT k, SUM(y) AS s FROM a GROUP BY k",
            Tick("a", A(2, Dec("0.00", 4, 2), Dec("2", 38, 0)), A(2, Dec("1.00", 4, 2), Dec(Nines, 38, 0), z: null), A(2, Dec("0.00", 4, 2), null, w: -2)));
    }

    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void NarrowIntegerCasts_AreChecked(string family)
    {
        Expect("error OverflowException: value 100000 is out of range for SMALLINT", family,
            "SELECT k, CAST(y AS SMALLINT) AS r FROM a", Tick("a", A(1, "a", 100_000L)));
        Expect("error OverflowException: value 1000 is out of range for TINYINT", family,
            "SELECT k, CAST(y AS TINYINT) AS r FROM a", Tick("a", A(1, "a", 1000L)));
        Expect("(n1, n-32768, n127)x1", family,
            "SELECT k, CAST(y AS SMALLINT) AS s, TRY_CAST(z AS TINYINT) AS t FROM a", Tick("a", A(1, "a", -32768L, z: 127)));
        Expect("(n1, ∅)x1", family,
            "SELECT k, TRY_CAST(y AS SMALLINT) AS r FROM a", Tick("a", A(1, "a", 100_000L)));
    }

    /// <summary>Two aggregates whose arguments differ only in a narrow cast or DIV_NULL must not be
    /// merged into one: the deduplicated one would drop the other's error, or its NULL (#48 review).</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void Aggregates_ThatDifferOnlyInAnErrorCheck_AreNotMerged(string family)
    {
        Expect("error OverflowException: value 100000 is out of range for SMALLINT", family,
            "SELECT SUM(CAST(y AS INT)) AS a, SUM(CAST(y AS SMALLINT)) AS b FROM a", Tick("a", A(1, "a", 100_000L)));
        Expect(DivideByZero, family,
            "SELECT SUM(DIV_NULL(y, z)) AS a, SUM(y / z) AS b FROM a", Tick("a", A(1, "a", 7L, z: 0)));
        Expect("(n0)x1", family,
            "SELECT COUNT(DISTINCT TRY_CAST(z AS TINYINT)) AS c FROM a", Tick("a", A(1, "a", 0L, z: 1000)));
        Expect("error OverflowException: value 1000 is out of range for TINYINT", family,
            "SELECT COUNT(DISTINCT CAST(z AS TINYINT)) AS c FROM a", Tick("a", A(1, "a", 0L, z: 1000)));
    }

    /// <summary>The plan CSE interns equal subtrees, keeping the first: a branch that differs only in a
    /// narrow cast or DIV_NULL must stay its own, or the second loses its error (#48 review).</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void Subplans_ThatDifferOnlyInAnErrorCheck_AreNotShared(string family)
    {
        Expect("error OverflowException: value 100000 is out of range for SMALLINT", family,
            "SELECT k, CAST(y AS INT) AS r FROM a UNION ALL SELECT k, CAST(y AS SMALLINT) AS r FROM a",
            Tick("a", A(1, "a", 100_000L)));
        Expect(DivideByZero, family,
            "SELECT k, DIV_NULL(y, z) AS r FROM a UNION ALL SELECT k, y / z AS r FROM a",
            Tick("a", A(1, "a", 7L, z: 0)));
    }

    /// <summary>A DOUBLE SUM (and AVG) over only NULLs is NULL, grouped (the batch oracle's structural
    /// aggregator) and windowed (its incremental update); its BIGINT sibling is exact now, so the
    /// DOUBLE one is checked on its own.</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void DoubleSumAndAvg_OverOnlyNulls_AreNull(string family)
    {
        var rows = Tick("a", A(1, "a", 5L), A(1, "b", 6L));
        Expect("(n1, ∅)x1", family,
            "SELECT k, SUM(CASE WHEN y < 0 THEN CAST(y AS DOUBLE) END) AS s FROM a GROUP BY k", rows);
        // AVG likewise: only a DOUBLE argument reaches its double running total now.
        Expect("(n1, ∅)x1", family,
            "SELECT k, AVG(CASE WHEN y < 0 THEN CAST(y AS DOUBLE) END) AS s FROM a GROUP BY k", rows);
        ExpectFallback("(n1, ∅)x2", family,
            "SELECT k, SUM(CASE WHEN y < 0 THEN CAST(y AS DOUBLE) END) OVER (PARTITION BY k ORDER BY y "
            + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM a", rows);
    }

    /// <summary>A correlated key compares the converted value, and a join key can't raise: a cast that can
    /// fail is not stripped to make one. Such a predicate is refused at compile time, where it used to
    /// compare the raw text and skip a malformed row silently (#48 review).</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void ACorrelatedKeysFailingCast_IsNotStripped(string family)
    {
        var fam = TypeFamily.ByName(family);
        var program = new RandomProgram(fam, 0, false,
            [new ProgramView("v", "SELECT k FROM a AS o WHERE o.z IN (SELECT i.z FROM a AS i WHERE CAST(i.x AS INT) = o.k)", "")], []);
        var e = Assert.Throws<ResolveException>(() => SqlProgram.Compile(
            program.Statements.ToList(), new HashSet<string>(["v"], StringComparer.Ordinal), dialect: fam.Dialect));
        Assert.Contains("equi-correlation", e.Message, StringComparison.Ordinal);

        // A widening cast is still stripped: the INT outer key against the BIGINT inner column decorrelates.
        ExpectFallback("(n1)x1", family, "SELECT k FROM a AS o WHERE o.z IN (SELECT i.z FROM a AS i WHERE i.y = o.k)",
            Tick("a", A(1, "a", 1L)));
    }

    /// <summary>A rank bound behind a cast that can fail or yield NULL is not a TOP-K bound:
    /// <c>rn &lt;= TRY_CAST(1000 AS TINYINT)</c> is <c>rn &lt;= NULL</c>, no row passes, and the strict
    /// cast raises (#48 review).</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void ARankBoundBehindANarrowCast_IsNotATopKBound(string family)
    {
        var rows = Tick("a", A(1, "a", 1L), A(2, "a", 2L));
        // A rank kept as a CTE column: the optimizer's RankTopK, not the resolver's literal-only TOP-K.
        const string Ranked = "WITH r AS (SELECT k, y, ROW_NUMBER() OVER (PARTITION BY x ORDER BY y) AS rn FROM a) SELECT k, rn FROM r WHERE rn <= ";
        ExpectFallback("", family, Ranked + "TRY_CAST(1000 AS TINYINT)", rows);
        ExpectFallback("error OverflowException: value 1000 is out of range for TINYINT", family, Ranked + "CAST(1000 AS TINYINT)", rows);
        ExpectFallback("(n1, n1)x1", family, Ranked + "CAST(1 AS BIGINT)", rows);
    }

    /// <summary>An untyped NULL operand takes the other's type, as in <c>a / b</c> (#48 review).</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void DivNull_TakesAnUntypedNull(string family)
    {
        Expect("(n1, ∅, ∅)x1", family, "SELECT k, DIV_NULL(NULL, y) AS l, DIV_NULL(y, NULL) AS r FROM a", Tick("a", A(1, "a", 7L)));
    }

    // ---------------------------------------------------------------- decimal overflow

    [Theory]
    [InlineData("edge-decimal")]
    [InlineData("edge-decimal-feldera")]
    public void DecimalSum_MustFitItsType(string family)
    {
        Expect("error OverflowException: The result does not fit NUMERIC(38,0).", family, "SELECT SUM(y) AS s FROM a",
            Tick("a", A(1, Dec("1.00", 4, 2), Dec(Nines, 38, 0)), A(2, Dec("1.00", 4, 2), Dec("1", 38, 0))));
        Expect("(n1, Decimal128:" + Nines + ")x1", family, "SELECT k, SUM(y) AS s FROM a GROUP BY k",
            Tick("a", A(1, Dec("1.00", 4, 2), Dec(Nines, 38, 0)), A(1, Dec("0.01", 4, 2), Dec(Nines, 38, 0)), A(1, Dec("0.00", 4, 2), Dec("-" + Nines, 38, 0))));
    }

    /// <summary>ROUND, FLOOR and CEIL can carry into a 39th digit; that is an overflow, not -10^38.</summary>
    [Theory]
    [InlineData("edge-decimal")]
    [InlineData("edge-decimal-feldera")]
    public void DecimalRounding_ThatCarriesPastThePrecision_Overflows(string family)
    {
        var row = Tick("a", A(1, Dec("99.99", 4, 2), Dec(Nines, 38, 0)));
        Expect("error OverflowException", family, "SELECT k, ROUND(y, -1) AS r FROM a", row);
        // 38 nines to the nearest 10^38: the half-unit test doubled the remainder past Int128, which
        // wrapped and rounded to 0 (#48 review).
        Expect("error OverflowException", family, "SELECT k, ROUND(y, -38) AS r FROM a", row);
        Expect("error OverflowException", family, "SELECT k, ROUND(y, -38) AS r FROM a", Tick("a", A(1, Dec("0.00", 4, 2), Dec("-" + Nines, 38, 0))));
        Expect("(n1, Decimal128:0)x1", family, "SELECT k, ROUND(y, -38) AS r FROM a", Tick("a", A(1, Dec("0.00", 4, 2), Dec("4" + new string('9', 37), 38, 0))));
        Expect("error OverflowException", family, "SELECT k, CAST(x * 100 AS DECIMAL(4,2)) AS r FROM a", row);
    }

    // ---------------------------------------------------------------- division by zero

    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void DivisionByZero_IsAnError_AndDivNullMakesItNull(string family)
    {
        Expect(DivideByZero, family, "SELECT k, y / z AS r FROM a", Tick("a", A(1, "a", 7L, z: 0)));
        Expect(DivideByZero, family, "SELECT k, y % z AS r FROM a", Tick("a", A(1, "a", 7L, z: 0)));
        Expect("(n1, ∅, n3)x1", family, "SELECT k, DIV_NULL(y, z) AS r, DIV_NULL(y, 2) AS h FROM a", Tick("a", A(1, "a", 7L, z: 0)));

        // DIV_NULL nulls only the division's own error: its operands still raise theirs.
        Expect(Overflow, family, "SELECT k, DIV_NULL(y + y, z) AS r FROM a", Tick("a", A(1, "a", long.MaxValue, z: 0)));

        // An IS NULL over it is a member access on a value type, which a LINQ try node can't sit under.
        Expect("(n1)x1", family, "SELECT k FROM a WHERE DIV_NULL(y, z) IS NULL", Tick("a", A(1, "a", 7L, z: 0), A(2, "a", 7L, z: 1)));
    }

    [Theory]
    [InlineData("edge-decimal")]
    [InlineData("edge-decimal-feldera")]
    public void DecimalDivisionByZero_IsAnError(string family)
    {
        Expect(DivideByZero, family, "SELECT k, y / CAST(z AS DECIMAL(38,0)) AS r FROM a",
            Tick("a", A(1, Dec("1.00", 4, 2), Dec("7", 38, 0), z: 0)));
    }

    // ---------------------------------------------------------------- failed casts

    /// <summary>Feldera's integer parse: trimmed, then a sign and digits only; '12.5' is an error, not 13.</summary>
    [Fact]
    public void FelderaIntegerParse_IsStrict()
    {
        const string family = "edge-text-feldera";
        Expect("error FormatException: invalid integer input", family, "SELECT k, CAST(x AS INT) AS r FROM a", Tick("a", A(1, "12.5", 0L)));
        Expect("error FormatException: invalid integer input", family, "SELECT k, CAST(x AS BIGINT) AS r FROM a", Tick("a", A(1, "abc", 0L)));
        Expect("(n1, n12)x1", family, "SELECT k, CAST(x AS INT) AS r FROM a", Tick("a", A(1, " 12 ", 0L)));
        Expect("error OverflowException", family, "SELECT k, CAST(x AS INT) AS r FROM a", Tick("a", A(1, "99999999999", 0L)));
    }

    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void TryCastAndSafeCast_AreNull_WhereCastRaises(string family)
    {
        var rows = Tick("a", A(1, "abc", long.MaxValue), A(2, "12", 1L));
        Expect("(n1, ∅, ∅, ∅)x1 (n2, n12, n12, n1)x1", family,
            "SELECT k, TRY_CAST(x AS BIGINT) AS t, SAFE_CAST(x AS INT) AS s, TRY_CAST(y AS INT) AS n FROM a", rows);

        // TRY_CAST under IS NULL: the typed compiler built a LINQ try node beneath a Nullable member
        // access, which the LINQ compiler refuses (NotSupportedException).
        Expect("(n1)x1", family, "SELECT k FROM a WHERE TRY_CAST(x AS BIGINT) IS NULL", rows);
        Expect("error FormatException", family, "SELECT k, CAST(x AS BIGINT) AS r FROM a", rows);
    }

    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void DecimalAndDateCasts_FromBadText_AreFormatErrors(string family)
    {
        Expect("error FormatException: Cannot parse UTF-8 input as NUMERIC(4,2).", family,
            "SELECT k, CAST(x AS DECIMAL(4,2)) AS r FROM a", Tick("a", A(1, "abc", 0L)));
        Expect("error OverflowException: The value does not fit NUMERIC(4,2).", family,
            "SELECT k, CAST(x AS DECIMAL(4,2)) AS r FROM a", Tick("a", A(1, "12345.67", 0L)));
        // Exponents are not decimal syntax here (docs/skipped.md): a format error, not "does not fit".
        Expect("error FormatException: Cannot parse UTF-8 input as NUMERIC(4,2).", family,
            "SELECT k, CAST(x AS DECIMAL(4,2)) AS r FROM a", Tick("a", A(1, "1e1", 0L)));
        Expect("error FormatException: Cannot parse UTF-8 input as NUMERIC(4,2).", family,
            "SELECT k, CAST(x AS DECIMAL(4,2)) AS r FROM a", Tick("a", A(1, "1e1000", 0L)));
        // Past DOUBLE's range is still a number: an overflow, not a format error (#48 review).
        Expect("error OverflowException: The value does not fit NUMERIC(4,2).", family,
            "SELECT k, CAST(x AS DECIMAL(4,2)) AS r FROM a", Tick("a", A(1, new string('9', 400), 0L)));
        Expect("error FormatException: Cannot parse UTF-8 input as NUMERIC(4,2).", family,
            "SELECT k, CAST(x AS DECIMAL(4,2)) AS r FROM a", Tick("a", A(1, "Infinity", 0L)));
        Expect("error FormatException: Cannot parse UTF-8 input as NUMERIC(4,2).", family,
            "SELECT k, CAST(x AS DECIMAL(4,2)) AS r FROM a", Tick("a", A(1, " . ", 0L)));
        Expect("error FormatException", family, "SELECT k, CAST(x AS DATE) AS r FROM a", Tick("a", A(1, "2024-02-30", 0L)));
    }

    // ---------------------------------------------------------------- out-of-range dates

    [Theory]
    [InlineData("edge-time")]
    [InlineData("edge-time-feldera")]
    public void DateArithmetic_PastTheRange_IsAnError(string family)
    {
        Expect(DateRange, family, "SELECT k, x + INTERVAL '1' DAY AS r FROM a", Tick("a", A(1, Date("9999-12-31"), Stamp("2000-01-01 00:00:00"))));
        Expect(DateRange, family, "SELECT k, x - INTERVAL '1' DAY AS r FROM a", Tick("a", A(1, Date("0001-01-01"), Stamp("2000-01-01 00:00:00"))));
        ExpectFallback(DateRange, family, "SELECT k, DATEADD('month', 1, x) AS r FROM a", Tick("a", A(1, Date("9999-12-31"), Stamp("2000-01-01 00:00:00"))));
        Expect(TimestampRange, family, "SELECT k, y - INTERVAL '1' DAY AS r FROM a", Tick("a", A(1, Date("2000-01-01"), Stamp("0001-01-01 12:00:00"))));
        Expect(TimestampRange, family, "SELECT k, y + INTERVAL '1' YEAR AS r FROM a", Tick("a", A(1, Date("2000-01-01"), Stamp("9999-06-01 00:00:00"))));

        // A count whose interval doesn't fit (years × 12 past INT) is an overflow, not a wrapped date.
        ExpectFallback("error OverflowException", family, "SELECT k, DATEADD('year', z, x) AS r FROM a",
            Tick("a", A(1, Date("2000-01-01"), Stamp("2000-01-01 00:00:00"), z: int.MaxValue)));
    }

    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void DateAddByAHugeCount_IsAnError(string family)
    {
        ExpectFallback("error OverflowException", family, "SELECT k, DATEADD('second', y, TIMESTAMP '2000-01-01 00:00:00') AS r FROM a",
            Tick("a", A(1, "a", long.MaxValue)));
        ExpectFallback("error OverflowException", family, "SELECT k, DATEADD('day', z, TIMESTAMP '2000-01-01 00:00:00') AS r FROM a",
            Tick("a", A(1, "a", 0L, z: int.MaxValue)));
    }

    /// <summary>An epoch number past 9999-12-31 is an error in both dialects (the default one wrapped).</summary>
    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void TimestampFromAHugeEpoch_IsAnError(string family)
    {
        Expect(TimestampRange, family, "SELECT k, CAST(y AS TIMESTAMP) AS r FROM a", Tick("a", A(1, "a", long.MaxValue)));
    }

    /// <summary>A floating epoch one past 9999-12-31 23:59:59.999999: <c>(double)MaxMicros</c> rounds up,
    /// so the range comparison alone admitted 10000-01-01 (#48 review).</summary>
    [Theory]
    [InlineData("edge-text", 253_402_300_800_000_000L)]
    [InlineData("edge-text-feldera", 253_402_300_800_000L)]
    public void TimestampFromAFloatEpochJustPastTheRange_IsAnError(string family, long epoch)
    {
        Expect(TimestampRange, family, "SELECT k, CAST(CAST(y AS DOUBLE) AS TIMESTAMP) AS r FROM a", Tick("a", A(1, "a", epoch)));
        Expect("(n1, ∅)x1", family, "SELECT k, TRY_CAST(CAST(y AS DOUBLE) AS TIMESTAMP) AS r FROM a", Tick("a", A(1, "a", epoch)));
    }

    /// <summary>A tumbling window that starts before 0001-01-01 is an error on both compilers; the typed
    /// one built the DATE / TIMESTAMP unchecked (#48 review).</summary>
    [Theory]
    [InlineData("edge-time")]
    [InlineData("edge-time-feldera")]
    public void TumbleStart_BeforeTheRange_IsAnError(string family)
    {
        var row = Tick("a", A(1, Date("0001-01-01"), Stamp("0001-01-01 00:00:00")));
        Expect(DateRange, family, "SELECT k, TUMBLE_START(x, INTERVAL '7' DAY) AS r FROM a", row);
        Expect(TimestampRange, family, "SELECT k, TUMBLE_START(y, INTERVAL '7' DAY) AS r FROM a", row);
    }

    /// <summary>A join residual's error is raised only for a pair that exists: here no b row has k = 1,
    /// so 9999-12-31 + 1 day is never computed (DeferredResidualErrors); add one and it is.</summary>
    [Theory]
    [InlineData("edge-time")]
    [InlineData("edge-time-feldera")]
    public void JoinResidual_DateOverflow_IsRaisedOnlyForAPairThatExists(string family)
    {
        const string sql = "SELECT a.k, b.w FROM a JOIN b ON a.k = b.k AND a.x + INTERVAL '1' DAY > b.x";
        var aRow = A(1, Date("9999-12-31"), Stamp("2000-01-01 00:00:00"));
        ExpectFallback(string.Empty, family, sql, [("a", [aRow]), ("b", [B(2, Date("2000-01-01"))])]);
        ExpectFallback(DateRange, family, sql, [("a", [aRow]), ("b", [B(1, Date("2000-01-01"))])]);
    }

    // ---------------------------------------------------------------- malformed JSON, bad patterns

    [Theory]
    [InlineData("edge-text")]
    [InlineData("edge-text-feldera")]
    public void MalformedJson_AndABadPattern_AreFormatErrors(string family)
    {
        Expect("error FormatException: malformed JSON", family,
            "SELECT k, JSON_EXTRACT_STRING(x, '$.a') AS r FROM a", Tick("a", A(1, "{bad", 0L)));
        Expect("(n1, s'x')x1", family,
            "SELECT k, JSON_EXTRACT_STRING(x, '$.a') AS r FROM a", Tick("a", A(1, "{\"a\":\"x\"}", 0L)));
        ExpectFallback("error FormatException: invalid regular expression '('", family,
            "SELECT k FROM a WHERE REGEXP_LIKE('abc', x)", Tick("a", A(1, "(", 0L)));
    }
}
