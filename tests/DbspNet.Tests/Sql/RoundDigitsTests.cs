// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Clast.DatabaseDecimal;
using Clast.DatabaseDecimal.Text;
using Clast.DatabaseDecimal.Values;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.Sql;

/// <summary>
/// <c>ROUND(x, digits)</c> of a DOUBLE, REAL or DECIMAL takes any number of digits. A DOUBLE or REAL
/// to fewer than 0 or more than 15 failed the step with an <see cref="ArgumentOutOfRangeException"/>
/// (<c>Math.Round</c> takes 0 to 15), and a DECIMAL to 39 or more digits fewer than its scale with an
/// <see cref="IndexOutOfRangeException"/>. A BIGINT number of digits past INTEGER fails the step; it
/// was narrowed unchecked. NULL digits give NULL, and the result is typed nullable when they are: it
/// was typed as the value, so <c>COUNT(ROUND(x, n))</c> counted the NULLs on the typed path. Checked
/// on the single-query compile, the typed compile, the structural expression compiler on its own, and
/// a program.
/// </summary>
public sealed class RoundDigitsTests
{
    public enum Path
    {
        Query,
        Typed,
        Structural,
        Program,
    }

    // The typed compile takes no REAL column, so the REALs have a table of their own.
    private static readonly string[] Ddl =
    [
        "CREATE TABLE t (id INT NOT NULL, x DOUBLE NOT NULL, i INT NOT NULL, b BIGINT NOT NULL, m DECIMAL(10,2) NOT NULL, n BIGINT)",
        "CREATE TABLE r (id INT NOT NULL, f REAL NOT NULL, n BIGINT)",
    ];

    // n: -2, -1 (two midpoints), 20 (a DOUBLE with a digit there), -400, NULL.
    private static readonly (object?[] Row, long Weight)[] Rows =
    [
        ([1, 1234.5678, 1234, 1234567L, D("1234.56"), -2L], 1),
        ([2, 15.0, 15, 15L, D("15.00"), -1L], 1),
        ([3, -25.0, -25, -25L, D("-25.00"), -1L], 1),
        ([4, 1.2345678901234567e-17, 0, 0L, D("0.00"), 20L], 1),
        ([5, 1234.5678, 1234, 1234567L, D("1234.56"), -400L], 1),
        ([6, 1234.5678, 1234, 1234567L, D("1234.56"), 400L], 1),
        ([7, 1234.5678, 1234, 1234567L, D("1234.56"), null], 1),
    ];

    private static readonly (object?[] Row, long Weight)[] RealRows =
    [
        ([1, 1234.5678f, -2L], 1),
        ([2, 15f, -1L], 1),
        ([3, -25f, -1L], 1),
        ([4, 1.5f, 20L], 1),
        ([5, 1234.5678f, -400L], 1),
        ([6, 1234.5678f, 400L], 1),
        ([7, 1234.5678f, null], 1),
    ];

    public static TheoryData<Path> Paths => new() { Path.Query, Path.Typed, Path.Structural, Path.Program };

    public static TheoryData<Path> RealPaths => new() { Path.Query, Path.Structural, Path.Program };

    [Theory]
    [MemberData(nameof(Paths))]
    public void ADouble_RoundsToAnyNumberOfDigits(Path path)
    {
        var got = Run("SELECT id, ROUND(x, n) AS r FROM t", path);
        Assert.Equal(1200.0, got[1]);
        Assert.Equal(20.0, got[2]);
        Assert.Equal(-30.0, got[3]);
        Assert.Equal(1.235e-17, got[4]);
        Assert.Equal(0.0, got[5]);
        Assert.Equal(1234.5678, got[6]);
        Assert.Null(got[7]);
    }

    [Theory]
    [MemberData(nameof(RealPaths))]
    public void AReal_RoundsToAnyNumberOfDigits(Path path)
    {
        var got = Run("SELECT id, ROUND(f, n) AS r FROM r", path, RealRows, "r");
        Assert.Equal(1200f, got[1]);
        Assert.Equal(20f, got[2]);
        Assert.Equal(-30f, got[3]);
        Assert.Equal(1.5f, got[4]);
        Assert.Equal(0f, got[5]);
        Assert.Equal(1234.5678f, got[6]);
        Assert.Null(got[7]);
    }

    [Theory]
    [MemberData(nameof(Paths))]
    public void ADecimal_RoundsToAnyNumberOfDigits(Path path)
    {
        var got = Run("SELECT id, ROUND(m, n) AS r FROM t", path);
        Assert.Equal(D("1200.00"), got[1]);
        Assert.Equal(D("20.00"), got[2]);
        Assert.Equal(D("-30.00"), got[3]);
        Assert.Equal(D("0.00"), got[5]);
        Assert.Equal(D("1234.56"), got[6]);
        Assert.Null(got[7]);

        got = Run("SELECT id, ROUND(m, -40) AS r FROM t", path);
        Assert.Equal(D("0.00"), got[1]);
    }

    /// <summary>Literal numbers of digits, as most queries write them.</summary>
    [Theory]
    [MemberData(nameof(Paths))]
    public void LiteralNumbersOfDigits(Path path)
    {
        Assert.Equal(1230.0, Run("SELECT id, ROUND(x, -1) AS r FROM t", path)[1]);
        Assert.Equal(1234.5678, Run("SELECT id, ROUND(x, 16) AS r FROM t", path)[1]);
        Assert.Equal(1234.5678, Run("SELECT id, ROUND(x, 400) AS r FROM t", path)[1]);
        Assert.Equal(0.0, Run("SELECT id, ROUND(x, -400) AS r FROM t", path)[1]);
        Assert.Equal(D("1230.00"), Run("SELECT id, ROUND(m, -1) AS r FROM t", path)[1]);
    }

    /// <summary>A BIGINT number of digits past INTEGER fails the step (it was narrowed, so 2^32 + 1 rounded
    /// to 1 digit).</summary>
    [Theory]
    [MemberData(nameof(Paths))]
    public void ABigintNumberOfDigits_PastInteger_Raises(Path path)
    {
        foreach (var n in new[] { 4294967297L, -4294967297L })
        {
            (object?[] Row, long Weight)[] rows = [([1, 1234.5678, 1234, 1234567L, D("1234.56"), n], 1)];
            Assert.IsType<OverflowException>(Record.Exception(() => Run("SELECT id, ROUND(x, n) AS r FROM t", path, rows)));
            Assert.IsType<OverflowException>(Record.Exception(() => Run("SELECT id, ROUND(m, n) AS r FROM t", path, rows)));
        }

        Assert.IsType<OverflowException>(Record.Exception(() => Run("SELECT id, ROUND(x, 4294967297) AS r FROM t", path)));
    }

    /// <summary>NULL digits give NULL, so the result is nullable when they are, and COUNT does not count it.
    /// An integer is returned as it is, NULL digits or not (nothing to round, as in Feldera).</summary>
    [Fact]
    public void TheResult_IsNullable_WhenTheNumberOfDigitsIs()
    {
        var plan = SingleQueryEngine.Resolve(Ddl, "SELECT ROUND(x, n) AS a, ROUND(m, n) AS b, ROUND(x, 2) AS c, ROUND(i, n) AS d FROM t");
        Assert.Equal([true, true, false, false], Enumerable.Range(0, plan.Schema.Count).Select(c => plan.Schema[c].Type.Nullable));

        foreach (var linear in new[] { true, false })
        {
            var prior = LinearAggregateMode.Enabled;
            LinearAggregateMode.Enabled = linear;
            try
            {
                var q = PlanToCircuit.Compile(PlanOptimizer.Optimize(SingleQueryEngine.Resolve(
                    Ddl, "SELECT COUNT(ROUND(x, n)) AS a, COUNT(ROUND(m, n)) AS b FROM t")));
                q.Table("t").Push(Rows);
                q.Step();
                var (row, weight) = Assert.Single(q.Current);
                Assert.Equal(1, weight.Value);
                Assert.Equal([6L, 6L], row.ToArray());
            }
            finally
            {
                LinearAggregateMode.Enabled = prior;
            }
        }
    }

    private static Decimal128 D(string text) => DecimalText.ParseDecimal128(text, DecimalType.Numeric(10, 2));

    private static Dictionary<int, object?> Run(string sql, Path path, (object?[] Row, long Weight)[]? rows = null, string table = "t")
    {
        rows ??= Rows;
        var current = new List<(object?[] Row, long Weight)>();
        switch (path)
        {
            case Path.Program:
                {
                    var program = SqlProgram.Compile([.. Ddl, "CREATE VIEW v AS " + sql], new HashSet<string>(StringComparer.Ordinal) { "v" });
                    program.Table(table).Push(rows);
                    program.Step();
                    current.AddRange(program.Outputs["v"].CurrentView.Select(kv => (kv.Key.ToArray(), kv.Value.Value)));
                    break;
                }

            case Path.Typed:
                {
                    Assert.True(TypedPlanCompiler.TryCompile(PlanOptimizer.Optimize(SingleQueryEngine.Resolve(Ddl, sql)), out var q));
                    q!.Table(table).Push(rows);
                    q.Step();
                    current.AddRange(q.Current);
                    break;
                }

            case Path.Query:
                {
                    var q = PlanToCircuit.Compile(PlanOptimizer.Optimize(SingleQueryEngine.Resolve(Ddl, sql)));
                    q.Table(table).Push(rows);
                    q.Step();
                    current.AddRange(q.Current.Select(kv => (kv.Key.ToArray(), kv.Value.Value)));
                    break;
                }

            default:
                {
                    var project = Assert.IsType<ProjectPlan>(PlanOptimizer.Optimize(SingleQueryEngine.Resolve(Ddl, sql)));
                    var round = ExpressionCompiler.CompileScalar(project.Projections[1].Expression);
                    current.AddRange(rows.Select(r => (new object?[] { r.Row[0], round(r.Row) }, r.Weight)));
                    break;
                }
        }

        var result = new Dictionary<int, object?>();
        foreach (var (row, w) in current)
        {
            Assert.Equal(1, w);
            result.Add((int)row[0]!, row[1]);
        }

        return result;
    }
}
