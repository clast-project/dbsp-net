// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Sql;

/// <summary>
/// <c>POWER</c>, <c>SQRT</c> and the variance and standard deviation aggregates compute in DOUBLE, so a
/// DECIMAL argument is cast to DOUBLE, as <c>LN</c>, <c>EXP</c> and <c>LOG</c> cast theirs. They read the
/// DECIMAL's CLR value instead: <c>POWER(d, 2)</c> and <c>SQRT(d)</c> failed to compile ("No coercion
/// operator is defined between types 'Decimal128' and 'Double'"), and <c>STDDEV_SAMP(d)</c> failed the
/// step with an <see cref="InvalidCastException"/>.
/// </summary>
public class DecimalDoubleFunctionTests
{
    private static readonly string[] Ddl = ["CREATE TABLE m (k INT NOT NULL, d DECIMAL(10,2) NOT NULL, e DECIMAL(5,1))"];

    public enum CompilePath
    {
        Query,
        Structural,
        Program,
    }

    [Theory]
    [InlineData(CompilePath.Query)]
    [InlineData(CompilePath.Structural)]
    [InlineData(CompilePath.Program)]
    public void PowerAndSqrt_OfADecimal(CompilePath path)
    {
        var rows = Run("SELECT k, POWER(d, 2) AS p, POWER(2, e) AS q, POWER(d, e) AS r, SQRT(d) AS s FROM m", path, [[1, "2.25", "0.5"]]);
        Assert.Equal([1, 5.0625, Math.Pow(2, 0.5), Math.Pow(2.25, 0.5), 1.5], Assert.Single(rows));

        // A NULL argument gives NULL.
        rows = Run("SELECT k, POWER(2, e) AS q, POWER(d, e) AS r FROM m", path, [[2, "4.00", null]]);
        Assert.Equal([2, null, null], Assert.Single(rows));
    }

    /// <summary>The four moments of a DECIMAL, grouped and global, are those of its DOUBLE values, as rows
    /// come and go.</summary>
    [Theory]
    [InlineData(CompilePath.Query)]
    [InlineData(CompilePath.Structural)]
    [InlineData(CompilePath.Program)]
    public void TheVarianceAggregates_OfADecimal(CompilePath path)
    {
        const string Moments = "STDDEV_SAMP({0}) AS a, STDDEV_POP({0}) AS b, VAR_SAMP({0}) AS c, VAR_POP({0}) AS v, STDDEV({0}) AS s, VARIANCE({0}) AS w";
        object?[][] rows = [[1, "2.25", "0.5"], [1, "4.00", null], [1, "9.75", "3.5"], [2, "1.50", "1.5"]];
        foreach (var group in new[] { ("k, ", " GROUP BY k"), (string.Empty, string.Empty) })
        {
            var ofDecimal = $"SELECT {group.Item1}{string.Format(System.Globalization.CultureInfo.InvariantCulture, Moments, "d")}, {string.Format(System.Globalization.CultureInfo.InvariantCulture, Moments.Replace("AS ", "AS e", StringComparison.Ordinal), "e")} FROM m{group.Item2}";
            var ofDouble = $"SELECT {group.Item1}{string.Format(System.Globalization.CultureInfo.InvariantCulture, Moments, "CAST(d AS DOUBLE)")}, {string.Format(System.Globalization.CultureInfo.InvariantCulture, Moments.Replace("AS ", "AS e", StringComparison.Ordinal), "CAST(e AS DOUBLE)")} FROM m{group.Item2}";
            var got = Run(ofDecimal, path, rows, deletes: [rows[0]]);
            var expected = Run(ofDouble, path, rows, deletes: [rows[0]]);
            Assert.Equal(Text(expected), Text(got));
            Assert.NotEmpty(got);
        }

        // One exact case: 2.25 and 4.00 have a sample variance of 1.53125.
        var exact = Run("SELECT VAR_SAMP(d) AS c, VAR_POP(d) AS v FROM m", path, [[1, "2.25", null], [1, "4.00", null]]);
        Assert.Equal([1.53125, 0.765625], Assert.Single(exact));
    }

    /// <summary>...and as window functions, over a partition and over a frame.</summary>
    [Theory]
    [InlineData(CompilePath.Query)]
    [InlineData(CompilePath.Structural)]
    [InlineData(CompilePath.Program)]
    public void TheVarianceAggregates_OfADecimal_OverAWindow(CompilePath path)
    {
        object?[][] rows = [[1, "2.25", "0.5"], [1, "4.00", null], [1, "9.75", "3.5"], [2, "1.50", "1.5"]];
        foreach (var window in new[] { "PARTITION BY k", "PARTITION BY e ORDER BY k RANGE BETWEEN 1 PRECEDING AND CURRENT ROW" })
        {
            var sql = $"SELECT k, e, STDDEV_SAMP(#) OVER ({window}) AS a, STDDEV_POP(#) OVER ({window}) AS b, "
                + $"VAR_SAMP(#) OVER ({window}) AS c, VAR_POP(#) OVER ({window}) AS v FROM m";
            List<string> Of(string argument) => Text(Run(sql.Replace("#", argument, StringComparison.Ordinal), path, rows, deletes: [rows[0]]));
            var got = Of("d");
            Assert.Equal(Of("CAST(d AS DOUBLE)"), got);
            Assert.Equal(3, got.Count);
        }
    }

    /// <summary>The DECIMAL argument is cast in the plan, so every path, the batch evaluator included, reads
    /// a DOUBLE; other numeric arguments keep their plans.</summary>
    [Fact]
    public void ADecimalArgument_IsCastToDouble_InThePlan()
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(Ddl[0]));
        var project = Assert.IsType<ProjectPlan>(((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT POWER(d, k) AS p, SQRT(d) AS s FROM m"))).Query);
        var power = Assert.IsType<ResolvedFunctionCall>(project.Projections[0].Expression);
        Assert.IsType<ResolvedCast>(power.Arguments[0]);
        Assert.IsType<ResolvedColumn>(power.Arguments[1]);
        Assert.IsType<ResolvedCast>(Assert.IsType<ResolvedFunctionCall>(project.Projections[1].Expression).Arguments[0]);

        var grouped = Assert.IsType<ProjectPlan>(((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT STDDEV(d) AS s, STDDEV(k) AS t FROM m"))).Query);
        var aggregate = Assert.IsType<AggregatePlan>(grouped.Input);
        Assert.IsType<ResolvedCast>(aggregate.Aggregates[0].Argument);
        Assert.IsType<ResolvedColumn>(aggregate.Aggregates[1].Argument);
    }

    /// <summary>The view's rows after inserting <paramref name="rows"/> and then deleting
    /// <paramref name="deletes"/>; each is there once.</summary>
    private static List<object?[]> Run(string query, CompilePath path, object?[][] rows, object?[][]? deletes = null)
    {
        List<(object?[] Row, long Weight)> view;
        if (path == CompilePath.Program)
        {
            var program = SqlProgram.Compile([.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" });
            Step(program.Table("m").Insert, program.Table("m").Delete, program.Step, rows, deletes);
            view = [.. program.Outputs["v"].CurrentView.Select(e => (e.Key.ToArray(), e.Value.Value))];
        }
        else
        {
            var resolver = new Resolver(new Catalog());
            resolver.Resolve(Parser.ParseStatement(Ddl[0]));
            var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
            var q = PlanToCircuit.Compile(plan, options: new CompileOptions { ShareArrangements = path == CompilePath.Structural, StoredOutput = true });
            Step(q.Table("m").Insert, q.Table("m").Delete, q.Step, rows, deletes);
            view = [.. q.CurrentView.Select(e => (e.Key.ToArray(), e.Value.Value))];
        }

        Assert.All(view, e => Assert.Equal(1, e.Weight));
        return [.. view.Select(e => e.Row)];
    }

    private static List<string> Text(List<object?[]> rows) =>
        [.. rows.Select(r => string.Join("|", r.Select(c => c is double d ? d.ToString("R", System.Globalization.CultureInfo.InvariantCulture) : Convert.ToString(c, System.Globalization.CultureInfo.InvariantCulture) ?? "NULL"))).Order(StringComparer.Ordinal)];

    private static void Step(Action<object?[]> insert, Action<object?[]> delete, Action step, object?[][] rows, object?[][]? deletes)
    {
        foreach (var row in rows)
        {
            insert(row);
        }

        step();
        if (deletes is not null)
        {
            foreach (var row in deletes)
            {
                delete(row);
            }

            step();
        }
    }
}
