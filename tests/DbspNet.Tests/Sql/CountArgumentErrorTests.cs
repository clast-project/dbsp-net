// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Sql;

/// <summary>
/// <c>COUNT(x)</c> of a NOT NULL <c>x</c> that may raise (<c>COUNT(i / z)</c>) evaluates <c>x</c> on
/// every path, so a row it fails on fails the step (docs/design-data-errors.md). The typed paths
/// counted such a row without evaluating <c>x</c>, as <c>COUNT(*)</c>, while the structural path and
/// programs raised. A column or a literal is still counted without being read.
/// </summary>
public class CountArgumentErrorTests
{
    private static readonly string[] Ddl = ["CREATE TABLE t (k INT NOT NULL, i INT NOT NULL, z INT NOT NULL)"];

    public enum CompilePath
    {
        TypedLinear,
        TypedTrace,
        Structural,
    }

    private static CompiledQuery Compile(string query, CompilePath path)
    {
        var prior = LinearAggregateMode.Enabled;
        LinearAggregateMode.Enabled = path == CompilePath.TypedLinear;
        try
        {
            var catalog = new Catalog();
            var resolver = new Resolver(catalog);
            foreach (var s in Ddl)
            {
                resolver.Resolve(Parser.ParseStatement(s));
            }

            var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
            return PlanToCircuit.Compile(plan, options: new CompileOptions { ShareArrangements = path == CompilePath.Structural });
        }
        finally
        {
            LinearAggregateMode.Enabled = prior;
        }
    }

    private static long WeightOf(ZSet<StructuralRow, Z64> z, params object?[] row) =>
        z.WeightOf(new StructuralRow(row)).Value;

    [Theory]
    [InlineData(CompilePath.TypedLinear, "SELECT k, COUNT(i / z) AS c FROM t GROUP BY k")]
    [InlineData(CompilePath.TypedTrace, "SELECT k, COUNT(i / z) AS c FROM t GROUP BY k")]
    [InlineData(CompilePath.Structural, "SELECT k, COUNT(i / z) AS c FROM t GROUP BY k")]
    [InlineData(CompilePath.TypedLinear, "SELECT COUNT(i / z) AS c FROM t")]
    [InlineData(CompilePath.TypedTrace, "SELECT COUNT(i / z) AS c FROM t")]
    [InlineData(CompilePath.Structural, "SELECT COUNT(i / z) AS c FROM t")]
    [InlineData(CompilePath.TypedLinear, "SELECT k, MIN(i), COUNT(i / z) AS c FROM t GROUP BY k")]
    [InlineData(CompilePath.TypedTrace, "SELECT k, MIN(i), COUNT(i / z) AS c FROM t GROUP BY k")]
    public void ARaisingArgument_FailsTheStep_OnEveryPath(CompilePath path, string query)
    {
        var q = Compile(query, path);
        q.Table("t").Insert(1, 5, 1);
        q.Table("t").Insert(1, 6, 0);
        Assert.Throws<DivideByZeroException>(q.Step);
    }

    [Theory]
    [InlineData(CompilePath.TypedLinear)]
    [InlineData(CompilePath.TypedTrace)]
    [InlineData(CompilePath.Structural)]
    public void AnArgument_IsCountedRowByRow(CompilePath path)
    {
        var q = Compile("SELECT k, COUNT(i / z) AS c, COUNT(i) AS n, COUNT(1) AS o FROM t GROUP BY k", path);
        q.Table("t").Insert(1, 5, 1);
        q.Table("t").Insert(1, 6, 2);
        q.Table("t").Insert(2, 7, 7);
        q.Step();
        Assert.Equal(1, WeightOf(q.Current, 1, 2L, 2L, 2L));
        Assert.Equal(1, WeightOf(q.Current, 2, 1L, 1L, 1L));
        Assert.Equal(2, q.Current.Count);

        q.Table("t").Delete(1, 5, 1);
        q.Step();
        Assert.Equal(-1, WeightOf(q.Current, 1, 2L, 2L, 2L));
        Assert.Equal(1, WeightOf(q.Current, 1, 1L, 1L, 1L));
        Assert.Equal(2, q.Current.Count);
    }

    [Fact]
    public void AProgram_FailsTheStep()
    {
        var program = SqlProgram.Compile(
            [.. Ddl, "CREATE VIEW v AS SELECT k, COUNT(i / z) AS c FROM t GROUP BY k"],
            new HashSet<string>(StringComparer.Ordinal) { "v" });
        program.Inputs["t"].Push([([1, 5, 0], 1)]);
        Assert.Throws<DivideByZeroException>(program.Step);
    }
}
