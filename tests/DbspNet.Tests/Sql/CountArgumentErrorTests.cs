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
/// programs raised. A column or a literal is still counted without being read. The same holds for
/// <c>x IS [NOT] NULL</c> of such an <c>x</c>, which the typed paths folded to its constant.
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

    /// <summary>Where a query runs: the serial query paths above, the parallel queries and the programs.</summary>
    public enum StepPath
    {
        TypedLinear,
        TypedTrace,
        Structural,
        ParallelTyped,
        ParallelStructural,
        Program,
        ParallelProgram,
    }

    public static TheoryData<StepPath, string> IsNullCases()
    {
        string[] queries =
        [
            "SELECT k, COUNT((i / z) IS NULL) AS c FROM t GROUP BY k",
            "SELECT COUNT((i / z) IS NOT NULL) AS c FROM t",
            "SELECT k, (i / z) IS NULL AS n FROM t",
            "SELECT k, (i / z) IS NOT NULL AS n FROM t",
            "SELECT k FROM t WHERE (i / z) IS NOT NULL",
            // Spelled with IS NULL and = by the parser; it raised on every path already.
            "SELECT k, (i / z) IS DISTINCT FROM NULL AS n FROM t",
        ];
        var data = new TheoryData<StepPath, string>();
        foreach (var query in queries)
        {
            foreach (var path in Enum.GetValues<StepPath>())
            {
                data.Add(path, query);
            }
        }

        return data;
    }

    /// <summary>
    /// <c>x IS [NOT] NULL</c> of a NOT NULL <c>x</c> is a constant, but an <c>x</c> that may raise is still
    /// evaluated, so a row it fails on fails the step on every path: in a <c>COUNT</c>, a projection and a filter.
    /// The typed paths, serial and parallel, folded it to the constant without evaluating <c>x</c>; the others raised.
    /// </summary>
    [Theory]
    [MemberData(nameof(IsNullCases))]
    public void IsNullOfARaisingOperand_FailsTheStep_OnEveryPath(StepPath path, string query)
    {
        var (insert, step, owner) = Open(query, path);
        using (owner)
        {
            insert([1, 5, 1]);
            insert([1, 6, 0]);
            var raised = Record.Exception(step);

            // A parallel circuit may gather its workers' failures in an AggregateException.
            Assert.IsType<DivideByZeroException>(raised is AggregateException { InnerExceptions: [var first, ..] } ? first : raised);
        }
    }

    /// <summary>On rows it does not fail on, <c>x IS [NOT] NULL</c> is still its constant.</summary>
    [Theory]
    [InlineData(CompilePath.TypedLinear)]
    [InlineData(CompilePath.TypedTrace)]
    [InlineData(CompilePath.Structural)]
    public void IsNullOfARaisingOperand_IsStillTheConstant(CompilePath path)
    {
        var q = Compile("SELECT k, COUNT((i / z) IS NULL) AS c, COUNT(*) FILTER (WHERE (i / z) IS NOT NULL) AS d FROM t GROUP BY k", path);
        q.Table("t").Insert(1, 5, 1);
        q.Table("t").Insert(1, 6, 2);
        q.Step();
        Assert.Equal(1, WeightOf(q.Current, 1, 2L, 2L));
        Assert.Equal(1, q.Current.Count);

        var p = Compile("SELECT k, (i / z) IS NULL AS n, (i / z) IS NOT NULL AS m FROM t WHERE (i / z) IS NOT NULL", path);
        p.Table("t").Insert(1, 5, 1);
        p.Step();
        Assert.Equal(1, WeightOf(p.Current, 1, false, true));
        Assert.Equal(1, p.Current.Count);
    }

    private static (Action<object?[]> Insert, Action Step, IDisposable? Owner) Open(string query, StepPath path)
    {
        switch (path)
        {
            case StepPath.TypedLinear or StepPath.TypedTrace or StepPath.Structural:
                {
                    var q = Compile(query, Enum.Parse<CompilePath>(path.ToString()));
                    return (row => q.Table("t").Insert(row), q.Step, null);
                }

            case StepPath.ParallelTyped:
                {
                    Assert.True(TypedPlanCompiler.TryCompileParallel(Plan(query), 2, out var q));
                    return (row => q!.Table("t").Insert(row), q!.Step, q);
                }

            case StepPath.ParallelStructural:
                {
                    Assert.True(PlanToCircuit.TryCompileParallel(Plan(query), 2, out var q));
                    return (row => q!.Table("t").Insert(row), q!.Step, q);
                }

            case StepPath.Program:
                {
                    var program = SqlProgram.Compile([.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" });
                    return (row => program.Table("t").Insert(row), program.Step, null);
                }

            default:
                {
                    Assert.True(SqlProgram.TryCompileParallel(
                        [.. Ddl, "CREATE VIEW v AS " + query], new HashSet<string>(StringComparer.Ordinal) { "v" }, 2, out var program));
                    return (row => program!.Table("t").Insert(row), program!.Step, program);
                }
        }
    }

    private static LogicalPlan Plan(string query)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var s in Ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
    }
}
