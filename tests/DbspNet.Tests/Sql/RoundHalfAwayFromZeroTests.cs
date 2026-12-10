// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.Sql;

/// <summary>
/// <c>ROUND</c> of a DOUBLE rounds a midpoint away from zero (Calcite, PostgreSQL's numeric, DuckDB),
/// not to even as .NET's default does, and a NULL scale gives NULL. Checked on the single-query
/// compile, the typed compile, and the structural expression compiler on its own (which the batch
/// oracle and every expression the typed one cannot lower go through).
/// </summary>
public sealed class RoundHalfAwayFromZeroTests
{
    public enum Path
    {
        Query,
        Typed,
        Structural,
    }

    private static readonly string[] Ddl = ["CREATE TABLE t (id INT NOT NULL, x DOUBLE, d INT)"];

    // Binary-exact midpoints: 2.5, -2.5, 0.5 and 0.125 (at scale 2).
    private static readonly (object?[] Row, long Weight)[] Rows =
    [
        ([1, 2.5, 0], 1), ([2, -2.5, 0], 1), ([3, 0.5, 0], 1), ([4, 0.125, 2], 1), ([5, 1.25, null], 1),
    ];

    public static TheoryData<Path> Paths => new() { Path.Query, Path.Typed, Path.Structural };

    [Theory]
    [MemberData(nameof(Paths))]
    public void Round_OfAMidpoint_IsAwayFromZero(Path path)
    {
        var got = Run("SELECT id, ROUND(x) AS r FROM t", path);
        Assert.Equal(3.0, got[1]);
        Assert.Equal(-3.0, got[2]);
        Assert.Equal(1.0, got[3]);
    }

    [Theory]
    [MemberData(nameof(Paths))]
    public void Round_WithAScale_OfAMidpoint_IsAwayFromZero_AndANullScaleIsNull(Path path)
    {
        var got = Run("SELECT id, ROUND(x, d) AS r FROM t", path);
        Assert.Equal(3.0, got[1]);
        Assert.Equal(0.13, got[4]);
        Assert.Null(got[5]);
    }

    private static Dictionary<int, object?> Run(string sql, Path path)
    {
        var plan = PlanOptimizer.Optimize(SingleQueryEngine.Resolve(Ddl, sql));
        var current = new List<(object?[] Row, long Weight)>();
        switch (path)
        {
            case Path.Typed:
                {
                    Assert.True(TypedPlanCompiler.TryCompile(plan, out var q));
                    q!.Table("t").Push(Rows);
                    q.Step();
                    current.AddRange(q.Current);
                    break;
                }

            case Path.Query:
                {
                    var q = PlanToCircuit.Compile(plan);
                    q.Table("t").Push(Rows);
                    q.Step();
                    current.AddRange(q.Current.Select(kv => (kv.Key.ToArray(), kv.Value.Value)));
                    break;
                }

            default:
                {
                    var project = Assert.IsType<ProjectPlan>(plan);
                    var round = ExpressionCompiler.CompileScalar(project.Projections[1].Expression);
                    current.AddRange(Rows.Select(r => (new object?[] { r.Row[0], round(r.Row) }, r.Weight)));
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
