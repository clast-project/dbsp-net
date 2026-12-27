// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Layers that read a column of the one below twice (x + x over x + x). Put into each other they double with each layer,
/// so beyond a size a projection stays one of its own (<see cref="ExpressionRewriter.IsBetterApart"/>). Below it the layers
/// are one projection as ever. The answers are computed here from the raw rows.
/// </summary>
[Collection("StarJoin")]
public class RepeatedExpressionsTests(Xunit.Abstractions.ITestOutputHelper output)
{
    private const int Layers = 16;

    private static readonly HashSet<string> Views = ["v"];

    private static readonly string[] Tables =
    [
        "CREATE TABLE t (k INT NOT NULL, x INT)",
        "CREATE TABLE u (k INT NOT NULL, w INT)",
    ];

    private static readonly (int K, int? X)[] T = [.. Enumerable.Range(0, 40).Select(k => (k, k % 5 == 4 ? (int?)null : k * 7 % 11))];

    private static readonly (int K, int W)[] U = [.. Enumerable.Range(0, 64).Select(i => (i * 16, i + 1))];

    private static int? Value(int? x, int layers = Layers)
    {
        for (var i = 0; i < layers; i++)
        {
            x = (x + x) % 1000;
        }

        return x;
    }

    private static int? W(int? k) => U.Where(u => u.K == k).Select(u => (int?)u.W).SingleOrDefault();

    /// <summary>A query that ends in <paramref name="select"/>, which reads z (k, x): the layers over <paramref name="from"/>,
    /// as tables derived one from the other or as a chain of WITH.</summary>
    private static string Query(string from, string select, bool with, int layers = Layers)
    {
        if (with)
        {
            var chain = Enumerable.Range(1, layers).Select(i => $"q{i} AS (SELECT k, (x + x) % 1000 AS x FROM q{i - 1})");
            return $"WITH q0 AS (SELECT * FROM {from} AS q), {string.Join(", ", chain)} {select.Replace("$z", $"q{layers} AS z", StringComparison.Ordinal)}";
        }

        for (var i = 0; i < layers; i++)
        {
            from = $"(SELECT k, (x + x) % 1000 AS x FROM {from} AS q{i})";
        }

        return select.Replace("$z", $"{from} AS z", StringComparison.Ordinal);
    }

    private static readonly Dictionary<string, (string From, string Select, Func<IEnumerable<object?[]>> Rows)> Queries = new(StringComparer.Ordinal)
    {
        ["plain"] = ("t", "SELECT z.k, z.x FROM $z", () => T.Select(t => new object?[] { t.K, Value(t.X) })),
        ["where"] = ("t", "SELECT z.k FROM $z WHERE z.x > 300", () => T.Where(t => Value(t.X) > 300).Select(t => new object?[] { t.K })),
        ["group"] = ("t", "SELECT z.x, COUNT(*) AS n FROM $z GROUP BY z.x", () => T.GroupBy(t => Value(t.X)).Select(g => new object?[] { g.Key, (long)g.Count() })),
        ["join"] = ("t", "SELECT z.k, u.w FROM $z JOIN u ON z.x = u.k", () => T.Where(t => W(Value(t.X)) is not null).Select(t => new object?[] { t.K, W(Value(t.X)) })),
        ["left"] = ("t", "SELECT z.k, u.w FROM $z LEFT JOIN u ON z.x = u.k", () => T.Select(t => new object?[] { t.K, W(Value(t.X)) })),

        // The key of the second join is computed from what the first may have padded: is there a value many rows share?
        ["left-twice"] = (
            "(SELECT t.k, u.w AS x FROM t LEFT JOIN u ON t.k = u.k)",
            "SELECT z.k, u.w FROM $z LEFT JOIN u ON z.x = u.k",
            () => T.Select(t => new object?[] { t.K, W(Value(W(t.K))) })),
    };

    public static TheoryData<string, bool> All()
    {
        var all = new TheoryData<string, bool>();
        foreach (var q in Queries.Keys)
        {
            all.Add(q, false);
            all.Add(q, true);
        }

        return all;
    }

    private static string[] Lines(IEnumerable<object?[]> rows) => [.. rows.Select(r => string.Join('|', r)).Order(StringComparer.Ordinal)];

    private static string[] Lines(ZSet<StructuralRow, Z64> view, int width) =>
        Lines(view.SelectMany(e => Enumerable.Repeat(Enumerable.Range(0, width).Select(c => e.Key[c]).ToArray(), checked((int)e.Value.Value))));

    private static LogicalPlan Optimized(string sql)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var ddl in Tables)
        {
            resolver.Resolve(Parser.ParseStatement(ddl));
        }

        return PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query);
    }

    private static IEnumerable<LogicalPlan> Nodes(LogicalPlan plan) => PlanColumnLiveness.Children(plan).SelectMany(Nodes).Prepend(plan);

    private static int Size(LogicalPlan plan) => Nodes(plan).Sum(n => n switch
    {
        ProjectPlan p => p.Projections.Sum(i => ExpressionRewriter.Size(i.Expression)),
        FilterPlan f => ExpressionRewriter.Size(f.Predicate),
        _ => 0,
    });

    [Theory]
    [MemberData(nameof(All))]
    public void Layers_AreCompiledInOnesThatStaySmall(string query, bool with)
    {
        var (from, select, rows) = Queries[query];
        var sql = Query(from, select, with);
        if (!with)
        {
            Assert.InRange(Size(Optimized(sql)), 1, 10_000);
        }

        string[] program = [.. Tables, $"CREATE VIEW v AS {sql}"];
        var expected = Lines(rows());

        var before = GC.GetAllocatedBytesForCurrentThread();
        var serial = SqlProgram.Compile(program, Views);
        var one = GC.GetAllocatedBytesForCurrentThread() - before;
        Fill(serial.Table);
        serial.Step();
        Assert.Equal(expected, Lines(serial.Outputs["v"].CurrentView, serial.Outputs["v"].Schema.Count));

        before = GC.GetAllocatedBytesForCurrentThread();
        Assert.True(SqlProgram.TryCompileParallel(program, Views, 3, out var compiled));
        var many = GC.GetAllocatedBytesForCurrentThread() - before;
        using var parallel = compiled!;
        Fill(parallel.Table);
        parallel.Step();
        Assert.Equal(expected, Lines(parallel.Outputs["v"].CurrentView, parallel.Outputs["v"].Schema.Count));

        // 5 and 9 MB; more than 60 where one place alone puts the layers into each other.
        output.WriteLine($"{one >> 10} KB, {many >> 10} KB");
        Assert.InRange(one, 0, 30 << 20);
        Assert.InRange(many, 0, 30 << 20);
    }

    /// <summary>Few layers are one projection, and a filter goes past them.</summary>
    [Theory]
    [InlineData(4, 1)]
    [InlineData(7, 1)]
    [InlineData(8, 2)]
    public void FewLayers_AreOneProjection(int layers, int projections)
    {
        var plan = Optimized(Query("t", "SELECT z.k, z.x FROM $z", with: false, layers));
        Assert.Equal(projections, Nodes(plan).Count(n => n is ProjectPlan));
        var filtered = Optimized(Query("t", "SELECT z.k, z.x FROM $z WHERE z.x > 300", with: false, layers));
        Assert.Equal(projections == 1, Nodes(filtered).OfType<FilterPlan>().Single().Input is ScanPlan);
    }

    /// <summary>A column or a literal is as well read as computed, and an expression that is read once is computed once.</summary>
    [Fact]
    public void WhatIsReadOnceOrIsAColumn_NeverStaysApart()
    {
        var sum = string.Join(" + ", Enumerable.Repeat("x", 1_200));
        Assert.Single(Nodes(Optimized($"SELECT k, y + 1 AS z FROM (SELECT k, {sum} AS y FROM t) AS q")).OfType<ProjectPlan>());
        Assert.Equal(2, Nodes(Optimized($"SELECT k, y + 1 AS z, y - 1 AS w FROM (SELECT k, {sum} AS y FROM t) AS q")).OfType<ProjectPlan>().Count());
        Assert.Single(Nodes(Optimized($"SELECT {sum} AS y FROM (SELECT k + 1 AS k, x FROM t) AS q")).OfType<ProjectPlan>());
        Assert.Single(Nodes(Optimized($"SELECT {sum} AS y FROM (SELECT k + 1 AS k, 7 AS x FROM t) AS q")).OfType<ProjectPlan>());
    }

    /// <summary>Left joins of one star with layers between the first and the second: few are computed in the star, for many it
    /// begins above them.</summary>
    [Theory]
    [InlineData(4, 3)]
    [InlineData(Layers, 2)]
    public void Star_BeginsAboveTheLayers(int layers, int members)
    {
        var prev = StarJoinMode.Enabled;
        StarJoinMode.Enabled = true;
        try
        {
            var sql = Query("(SELECT t.k, t.x + COALESCE(u.w, 0) * 0 AS x FROM t LEFT JOIN u ON t.k = u.k)", "SELECT z.k, z.x, a.w, b.w AS w2 FROM $z LEFT JOIN u a ON z.k = a.k LEFT JOIN u b ON z.k = b.k", with: false, layers);
            var options = new CompileOptions { BroadcastMaxRows = 100, RelationRowCounts = new Dictionary<string, long> { ["t"] = 10_000_000, ["u"] = 10 } };
            var p = SqlProgram.Compile([.. Tables, $"CREATE VIEW v AS {sql}"], Views, options: options);
            Assert.Equal(members, Assert.Single(p.Circuit.Operators.OfType<StarLeftJoinOp>()).MemberCount);
            Fill(p.Table);
            p.Step();
            Assert.Equal(Lines(T.Select(t => new object?[] { t.K, Value(t.X, layers), W(t.K), W(t.K) })), Lines(p.Outputs["v"].CurrentView, 4));
        }
        finally
        {
            StarJoinMode.Enabled = prev;
        }
    }

    private static void Fill(Func<string, object> table)
    {
        Push(table("t"), T.Select(t => (new object?[] { t.K, t.X }, 1L)).ToList());
        Push(table("u"), U.Select(u => (new object?[] { u.K, u.W }, 1L)).ToList());
    }

    private static void Push(object table, List<(object?[] Row, long Weight)> rows)
    {
        switch (table)
        {
            case TableInput t: t.Push(rows); break;
            case ShardedTableInput s: s.Push(rows); break;
            default: throw new InvalidOperationException();
        }
    }
}
