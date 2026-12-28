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

    // Read twice, a column of this is computed once in a projection of its own.
    private static readonly string Big = Sum("x", 256);

    private static string Sum(string column, int terms) => string.Join(" + ", Enumerable.Repeat(column, terms));

    private static readonly Dictionary<string, (string Sql, Func<IEnumerable<object?[]>> Rows)> Filtered = new(StringComparer.Ordinal)
    {
        ["join"] = (
            $"SELECT k, w FROM (SELECT t.k, u.w, {Sum("t.x", 256)} AS y FROM t JOIN u ON t.k = u.k) AS q WHERE y + y > 0 AND w = 2",
            () => T.Where(t => t.X > 0 && W(t.K) == 2).Select(t => new object?[] { t.K, 2 })),
        ["rank"] = (
            $"WITH q AS (SELECT k, {Big} AS y, ROW_NUMBER() OVER (PARTITION BY k % 4 ORDER BY k DESC) AS rn FROM t) SELECT k, y FROM q WHERE rn = 1 AND y + y > 0",
            () => T.GroupBy(t => t.K % 4).Select(g => g.MaxBy(t => t.K)).Where(t => t.X > 0).Select(t => new object?[] { t.K, t.X * 256 })),

        // 100 / x raises where x = 0.
        ["not read"] = (
            $"SELECT k, y + y AS z FROM (SELECT k, {Big} AS y, 100 / x AS boom FROM t) AS q",
            () => T.Select(t => new object?[] { t.K, t.X * 512 })),
        ["not read over a filter"] = (
            $"SELECT k FROM (SELECT 100 / x AS boom, k, {Big} AS y FROM t) AS q WHERE y + y > 600",
            () => T.Where(t => t.X * 512 > 600).Select(t => new object?[] { t.K })),
    };

    public static TheoryData<string> AllFiltered() => [.. Filtered.Keys];

    [Theory]
    [MemberData(nameof(AllFiltered))]
    public void WhatStaysApart_GivesTheRows(string query)
    {
        var (sql, rows) = Filtered[query];
        Assert.Equal(2, Nodes(Optimized(sql)).OfType<ProjectPlan>().Count(p => p.Projections.Any(i => i.Expression is not ResolvedColumn) || p.Input is FilterPlan));
        var expected = Lines(rows());
        Assert.NotEmpty(expected);

        string[] program = [.. Tables, $"CREATE VIEW v AS {sql}"];
        var serial = SqlProgram.Compile(program, Views);
        Fill(serial.Table);
        serial.Step();
        Assert.Equal(expected, Lines(serial.Outputs["v"].CurrentView, serial.Outputs["v"].Schema.Count));

        Assert.True(SqlProgram.TryCompileParallel(program, Views, 3, out var compiled));
        using var parallel = compiled!;
        Fill(parallel.Table);
        parallel.Step();
        Assert.Equal(expected, Lines(parallel.Outputs["v"].CurrentView, parallel.Outputs["v"].Schema.Count));
    }

    /// <summary>The conjunct beside the big one keeps rows out of the join, and makes the rank a TOP-K, as without the big one.</summary>
    [Fact]
    public void TheOtherConjuncts_GoBelow()
    {
        var join = Nodes(Optimized(Filtered["join"].Sql)).OfType<JoinPlan>().Single();
        Assert.Contains(Nodes(join.Right), n => n is FilterPlan);
        var ranked = Nodes(Optimized(Filtered["rank"].Sql)).ToList();
        Assert.Contains(ranked, n => n is PartitionedTopKPlan);
        Assert.DoesNotContain(ranked, n => n is PartitionedRankPlan);
    }

    /// <summary>Which of the conjuncts are above the projection. A column costs its reads times its nodes.</summary>
    [Theory]
    [InlineData("y + y > 0 AND k > 3 AND x < 9", 1)] // columns are free
    [InlineData("y + y > 0 AND k > 3 AND y < 9", 2)] // what reads y
    [InlineData("y > 0 AND k > 3 AND y < 9", 2)] // read twice in all
    [InlineData("y + y > 0 AND s > 0 AND s < 99", 1)] // 2 * 49 more are little beside it
    [InlineData("y + y > 0 AND m > 0 AND m < 99", 3)] // 2 * 51 are not
    [InlineData("y + y > 0 AND m > 0 AND k > 3", 1)] // m is read once
    [InlineData("s0 + s0 > 0 AND s1 + s1 > 0 AND s2 + s2 > 0 AND s3 + s3 > 0 AND s4 + s4 > 0 AND s5 + s5 > 0 AND s6 + s6 > 0 AND s7 + s7 > 0 AND s8 + s8 > 0 AND s9 + s9 > 0", 0)] // 980
    [InlineData("s0 + s0 > 0 AND s1 + s1 > 0 AND s2 + s2 > 0 AND s3 + s3 > 0 AND s4 + s4 > 0 AND s5 + s5 > 0 AND s6 + s6 > 0 AND s7 + s7 > 0 AND s8 + s8 > 0 AND s9 + s9 > 0 AND s + s > 0 AND k > 3", 11)] // 1,078
    public void Conjuncts_ThatReadWhatIsHuge_StayAbove(string where, int above)
    {
        var columns = string.Join(", ", Enumerable.Range(0, 10).Select(i => $"{Sum("x", 25)} AS s{i}"));
        var plan = Optimized($"SELECT k FROM (SELECT k, x, {Big} AS y, {Sum("x", 25)} AS s, {Sum("x", 26)} AS m, {columns} FROM t) AS q WHERE {where}");
        var filters = Nodes(plan).OfType<FilterPlan>().ToList();
        Assert.Equal(above, filters.Where(f => f.Input is ProjectPlan).Sum(f => ExpressionRewriter.SplitAnd(f.Predicate).Count));
        var all = where.Split(" AND ").Length;
        Assert.Equal(all - above, filters.Where(f => f.Input is ScanPlan).Sum(f => ExpressionRewriter.SplitAnd(f.Predicate).Count));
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
