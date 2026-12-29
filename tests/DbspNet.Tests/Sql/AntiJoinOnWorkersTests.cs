// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// <c>NOT IN</c> and <c>NOT EXISTS</c> on several workers: a row that the subquery takes out never leaves the join, not even within
/// a step. The rows went on from the worker they came to, and what takes them back came from the worker of their key: behind a filter
/// on the clock, which keeps what each worker saw, the one was kept and the other lost, and a select list was evaluated for a row
/// that was not there.
/// </summary>
public class AntiJoinOnWorkersTests
{
    private const long Day = 86_400_000_000L;

    // The rows of v, step by step.
    private static string Run(string view, int workers, params (string Table, object?[] Row, long Weight)[][] steps)
    {
        string[] program =
        [
            "CREATE TABLE e (k INT, d DATE NOT NULL, z VARCHAR)",
            "CREATE TABLE h (k INT)",
            "CREATE TABLE f (k INT NOT NULL, v INT NOT NULL)",
            "CREATE TABLE n (k INT, v INT NOT NULL)",
            "CREATE VIEW v AS " + view,
        ];
        Assert.True(SqlProgram.TryCompileParallel(program, new HashSet<string>(["v"], StringComparer.Ordinal), workers, out var compiled));
        using var p = compiled!;
        var result = new List<string>();
        foreach (var step in steps)
        {
            if (view.Contains("CURRENT_DATE", StringComparison.Ordinal))
            {
                p.AdvanceClock(10 * Day);
            }

            foreach (var (table, row, weight) in step)
            {
                p.Table(table).Push([((object?[])row.Clone(), weight)]);
            }

            p.Step();
            result.Add(Show(p.Outputs["v"].CurrentView, p.Outputs["v"].Schema.Count));
        }

        return string.Join(" then ", result);
    }

    private static string Show(ZSet<StructuralRow, Z64> rows, int width) => string.Join(" ", rows
        .Where(r => r.Value.Value != 0)
        .Select(r => $"({string.Join(",", Enumerable.Range(0, width).Select(i => r.Key[i] ?? "NULL"))})*{r.Value.Value}")
        .Order(StringComparer.Ordinal));

    private static (string, object?[], long)[] E(params int[] keys) => [.. keys.Select(k => ("e", new object?[] { k, new Date32(1), "7" }, 1L))];

    private static (string, object?[], long)[] H(params int?[] keys) => [.. keys.Select(k => ("h", new object?[] { k }, 1L))];

    /// <summary>With what <c>h</c> holds no row passes, also not one that a filter on the clock has seen.</summary>
    [Theory]
    [InlineData("SELECT k FROM e WHERE k NOT IN (SELECT k FROM h) AND d <= CURRENT_DATE")]
    [InlineData("SELECT k FROM e WHERE d <= CURRENT_DATE AND k NOT IN (SELECT k FROM h)")]
    [InlineData("SELECT x.k FROM (SELECT k, d FROM e WHERE k NOT IN (SELECT k FROM h)) x WHERE x.d <= CURRENT_DATE")]
    [InlineData("SELECT k FROM e WHERE k NOT IN (SELECT k FROM h)")]
    public void NoRowPassesThatIsTakenOut(string view)
    {
        foreach (var workers in new[] { 1, 2, 3 })
        {
            foreach (var h in new[] { H((int?)null), H(1, 2, 3, 4, 5, 6) })
            {
                Assert.Equal((workers, ""), (workers, Run(view, workers, [.. E(1, 2, 3, 4, 5, 6), .. h])));
                Assert.EndsWith(" then ", Run(view, workers, E(1, 2, 3, 4, 5, 6), h), StringComparison.Ordinal);
            }
        }
    }

    [Fact]
    public void NotExists_BesideTheClock_IsTheSameOnEveryNumberOfWorkers()
    {
        const string View = "SELECT k FROM e WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.k = e.k) AND d <= CURRENT_DATE";
        foreach (var workers in new[] { 1, 2, 3, 5 })
        {
            Assert.Equal(
                (workers, "(1)*1 (3)*1 (5)*1 then (1)*1 (2)*1 (3)*1"),
                (workers, Run(View, workers, [.. E(1, 2, 3, 4, 5), .. H(2, 4, null)], [("h", [2], -1), .. H(5)])));
        }
    }

    /// <summary>A NULL is in no list that is empty, and equals no key.</summary>
    [Theory]
    [InlineData("SELECT d, k FROM e WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.k = e.k)", 2)]
    [InlineData("SELECT d, k FROM e WHERE k NOT IN (SELECT h.k FROM h WHERE h.k > 9)", 3)]
    public void ANullKey_Stays(string view, int rows)
    {
        foreach (var workers in new[] { 1, 2, 3 })
        {
            var result = Run(view, workers, [.. E(1, 2), ("e", [null, new Date32(1), "7"], 1), .. H(2, null)]);
            Assert.Equal((workers, rows), (workers, result.Split(' ').Length));
            Assert.Contains(",NULL)*1", result, StringComparison.Ordinal);
        }
    }

    /// <summary>The merged key of a FULL JOIN is NULL in a row whose own key is.</summary>
    [Theory]
    [InlineData("SELECT x.k, x.v FROM (SELECT k, n.v AS v FROM n FULL JOIN f USING (k)) x WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.k = x.k)", "(1,8)*1 (4,NULL)*1 (NULL,6)*1 (NULL,7)*1")]
    [InlineData("SELECT x.k, COUNT(*) AS c FROM (SELECT k FROM n FULL JOIN f USING (k)) x WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.k = x.k) GROUP BY x.k", "(1,1)*1 (4,1)*1 (NULL,2)*1")]
    public void ANullInAMergedKey_Stays(string view, string expected)
    {
        foreach (var workers in new[] { 1, 2, 3, 5 })
        {
            Assert.Equal((workers, expected), (workers, Run(
                view, workers, [("n", [null, 7], 1), ("n", [null, 6], 1), ("n", [1, 8], 1), ("n", [2, 9], 1), ("f", [4, 5], 1), .. H(2)])));
        }
    }

    /// <summary>The key's type says there is no NULL, and there is one: the row is no other than on one worker.</summary>
    [Fact]
    public void ANullKeyItsTypeDoesNotTellOf_Stays()
    {
        var plan = Assert.IsType<ProjectPlan>(OuterJoinLatenessTests.Plan(
            ["CREATE TABLE n (k INT, v INT NOT NULL)", "CREATE TABLE h (k INT)"], "SELECT k, v FROM n WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.k = n.k)"));
        var anti = Assert.IsType<SemiJoinPlan>(plan.Input);
        var key = Assert.IsType<ResolvedColumn>(Assert.Single(anti.EquiKeys).OuterKey);
        Assert.True(anti.IsAnti && key.Type.Nullable);
        plan = plan with { Input = anti with { EquiKeys = [anti.EquiKeys[0] with { OuterKey = key with { Type = key.Type.WithNullable(false) } }] } };
        foreach (var workers in new[] { 1, 2, 3, 5 })
        {
            Assert.True(PlanToCircuit.TryCompileParallel(plan, workers, out var compiled));
            using var p = compiled!;
            p.Table("n").Push([([null, 7], 1), ([null, 6], 1), ([1, 8], 1), ([2, 9], 1)]);
            p.Table("h").Push([([2], 1)]);
            p.Step();
            Assert.Equal((workers, "(1,8)*1 (NULL,6)*1 (NULL,7)*1"), (workers, Show(p.Current, 2)));
        }
    }

    /// <summary>Without NULL keys every row is on its key's worker, and an aggregate by the key takes it there.</summary>
    [Fact]
    public void AnAggregateByTheKey_IsTheSameOnEveryNumberOfWorkers()
    {
        const string View = "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM f WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.k = f.k) GROUP BY k";
        (string, object?[], long)[] first = [.. Enumerable.Range(0, 12).Select(i => ("f", new object?[] { i % 4, i }, 1L)), .. H(1, 9)];
        foreach (var workers in new[] { 1, 2, 3, 5 })
        {
            Assert.Equal(
                (workers, "(0,3,12)*1 (2,3,18)*1 (3,3,21)*1 then (0,2,8)*1 (1,3,15)*1 (3,3,21)*1"),
                (workers, Run(View, workers, first, [("h", [1], -1), ("f", [0, 4], -1), .. H(2)])));
        }
    }

    /// <summary>The row with k = 0 is taken out: nothing is divided by it.</summary>
    [Theory]
    [InlineData("SELECT 10 / k AS q FROM e WHERE k NOT IN (SELECT k FROM h)")]
    [InlineData("SELECT 10 / k AS q FROM e WHERE NOT EXISTS (SELECT 1 FROM h WHERE h.k = e.k)")]
    [InlineData("SELECT 10 / x.k AS q FROM (SELECT k FROM e WHERE k NOT IN (SELECT k FROM h)) x WHERE 10 / x.k > 0")]
    [InlineData("SELECT CAST(z AS INT) - 5 AS q FROM (SELECT CASE WHEN k = 0 THEN 'bad' ELSE z END AS z, k FROM e) x WHERE k NOT IN (SELECT k FROM h)")]
    [InlineData("SELECT SUM(10 / k) AS q FROM e WHERE k NOT IN (SELECT k FROM h)")]
    public void ARowThatIsTakenOut_RaisesNothing(string view)
    {
        foreach (var workers in new[] { 1, 2, 3, 4 })
        {
            Assert.Equal((workers, "(2)*1"), (workers, Run(view, workers, [.. E(0, 5), .. H(0)])));
        }
    }
}
