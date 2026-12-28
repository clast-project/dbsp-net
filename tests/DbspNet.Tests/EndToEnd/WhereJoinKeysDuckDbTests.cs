// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.EndToEnd;

/// <summary>
/// An equality in a WHERE as the key of a join without one (<c>FROM a, b WHERE a.x = b.y</c>; docs/skipped.md, comma
/// joins), against DuckDB: after every step of random changes every compile path and the batch oracle, which
/// evaluates the plan as written, all pairs under a filter, equal DuckDB's rows. And over each type whose equality is not
/// its representation's, a key pairs the rows that <c>=</c> does.
/// </summary>
public class WhereJoinKeysDuckDbTests
{
    public static TheoryData<string, string> Queries => new()
    {
        { "one-key", "SELECT a.v, b.v FROM a, b WHERE a.g = b.g" },
        { "written-the-other-way", "SELECT a.v, b.v FROM a, b WHERE b.g = a.g" },
        { "two-keys", "SELECT a.v, b.v FROM a, b WHERE a.g = b.g AND a.v = b.v" },
        { "crossed-keys", "SELECT a.v, b.v FROM a, b WHERE a.g = b.v AND a.v = b.g" },
        { "one-column-twice", "SELECT a.v, b.g, b.v FROM a, b WHERE a.g = b.g AND a.g = b.v" },
        { "a-key-and-a-residual", "SELECT a.v, b.v FROM a, b WHERE a.g = b.g AND a.v < b.v" },
        { "a-residual-and-a-key", "SELECT a.v, b.v FROM a, b WHERE a.v < b.v AND a.g = b.g" },
        { "a-key-and-each-side", "SELECT a.v, b.v FROM a, b WHERE a.g = b.g AND a.v > 0 AND b.v < 2" },
        { "keys-under-or", "SELECT a.v, b.v FROM a, b WHERE a.g = b.g OR a.v = b.v" },
        { "a-sum-is-no-key", "SELECT a.v, b.v FROM a, b WHERE a.g + b.g = 2" },
        { "cross-join", "SELECT a.v, b.v FROM a CROSS JOIN b WHERE a.g = b.g" },
        { "an-on-without-a-key", "SELECT a.v, b.v FROM a JOIN b ON a.v < b.v WHERE a.g = b.g" },
        { "an-on-with-a-key", "SELECT a.v, b.v FROM a JOIN b ON a.v = b.v WHERE a.g = b.g" },
        { "a-computed-key", "SELECT a.v, b.v FROM a, b WHERE a.g + 1 = b.g" },
        { "a-computed-key-that-cannot-raise", "SELECT a.v, b.v FROM a, b WHERE COALESCE(a.g, 7) = COALESCE(b.g, 7) AND a.v < b.v" },
        { "computed-keys-on-both-sides", "SELECT a.v, b.v FROM a, b WHERE a.g + 1 = b.g * 2 AND a.v = b.v" },
        { "three-tables", "SELECT a.v, b.v, c.v FROM a, b, a AS c WHERE a.g = b.g AND b.v = c.g" },
        { "three-tables-the-first-two-unlinked", "SELECT a.v, b.v, c.v FROM a, b, a AS c WHERE a.g = c.g AND c.v = b.v" },
        { "three-tables-two-keys-at-once", "SELECT a.v, b.v FROM a, b, a AS c WHERE a.g = b.g AND a.g = c.v AND b.v = c.g" },
        { "a-self-join", "SELECT x.v, y.v FROM a AS x, a AS y WHERE x.g = y.v" },
        { "below-an-outer-join", "SELECT a.v, b.v, c.v FROM a CROSS JOIN b LEFT JOIN a AS c ON c.g = b.v WHERE a.g = b.g" },
        { "above-an-outer-join", "SELECT a.v, j.v FROM a, (SELECT c.g, b.v FROM a AS c LEFT JOIN b ON c.g = b.g) AS j WHERE a.g = j.v" },
        { "through-a-projection", "SELECT s.x FROM (SELECT a.g AS x, b.g AS y FROM a, b) AS s WHERE s.x = s.y" },
        { "in-a-cte-read-twice", "WITH j AS (SELECT a.v AS av, b.v AS bv FROM a, b WHERE a.g = b.g) SELECT p.av, q.bv FROM j AS p, j AS q WHERE p.bv = q.av" },
        { "under-an-aggregate", "SELECT a.g, COUNT(*) AS n, SUM(b.v) AS s FROM a, b WHERE a.g = b.g GROUP BY a.g" },
        { "with-an-aggregate-of-one-row", "SELECT a.g, m.n FROM a, (SELECT COUNT(*) AS n FROM b) AS m WHERE a.v = m.n" },
        { "with-groups", "SELECT a.v, m.n FROM a, (SELECT g, COUNT(*) AS n FROM b GROUP BY g) AS m WHERE a.g = m.g" },
        { "exists", "SELECT a.g FROM a WHERE EXISTS (SELECT 1 FROM b, a AS c WHERE b.g = c.v AND b.v = a.v)" },
        { "in", "SELECT a.g FROM a WHERE a.v IN (SELECT b.v FROM b, a AS c WHERE b.g = c.g)" },
        { "union-all", "SELECT s.x FROM (SELECT a.g AS x, b.g AS y FROM a, b UNION ALL SELECT b.v, a.v FROM b, a) AS s WHERE s.x = s.y" },
        { "distinct", "SELECT DISTINCT a.v FROM a, b WHERE a.g = b.g" },
        {
            "in-a-recursion",
            "WITH RECURSIVE r AS (SELECT g AS x, v AS y FROM a UNION ALL SELECT r.x, b.v FROM r, b WHERE r.y = b.g) SELECT x, y FROM r"
        },
        {
            "in-a-recursion-over-two-tables",
            "WITH RECURSIVE r AS (SELECT g AS x, v AS y FROM a UNION ALL SELECT r.x, c.v FROM r, b, a AS c WHERE r.y = b.g AND b.v = c.g) " +
            "SELECT x, y FROM r"
        },
    };

    [Theory]
    [MemberData(nameof(Queries))]
    public void EveryStep_EqualsDuckDb(string name, string sql)
    {
        // A recursive CTE is a set here, which DuckDB's is with UNION, and it runs on one worker.
        var recursive = sql.StartsWith("WITH RECURSIVE", StringComparison.Ordinal);
        DuckDbStepOracle.EveryStep_EqualsDuckDb(
            name, sql, onWorkers: !recursive, duckSql: recursive ? sql.Replace("UNION ALL", "UNION", StringComparison.Ordinal) : null);
    }

    /// <summary>A pair of types and values of each: NULL, equal values written in two ways, neighbours.</summary>
    public static TheoryData<string, string, string[], string[]> Types => new()
    {
        { "INTEGER", "BIGINT", ["NULL", "0", "1", "-1", "2147483647"], ["NULL", "0", "1", "2147483647", "2147483648"] },
        { "DOUBLE", "DOUBLE", ["NULL", "-CAST(0 AS DOUBLE)", "0.1", "1.5"], ["NULL", "0.0", "-CAST(0 AS DOUBLE)", "0.1", "1.5"] },
        { "REAL", "DOUBLE", ["NULL", "-CAST(0 AS REAL)", "0.1", "1.5"], ["NULL", "0.0", "0.1", "1.5"] },
        { "INTEGER", "DOUBLE", ["NULL", "0", "1", "2"], ["NULL", "-CAST(0 AS DOUBLE)", "1.0", "2.5"] },
        { "BIGINT", "DOUBLE", ["NULL", "9007199254740992", "9007199254740993", "1"], ["NULL", "9007199254740992.0", "1.0"] },
        { "DECIMAL(5,2)", "DECIMAL(4,1)", ["NULL", "1.20", "1.25", "-0.10", "0.00"], ["NULL", "1.2", "1.3", "-0.1", "0.0"] },
        { "DECIMAL(5,2)", "INTEGER", ["NULL", "1.00", "1.25", "2.00"], ["NULL", "1", "2", "3"] },
        { "DECIMAL(5,2)", "DOUBLE", ["NULL", "1.00", "1.25", "0.10"], ["NULL", "1.0", "1.25", "0.1"] },
        { "VARCHAR", "VARCHAR", ["NULL", "''", "'a'", "'A'", "'a '", "'ä'"], ["NULL", "''", "'a'", "'a '", "'ä'"] },
        { "BOOLEAN", "BOOLEAN", ["NULL", "TRUE", "FALSE"], ["NULL", "TRUE", "FALSE"] },
        { "DATE", "DATE", ["NULL", "DATE '2026-01-01'", "DATE '1969-12-31'"], ["NULL", "DATE '2026-01-01'", "DATE '1969-12-31'"] },
        {
            "DATE",
            "TIMESTAMP",
            ["NULL", "DATE '2026-01-01'", "DATE '2026-01-02'"],
            ["NULL", "TIMESTAMP '2026-01-01 00:00:00'", "TIMESTAMP '2026-01-01 12:00:00'", "TIMESTAMP '2026-01-02 00:00:00'"]
        },
    };

    /// <summary>Every value of one type beside every value of the other: the key pairs those that <c>=</c> does in the plan as
    /// written, which has no key.</summary>
    [Theory]
    [MemberData(nameof(Types))]
    public void OverEachType_AKeyPairsWhatEqualityDoes(string left, string right, string[] lefts, string[] rights)
    {
        string Rows(string[] values, string type) => string.Join(" UNION ALL ", values.Select((v, i) => string.Create(
            CultureInfo.InvariantCulture, $"SELECT {i} AS id, CAST({v} AS {type}) AS x FROM one")));
        string[] program = ["CREATE TABLE one (n INT)", $"CREATE VIEW l AS {Rows(lefts, left)}", $"CREATE VIEW r AS {Rows(rights, right)}", "CREATE VIEW v AS SELECT l.id AS l, r.id AS r FROM l, r WHERE l.x = r.x"];
        var outputs = new HashSet<string>(["v"]);
        var views = SqlProgram.Resolve(program, outputs).Views;
        var query = views.Single(v => v.ViewName == "v").Query;
        var join = Joins(PlanOptimizer.Optimize(query)).Single();
        Assert.Single(join.EquiKeys);
        Assert.Null(join.Residual);

        var one = new Dictionary<string, ZSet<StructuralRow, Z64>> { ["one"] = ZSet.Singleton(new StructuralRow([1]), new Z64(1)) };
        var sides = views.Where(v => v.ViewName != "v").ToDictionary(
            v => v.ViewName, v => BatchPlanEvaluator.Evaluate(v.Query, new BatchEvalContext(one, [])));
        var expected = BatchPlanEvaluator.Evaluate(query, new BatchEvalContext(sides, []));
        Assert.NotEmpty(expected);

        var compiled = SqlProgram.Compile(program, outputs);
        compiled.Inputs["one"].Insert(1);
        compiled.Step();
        Assert.Equal(expected, compiled.Outputs["v"].CurrentView);

        Assert.True(SqlProgram.TryCompileParallel(program, outputs, 2, out var parallel));
        using (parallel)
        {
            parallel!.Table("one").Insert(1);
            parallel.Step();
            Assert.Equal(expected, parallel.Outputs["v"].CurrentView);
        }
    }

    private static IEnumerable<JoinPlan> Joins(LogicalPlan plan)
    {
        if (plan is JoinPlan join)
        {
            yield return join;
        }

        var children = new List<LogicalPlan>();
        PlanToCircuit.ForEachChild(plan, children.Add);
        foreach (var found in children.SelectMany(Joins))
        {
            yield return found;
        }
    }
}
