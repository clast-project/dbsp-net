// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Tests.EndToEnd;

/// <summary>
/// The columns of <c>JOIN ... USING</c> against DuckDB, after every step (issue #180): the bare name is the merged
/// column, a table's name that table's, which is NULL where the join pads its side and keeps its type where the join
/// casts the key.
/// </summary>
public class JoinUsingDuckDbTests
{
    // b with its key as another type, which the join casts the other side's to.
    private const string Wide = "(SELECT CAST(g AS DOUBLE) AS g, v FROM b) AS d";

    public static TheoryData<string, string> Queries
    {
        get
        {
            var queries = new TheoryData<string, string>
            {
                // The issue's three.
                { "only-the-right-side", "SELECT b.v FROM a FULL JOIN b USING (g) WHERE a.g IS NULL" },
                { "in-a-subquery", "SELECT g, v FROM b WHERE EXISTS (SELECT 1 FROM a JOIN b USING (g) WHERE b.g = a.v)" },
                { "without-a-match", "SELECT a.g, a.v FROM a LEFT JOIN b USING (g) WHERE b.g IS NULL" },

                { "in-a-correlated-subquery", "SELECT x.v FROM a AS x WHERE EXISTS (SELECT 1 FROM a LEFT JOIN b USING (g) WHERE b.g = x.v AND a.v = 1)" },
                { "of-the-outer-query", "SELECT a.v FROM a LEFT JOIN b USING (g) WHERE EXISTS (SELECT 1 FROM a AS y WHERE y.v = b.g)" },
                { "of-the-outer-query-scalar", "SELECT a.v, (SELECT SUM(y.v) FROM a AS y WHERE y.g = b.g) AS s FROM a FULL JOIN b USING (g)" },
                { "compared-with-a-tables-key", "SELECT a.v, b.g AS bg, (SELECT SUM(y.v) FROM a AS y WHERE y.g = a.v AND y.v < b.g) AS s FROM a FULL JOIN b USING (g)" },
                { "compared-with-both-keys", "SELECT a.v, (SELECT COUNT(*) FROM b AS y WHERE y.g = a.v AND (y.v >= a.g OR y.v < b.g)) AS n FROM a FULL JOIN b USING (g)" },
                { "compared-with-the-merged-key", "SELECT a.v, g, (SELECT COUNT(*) FROM (SELECT v AS w, g AS h FROM b) AS y WHERE y.h = a.v AND y.w <> g) AS n FROM a FULL JOIN b USING (g)" },
                { "exists-or-a-tables-key", "SELECT a.v, b.v AS bv FROM a FULL JOIN b USING (g) WHERE EXISTS (SELECT 1 FROM a AS y WHERE y.g = b.v AND y.v > b.g) OR a.g IS NULL" },
                { "a-using-in-a-compared-subquery", "SELECT x.v, (SELECT COUNT(b.g) FROM a LEFT JOIN b USING (g) WHERE b.g = x.g AND a.v < x.v) AS n FROM a AS x" },
                { "a-full-using-in-a-compared-subquery", "SELECT x.v, (SELECT MAX(COALESCE(a.g, 9) * 10 + COALESCE(b.g, 8)) FROM a FULL JOIN b USING (g) WHERE b.v = x.g AND g <> x.v) AS m FROM a AS x" },
                { "a-tables-key-two-queries-in", "SELECT a.v FROM a LEFT JOIN b USING (g) WHERE EXISTS (SELECT 1 FROM a AS y WHERE y.g = b.v AND y.v >= (SELECT MIN(z.v) FROM b AS z WHERE z.g = y.g AND z.v > b.g))" },
                { "a-using-between-two-queries", "SELECT x.v FROM a AS x WHERE EXISTS (SELECT 1 FROM a FULL JOIN b USING (g) WHERE a.g = x.v AND b.v <> x.g AND EXISTS (SELECT 1 FROM (SELECT g AS h, v FROM a) AS z WHERE z.h = g AND z.v >= b.g))" },
                { "in-a-derived-table", "SELECT x.bg, x.v FROM (SELECT b.g AS bg, a.v FROM a LEFT JOIN b USING (g)) AS x WHERE x.bg = 1" },
                { "in-a-cte", "WITH x AS (SELECT a.g AS ag, b.g AS bg FROM a FULL JOIN b USING (g)) SELECT ag, bg FROM x WHERE ag IS NULL OR bg IS NULL" },
                { "in-one-branch", "SELECT b.g, a.v FROM a LEFT JOIN b USING (g) UNION ALL SELECT g, a.v FROM a LEFT JOIN b USING (g)" },
                { "both-keys", "SELECT a.g AS ag, b.g AS bg, a.v AS av, b.v AS bv, g, v FROM a FULL JOIN b USING (g, v)" },
                { "a-key-beside-another", "SELECT a.v AS av, g FROM a FULL JOIN b USING (g, v)" },
                { "in-an-aggregate", "SELECT g, COUNT(a.g) AS x, COUNT(b.g) AS y, COUNT(*) AS n FROM a FULL JOIN b USING (g) GROUP BY g" },
                { "as-a-group-key", "SELECT b.g, COUNT(*) AS n FROM a FULL JOIN b USING (g) GROUP BY b.g" },
                { "all-as-group-keys", "SELECT a.g AS ag, b.g AS bg, g, SUM(b.v) AS s FROM a FULL JOIN b USING (g) GROUP BY a.g, b.g, g" },
                { "in-having", "SELECT b.g FROM a LEFT JOIN b USING (g) GROUP BY b.g HAVING COUNT(b.g) > 1" },
                { "in-a-window", "SELECT b.g, a.v, SUM(a.v) OVER (PARTITION BY b.g) AS s FROM a LEFT JOIN b USING (g)" },
                { "beside-a-window", "SELECT *, COUNT(*) OVER (PARTITION BY b.g) AS n FROM a LEFT JOIN b USING (g)" },
                { "no-key", "SELECT g, a.v FROM a FULL JOIN b USING (g) WHERE g IS NULL" },
                { "no-key-replaced", "SELECT COALESCE(g, 7) AS k, COUNT(g) AS n FROM a FULL JOIN b USING (g) GROUP BY COALESCE(g, 7)" },
                { "no-key-meets-no-key", "SELECT x.g, y.g AS yg FROM (SELECT g FROM a FULL JOIN b USING (g)) AS x JOIN (SELECT g FROM a FULL JOIN b USING (g)) AS y ON x.g = y.g" },
                { "no-key-not-in", "SELECT x.v FROM a AS x WHERE x.v NOT IN (SELECT g FROM a FULL JOIN b USING (g))" },
                { "no-key-joined", "SELECT x.g, y.v FROM (SELECT g FROM a FULL JOIN b USING (g)) AS x LEFT JOIN a AS y ON x.g = y.g" },
                { "no-key-in-a-window", "SELECT g, COUNT(*) OVER (PARTITION BY g) AS n, MIN(g) OVER () AS m FROM a FULL JOIN b USING (g)" },
                { "no-key-chained", "SELECT g FROM a FULL JOIN b USING (g) FULL JOIN (SELECT g FROM a FULL JOIN b USING (g)) AS c USING (g)" },
                { "no-key-counted", "SELECT COUNT(g) AS n, COUNT(*) AS m, SUM(g) AS s, MIN(g) AS l FROM a FULL JOIN b USING (g)" },
                { "no-key-plus-one", "SELECT g + 1 AS h, CASE WHEN g > 0 THEN 1 ELSE 0 END AS c FROM a FULL JOIN b USING (g)" },
                { "ordered-by", "SELECT a.v, g FROM a RIGHT JOIN b USING (g) ORDER BY a.g NULLS FIRST, a.v NULLS FIRST, g NULLS FIRST LIMIT 3" },
                { "a-star-ordered-by", "SELECT * FROM a FULL JOIN b USING (g) ORDER BY b.g NULLS FIRST, a.g NULLS FIRST, a.v NULLS FIRST, b.v NULLS FIRST LIMIT 3" },
                { "distinct", "SELECT DISTINCT a.g, b.g AS bg FROM a FULL JOIN b USING (g)" },
                { "both-sides-in-on", "SELECT x.v FROM a LEFT JOIN b USING (g) JOIN a AS x ON x.g = b.g AND x.v = a.g" },
                { "self-join", "SELECT x.g AS xg, y.g AS yg, g FROM a AS x FULL JOIN a AS y USING (g)" },

                // A star of a grouped query names its columns again; g of the FULL join has no table's name.
                { "star-grouped", "SELECT * FROM a FULL JOIN (SELECT g FROM b) AS d USING (g) GROUP BY g, a.v" },
                { "star-grouped-of-a-side", "SELECT d.*, COUNT(*) AS n FROM a FULL JOIN (SELECT g FROM b) AS d USING (g) GROUP BY d.g" },
                { "star-grouped-beside-another-g", "SELECT * FROM (SELECT g FROM a) AS a FULL JOIN (SELECT g FROM b) AS d USING (g) JOIN (SELECT g, v FROM b) AS e ON d.g = e.v GROUP BY 1, 2, 3" },
                { "star-grouped-of-two-joins-all-read", "SELECT *, COUNT(a.g) AS n, COUNT(d.g) AS o, COUNT(x.g) AS m, COUNT(y.g) AS p FROM (SELECT g FROM a) AS a FULL JOIN (SELECT g FROM b) AS d USING (g), (SELECT v AS g FROM a) AS x FULL JOIN (SELECT v AS g FROM b) AS y USING (g) GROUP BY 1, 2" },
                { "star-grouped-of-two-joins", "SELECT *, COUNT(a.g) AS n, COUNT(x.g) AS m FROM (SELECT g FROM a) AS a FULL JOIN (SELECT g FROM b) AS d USING (g), (SELECT v AS g FROM a) AS x FULL JOIN (SELECT v AS g FROM b) AS y USING (g) GROUP BY 1, 2" },

                // Chains: a name of the first join is still that table's after the second.
                { "chain-full", "SELECT a.g AS ag, b.g AS bg, c.g AS cg, g FROM a FULL JOIN b USING (g) FULL JOIN (SELECT v AS g FROM a) AS c USING (g)" },
                { "chain-inner-then-left", "SELECT a.g AS ag, b.g AS bg, c.g AS cg, g FROM a JOIN b USING (g) LEFT JOIN (SELECT v AS g FROM a) AS c USING (g)" },
                { "chain-inner-then-right", "SELECT a.g AS ag, b.g AS bg, c.g AS cg, g FROM a JOIN b USING (g) RIGHT JOIN (SELECT v AS g FROM a) AS c USING (g)" },
                { "chain-left-then-full", "SELECT a.g AS ag, b.g AS bg, c.g AS cg, g FROM a LEFT JOIN b USING (g) FULL JOIN (SELECT v AS g FROM a) AS c USING (g)" },
                { "chain-full-then-inner", "SELECT a.g AS ag, b.g AS bg, c.g AS cg, g FROM a FULL JOIN b USING (g) JOIN (SELECT v AS g FROM a) AS c USING (g)" },
                { "chain-one-name", "SELECT b.g FROM a FULL JOIN b USING (g) FULL JOIN (SELECT v AS g FROM a) AS c USING (g)" },
                { "chain-stars", "SELECT a.*, b.*, c.* FROM a FULL JOIN b USING (g) LEFT JOIN (SELECT v AS g FROM a) AS c USING (g)" },
                { "chain-star", "SELECT * FROM a FULL JOIN b USING (g) LEFT JOIN (SELECT v AS g FROM a) AS c USING (g) WHERE b.g IS NULL" },
                { "chain-casts", $"SELECT a.g AS ag, d.g AS dg, c.g AS cg, g FROM a JOIN {Wide} USING (g) FULL JOIN (SELECT v AS g FROM a) AS c USING (g)" },
            };
            // A table's star by position, its key last or one of its two keys cast.
            queries.Add("star-before-the-table", "SELECT k.* FROM a JOIN (SELECT v, g FROM b) AS k USING (g) UNION ALL SELECT v, g FROM b");
            queries.Add("star-one-key-cast", "SELECT a.* FROM a LEFT JOIN (SELECT CAST(g AS BIGINT) AS g, v FROM b) AS d USING (g, v) UNION ALL SELECT g, v FROM a");
            queries.Add("star-chained", "SELECT x.* FROM (SELECT v + 5 AS p, v, g, g + 7 AS r FROM a) AS x LEFT JOIN (SELECT g FROM b) AS y USING (g) FULL JOIN (SELECT v FROM b) AS z USING (v)");
            queries.Add("star-grouped-key-last", "SELECT k.*, COUNT(*) AS n FROM a LEFT JOIN (SELECT v, g FROM b) AS k USING (g) GROUP BY k.v, k.g");
            foreach (var join in new[] { "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN" })
            {
                var name = join.Split(' ')[0].ToLowerInvariant();
                queries.Add(name + "-stars-key-last", $"SELECT x.*, y.* FROM (SELECT v, g FROM a) AS x {join} (SELECT v + 10 AS w, g FROM b) AS y USING (g)");
                foreach (var (kind, right, alias) in new[] { ("", "b", "b"), ("-cast-left", Wide, "d") })
                {
                    queries.Add(name + kind + "-names", $"SELECT g, a.g AS ag, {alias}.g AS bg, a.v, {alias}.v AS bv FROM a {join} {right} USING (g)");
                    queries.Add(name + kind + "-star", $"SELECT * FROM a {join} {right} USING (g)");
                    queries.Add(name + kind + "-stars", $"SELECT a.*, {alias}.* FROM a {join} {right} USING (g)");
                    queries.Add(name + kind + "-right-star", $"SELECT {alias}.* FROM a {join} {right} USING (g) WHERE a.g IS NULL OR a.g > 0");
                }

                queries.Add(name + "-cast-right", $"SELECT g, d.g AS dg, b.g AS bg, b.* FROM (SELECT CAST(g AS DOUBLE) AS g, v FROM a) AS d {join} b USING (g)");
            }

            return queries;
        }
    }

    [Theory]
    [MemberData(nameof(Queries))]
    public void EveryStep_EqualsDuckDb(string name, string sql) => DuckDbStepOracle.EveryStep_EqualsDuckDb(name, sql);
}
