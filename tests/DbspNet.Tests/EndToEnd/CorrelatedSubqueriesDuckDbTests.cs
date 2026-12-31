// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.

namespace DbspNet.Tests.EndToEnd;

/// <summary>
/// A correlated subquery that reads the outer row elsewhere than in equalities of its WHERE is evaluated for the values
/// the outer rows have (<c>Resolver.Domain</c>). Here it reads them in each place it can, linked to the outer query by
/// an equality.
/// </summary>
public class CorrelatedSubqueriesDuckDbTests
{
    public static TheoryData<string, string> Queries() => new()
    {
        // In the WHERE, beside the equality.
        { "count-less", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v < a.v) AS n FROM a" },
        { "max-less", "SELECT g, v FROM a WHERE v > (SELECT MAX(b.v) FROM b WHERE b.g = a.g AND b.v <> a.v)" },
        { "exists-less", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v < a.v)" },
        { "not-exists-less", "SELECT g, v FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v < a.v)" },
        { "in-less", "SELECT g, v FROM a WHERE v IN (SELECT b.v + 1 FROM b WHERE b.g = a.g AND b.v < a.v)" },
        { "not-in-less", "SELECT g, v FROM a WHERE v NOT IN (SELECT b.v FROM b WHERE b.g = a.g AND (b.v < a.v OR b.v IS NULL))" },
        { "or-of-the-outer-value", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND (a.v IS NULL OR b.v = 1)) AS n FROM a" },
        { "one-outer-column-twice", "SELECT g, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v = a.g) AS n FROM a" },
        { "a-computed-equality", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.v = a.v + 1) AS n FROM a" },
        { "a-computed-inner-side", "SELECT g, v FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.v + 1 = a.v)" },
        { "both-sides-computed", "SELECT g, (SELECT MIN(b.g) FROM b WHERE COALESCE(b.v, -1) = COALESCE(a.v, -1)) AS m FROM a" },
        // In the select list, an aggregate, a key, HAVING.
        { "in-the-select-list", "SELECT g, v, (SELECT DISTINCT a.v + 1 FROM b WHERE b.g = a.g) AS x FROM a" },
        { "in-an-aggregate", "SELECT g, v, (SELECT SUM(b.v * a.v) FROM b WHERE b.g = a.g) AS s FROM a" },
        { "beside-an-aggregate", "SELECT g, v, (SELECT COUNT(*) + a.v FROM b WHERE b.g = a.g) AS n FROM a" },
        { "in-the-select-list-of-an-in", "SELECT g, v FROM a WHERE v IN (SELECT b.v + a.g FROM b WHERE b.g = a.g)" },
        { "in-a-group-key", "SELECT g, v FROM a WHERE v IN (SELECT COUNT(*) FROM b WHERE b.g = a.g GROUP BY b.v + a.v)" },
        { "in-having", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g GROUP BY b.v HAVING COUNT(*) > a.v)" },
        { "in-having-alone", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = a.g HAVING COUNT(*) > a.v) AS n FROM a" },
        // What stands above the WHERE.
        { "exists-of-an-aggregate", "SELECT g FROM a WHERE EXISTS (SELECT COUNT(*) FROM b WHERE b.g = a.g)" },
        { "exists-of-a-group", "SELECT g FROM a WHERE NOT EXISTS (SELECT b.v FROM b WHERE b.g = a.g GROUP BY b.v HAVING COUNT(*) > 1)" },
        { "in-of-an-aggregate", "SELECT g, v FROM a WHERE v IN (SELECT COUNT(*) FROM b WHERE b.g = a.g)" },
        { "not-in-of-an-aggregate", "SELECT g, v FROM a WHERE v NOT IN (SELECT MAX(b.v) FROM b WHERE b.g = a.g)" },
        { "in-of-a-distinct", "SELECT g, v FROM a WHERE v IN (SELECT DISTINCT b.v FROM b WHERE b.g = a.g)" },
        { "a-group-by-of-its-own", "SELECT g, (SELECT SUM(b.v) FROM b WHERE b.g = a.g GROUP BY b.g) AS s FROM a" },
        { "a-cte-named-like-ours", "WITH \"$outer\" AS (SELECT g, SUM(v) AS v FROM a GROUP BY g) SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = o.g AND b.v <> o.v) AS n FROM \"$outer\" AS o" },
        { "a-count-with-a-group-by", "SELECT g, (SELECT COUNT(*) FROM b WHERE b.g = a.g GROUP BY b.g) AS n FROM a" },
        { "a-count-and-its-group-key", "SELECT g, v, (SELECT 10 * b.v + COUNT(*) FROM b WHERE b.v = a.v AND a.g = b.g GROUP BY b.v) AS n FROM a" },
        { "a-count-with-a-group-by-of-the-domain", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v <> a.v GROUP BY b.g) AS n FROM a" },
        { "distinct-values", "SELECT g, (SELECT COUNT(DISTINCT b.v) FROM b WHERE b.g = a.g AND b.v <= a.v) AS n FROM a" },
        // In a derived table, a set operation, a join.
        { "in-a-derived-table", "SELECT g, (SELECT COUNT(*) FROM (SELECT DISTINCT b.v FROM b WHERE b.g = a.g) AS u) AS n FROM a" },
        { "in-and-over-a-derived-table", "SELECT g, v, (SELECT MAX(u.v) FROM (SELECT b.v, b.g FROM b WHERE b.g = a.g) AS u WHERE u.v < a.v) AS m FROM a" },
        { "in-a-union", "SELECT g, v, (SELECT COUNT(*) FROM (SELECT b.v FROM b WHERE b.g = a.g UNION ALL SELECT b.g FROM b WHERE b.v = a.v) AS u) AS n FROM a" },
        { "in-a-union-of-sets", "SELECT g, v FROM a WHERE v IN (SELECT b.v FROM b WHERE b.g = a.g UNION SELECT b.g FROM b WHERE b.v = a.v)" },
        { "in-an-except", "SELECT g, v, (SELECT COUNT(*) FROM (SELECT b.v FROM b WHERE b.g = a.g EXCEPT SELECT b.v FROM b WHERE b.v = a.v) AS u) AS n FROM a" },
        { "in-an-intersect", "SELECT g, v FROM a WHERE EXISTS (SELECT b.v FROM b WHERE b.g = a.g INTERSECT SELECT b.g FROM b WHERE b.v = a.v)" },
        { "in-an-on", "SELECT g, v, (SELECT COUNT(*) FROM b JOIN b AS c ON b.v = c.v AND c.g = a.v WHERE b.g = a.g) AS n FROM a" },
        { "over-a-comma-join", "SELECT g, v, (SELECT COUNT(*) FROM b, b AS c WHERE b.v = c.v AND b.g = a.g AND c.g <> a.v) AS n FROM a" },
        { "a-computed-key-of-an-on", "SELECT g, v, (SELECT COUNT(*) FROM b JOIN b AS c ON b.v + a.v = c.v WHERE b.g = a.g) AS n FROM a" },
        // Tables that only the outer row links.
        { "two-tables-each-linked", "SELECT g, v, (SELECT SUM(10 * b.v + c.v) FROM b, b AS c WHERE b.g = a.g AND c.g = a.g AND b.v <= c.v) AS s FROM a" },
        { "two-tables-the-second-linked", "SELECT g, v, (SELECT SUM(10 * b.g + c.v) FROM b, b AS c WHERE c.g = a.g AND b.v = c.v - a.v AND b.g > 0) AS s FROM a" },
        { "two-tables-the-second-linked-alone", "SELECT g, v, (SELECT SUM(10 * b.g + c.v) FROM b, b AS c WHERE c.g = a.g AND c.v < a.v) AS s FROM a" },
        { "two-tables-linked-together", "SELECT g, v, (SELECT COUNT(*) FROM b, b AS c WHERE b.v + c.g = a.v) AS n FROM a" },
        { "three-tables-each-linked", "SELECT g, v, (SELECT SUM(100 * b.v + 10 * c.v + d.v) FROM b, b AS c, b AS d WHERE d.g = a.g AND c.g = a.g AND b.g = a.v AND (d.v <> b.v OR a.v IS NULL)) AS s FROM a" },
        { "two-tables-linked-by-inequalities", "SELECT g, v, (SELECT SUM(10 * b.v + c.v) FROM b, b AS c WHERE b.v < a.v AND c.v > a.g) AS s FROM a" },
        { "two-tables-the-second-by-an-inequality", "SELECT g, v, (SELECT SUM(10 * b.v + c.v) FROM b, b AS c WHERE c.v > a.v AND b.g <= c.g) AS s FROM a" },
        { "two-tables-an-inequality-in-the-on", "SELECT g, v, (SELECT SUM(10 * b.v + c.v) FROM b JOIN b AS c ON b.v < c.v AND c.g <> a.v WHERE b.v >= a.g) AS s FROM a" },
        { "two-tables-an-equality-between-them", "SELECT g, v, (SELECT SUM(10 * b.v + c.v) FROM b, b AS c WHERE b.v + 1 > a.v AND b.g = c.g) AS s FROM a" },
        { "three-tables-linked-by-inequalities", "SELECT g, v, (SELECT SUM(100 * b.v + 10 * c.v + d.v) FROM b, b AS c, b AS d WHERE b.v < a.v AND d.v <> a.g AND c.g = d.g AND c.v + b.v > 0) AS s FROM a" },
        { "three-tables-the-last-linked", "SELECT g, v FROM a WHERE v NOT IN (SELECT c.v FROM b, (b AS c CROSS JOIN b AS d) WHERE d.v = a.v AND c.g < d.g AND b.v <> c.v)" },
        { "two-tables-by-inequalities-two-levels-out", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v < (SELECT COUNT(*) FROM b AS c, b AS d WHERE c.v < a.v AND d.g >= b.g))" },
        { "two-tables-linked-two-levels-out", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v < (SELECT COUNT(*) FROM b AS c, b AS d WHERE c.g = b.g AND d.g = b.g AND d.v = a.v))" },
        { "by-the-left-of-a-join", "SELECT g, (SELECT COUNT(*) FROM (SELECT b.v FROM b WHERE b.g = a.g) AS p JOIN b AS c ON p.v = c.v) AS n FROM a" },
        { "by-the-right-of-a-join", "SELECT g, v, (SELECT COUNT(*) FROM b AS c JOIN (SELECT b.v FROM b WHERE b.g = a.g) AS p ON p.v = c.v AND c.g < a.v) AS n FROM a" },
        { "by-both-sides-of-a-join", "SELECT g, v, (SELECT COUNT(*) FROM (SELECT b.v FROM b WHERE b.g = a.g) AS p JOIN (SELECT b.g, b.v FROM b WHERE b.v = a.v) AS q ON p.v = q.g) AS n FROM a" },
        { "by-both-sides-with-a-null-between", "SELECT g, v, (SELECT COUNT(*) FROM (SELECT b.v FROM b WHERE b.g = a.g AND (a.v IS NULL OR b.v <> a.v)) AS p JOIN (SELECT b.v FROM b WHERE b.g = a.g) AS q ON p.v = q.v) AS n FROM a" },
        { "by-the-left-of-a-left-join", "SELECT g, v, (SELECT COUNT(c.v) + COUNT(*) FROM (SELECT b.v FROM b WHERE b.g = a.g) AS p LEFT JOIN b AS c ON p.v = c.v AND c.g < a.v) AS n FROM a" },
        { "by-the-right-of-a-right-join", "SELECT g, (SELECT COUNT(c.g) + COUNT(*) FROM b AS c RIGHT JOIN (SELECT b.v FROM b WHERE b.g = a.g) AS p ON p.v = c.v) AS n FROM a" },
        // Subqueries of its own, that read the row two levels out or not.
        { "a-scalar-in-an-aggregate", "SELECT g, v, (SELECT SUM(b.v + a.v + (SELECT COUNT(*) FROM b AS c)) FROM b WHERE b.g = a.g) AS s FROM a" },
        { "an-exists-in-an-aggregate", "SELECT g, v, (SELECT SUM(CASE WHEN EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v AND c.v = a.v) THEN 1 ELSE 0 END) FROM b WHERE b.g = a.g) AS s FROM a" },
        { "an-in-in-an-aggregate", "SELECT g, v, (SELECT SUM(CASE WHEN b.v IN (SELECT c.g FROM b AS c WHERE c.v = a.v) THEN 1 ELSE 0 END) FROM b WHERE b.g = a.g) AS s FROM a" },
        { "a-scalar-of-its-own", "SELECT g, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v > (SELECT MIN(c.v) FROM b AS c)) AS n FROM a" },
        { "a-correlated-scalar-of-its-own", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v < a.v AND b.v >= (SELECT MIN(c.v) FROM b AS c WHERE c.g = b.g)) AS n FROM a" },
        { "two-levels-exists", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v AND c.v = a.v)) AS n FROM a" },
        { "two-levels-not-exists", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND NOT EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.g AND c.v > b.v AND c.v < a.v))" },
        { "two-levels-in", "SELECT g, v FROM a WHERE g IN (SELECT b.g FROM b WHERE b.v = a.v AND b.g NOT IN (SELECT c.v FROM b AS c WHERE c.g = a.g))" },
        { "two-levels-scalar", "SELECT g, v, (SELECT SUM(b.v) FROM b WHERE b.g = a.g AND b.v > (SELECT COUNT(*) FROM b AS c WHERE c.g = a.v)) AS s FROM a" },
        { "two-levels-in-the-select-list", "SELECT g, v, (SELECT MAX((SELECT COUNT(*) FROM b AS c WHERE c.g = b.v AND c.v <= a.v)) FROM b WHERE b.g = a.g) AS m FROM a" },
        { "two-levels-by-the-innermost-alone", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v = (SELECT MAX(c.v) FROM b AS c WHERE c.g = a.v))" },
        { "two-levels-left-of-an-in", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND a.v IN (SELECT c.v FROM b AS c WHERE c.g = b.v))" },
        { "two-levels-left-of-a-not-in", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND a.v NOT IN (SELECT c.v FROM b AS c WHERE c.g = b.v))" },
        // An aggregate's own argument reads the row two levels out.
        { "two-levels-in-a-sum", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v < (SELECT SUM(a.v + c.v) FROM b AS c WHERE c.g = b.v))" },
        { "two-levels-in-a-sum-without-an-equality", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v < (SELECT SUM(a.v + c.v) FROM b AS c WHERE c.g > b.v))" },
        { "two-levels-in-a-count", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v > (SELECT COUNT(NULLIF(c.v, a.v)) FROM b AS c WHERE c.g = b.v))" },
        { "two-levels-in-a-count-distinct", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v >= (SELECT COUNT(DISTINCT c.v * a.v) FROM b AS c WHERE c.g = b.v))" },
        { "two-levels-in-a-filter", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v > (SELECT COUNT(*) FILTER (WHERE c.v > a.v) FROM b AS c WHERE c.g = b.v))" },
        { "two-levels-in-a-min-under-an-in", "SELECT g, v FROM a WHERE v IN (SELECT b.v FROM b WHERE b.g = a.g AND b.v >= (SELECT MIN(a.g + c.v) FROM b AS c WHERE c.g = b.g))" },
        { "two-levels-in-several-aggregates", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v <= (SELECT COUNT(c.v + a.v) + COALESCE(MAX(c.v - a.g), 1) FROM b AS c WHERE c.g = b.v)) AS n FROM a" },
        { "three-levels-in-a-sum", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v AND c.v < (SELECT SUM(a.v + b.v + d.v) FROM b AS d WHERE d.g = c.v)))" },
        { "two-levels-under-an-or", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND (b.v = 1 OR EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v AND c.v > a.v)))" },
        { "three-levels", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v AND EXISTS (SELECT 1 FROM b AS d WHERE d.g = c.v AND d.v < a.v))) AS n FROM a" },
        { "two-levels-in-a-key", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND EXISTS (SELECT (SELECT MAX(c.v) FROM b AS c WHERE c.g = b.v) + (SELECT MAX(c.v) FROM b AS c WHERE c.g = a.v) AS x, COUNT(*) FROM b AS d WHERE d.g = b.g GROUP BY 1))" },
        { "two-levels-beside-a-lifted-one", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND (EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v AND c.v > b.v) OR EXISTS (SELECT 1 FROM b AS d WHERE d.g = b.v AND d.v > a.v)))" },
        { "three-levels-by-the-innermost-alone", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v AND EXISTS (SELECT 1 FROM b AS d WHERE d.v = a.v + 1)))" },
        { "three-levels-by-an-equality-of-the-innermost", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.v AND NOT EXISTS (SELECT 1 FROM b AS d WHERE d.v = a.v)))" },
        // Where the subquery stands.
        { "under-an-or", "SELECT g, v FROM a WHERE v = 0 OR EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v > a.v)" },
        { "in-the-select-list-of-the-query", "SELECT g, v, v IN (SELECT b.v FROM b WHERE b.g = a.g AND b.v <= a.v) AS i, EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v <> a.v) AS e FROM a" },
        { "for-each-group", "SELECT g, COUNT(*) AS n, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v < a.g) AS m FROM a GROUP BY g" },
        { "for-each-group-in-having", "SELECT g FROM a GROUP BY g HAVING EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v < a.g)" },
        { "in-an-aggregate-of-the-query", "SELECT g, SUM((SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v < a.v)) AS s FROM a GROUP BY g" },
        { "in-a-key-of-the-query", "SELECT COUNT(*) AS n FROM a GROUP BY (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v < a.v)" },
        { "in-a-key-by-position", "SELECT EXISTS (SELECT 1 FROM b JOIN b AS c ON b.g = c.g AND c.v = a.v) AS e, COUNT(*) AS n FROM a GROUP BY 1" },
        { "over-a-join-and-a-filter", "SELECT a.g, a.v, c.v FROM a JOIN b AS c ON a.g = c.g WHERE a.v <> 1 AND EXISTS (SELECT 1 FROM b WHERE b.g = c.v AND b.v < a.v) AND a.v >= (SELECT MIN(b.v) FROM b WHERE b.g = a.g AND b.v <> c.v)" },
        { "over-groups-and-a-star", "SELECT * FROM (SELECT g, SUM(v) AS s FROM a GROUP BY g) AS t WHERE s NOT IN (SELECT b.v FROM b WHERE b.g = t.g AND b.v < t.s)" },
        { "several-beside-each-other", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v < a.v) AS lo, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND b.v > a.v) AS hi, (SELECT COUNT(*) FROM b WHERE b.g = a.g) AS n FROM a" },
    };

    [Theory]
    [MemberData(nameof(Queries))]
    public void EveryStep_EqualsDuckDb(string name, string sql) => DuckDbStepOracle.EveryStep_EqualsDuckDb(name, sql);
}
