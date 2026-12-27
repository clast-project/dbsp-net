// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.

namespace DbspNet.Tests.EndToEnd;

/// <summary>
/// A subquery in an aggregate's argument or in a GROUP BY key is evaluated for each row, before the rows are grouped;
/// one beside them, in SELECT or HAVING, for each group.
/// </summary>
public class SubqueriesPerRowDuckDbTests
{
    public static TheoryData<string, string> Queries() => new()
    {
        // In an aggregate's argument.
        { "sum-of-a-correlated-scalar", "SELECT g, SUM((SELECT COUNT(*) FROM b WHERE b.g = a.v)) AS s FROM a GROUP BY g" },
        { "without-a-group-by", "SELECT SUM((SELECT MAX(b.v) FROM b WHERE b.g = a.v)) AS s, COUNT(*) AS n FROM a" },
        { "of-an-uncorrelated-scalar", "SELECT g, SUM(v + (SELECT COUNT(*) FROM b)) AS s FROM a GROUP BY g" },
        { "count-distinct", "SELECT g, COUNT(DISTINCT (SELECT MAX(b.v) FROM b WHERE b.g = a.v)) AS n FROM a GROUP BY g" },
        { "a-count-where-exists", "SELECT g, SUM(CASE WHEN EXISTS (SELECT 1 FROM b WHERE b.g = a.v) THEN 1 ELSE 0 END) AS n FROM a GROUP BY g" },
        { "a-count-where-not-in", "SELECT g, COUNT(CASE WHEN v NOT IN (SELECT b.v FROM b WHERE b.g = a.g) THEN 1 END) AS n FROM a GROUP BY g" },
        { "in-having", "SELECT g FROM a GROUP BY g HAVING SUM((SELECT COUNT(*) FROM b WHERE b.g = a.v)) > 1" },
        { "beside-one-per-group", "SELECT g, SUM((SELECT COUNT(*) FROM b WHERE b.g = a.v)) AS s, (SELECT MAX(b.v) FROM b WHERE b.g = a.g) AS m FROM a GROUP BY g" },
        { "in-an-expression-over-aggregates", "SELECT g, 1 + MAX((SELECT MIN(b.v) FROM b WHERE b.g = a.v)) + COUNT(*) AS x FROM a GROUP BY g" },
        { "after-another-aggregate", "SELECT g, COUNT(*) AS n, MAX((SELECT MAX(b.v) FROM b WHERE b.g = a.v)) AS m FROM a GROUP BY g" },
        { "in-select-and-having", "SELECT g, MIN((SELECT MAX(b.v) FROM b WHERE b.g = a.v)) AS lo, SUM(v) AS s FROM a GROUP BY g HAVING MAX((SELECT MIN(b.v) FROM b WHERE b.g = a.v)) IS NOT NULL" },
        { "two-in-one-argument", "SELECT SUM((SELECT COUNT(*) FROM b WHERE b.g = a.g) - (SELECT COUNT(*) FROM b WHERE b.v = a.v)) AS s FROM a" },
        { "in-a-cast-of-an-aggregate", "SELECT g, CAST(SUM((SELECT COUNT(*) FROM b WHERE b.g = a.v)) AS INT) AS s FROM a GROUP BY g" },
        { "in-a-negated-aggregate", "SELECT g, -MAX((SELECT MIN(b.v) FROM b WHERE b.g = a.v)) AS m FROM a GROUP BY g" },
        { "in-a-function-of-an-aggregate", "SELECT g, ABS(MIN((SELECT MAX(b.v) FROM b WHERE b.g = a.v)) - 2) AS m FROM a GROUP BY g" },
        { "in-the-values-of-an-in-list", "SELECT g, COUNT(*) IN (1, SUM((SELECT COUNT(*) FROM b WHERE b.g = a.v))) AS i FROM a GROUP BY g" },
        { "in-every-part-of-a-case", "SELECT g, CASE WHEN MAX((SELECT COUNT(*) FROM b WHERE b.g = a.v)) > 1 THEN MIN((SELECT COUNT(*) FROM b WHERE b.v = a.v)) ELSE -SUM((SELECT COUNT(*) FROM b WHERE b.v = a.g)) END AS x FROM a GROUP BY g" },
        { "in-an-is-null-of-an-aggregate", "SELECT g, MAX((SELECT MAX(b.v) FROM b WHERE b.g = a.v)) IS NULL AS n FROM a GROUP BY g" },
        { "an-in-within-having", "SELECT g FROM a GROUP BY g HAVING MAX(CASE WHEN v IN (SELECT b.v FROM b WHERE b.g = a.g) THEN 1 ELSE 0 END) = 1" },
        { "an-exists-within-having", "SELECT g, COUNT(*) AS n FROM a GROUP BY g HAVING SUM(CASE WHEN EXISTS (SELECT 1 FROM b WHERE b.g = a.v) THEN 1 ELSE 0 END) >= 1" },
        // In a GROUP BY key.
        { "a-key", "SELECT COUNT(*) AS n FROM a GROUP BY (SELECT MAX(b.v) FROM b WHERE b.g = a.v)" },
        { "a-key-by-position", "SELECT (SELECT MAX(b.v) FROM b WHERE b.g = a.v) AS m, COUNT(*) AS n FROM a GROUP BY 1" },
        { "beside-a-column", "SELECT g, (SELECT MAX(b.v) FROM b WHERE b.g = a.v) AS m, COUNT(*) AS n FROM a GROUP BY 1, 2" },
        { "a-key-in-an-expression", "SELECT v + (SELECT COUNT(*) FROM b) AS x, SUM(g) AS s FROM a GROUP BY 1" },
        { "an-exists-key", "SELECT EXISTS (SELECT 1 FROM b WHERE b.g = a.v) AS e, COUNT(*) AS n FROM a GROUP BY 1" },
        { "an-in-key", "SELECT v IN (SELECT b.v FROM b) AS i, COUNT(*) AS n FROM a GROUP BY 1" },
        { "a-key-and-an-argument", "SELECT (SELECT MAX(b.v) FROM b WHERE b.g = a.v) AS m, SUM((SELECT COUNT(*) FROM b WHERE b.g = a.g)) AS s FROM a GROUP BY 1 HAVING COUNT(*) > 0" },
        { "a-key-beside-a-constant-one", "SELECT (SELECT COUNT(*) FROM b) AS c, (SELECT MAX(b.v) FROM b WHERE b.g = a.g) AS m, COUNT(*) AS n FROM a GROUP BY 1, 2" },
        // Over a WHERE with subqueries of its own.
        { "over-an-exists-in-where", "SELECT g, SUM((SELECT COUNT(*) FROM b WHERE b.g = a.v)) AS s FROM a WHERE v = 1 OR EXISTS (SELECT 1 FROM b WHERE b.v = a.v) GROUP BY g" },
    };

    [Theory]
    [MemberData(nameof(Queries))]
    public void EveryStep_EqualsDuckDb(string name, string sql) => DuckDbStepOracle.EveryStep_EqualsDuckDb(name, sql);
}
