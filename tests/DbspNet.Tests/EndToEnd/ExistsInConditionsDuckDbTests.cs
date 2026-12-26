// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Tests.EndToEnd;

/// <summary>
/// A correlated EXISTS or NOT EXISTS in a WHERE, below its top-level AND: under OR, NOT, CASE or a comparison (#107).
/// There it is a value of each row, not a semi-join. Against DuckDB, on every compile path.
/// </summary>
public class ExistsInConditionsDuckDbTests
{
    public static TheoryData<string, string> Queries => new()
    {
        // The reported case (#107).
        { "exists-or", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR v > 1" },
        { "not-exists-or", "SELECT g, v FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR v > 1" },
        { "exists-or-exists", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND b.v = 1) OR EXISTS (SELECT 1 FROM b WHERE b.v = a.v)" },
        { "exists-or-not-exists-of-the-same", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR NOT EXISTS (SELECT 1 FROM b WHERE b.g = a.v)" },
        { "exists-on-two-columns-or", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND a.v = b.v) OR g = 0" },
        // NULL AND TRUE is NULL, and a row is kept only where the condition is true.
        { "not-of-a-conjunction", "SELECT g, v FROM a WHERE NOT (EXISTS (SELECT 1 FROM b WHERE b.g = a.g) AND v = 1)" },
        { "exists-in-a-case", "SELECT g, v FROM a WHERE CASE WHEN EXISTS (SELECT 1 FROM b WHERE b.g = a.g) THEN v = 1 ELSE v = 2 END" },
        { "exists-compared", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) = (v = 1)" },
        // Beside the other subqueries a condition may hold.
        { "exists-or-in", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR v IN (SELECT b.v FROM b WHERE b.g = a.g)" },
        { "exists-or-not-in", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR v NOT IN (SELECT b.v FROM b)" },
        { "exists-or-an-uncorrelated-one", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR EXISTS (SELECT 1 FROM b WHERE b.v = 2)" },
        { "exists-or-a-scalar", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR v = (SELECT MAX(b.v) FROM b)" },
        { "exists-or-a-correlated-scalar", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.v) OR v > (SELECT COUNT(*) FROM b WHERE b.g = a.g)" },
        { "beside-a-semi-join", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) AND (NOT EXISTS (SELECT 1 FROM b WHERE b.v = a.v) OR v = 1)" },
        { "beside-a-plain-conjunct", "SELECT g, v FROM a WHERE g > 0 AND (EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR v = 0)" },
        // The hidden count is the filter's own: nothing above sees it.
        { "star", "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR v > 1" },
        { "star-distinct", "SELECT DISTINCT * FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR v > 1" },
        { "under-an-aggregate", "SELECT g, COUNT(*) AS n FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR v > 1 GROUP BY g" },
        { "over-a-join", "SELECT a.g, c.v FROM a JOIN a AS c ON a.g = c.g WHERE EXISTS (SELECT 1 FROM b WHERE b.v = c.v) OR a.v = 1" },
        { "in-a-derived-table", "SELECT t.g FROM (SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g) OR v > 1) AS t WHERE t.v < 2" },
        { "in-an-uncorrelated-subquery", "SELECT g FROM a WHERE v IN (SELECT c.v FROM a AS c WHERE EXISTS (SELECT 1 FROM b WHERE b.g = c.g) OR c.v = 0)" },
        // In a subquery that is correlated itself: its own equality is found above the count it drops.
        { "in-a-correlated-exists", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND (b.v = 1 OR EXISTS (SELECT 1 FROM a AS c WHERE c.g = b.v)))" },
        { "in-a-correlated-not-in", "SELECT g, v FROM a WHERE v NOT IN (SELECT b.v FROM b WHERE b.g = a.g AND (b.v = 1 OR NOT EXISTS (SELECT 1 FROM a AS c WHERE c.g = b.v)))" },
        { "in-a-correlated-in-under-or", "SELECT g, v FROM a WHERE v = 0 OR v IN (SELECT b.v FROM b WHERE b.g = a.g AND (b.v = 1 OR EXISTS (SELECT 1 FROM a AS c WHERE c.g = b.v)))" },
        { "in-a-correlated-scalar", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.g = a.g AND (b.v = 1 OR EXISTS (SELECT 1 FROM a AS c WHERE c.g = b.v))) AS n FROM a" },
        { "in-a-correlated-scalar-with-in", "SELECT g, v, (SELECT MAX(b.v) FROM b WHERE b.g = a.g AND (b.v = 1 OR b.v IN (SELECT c.g FROM a AS c))) AS m FROM a" },
    };

    [Theory]
    [MemberData(nameof(Queries))]
    public void EveryStep_EqualsDuckDb(string name, string sql) => DuckDbStepOracle.EveryStep_EqualsDuckDb(name, sql);
}
