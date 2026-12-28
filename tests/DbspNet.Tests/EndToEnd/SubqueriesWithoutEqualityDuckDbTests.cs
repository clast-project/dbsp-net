// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Compiler;

namespace DbspNet.Tests.EndToEnd;

/// <summary>
/// A correlated subquery that no equality links to the outer query: every value of the outer rows is compared with every
/// row it reads. On several workers the pairs are spread over a grid of them, or one side is on every worker, or both are
/// gathered on one.
/// </summary>
public class SubqueriesWithoutEqualityDuckDbTests
{
    private static CompileOptions Counts(long a, long b) => new()
    {
        BroadcastMaxRows = 10,
        RelationRowCounts = new Dictionary<string, long>(StringComparer.Ordinal) { ["a"] = a, ["b"] = b },
    };

    private static readonly DuckDbStepOracle.OnWorkers[] Placements =
    [
        new("1 x 2", 2),
        new("2 x 2", 4),
        new("2 x 3", 6),
        new("the outer values on 3 workers", 3, Counts(a: 5, b: 1000)),
        new("the subquery's rows on 3 workers", 3, Counts(a: 1000, b: 5)),
        new("gathered", 3, new CompileOptions { GatherSubqueryPairs = true }),
    ];

    public static TheoryData<string, string> Queries() => new()
    {
        { "count", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.v < a.v) AS n FROM a" },
        { "sum", "SELECT g, v, (SELECT SUM(b.v) FROM b WHERE b.v <> a.v) AS s FROM a" },
        { "max-in-the-where", "SELECT g, v FROM a WHERE v > (SELECT MAX(b.v) FROM b WHERE b.g < a.g)" },
        { "two-comparisons", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.v >= a.v AND b.g <= a.g) AS n FROM a" },
        { "exists", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v > a.v)" },
        { "not-exists", "SELECT g, v FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.v > a.v)" },
        { "in", "SELECT g, v FROM a WHERE v IN (SELECT b.g FROM b WHERE b.v < a.v)" },
        { "not-in", "SELECT g, v FROM a WHERE v NOT IN (SELECT b.g FROM b WHERE b.v < a.v)" },
        { "under-an-or", "SELECT g, v FROM a WHERE v = 0 OR EXISTS (SELECT 1 FROM b WHERE b.v > a.v AND b.g <> a.g)" },
        { "an-or-with-an-equality", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v = a.v OR b.g = 1)" },
        { "one-expression-of-both", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v + a.v = 1)" },
        { "null-to-null", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.v IS NOT DISTINCT FROM a.v) AS n FROM a" },
        { "a-filter-of-its-own", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.v < a.v AND b.g = 1) AS n FROM a" },
        { "distinct-values", "SELECT g, v, (SELECT COUNT(DISTINCT b.g) FROM b WHERE b.v <= a.v) AS n FROM a" },
        // The value is not a column of b any more, by which b's rows may be spread.
        { "grouped-by-a-value-of-both", "SELECT g, v, (SELECT MAX(u.c) FROM (SELECT t.d, COUNT(*) AS c FROM (SELECT ABS(b.v - a.v) AS d FROM b) AS t GROUP BY t.d) AS u) AS n FROM a" },
        { "in-of-a-distinct", "SELECT g, v FROM a WHERE g IN (SELECT DISTINCT b.g FROM b WHERE b.v <= a.v)" },
        { "one-outer-column-twice", "SELECT g, (SELECT COUNT(*) FROM b WHERE b.g < a.g AND b.v <> a.g) AS n FROM a" },
        // It reads the outer row, but not in its WHERE: every row there is with every value.
        { "in-an-aggregate", "SELECT g, v, (SELECT SUM(b.v * a.v) FROM b) AS s FROM a" },
        { "in-having", "SELECT g, v, (SELECT MAX(b.v) FROM b HAVING MAX(b.v) > a.v) AS m FROM a" },
        { "in-the-select-list-of-an-in", "SELECT g, v FROM a WHERE v IN (SELECT b.v + a.g FROM b)" },
        { "in-a-group-key", "SELECT g, v FROM a WHERE v IN (SELECT COUNT(*) FROM b GROUP BY b.v + a.v)" },
        // Several tables.
        { "in-an-on", "SELECT g, v, (SELECT COUNT(*) FROM b JOIN b AS c ON b.v = c.g AND c.v > a.v) AS n FROM a" },
        { "over-a-comma-join", "SELECT g, v, (SELECT COUNT(*) FROM b, b AS c WHERE b.v < a.v AND c.v > a.v) AS n FROM a" },
        { "a-table-without-a-key-beside-a-linked-one", "SELECT g, v, (SELECT COUNT(*) FROM b, b AS c WHERE b.g = a.g AND c.v < a.v) AS n FROM a" },
        { "the-rows-a-left-join-keeps", "SELECT g, v, (SELECT COUNT(*) + COUNT(c.v) FROM b LEFT JOIN b AS c ON c.g = b.v AND c.v = a.v) AS n FROM a" },
        { "a-branch-that-reads-no-outer-row", "SELECT g, v FROM a WHERE v IN (SELECT b.v FROM b WHERE b.g = a.g UNION ALL SELECT c.g FROM b AS c)" },
        { "a-branch-linked-by-another-column", "SELECT g FROM a WHERE EXISTS (SELECT 1 FROM (SELECT b.g + a.g AS j FROM b WHERE b.g = a.v UNION ALL SELECT c.v FROM b AS c) AS u WHERE u.j = 1)" },
        { "an-except", "SELECT g, v, (SELECT COUNT(*) FROM (SELECT b.v FROM b WHERE b.g < a.g EXCEPT SELECT b.v FROM b WHERE b.g > a.g) AS u) AS n FROM a" },
        { "a-derived-table", "SELECT g, v, (SELECT MAX(u.n) FROM (SELECT b.g, COUNT(*) AS n FROM b WHERE b.v < a.v GROUP BY b.g) AS u) AS m FROM a" },
        // Two levels.
        { "two-levels", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v < a.v AND NOT EXISTS (SELECT 1 FROM b AS c WHERE c.v > b.v AND c.v < a.v))" },
        { "two-levels-by-the-innermost-alone", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE NOT EXISTS (SELECT 1 FROM b AS c WHERE c.g = b.g AND c.v = a.v))" },
        { "two-levels-left-of-an-in", "SELECT g, v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE a.v IN (SELECT c.v FROM b AS c WHERE c.g = b.g))" },
        { "two-levels-scalar", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.v < (SELECT COUNT(*) FROM b AS c WHERE c.v < a.v)) AS n FROM a" },
        { "two-levels-of-which-the-outer-is-linked", "SELECT g FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.g = a.g AND EXISTS (SELECT 1 FROM b AS c WHERE EXISTS (SELECT 1 FROM b AS d WHERE d.v = a.v)))" },
        // Where the subquery stands.
        { "for-each-group", "SELECT g, COUNT(*) AS n, (SELECT COUNT(*) FROM b WHERE b.v < a.g) AS m FROM a GROUP BY g" },
        { "in-having-of-the-query", "SELECT g FROM a GROUP BY g HAVING SUM(v) > (SELECT COUNT(*) FROM b WHERE b.v <= a.g)" },
        { "in-a-key-by-position", "SELECT EXISTS (SELECT 1 FROM b JOIN b AS c ON b.g = c.g AND c.v > a.v) AS e, COUNT(*) AS n FROM a GROUP BY 1" },
        { "over-groups", "SELECT s, (SELECT COUNT(*) FROM b WHERE b.v < t.s) AS n FROM (SELECT g, SUM(v) AS s FROM a GROUP BY g) AS t" },
        { "several-beside-each-other", "SELECT g, v, (SELECT COUNT(*) FROM b WHERE b.v < a.v) AS lo, (SELECT COUNT(*) FROM b WHERE b.v > a.v) AS hi, EXISTS (SELECT 1 FROM b WHERE b.g > a.g) AS e FROM a" },
    };

    [Theory]
    [MemberData(nameof(Queries))]
    public void EveryStep_EqualsDuckDb(string name, string sql) =>
        DuckDbStepOracle.EveryStep_EqualsDuckDb(name, sql, iterations: 12, parallel: Placements);
}
