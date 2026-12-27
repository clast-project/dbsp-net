// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Tests.EndToEnd;

/// <summary>
/// A WHERE over an outer join, against DuckDB (docs/skipped.md, the logical-plan optimizer): after
/// every step of random multiset inserts and deletes into two tables, every compile path (the plan as written,
/// typed, structural and spine; the optimized plan; a serial and a parallel program, which optimize) and the
/// batch oracle equal DuckDB's rows. A conjunct on a side the join fills with NULLs must stay above it: below
/// it, it removes that side's rows, and the OTHER side's rows that matched them are padded and returned
/// instead of dropped. The values are few and often NULL, so rows match, miss and pad.
/// </summary>
public class OuterJoinFiltersDuckDbTests
{
    public static TheoryData<string, string> Queries => new()
    {
        // The reported case: a FULL join filtered on one side returned the other side's unmatched rows padded.
        { "full-right-side", "SELECT a.g, b.g FROM a FULL JOIN b ON a.g = b.g WHERE b.g = 1" },
        { "full-self-join", "SELECT x.g, y.g FROM a AS x FULL JOIN a AS y ON x.g = y.g WHERE y.g = 1" },
        { "full-left-side", "SELECT a.g, a.v, b.v FROM a FULL JOIN b ON a.g = b.g WHERE a.v > 0" },
        { "full-both-sides", "SELECT a.g, b.g FROM a FULL JOIN b ON a.g = b.g WHERE a.v >= 1 AND b.v <= 1" },
        { "full-across", "SELECT a.v, b.v FROM a FULL JOIN b ON a.g = b.g WHERE a.v < b.v" },
        { "full-unmatched-right", "SELECT b.g, b.v FROM a FULL JOIN b ON a.g = b.g WHERE a.g IS NULL" },
        { "full-unmatched-either", "SELECT a.g, b.g FROM a FULL JOIN b ON a.g = b.g WHERE a.g IS NULL OR b.g IS NULL" },
        { "full-coalesce", "SELECT a.g, b.g, b.v FROM a FULL JOIN b ON a.g = b.g WHERE COALESCE(a.v, b.v) = 1" },
        { "full-or-of-sides", "SELECT a.g, b.g FROM a FULL JOIN b ON a.g = b.g WHERE a.v = 0 OR b.v = 2" },
        { "full-false", "SELECT a.g, b.g FROM a FULL JOIN b ON a.g = b.g WHERE 1 = 0" },
        { "full-true-and-a-side", "SELECT a.g, b.g FROM a FULL JOIN b ON a.g = b.g WHERE 1 = 1 AND b.v IS NOT NULL" },
        { "full-with-a-residual", "SELECT a.g, a.v, b.v FROM a FULL JOIN b ON a.g = b.g AND a.v < b.v WHERE b.v = 2" },
        { "full-keyless", "SELECT a.v, b.v FROM a FULL JOIN b ON a.v < b.v WHERE a.g = 1" },
        { "left-padded-side", "SELECT a.g, b.v FROM a LEFT JOIN b ON a.g = b.g WHERE b.v = 1" },
        { "left-padded-side-is-null", "SELECT a.g, a.v FROM a LEFT JOIN b ON a.g = b.g WHERE b.g IS NULL" },
        { "left-preserved-side", "SELECT a.g, a.v, b.v FROM a LEFT JOIN b ON a.g = b.g WHERE a.v <> 1" },
        { "left-false", "SELECT a.g, b.v FROM a LEFT JOIN b ON a.g = b.g WHERE 1 = 0" },
        { "right-padded-side", "SELECT a.v, b.g FROM a RIGHT JOIN b ON a.g = b.g WHERE a.v = 1" },
        { "right-padded-side-coalesce", "SELECT a.v, b.g FROM a RIGHT JOIN b ON a.g = b.g WHERE COALESCE(a.v, 0) = 0" },
        { "right-preserved-side", "SELECT a.v, b.g, b.v FROM a RIGHT JOIN b ON a.g = b.g WHERE b.v > 0" },
        { "nested-full-in-left", "SELECT a.g, j.bg, j.cv FROM a LEFT JOIN (SELECT b.g AS bg, c.v AS cv FROM b FULL JOIN a AS c ON b.g = c.g WHERE c.v = 1) AS j ON a.g = j.bg WHERE j.cv IS NULL" },
        { "full-under-an-aggregate", "SELECT b.g, COUNT(*) AS n FROM a FULL JOIN b ON a.g = b.g WHERE a.v = 1 GROUP BY b.g" },
    };

    [Theory]
    [MemberData(nameof(Queries))]
    public void EveryStep_EqualsDuckDb(string name, string sql) => DuckDbStepOracle.EveryStep_EqualsDuckDb(name, sql);
}
