// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Compiler;

namespace DbspNet.Tests.Sql;

/// <summary>
/// The merged key of a <c>FULL JOIN ... USING</c> is NULL for a row kept from a side where its key is NULL, so its type is
/// nullable when either side's is. It was typed NOT NULL, and what reads the type took the NULL for a value: <c>NOT IN</c>
/// kept the row.
/// </summary>
public class FullJoinUsingNullKeyTests
{
    private static ParallelCompiledProgram Compile(string view, int workers)
    {
        string[] program =
        [
            "CREATE TABLE a (k INT, v INT NOT NULL)",
            "CREATE TABLE b (k INT NOT NULL, w INT NOT NULL)",
            "CREATE TABLE c (k BIGINT, w INT NOT NULL)",
            "CREATE TABLE f (k INT NOT NULL)",
            "CREATE VIEW q AS " + view,
        ];
        Assert.True(SqlProgram.TryCompileParallel(program, new HashSet<string>(["q"], StringComparer.Ordinal), workers, out var compiled));
        return compiled!;
    }

    [Theory]
    [InlineData("SELECT k FROM a FULL JOIN b USING (k)", true)]
    [InlineData("SELECT k FROM b FULL JOIN a USING (k)", true)]
    [InlineData("SELECT k FROM b FULL JOIN c USING (k)", true)]
    [InlineData("SELECT k FROM b FULL JOIN f USING (k)", false)]
    public void TheMergedKeyIsNullableWhenEitherSidesIs(string view, bool nullable)
    {
        using var p = Compile(view, 1);
        Assert.Equal(nullable, p.Outputs["q"].Schema[0].Type.Nullable);
    }

    [Theory]
    [InlineData("SELECT x.k, x.v FROM (SELECT k, a.v AS v FROM a FULL JOIN b USING (k)) x WHERE x.k NOT IN (SELECT f.k FROM f)", "(1,8) (4,NULL)")]
    [InlineData("SELECT x.k, x.v FROM (SELECT k, a.v AS v FROM a FULL JOIN b USING (k)) x WHERE NOT EXISTS (SELECT 1 FROM f WHERE f.k = x.k)", "(1,8) (4,NULL) (NULL,7)")]
    public void ANullKey_IsNoValueToAnAntiJoin(string view, string expected)
    {
        foreach (var workers in new[] { 1, 2, 3 })
        {
            using var p = Compile(view, workers);
            p.Table("a").Push([([null, 7], 1), ([1, 8], 1), ([2, 9], 1)]);
            p.Table("b").Push([([4, 5], 1)]);
            p.Table("f").Push([([2], 1)]);
            p.Step();
            var rows = p.Outputs["q"].CurrentView
                .Where(r => r.Value.Value != 0)
                .Select(r => $"({r.Key[0] ?? "NULL"},{r.Key[1] ?? "NULL"})" + (r.Value.Value == 1 ? "" : "*" + r.Value.Value))
                .Order(StringComparer.Ordinal);
            Assert.Equal((workers, expected), (workers, string.Join(" ", rows)));
        }
    }
}
