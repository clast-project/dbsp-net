// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.Sql;

/// <summary>
/// SUM over BIGINT is checked: a group whose total leaves the 64-bit range fails the step on every
/// engine, as in Feldera and DuckDB, rather than wrapping. Each accumulator is covered: the structural
/// <c>SqlSumAggregator</c>, the typed trace-backed SUM (beside a MIN, which keeps the typed group off the
/// linear path) and the typed linear SUM.
/// </summary>
public sealed class SumOverflowTests
{
    [Theory]
    [InlineData("SELECT k, SUM(y) AS s FROM a GROUP BY k")]
    [InlineData("SELECT k, SUM(y) AS s, MIN(y) AS m FROM a GROUP BY k")]
    public void BigintSum_PastTheRange_FailsTheStepOnEveryEngine(string sql)
    {
        // a (k INT, x INT, y BIGINT, z INT): one group, long.MaxValue + 1.
        var program = new RandomProgram(TypeFamily.ByName("int"), 0, Signed: false, [new ProgramView("v1", sql, sql)],
            [[new Push("a", [(new object?[] { 1, 0, long.MaxValue, 0 }, 1L), (new object?[] { 1, 0, 1L, 1 }, 1L)])]]);
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.StartsWith("OverflowException", o.AgreedError, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("SELECT k, SUM(y) AS s FROM a GROUP BY k")]
    [InlineData("SELECT k, SUM(y) AS s, MIN(y) AS m FROM a GROUP BY k")]
    public void BigintSum_AtTheEdgeOfTheRange_IsNotAnError(string sql)
    {
        // The same group, one less: long.MaxValue exactly.
        var program = new RandomProgram(TypeFamily.ByName("int"), 0, Signed: false, [new ProgramView("v1", sql, sql)],
            [[new Push("a", [(new object?[] { 1, 0, long.MaxValue - 1, 0 }, 1L), (new object?[] { 1, 0, 1L, 1 }, 1L)])]]);
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.Null(o.AgreedError);
    }
}
