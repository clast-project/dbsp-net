// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.Sql;

/// <summary>
/// An outer join whose ON is only a residual (no equi-key) lowers to matched ∪ NULLPAD(unmatched)
/// (<c>PlanToCircuit.CompileOuterJoinWithResidual</c>), on the blocked join and on the managed one.
/// A pair is matched only when the residual is TRUE: a NULL residual pads. And a preserved row is
/// matched while some pair it makes has a non-zero weight (<c>NonZeroSet</c>): under
/// <c>DBSPNET_SIGNED_INPUTS</c> a left row deleted before it was inserted makes a pair of weight -1,
/// which still matches, so the row is not padded.
/// </summary>
public sealed class KeylessOuterJoinResidualTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void NullResidual_IsNotAMatch_TheRowIsPadded(bool blocks)
    {
        using var mode = TraceBlocksMode.Use(join: blocks);
        const string Sql = "SELECT a.k, b.k AS bk FROM a LEFT JOIN b ON a.x < b.x";
        var program = Program(Sql, signed: false,
            [new Push("b", [(new object?[] { 0, 5, 0 }, 1L)])],
            [new Push("a", [(new object?[] { 1, null, 0L, 0 }, 1L), (new object?[] { 2, 1, 0L, 0 }, 1L)])]);
        Assert.Equal("(n1, ∅)x1 (n2, n0)x1", Final(program));
        AllEnginesAgree(program);
    }

    [Theory]
    [InlineData("SELECT a.k, b.k AS bk FROM a LEFT JOIN b ON a.x < b.x", false)]
    [InlineData("SELECT a.k, b.k AS bk FROM a LEFT JOIN b ON a.x < b.x", true)]
    [InlineData("SELECT a.k, b.k AS bk FROM b RIGHT JOIN a ON a.x < b.x", false)]
    public void SignedInputs_ANegativePair_StillMatches(string sql, bool blocks)
    {
        using var mode = TraceBlocksMode.Use(join: blocks);
        var program = Program(sql, signed: true,
            [new Push("b", [(new object?[] { 0, 5, 0 }, 1L)])],
            [new Push("a", [(new object?[] { 1, 1, 0L, 0 }, -1L)])]);
        Assert.Equal("(n1, n0)x-1", Final(program));
        AllEnginesAgree(program);
    }

    private static RandomProgram Program(string sql, bool signed, params IReadOnlyList<Push>[] ticks) =>
        new(TypeFamily.ByName("int"), 0, signed, [new ProgramView("v1", sql, sql)], ticks);

    private static void AllEnginesAgree(RandomProgram program)
    {
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.Null(o.AgreedError);
    }

    /// <summary>The batch oracle's v1 after every tick.</summary>
    private static string Final(RandomProgram program)
    {
        var oracle = new BatchOracle(program);
        foreach (var push in program.Ticks.SelectMany(t => t))
        {
            oracle.Push(push.Table, push.Changes);
        }

        return string.Join(" ", oracle.View("v1").Select(kv => $"{kv.Key}x{kv.Value}"));
    }
}
