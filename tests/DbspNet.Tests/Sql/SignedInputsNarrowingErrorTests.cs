// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Tests.EndToEnd.RandomPrograms;
using ProgramView = DbspNet.Tests.EndToEnd.RandomPrograms.ProgramView;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Under <c>DBSPNET_SIGNED_INPUTS</c> a narrowing projection can cancel a +1 and a -1 row that differ
/// only in a dropped column, so an expression that would raise on them in the plan as written is never
/// evaluated (docs/design-robustness.md, Phase 1, random-program finding 9). The optimizer keeps such a
/// plan whole when an expression above may raise (<c>PlanOptimizer.MayRaise</c>): an unchecked CAST may,
/// a TRY_CAST may not. And an aggregate's input is not narrowed when an argument may raise.
/// </summary>
public sealed class SignedInputsNarrowingErrorTests
{
    private const string L = "CREATE TABLE l (k INT NOT NULL, a INT NOT NULL, b INT NOT NULL)";
    private const string R = "CREATE TABLE r (k INT NOT NULL, c INT NOT NULL, d INT NOT NULL)";

    [Theory]
    [InlineData("SELECT CAST(l.a AS BIGINT) AS e, r.c FROM l JOIN r ON l.k = r.k", 3)]
    [InlineData("SELECT TRY_CAST(l.a AS BIGINT) AS e, r.c FROM l JOIN r ON l.k = r.k", 2)]
    public void SignedInputs_JoinPruning_StopsAtACastThatMayRaise(string sql, int signedLeftWidth)
    {
        Assert.Equal(2, FindJoin(Plan(sql, signed: false)).Left.Schema.Count);
        Assert.Equal(signedLeftWidth, FindJoin(Plan(sql, signed: true)).Left.Schema.Count);
    }

    /// <summary>The cast's error, observed: a's two rows differ only in z, which the view does not read.
    /// The plan as written casts both and fails; a pruned join would cancel them and not.</summary>
    [Fact]
    public void SignedInputs_JoinPruning_KeepsACastsError()
    {
        const string Sql = "SELECT a.k, CAST(a.y AS INT) AS e FROM a JOIN c ON a.k = c.k";
        var program = new RandomProgram(TypeFamily.ByName("int"), 0, Signed: true, [new ProgramView("v1", Sql, Sql)],
            [[new Push("c", [(new object?[] { 0, 1 }, 1L)])],
             [new Push("a", [(new object?[] { 0, 1, 5_000_000_000L, 0 }, 1L), (new object?[] { 0, 1, 5_000_000_000L, 1 }, -1L)])]]);
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.StartsWith("OverflowException", o.AgreedError, StringComparison.Ordinal);
    }

    /// <summary>An aggregate whose argument may raise keeps its whole input row under signed inputs.
    /// Narrowed to (k, x), a's two rows would cancel in the group before COUNT reads x + 1. COUNT is not
    /// a presence aggregate, so only the error rule keeps it whole.</summary>
    [Fact]
    public void SignedInputs_AggregateNarrowing_KeepsAnArgumentsError()
    {
        const string Sql = "SELECT a.k, COUNT(a.x + 1) AS n FROM a GROUP BY a.k";
        var program = new RandomProgram(TypeFamily.ByName("int"), 0, Signed: true, [new ProgramView("v1", Sql, Sql)],
            [[new Push("a", [(new object?[] { 0, int.MaxValue, 1L, 0 }, 1L), (new object?[] { 0, int.MaxValue, 1L, 1 }, -1L)])]]);
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.StartsWith("OverflowException", o.AgreedError, StringComparison.Ordinal);
    }

    private static LogicalPlan Plan(string sql, bool signed)
    {
        SignedInputsMode.Enabled = signed;
        try
        {
            var resolver = new Resolver(new Catalog());
            resolver.Resolve(Parser.ParseStatement(L));
            resolver.Resolve(Parser.ParseStatement(R));
            return PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query);
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    private static JoinPlan FindJoin(LogicalPlan plan) => plan switch
    {
        JoinPlan j => j,
        ProjectPlan p => FindJoin(p.Input),
        _ => throw new InvalidOperationException($"no join under {plan.GetType().Name}"),
    };
}
