// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The changes to results between fe5710b5 and 2eaaadcb (#97, #98, #99), written as a release would list them
// (docs/persistence.md, "Migrating to the next release"). No build ships these: they came before the first
// release. They show that such an entry can be written, and scripts/migration-history.sh checks them against
// the build from before the changes.
using DbspNet.Persistence.Migration;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Persistence;

internal static class MigrationHistory
{
    /// <summary>#98 gave the node this property. NULL is what a missing row read before.</summary>
    public static readonly AddedPlanField EmptyValue = new(
        nameof(CorrelatedScalarSubqueryJoinPlan), nameof(CorrelatedScalarSubqueryJoinPlan.EmptyValue), ReadsNull);

    public static readonly StateChange[] Changes =
    [
        // The filter was pushed below the join; now it stays above, where the optimized plan shows it.
        new("#97", "a filter over a FULL JOIN keeps the rows it should", program => program.AnyPlan<FilterPlan>(
            f => f.Input is JoinPlan { JoinType: JoinType.FullOuter })),
        new("#98", "a correlated scalar subquery with no matching row gives its value over no rows (COUNT gives 0, not NULL)",
            program => program.AnyPlan<CorrelatedScalarSubqueryJoinPlan>(j => !ReadsNull(j.EmptyValue))),

        // The extra columns are gone from this build's plans, so the query itself is what tells.
        new("#99", "SELECT * beside a NOT IN, IN or EXISTS subquery has only the tables' columns", program => program.AnyQuery(
            parts => parts.Any(p => p is StarSelectItem) && parts.Any(p => p is InSubqueryExpression or ExistsExpression))),
    ];

    private static bool ReadsNull(object? value) => value is null or ResolvedLiteral { Kind: LiteralKind.Null };
}
