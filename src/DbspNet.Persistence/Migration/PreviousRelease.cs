// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text.Json.Nodes;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;

namespace DbspNet.Persistence.Migration;

/// <summary>
/// The release before this one, and everything that changed since in what persisted state holds
/// (docs/persistence.md, "Migrating to the next release"). <c>migrate</c> reads state of this release and
/// no other. <see cref="ThisRelease.From"/> is the one a build ships with; tests make their own.
/// </summary>
internal sealed record PreviousRelease(string Version)
{
    /// <summary>The stamp its snapshots carry.</summary>
    public string Stamp => EngineStamp.OfRelease(Version);

    /// <summary>Changes to results, and so to what the state should hold. A program one affects is
    /// refused; the release notes list them.</summary>
    public IReadOnlyList<StateChange> StateChanges { get; init; } = [];

    /// <summary>Changes to how a program is planned that leave its state as it was.</summary>
    public IReadOnlyList<PlanRewrite> Rewrites { get; init; } = [];

    /// <summary>Properties that plan or expression records gained.</summary>
    public IReadOnlyList<AddedPlanField> PlanFields { get; init; } = [];

    /// <summary>Formats whose version moved, with the reader of the old one.</summary>
    public IReadOnlyList<OldManifest> OldManifests { get; init; } = [];

    /// <summary>Plan a program as this release did: run <paramref name="compile"/> with every listed
    /// rewrite off and every added property left out of the fingerprint. It must not await, since plan
    /// switches are per thread.</summary>
    internal T PlanningAsBefore<T>(Func<T> compile)
    {
        var scopes = new Stack<IDisposable>();
        try
        {
            scopes.Push(EarlierPlans.Without(PlanFields));
            foreach (var rewrite in Rewrites)
            {
                scopes.Push(rewrite.AsBefore());
            }

            return compile();
        }
        finally
        {
            while (scopes.TryPop(out var scope))
            {
                scope.Dispose();
            }
        }
    }
}

/// <summary>One change to results.</summary>
/// <param name="Id">The issue or pull request, <c>#97</c>.</param>
/// <param name="Description">What changed, for the operator and the release notes.</param>
/// <param name="Affects">Whether a program's state may hold the old results. When it cannot tell it must
/// say yes: a program refused in error starts from empty state, one passed in error stays wrong.</param>
internal sealed record StateChange(string Id, string Description, Func<MigratingProgram, bool> Affects);

/// <summary>One plan change that state does not see.</summary>
/// <param name="WhyStateIsUnchanged">The argument, for the next reader. The operator and schema
/// fingerprints must still match, but they cannot see everything.</param>
/// <param name="AsBefore">Plans the old way on this thread until the result is disposed: the change keeps
/// a switch for one release, as <c>JoinColumnPruningMode</c> is one.</param>
internal sealed record PlanRewrite(string Id, string WhyStateIsUnchanged, Func<IDisposable> AsBefore);

/// <summary>A JSON manifest format whose version moved.</summary>
internal enum ManifestFormat
{
    /// <summary><c>manifest.json</c></summary>
    Snapshot,

    /// <summary><c>parallel.json</c></summary>
    Parallel,
}

/// <summary>How a manifest the previous release wrote becomes this build's: <paramref name="Upgrade"/>
/// changes the parsed object in place. <c>schema_version</c> is set after it.</summary>
internal sealed record OldManifest(ManifestFormat Format, int Version, Action<JsonObject> Upgrade);

/// <summary>What a <see cref="StateChange"/> looks at: the program as this build parses and plans it.
/// Only views the outputs read are here; the others hold no state.</summary>
/// <param name="Views">Each view's name, its parsed query and its optimized plan.</param>
internal sealed record MigratingProgram(IReadOnlyList<(string Name, SqlQuery Query, LogicalPlan Plan)> Views)
{
    /// <summary>Whether some view's plan has a part of type <typeparamref name="T"/> that
    /// <paramref name="matches"/>. Searches everything in the plan, CTE bodies included.</summary>
    public bool AnyPlan<T>(Func<T, bool> matches)
        where T : class =>
        Views.Any(v => PlanParts.Of(v.Plan).OfType<T>().Any(matches));

    /// <summary>Whether some view's query, as written, satisfies <paramref name="matches"/>, given every
    /// part of its syntax tree.</summary>
    public bool AnyQuery(Func<IReadOnlyList<object>, bool> matches) =>
        Views.Any(v => matches([.. PlanParts.Of(v.Query)]));
}
