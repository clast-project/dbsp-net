// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Persistence.Migration;

/// <summary>
/// What this build migrates from. THE LIST TO UPDATE when a change alters what persisted state holds or
/// how a program is planned (docs/persistence.md, "Migrating to the next release"):
/// <list type="bullet">
/// <item>results change: a <see cref="StateChange"/>;</item>
/// <item>the plan changes but its state does not: a <see cref="PlanRewrite"/>, with a switch that
/// still plans the old way;</item>
/// <item>a plan or expression record gains a property: an <see cref="DbspNet.Sql.Plan.AddedPlanField"/>;</item>
/// <item>a manifest's version moves: an <see cref="OldManifest"/>.</item>
/// </list>
/// Straight after a release N is tagged, <see cref="Shipped"/> becomes <c>new("N")</c> with empty lists,
/// and the old entries' switches and readers are deleted.
/// </summary>
internal static class ThisRelease
{
    // No release has been made, so there is none to migrate from.
    private static PreviousRelease? Shipped => null;

    private static readonly AsyncLocal<PreviousRelease?> Override = new();

    /// <summary>The one release whose state this build migrates, or null before the first.</summary>
    public static PreviousRelease? From => Override.Value ?? Shipped;

    /// <summary>Migrate from <paramref name="release"/> in the current async context until the result is
    /// disposed (tests: there is no second release yet).</summary>
    internal static IDisposable Use(PreviousRelease release)
    {
        var previous = Override.Value;
        Override.Value = release;
        return new Scope(previous);
    }

    private sealed class Scope(PreviousRelease? previous) : IDisposable
    {
        public void Dispose() => Override.Value = previous;
    }
}
