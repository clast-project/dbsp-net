// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Connectors.Abstractions;

namespace DbspNet.Server;

/// <summary>
/// Whether a parallel deploy gathers the pairs of a correlated subquery that no equality links to the outer query
/// (<c>b.v &lt; a.v</c>) on one worker, as <c>DBSPNET_SUBQUERY_PAIRS=gather</c> asks, or spreads them
/// (<see cref="DbspNet.Sql.Compiler.CompileOptions.GatherSubqueryPairs"/>). It decides where the state lives, so a
/// persistent deploy records it like <see cref="BroadcastJoins"/>, and a restore compiles with what was recorded, whatever
/// the setting is by then. A snapshot without the key was written with the pairs spread.
/// </summary>
internal static class SubqueryPairs
{
    /// <summary>The checkpoint-metadata key the choice is recorded under.</summary>
    public const string MetadataKey = "compile.subquery_pairs";

    private const string Gather = "gather";

    /// <summary>The choice a snapshot with this metadata was written with.</summary>
    public static bool Gathered(IReadOnlyDictionary<string, string> metadata) =>
        metadata.TryGetValue(MetadataKey, out var recorded) && recorded == Gather;

    /// <summary>The choice for this deploy: what <paramref name="checkpoint"/>'s current parallel snapshot was written with,
    /// or on a fresh start the <paramref name="setting"/>. Recorded in <paramref name="checkpoint"/> for the snapshots to
    /// come.</summary>
    public static async Task<bool> ChooseAsync(bool setting, SnapshotCheckpointStore? checkpoint, CancellationToken cancellationToken)
    {
        if (checkpoint is null)
        {
            return setting;
        }

        var gather = await checkpoint.RecordedParallelMetadataAsync(cancellationToken).ConfigureAwait(false) is { } recorded
            ? Gathered(recorded)
            : setting;
        if (gather)
        {
            checkpoint.ProgramMetadata[MetadataKey] = Gather;
        }
        else
        {
            checkpoint.ProgramMetadata.Remove(MetadataKey);
        }

        return gather;
    }
}
