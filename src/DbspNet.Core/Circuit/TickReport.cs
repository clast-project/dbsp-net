// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>What one group of a cluster did with one table's rows in a tick (docs/design-distributed.md, D9). Every group reads all rows, and keeps those of its own workers.</summary>
/// <param name="Read">The rows that it read.</param>
/// <param name="Split">The rows that it split over the cluster's workers: fewer, where equal rows were one by then, or one was refused.</param>
/// <param name="Kept">Those of them that are its own workers'.</param>
internal sealed record TableCount(string Table, long Read, long Split, long Kept);

/// <summary>What one group says of a tick that it ran, beside its partials.</summary>
/// <param name="Tables">By table, in the order of the input.</param>
/// <param name="Ingest">How long it read and split its input, in seconds,</param>
/// <param name="Step">ran the tick,</param>
/// <param name="Output">and wrote what came of it.</param>
internal sealed record TickReport(IReadOnlyList<TableCount> Tables, double Ingest, double Step, double Output)
{
    /// <summary>
    /// Why the groups cannot have run the same input; null if they have. All must have read and split the same numbers of rows, and each row must have been kept by one. Without this, a group that read
    /// something else gives a wrong result, and nobody notices.
    /// </summary>
    /// <param name="groups">By group; null: that one says nothing of its input. All do, or none.</param>
    /// <param name="named">Whether they were told which input to read. Then none may be silent.</param>
    internal static string? Difference(IReadOnlyList<TickReport?> groups, bool named)
    {
        if (!named && groups.All(g => g is null))
        {
            return null;
        }

        for (var g = 0; g < groups.Count; g++)
        {
            if (groups[g] is null)
            {
                return $"group {g} does not say what it read";
            }

            if (!groups[g]!.Tables.Select(t => t.Table).SequenceEqual(groups[0]!.Tables.Select(t => t.Table)))
            {
                return $"group 0 read the tables {Names(0)}, and group {g} {Names(g)}";
            }
        }

        for (var t = 0; t < groups[0]!.Tables.Count; t++)
        {
            var (first, kept) = (groups[0]!.Tables[t], 0L);
            for (var g = 0; g < groups.Count; g++)
            {
                var own = groups[g]!.Tables[t];
                if (own.Read != first.Read)
                {
                    return $"table {first.Table}: group 0 read {first.Read} rows, and group {g} {own.Read}";
                }

                if (own.Split != first.Split)
                {
                    return $"table {first.Table}: group 0 split {first.Split} rows, and group {g} {own.Split}";
                }

                kept += own.Kept;
            }

            if (kept != first.Split)
            {
                return $"table {first.Table}: of {first.Split} rows the groups together kept {kept}";
            }
        }

        return null;

        string Names(int g) => $"[{string.Join(", ", groups[g]!.Tables.Select(t => t.Table))}]";
    }
}
