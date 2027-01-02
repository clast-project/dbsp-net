// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Core.Operators.Stateful.Spine;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Everything besides the SQL that decides what a compile builds, as the groups of a cluster compare it
/// (docs/design-distributed.md, D13): the <see cref="CompileOptions"/>, and the switches a thread or an async context may
/// override. The fingerprints do not cover them, and some change no operator's kind: a different
/// <see cref="RangeRankMode.MinRows"/> makes two groups take different exchanges in the same tick.
/// </summary>
/// <remarks>A test finds every such field by reflection, so a new switch is added here, or the test says why not.</remarks>
internal static class CompileSettings
{
    /// <param name="Name">As a difference names it.</param>
    /// <param name="Value">The value in force on this thread, not only an override of it.</param>
    /// <param name="Fields">The fields it covers, as <c>Type.Field</c>.</param>
    internal sealed record Switch(string Name, Func<object?> Value, params string[] Fields);

    internal static IReadOnlyList<Switch> Switches { get; } =
    [
        new("signed inputs", static () => SignedInputsMode.Enabled, "SignedInputsMode._override"),
        new("rank as top-k", static () => RankTopKMode.Enabled, "RankTopKMode._enabled"),
        new("join column pruning", static () => JoinColumnPruningMode.Enabled, "JoinColumnPruningMode._disabledOnThisThread"),
        new("non-linear narrowing", static () => NonLinearNarrowingMode.Mode, "NonLinearNarrowingMode.Mode"),
        new("star join", static () => StarJoinMode.Enabled, "StarJoinMode._enabled"),
        new("range rank", static () => RangeRankMode.Enabled, "RangeRankMode._enabled"),
        new("range rank min rows", static () => RangeRankMode.MinRows, "RangeRankMode._minRows"),
        new("typed compact distinct", static () => CompactAggregatorStateMode.CompactDistinct, "CompactAggregatorStateMode._distinctDisabled"),
        new("typed min/max state", static () => CompactAggregatorStateMode.MinMax, "CompactAggregatorStateMode._minMax"),
        new("min/max state", static () => StructuralCompactAggregatorStateMode.MinMax, "StructuralCompactAggregatorStateMode._minMax"),
        new("exchange fusion", static () => ExchangeFusionMode.Enabled, "ExchangeFusionMode._enabled"),
        new("plain exchange fusion", static () => PlainExchangeFusionMode.Enabled, "PlainExchangeFusionMode._enabled"),
        new("index fusion", static () => IndexFusionMode.Enabled, "IndexFusionMode._enabled"),
        new("hot key split", static () => HotKeySplitMode.Enabled, "HotKeySplitMode._enabled"),
        new("scalar filter fold", static () => ScalarFilterFoldMode.Enabled, "ScalarFilterFoldMode._enabled"),
        new("scalar order", static () => ScalarOrderMode.Enabled, "ScalarOrderMode._enabled"),
        new("join projection fold", static () => JoinProjectionFoldMode.Enabled, "JoinProjectionFoldMode._enabled"),
        new("inline single use", static () => InlineSingleUseMode.Enabled, "InlineSingleUseMode._enabled"),
        new("linear aggregates", static () => LinearAggregateMode.Enabled, "LinearAggregateMode._disabled"),
        new("utf-8 validation", static () => IngestValidation.Utf8, "IngestValidation._utf8Override"),
        new("delta pool", static () => DeltaPoolMode.Enabled, "DeltaPoolMode.Enabled"),
        new("partitioned top-k narrowing", static () => PartitionedTopKNarrowingMode.Override, "PartitionedTopKNarrowingMode.Override"),
        new("partitioned top-k state", static () => PartitionedTopKStateMode.Current, "PartitionedTopKStateMode.Override"),
        new("rank in top-k", static () => RankInTopKMode.Enabled, "RankInTopKMode._enabled"),
        new("partitioned bulk", static () => PartitionedBulkMode.Enabled, "PartitionedBulkMode._enabled"),
        new("step runs", static () => StepRunMode.Enabled, "StepRunMode._enabled"),
        new("key probe", static () => StructuralKeyColumns.ProbeEnabled, "StructuralKeyColumns.ProbeOverride"),
        new("trace blocks", static () => (TraceBlocksMode.Join, TraceBlocksMode.Aggregate, TraceBlocksMode.View, TraceBlocksMode.Distinct,
            TraceBlocksMode.Window, TraceBlocksMode.FreezeEntries, TraceBlocksMode.BlockEntries), "TraceBlocksMode.Override"),
        new("window promote rows", static () => TraceBlocksMode.PromoteRows, "TraceBlocksMode.PromoteOverride"),
        new("window chunk rows", static () => TraceBlocksMode.ChunkRows, "TraceBlocksMode.ChunkOverride"),
        new("step spill", static () => (SpillSettings.StepSpillRows, SpillSettings.ForcedChunkRows), "SpillSettings.StepSpillOverride"),
    ];

    /// <summary>Refuse, before a cluster's circuit is built, an option whose value cannot be compared: a compaction strategy of
    /// the caller's own does not say how it is configured.</summary>
    internal static void RequireComparable(ExecutionShape shape, CompileOptions options)
    {
        if (shape.Cluster is not null && options.Compaction is not (null or TieredCompactionStrategy))
        {
            throw new NotSupportedException(
                $"a group of a cluster compiles only with {nameof(TieredCompactionStrategy)}: the groups cannot compare a {options.Compaction.GetType().Name}");
        }
    }

    /// <summary>The settings a compile on this thread uses, in an order every group shares.</summary>
    internal static IReadOnlyList<PlanFact> InForce(CompileOptions options) =>
    [
        .. Options(options).Select(static o => new PlanFact("compile option", o.Name, Text(o.Value))),
        .. Switches.Select(static s => new PlanFact("compile switch", s.Name, Text(s.Value()))),
    ];

    /// <summary>The arguments of a program's resolve, which it applies through switches of its own.</summary>
    internal static IReadOnlyList<PlanFact> Resolve(bool numericStringCoercion, NullCollation nullCollation, SqlDialect dialect) =>
    [
        new("resolve option", nameof(numericStringCoercion), Text(numericStringCoercion)),
        new("resolve option", nameof(nullCollation), Text(nullCollation)),
        new("resolve option", nameof(dialect), Text(dialect)),
    ];

    private static IEnumerable<(string Name, object? Value)> Options(CompileOptions o) =>
    [
        (nameof(o.TraceFamily), o.TraceFamily),
        (nameof(o.Compaction), o.Compaction switch
        {
            null => null,
            TieredCompactionStrategy t => $"tiered, {t.BatchesPerLevel} batches per level",
            var other => other.GetType().FullName, // refused before the build (RequireComparable)
        }),
        (nameof(o.SpineStagingCapacity), o.SpineStagingCapacity),
        (nameof(o.ShareArrangements), o.ShareArrangements),
        (nameof(o.CoalesceJoinExchange), o.CoalesceJoinExchange),
        (nameof(o.BroadcastSmallDimensionJoins), o.BroadcastSmallDimensionJoins),
        (nameof(o.BroadcastMaxRows), o.BroadcastMaxRows),
        (nameof(o.GatherSubqueryPairs), o.GatherSubqueryPairs),
        (nameof(o.RelationRowCounts), o.RelationRowCounts is { } counts
            ? string.Join(", ", counts.OrderBy(static c => c.Key, StringComparer.Ordinal).Select(static c => $"{c.Key}={Text(c.Value)}"))
            : null),
        (nameof(o.StoredOutput), o.StoredOutput),
        (nameof(o.TypeEligibleProgramViews), o.TypeEligibleProgramViews),
        (nameof(o.MonomorphizeWindowOrderKey), o.MonomorphizeWindowOrderKey),
        (nameof(o.MonomorphizeTopKOrderKey), o.MonomorphizeTopKOrderKey),
        (nameof(o.EliminateDeadColumns), o.EliminateDeadColumns),
        (nameof(o.IngestErrors), o.ResolvedIngestErrors),
    ];

    private static string Text(object? value) => value is null ? "none" : Convert.ToString(value, CultureInfo.InvariantCulture)!;
}
