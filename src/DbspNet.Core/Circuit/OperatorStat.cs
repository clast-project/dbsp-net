// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Operators.Stateful;

namespace DbspNet.Core.Circuit;

/// <summary>
/// A point-in-time observability snapshot of one stateful operator, produced by
/// <see cref="RootCircuit.CollectStats"/>. Useful for watching a long-running,
/// bounded-memory pipeline — e.g. seeing trace state shrink as the LATENESS /
/// clock frontier advances.
/// </summary>
/// <param name="Index">The operator's position in <see cref="RootCircuit"/>'s
/// registration order — the same stable id the persistence layer uses.</param>
/// <param name="Name">A short operator-kind label (e.g. <c>IncrementalAggregate</c>).</param>
/// <param name="RetainedRows">Rows / keys currently held in the operator's
/// state (the integral / trace). The headline bounded-memory number.</param>
/// <param name="LastOutputRows">Distinct rows in the delta the operator emitted
/// on the most recent tick (a churn indicator).</param>
/// <param name="GcFrontier">The current GC frontier the operator collects
/// against, or <c>null</c> if it has no frontier wired (no LATENESS / clock
/// watermark reaches it).</param>
/// <param name="GcDroppedTotal">Cumulative count of state rows / keys the
/// operator has garbage-collected since it was created.</param>
/// <param name="ResidentBytes">An estimate of the bytes the operator's state holds in memory
/// (docs/design-memory-limits.md, D4): its blocks in memory, plus its managed entries times a per-trace
/// average. Read from counts, never by walking the heap.</param>
/// <param name="SpilledBytes">Bytes of the operator's state not in memory, at the size it loads at (uncompressed).</param>
/// <param name="View">The view the operator was built for, or null.</param>
public readonly record struct OperatorStat(
    int Index,
    string Name,
    long RetainedRows,
    long LastOutputRows,
    long? GcFrontier,
    long GcDroppedTotal,
    long ResidentBytes = 0,
    long SpilledBytes = 0,
    string? View = null)
{
    public override string ToString()
    {
        var frontier = GcFrontier is { } f
            ? f.ToString(System.Globalization.CultureInfo.InvariantCulture)
            : "—";
        return System.FormattableString.Invariant(
            $"[{Index}] {Name}{(View is null ? "" : $" <{View}>")}: state={RetainedRows} out={LastOutputRows} frontier={frontier} gc={GcDroppedTotal} resident={ResidentBytes} spilled={SpilledBytes}");
    }
}

/// <summary>
/// Per-operator cumulative timing from <see cref="RootCircuit.CollectOperatorProfile"/>:
/// one operator's total wall-clock across every profiled <see cref="RootCircuit.Step"/>,
/// paired with a type label and (for stateful operators) its state / output sizes.
/// <paramref name="RetainedRows"/> and <paramref name="LastOutputRows"/> are <c>-1</c>
/// for stateless (linear) operators that expose no metrics. For an exchange in a parallel circuit,
/// <paramref name="WaitMs"/> is the part of <paramref name="CumulativeMs"/> spent at its barrier, and
/// <paramref name="SplitRows"/> / <paramref name="GatherRows"/> the rows it sent and received on this worker.
/// <paramref name="GcPauseMs"/> is the process's GC pause that elapsed while the operator stepped (part of
/// <paramref name="CumulativeMs"/>); <paramref name="Phases"/>, for an exchange, its cost by sub-phase
/// (indexed by <c>StepProfiler.XPhase</c>: map, split, wait, key, gather, build), else null.
/// </summary>
public readonly record struct OperatorProfile(
    int Index,
    string Name,
    double CumulativeMs,
    long RetainedRows,
    long LastOutputRows,
    string? Label = null,
    long AllocBytes = 0,
    double WaitMs = 0,
    long SplitRows = 0,
    long GatherRows = 0,
    double GcPauseMs = 0,
    IReadOnlyList<PhaseCost>? Phases = null)
{
    /// <summary><see cref="CumulativeMs"/> with the GC pause that landed inside the operator taken out.</summary>
    public double ExGcMs => System.Math.Max(0, CumulativeMs - GcPauseMs);

    /// <summary>
    /// The operator's own work: <see cref="CumulativeMs"/> less the GC pause inside it and, for an exchange,
    /// less its barrier wait. The wait comes from <see cref="Phases"/> with its own GC pause already removed,
    /// so a pause during the wait is subtracted once; without phases, <see cref="WaitMs"/> is used.
    /// GC pauses stop every worker at once and land wherever each worker happens to be, so this, not
    /// <see cref="CumulativeMs"/>, is what ranks operators (docs/design-tpcdi-batch1.md §6b).
    /// </summary>
    public double WorkMs
    {
        get
        {
            var wait = Phases is { Count: > (int)StepProfiler.XPhase.Wait } p
                ? p[(int)StepProfiler.XPhase.Wait].Ms - p[(int)StepProfiler.XPhase.Wait].GcPauseMs
                : WaitMs;
            return System.Math.Max(0, CumulativeMs - GcPauseMs - wait);
        }
    }

    public override string ToString() => System.FormattableString.Invariant(
        $"[{Index}] {Name}{(Label is null ? "" : $" <{Label}>")}: {CumulativeMs:F1}ms state={RetainedRows} out={LastOutputRows} alloc={AllocBytes}");
}

/// <summary>
/// Implemented by stateful operators that expose runtime metrics to
/// <see cref="RootCircuit.CollectStats"/>. Stateless (linear) operators do not
/// implement it and simply don't appear in the collected stats. Reads are
/// on-demand (never on the hot <see cref="RootCircuit.Step"/> path), so an
/// implementation may compute a value lazily even if doing so is O(state).
/// </summary>
/// <summary>Helpers for operators implementing <see cref="IIntrospectable"/>.</summary>
internal static class Metric
{
    /// <summary>An <see cref="IFrontier"/>'s value as a nullable for
    /// <see cref="OperatorStat.GcFrontier"/> — <c>null</c> when the frontier is
    /// absent or still unset (<see cref="long.MinValue"/>).</summary>
    public static long? Frontier(IFrontier? frontier) =>
        frontier is { } f && f.Value != long.MinValue ? f.Value : null;
}

internal interface IIntrospectable
{
    /// <summary>A short operator-kind label for <see cref="OperatorStat.Name"/>.</summary>
    string MetricName { get; }

    /// <summary>Rows / keys currently retained in this operator's state.</summary>
    long RetainedRows { get; }

    /// <summary>Distinct rows in the delta emitted on the most recent tick.</summary>
    long LastOutputRows { get; }

    /// <summary>The GC frontier this operator collects against, or <c>null</c>.</summary>
    long? GcFrontier { get; }

    /// <summary>Cumulative state rows / keys garbage-collected since creation.</summary>
    long GcDroppedTotal { get; }

    /// <summary>
    /// The state's resident-bytes estimate (docs/design-memory-limits.md, D4). Unlike
    /// <see cref="RetainedRows"/>, which may count a blocked trace's rows by decoding it, this must stay
    /// cheap and allocate nothing: a memory-budget report reads it after an out-of-memory. Read between
    /// steps, or with the circuit's workers parked.
    /// </summary>
    MemoryEstimate Memory { get; }
}

/// <summary>One exchange sub-phase's cost in an <see cref="OperatorProfile"/>: wall time, bytes allocated on
/// the stepping thread, and the GC pause that elapsed inside it.</summary>
public readonly record struct PhaseCost(double Ms, long AllocBytes, double GcPauseMs)
{
    public static PhaseCost operator +(PhaseCost a, PhaseCost b) =>
        new(a.Ms + b.Ms, a.AllocBytes + b.AllocBytes, a.GcPauseMs + b.GcPauseMs);
}
