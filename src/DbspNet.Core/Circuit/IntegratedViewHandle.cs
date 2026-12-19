// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;

namespace DbspNet.Core.Circuit;

/// <summary>
/// Handle exposing the full materialized contents of a circuit output — the
/// running integral of its delta stream, maintained by an <c>IntegrateOp</c>
/// (the DBSP integration operator at the output boundary). After
/// <see cref="RootCircuit.Step"/>, <see cref="Current"/> is the whole current view,
/// for a truncate-mode sink to write as a full snapshot per batch. Distinct from
/// <see cref="OutputHandle{T}"/>, which exposes only the tick's delta.
/// </summary>
/// <remarks><see cref="Current"/> is a live reference whose contents change on the
/// next <see cref="RootCircuit.Step"/> — read it before stepping again.</remarks>
public sealed class IntegratedViewHandle<TRow> : IDetachablePort
    where TRow : notnull
{
    private IntegrateOp<TRow>? _op;

    private IntegrateOp<TRow> Op =>
        _op ?? throw new ObjectDisposedException(nameof(IntegratedViewHandle<TRow>), "its parallel program was disposed with an abandoned worker");

    void IDetachablePort.Detach() => _op = null;

    internal IntegratedViewHandle(IntegrateOp<TRow> op)
    {
        _op = op;
        op.PinInput(); // LastDelta reads the input after the step
    }

    /// <summary>The full view contents after the most recent step.</summary>
    public ZSet<TRow, Z64> Current => Op.View;

    /// <summary>Every row of the view, without reading a lazily restored view into memory
    /// (docs/design-durable-state.md §1f, increment 6).</summary>
    public IEnumerable<KeyValuePair<TRow, Z64>> EnumerateCurrent() => Op.EnumerateView();

    /// <summary>True while the view holds rows not yet read from a lazy restore.</summary>
    internal bool IsCold => Op.IsCold;

    /// <summary>Whether enumerating the view decodes rows (cold, or held as blocks).</summary>
    internal bool EnumerationDecodes => Op.EnumerationDecodes;

    /// <summary>The view held as blocks, if it is (docs/design-bounded-memory.md §3h).</summary>
    internal DbspNet.Core.Operators.Stateful.Blocks.BlockedIndexedTrace? ViewTrace => Op.ViewTrace;

    /// <summary>The view's resident-bytes estimate (docs/design-memory-limits.md, D4): from counts, allocating
    /// nothing. Read between steps.</summary>
    internal MemoryEstimate Memory => Op.Memory;

    /// <summary>The number of rows in <see cref="Current"/>, without forming it.</summary>
    public int Count => Op.ViewCount;

    /// <summary>The sum of the view's weights (SQL <c>COUNT(*)</c>, duplicates counted), kept current
    /// once first read: the first read sums the view, later ones are O(1).</summary>
    public long TotalWeight => Op.TotalWeight;

    /// <summary><see cref="TotalWeight"/> unnarrowed (#49: a shard's total can be past the range
    /// when the view's, summed across shards, isn't).</summary>
    internal Int128 TotalWeightExact => Op.TotalWeightExact;

    /// <summary>Whether <see cref="TotalWeight"/> is kept current, so reading it is O(1).</summary>
    internal bool TotalWeightTracked => Op.TotalWeightTracked;

    /// <summary>A row's weight in <see cref="Current"/>, without forming it.</summary>
    public Z64 WeightOf(TRow row) => Op.WeightOf(row);

    /// <summary>The change the most recent step applied to the view (its input delta).</summary>
    public ZSet<TRow, Z64> LastDelta => Op.LastDelta;
}
