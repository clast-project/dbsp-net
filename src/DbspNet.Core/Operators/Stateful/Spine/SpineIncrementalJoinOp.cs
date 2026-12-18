// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Operators.Stateful.Spine;

/// <summary>
/// Benchmark seam for <see cref="SpineIncrementalJoinOp{TKey,TLeft,TRight,TOut,TWeight}"/>.
/// When set, the join takes the per-key point-probe path (today's
/// <c>GroupFor</c> loop, also the production path for single-key ticks)
/// for every tick instead of the batched galloping merge, so
/// <c>JoinProbeBenchmark</c> can A/B both strategies in one process. Never
/// set in production code — the operator picks the path by tick width.
/// </summary>
internal static class SpineJoinProbeMode
{
    internal static bool ForcePointProbe;
}

/// <summary>
/// Spine-backed incremental inner equi-join. Observable behaviour
/// matches <see cref="IncrementalJoinOp{TKey,TLeft,TRight,TOut,TWeight}"/>;
/// the only difference is that the two integrated traces live in
/// <see cref="SpineIndexedZSetTrace{TKey,TValue,TWeight}"/> rather than
/// the flat <see cref="IndexedZSetTrace{TKey,TValue,TWeight}"/>.
/// </summary>
/// <remarks>
/// <para>The asymmetric two-pass form — <c>dl ⋈ R_t + L_{t-1} ⋈ dr</c>
/// — is unchanged. The integrate ordering (right before, left after)
/// matters identically; the bilinearity argument still holds.</para>
/// <para><b>Probe direction.</b> Each <see cref="SpineJoinProbe.ProbeAndJoin"/>
/// call iterates the delta side and probes the spine trace via
/// <c>GroupFor</c>. This is the steady-state shape (delta &lt;&lt;
/// trace); workloads where the delta is larger than the trace will
/// pay the wrong-side iteration cost. The flat operator would pick the
/// smaller side dynamically.</para>
/// </remarks>
internal sealed class SpineIncrementalJoinOp<TKey, TLeft, TRight, TOut, TWeight> : IOperator, ISnapshotable, IIntrospectable
    where TKey : notnull
    where TLeft : notnull
    where TRight : notnull
    where TOut : notnull
    where TWeight : struct, IZRing<TWeight>
{
    private readonly Stream<IndexedZSet<TKey, TLeft, TWeight>> _leftIn;
    private readonly Stream<IndexedZSet<TKey, TRight, TWeight>> _rightIn;
    private readonly Stream<ZSet<TOut, TWeight>> _output;
    private readonly Func<TKey, TLeft, TRight, TOut> _combine;
    // _combine with the delta/probe arguments swapped, for the second join
    // pass (dr probes the left trace). Cached so Step allocates no delegate.
    private readonly Func<TKey, TRight, TLeft, TOut> _combineSwapped;
    private readonly IComparer<TKey> _keyComparer;
    private readonly SpineIndexedZSetTrace<TKey, TLeft, TWeight> _leftTrace;
    private readonly SpineIndexedZSetTrace<TKey, TRight, TWeight> _rightTrace;
    private readonly IIndexedZSetTraceCodec<TKey, TLeft, TWeight>? _leftSnapshotCodec;
    private readonly IIndexedZSetTraceCodec<TKey, TRight, TWeight>? _rightSnapshotCodec;
    private readonly IFrontier? _frontier;
    private readonly Func<TKey, long>? _monotoneKey;
    private long _lastGcFrontier = long.MinValue;
    private long _gcDropped;

    public SpineIncrementalJoinOp(
        Stream<IndexedZSet<TKey, TLeft, TWeight>> leftIn,
        Stream<IndexedZSet<TKey, TRight, TWeight>> rightIn,
        Stream<ZSet<TOut, TWeight>> output,
        Func<TKey, TLeft, TRight, TOut> combine,
        IIndexedZSetTraceCodec<TKey, TLeft, TWeight>? leftSnapshotCodec = null,
        IIndexedZSetTraceCodec<TKey, TRight, TWeight>? rightSnapshotCodec = null,
        ICompactionStrategy? compactionStrategy = null,
        IComparer<TKey>? keyComparer = null,
        IComparer<TLeft>? leftValueComparer = null,
        IComparer<TRight>? rightValueComparer = null,
        SpineIndexedSpillConfig<TKey, TLeft, TWeight>? leftSpillConfig = null,
        SpineIndexedSpillConfig<TKey, TRight, TWeight>? rightSpillConfig = null,
        IFrontier? frontier = null,
        Func<TKey, long>? monotoneKey = null)
    {
        _leftIn = leftIn;
        _rightIn = rightIn;
        _output = output;
        _combine = combine;
        _combineSwapped = (key, rv, lv) => combine(key, lv, rv);
        _keyComparer = keyComparer ?? Comparer<TKey>.Default;
        var strategy = compactionStrategy ?? TieredCompactionStrategy.Default;
        _leftTrace = new SpineIndexedZSetTrace<TKey, TLeft, TWeight>(strategy, keyComparer, leftValueComparer, leftSpillConfig, monotoneKey);
        _rightTrace = new SpineIndexedZSetTrace<TKey, TRight, TWeight>(strategy, keyComparer, rightValueComparer, rightSpillConfig, monotoneKey);
        _leftSnapshotCodec = leftSnapshotCodec;
        _rightSnapshotCodec = rightSnapshotCodec;
        _frontier = frontier;
        _monotoneKey = monotoneKey;
    }

    /// <summary>Total keys retained across both traces. Exposed for GC-bound tests.</summary>
    internal int RetainedKeyCount => _leftTrace.GroupCount + _rightTrace.GroupCount;

    public async ValueTask SaveAsync(ISnapshotWriter writer, CancellationToken cancellationToken = default)
    {
        if (_leftSnapshotCodec is null || _rightSnapshotCodec is null)
        {
            throw new NotSupportedException(
                "SpineIncrementalJoinOp was constructed without snapshot codecs.");
        }

        await SpineSnapshot.SaveAsync(
            writer, prefix: "left",
            batches: _leftTrace.GetBatches(),
            saveOne: (name, batch) => _leftSnapshotCodec.SaveAsync(writer, name, batch, cancellationToken),
            cancellationToken).ConfigureAwait(false);

        await SpineSnapshot.SaveAsync(
            writer, prefix: "right",
            batches: _rightTrace.GetBatches(),
            saveOne: (name, batch) => _rightSnapshotCodec.SaveAsync(writer, name, batch, cancellationToken),
            cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask LoadAsync(ISnapshotReader reader, CancellationToken cancellationToken = default)
    {
        if (_leftSnapshotCodec is null || _rightSnapshotCodec is null)
        {
            throw new NotSupportedException(
                "SpineIncrementalJoinOp was constructed without snapshot codecs.");
        }

        await SpineSnapshot.LoadAsync(
            reader, prefix: "left",
            loadOne: async name =>
            {
                var batch = await _leftSnapshotCodec.LoadAsync(reader, name, cancellationToken).ConfigureAwait(false);
                _leftTrace.Integrate(batch);
            },
            cancellationToken).ConfigureAwait(false);

        await SpineSnapshot.LoadAsync(
            reader, prefix: "right",
            loadOne: async name =>
            {
                var batch = await _rightSnapshotCodec.LoadAsync(reader, name, cancellationToken).ConfigureAwait(false);
                _rightTrace.Integrate(batch);
            },
            cancellationToken).ConfigureAwait(false);
    }

    public string SchemaFingerprint =>
        $"left={_leftSnapshotCodec?.SchemaFingerprint ?? ""};right={_rightSnapshotCodec?.SchemaFingerprint ?? ""}";

    public void Step()
    {
        var dl = _leftIn.Current;
        var dr = _rightIn.Current;

        // Right delta integrated BEFORE the joins so the first pass sees
        // R_t = R_{t-1} + dr — absorbs the dl ⋈ dr cross term. The left
        // trace stays at L_{t-1} for the second pass.
        _rightTrace.Integrate(dr);

        var builder = new ZSetBuilder<TOut, TWeight>();

        // dl ⋈ R_t — iterate dl, probe right spine. delta value is the left
        // side, so _combine takes (key, deltaValue, probeValue) directly.
        SpineJoinProbe.ProbeAndJoin(dl, _rightTrace, _combine, _keyComparer, builder);

        // L_{t-1} ⋈ dr — iterate dr, probe left spine. delta value is the
        // right side now, so the probe value fills _combine's left slot.
        SpineJoinProbe.ProbeAndJoin(dr, _leftTrace, _combineSwapped, _keyComparer, builder);

        _output.SetCurrent(builder.Build());

        _leftTrace.Integrate(dl);
        CollectGarbage();
    }

    // Frontier-driven GC: when the join key is monotone on BOTH sides, drop
    // sub-frontier keys from both traces (filter-rebuild). Emits nothing.
    private void CollectGarbage()
    {
        if (_frontier is null || _monotoneKey is null)
        {
            return;
        }

        var frontier = _frontier.Value;
        if (frontier == long.MinValue || frontier <= _lastGcFrontier)
        {
            return;
        }

        _lastGcFrontier = frontier;
        _gcDropped += _leftTrace.DropKeysBelow(frontier, _monotoneKey).Count;
        _gcDropped += _rightTrace.DropKeysBelow(frontier, _monotoneKey).Count;
    }

    public string MetricName => "SpineIncrementalInnerJoin";

    public long RetainedRows => _leftTrace.GroupCount + _rightTrace.GroupCount;

    /// <summary>The resident-bytes estimate (docs/design-memory-limits.md, D4).</summary>
    public MemoryEstimate Memory => MemoryEstimate.Managed(_leftTrace.BatchEntries + _rightTrace.BatchEntries);

    public long LastOutputRows => _output.LastCount;

    public long? GcFrontier => Metric.Frontier(_frontier);

    public long GcDroppedTotal => _gcDropped;
}
