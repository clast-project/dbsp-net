// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Operators.Stateful;

/// <summary>
/// Incremental LEFT OUTER equi-join of two indexed Z-set streams. Behaves
/// like <see cref="IncrementalJoinOp{TKey,TLeft,TRight,TOut,TWeight}"/> on
/// keys that have a right-side match, and additionally emits a NULL-padded
/// row for every left row whose key currently has no right-side entries.
/// </summary>
/// <remarks>
/// <para>
/// LEFT JOIN is not bilinear, so the <c>dl⋈R + L⋈dr + dl⋈dr</c> factoring
/// that works for inner joins doesn't directly apply. This operator works
/// per key via a small case analysis on the match-presence transition:
/// </para>
/// <list type="bullet">
/// <item><b>stayed-matched</b> (old ∃ right, new ∃ right): the standard
/// inner-join bilinear delta, in its two-pass asymmetric form
/// <c>dlK ⋈ newR + oldL ⋈ drK</c> (where <c>newR = oldR + drK</c> is
/// already computed for the case-selection check below).</item>
/// <item><b>stayed-unmatched</b> (old ∄ right, new ∄ right):
/// <c>delta = dl × {NULL}</c>.</item>
/// <item><b>gained-match</b> (old ∄ right, new ∃ right):
/// retract <c>oldL × {NULL}</c>, emit <c>newL ⋈ newR</c>.</item>
/// <item><b>lost-match</b> (old ∃ right, new ∄ right):
/// retract <c>oldL ⋈ oldR</c>, emit <c>newL × {NULL}</c>.</item>
/// </list>
/// <para>
/// Correctness hinges on the Z-set invariant that an indexed Z-set's group
/// is non-empty iff at least one entry has non-zero weight — i.e.
/// "match-presence" is cheap to check (<c>!group.IsEmpty</c>).
/// </para>
/// <para>
/// NULL-keyed rows on the left must be handled by the caller (the
/// <see cref="DbspNet.Sql.Compiler"/> plan→circuit layer routes them
/// directly to a NULL-padded output branch): this operator works on
/// non-null-keyed rows only, since the key must be hashable and equality-comparable.
/// </para>
/// </remarks>
internal sealed class IncrementalLeftJoinOp<TKey, TLeft, TRight, TOut, TWeight> : IOperator, ISnapshotable, IIntrospectable
    where TKey : notnull
    where TLeft : notnull
    where TRight : notnull
    where TOut : notnull
    where TWeight : struct, IZRing<TWeight>
{
    private const string LeftTraceFile = "left.arrows";
    private const string RightTraceFile = "right.arrows";

    private readonly Stream<IndexedZSet<TKey, TLeft, TWeight>> _leftIn;
    private readonly Stream<IndexedZSet<TKey, TRight, TWeight>> _rightIn;
    private readonly Stream<ZSet<TOut, TWeight>> _output;
    private readonly Func<TKey, TLeft, TRight, TOut> _joinCombine;
    private readonly Func<TKey, TLeft, TOut> _nullPadCombine;
    private readonly IGroupTrace<TKey, TLeft, TWeight> _leftTrace;
    private readonly IGroupTrace<TKey, TRight, TWeight> _rightTrace;
    private readonly IIndexedZSetTraceCodec<TKey, TLeft, TWeight>? _leftSnapshotCodec;
    private readonly IIndexedZSetTraceCodec<TKey, TRight, TWeight>? _rightSnapshotCodec;
    private readonly IFrontier? _frontier;
    private readonly Func<TKey, long>? _monotoneKey;

    // A non-equi ON conjunct (docs/design-flat-trace-state.md §3.30): match-presence is then per
    // (key, left row) — some right row of the key's group satisfies it — instead of per key.
    private readonly Func<TKey, TLeft, TRight, bool>? _residual;

    // Errors of the residual and of a projection folded into _joinCombine. A pad needs none: its rows are summed
    // before it is built.
    private readonly DeferredResidualErrors<TWeight> _errors = new();
    private long _lastGcFrontier = long.MinValue;
    private long _gcDropped;

    // Last tick's output count, used to pre-size this tick's delta builder
    // (docs/design-row-representation.md §16.8). IncrementalJoinOp has carried this since §16.8; the
    // outer-join siblings were missed.
    private int _lastOutputSize;

    public IncrementalLeftJoinOp(
        Stream<IndexedZSet<TKey, TLeft, TWeight>> leftIn,
        Stream<IndexedZSet<TKey, TRight, TWeight>> rightIn,
        Stream<ZSet<TOut, TWeight>> output,
        Func<TKey, TLeft, TRight, TOut> joinCombine,
        Func<TKey, TLeft, TOut> nullPadCombine,
        IIndexedZSetTraceCodec<TKey, TLeft, TWeight>? leftSnapshotCodec = null,
        IIndexedZSetTraceCodec<TKey, TRight, TWeight>? rightSnapshotCodec = null,
        IFrontier? frontier = null,
        Func<TKey, long>? monotoneKey = null,
        IGroupTrace<TKey, TLeft, TWeight>? leftTrace = null,
        IGroupTrace<TKey, TRight, TWeight>? rightTrace = null,
        Func<TKey, TLeft, TRight, bool>? residual = null)
    {
        _residual = residual;
        _leftTrace = leftTrace ?? new ManagedGroupTrace<TKey, TLeft, TWeight>();
        _rightTrace = rightTrace ?? new ManagedGroupTrace<TKey, TRight, TWeight>();
        _leftIn = leftIn;
        _rightIn = rightIn;
        _output = output;
        _joinCombine = joinCombine;
        _nullPadCombine = nullPadCombine;
        _leftSnapshotCodec = leftSnapshotCodec;
        _rightSnapshotCodec = rightSnapshotCodec;
        _frontier = frontier;
        _monotoneKey = monotoneKey;
    }

    /// <summary>Whether both traces are held as blocks (DBSPNET_TRACE_BLOCKS=join).</summary>
    internal bool IsBlocked => _leftTrace is Blocks.BlockedGroupTrace && _rightTrace is Blocks.BlockedGroupTrace;

    /// <summary>Total keys retained across both traces. Exposed for GC-bound tests.</summary>
    internal int RetainedKeyCount => _leftTrace.GroupCount + _rightTrace.GroupCount;

    public async ValueTask SaveAsync(ISnapshotWriter writer, CancellationToken cancellationToken = default)
    {
        if (_leftSnapshotCodec is null || _rightSnapshotCodec is null)
        {
            throw new NotSupportedException(
                "IncrementalLeftJoinOp was constructed without snapshot codecs; pass " +
                "them to CircuitBuilder.IncrementalLeftJoin to enable Snapshot.WriteAsync/ReadAsync.");
        }

        await _leftTrace.SaveAsync(_leftSnapshotCodec, writer, LeftTraceFile, cancellationToken).ConfigureAwait(false);
        await _rightTrace.SaveAsync(_rightSnapshotCodec, writer, RightTraceFile, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask LoadAsync(ISnapshotReader reader, CancellationToken cancellationToken = default)
    {
        if (_leftSnapshotCodec is null || _rightSnapshotCodec is null)
        {
            throw new NotSupportedException(
                "IncrementalLeftJoinOp was constructed without snapshot codecs.");
        }

        await _leftTrace.LoadAsync(_leftSnapshotCodec, reader, LeftTraceFile, cancellationToken).ConfigureAwait(false);
        await _rightTrace.LoadAsync(_rightSnapshotCodec, reader, RightTraceFile, cancellationToken).ConfigureAwait(false);
    }

    public string SchemaFingerprint =>
        $"left={_leftSnapshotCodec?.SchemaFingerprint ?? ""};right={_rightSnapshotCodec?.SchemaFingerprint ?? ""}";

    public void Step()
    {
        var dl = _leftIn.Current;
        var dr = _rightIn.Current;
        if (dl.IsEmpty && dr.IsEmpty)
        {
            _leftTrace.Idle();
            _rightTrace.Idle();
        }
        var leftOld = _leftTrace;
        var rightOld = _rightTrace;

        var clock0 = System.Diagnostics.Stopwatch.GetTimestamp();
        var t0 = GC.GetAllocatedBytesForCurrentThread();
        var inner0 = Phase[1] + Phase[2] + Phase[3] + Phase[4];
        var builder = Blocks.DeltaSpill.For<TOut, TWeight>(_output.DeltaFormat, _lastOutputSize);

        // Every key that could have a non-zero delta this tick shows up in dl or dr, each once (§5.34).
        foreach (var (key, dlK, drK) in TouchedKeys.Of(dl, dr))
        {
            Phase[9]++;
            Phase[8] += dlK.Count;
            var since = GC.GetAllocatedBytesForCurrentThread();
            var oldR = rightOld.GroupFor(key);
            var newR = oldR + drK;
            Phase[1] += Mark(ref since);

            // The key's old left group, read from the trace only where a branch needs it, and its new one
            // formed only where a match changes (§5.35): on a coarse key the left group is millions of rows,
            // decoded from blocks and copied once more for newL, and the common case uses neither.
            if (_residual is { } residual)
            {
                var oldL = leftOld.GroupFor(key);
                ResidualOuterJoin.JoinInto(builder, key, oldL, dlK, drK, newR, residual, _joinCombine, _errors);
                ResidualOuterJoin.PadInto(builder, key, oldL, dlK, oldR, drK, newR, residual, _nullPadCombine);
                Phase[3] += Mark(ref since);
                continue;
            }

            var oldMatched = !oldR.IsEmpty;
            var newMatched = !newR.IsEmpty;

            if (oldMatched && newMatched)
            {
                // Bilinear inner-join delta, just for this key. Two-pass
                // asymmetric form: dlK ⋈ newR absorbs both dlK ⋈ oldR and
                // the cross term dlK ⋈ drK; oldL ⋈ drK is empty without a right delta.
                JoinInto(builder, key, dlK, newR);
                Phase[3] += Mark(ref since);
                if (!drK.IsEmpty)
                {
                    var oldL = leftOld.GroupFor(key);
                    Phase[2] += Mark(ref since);
                    JoinInto(builder, key, oldL, drK);
                    Phase[3] += Mark(ref since);
                }
            }
            else if (!oldMatched && !newMatched)
            {
                // Still no right match for this key: the left delta becomes
                // NULL-padded output deltas 1:1.
                NullPadInto(builder, key, dlK);
                Phase[4] += Mark(ref since);
            }
            else if (!oldMatched && newMatched)
            {
                // Key gained a match this tick. Retract every NULL-padded
                // row that was present (oldL), emit the full join on newL × newR.
                var oldL = leftOld.GroupFor(key);
                Phase[2] += Mark(ref since);
                NullPadInto(builder, key, oldL.Negate());
                Phase[4] += Mark(ref since);
                JoinInto(builder, key, oldL + dlK, newR);
                Phase[3] += Mark(ref since);
            }
            else
            {
                // Key lost all matches this tick. Retract the prior joined
                // rows, emit newL × NULL.
                var oldL = leftOld.GroupFor(key);
                Phase[2] += Mark(ref since);
                JoinInto(builder, key, oldL.Negate(), oldR);
                Phase[3] += Mark(ref since);
                NullPadInto(builder, key, oldL + dlK);
                Phase[4] += Mark(ref since);
            }
        }

        var t1 = GC.GetAllocatedBytesForCurrentThread();
        Phase[0] += t1 - t0 - (Phase[1] + Phase[2] + Phase[3] + Phase[4] - inner0);
        _errors.ThrowIfAny();
        var result = builder.Build();
        _lastOutputSize = result.Count;
        _output.SetCurrent(result);
        Phase[10] += result.Count;
        Phase[5] += Mark(ref t1);
        var clock1 = System.Diagnostics.Stopwatch.GetTimestamp();
        Phase[11] += clock1 - clock0;

        _leftTrace.Integrate(dl);
        Phase[6] += Mark(ref t1);
        Phase[12] += System.Diagnostics.Stopwatch.GetTimestamp() - clock1;
        _rightTrace.Integrate(dr);
        Phase[7] += Mark(ref t1);
        CollectGarbage();
    }

    /// <summary>Diagnostics (the xt harness): bytes allocated by phase, summed over steps until reset:
    /// 0 touched-key walk (the deltas' enumeration and grouping), 1 right groups, 2 old left groups,
    /// 3 join combine and output adds, 4 NULL pads, 5 output build, 6 left integrate, 7 right integrate;
    /// then 8 left delta rows, 9 touched keys, 10 output rows; 11 Stopwatch ticks for the join and
    /// output build, 12 for the left integrate.</summary>
    internal readonly long[] Phase = new long[13];

    private static long Mark(ref long since)
    {
        var now = GC.GetAllocatedBytesForCurrentThread();
        var d = now - since;
        since = now;
        return d;
    }

    // Frontier-driven GC: when the join key is monotone on BOTH sides, no
    // future delta can arrive at a sub-frontier key on either input — so that
    // key's match-presence state is frozen and its already-emitted output
    // (joined or NULL-padded) is final. Drop those keys from both traces.
    // The both-sides-monotone license is stricter than the analyzer's output
    // marking (which flags only the preserved side for an outer join): a future
    // row on the non-monotone side could still flip a match below the frontier,
    // so the caller must verify both sides before supplying the frontier here.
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
        _gcDropped += _leftTrace.DropKeysBelow(frontier, _monotoneKey)?.Count ?? 0;
        _gcDropped += _rightTrace.DropKeysBelow(frontier, _monotoneKey)?.Count ?? 0;
    }

    public string MetricName => "IncrementalLeftJoin";

    public long RetainedRows => _leftTrace.GroupCount + _rightTrace.GroupCount;

    /// <summary>The resident-bytes estimate (docs/design-memory-limits.md, D4).</summary>
    public MemoryEstimate Memory => _leftTrace.Memory + _rightTrace.Memory;

    public long LastOutputRows => _output.LastCount;

    public long? GcFrontier => Metric.Frontier(_frontier);

    public long GcDroppedTotal => _gcDropped;

    private void JoinInto(
        ZSetBuilder<TOut, TWeight> output,
        TKey key,
        ZSet<TLeft, TWeight> left,
        ZSet<TRight, TWeight> right)
    {
        if (left.IsEmpty || right.IsEmpty)
        {
            return;
        }

        // Guard against a per-key cross-product blowup: a single join key matching millions of
        // rows on both sides means the key is far too coarse (a low-cardinality or placeholder
        // value), and materialising left×right would exhaust memory. Fail fast with the key and
        // both side counts instead of an opaque OutOfMemoryException deep in the allocator.
        // Only a BLOWUP trips it (docs/design-bounded-memory.md §5.16): an output far larger than
        // the two groups, which are already in memory — a 7M × 1 dimension lookup emits no more
        // than its input. And never when the output builder spills: its memory is bounded by the
        // spill threshold, not the product (Feldera has no such guard).
        var product = (long)left.Count * right.Count;
        if (product > CrossProductGuardRows && product > 4 * ((long)left.Count + right.Count) && !output.IsSpilling)
        {
            throw new InvalidOperationException(
                $"IncrementalLeftJoin: oversized per-key cross product left={left.Count} × " +
                $"right={right.Count} = {product} rows for join key [{key}]. The join key is too " +
                "coarse (a low-cardinality/placeholder value); materialising this would OOM.");
        }

        foreach (var (lv, lw) in left)
        {
            foreach (var (rv, rw) in right)
            {
                _errors.AddBuilt(output, _joinCombine, key, lv, rv, lw, rw);
            }
        }
    }

    // A single key producing more than this many joined rows is pathological for an incremental
    // join (the whole point is bounded per-key work). Big enough not to trip legitimate fan-out,
    // small enough to fail before a 24 GB+ working set OOMs.
    // A test seam (internal, not a knob).
    internal static long CrossProductGuardRows = 5_000_000;

    private void NullPadInto(
        ZSetBuilder<TOut, TWeight> output,
        TKey key,
        ZSet<TLeft, TWeight> left)
    {
        if (left.IsEmpty)
        {
            return;
        }

        foreach (var (lv, lw) in left)
        {
            output.Add(_nullPadCombine(key, lv), lw);
        }
    }
}
