// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Operators.Stateful;

/// <summary>
/// A scalar subquery's LEFT join with the filter and projection above it, for a projection that does not read
/// the scalar (<c>o.amt &gt; (SELECT SUM(i.qty) FROM i)</c>, issue #165). When a key's scalar moves, the join alone
/// retracts and re-inserts every outer row of the key, and the filter then drops or cancels nearly all of them.
/// This operator reads those rows, tests each against the old and the new scalar, and emits only the ones whose
/// answer differs. A move still reads the key's whole outer side, but builds no row for it; with no filter it need not
/// read it either, and with a <see cref="ScalarOrder"/> it reads only the rows between the old and the new threshold.
/// <para>It also computes a scalar that may raise (<c>6 / COUNT(e.d)</c>, issue #183) from the key's row of the right side:
/// only for a key with outer rows, so the others cannot fail the step. Such a join may have nothing above it to run, and
/// then its projection appends the scalar.</para>
/// </summary>
/// <remarks>
/// <para>State and its files are those of <see cref="IncrementalLeftJoinOp{TKey,TLeft,TRight,TOut,TWeight}"/>, but for the
/// order of an ordered outer side. That of an uncorrelated scalar is keyed by its bucket, since its one join key need not be
/// stored; that of a correlated one is in the order of its buckets within each key.</para>
/// <para><b>One scalar per key.</b> The right side holds at most one row per key, of weight 1. The compiler folds
/// only where that is certain; a step that finds otherwise fails.</para>
/// <para><b>Errors.</b> A step must fail only for a pair (outer row, scalar) in its new state, but the scan also meets
/// others: a row deleted in this tick, or an insert and its delete in two unmerged runs. Their weights cancel, so
/// a data error is held with its weight (<see cref="DeferredResidualErrors{TWeight}"/>) and raised only if they
/// do not. That holds for the filter, for the projection of a row that passes, for a scalar that is computed here, and
/// for the scalar of an outer row with no subquery row, which is computed only for such a row.</para>
/// </remarks>
internal sealed class FilteredScalarJoinOp : IOperator, ISnapshotable, IIntrospectable
{
    private const string LeftTraceFile = "left.arrows";
    private const string RightTraceFile = "right.arrows";

    private readonly Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> _leftIn;
    private readonly Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> _rightIn;
    private readonly Stream<ZSet<StructuralRow, Z64>>? _unkeyed;
    private readonly Stream<ZSet<StructuralRow, Z64>> _output;
    private readonly Func<IReadOnlyList<object?>, bool>? _filter;
    private readonly Func<IReadOnlyList<object?>, StructuralRow> _project;
    private readonly bool _projectsScalar;
    private readonly Func<StructuralRow, object?> _scalar;
    private readonly bool _scalarMayRaise;
    private readonly Func<object?> _empty;
    private readonly IGroupTrace<StructuralRow, StructuralRow, Z64> _leftTrace;
    private readonly IGroupTrace<StructuralRow, StructuralRow, Z64> _rightTrace;
    private readonly IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? _leftCodec;
    private readonly IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? _rightCodec;
    private readonly ScalarOrder? _order;
    private readonly List<(uint First, uint Last)> _within = [];
    private readonly DeferredResidualErrors<Z64> _errors = new();
    private readonly JoinedRow _row;
    private object? _emptyScalar;
    private bool _emptyKnown;
    private int _lastOutputSize;

    /// <param name="unkeyed">Outer rows whose key holds a NULL. They match nothing, so their scalar is always
    /// <paramref name="empty"/> and they are not kept, but their output adds up with that of the other rows.</param>
    /// <param name="filter">The predicate, over the outer row's columns and then the scalar; null when every row
    /// passes, and a move then reads no outer row unless the scalar was or is now an error.</param>
    /// <param name="project">The output row, over the same columns.</param>
    /// <param name="projectsScalar">Whether <paramref name="project"/> reads the scalar; it must not raise then. A move then
    /// changes every outer row of the key that passes.</param>
    /// <param name="outerColumns">Columns of an outer row.</param>
    /// <param name="scalar">The scalar of a right row.</param>
    /// <param name="scalarMayRaise">Whether <paramref name="scalar"/> may raise a data error: it is then asked only for a key
    /// with outer rows.</param>
    /// <param name="empty">The scalar of an outer row whose key has no right row: always the same, so computed once.</param>
    /// <param name="order">The order <paramref name="leftTrace"/> keeps: of its keys, for a join whose inputs have one key and a
    /// scalar that does not raise, or <see cref="ScalarOrder.WithinKey"/>. Null when it has none. Not with
    /// <paramref name="projectsScalar"/>.</param>
    public FilteredScalarJoinOp(
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> leftIn,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> rightIn,
        Stream<ZSet<StructuralRow, Z64>>? unkeyed,
        Stream<ZSet<StructuralRow, Z64>> output,
        Func<IReadOnlyList<object?>, bool>? filter,
        Func<IReadOnlyList<object?>, StructuralRow> project,
        bool projectsScalar,
        int outerColumns,
        Func<StructuralRow, object?> scalar,
        bool scalarMayRaise,
        Func<object?> empty,
        IGroupTrace<StructuralRow, StructuralRow, Z64> leftTrace,
        IGroupTrace<StructuralRow, StructuralRow, Z64> rightTrace,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftCodec,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightCodec,
        ScalarOrder? order = null)
    {
        _order = order;
        _leftIn = leftIn;
        _rightIn = rightIn;
        _unkeyed = unkeyed;
        _output = output;
        _filter = filter;
        _project = project;
        _projectsScalar = projectsScalar;
        _scalar = scalar;
        _scalarMayRaise = scalarMayRaise;
        _empty = empty;
        _leftTrace = leftTrace;
        _rightTrace = rightTrace;
        _leftCodec = leftCodec;
        _rightCodec = rightCodec;
        _row = new JoinedRow(outerColumns);
    }

    /// <summary>Outer rows read because a scalar moved (tests).</summary>
    internal long ScannedRows { get; private set; }

    public void Step()
    {
        var dl = _leftIn.Current;
        var dr = _rightIn.Current;
        var unkeyed = _unkeyed?.Current ?? ZSet<StructuralRow, Z64>.Empty;
        if (dl.IsEmpty && dr.IsEmpty && unkeyed.IsEmpty)
        {
            _leftTrace.Idle();
            _rightTrace.Idle();
            _output.SetCurrent(ZSet<StructuralRow, Z64>.Empty);
            return;
        }

        var builder = DeltaSpill.Rows(_output.DeltaFormat, _lastOutputSize);
        foreach (var (key, dlK, drK) in TouchedKeys.Of(dl, dr))
        {
            if (_scalarMayRaise && dlK.IsEmpty && !HasOuterRows(key))
            {
                continue; // no outer row asks for this key's scalar
            }

            var oldR = _rightTrace.GroupFor(key);
            var was = ScalarOf(oldR);
            var now = drK.IsEmpty ? was : ScalarOf(oldR + drK);

            // With no filter a row passes with any scalar, so a move changes no answer. One that is an error does: its
            // rows do not pass, and the step must fail for those that are left.
            if (!Equals(was, now) && (_filter is not null || _projectsScalar || was is ScalarError || now is ScalarError))
            {
                var scan = new Scan(this, was, now, builder);
                if (_order is { WithinKey: false })
                {
                    ReadMoved(_order, was, now, ref scan);
                }
                else if (_leftTrace is BlockedGroupTrace blocked)
                {
                    // A scalar that is an error is one for every row.
                    if (_order is not null && was is not ScalarError && now is not ScalarError && _order.Moved(was, now) is { } ranges)
                    {
                        blocked.Trace.ProbeWithin(key, Within(ranges), ref scan);
                    }
                    else
                    {
                        blocked.Trace.Probe(key, ref scan);
                    }
                }
                else
                {
                    foreach (var (row, w) in _leftTrace.GroupFor(key))
                    {
                        scan.Row(row, w);
                    }
                }
            }

            foreach (var (row, w) in dlK)
            {
                _row.Set(row);
                if (Passes(now, w))
                {
                    Emit(builder, w, Z64.One);
                }
            }
        }

        foreach (var (row, w) in unkeyed)
        {
            _row.Set(row);
            if (Passes(EmptyScalar(), w))
            {
                Emit(builder, w, Z64.One);
            }
        }

        _row.Clear();
        _errors.ThrowIfAny();
        var result = builder.Build();
        _lastOutputSize = result.Count;
        _output.SetCurrent(result);
        if (_order is { WithinKey: false })
        {
            IntegrateOrdered(_order, dl);
        }
        else if (_order is not null && dl.External is not null)
        {
            IntegrateInChunks(dl);
        }
        else
        {
            _leftTrace.Integrate(dl);
        }

        _rightTrace.Integrate(dr);
    }

    // The bucket ranges to read of a key, as its trace orders them: rows whose value raises are always read.
    private List<(uint First, uint Last)> Within(IReadOnlyList<(int First, int Last)> ranges)
    {
        _within.Clear();
        _within.Add(((uint)ScalarOrder.HashOf(ScalarOrder.Unordered), (uint)ScalarOrder.HashOf(ScalarOrder.Unordered)));
        foreach (var (first, last) in ranges)
        {
            _within.Add(((uint)ScalarOrder.HashOf(first), (uint)ScalarOrder.HashOf(last)));
        }

        return _within;
    }

    private void ReadMoved(ScalarOrder order, object? was, object? now, ref Scan scan)
    {
        if (order.Moved(was, now) is not { } ranges)
        {
            ReadRange(int.MinValue, int.MaxValue, ref scan);
            return;
        }

        ReadRange(ScalarOrder.Unordered, ScalarOrder.Unordered, ref scan);
        foreach (var (first, last) in ranges)
        {
            ReadRange(first, last, ref scan);
        }
    }

    private void ReadRange(int first, int last, ref Scan scan)
    {
        if (_leftTrace is BlockedGroupTrace blocked)
        {
            blocked.Trace.ProbeRange((uint)ScalarOrder.HashOf(first), (uint)ScalarOrder.HashOf(last), ref scan);
            return;
        }

        // A managed trace has no order to search, but its buckets tell which groups to read.
        foreach (var (key, group) in ((ManagedGroupTrace<StructuralRow, StructuralRow, Z64>)_leftTrace).Current)
        {
            if ((int)key[0]! is var bucket && bucket >= first && bucket <= last)
            {
                foreach (var (row, w) in group)
                {
                    scan.Row(row, w);
                }
            }
        }
    }

    // A change at least this large becomes runs of a blocked trace at once: a level of it would hold a group per bucket.
    private const int OrderedRunRows = 4096;

    // Rows of a change that is itself in blocks, perhaps spilled, held decoded at a time.
    private const int OrderedChunkRows = 1 << 18;

    private void IntegrateOrdered(ScalarOrder order, IndexedZSet<StructuralRow, StructuralRow, Z64> delta)
    {
        var rows = new List<(uint Hash, StructuralRow Row, long Weight)>();
        foreach (var (_, group) in delta)
        {
            foreach (var (row, w) in group)
            {
                rows.Add(((uint)ScalarOrder.HashOf(order.BucketOf(row)), row, w.Value));
                if (rows.Count >= OrderedChunkRows && delta.External is not null)
                {
                    Push(rows);
                    rows.Clear();
                }
            }
        }

        Push(rows);
    }

    // A change in blocks is in the order of its value hashes, so the trace cannot adopt it: decoded a part at a time.
    private void IntegrateInChunks(IndexedZSet<StructuralRow, StructuralRow, Z64> delta)
    {
        var part = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
        var rows = 0;
        foreach (var (key, group) in delta)
        {
            foreach (var (row, w) in group)
            {
                part.Add(key, row, w);
                if (++rows == OrderedChunkRows)
                {
                    _leftTrace.Integrate(part.Build());
                    part = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
                    rows = 0;
                }
            }
        }

        _leftTrace.Integrate(part.Build());
    }

    private void Push(List<(uint Hash, StructuralRow Row, long Weight)> rows)
    {
        if (rows.Count >= OrderedRunRows && _leftTrace is BlockedGroupTrace blocked)
        {
            blocked.Trace.IntegrateDistinct(rows, ScalarOrder.KeyOf);
            return;
        }

        var keyed = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
        foreach (var (hash, row, w) in rows)
        {
            keyed.Add(ScalarOrder.KeyOf(hash), row, new Z64(w));
        }

        _leftTrace.Integrate(keyed.Build());
    }

    // Whether outer rows of the key are stored, without reading them. Those that cancel across a blocked trace's levels
    // count: the scalar is computed for nothing then, and an error of it cancels as they do.
    private bool HasOuterRows(StructuralRow key) =>
        _leftTrace is BlockedGroupTrace blocked ? blocked.Trace.HasEntries(key) : !_leftTrace.GroupFor(key).IsEmpty;

    private object? ScalarOf(ZSet<StructuralRow, Z64> group)
    {
        if (!group.IsEmpty)
        {
            if (group.Count == 1)
            {
                foreach (var (row, w) in group)
                {
                    if (w.Value == 1)
                    {
                        return ScalarOf(row);
                    }
                }
            }

            throw new InvalidOperationException("internal: a scalar subquery's key holds something other than one row of weight 1");
        }

        return EmptyScalar();
    }

    private object? ScalarOf(StructuralRow row)
    {
        try
        {
            return _scalar(row);
        }
        catch (Exception e) when (DeferredResidualErrors<Z64>.IsDataError(e))
        {
            return new ScalarError(e);
        }
    }

    private object? EmptyScalar()
    {
        if (!_emptyKnown)
        {
            try
            {
                _emptyScalar = _empty();
            }
            catch (Exception e) when (DeferredResidualErrors<Z64>.IsDataError(e))
            {
                _emptyScalar = new ScalarError(e);
            }

            _emptyKnown = true;
        }

        return _emptyScalar;
    }

    /// <summary>A scalar whose computation raises: an error of each outer row that has it. All are equal: no outer row was
    /// left with one by an earlier step, so a key that goes from one error to another has no old row to read.</summary>
    private sealed class ScalarError(Exception error)
    {
        public Exception Error { get; } = error;

        public override bool Equals(object? obj) => obj is ScalarError;

        public override int GetHashCode() => 1;
    }

    // Whether the current outer row passes with this scalar.
    private bool Passes(object? scalar, Z64 weight)
    {
        _row.Scalar = scalar;
        if (scalar is ScalarError raised)
        {
            _errors.Defer((_row.Outer, scalar), weight, Z64.One, raised.Error);
            return false;
        }

        try
        {
            return _filter is null || _filter(_row);
        }
        catch (Exception e) when (DeferredResidualErrors<Z64>.IsDataError(e))
        {
            _errors.Defer((_row.Outer, scalar), weight, Z64.One, e);
            return false;
        }
    }

    // The sign is apart from the weight: a retracted weight may not fit a long negated, where the sum over the rows
    // that project alike does.
    private void Emit(ZSetBuilder<StructuralRow, Z64> output, Z64 weight, Z64 sign)
    {
        StructuralRow projected;
        try
        {
            projected = _project(_row);
        }
        catch (Exception e) when (DeferredResidualErrors<Z64>.IsDataError(e))
        {
            // Named by the outer row alone: its emitted weights sum to the change in what the view holds.
            _errors.Defer(_row.Outer, weight, sign, e);
            return;
        }

        output.AddProduct(projected, weight, sign);
    }

    // The old outer rows of a key whose scalar moved, level by level: the terms of a row that cancelled across
    // levels cancel in the output too.
    private readonly struct Scan(FilteredScalarJoinOp op, object? was, object? now, ZSetBuilder<StructuralRow, Z64> output) : ITraceVisitor
    {
        public void Row(StructuralRow value, Z64 weight)
        {
            op._row.Set(value);
            Visit(weight);
        }

        public void Entry(ITraceBlock block, int index, Z64 weight)
        {
            op._row.Set(block, index);
            Visit(weight);
        }

        private void Visit(Z64 weight)
        {
            op.ScannedRows++;
            var before = op.Passes(was, weight);
            var after = op.Passes(now, weight);
            if (op._projectsScalar)
            {
                if (before)
                {
                    op._row.Scalar = was;
                    op.Emit(output, weight, new Z64(-1));
                }

                if (after)
                {
                    op._row.Scalar = now;
                    op.Emit(output, weight, Z64.One);
                }
            }
            else if (before != after)
            {
                op.Emit(output, weight, after ? Z64.One : new Z64(-1));
            }
        }
    }

    /// <summary>An outer row's cells and then the scalar. A block entry's cells are decoded as they are read, once.</summary>
    private sealed class JoinedRow(int outer) : IReadOnlyList<object?>
    {
        private readonly object?[] _cells = new object?[outer];
        private readonly bool[] _read = new bool[outer];
        private StructuralRow? _row;
        private ITraceBlock? _block;
        private int _index;

        public object? Scalar { get; set; }

        public int Count => outer + 1;

        /// <summary>The outer row on its own.</summary>
        public StructuralRow Outer => _row ?? _block!.Value(_index);

        public void Set(StructuralRow row)
        {
            _row = row;
            _block = null;
        }

        public void Set(ITraceBlock block, int index)
        {
            _row = null;
            _block = block;
            _index = index;
            Array.Clear(_read);
        }

        /// <summary>Hold no row, block or cell between steps.</summary>
        public void Clear()
        {
            _row = null;
            _block = null;
            Scalar = null;
            Array.Clear(_cells);
        }

        public object? this[int i]
        {
            get
            {
                if (i == outer)
                {
                    return Scalar;
                }

                if (_row is { } row)
                {
                    return row[i];
                }

                if (!_read[i])
                {
                    _cells[i] = _block!.ValueCell(_index, i);
                    _read[i] = true;
                }

                return _cells[i];
            }
        }

        public IEnumerator<object?> GetEnumerator()
        {
            for (var i = 0; i < Count; i++)
            {
                yield return this[i];
            }
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }

    public string MetricName => "FilteredScalarJoin";

    public long RetainedRows => _leftTrace.GroupCount + _rightTrace.GroupCount;

    /// <summary>The resident-bytes estimate (docs/design-memory-limits.md, D4).</summary>
    public MemoryEstimate Memory => _leftTrace.Memory + _rightTrace.Memory;

    public long LastOutputRows => _output.LastCount;

    public long? GcFrontier => null;

    public long GcDroppedTotal => 0;

    public string SchemaFingerprint =>
        $"left={_leftCodec?.SchemaFingerprint ?? ""};right={_rightCodec?.SchemaFingerprint ?? ""}{(_order is null ? "" : _order.WithinKey ? ";order=key,float32" : ";order=float32")}";

    public async ValueTask SaveAsync(ISnapshotWriter writer, CancellationToken cancellationToken = default)
    {
        if (_leftCodec is null || _rightCodec is null)
        {
            throw new NotSupportedException("FilteredScalarJoinOp was constructed without snapshot codecs.");
        }

        await _leftTrace.SaveAsync(_leftCodec, writer, LeftTraceFile, cancellationToken).ConfigureAwait(false);
        await _rightTrace.SaveAsync(_rightCodec, writer, RightTraceFile, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask LoadAsync(ISnapshotReader reader, CancellationToken cancellationToken = default)
    {
        if (_leftCodec is null || _rightCodec is null)
        {
            throw new NotSupportedException("FilteredScalarJoinOp was constructed without snapshot codecs.");
        }

        await _leftTrace.LoadAsync(_leftCodec, reader, LeftTraceFile, cancellationToken).ConfigureAwait(false);
        await _rightTrace.LoadAsync(_rightCodec, reader, RightTraceFile, cancellationToken).ConfigureAwait(false);
    }
}
