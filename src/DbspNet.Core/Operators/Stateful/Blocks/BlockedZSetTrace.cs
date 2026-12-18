// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Operators.Stateful.Blocks;

/// <summary>
/// DISTINCT's or a stored view's Z-set held as blocks (docs/design-flat-trace-state.md §3.7): a
/// <see cref="BlockedIndexedTrace"/> whose keys are the rows and whose value is empty. Each tick's
/// delta is a managed level as it arrived; frozen runs are ordinary Z-set run blocks, so a
/// checkpoint is a Z-set chain either kind of trace restores.
/// </summary>
/// <remarks>
/// <para><b>Count</b> is formed on first read, then kept by probing each delta row's weight before
/// it is integrated — paid only once someone has asked.</para>
/// <para><b>Current</b> is materialised on read and held weakly: a view read once per batch
/// does not keep a decoded copy alive.</para>
/// </remarks>
internal sealed class BlockedZSetTrace : IRowTrace<StructuralRow, Z64>
{
    private readonly WeakReference<ZSet<StructuralRow, Z64>?> _current = new(null);
    // Rows with a non-zero weight (-1 until first read) and, of them, those whose weight doesn't fit a
    // long (#49): both kept exactly at the step, so a delta can still bring a row back in range;
    // Count raises while any is out of range, as reading the row would.
    private long _count = -1;
    private long _wide;

    // The trace keeps each delta as a level; a pooled one is reused next tick, so copy it.
    private readonly bool _cloneDeltas = DeltaPoolMode.Enabled;

    public BlockedZSetTrace(ITraceBlockFormat format) =>
        Trace = new BlockedIndexedTrace(format, TraceBlocksMode.FreezeEntries, blockEntries: TraceBlocksMode.BlockEntries);

    internal BlockedIndexedTrace Trace { get; }

    // Counted from the materialized set when one is cached, else streamed: never materialized just
    // to count (a server's statistics did, on a 65M-row view, §5.24).
    public int Count
    {
        get
        {
            EnsureCounted();
            return _wide > 0 ? throw new OverflowException() : (int)Math.Min(_count, int.MaxValue);
        }
    }

    /// <summary>The rows held, for statistics: never an overflow.</summary>
    public long RetainedRows
    {
        get
        {
            EnsureCounted();
            return _count;
        }
    }

    public MemoryEstimate Memory => Trace.Memory;

    private void EnsureCounted()
    {
        if (_count >= 0)
        {
            return;
        }

        (_count, _wide) = _current.TryGetTarget(out var cached) && cached is not null ? (cached.Count, 0) : Trace.CountRowsExact();
    }

    /// <summary>Never: restored blocks are read on first probe, but nothing is promoted.</summary>
    public bool IsCold => false;

    public ZSet<StructuralRow, Z64> Current
    {
        get
        {
            if (_current.TryGetTarget(out var cached) && cached is not null)
            {
                return cached;
            }

            var formed = Trace.MaterializeRows();
            _current.SetTarget(formed);
            return formed;
        }
    }

    public Z64 WeightOf(StructuralRow key) => ExactWeights.Narrow(ExactWeightOf(key));

    // The row's weight summed exactly over the levels and runs, unnarrowed: the step's count upkeep
    // must not raise for a row a later delta may bring back in range.
    private Int128 ExactWeightOf(StructuralRow key)
    {
        var sum = new Sum();
        Trace.Probe(key, ref sum);
        return sum.Weight;
    }

    public void Integrate(ZSet<StructuralRow, Z64> delta)
    {
        ArgumentNullException.ThrowIfNull(delta);
        if (delta.IsEmpty)
        {
            return;
        }

        if (_count >= 0)
        {
            foreach (var (row, dw) in delta)
            {
                var before = ExactWeightOf(row);
                var after = before + dw.Value;
                if (before == 0 && after != 0)
                {
                    _count++;
                }
                else if (before != 0 && after == 0)
                {
                    _count--;
                }

                _wide += (ExactWeights.FitsLong(after) ? 0 : 1) - (ExactWeights.FitsLong(before) ? 0 : 1);
            }
        }

        _current.SetTarget(null);

        // A block-backed delta (in-step spilling, docs/design-bounded-memory.md §5.19) is already sorted,
        // consolidated runs of this layout: adopt them rather than decode it into a level and re-encode.
        if (delta.External is BlockedRows blocked && blocked.AdoptInto(Trace))
        {
            return;
        }

        Trace.IntegrateRows(_cloneDeltas ? delta.Clone() : delta);
    }

    /// <summary>Streamed from the runs when no managed level waits (a full write after a restore or an
    /// idle tick); otherwise the materialised set. Either way the rows are decoded as they are read.</summary>
    public IEnumerable<KeyValuePair<StructuralRow, Z64>> EnumerateWhole() =>
        _current.TryGetTarget(out var cached) && cached is not null ? cached : Trace.StreamRows() ?? Current;

    /// <summary>Always: every row read is decoded from a block.</summary>
    public bool EnumerationDecodes => true;

    public int DropKeysBelow(long threshold, Func<StructuralRow, long> monotoneKey)
    {
        Trace.DropKeysBelow(threshold, monotoneKey);
        _current.SetTarget(null);
        _count = -1;
        return 0;
    }

    public void Idle() => Trace.Freeze();

    public ValueTask SaveAsync(
        IZSetTraceCodec<StructuralRow, Z64> codec, ISnapshotWriter writer, string file, CancellationToken cancellationToken) =>
        codec is IBlockedTraceCodec blocked
            ? blocked.SaveBlockedAsync(writer, file, Trace, cancellationToken)
            : codec.SaveAsync(writer, file, Current, cancellationToken);

    public async ValueTask LoadAsync(
        IZSetTraceCodec<StructuralRow, Z64> codec, ISnapshotReader reader, string file, bool lazy, CancellationToken cancellationToken)
    {
        _count = -1;
        _current.SetTarget(null);
        if (codec is IBlockedTraceCodec blocked)
        {
            await blocked.LoadBlockedAsync(reader, file, Trace, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            Trace.IntegrateRows(await codec.LoadAsync(reader, file, cancellationToken).ConfigureAwait(false));
        }
    }

    // Sums a row's weight across levels: exactly, then narrowed once (#49).
    private struct Sum : ITraceVisitor
    {
        public Int128 Weight;

        public void Row(StructuralRow value, Z64 weight) => Weight += weight.Value;

        public void Entry(ITraceBlock block, int index, Z64 weight) => Weight += weight.Value;
    }
}
