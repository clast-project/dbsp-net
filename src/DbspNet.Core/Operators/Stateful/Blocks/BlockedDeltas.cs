// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections;
using System.Numerics;
using System.Runtime.CompilerServices;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Operators.Stateful.Blocks;

/// <summary>
/// In-step delta spilling (docs/design-bounded-memory.md §5.14, D1–D3): where operators get a delta
/// builder for an output stream. A stream the compiler gave a block format
/// (<c>Stream.DeltaFormat</c>, set only while <c>DBSPNET_STEP_SPILL_ROWS</c> is on) gets a builder
/// that freezes into block runs past the threshold; every other stream gets the plain builder, so
/// below the threshold, and with the knob off, a delta is exactly what it was.
/// </summary>
internal static class DeltaSpill
{
    /// <summary>Deltas built block backed, and their rows, since start (diagnostics, tests).</summary>
    internal static long BlockedBuilds, BlockedRows;

    /// <summary>Indexed deltas built block backed, and their entries (D4, §5.22).</summary>
    internal static long BlockedGroupBuilds, BlockedGroupEntries;

    /// <summary>Block-backed deltas a trace adopted the runs of, and their rows (§5.19).</summary>
    internal static long Adopted, AdoptedRows;

    /// <summary>Block-backed sets an exchange gather summed as the union of their runs (§5.35).</summary>
    internal static long Unioned;

    /// <summary>A builder for a structural delta of <paramref name="format"/> (null: plain).</summary>
    public static ZSetBuilder<StructuralRow, Z64> Rows(object? format, int capacity) => Rows(format, capacity, 1);

    /// <summary>As <see cref="Rows(object?, int)"/>, for one of <paramref name="parts"/> builders filled side
    /// by side: its chunk is the step chunk's share (at least one row), so together they hold one chunk.</summary>
    public static ZSetBuilder<StructuralRow, Z64> Rows(object? format, int capacity, int parts)
    {
        if (format is null || SpillSettings.StepSpillRows is not { } rows)
        {
            return new ZSetBuilder<StructuralRow, Z64>(capacity);
        }

        return new ZSetBuilder<StructuralRow, Z64>(Store((ITraceBlockFormat)format, rows, alwaysBlocked: rows == 0, capacity, parts));
    }

    internal static SpillingRows Store(
        ITraceBlockFormat format, long rows, bool alwaysBlocked, int capacity, int parts = 1, bool partial = false) =>
        new(format, Math.Max(1, (rows == 0 ? SpillSettings.ForcedChunkRows : (int)Math.Min(rows, int.MaxValue)) / Math.Max(1, parts)), alwaysBlocked, capacity,
            chunkBytes: 0, parts, partial);

    /// <summary>A builder whose result is always block backed: a spilled bucket rebuilt from another process's frames
    /// (docs/design-distributed.md, D3), one of <paramref name="parts"/> held side by side. Chunks here need not fall
    /// where the sender's runs did, so a row's weights may sum further past a long in one than any run's did.</summary>
    internal static ZSetBuilder<StructuralRow, Z64> Blocked(ITraceBlockFormat format, int parts) =>
        new(Store(format, SpillSettings.StepSpillRows ?? 0, alwaysBlocked: true, capacity: 0, parts, partial: true));

    /// <summary>As <see cref="Rows"/> for a generic operator: plain unless the rows are structural.</summary>
    public static ZSetBuilder<TKey, TWeight> For<TKey, TWeight>(object? format, int capacity)
        where TKey : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        if (format is null || typeof(TKey) != typeof(StructuralRow) || typeof(TWeight) != typeof(Z64))
        {
            return new ZSetBuilder<TKey, TWeight>(capacity);
        }

        return Unsafe.As<ZSetBuilder<TKey, TWeight>>(Rows(format, capacity));
    }

    /// <summary>As <see cref="For{TKey, TWeight}(object?, int)"/>, for one of <paramref name="parts"/>
    /// builders filled side by side (<see cref="Rows(object?, int, int)"/>).</summary>
    public static ZSetBuilder<TKey, TWeight> For<TKey, TWeight>(object? format, int capacity, int parts)
        where TKey : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        if (format is null || typeof(TKey) != typeof(StructuralRow) || typeof(TWeight) != typeof(Z64))
        {
            return new ZSetBuilder<TKey, TWeight>(capacity);
        }

        return Unsafe.As<ZSetBuilder<TKey, TWeight>>(Rows(format, capacity, parts));
    }
}

/// <summary>
/// §5.37: an in-step chunk's size limit in entries: the row cap, or fewer where the rows are wide. Every
/// 256th entry added is sized (<see cref="ManagedSize.Row"/>, plus a map entry), and the limit is the byte
/// cap over the running mean. A mutable struct, kept in a field and called in place.
/// </summary>
internal struct ChunkBudget
{
    private const int SampleMask = 255;

    // A builder's map entry and its share of the buckets, beyond the row itself.
    private const int EntryOverhead = 48;

    private readonly int _rows;
    private readonly long _bytes;
    private long _sampledBytes;
    private int _samples;
    private int _added;

    /// <summary>Chunks frozen by the byte cap before the row cap, and their entries (diagnostics).</summary>
    internal static long ByteFreezes, ByteFreezeEntries;

    public ChunkBudget(int rows, long bytes)
    {
        _rows = rows;
        _bytes = bytes;
        Limit = rows;
    }

    /// <summary>Entries at which the chunk freezes.</summary>
    public int Limit { get; private set; }

    /// <summary>An entry was added: size every 256th (with its group key, for an indexed builder).</summary>
    public void Added(StructuralRow row, StructuralRow? key)
    {
        if (_bytes <= 0 || (_added++ & SampleMask) != 0)
        {
            return;
        }

        _sampledBytes += ManagedSize.Row(row) + (key is null ? 0 : ManagedSize.Row(key)) + EntryOverhead;
        _samples++;
        Limit = (int)Math.Clamp(_bytes / Math.Max(1, _sampledBytes / _samples), 1, _rows);
    }

    /// <summary>The chunk freezes at <paramref name="entries"/>: counted when the byte cap set the limit.</summary>
    public readonly void Freezing(int entries)
    {
        if (Limit < _rows && entries >= Limit)
        {
            Interlocked.Increment(ref ByteFreezes);
            Interlocked.Add(ref ByteFreezeEntries, entries);
        }
    }
}

/// <summary>
/// D2: a delta builder's store that consolidates in a managed map up to a threshold, then freezes the
/// map into a sorted block run of a private Z-set <see cref="BlockedIndexedTrace"/> and starts a new
/// map. The runs are kept as frozen, never merged (docs/design-bounded-memory.md §5.17: merging was
/// 64% of the cost); S1's spiller writes the large ones to files the block cache can evict, so a
/// producer's managed peak is one chunk, not its output. Each run's sorted key hashes are kept beside
/// it (4 B a row) so the built set's exact count needs no block read.
/// </summary>
internal sealed class SpillingRows : ZSetSpillingStore<StructuralRow, Z64>
{
    private readonly ITraceBlockFormat _format;
    private readonly int _chunkRows;
    private readonly bool _alwaysBlocked;
    private readonly int _capacity;
    private ZSetBuilder<StructuralRow, Z64> _chunk;
    private ChunkBudget _budget;
    private BlockedIndexedTrace? _trace;
    private readonly int _parts;
    private readonly bool _partial;
    private List<uint[]> _hashes = []; // newest first, as the trace's runs
    private long _frozen;

    // A row's weight too wide for a long (#49: a join product past 2^63, or a carried rest no chunk
    // holds), kept exactly beside the chunk until the delta brings it back in range or the build. In
    // a chunk it would be carried into every next one, a long's worth a freeze: with many such rows,
    // every freeze rewrote all of them (quadratic) for runs no read needs. One entry a row, not
    // counted in the chunk's budget: blocks hold long weights, so these can't spill. A BigInteger, as
    // a few products near 2^126 can sum past Int128 and still cancel; only these rows pay for it.
    private Dictionary<StructuralRow, BigInteger>? _wide;

    /// <param name="chunkRows">Managed rows at which a chunk freezes into a run.</param>
    /// <param name="alwaysBlocked">Build block backed even when nothing froze (the forced mode, and a
    /// sum with a block-backed set).</param>
    /// <param name="chunkBytes">Estimated managed bytes at which a chunk freezes sooner (0: rows only).</param>
    /// <param name="parts">Builders filled side by side, this one of them: its runs spill at that share
    /// of the usual floor (§5.41).</param>
    /// <param name="partial">The built set is one part of a sum: see <see cref="ExactWeights.Piece"/>.</param>
    public SpillingRows(ITraceBlockFormat format, int chunkRows, bool alwaysBlocked, int capacity, long chunkBytes = 0, int parts = 1, bool partial = false)
    {
        _parts = Math.Max(1, parts);
        _partial = partial;
        ArgumentOutOfRangeException.ThrowIfLessThan(chunkRows, 1);
        _format = format;
        _alwaysBlocked = alwaysBlocked;
        _chunkRows = chunkRows;
        _budget = new ChunkBudget(chunkRows, chunkBytes);

        // A capacity hint past the threshold would pre-size the very map this bounds.
        _capacity = Math.Clamp(capacity, 0, _chunkRows);
        _chunk = new ZSetBuilder<StructuralRow, Z64>(_capacity);
    }

    public override int Count => (int)Math.Min(_chunk.Count + _frozen + (_wide?.Count ?? 0), int.MaxValue);

    public override void Add(StructuralRow key, Z64 weight)
    {
        var m = StepSpillProfile.Enabled ? StepSpillProfile.Begin() : default;
        if (_wide is null || !HoldWide(key, weight.Value, spill: true))
        {
            _chunk.Add(key, weight);
            _budget.Added(key, null);
            SpillIfFull();
        }

        if (StepSpillProfile.Enabled)
        {
            StepSpillProfile.End(StepSpillProfile.ChunkAdd, m);
        }
    }

    public override void AddExact(StructuralRow key, Int128 weight)
    {
        // The same spill check as Add: a stream of exact adds (wide join products) must not grow
        // the chunk past the budget either.
        if (HoldWide(key, weight, spill: true))
        {
            return;
        }

        _chunk.AddExact(key, weight);
        _budget.Added(key, null);
        SpillIfFull();
    }

    // Adds weight to the row's wide weight, if it has one, or holds it as one if it doesn't fit a
    // long; false if neither (the caller adds it to the chunk). A wide weight back in a long's range
    // goes into the chunk (spilling if that fills it, except mid-freeze).
    private bool HoldWide(StructuralRow key, Int128 weight, bool spill)
    {
        if (_wide is null || !_wide.TryGetValue(key, out var held))
        {
            if (ExactWeights.FitsLong(weight))
            {
                return false;
            }

            (_wide ??= [])[key] = (BigInteger)weight;
            return true;
        }

        var sum = held + (BigInteger)weight;
        if (sum >= long.MinValue && sum <= long.MaxValue)
        {
            _wide.Remove(key);
            if (!sum.IsZero)
            {
                _chunk.AddExact(key, (long)sum);
                _budget.Added(key, null);
                if (spill)
                {
                    SpillIfFull();
                }
            }

            return true;
        }

        _wide[key] = sum;
        return true;
    }

    // Freezes the chunk once its entries reach the budget (or the critical-pressure floor). An add
    // that overflows its key, or an exact one past a long, is set aside rather than counted in the
    // chunk (#49), so the adds set aside since the last freeze count too; one read of a static
    // counter while none is. The carried adds a freeze couldn't settle don't: every add after it
    // would freeze again.
    private void SpillIfFull()
    {
        var entries = _chunk.Count + _chunk.RefusedCount - _carriedRefused;
        if (entries >= _budget.Limit
            || (entries >= MemoryPressure.CriticalStepRows && MemoryPressure.Current == PressureLevel.Critical))
        {
            _budget.Freezing(entries);
            FreezeChunk();
        }
    }

    private int _carriedRefused;

    /// <summary>Chunks frozen into runs so far (tests: a stream of exact adds spills too).</summary>
    internal int FrozenRuns => _hashes.Count;

    // Freezes the chunk into a run; true if some of its adds were carried into the next chunk.
    private bool FreezeChunk(bool final = false)
    {
        var m = StepSpillProfile.Enabled ? StepSpillProfile.Begin() : default;
        var carried = FreezeChunkCore(final);
        if (StepSpillProfile.Enabled)
        {
            StepSpillProfile.End(StepSpillProfile.ChunkFreeze, m);
        }

        return carried;
    }

    private bool FreezeChunkCore(bool final)
    {
        // #49: a chunk is part of a delta, so an add to a row whose total doesn't fit in this chunk
        // moves to the next one (the rest of the delta may bring it back in range); the runs' rows
        // are summed exactly when they are read, and narrowed there.
        var part = _chunk.BuildCarrying(out var carried);
        _chunk = new ZSetBuilder<StructuralRow, Z64>(_capacity);
        List<(StructuralRow Row, Int128 Remaining)>? pieces = null;
        foreach (var (row, weight) in carried ?? [])
        {
            // Through the wide weights even at the build: a rest no chunk holds must meet its row's
            // other wide part (an inverse product) before the two are bounded, or the order the adds
            // came in decides whether the build raises.
            if (!HoldWide(row, weight, spill: false))
            {
                _chunk.AddExact(row, weight);
            }
        }

        var drained = final && _wide is { Count: > 0 };
        if (drained)
        {
            // No more input can cancel them (the carried rests among them): a piece a round
            // (ExactWeights.Piece), or past Int128 (no runs bring that back), the overflow.
            foreach (var (row, held) in _wide!)
            {
                (pieces ??= []).Add((row, held >= (BigInteger)Int128.MinValue && held <= (BigInteger)Int128.MaxValue
                    ? (Int128)held : throw new OverflowException()));
            }

            _wide = null;
        }

        if (!part.IsEmpty)
        {
            FreezePart(part);
        }

        foreach (var (row, rest) in pieces ?? [])
        {
            var piece = ExactWeights.Piece(rest, _hashes.Count, _partial);
            _chunk.AddExact(row, piece);
            _chunk.AddExact(row, rest - piece); // refused beside the piece: carried to the next round
        }

        // The carried adds the new chunk set aside again are not new entries: a freeze can't settle
        // them, so counting them would freeze on every add after.
        _carriedRefused = _chunk.RefusedCount;
        return carried is not null || drained;
    }

    private void FreezePart(ZSet<StructuralRow, Z64> part)
    {
        // The run's hashes, in its order (the trace sorts by the row's own hash, as here), taken before
        // the freeze: a spill inside it makes the blocks file-backed.
        var hashes = new uint[part.Count];
        var n = 0;
        foreach (var (row, _) in part)
        {
            hashes[n++] = (uint)row.GetHashCode();
        }

        Array.Sort(hashes);
        _trace ??= new BlockedIndexedTrace(
            _format, freezeEntries: int.MaxValue, maxManaged: int.MaxValue, blockEntries: TraceBlocksMode.BlockEntries, compact: false)
        { SpillFloorDivisor = _parts };
        _trace.IntegrateRows(part);
        _trace.Freeze();
        _hashes.Insert(0, hashes);
        _frozen += part.Count;
    }

    public override ZSet<StructuralRow, Z64> Build()
    {
        if (_trace is null && !_alwaysBlocked)
        {
            ReturnWideToChunk();
            return _chunk.Build();
        }

        while (FreezeChunk(final: true))
        {
            // each round takes a carried add, or a long-sized piece of one (ExactWeights.Piece bounds
            // the rest by the runs, so the rounds end)
        }

        var trace = _trace;
        var hashes = _hashes;
        _trace = null;
        _hashes = [];
        _frozen = 0;
        if (trace is null || BlockedRows.Create([new BlockedRows.Part(trace, [.. hashes])], _format) is not { } built)
        {
            return ZSet<StructuralRow, Z64>.Empty; // nothing added, or every entry cancelled
        }

        return new ZSet<StructuralRow, Z64>(built);
    }

    // Nothing froze: the wide weights go back into the one chunk, whose build settles them exactly
    // (and raises for a row whose total doesn't fit).
    private void ReturnWideToChunk()
    {
        foreach (var (row, held) in _wide ?? [])
        {
            for (var rest = held; !rest.IsZero;)
            {
                var piece = BigInteger.Clamp(rest, (BigInteger)Int128.MinValue, (BigInteger)Int128.MaxValue);
                _chunk.AddExact(row, (Int128)piece);
                rest -= piece;
            }
        }

        _wide = null;
    }

    public override void Reset()
    {
        if (_chunk.RefusedCount > 0)
        {
            _chunk.Reset(); // drops its set-aside adds, so builders stop paying the table lookup
        }

        _chunk = new ZSetBuilder<StructuralRow, Z64>(_capacity);
        _carriedRefused = 0;
        _wide = null;
        _trace = null;
        _hashes = [];
        _frozen = 0;
    }
}

/// <summary>
/// D1: a Z-set held as hash-ordered block runs (a frozen delta, §5.14), each consolidated but NOT merged
/// with the others (§5.17). A reader merges them by hash: an entry whose hash only one run holds is
/// read as it is; the entries of a hash several runs hold are decoded and summed. The exact count is the
/// same walk over the runs' hash arrays alone, made once at build, so it reads no block unless two runs
/// share a hash. A lookup probes every run. Rows are decoded with strings copied, so a row a consumer
/// keeps does not pin a block's bytes. The blocks may be file-backed once spilled.
/// </summary>
/// <remarks>The runs are read through their owning traces (<see cref="Part"/>), never adopted into a
/// new one: a spilled file lives as long as its original run object (the spiller tracks it weakly), and
/// holding the owner keeps that run reachable and follows a spill's rebind.</remarks>
internal sealed class BlockedRows : ZSetExternalStore<StructuralRow, Z64>
{
    /// <summary>A trace's runs, newest first, and each run's sorted key hashes.</summary>
    internal readonly record struct Part(BlockedIndexedTrace Trace, uint[][] Hashes);

    private readonly Part[] _parts;
    private readonly ITraceBlockFormat _format;
    private readonly int _count;

    private BlockedRows(Part[] parts, ITraceBlockFormat format)
    {
        _parts = parts;
        _format = format;
        var m = StepSpillProfile.Enabled ? StepSpillProfile.Begin() : default;
        _count = CountEntries();
        if (StepSpillProfile.Enabled)
        {
            StepSpillProfile.End(StepSpillProfile.BuildCount, m);
        }
    }

    /// <summary>The set over <paramref name="parts"/>, or null when it is empty (every entry cancelled).</summary>
    internal static BlockedRows? Create(Part[] parts, ITraceBlockFormat format)
    {
        var built = new BlockedRows(parts, format);
        if (built._count == 0)
        {
            return null;
        }

        Interlocked.Increment(ref DeltaSpill.BlockedBuilds);
        Interlocked.Add(ref DeltaSpill.BlockedRows, built._count);
        return built;
    }

    /// <summary>Runs across every part (tests, census).</summary>
    internal int RunCount => _parts.Sum(p => p.Trace.Runs.Count);

    /// <summary>The block format of every run.</summary>
    internal ITraceBlockFormat Format => _format;

    /// <summary>The entries of every run: more than <see cref="Count"/> when runs share a row.</summary>
    internal long RunEntryCount => _parts.Sum(p => p.Trace.Runs.Sum(r => r.Blocks.Sum(b => (long)b.Count)));

    /// <summary>Every run's entries as they are, oldest run first, not merged: a row several runs hold comes once from
    /// each, its weights to be summed exactly by whoever reads them (#49). The caller keeps this set alive meanwhile: it
    /// holds the runs' files.</summary>
    internal IEnumerable<KeyValuePair<StructuralRow, long>> RunEntries()
    {
        foreach (var part in _parts)
        {
            for (var r = part.Trace.Runs.Count - 1; r >= 0; r--)
            {
                foreach (var block in part.Trace.Runs[r].Blocks)
                {
                    var body = block.Body;
                    for (var i = 0; i < body.Count; i++)
                    {
                        yield return new(body.Key(i), body.Weight(i));
                    }
                }
            }
        }
    }

    /// <summary>The sum of <paramref name="sets"/>, all of <paramref name="format"/>: the union of their
    /// runs, merged only when read (an exchange gathering spilled buckets, §5.35). No row is decoded.</summary>
    internal static ZSet<StructuralRow, Z64> Union(IReadOnlyList<BlockedRows> sets, ITraceBlockFormat format)
    {
        Interlocked.Add(ref DeltaSpill.Unioned, sets.Count);
        return sets.Count == 1 ? new ZSet<StructuralRow, Z64>(sets[0])
            : Create([.. sets.SelectMany(s => s._parts)], format) is { } union ? new ZSet<StructuralRow, Z64>(union)
            : ZSet<StructuralRow, Z64>.Empty;
    }

    public override int Count => _count;

    public override long ResidentBytes
    {
        get
        {
            long bytes = 0;
            foreach (var part in _parts)
            {
                foreach (var h in part.Hashes)
                {
                    bytes += 4L * h.Length;
                }

                foreach (var run in part.Trace.Runs)
                {
                    foreach (var b in run.Blocks)
                    {
                        bytes += b.Resident ? b.Hashes.Length * 64L : 0; // rough: the census only ranks
                    }
                }
            }

            return bytes;
        }
    }

    // Every run with its hashes, read through the owners now (a spill may have rebound a run).
    private (BlockedIndexedTrace.Run Run, uint[] Hashes)[] Runs()
    {
        var list = new List<(BlockedIndexedTrace.Run, uint[])>();
        foreach (var part in _parts)
        {
            var runs = part.Trace.Runs;
            for (var r = 0; r < runs.Count; r++)
            {
                list.Add((runs[r], part.Hashes[r]));
            }
        }

        return [.. list];
    }

    // The net entries: hashes only one run holds count as they are; a shared hash's entries are decoded.
    private int CountEntries()
    {
        var runs = Runs();
        if (runs.Length == 1)
        {
            return runs[0].Hashes.Length;
        }

        long count = 0;
        var merge = new HashMerge(runs);
        while (merge.Next(out var hash, out var tied))
        {
            if (tied.Count == 1)
            {
                count += merge.Skip(tied[0], hash);
                continue;
            }

            foreach (var w in merge.Sum(tied, hash).Values)
            {
                count += w != 0 ? 1 : 0;
            }
        }

        return (int)count;
    }

    public override bool TryGetWeight(StructuralRow key, out Z64 weight)
    {
        var m = StepSpillProfile.Enabled ? StepSpillProfile.Begin() : default;
        var sum = new Sum();
        foreach (var part in _parts)
        {
            part.Trace.Probe(key, ref sum);
        }

        weight = ExactWeights.Narrow(sum.Weight);
        if (StepSpillProfile.Enabled)
        {
            StepSpillProfile.End(StepSpillProfile.Probe, m);
        }

        return sum.Found && sum.Weight != 0;
    }

    public override IEnumerator<KeyValuePair<StructuralRow, Z64>> GetEnumerator()
    {
        if (StepSpillProfile.Enabled)
        {
            Interlocked.Increment(ref StepSpillProfile.Enumerations);
        }

        var runs = Runs();

        IEnumerator<KeyValuePair<StructuralRow, Z64>> inner = runs.Length == 1 ? new Cursor(runs[0].Run) : Merged(runs).GetEnumerator();

        // The enumerator holds its runs' spilled files until it is collected (§5.20), as a trace's lazy
        // readers do: it may outlive every other reference to this set (an exchange gathers a bucket it
        // has already taken from the mailbox, §5.27).
        foreach (var (run, _) in runs)
        {
            run.Lease?.Hold(inner);
        }

        // Until then only this set's traces hold them. Nothing above reads this set once it has the runs, so
        // a set its caller has dropped could be collected, and its files swept, before the holds (#230).
        GC.KeepAlive(this);

        return StepSpillProfile.Enabled ? new Profiled(inner) : inner;
    }

    private static IEnumerable<KeyValuePair<StructuralRow, Z64>> Merged((BlockedIndexedTrace.Run Run, uint[] Hashes)[] runs)
    {
        var merge = new HashMerge(runs);
        while (merge.Next(out var hash, out var tied))
        {
            if (tied.Count == 1)
            {
                var c = merge.Cursors[tied[0]];
                var n = merge.Skip(tied[0], hash, advanceCursor: false);
                for (var i = 0; i < n; i++)
                {
                    var body = c.Body;
                    yield return new(body.Key(c.Index), new Z64(body.Weight(c.Index)));
                    c.Advance();
                }

                continue;
            }

            foreach (var (row, w) in merge.Sum(tied, hash))
            {
                if (w != 0)
                {
                    yield return new(row, ExactWeights.Narrow(w));
                }
            }
        }
    }

    public override ZSetBuilder<StructuralRow, Z64> NewBuilder(int capacity) => DeltaSpill.Rows(_format, capacity);

    public override ZSetBuilder<StructuralRow, Z64> NewBuilder(int capacity, int parts) => DeltaSpill.Rows(_format, capacity, parts);

    /// <summary>Hand this set's runs to <paramref name="trace"/> as its own (a view or DISTINCT integrating
    /// it, §5.19): no row decoded or encoded. False when the trace cannot take them.</summary>
    internal bool AdoptInto(BlockedIndexedTrace trace)
    {
        var parts = _parts.Select(p => p.Trace).ToArray();
        var runs = parts.SelectMany(t => t.Runs).ToArray();
        if (!trace.TryAdoptRuns(runs, _format, parts.All(t => t.OrdersByRowHash)))
        {
            return false;
        }

        Interlocked.Increment(ref DeltaSpill.Adopted);
        Interlocked.Add(ref DeltaSpill.AdoptedRows, _count);
        return true;
    }

    /// <summary>A sum with a block-backed set is the union of their runs, merged only when read; a
    /// managed side is frozen into a run first (the small one in practice: a union's null-padded side).</summary>
    public override ZSet<StructuralRow, Z64>? Plus(ZSet<StructuralRow, Z64> other)
    {
        var m = StepSpillProfile.Enabled ? StepSpillProfile.Begin() : default;
        var result = PlusCore(other);
        if (StepSpillProfile.Enabled)
        {
            StepSpillProfile.End(StepSpillProfile.PlusMerge, m);
        }

        return result;
    }

    private ZSet<StructuralRow, Z64>? PlusCore(ZSet<StructuralRow, Z64> other)
    {
        if (other.IsEmpty)
        {
            return new ZSet<StructuralRow, Z64>(this);
        }

        BlockedRows theirs;
        if (other.External is BlockedRows blocked)
        {
            theirs = blocked;
        }
        else if (other.IsExternal)
        {
            return null;
        }
        else
        {
            var rows = SpillSettings.StepSpillRows ?? 0;
            var store = DeltaSpill.Store(_format, rows, alwaysBlocked: true, other.Count);
            foreach (var (k, w) in other)
            {
                store.Add(k, w);
            }

            if (store.Build().External is not BlockedRows frozen)
            {
                return new ZSet<StructuralRow, Z64>(this); // every entry cancelled
            }

            theirs = frozen;
        }

        return Create([.. theirs._parts, .. _parts], _format) is { } sum
            ? new ZSet<StructuralRow, Z64>(sum)
            : ZSet<StructuralRow, Z64>.Empty;
    }

    // A row's weight across the parts: exactly, then narrowed once (#49).
    private struct Sum : ITraceVisitor
    {
        public Int128 Weight;
        public bool Found;

        public void Row(StructuralRow value, Z64 weight)
        {
            Weight += weight.Value;
            Found = true;
        }

        public void Entry(ITraceBlock block, int index, Z64 weight)
        {
            Weight += weight.Value;
            Found = true;
        }
    }

    // A k-way walk over runs in hash order, by their hash arrays; a run's cursor follows its position
    // and reads a block's body only when an entry is decoded.
    private sealed class HashMerge
    {
        private readonly uint[][] _hashes;
        private readonly int[] _pos;
        private readonly PriorityQueue<int, uint> _queue;
        private readonly List<int> _tied = [];

        public HashMerge((BlockedIndexedTrace.Run Run, uint[] Hashes)[] runs)
        {
            _hashes = [.. runs.Select(r => r.Hashes)];
            Cursors = [.. runs.Select(r => new RunCursor(r.Run))];
            _pos = new int[runs.Length];
            _queue = new PriorityQueue<int, uint>(runs.Length);
            for (var r = 0; r < runs.Length; r++)
            {
                if (_hashes[r].Length > 0)
                {
                    _queue.Enqueue(r, _hashes[r][0]);
                }
            }
        }

        public RunCursor[] Cursors { get; }

        // The next hash, and the runs holding it (dequeued until Skip or Sum puts them back).
        public bool Next(out uint hash, out List<int> tied)
        {
            tied = _tied;
            tied.Clear();
            if (!_queue.TryDequeue(out var r, out hash))
            {
                return false;
            }

            tied.Add(r);
            while (_queue.TryPeek(out var r2, out var h2) && h2 == hash)
            {
                _queue.Dequeue();
                tied.Add(r2);
            }

            return true;
        }

        // Pass run r's entries of hash (returns how many) and requeue it; the cursor follows unless the
        // caller advances it while reading them.
        public int Skip(int r, uint hash, bool advanceCursor = true)
        {
            var a = _hashes[r];
            var p = _pos[r];
            var e = p;
            while (e < a.Length && a[e] == hash)
            {
                e++;
            }

            if (advanceCursor)
            {
                for (var i = p; i < e; i++)
                {
                    Cursors[r].Advance();
                }
            }

            _pos[r] = e;
            if (e < a.Length)
            {
                _queue.Enqueue(r, a[e]);
            }

            return e - p;
        }

        // The entries of hash across the tied runs, decoded and summed by row: exactly (#49: a delta's
        // adds to a row can sit in several runs); a reader narrows the sum.
        public Dictionary<StructuralRow, Int128> Sum(List<int> tied, uint hash)
        {
            var sums = new Dictionary<StructuralRow, Int128>();
            foreach (var r in tied.ToArray())
            {
                var c = Cursors[r];
                var n = Skip(r, hash, advanceCursor: false);
                for (var i = 0; i < n; i++)
                {
                    var body = c.Body;
                    var row = body.Key(c.Index);
                    sums[row] = sums.GetValueOrDefault(row) + body.Weight(c.Index);
                    c.Advance();
                }
            }

            return sums;
        }
    }

    // A position in one run: block and entry; the body is fetched (a file block read) only when asked.
    private sealed class RunCursor(BlockedIndexedTrace.Run run)
    {
        private int _block;
        private ITraceBlock? _body;

        public int Index { get; private set; }

        public ITraceBlock Body => _body ??= run.Blocks[_block].Body;

        public void Advance()
        {
            if (++Index >= run.Blocks[_block].Count)
            {
                _block++;
                Index = 0;
                _body = null;
            }
        }
    }

    // Charges each row's read to the profile's enumeration phase.
    private sealed class Profiled(IEnumerator<KeyValuePair<StructuralRow, Z64>> inner) : IEnumerator<KeyValuePair<StructuralRow, Z64>>
    {
        public KeyValuePair<StructuralRow, Z64> Current => inner.Current;

        object IEnumerator.Current => inner.Current;

        public bool MoveNext()
        {
            var m = StepSpillProfile.Begin();
            var more = inner.MoveNext();
            StepSpillProfile.End(StepSpillProfile.Enumerate, m);
            if (more)
            {
                StepSpillProfile.RowDecoded();
            }

            return more;
        }

        public void Reset() => throw new NotSupportedException();

        public void Dispose() => inner.Dispose();
    }

    // One run's blocks in order; a block's body is held while on it.
    private sealed class Cursor(BlockedIndexedTrace.Run run) : IEnumerator<KeyValuePair<StructuralRow, Z64>>
    {
        private int _block = -1;
        private int _index;
        private ITraceBlock? _body;
        private KeyValuePair<StructuralRow, Z64> _current;

        public KeyValuePair<StructuralRow, Z64> Current => _current;

        object IEnumerator.Current => _current;

        public bool MoveNext()
        {
            while (true)
            {
                if (_body is not null && ++_index < _body.Count)
                {
                    _current = new(_body.Key(_index), new Z64(_body.Weight(_index)));
                    return true;
                }

                if (++_block >= run.Blocks.Length)
                {
                    _body = null;
                    return false;
                }

                _body = run.Blocks[_block].Body;
                _index = -1;
            }
        }

        public void Reset() => throw new NotSupportedException();

        public void Dispose() => _body = null;
    }
}
