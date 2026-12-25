// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Persistence.Blocks;

/// <summary>One output batch's rows as the block entries holding them, one per copy, in the batch's row
/// order: the keys an output row index takes without decoding a row (docs/design-bounded-memory.md §3h).
/// The first <see cref="Count"/> slots of the arrays are used; a stream reuses them for its next batch.</summary>
internal sealed class ViewEntries(TraceBlock[] blocks, int[] indexes, int count)
{
    public ViewEntries(TraceBlock[] blocks, int[] indexes)
        : this(blocks, indexes, indexes.Length)
    {
    }

    public TraceBlock[] Blocks { get; private set; } = blocks;

    public int[] Indexes { get; private set; } = indexes;

    /// <summary>Lets the arrays go (and the blocks they name).</summary>
    internal void Release()
    {
        (Blocks, Indexes, Count) = ([], [], 0);
    }

    /// <summary>Room for at least <paramref name="capacity"/> entries, the first <see cref="Count"/> kept.</summary>
    internal void Grow(int capacity)
    {
        if (capacity <= Blocks.Length)
        {
            return;
        }

        var blocks = new TraceBlock[capacity];
        var indexes = new int[capacity];
        Blocks.AsSpan(0, Count).CopyTo(blocks);
        Indexes.AsSpan(0, Count).CopyTo(indexes);
        (Blocks, Indexes) = (blocks, indexes);
    }

    public int Count { get; internal set; } = count;
}

/// <summary>A batch a <see cref="ViewStream"/> built: valid until the stream's next batch, which reuses its
/// buffers and its entries.</summary>
internal sealed record ViewBatch(RecordBatch Batch, ViewEntries Entries, long Bytes);

/// <summary>
/// A stored view's full contents as Arrow batches built from its blocks, one at a time (issue #71,
/// docs/design-bounded-memory.md §3h): a block's columns already are Arrow buffers, so each output column
/// is copied from them, a run of consecutive entries at a time, and no row is decoded. The workers' entries
/// are merged in hash order, so consecutive batches cover ascending hash ranges and the output row index
/// concatenates each batch's run instead of merging runs; a row a worker holds n times is written n
/// times. Entries of one hash that several workers hold are decoded only to sum equal rows across them, the
/// first of each set of equals standing for the sum (as <c>StreamEntries</c> sums a worker's runs), so a
/// worker's negative count meets the others' (issue #150); a row whose sum is not positive is dropped, as the
/// whole-view writes drop it. A batch is cut at
/// <see cref="ViewArrow.BatchRows"/> rows or <see cref="ViewArrow.BatchBytes"/> of Arrow bytes, whichever
/// comes first, and its buffers and entries are reused by the next one, so a write holds one batch,
/// whatever the view's size.
/// </summary>
internal sealed class ViewStream : IDisposable
{
    private readonly Schema _schema;
    private readonly List<IEnumerator<(ITraceBlock Block, int Index, Int128 Weight)>> _shards;
    private readonly ViewArrow.OutputBuffers _buffers;
    private readonly bool _ownsBuffers;
    private readonly int _batchRows;
    private readonly long _batchBytes;
    private readonly ViewEntries _entries;

    // The workers whose next entry is waiting, by that entry's hash (ties by worker): a merge in hash order.
    private readonly PriorityQueue<int, ulong> _heads = new();
    private bool _started;

    // An entry whose copies did not all fit the last batch: the rest start the next one.
    private TraceBlock? _carry;
    private int _carryIndex;
    private long _carryLeft;
    private long _carryBytes;

    // A hash group's entries that several workers hold, equal rows summed into the first of them, waiting to be taken
    // in turn; reused group to group.
    private readonly List<(ITraceBlock Block, int Index, Int128 Weight)> _group = [];
    private readonly Dictionary<StructuralRow, int> _groupAt = [];
    private int _groupNext;

    private ViewStream(
        Schema schema, List<IEnumerator<(ITraceBlock Block, int Index, Int128 Weight)>> shards,
        ViewArrow.OutputBuffers? buffers, int batchRows, long batchBytes)
    {
        _schema = schema;
        _shards = shards;
        _ownsBuffers = buffers is null;
        _buffers = buffers ?? new ViewArrow.OutputBuffers(ViewArrow.Native);
        _batchRows = batchRows;
        _batchBytes = batchBytes;
        // The buffers' entries, grown with the batch up to the row limit and kept for the next view: a small view
        // does not pay for a full batch, and a write grows them once.
        _entries = _buffers.Entries;
        _entries.Count = 0;
    }

    /// <summary>
    /// A stream over the workers' traces, or null when one of them cannot be read this way (a managed level or a
    /// GC floor). Decided for every worker before any batch is built. A later reason not to (a negative count, a
    /// block of another layout) shows as <see cref="Refused"/>.
    /// </summary>
    /// <param name="buffers">The buffers to build into, reused across batches; null: the stream's own.</param>
    public static ViewStream? Open(
        Schema schema, IReadOnlyList<BlockedIndexedTrace> shards, ViewArrow.OutputBuffers? buffers = null,
        int batchRows = 0, long batchBytes = 0)
    {
        var enumerators = new List<IEnumerator<(ITraceBlock Block, int Index, Int128 Weight)>>(shards.Count);
        foreach (var shard in shards)
        {
            if (shard.StreamEntries() is not { } entries)
            {
                foreach (var e in enumerators)
                {
                    e.Dispose();
                }

                return null;
            }

            enumerators.Add(entries.GetEnumerator());
        }

        return new ViewStream(
            schema, enumerators, buffers,
            batchRows > 0 ? batchRows : ViewArrow.BatchRowsNow,
            batchBytes > 0 ? batchBytes : ViewArrow.BatchBytesNow);
    }

    /// <summary>Set when the view turned out not to be readable this way: a block is not an in-memory body of the
    /// expected layout, or a row's count summed across the workers passes a long, either way. Batches built before it may have
    /// been written: the caller abandons them and writes by rows.</summary>
    public bool Refused { get; private set; }

    /// <summary>The batches built so far.</summary>
    public int Batches { get; private set; }

    /// <summary>The rows built so far.</summary>
    public long Rows { get; private set; }

    /// <summary>
    /// The next batch, or null at the end or when <see cref="Refused"/>. The batch before it must no longer be
    /// read: its buffers and entries are reused.
    /// </summary>
    public ViewBatch? Next()
    {
        if (Refused || ViewArrow.RefuseAtBatch == Batches + 1)
        {
            Refused = true;
            return null;
        }

        if (ViewArrow.OutOfMemoryAtBatch == Batches + 1)
        {
#pragma warning disable CA2201 // an injected out-of-memory, as the memory-limit tests raise
            throw new OutOfMemoryException("injected: out of memory building a batch");
#pragma warning restore CA2201
        }

        _buffers.NextBatch();
        var previous = _entries.Count;
        var n = 0;
        long bytes = ViewArrow.BatchOverhead(_schema.FieldsList.Count);
        while (n < _batchRows)
        {
            if (_carryLeft == 0 && !Advance())
            {
                if (Refused)
                {
                    return null;
                }

                break;
            }

            // As many copies of the entry as fit the batch's rows and bytes. None fits: the batch ends here, unless
            // it is empty, when the one row is a batch of its own, whatever its size.
            var take = Math.Min(_carryLeft, _batchRows - n);
            if (_carryBytes > 0)
            {
                var fits = (_batchBytes - bytes) / _carryBytes;
                if (fits <= 0)
                {
                    if (n > 0)
                    {
                        break;
                    }

                    fits = 1;
                }

                take = Math.Min(take, fits);
            }

            if (n + take > _entries.Blocks.Length)
            {
                _entries.Count = n;
                _entries.Grow((int)Math.Min(_batchRows, Math.Max(Math.Max(n + take, 1024L), 2L * _entries.Blocks.Length)));
            }

            var blocks = _entries.Blocks;
            var indexes = _entries.Indexes;
            for (var k = 0; k < take; k++)
            {
                blocks[n] = _carry!;
                indexes[n] = _carryIndex;
                n++;
            }

            bytes += take * _carryBytes;
            _carryLeft -= take;
        }

        // The last batch's entries past this one's would keep their blocks alive (an evicted body, a finished view's
        // blocks while the next view streams): the arrays stay, the references go.
        if (previous > n)
        {
            System.Array.Clear(_entries.Blocks, n, previous - n);
        }

        _entries.Count = n;
        if (n == 0)
        {
            return null;
        }

        var arrays = new IArrowArray[_schema.FieldsList.Count];
        for (var c = 0; c < arrays.Length; c++)
        {
            if (ViewArrow.Column(_schema.FieldsList[c].DataType, _entries, c, 0, n, _buffers) is not { } array)
            {
                Refused = true;
                return null;
            }

            arrays[c] = array;
        }

        Batches++;
        Rows += n;
        return new ViewBatch(new RecordBatch(_schema, arrays, n), _entries, ViewArrow.BufferBytes(arrays));
    }

    // The next entry with a positive count in hash order, over all workers, into the carry; false at the end, or with
    // Refused set.
    private bool Advance()
    {
        if (!_started)
        {
            _started = true;
            for (var s = 0; s < _shards.Count; s++)
            {
                Push(s);
            }
        }

        while (true)
        {
            ITraceBlock block;
            int index;
            Int128 weight;
            if (_groupNext < _group.Count)
            {
                (block, index, weight) = _group[_groupNext++];
            }
            else if (_heads.TryDequeue(out var shard, out var priority))
            {
                Int128 w;
                (block, index, w) = _shards[shard].Current;
                Push(shard);

                // Entries of this hash from other workers (or a colliding row from this one) are adjacent: sum the
                // equal rows. The carry's block stays readable: the enumerators only move on to their next entries.
                if (_heads.TryPeek(out _, out var next) && next >> 32 == priority >> 32)
                {
                    Gather(block, index, w, priority >> 32);
                    continue;
                }

                weight = w;
            }
            else
            {
                return false;
            }

            // A sum past a long either way refuses before one not positive is dropped: the whole write's sum
            // (ZSetBuilder) rejects it too, so a streamed write must not commit without it.
            if (weight > long.MaxValue || weight < long.MinValue)
            {
                Refused = true;
                return false;
            }

            if (weight <= 0)
            {
                continue;
            }

            if (block is not TraceBlock body || body.Schema.KeyKinds.Length != _schema.FieldsList.Count || body.Schema.ValueKinds.Length != 0)
            {
                Refused = true;
                return false;
            }

            (_carry, _carryIndex, _carryLeft, _carryBytes) = (body, index, (long)weight, ViewArrow.RowBytes(body, index));
            return true;
        }
    }

    // Every queued entry of the hash (the first already taken), decoded and equal rows summed into the first entry
    // holding them, found by a lookup: a hash many rows collide on costs one pass, not one per pair. A worker holds
    // each row once, so equal rows come from different workers. The group holds the rows of one hash, as each
    // worker's own stream does (BlockedIndexedTrace.StreamEntries).
    private void Gather(ITraceBlock first, int firstIndex, Int128 weight, ulong hash)
    {
        _group.Clear();
        _groupAt.Clear();
        _groupNext = 0;
        Add(first, firstIndex, weight);
        while (_heads.TryPeek(out _, out var next) && next >> 32 == hash)
        {
            var shard = _heads.Dequeue();
            var (block, index, w) = _shards[shard].Current;
            Push(shard);
            Add(block, index, w);
        }

        void Add(ITraceBlock block, int index, Int128 w)
        {
            var row = block.Key(index);
            if (_groupAt.TryGetValue(row, out var i))
            {
                _group[i] = (_group[i].Block, _group[i].Index, _group[i].Weight + w);
                return;
            }

            _groupAt[row] = _group.Count;
            _group.Add((block, index, w));
        }
    }

    // The worker's next entry, if any, queued by its hash. The entry taken from it before stays readable: the
    // carry holds its block, and the enumerator only moves on to the next entry.
    private void Push(int shard)
    {
        if (_shards[shard].MoveNext())
        {
            var (block, index, _) = _shards[shard].Current;
            _heads.Enqueue(shard, ((ulong)block.Hashes[index] << 32) | (uint)shard);
        }
    }

    /// <summary>Frees the stream's own buffers (native ones at once) and its readers.</summary>
    public void Dispose()
    {
        foreach (var e in _shards)
        {
            e.Dispose();
        }

        _carry = null;
        _group.Clear();
        _groupAt.Clear();
        System.Array.Clear(_entries.Blocks);
        if (_ownsBuffers)
        {
            _buffers.Dispose();
        }
    }
}

/// <summary>Building output batches from a view's blocks (docs/design-bounded-memory.md §3h; issue #71).</summary>
internal static class ViewArrow
{
    /// <summary>The most rows in one output batch. Since engineered-wood 0.5.0 a batch is encoded as it
    /// arrives and row groups span batches, so the batch size bounds the write's memory and no longer prices
    /// the Parquet write (§3h).</summary>
    internal const int BatchRows = 1 << 20;

    /// <summary>The most Arrow bytes in one output batch, buffers (validity included) as built: wide rows cut a batch
    /// before <see cref="BatchRows"/> does. The cut uses an upper bound (<see cref="RowBytes"/>, <see
    /// cref="BatchOverhead"/>). Only a row larger than this on its own makes a larger batch, of that one row.</summary>
    internal const long BatchBytes = 64L << 20;

    private static readonly AsyncLocal<(int Rows, long Bytes)?> BatchOverride = new();

    internal static int BatchRowsNow => BatchOverride.Value?.Rows ?? BatchRows;

    internal static long BatchBytesNow => BatchOverride.Value?.Bytes ?? BatchBytes;

    /// <summary>The most rows in one batch of a write by rows (<see cref="RowStream"/>): fewer than <see
    /// cref="BatchRows"/>, since such a batch also holds its rows decoded, several times its Arrow bytes
    /// (design-memory-limits.md §7.7).</summary>
    internal const int RowBatchRows = 1 << 17;

    internal static int RowBatchRowsNow => BatchOverride.Value?.Rows ?? RowBatchRows;

    private static readonly AsyncLocal<int> RefuseAt = new();

    /// <summary>The batch a stream refuses instead of building (tests; 0: none).</summary>
    internal static int RefuseAtBatch => RefuseAt.Value;

    /// <summary>Streams refuse their <paramref name="batch"/>th batch, as if a negative count were found there, in
    /// the current async context until disposed (tests).</summary>
    internal static IDisposable UseRefusalAtBatch(int batch)
    {
        var previous = RefuseAt.Value;
        RefuseAt.Value = batch;
        return new Restore(() => RefuseAt.Value = previous);
    }

    private static readonly AsyncLocal<int> OutOfMemoryAt = new();

    internal static int OutOfMemoryAtBatch => OutOfMemoryAt.Value;

    /// <summary>Streams run out of memory building their <paramref name="batch"/>th batch, in the current async
    /// context until disposed (tests).</summary>
    internal static IDisposable UseOutOfMemoryAtBatch(int batch)
    {
        var previous = OutOfMemoryAt.Value;
        OutOfMemoryAt.Value = batch;
        return new Restore(() => OutOfMemoryAt.Value = previous);
    }

    /// <summary>Batch limits in the current async context until disposed (tests).</summary>
    internal static IDisposable UseBatchLimits(int rows, long bytes)
    {
        var previous = BatchOverride.Value;
        BatchOverride.Value = (rows, bytes);
        return new Restore(() => BatchOverride.Value = previous);
    }

    /// <summary>
    /// Whether output buffers come from Arrow's native allocator. Managed unless <c>DBSPNET_OUTPUT_NATIVE=on</c>
    /// (issue #71): a write holds one batch, whose buffers are reused by the next, so a managed batch fits under a
    /// GC heap hard limit where a whole view did not (§3i), and nothing native is left for a container to kill
    /// the process over (docs/design-memory-limits.md, D2).
    /// </summary>
    internal static bool Native => NativeOverride.Value ?? Core.Configuration.DbspNetSettings.Current.OutputNative ?? false;

    private static readonly AsyncLocal<bool?> NativeOverride = new();

    /// <summary><see cref="Native"/> in the current async context until disposed (tests).</summary>
    internal static IDisposable UseNative(bool native)
    {
        var previous = NativeOverride.Value;
        NativeOverride.Value = native;
        return new Restore(() => NativeOverride.Value = previous);
    }

    private sealed class Restore(Action undo) : IDisposable
    {
        public void Dispose() => undo();
    }

    /// <summary>
    /// An output write's buffers, reused batch after batch (issue #71): managed arrays kept from one batch to the
    /// next, so a write allocates about one batch's worth, once; or, native, taken from Arrow's allocator for each
    /// batch and freed when the next one starts. A batch's buffers must not be read once the next has started.
    /// </summary>
    internal sealed class OutputBuffers : IDisposable
    {
        private readonly bool _native;

        // Managed arrays: those the current batch uses, and those free for it.
        private List<byte[]> _used = [];
        private List<byte[]> _free = [];
        private readonly List<System.Buffers.IMemoryOwner<byte>> _owners = [];

        public OutputBuffers(bool native) => _native = native;

        /// <summary>Whether the buffers are native.</summary>
        public bool IsNative => _native;

        /// <summary>The managed bytes held for reuse (tests).</summary>
        internal long HeldBytes => _used.Sum(a => (long)a.Length) + _free.Sum(a => (long)a.Length);

        /// <summary>The batch's entries, reused by every stream these buffers serve, grown to the largest batch.</summary>
        internal ViewEntries Entries { get; } = new([], [], 0);

        /// <summary>Starts a batch: the last batch's buffers are reused (managed) or freed (native). Arrays the last
        /// batch did not use go, so what is held stays within what two batches ask for (see <see cref="Allocate"/>).
        /// A batch that used none (the call that finds a stream's end) keeps them for the next, so the next view's
        /// first batch reuses the last view's arrays.</summary>
        public void NextBatch()
        {
            if (_used.Count > 0)
            {
                _free.Clear();
                (_free, _used) = (_used, _free);
            }

            FreeNative();
        }

        /// <summary><paramref name="length"/> zeroed bytes for the current batch.</summary>
        public Memory<byte> Allocate(long length)
        {
            if (_native)
            {
                var owner = Apache.Arrow.Memory.MemoryAllocator.Default.Value.Allocate(checked((int)length));
                _owners.Add(owner);
                var native = owner.Memory[..(int)length];
                native.Span.Clear();
                return native;
            }

            // The smallest free array that fits, whatever buffer it held before: views of other shapes reuse one
            // another's arrays too. One more than twice the length is no fit: a large string column's array would
            // otherwise serve a small offsets buffer, and the string column take a second large array. So a batch
            // holds at most twice what it asks for, and the arrays the batch before used, which are themselves
            // within twice what it asked for (NextBatch lets the rest go).
            var fit = -1;
            for (var i = 0; i < _free.Count; i++)
            {
                var a = _free[i].Length;
                if (a >= length && a <= 2 * length && (fit < 0 || a < _free[fit].Length))
                {
                    fit = i;
                }
            }

            byte[] array;
            if (fit >= 0)
            {
                array = _free[fit];
                _free.RemoveAt(fit);
            }
            else
            {
                array = new byte[length];
            }

            _used.Add(array);
            var memory = array.AsMemory(0, checked((int)length));
            memory.Span.Clear();
            return memory;
        }

        private void FreeNative()
        {
            foreach (var owner in _owners)
            {
                owner.Dispose();
            }

            _owners.Clear();
        }

        /// <summary>Frees every buffer: native at once, managed to the GC.</summary>
        public void Dispose()
        {
            FreeNative();
            _used.Clear();
            _free.Clear();
            Entries.Release();
        }
    }

    // Column c of entries [from, to), or null when its type is not the block's kind.
    internal static IArrowArray? Column(IArrowType type, ViewEntries entries, int c, int from, int to, OutputBuffers memory)
    {
        var n = to - from;
        var kind = entries.Blocks[from].Schema.KeyKinds[c];
        var width = (kind, type) switch
        {
            (CellKind.Int32, Int32Type) or (CellKind.Float32, FloatType) or (CellKind.Date32, Date32Type) => 4,
            (CellKind.Int64, Int64Type) or (CellKind.Float64, DoubleType) or (CellKind.Time64, Time64Type) or (CellKind.Timestamp, TimestampType) => 8,
            (CellKind.Decimal128, Decimal128Type) => 16,
            (CellKind.Bool, BooleanType) => -1,
            (CellKind.Utf8, StringType) => 0,
            _ => int.MinValue,
        };
        if (width == int.MinValue)
        {
            return null;
        }

        var (validity, nulls) = Validity(entries, c, from, to, memory);
        ArrowBuffer[] buffers;
        if (width > 0)
        {
            var values = memory.Allocate((long)n * width);
            ForRuns(entries, from, to, (block, first, count, at) =>
                block.Bytes.AsSpan(block.ValuesAt(c) + (first * width), count * width).CopyTo(values.Span[(at * width)..]));
            buffers = [validity, new ArrowBuffer(values)];
        }
        else if (width < 0)
        {
            var bits = memory.Allocate((n + 7) / 8);
            var span = bits.Span;
            for (var i = 0; i < n; i++)
            {
                var block = entries.Blocks[from + i];
                var j = entries.Indexes[from + i];
                if ((block.Bytes[block.ValuesAt(c) + (j >> 3)] & (1 << (j & 7))) != 0)
                {
                    span[i >> 3] |= (byte)(1 << (i & 7));
                }
            }

            buffers = [validity, new ArrowBuffer(bits)];
        }
        else
        {
            var offsets = memory.Allocate((n + 1) * 4L);
            long heap = 0;
            for (var i = 0; i < n; i++)
            {
                var block = entries.Blocks[from + i];
                var j = entries.Indexes[from + i];
                heap += Offset(block, c, j + 1) - Offset(block, c, j);
            }

            var data = memory.Allocate(heap);
            var position = 0;
            ForRuns(entries, from, to, (block, first, count, at) =>
            {
                var start = Offset(block, c, first);
                var length = Offset(block, c, first + count) - start;
                if (length > 0)
                {
                    block.Bytes.AsSpan(block.DataAt(c) + start, length).CopyTo(data.Span[position..]);
                }

                for (var k = 1; k <= count; k++)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(offsets.Span[((at + k) * 4)..], position + Offset(block, c, first + k) - start);
                }

                position += length;
            });
            buffers = [validity, new ArrowBuffer(offsets), new ArrowBuffer(data)];
        }

        return ArrowArrayFactory.BuildArray(new ArrayData(type, n, nulls, 0, buffers));
    }

    // The validity bitmap of column c over entries [from, to): empty when nothing is null.
    private static (ArrowBuffer Bitmap, int Nulls) Validity(ViewEntries entries, int c, int from, int to, OutputBuffers memory)
    {
        var n = to - from;
        Memory<byte>? bits = null;
        var nulls = 0;
        for (var i = 0; i < n; i++)
        {
            var block = entries.Blocks[from + i];
            var v = block.ValidityAt(c);
            var j = entries.Indexes[from + i];
            if (v < 0 || (block.Bytes[v + (j >> 3)] & (1 << (j & 7))) != 0)
            {
                continue;
            }

            if (bits is null)
            {
                bits = memory.Allocate((n + 7) / 8);
                bits.Value.Span.Fill(0xFF);
            }

            bits.Value.Span[i >> 3] &= (byte)~(1 << (i & 7));
            nulls++;
        }

        return (bits is { } b ? new ArrowBuffer(b) : ArrowBuffer.Empty, nulls);
    }

    // Maximal runs of consecutive indexes in one block: (block, first index, count, position in the batch).
    private static void ForRuns(ViewEntries entries, int from, int to, Action<TraceBlock, int, int, int> run)
    {
        var i = from;
        while (i < to)
        {
            var block = entries.Blocks[i];
            var first = entries.Indexes[i];
            var end = i + 1;
            while (end < to && ReferenceEquals(entries.Blocks[end], block) && entries.Indexes[end] == first + (end - i))
            {
                end++;
            }

            run(block, first, end - i, i - from);
            i = end;
        }
    }

    // A bound on entry i's bytes in the Arrow output: each column's fixed width (a string's offset, a boolean as a
    // byte), its strings' lengths, and a validity bit per column, rounded up to whole bytes. With BatchOverhead it
    // bounds a batch's buffers from above, so a batch cut by it holds at most the batch bytes (design-memory-limits.md
    // §7.6).
    internal static long RowBytes(TraceBlock block, int i)
    {
        var kinds = block.Schema.KeyKinds;
        long bytes = (kinds.Length + 7) / 8;
        for (var c = 0; c < kinds.Length; c++)
        {
            bytes += kinds[c] switch
            {
                CellKind.Utf8 => 4 + (Offset(block, c, i + 1) - Offset(block, c, i)),
                CellKind.Int64 or CellKind.Float64 or CellKind.Time64 or CellKind.Timestamp => 8,
                CellKind.Decimal128 => 16,
                CellKind.Bool => 1,
                _ => 4,
            };
        }

        return bytes;
    }

    // What a batch's buffers hold beyond its rows' RowBytes: per column, a validity bitmap's last partial byte, and a
    // string column's offset past its last row.
    internal static long BatchOverhead(int columns) => 5L * columns;

    // The bytes of a batch's Arrow buffers, as built (flat columns: no children).
    internal static long BufferBytes(IArrowArray[] arrays)
    {
        long bytes = 0;
        foreach (var array in arrays)
        {
            foreach (var buffer in array.Data.Buffers)
            {
                bytes += buffer.Length;
            }
        }

        return bytes;
    }

    // A string column's int32 offset i (i = Count: its heap length).
    private static int Offset(TraceBlock block, int column, int i) =>
        BinaryPrimitives.ReadInt32LittleEndian(block.Bytes.AsSpan(block.ValuesAt(column) + (i * 4)));
}
