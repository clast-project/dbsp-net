// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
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

    public TraceBlock[] Blocks { get; } = blocks;

    public int[] Indexes { get; } = indexes;

    public int Count { get; internal set; } = count;
}

/// <summary>A batch a <see cref="ViewStream"/> built: valid until the stream's next batch, which reuses its
/// buffers and its entries.</summary>
internal sealed record ViewBatch(RecordBatch Batch, ViewEntries Entries, long Bytes);

/// <summary>
/// A stored view's full contents as Arrow batches built from its blocks, one at a time (issue #71,
/// docs/design-bounded-memory.md §3h): a block's columns already are Arrow buffers, so each output column
/// is copied from them, a run of consecutive entries at a time, and no row is decoded. Each worker's
/// entries are read in turn; a row a worker holds n times is written n times. A batch is cut at
/// <see cref="ViewArrow.BatchRows"/> rows or <see cref="ViewArrow.BatchBytes"/> of Arrow bytes, whichever
/// comes first, and its buffers and entries are reused by the next one, so a write holds one batch,
/// whatever the view's size.
/// </summary>
internal sealed class ViewStream : IDisposable
{
    private readonly Schema _schema;
    private readonly List<IEnumerator<(ITraceBlock Block, int Index, long Weight)>> _shards;
    private readonly ViewArrow.OutputBuffers _buffers;
    private readonly bool _ownsBuffers;
    private readonly int _batchRows;
    private readonly long _batchBytes;
    private readonly ViewEntries _entries;
    private int _shard;

    // An entry whose copies did not all fit the last batch: the rest start the next one.
    private TraceBlock? _carry;
    private int _carryIndex;
    private long _carryLeft;
    private long _carryBytes;

    private ViewStream(
        Schema schema, List<IEnumerator<(ITraceBlock Block, int Index, long Weight)>> shards,
        ViewArrow.OutputBuffers? buffers, int batchRows, long batchBytes)
    {
        _schema = schema;
        _shards = shards;
        _ownsBuffers = buffers is null;
        _buffers = buffers ?? new ViewArrow.OutputBuffers(ViewArrow.Native);
        _batchRows = batchRows;
        _batchBytes = batchBytes;
        _entries = new ViewEntries(new TraceBlock[batchRows], new int[batchRows], 0);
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
        var enumerators = new List<IEnumerator<(ITraceBlock Block, int Index, long Weight)>>(shards.Count);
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

    /// <summary>Set when the view turned out not to be readable this way: a row's count is negative on some
    /// worker (the workers' integrals must then be summed, which takes rows), or a block is not an in-memory
    /// body of the expected layout. Batches built before it may have been written: the caller abandons them
    /// and writes by rows.</summary>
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

        _buffers.NextBatch();
        var blocks = _entries.Blocks;
        var indexes = _entries.Indexes;
        var n = 0;
        long bytes = 0;
        while (n < _batchRows && (n == 0 || bytes < _batchBytes))
        {
            if (_carryLeft == 0 && !Advance())
            {
                if (Refused)
                {
                    return null;
                }

                break;
            }

            // As many copies of the entry as fit the batch's rows and bytes (at least one).
            var take = Math.Min(_carryLeft, _batchRows - n);
            if (_carryBytes > 0)
            {
                take = Math.Max(1, Math.Min(take, (long)Math.Ceiling((_batchBytes - bytes) / (double)_carryBytes)));
            }

            for (var k = 0; k < take; k++)
            {
                blocks[n] = _carry!;
                indexes[n] = _carryIndex;
                n++;
            }

            bytes += take * _carryBytes;
            _carryLeft -= take;
        }

        if (n == 0)
        {
            return null;
        }

        _entries.Count = n;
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
        return new ViewBatch(new RecordBatch(_schema, arrays, n), _entries, bytes);
    }

    // The next entry with a positive count into the carry; false at the end, or with Refused set.
    private bool Advance()
    {
        while (_shard < _shards.Count)
        {
            var shard = _shards[_shard];
            if (!shard.MoveNext())
            {
                _shard++;
                continue;
            }

            var (block, index, weight) = shard.Current;
            if (weight < 0 || block is not TraceBlock body || body.Schema.KeyKinds.Length != _schema.FieldsList.Count || body.Schema.ValueKinds.Length != 0)
            {
                Refused = true;
                return false;
            }

            (_carry, _carryIndex, _carryLeft, _carryBytes) = (body, index, weight, ViewArrow.RowBytes(body, index));
            return true;
        }

        return false;
    }

    /// <summary>Frees the stream's own buffers (native ones at once) and its readers.</summary>
    public void Dispose()
    {
        foreach (var e in _shards)
        {
            e.Dispose();
        }

        _carry = null;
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

    /// <summary>The most Arrow bytes in one output batch (each column's fixed width, strings' bytes; validity
    /// left out): wide rows cut a batch before <see cref="BatchRows"/> does.</summary>
    internal const long BatchBytes = 64L << 20;

    private static readonly AsyncLocal<(int Rows, long Bytes)?> BatchOverride = new();

    internal static int BatchRowsNow => BatchOverride.Value?.Rows ?? BatchRows;

    internal static long BatchBytesNow => BatchOverride.Value?.Bytes ?? BatchBytes;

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

    private static readonly bool HeapLimit = Core.Configuration.CgroupMemory.HeapHardLimitSet();

    private static readonly AsyncLocal<bool?> NativeOverride = new();

    /// <summary>
    /// Whether one view's output, of an estimated <paramref name="estimateBytes"/> (its resident-bytes
    /// estimate, docs/design-memory-limits.md D4), is built native (D2). As <see cref="Native"/>, except that
    /// inside a cgroup with a memory limit the automatic choice is native only when the estimate times
    /// <c>DBSPNET_OUTPUT_NATIVE_FACTOR</c>, plus <c>DBSPNET_OUTPUT_NATIVE_HEADROOM_MIB</c>, fits the cgroup's
    /// free room now; otherwise managed, where a view that does not fit is a managed out-of-memory (a clean
    /// budget error) rather than a kernel kill. An explicit on or off is not second-guessed.
    /// </summary>
    internal static bool NativeFor(long estimateBytes)
    {
        var settings = Core.Configuration.DbspNetSettings.Current;
        return NativeFor(
            estimateBytes, NativeOverride.Value ?? settings.OutputNative, HeapLimitOverride.Value ?? HeapLimit, Core.Configuration.CgroupMemory.Directory,
            settings.OutputNativeFactor, settings.OutputNativeHeadroomMib << 20);
    }

    /// <summary><see cref="NativeFor(long)"/> with its inputs given (tests).</summary>
    internal static bool NativeFor(long estimateBytes, bool? forced, bool heapLimit, string? cgroup, double factor, long headroomBytes)
    {
        if (forced is { } choice)
        {
            return choice;
        }

        if (!heapLimit)
        {
            return false;
        }

        return Core.Configuration.CgroupMemory.NativeFits(cgroup, estimateBytes, factor, headroomBytes) ?? true;
    }

    private static readonly AsyncLocal<bool?> HeapLimitOverride = new();

    /// <summary>Whether a heap hard limit is set, as <see cref="NativeFor(long)"/> sees it, in the current async
    /// context until disposed (tests: the runtime's own setting cannot change in process).</summary>
    internal static IDisposable UseHeapLimit(bool set)
    {
        var previous = HeapLimitOverride.Value;
        HeapLimitOverride.Value = set;
        return new Restore(() => HeapLimitOverride.Value = previous);
    }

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
        private readonly List<byte[]> _arrays = [];
        private readonly List<System.Buffers.IMemoryOwner<byte>> _owners = [];
        private int _next;

        public OutputBuffers(bool native) => _native = native;

        /// <summary>Whether the buffers are native.</summary>
        public bool IsNative => _native;

        /// <summary>The managed bytes held for reuse (tests).</summary>
        internal long HeldBytes => _arrays.Sum(a => (long)a.Length);

        /// <summary>Starts a batch: the last batch's buffers are reused (managed) or freed (native).</summary>
        public void NextBatch()
        {
            _next = 0;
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

            // The buffers come in the same order every batch (column by column), so slot i is the same buffer of
            // the same column each time, and grows to that buffer's largest size.
            if (_next == _arrays.Count)
            {
                _arrays.Add(new byte[length]);
            }
            else if (_arrays[_next].Length < length)
            {
                _arrays[_next] = new byte[length];
            }

            var memory = _arrays[_next++].AsMemory(0, checked((int)length));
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
            _arrays.Clear();
            _next = 0;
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

    // Entry i's bytes in the Arrow output: each column's fixed width (a string's offset, a boolean as a byte),
    // plus its strings' lengths. Validity bits are left out.
    internal static long RowBytes(TraceBlock block, int i)
    {
        long bytes = 0;
        var kinds = block.Schema.KeyKinds;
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

    // A string column's int32 offset i (i = Count: its heap length).
    private static int Offset(TraceBlock block, int column, int i) =>
        BinaryPrimitives.ReadInt32LittleEndian(block.Bytes.AsSpan(block.ValuesAt(column) + (i * 4)));
}
