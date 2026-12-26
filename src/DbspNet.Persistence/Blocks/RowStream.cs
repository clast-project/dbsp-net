// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.TypeSystem;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Persistence.Blocks;

/// <summary>One batch of a <see cref="RowStream"/>: its Arrow, its rows (one per copy, in the batch's order), and
/// the bytes its buffers hold. The batch's buffers and the row list are reused by the next batch.</summary>
internal sealed record RowBatch(RecordBatch Batch, IReadOnlyList<object> Rows, long Bytes);

/// <summary>
/// A view's full contents as Arrow batches built from its rows, one batch at a time (issue #71,
/// docs/design-memory-limits.md §7.7): the write by rows, for a view that cannot be read from its blocks, or a sink
/// that takes rows as keys. Each batch's cells are written into the write's managed <see cref="ViewArrow.OutputBuffers"/>,
/// reused batch after batch, so a write holds one batch's rows and Arrow, whatever the view's size. A row of count n
/// is n rows, which may span batches. A batch is cut at <see cref="ViewArrow.RowBatchRows"/> rows (it also holds its
/// decoded rows, several times its Arrow bytes) or <see cref="ViewArrow.BatchBytes"/> of Arrow bytes, whichever
/// comes first; only a row larger than the byte limit makes a larger batch, of that one row.
/// </summary>
/// <remarks>
/// Several sources (a parallel program's workers) are merged in row-hash order, the order a blocked view enumerates
/// its rows and a blocked output row index stores them, so consecutive batches cover ascending hash ranges and the
/// index concatenates their runs. When every source enumerates in hash order (each worker's blocked view read from
/// its runs), the rows of one hash are adjacent across the sources and equal ones are summed there, so a worker's
/// negative count meets the other workers' counts for the same row (issue #150: routine under signed inputs, where a
/// row and a never-inserted retraction that differ only in a dropped column sit on different workers). A row whose
/// sum is not positive is dropped, as from a single source (a view never holds one; the whole-view writes dropped it
/// too). Sources in another order are merged without summing (with no negative count, each worker's rows written as
/// they are make the same multiset), and a negative count refuses the stream, since another worker's count may
/// cancel it.
/// </remarks>
internal sealed class RowStream : IDisposable
{
    private readonly SqlSchema _sql;
    private readonly Schema _arrow;
    private readonly List<IEnumerator<KeyValuePair<StructuralRow, Z64>>> _sources;
    private readonly ViewArrow.OutputBuffers _buffers;
    private readonly bool _ownsBuffers;
    private readonly int _batchRows;
    private readonly long _batchBytes;
    private readonly List<object> _rows = [];

    // Whether every source enumerates in hash order, so equal rows across the sources are summed.
    private readonly bool _hashOrdered;

    // A hash group's rows that several sources hold, summed, waiting to be taken in turn; reused group to group.
    private readonly List<(StructuralRow Row, Int128 Weight)> _group = [];
    private readonly Dictionary<StructuralRow, int> _groupAt = [];
    private int _groupNext;

    // The sources whose next row is waiting, by that row's hash (ties by source): a merge in hash order.
    private readonly PriorityQueue<int, ulong> _heads = new();
    private bool _started;

    // A row whose copies did not all fit the last batch: the rest start the next one.
    private StructuralRow? _carry;
    private long _carryLeft;
    private long _carryBytes;

    private RowStream(
        SqlSchema sql, Schema arrow, List<IEnumerator<KeyValuePair<StructuralRow, Z64>>> sources,
        ViewArrow.OutputBuffers? buffers, int batchRows, long batchBytes, bool hashOrdered)
    {
        _sql = sql;
        _hashOrdered = hashOrdered;
        _arrow = arrow;
        _sources = sources;
        _ownsBuffers = buffers is null;
        _buffers = buffers ?? new ViewArrow.OutputBuffers(ViewArrow.Native);
        _batchRows = batchRows;
        _batchBytes = batchBytes;
    }

    /// <summary>A stream over <paramref name="sources"/>' rows (one per worker, or one for the whole view).</summary>
    /// <param name="buffers">The buffers to build into, reused across batches; null: the stream's own.</param>
    /// <param name="hashOrdered">Whether every source enumerates its rows in ascending hash order, each row once:
    /// equal rows across the sources are then summed rather than refused on a negative count.</param>
    public static RowStream Open(
        SqlSchema sql, Schema arrow, IReadOnlyList<IEnumerable<KeyValuePair<StructuralRow, Z64>>> sources,
        ViewArrow.OutputBuffers? buffers = null, int batchRows = 0, long batchBytes = 0, bool hashOrdered = false)
    {
        ArgumentNullException.ThrowIfNull(sql);
        ArgumentNullException.ThrowIfNull(arrow);
        ArgumentNullException.ThrowIfNull(sources);
        return new RowStream(
            sql, arrow, [.. sources.Select(s => s.GetEnumerator())], buffers,
            batchRows > 0 ? batchRows : ViewArrow.RowBatchRowsNow,
            batchBytes > 0 ? batchBytes : ViewArrow.BatchBytesNow,
            hashOrdered);
    }

    /// <summary>Set when a merged stream of sources not in hash order found a negative count (the workers' rows must
    /// then be summed), or a summed count past a long, either way. Batches built before it may have been written: the caller
    /// abandons them and writes the view whole.</summary>
    public bool Refused { get; private set; }

    /// <summary>The batches built so far.</summary>
    public int Batches { get; private set; }

    /// <summary>The rows built so far.</summary>
    public long Rows { get; private set; }

    /// <summary>The next batch, or null at the end or when <see cref="Refused"/>. The batch before it must no longer
    /// be read: its buffers and row list are reused.</summary>
    public RowBatch? Next()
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

        // The last batch's rows go before this one's are read, so a write holds one batch of them.
        _rows.Clear();
        _buffers.NextBatch();
        var columns = _sql.Count;
        long bytes = ViewArrow.BatchOverhead(columns);
        while (_rows.Count < _batchRows)
        {
            if (_carryLeft == 0 && !Advance())
            {
                if (Refused)
                {
                    return null;
                }

                break;
            }

            var take = Math.Min(_carryLeft, _batchRows - _rows.Count);
            var fits = (_batchBytes - bytes) / _carryBytes;
            if (fits <= 0)
            {
                if (_rows.Count > 0)
                {
                    break;
                }

                fits = 1;
            }

            take = Math.Min(take, fits);
            for (var k = 0; k < take; k++)
            {
                _rows.Add(_carry!);
            }

            bytes += take * _carryBytes;
            _carryLeft -= take;
        }

        if (_rows.Count == 0)
        {
            return null;
        }

        var arrays = new IArrowArray[columns];
        for (var c = 0; c < columns; c++)
        {
            arrays[c] = RowArrow.Column(_sql[c].Type, _arrow.FieldsList[c].DataType, _rows, c, _buffers);
        }

        Batches++;
        Rows += _rows.Count;
        return new RowBatch(new RecordBatch(_arrow, arrays, _rows.Count), _rows, ViewArrow.BufferBytes(arrays));
    }

    // The next row with a positive count, over all sources in hash order, into the carry; false at the end, or with
    // Refused set.
    private bool Advance()
    {
        if (!_started)
        {
            _started = true;
            for (var s = 0; s < _sources.Count; s++)
            {
                Push(s);
            }
        }

        while (true)
        {
            if (_groupNext < _group.Count)
            {
                var (summed, total) = _group[_groupNext++];

                // A sum past a long either way refuses before one not positive is dropped: the whole write's sum
                // (ZSetBuilder) rejects it too, so a streamed write must not commit without it.
                if (total > long.MaxValue || total < long.MinValue)
                {
                    Refused = true;
                    return false;
                }

                if (total <= 0)
                {
                    continue;
                }

                (_carry, _carryLeft, _carryBytes) = (summed, (long)total, RowArrow.RowBytes(_sql, summed));
                return true;
            }

            if (!_heads.TryDequeue(out var source, out var priority))
            {
                _carry = null;
                return false;
            }

            var (row, weight) = _sources[source].Current;
            Push(source);

            // Rows of this hash from other sources (or a colliding row from this one) are adjacent: sum the equal ones.
            if (_hashOrdered && _heads.TryPeek(out _, out var next) && next >> 32 == priority >> 32)
            {
                Gather(row, weight, priority >> 32);
                continue;
            }

            if (weight.Value < 0 && _sources.Count > 1 && !_hashOrdered)
            {
                Refused = true;
                return false;
            }

            if (weight.Value <= 0)
            {
                continue;
            }

            (_carry, _carryLeft, _carryBytes) = (row, weight.Value, RowArrow.RowBytes(_sql, row));
            return true;
        }
    }

    // Every queued row of the hash (the first already taken), equal rows summed into the group, found by a lookup: a
    // hash many rows collide on costs one pass, not one per pair. A source holds each row once, so equal rows come
    // from different sources. The group holds the rows of one hash, as each worker's own stream does.
    private void Gather(StructuralRow first, Z64 weight, ulong hash)
    {
        _group.Clear();
        _groupAt.Clear();
        _groupNext = 0;
        Add(first, weight);
        while (_heads.TryPeek(out _, out var next) && next >> 32 == hash)
        {
            var source = _heads.Dequeue();
            var (row, w) = _sources[source].Current;
            Push(source);
            Add(row, w);
        }

        void Add(StructuralRow row, Z64 w)
        {
            if (_groupAt.TryGetValue(row, out var i))
            {
                _group[i] = (_group[i].Row, _group[i].Weight + w.Value);
                return;
            }

            _groupAt[row] = _group.Count;
            _group.Add((row, w.Value));
        }
    }

    // The source's next row, if any, queued by its hash. The row taken from it before stays in the carry.
    private void Push(int source)
    {
        if (_sources[source].MoveNext())
        {
            var row = _sources[source].Current.Key;
            _heads.Enqueue(source, ((ulong)(uint)row.GetHashCode() << 32) | (uint)source);
        }
    }

    /// <summary>Frees the stream's own buffers (native ones at once) and its readers.</summary>
    public void Dispose()
    {
        foreach (var e in _sources)
        {
            e.Dispose();
        }

        _carry = null;
        _rows.Clear();
        _group.Clear();
        _groupAt.Clear();
        if (_ownsBuffers)
        {
            _buffers.Dispose();
        }
    }
}

/// <summary>A batch's Arrow columns written from its rows' cells into <see cref="ViewArrow.OutputBuffers"/>
/// (issue #71): the managed counterpart of <c>ArrowColumns.Build</c>, whose builders copy into native memory.</summary>
internal static class RowArrow
{
    /// <summary>A bound on <paramref name="row"/>'s bytes in the Arrow output: each column's fixed width (a string's
    /// offset, a boolean as a byte), its strings' lengths, and a validity bit per column, rounded up to whole bytes.
    /// With <see cref="ViewArrow.BatchOverhead"/> it bounds a batch's buffers from above, as
    /// <see cref="ViewArrow.RowBytes"/> does for a block's entry.</summary>
    internal static long RowBytes(SqlSchema schema, StructuralRow row)
    {
        long bytes = (schema.Count + 7) / 8;
        for (var c = 0; c < schema.Count; c++)
        {
            bytes += schema[c].Type switch
            {
                SqlVarcharType => 4 + (row[c] is Utf8String s ? s.Span.Length : 0),
                SqlBigintType or SqlDoubleType or SqlTimeType or SqlTimestampType => 8,
                SqlDecimalType => 16,
                SqlBooleanType => 1,
                _ => 4,
            };
        }

        return bytes;
    }

    /// <summary>Column <paramref name="c"/> of <paramref name="rows"/> (each a <see cref="StructuralRow"/>) as an
    /// Arrow array of <paramref name="arrowType"/>, its buffers taken from <paramref name="memory"/>.</summary>
    internal static IArrowArray Column(SqlType type, IArrowType arrowType, List<object> rows, int c, ViewArrow.OutputBuffers memory)
    {
        var n = rows.Count;
        var (validity, nulls) = Validity(rows, c, memory);
        ArrowBuffer[] buffers;
        switch (type)
        {
            case SqlVarcharType:
            {
                var offsets = memory.Allocate((n + 1) * 4L);
                long heap = 0;
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is Utf8String s)
                    {
                        heap += s.Span.Length;
                    }
                }

                var data = memory.Allocate(heap);
                var position = 0;
                var o = offsets.Span;
                var d = data.Span;
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is Utf8String s)
                    {
                        s.Span.CopyTo(d[position..]);
                        position += s.Span.Length;
                    }

                    BinaryPrimitives.WriteInt32LittleEndian(o[((i + 1) * 4)..], position);
                }

                buffers = [validity, new ArrowBuffer(offsets), new ArrowBuffer(data)];
                break;
            }

            case SqlBooleanType:
            {
                var bits = memory.Allocate((n + 7) / 8);
                var span = bits.Span;
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is true)
                    {
                        span[i >> 3] |= (byte)(1 << (i & 7));
                    }
                }

                buffers = [validity, new ArrowBuffer(bits)];
                break;
            }

            default:
                buffers = [validity, new ArrowBuffer(Fixed(type, rows, c, memory))];
                break;
        }

        return ArrowArrayFactory.BuildArray(new ArrayData(arrowType, n, nulls, 0, buffers));
    }

    // A fixed-width column's values; a null's slot stays zero.
    private static Memory<byte> Fixed(SqlType type, List<object> rows, int c, ViewArrow.OutputBuffers memory)
    {
        var n = rows.Count;
        switch (type)
        {
            case SqlIntegerType:
            {
                var values = memory.Allocate(n * 4L);
                var span = MemoryMarshal.Cast<byte, int>(values.Span);
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is { } v)
                    {
                        span[i] = (int)v;
                    }
                }

                return values;
            }

            case SqlBigintType:
            {
                var values = memory.Allocate(n * 8L);
                var span = MemoryMarshal.Cast<byte, long>(values.Span);
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is { } v)
                    {
                        span[i] = (long)v;
                    }
                }

                return values;
            }

            case SqlRealType:
            {
                var values = memory.Allocate(n * 4L);
                var span = MemoryMarshal.Cast<byte, float>(values.Span);
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is { } v)
                    {
                        span[i] = (float)v;
                    }
                }

                return values;
            }

            case SqlDoubleType:
            {
                var values = memory.Allocate(n * 8L);
                var span = MemoryMarshal.Cast<byte, double>(values.Span);
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is { } v)
                    {
                        span[i] = (double)v;
                    }
                }

                return values;
            }

            case SqlDateType:
            {
                var values = memory.Allocate(n * 4L);
                var span = MemoryMarshal.Cast<byte, int>(values.Span);
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is { } v)
                    {
                        span[i] = ((Date32)v).Days;
                    }
                }

                return values;
            }

            case SqlTimeType:
            {
                var values = memory.Allocate(n * 8L);
                var span = MemoryMarshal.Cast<byte, long>(values.Span);
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is { } v)
                    {
                        span[i] = ((Time64)v).Microseconds;
                    }
                }

                return values;
            }

            case SqlTimestampType:
            {
                var values = memory.Allocate(n * 8L);
                var span = MemoryMarshal.Cast<byte, long>(values.Span);
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is { } v)
                    {
                        span[i] = ((Timestamp)v).Microseconds;
                    }
                }

                return values;
            }

            case SqlDecimalType:
            {
                // The mantissa's 16 bytes, little-endian, as Arrow's Decimal128 lays them out.
                var values = memory.Allocate(n * 16L);
                var span = values.Span;
                for (var i = 0; i < n; i++)
                {
                    if (Cell(rows, i, c) is { } v)
                    {
                        var mantissa = ((Decimal128)v).Mantissa;
                        MemoryMarshal.AsBytes(MemoryMarshal.CreateReadOnlySpan(ref mantissa, 1)).CopyTo(span[(i * 16)..]);
                    }
                }

                return values;
            }

            default:
                throw new NotSupportedException($"no Arrow column for {type.Display}");
        }
    }

    // The validity bitmap of column c: empty when nothing is null.
    private static (ArrowBuffer Bitmap, int Nulls) Validity(List<object> rows, int c, ViewArrow.OutputBuffers memory)
    {
        var n = rows.Count;
        Memory<byte>? bits = null;
        var nulls = 0;
        for (var i = 0; i < n; i++)
        {
            if (Cell(rows, i, c) is not null)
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

    private static object? Cell(List<object> rows, int i, int c) => ((StructuralRow)rows[i])[c];
}
