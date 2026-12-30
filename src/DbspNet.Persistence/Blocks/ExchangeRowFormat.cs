// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Text;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.IO;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Persistence.Blocks;

/// <summary>
/// An exchange's rows as trace blocks (docs/design-distributed.md, D3): the row's columns, <c>__weight</c> and
/// <c>__hash</c>, as a Z-set's run holds them, but in the order they were sent, not by hash. No schema message goes with
/// them: both ends compiled it.
/// </summary>
/// <remarks>
/// <b>Reading trusts nothing.</b> A block's layout follows from the schema, the row count, and each column's NULL count and
/// string bytes (<see cref="BlockWriter.BlockLayout"/>). So the reader takes only those from the header, lays the block out
/// again, and requires the header it was sent to be that one, byte for byte. What a checksum cannot promise (that the writer
/// was right) is checked too: NULL counts, string offsets and padding.
/// </remarks>
internal sealed class ExchangeRowFormat : IExchangeRowFormat
{
    private readonly BlockSchema _schema;

    // Each decimal column's scale; 0 for any other.
    private readonly int[] _scales;

    private ExchangeRowFormat(BlockSchema blocks, Schema schema)
    {
        _schema = blocks;
        _scales = [.. Enumerable.Range(0, schema.Count).Select(c => schema[c].Type is SqlDecimalType d ? d.Scale : 0)];
        Fingerprint = ContentChecksum.Of(Encoding.UTF8.GetBytes(blocks.Id));
    }

    /// <summary>The format for rows of <paramref name="schema"/>, or null when a column's type has no block
    /// encoding.</summary>
    public static ExchangeRowFormat? TryCreate(Schema schema) =>
        BlockSchema.TryCreate(schema, Schema.Empty) is { } blocks ? new ExchangeRowFormat(blocks, schema) : null;

    /// <summary>What the compiler attaches to a stream of <paramref name="schema"/>'s rows: the format, or the first column
    /// without one.</summary>
    public static ExchangeRows Of(Schema schema)
    {
        if (TryCreate(schema) is { } format)
        {
            return new ExchangeRows(format);
        }

        for (var c = 0; c < schema.Count; c++)
        {
            if (TryCreate(new Schema([schema[c]])) is null)
            {
                var type = schema[c].Type is SqlNullType ? "an untyped NULL" : schema[c].Type.Name;
                return new ExchangeRows(null, $"column {c} \"{schema[c].Name}\" is {type}, which has no block encoding");
            }
        }

        throw new InvalidOperationException("a schema has no block encoding, but each of its columns has one");
    }

    public ulong Fingerprint { get; }

    public string Description =>
        _scales.Any(static s => s != 0) ? $"{_schema.Id}, decimal scales {string.Join(",", _scales)}" : _schema.Id;

    // A decimal cell holds a mantissa and not its scale, so two scales are two values. Two precisions are not.
    public bool SameLayout(IExchangeRowFormat other) =>
        other is ExchangeRowFormat f && _schema.SameLayout(f._schema) && _scales.AsSpan().SequenceEqual(f._scales);

    public ITraceBlockFormat Blocks => _schema;

    public int MinRowBytes => sizeof(long) + sizeof(int); // its weight and hash

    public int RowBytes(StructuralRow row) => _schema.EntryBytes(row, EmptyRow);

    private static readonly StructuralRow EmptyRow = new();

    public void Write(StructuralRow[] rows, long[] weights, int[] hashes, int count, IBufferWriter<byte> output)
    {
        for (var i = 0; i < count; i++)
        {
            // A wider row would lose its last cells without a word.
            if (rows[i].Count != _schema.WeightColumn)
            {
                throw new InvalidOperationException($"a row of {rows[i].Count} columns, where its exchange was given {_schema.WeightColumn}");
            }
        }

        var layout = BlockWriter.Measure(_schema, rows, [], count);
        var length = checked((int)layout.Length);
        BlockWriter.WriteTo(output.GetSpan(length)[..length], _schema, layout, rows, [], weights, hashes);
        output.Advance(length);
    }

    public void Read(ReadOnlyMemory<byte> block, StructuralRow[] rows, long[] weights, int count)
    {
        // Read in place where it is an array, as every frame is.
        if (!MemoryMarshal.TryGetArray(block, out var bytes))
        {
            bytes = block.ToArray();
        }

        var body = Open(bytes, count);
        for (var i = 0; i < count; i++)
        {
            rows[i] = body.KeyWithStoredHash(i);
            weights[i] = body.Weight(i);
        }
    }

    // The block in bytes, checked, as a reader over that array.
    private TraceBlock Open(ArraySegment<byte> bytes, int count)
    {
        var message = bytes.AsSpan();
        var columns = _schema.HashColumn + 1;
        var strings = 0;
        for (var c = 0; c < columns; c++)
        {
            strings += BlockWriter.KindOf(_schema, c) == CellKind.Utf8 ? 1 : 0;
        }

        // Where the header keeps the NULL counts and buffer lengths depends on the schema alone.
        var head = BlockWriter.HeadBytes(columns, (2 * columns) + strings);
        if (message.Length < head)
        {
            throw new InvalidDataException($"a block of {message.Length} bytes is shorter than its header");
        }

        var nulls = new int[columns];
        var heap = new long[columns];
        var buffer = 0;
        for (var c = 0; c < columns; c++)
        {
            var n = BlockWriter.NullCount(message, c);
            if (n < 0 || n > (c < _schema.WeightColumn ? count : 0))
            {
                throw new InvalidDataException($"column {c} counts {n} NULLs in {count} rows");
            }

            nulls[c] = (int)n;
            buffer += 2;
            if (BlockWriter.KindOf(_schema, c) == CellKind.Utf8)
            {
                heap[c] = BlockWriter.BufferLength(message, columns, buffer++);
                if (heap[c] < 0 || heap[c] > message.Length)
                {
                    throw new InvalidDataException($"column {c} counts {heap[c]} bytes of strings in a block of {message.Length}");
                }
            }
        }

        var layout = BlockWriter.BlockLayout.Of(_schema, count, nulls, heap);
        if (layout.Length != message.Length)
        {
            throw new InvalidDataException($"a block of {message.Length} bytes, where its rows take {layout.Length}");
        }

        var expected = ArrayPool<byte>.Shared.Rent(layout.BodyStart);
        try
        {
            var span = expected.AsSpan(0, layout.BodyStart);
            span.Clear();
            layout.WriteHead(span);
            if (!span.SequenceEqual(message[..layout.BodyStart]))
            {
                throw new InvalidDataException("a block's header does not describe its rows");
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(expected);
        }

        CheckBody(message[layout.BodyStart..], layout);
        layout.Rebase(bytes.Offset + layout.BodyStart);
        return new TraceBlock(_schema, bytes.Array!, count, layout.Validity, layout.ValueAt, layout.DataAt);
    }

    private void CheckBody(ReadOnlySpan<byte> body, in BlockWriter.BlockLayout layout)
    {
        foreach (var (offset, length) in layout.Buffers)
        {
            if (body[(int)(offset + length)..(int)((offset + length + 7) & ~7L)].ContainsAnyExcept((byte)0))
            {
                throw new InvalidDataException("a block's padding is not empty");
            }
        }

        var n = layout.N;
        for (var c = 0; c < _schema.WeightColumn; c++)
        {
            if (layout.Validity[c] >= 0 && Ones(body.Slice(layout.Validity[c], (n + 7) / 8), n) != n - layout.Nulls[c])
            {
                throw new InvalidDataException($"column {c} does not have the {layout.Nulls[c]} NULLs it counts");
            }

            if (BlockWriter.KindOf(_schema, c) != CellKind.Utf8)
            {
                continue;
            }

            var previous = 0;
            var offsets = MemoryMarshal.Cast<byte, int>(body.Slice(layout.ValueAt[c], (n + 1) * 4));
            var ordered = offsets[0] == 0;
            foreach (var at in offsets)
            {
                ordered &= at >= previous;
                previous = at;
            }

            if (!ordered || previous != layout.Heap[c])
            {
                throw new InvalidDataException($"column {c}'s string offsets are not in order within its {layout.Heap[c]} bytes");
            }
        }
    }

    // The bits set among the first n; one past them counts as an error (−1).
    private static int Ones(ReadOnlySpan<byte> bits, int n)
    {
        var ones = 0;
        foreach (var b in bits)
        {
            ones += BitOperations.PopCount(b);
        }

        return (n & 7) != 0 && bits[^1] >> (n & 7) != 0 ? -1 : ones;
    }
}
