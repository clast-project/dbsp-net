// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit.Operators;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit;

/// <summary>
/// Turns one exchange's batches into frames and back (docs/design-distributed.md, D3), for a backend that crosses
/// processes. <see cref="LocalExchange{TBatch}"/> hands over objects and has none.
/// </summary>
/// <remarks>A codec, and each of its decoders, belongs to one worker's thread: the sender encodes inside
/// <see cref="ExchangePort{TBatch}.Send"/> and the receiver decodes inside
/// <see cref="ExchangePort{TBatch}.Receive"/>.</remarks>
internal abstract class BatchCodec<TBatch>
{
    /// <summary>Encode a batch as one or more frames, each given to <paramref name="sink"/>, which owns it from then on.
    /// The batch is only read.</summary>
    /// <param name="rows">What <see cref="ExchangePort{TBatch}.Send"/> was told.</param>
    public abstract void Encode(TBatch batch, long rows, Action<ExchangeFrame> sink);

    /// <summary>A decoder for one batch. Batches from different sources may be decoded side by side.</summary>
    public abstract BatchDecoder<TBatch> NewDecoder();
}

/// <summary>Rebuilds one batch from its frames, in order.</summary>
internal abstract class BatchDecoder<TBatch>
{
    /// <summary>Take the batch's next frame; true when it was the last. Nothing of the frame is kept, so its buffer can be
    /// reused at once. A frame that does not belong here throws <see cref="ExchangeFrameException"/>, after which the
    /// decoder is of no use.</summary>
    public abstract bool Add(ReadOnlyMemory<byte> frame);

    /// <summary>The batch, once <see cref="Add"/> has returned true, and the rows its sender counted in it.</summary>
    public abstract TBatch Finish(out long rows);
}

/// <summary>How a bucket was held by its sender. The receiver gets the same.</summary>
internal enum BucketKind : byte
{
    /// <summary>No bucket (one side of a fused join's pair).</summary>
    None = 0,
    List = 1,
    Chunked = 2,
    Set = 3,
    Grouped = 4,
}

/// <summary>One of a batch's row sections: its rows' format, and what rebuilding a bucket of them needs.</summary>
/// <param name="Rows">The rows' format.</param>
/// <param name="Parts">Buckets the receiver holds side by side: a spilled one is rebuilt with that share of the step
/// chunk, as the sender's split builds it.</param>
/// <param name="KeyOf">A grouped bucket's key, computed from the row again rather than sent.</param>
/// <param name="GroupFormat">The (key, row) layout of a spilled grouped bucket, asked for only when one arrives: the
/// compiler attaches it after the exchange is opened.</param>
internal sealed record SectionFormat(
    IExchangeRowFormat Rows, int Parts = 1, Func<StructuralRow, StructuralRow>? KeyOf = null, Func<ITraceBlockFormat?>? GroupFormat = null);

/// <summary>
/// The frames of a batch made of one or two sections of structural rows, whatever object the batch is.
/// </summary>
/// <remarks>
/// A batch is cut into frames of at most <see cref="MaxFrameRows"/> rows and about <see cref="TargetFrameBytes"/>, so a
/// large bucket is never whole as bytes, and a spilled one is written and rebuilt a frame at a time. The first frame's
/// payload starts with the batch's description: the rows its sender counted, and for each section its kind, whether it was
/// spilled, its entries, and a grouped bucket's row count. A batch with no entries is that frame alone.
/// <para>A spilled bucket's entries are sent run by run, not merged: merging narrows each row's total to a long, which can
/// overflow where the sum over every source's runs does not (#49).</para>
/// </remarks>
internal sealed class SectionCodec(string exchange, params SectionFormat[] sections)
{
    public const int MaxFrameRows = 8192;
    public const int TargetFrameBytes = 1 << 20;

    private const int SectionBytes = 24;
    private const byte Spilled = 1;

    // The rows of the frame being filled or read. Kept across batches, but never the rows in it.
    private StructuralRow[] _rows = [];
    private long[] _weights = [];
    private int[] _hashes = [];

    public string Exchange { get; } = exchange;

    private int DescriptionBytes => 8 + (SectionBytes * sections.Length);

    public void Encode(ReadOnlySpan<IReadOnlyList<KeyValuePair<StructuralRow, Z64>>?> buckets, long rows, Action<ExchangeFrame> sink)
    {
        if (buckets.Length != sections.Length)
        {
            throw new ArgumentException($"{buckets.Length} buckets for {sections.Length} sections", nameof(buckets));
        }

        using var writer = new FrameWriter();
        var description = writer.GetSpan(DescriptionBytes);
        BinaryPrimitives.WriteInt64LittleEndian(description, rows);
        long left = 0;
        for (var s = 0; s < buckets.Length; s++)
        {
            var (kind, spilled, entries) = Describe(buckets[s]);
            var d = description[(8 + (s * SectionBytes))..];
            d[0] = (byte)kind;
            d[1] = spilled ? Spilled : (byte)0;
            BinaryPrimitives.WriteInt64LittleEndian(d[8..], entries);
            BinaryPrimitives.WriteInt64LittleEndian(d[16..], buckets[s]?.Count ?? 0);
            left += entries;
        }

        writer.Advance(DescriptionBytes);
        var filling = new Filling(this, writer, sink, left);
        try
        {
            if (left == 0)
            {
                filling.Flush(0);
            }

            for (var s = 0; s < buckets.Length; s++)
            {
                switch (buckets[s])
                {
                    case null:
                        break;

                    case ExchangeBuckets.SetBucket<StructuralRow, Z64> { Set.External: BlockedRows blocked }:
                        foreach (var (row, weight) in blocked.RunEntries())
                        {
                            filling.Add(s, row, weight);
                        }

                        GC.KeepAlive(blocked); // it holds its runs' files
                        break;

                    case GroupedBucket<StructuralRow, StructuralRow, Z64> { Set.External: BlockedGroups groups }:
                        foreach (var (row, weight) in groups.RunEntries())
                        {
                            filling.Add(s, row, weight);
                        }

                        GC.KeepAlive(groups);
                        break;

                    case { } bucket:
                        foreach (var (row, weight) in bucket)
                        {
                            filling.Add(s, row, weight.Value);
                        }

                        break;
                }

                filling.Flush(s);
            }

            filling.Done();
        }
        finally
        {
            Array.Clear(_rows);
        }
    }

    private (BucketKind Kind, bool Spilled, long Entries) Describe(IReadOnlyList<KeyValuePair<StructuralRow, Z64>>? bucket) => bucket switch
    {
        null => (BucketKind.None, false, 0),
        List<KeyValuePair<StructuralRow, Z64>> list => (BucketKind.List, false, list.Count),
        ChunkedList<KeyValuePair<StructuralRow, Z64>> list => (BucketKind.Chunked, false, list.Count),
        ExchangeBuckets.SetBucket<StructuralRow, Z64> { Set.External: BlockedRows blocked } => (BucketKind.Set, true, blocked.RunEntryCount),
        ExchangeBuckets.SetBucket<StructuralRow, Z64> { Set.External: null } set => (BucketKind.Set, false, set.Count),
        GroupedBucket<StructuralRow, StructuralRow, Z64> { Set.External: BlockedGroups groups } => (BucketKind.Grouped, true, groups.RunEntryCount),
        GroupedBucket<StructuralRow, StructuralRow, Z64> { Set.External: null } grouped => (BucketKind.Grouped, false, Entries(grouped)),
        _ => throw new NotSupportedException($"exchange {Exchange}: a bucket of type {bucket.GetType().Name} has no encoding"),
    };

    private static long Entries(GroupedBucket<StructuralRow, StructuralRow, Z64> bucket)
    {
        long n = 0;
        foreach (var (_, group) in bucket.Set)
        {
            n += group.Count;
        }

        return n;
    }

    private void Reserve(int rows)
    {
        if (_rows.Length < rows)
        {
            var size = Math.Clamp(2 * _rows.Length, rows, Math.Max(rows, MaxFrameRows));
            Array.Resize(ref _rows, size);
            Array.Resize(ref _weights, size);
            Array.Resize(ref _hashes, size);
        }
    }

    // The frame being filled. The last frame is known by the entries left, which the description promised.
    private struct Filling(SectionCodec codec, FrameWriter writer, Action<ExchangeFrame> sink, long left)
    {
        private int _count;
        private long _bytes;
        private int _index;
        private long _sent;

        public void Add(int section, StructuralRow row, long weight)
        {
            if (_count == codec._rows.Length)
            {
                codec.Reserve(_count + 1);
            }

            codec._rows[_count] = row;
            codec._weights[_count] = weight;
            codec._hashes[_count] = row.GetHashCode();
            _count++;
            _bytes += codec.Section(section).Rows.RowBytes(row);
            if (_count == MaxFrameRows || _bytes >= TargetFrameBytes)
            {
                Flush(section);
            }
        }

        public void Flush(int section)
        {
            if (_count == 0 && (left > 0 || _index > 0))
            {
                return;
            }

            var format = codec.Section(section).Rows;
            if (_count > 0)
            {
                format.Write(codec._rows, codec._weights, codec._hashes, _count, writer);
            }

            left -= _count;
            sink(writer.Finish(new FrameHeader(FrameType.Batch, (byte)section, left == 0, _index, _count, _sent, format.Fingerprint)));
            _index++;
            _sent += _count;
            _count = 0;
            _bytes = 0;
        }

        public readonly void Done()
        {
            if (left != 0)
            {
                throw new InvalidOperationException($"exchange {codec.Exchange}: a bucket's count is {left} entries off what it holds");
            }
        }
    }

    private SectionFormat Section(int section) => sections[section];

    public Decoder NewDecoder() => new(this);

    /// <summary>One batch being rebuilt.</summary>
    internal sealed class Decoder(SectionCodec codec)
    {
        private readonly Rebuild[] _buckets = new Rebuild[codec.DescribedSections];
        private int _index;
        private int _section;
        private long _received;
        private long _left;
        private long _rows;
        private bool _done;
        private bool _failed;

        public bool Add(ReadOnlyMemory<byte> frame)
        {
            if (_failed)
            {
                throw new InvalidOperationException("the batch was refused already");
            }

            _failed = true;
            var header = ExchangeFrames.Open(codec.Exchange, frame, out var payload);
            if (header.Type != FrameType.Batch || _done)
            {
                throw Refused(_done ? "it comes after its batch's last" : "a batch was expected");
            }

            if (header.Index != _index || header.FirstRow != _received)
            {
                throw Refused($"frame {header.Index}, from row {header.FirstRow}, where frame {_index}, from row {_received}, was expected");
            }

            if (header.Part >= _buckets.Length || header.Part < _section)
            {
                throw Refused($"section {header.Part} is not one of the batch's, or is over");
            }

            var section = codec.Section(header.Part);
            if (header.Format != section.Rows.Fingerprint)
            {
                throw Refused("its rows are of another layout: the two ends compiled different plans");
            }

            if (_index == 0)
            {
                ReadDescription(payload.Span);
                payload = payload[codec.DescriptionBytes..];
            }

            var bucket = _buckets[header.Part];
            if (header.Rows > MaxFrameRows || header.Rows > bucket.Left || (header.Rows == 0 && (_index > 0 || _left > 0 || payload.Length > 0))
                || (long)header.Rows * section.Rows.MinRowBytes > payload.Length)
            {
                throw Refused($"{header.Rows} rows in {payload.Length} bytes, where {bucket.Left} were left to come");
            }

            if (header.Last != (_left == header.Rows))
            {
                throw Refused($"it is {(header.Last ? "" : "not ")}the last, with {_left - header.Rows} rows left to come");
            }

            if (header.Rows > 0)
            {
                Read(section, bucket, payload, header.Rows);
            }

            _section = header.Part;
            _index++;
            _received += header.Rows;
            _left -= header.Rows;
            _done = header.Last;
            _failed = false;
            return _done;
        }

        private void Read(SectionFormat section, Rebuild bucket, ReadOnlyMemory<byte> payload, int count)
        {
            codec.Reserve(count);
            try
            {
                section.Rows.Read(payload, codec._rows, codec._weights, count);
                bucket.Add(codec._rows.AsSpan(0, count), codec._weights);
            }
            catch (InvalidDataException e)
            {
                throw new ExchangeFrameException(codec.Exchange, e.Message, e);
            }
            finally
            {
                Array.Clear(codec._rows, 0, count);
            }
        }

        private void ReadDescription(ReadOnlySpan<byte> payload)
        {
            if (payload.Length < codec.DescriptionBytes)
            {
                throw Refused("it is too short to describe its batch");
            }

            _rows = BinaryPrimitives.ReadInt64LittleEndian(payload);
            for (var s = 0; s < _buckets.Length; s++)
            {
                var d = payload.Slice(8 + (s * SectionBytes), SectionBytes);
                var kind = (BucketKind)d[0];
                var entries = BinaryPrimitives.ReadInt64LittleEndian(d[8..]);
                var count = BinaryPrimitives.ReadInt64LittleEndian(d[16..]);
                var spilled = d[1] == Spilled;
                if (kind > BucketKind.Grouped || d[1] > Spilled || d[2..8].ContainsAnyExcept((byte)0) || entries is < 0 or > long.MaxValue / 4
                    || count is < 0 or > int.MaxValue
                    || (spilled && kind is not (BucketKind.Set or BucketKind.Grouped))
                    || (kind == BucketKind.None && (entries | count) != 0)
                    || (!spilled && (kind == BucketKind.Grouped ? entries > count : entries != count))) // grouping only merges rows
                {
                    throw Refused("it does not describe a batch this engine sends");
                }

                _buckets[s] = new Rebuild(codec.Exchange, codec.Section(s), kind, spilled, entries, (int)count);
                _left += entries;
            }

            if (_rows < 0)
            {
                throw Refused("its batch counts less than nothing");
            }
        }

        public IReadOnlyList<KeyValuePair<StructuralRow, Z64>>? Finish(int section, out long rows)
        {
            if (!_done)
            {
                throw new InvalidOperationException("the batch is not whole");
            }

            rows = _rows;
            return _buckets[section].Build();
        }

        private ExchangeFrameException Refused(string reason) => new(codec.Exchange, reason);
    }

    private int DescribedSections => sections.Length;

    // One bucket being rebuilt as the kind it was.
    private sealed class Rebuild
    {
        private readonly string _exchange;
        private readonly BucketKind _kind;
        private readonly bool _spilled;
        private readonly long _entries;
        private readonly int _count;
        private readonly Func<StructuralRow, StructuralRow>? _keyOf;
        private readonly List<KeyValuePair<StructuralRow, Z64>>? _list;
        private readonly ChunkedList<KeyValuePair<StructuralRow, Z64>>? _chunked;
        private readonly ZSetBuilder<StructuralRow, Z64>? _set;
        private readonly IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>? _groups;

        public Rebuild(string exchange, SectionFormat section, BucketKind kind, bool spilled, long entries, int count)
        {
            (_exchange, _kind, _spilled, _entries, _count, Left) = (exchange, kind, spilled, entries, count, entries);
            switch (kind)
            {
                case BucketKind.List:
                    _list = [];
                    break;
                case BucketKind.Chunked:
                    _chunked = new();
                    break;
                case BucketKind.Set:
                    _set = spilled ? DeltaSpill.Blocked(section.Rows.Blocks, section.Parts) : new ZSetBuilder<StructuralRow, Z64>();
                    break;
                case BucketKind.Grouped:
                    _keyOf = section.KeyOf ?? throw new ExchangeFrameException(exchange, "a grouped bucket, where rows are not grouped");
                    _groups = !spilled ? new() : DeltaSpillGroups.Blocked(
                        section.GroupFormat?.Invoke() ?? throw new ExchangeFrameException(exchange, "a spilled grouped bucket, where none has a layout"),
                        section.Parts, partial: true);
                    break;
            }
        }

        /// <summary>Entries still to come.</summary>
        public long Left { get; private set; }

        public void Add(ReadOnlySpan<StructuralRow> rows, long[] weights)
        {
            Left -= rows.Length;
            for (var i = 0; i < rows.Length; i++)
            {
                var (row, weight) = (rows[i], new Z64(weights[i]));
                switch (_kind)
                {
                    case BucketKind.List:
                        _list!.Add(new(row, weight));
                        break;
                    case BucketKind.Chunked:
                        _chunked!.Add(new(row, weight));
                        break;
                    case BucketKind.Set:
                        _set!.Add(row, weight);
                        break;
                    default:
                        _groups!.Add(_keyOf!(row), row, weight);
                        break;
                }
            }
        }

        public IReadOnlyList<KeyValuePair<StructuralRow, Z64>>? Build()
        {
            try
            {
                return BuildCore();
            }
            catch (OverflowException e)
            {
                // A repeated row's weights, which no managed bucket sends. A spilled bucket's runs may, and its builder takes
                // any sum of them.
                throw new ExchangeFrameException(_exchange, "a repeated row's weights sum past what a weight holds", e);
            }
        }

        private IReadOnlyList<KeyValuePair<StructuralRow, Z64>>? BuildCore()
        {
            switch (_kind)
            {
                case BucketKind.None:
                    return null;
                case BucketKind.List:
                    return _list;
                case BucketKind.Chunked:
                    return _chunked;
                case BucketKind.Set:
                    var set = _set!.Build();
                    return _spilled || set.Count == _entries ? new ExchangeBuckets.SetBucket<StructuralRow, Z64>(set)
                        : throw new ExchangeFrameException(_exchange, $"a set of {_entries} rows holds {set.Count} different ones");
                default:
                    var grouped = new GroupedBucket<StructuralRow, StructuralRow, Z64>(_groups!.Build(), _count);
                    var held = _spilled ? _entries : Entries(grouped);
                    return held == _entries ? grouped
                        : throw new ExchangeFrameException(_exchange, $"a grouped set of {_entries} rows holds {held} different ones");
            }
        }
    }
}

/// <summary>The codec of every exchange whose batch is a bucket of rows with weights: a list, a set, or a grouped
/// set.</summary>
internal sealed class BucketCodec(string exchange, SectionFormat section) : BatchCodec<IReadOnlyList<KeyValuePair<StructuralRow, Z64>>>
{
    private readonly SectionCodec _codec = new(exchange, section);

    public override void Encode(IReadOnlyList<KeyValuePair<StructuralRow, Z64>> batch, long rows, Action<ExchangeFrame> sink) =>
        _codec.Encode([batch], rows, sink);

    public override BatchDecoder<IReadOnlyList<KeyValuePair<StructuralRow, Z64>>> NewDecoder() => new Decoder(_codec);

    private sealed class Decoder(SectionCodec codec) : BatchDecoder<IReadOnlyList<KeyValuePair<StructuralRow, Z64>>>
    {
        private readonly SectionCodec.Decoder _decoder = codec.NewDecoder();

        public override bool Add(ReadOnlyMemory<byte> frame) => _decoder.Add(frame);

        public override IReadOnlyList<KeyValuePair<StructuralRow, Z64>> Finish(out long rows) =>
            _decoder.Finish(0, out rows) ?? throw new ExchangeFrameException(codec.Exchange, "a batch without a bucket");
    }
}

/// <summary>The codec of a fused join exchange: both sides' buckets, either of which may be missing.</summary>
internal sealed class DualBucketCodec(string exchange, SectionFormat left, SectionFormat right)
    : BatchCodec<ExchangeIndexJoinOp<StructuralRow, StructuralRow, StructuralRow, Z64>.DualBucket>
{
    private readonly SectionCodec _codec = new(exchange, left, right);

    public override void Encode(
        ExchangeIndexJoinOp<StructuralRow, StructuralRow, StructuralRow, Z64>.DualBucket batch, long rows, Action<ExchangeFrame> sink) =>
        _codec.Encode([batch.Left, batch.Right], rows, sink);

    public override BatchDecoder<ExchangeIndexJoinOp<StructuralRow, StructuralRow, StructuralRow, Z64>.DualBucket> NewDecoder() =>
        new Decoder(_codec);

    private sealed class Decoder(SectionCodec codec) : BatchDecoder<ExchangeIndexJoinOp<StructuralRow, StructuralRow, StructuralRow, Z64>.DualBucket>
    {
        private readonly SectionCodec.Decoder _decoder = codec.NewDecoder();

        public override bool Add(ReadOnlyMemory<byte> frame) => _decoder.Add(frame);

        public override ExchangeIndexJoinOp<StructuralRow, StructuralRow, StructuralRow, Z64>.DualBucket Finish(out long rows) =>
            new(_decoder.Finish(0, out rows), _decoder.Finish(1, out _));
    }
}

/// <summary>The codec of an exchange whose batch is a <see cref="List{T}"/> of rows with weights (a range rank's routed
/// rows).</summary>
internal sealed class WeightedRowsCodec(string exchange, IExchangeRowFormat format) : BatchCodec<List<KeyValuePair<StructuralRow, Z64>>>
{
    private readonly SectionCodec _codec = new(exchange, new SectionFormat(format));

    public override void Encode(List<KeyValuePair<StructuralRow, Z64>> batch, long rows, Action<ExchangeFrame> sink) =>
        _codec.Encode([batch], rows, sink);

    public override BatchDecoder<List<KeyValuePair<StructuralRow, Z64>>> NewDecoder() => new Decoder(_codec);

    private sealed class Decoder(SectionCodec codec) : BatchDecoder<List<KeyValuePair<StructuralRow, Z64>>>
    {
        private readonly SectionCodec.Decoder _decoder = codec.NewDecoder();

        public override bool Add(ReadOnlyMemory<byte> frame) => _decoder.Add(frame);

        public override List<KeyValuePair<StructuralRow, Z64>> Finish(out long rows) =>
            _decoder.Finish(0, out rows) as List<KeyValuePair<StructuralRow, Z64>>
            ?? throw new ExchangeFrameException(codec.Exchange, "a batch that is not a list of rows");
    }
}

/// <summary>The codec of an exchange whose batch is a list of rows alone (a range rank's sample): each goes with
/// weight 1.</summary>
internal sealed class RowsCodec(string exchange, IExchangeRowFormat format) : BatchCodec<List<StructuralRow>>
{
    private readonly WeightedRowsCodec _codec = new(exchange, format);

    public override void Encode(List<StructuralRow> batch, long rows, Action<ExchangeFrame> sink)
    {
        var weighted = new List<KeyValuePair<StructuralRow, Z64>>(batch.Count);
        foreach (var row in batch)
        {
            weighted.Add(new(row, Z64.One));
        }

        _codec.Encode(weighted, rows, sink);
    }

    public override BatchDecoder<List<StructuralRow>> NewDecoder() => new Decoder(exchange, _codec.NewDecoder());

    private sealed class Decoder(string exchange, BatchDecoder<List<KeyValuePair<StructuralRow, Z64>>> decoder) : BatchDecoder<List<StructuralRow>>
    {
        public override bool Add(ReadOnlyMemory<byte> frame) => decoder.Add(frame);

        public override List<StructuralRow> Finish(out long rows)
        {
            var weighted = decoder.Finish(out rows);
            var plain = new List<StructuralRow>(weighted.Count);
            foreach (var (row, weight) in weighted)
            {
                plain.Add(weight.Value == 1 ? row : throw new ExchangeFrameException(exchange, "a weight where rows have none"));
            }

            return plain;
        }
    }
}

/// <summary>The codec of an exchange that only completes (a range rank's sizes): it has no batch to encode.</summary>
internal sealed class NoBatchCodec<TBatch>(string exchange) : BatchCodec<TBatch>
{
    public override void Encode(TBatch batch, long rows, Action<ExchangeFrame> sink) =>
        throw new NotSupportedException($"exchange {exchange} sends only completions, not a {typeof(TBatch).Name}");

    public override BatchDecoder<TBatch> NewDecoder() =>
        throw new ExchangeFrameException(exchange, "a batch, where only completions are sent");
}
