// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The codec of exchange batches (docs/design-distributed.md, D3 and §6.5 "Seam 2"). Required:
//   1. every batch an exchange sends comes back equal: its cells (their type and bits), weights, hashes, order and the kind
//      of bucket it was, and the rows its sender counted;
//   2. a spilled bucket comes back spilled, summing to the same rows, and its runs' weights are never narrowed on the way;
//   3. a batch may be any size: it travels in bounded frames, and one Send is one Finish;
//   4. bytes that were cut short, altered, reordered or made for another layout are refused with an
//      ExchangeFrameException naming the exchange: never another error, never other rows, and nothing large allocated;
//   5. a block on the wire is byte for byte the block a run file holds for the same rows.
using System.Buffers.Binary;
using System.Text;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Circuit.Operators;
using DbspNet.Core.Collections;
using DbspNet.Core.IO;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Persistence;
using Xunit;
using Bucket = System.Collections.Generic.IReadOnlyList<System.Collections.Generic.KeyValuePair<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>>;
using Dual = DbspNet.Core.Circuit.Operators.ExchangeIndexJoinOp<
    DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>.DualBucket;
using Entry = System.Collections.Generic.KeyValuePair<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>;

namespace DbspNet.Tests.Circuit;

public class BatchCodecTests
{
    private const string Name = "7 (exchange-index)";

    private static readonly byte[][] Texts =
        [[], [0], [0xFF, 0xFE], [0xC3], [0xED, 0xA0, 0x80], "日本語"u8.ToArray(), "\U0001F600"u8.ToArray(), Encoding.UTF8.GetBytes(new string('x', 3000))];

    private static readonly long[] Weights = [1, 1, 1, -1, 2, -7, long.MaxValue, long.MinValue];

    // ---- making batches ----

    private static Schema RandomSchema(Random rnd, int columns) => new(
        [.. Enumerable.Range(0, columns).Select(c =>
            new SchemaColumn("c" + c, TraceBlockTests.TypeOf(TraceBlockTests.AllKinds[rnd.Next(TraceBlockTests.AllKinds.Length)], rnd.Next(3) > 0)))]);

    // NULLs in NOT NULL columns too: declared nullability can be wrong (#195), and the codec must not make it worse.
    private static StructuralRow RandomRow(Random rnd, CellKind[] kinds) => new(
        [.. kinds.Select(k => rnd.Next(7) == 0 ? null
            : k == CellKind.Utf8 && rnd.Next(2) == 0 ? Utf8String.FromBytes(Texts[rnd.Next(Texts.Length)]) : TraceBlockTests.Cell(k, rnd))]);

    private static CellKind[] Kinds(Schema schema) => BlockSchema.TryCreate(schema, Schema.Empty)!.KeyKinds;

    private static ExchangeRowFormat FormatOf(Schema schema) => ExchangeRowFormat.TryCreate(schema)!;

    private static readonly Schema Simple = new(
    [
        new SchemaColumn("k", new SqlIntegerType(false)),
        new SchemaColumn("s", new SqlVarcharType(null, true)),
    ]);

    private static readonly Schema KeySchema = new([new SchemaColumn("k", new SqlIntegerType(false))]);

    private static StructuralRow SimpleRow(int k, string? s = "s") => new([k, s is null ? null : Utf8String.Of(s)]);

    private static StructuralRow KeyOf(StructuralRow row) => new([row[0]]);

    private static SectionFormat Section(Schema schema, int parts = 1) => new(
        FormatOf(schema), parts, KeyOf, () => TraceBlockFormats.Create(new Schema([schema[0]]), schema));

    private static Bucket ListOf(IEnumerable<Entry> entries, bool chunked)
    {
        if (!chunked)
        {
            return entries.ToList();
        }

        var list = new ChunkedList<Entry>();
        foreach (var e in entries)
        {
            list.Add(e);
        }

        return list;
    }

    // ---- through the codec ----

    private static List<byte[]> Encode<T>(BatchCodec<T> codec, T batch, long rows)
    {
        var frames = new List<byte[]>();
        codec.Encode(batch, rows, f =>
        {
            frames.Add(f.Memory.ToArray());
            f.Dispose();
        });
        return frames;
    }

    private static T Decode<T>(BatchCodec<T> codec, List<byte[]> frames, out long rows)
    {
        var decoder = codec.NewDecoder();
        for (var i = 0; i < frames.Count; i++)
        {
            // In one buffer that every frame reuses, off its start: a decoded row must not point into it.
            var buffer = new byte[frames[i].Length + 8];
            frames[i].CopyTo(buffer, 8);
            Assert.Equal(i == frames.Count - 1, decoder.Add(buffer.AsMemory(8)));
            Array.Fill(buffer, (byte)0xAA);
        }

        return decoder.Finish(out rows);
    }

    private static T RoundTrip<T>(BatchCodec<T> codec, T batch, long rows)
    {
        var back = Decode(codec, Encode(codec, batch, rows), out var counted);
        Assert.Equal(rows, counted);
        return back;
    }

    private static object? Bits(object? cell) => cell switch
    {
        float f => ("f", BitConverter.SingleToInt32Bits(f)),
        double d => ("d", BitConverter.DoubleToInt64Bits(d)),
        Utf8String s => Convert.ToHexString(s.Span),
        null => null,
        _ => (cell.GetType(), cell),
    };

    private static void AssertSameRow(StructuralRow expected, StructuralRow actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        var cells = new object?[actual.Count];
        for (var c = 0; c < expected.Count; c++)
        {
            Assert.Equal(Bits(expected[c]), Bits(actual[c]));
            cells[c] = actual[c];
        }

        // The hash that came with the row is the one its cells give, so it meets its equals in any map.
        Assert.Equal(expected.GetHashCode(), actual.GetHashCode());
        Assert.Equal(new StructuralRow(cells).GetHashCode(), actual.GetHashCode());
        Assert.True(expected.Equals(actual) && actual.Equals(expected));
    }

    private static void AssertSameEntries(IEnumerable<Entry> expected, IEnumerable<Entry> actual)
    {
        var (e, a) = (expected.ToList(), actual.ToList());
        Assert.Equal(e.Count, a.Count);
        for (var i = 0; i < e.Count; i++)
        {
            AssertSameRow(e[i].Key, a[i].Key);
            Assert.Equal(e[i].Value, a[i].Value);
        }
    }

    // ---- 1: equal batches ----

    public static TheoryData<int> Seeds() => new(Enumerable.Range(1, 60));

    [Theory]
    [MemberData(nameof(Seeds))]
    public void A_batch_of_any_types_comes_back_equal(int seed)
    {
        var rnd = new Random(seed);
        var schema = RandomSchema(rnd, seed % 10 == 0 ? 70 : rnd.Next(1, 9));
        var kinds = Kinds(schema);
        var codec = new BucketCodec(Name, Section(schema));
        for (var round = 0; round < 6; round++)
        {
            // Rounds of different sizes through one codec: nothing of one batch is left in the next.
            var rows = Enumerable.Range(0, round == 0 ? 0 : rnd.Next(1, 120)).Select(_ => RandomRow(rnd, kinds)).ToList();
            var entries = rows.Select(r => new Entry(r, new Z64(Weights[rnd.Next(Weights.Length)]))).ToList();
            var list = ListOf(entries, chunked: rnd.Next(2) == 0);
            var back = RoundTrip(codec, list, list.Count);
            Assert.Equal(list.GetType(), back.GetType());
            AssertSameEntries(entries, back);

            var builder = new ZSetBuilder<StructuralRow, Z64>();
            var groups = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
            foreach (var row in rows)
            {
                builder.Add(row, Z64.One);
                groups.Add(KeyOf(row), row, Z64.One);
            }

            var set = builder.Build();
            var setBack = Assert.IsType<ExchangeBuckets.SetBucket<StructuralRow, Z64>>(
                RoundTrip(codec, new ExchangeBuckets.SetBucket<StructuralRow, Z64>(set), set.Count));
            Assert.False(setBack.Set.IsExternal);
            Assert.True(set.Equals(setBack.Set));
            AssertSameEntries(set, setBack.Set);

            var grouped = new GroupedBucket<StructuralRow, StructuralRow, Z64>(groups.Build(), rows.Count);
            var groupedBack = Assert.IsType<GroupedBucket<StructuralRow, StructuralRow, Z64>>(RoundTrip(codec, grouped, rows.Count));
            Assert.Equal(rows.Count, groupedBack.Count); // before consolidation, not the entries
            Assert.True(grouped.Set.Equals(groupedBack.Set));
            AssertSameEntries(grouped, groupedBack);
        }
    }

    [Fact]
    public void The_sides_of_a_fused_join_come_back_in_their_places()
    {
        var other = new Schema([new SchemaColumn("d", new SqlDoubleType(true))]);
        var codec = new DualBucketCodec(Name, Section(Simple), Section(other));
        Bucket left = ListOf(Enumerable.Range(0, 9000).Select(i => new Entry(SimpleRow(i), new Z64(-i - 1))), chunked: true);
        Bucket right = ListOf(Enumerable.Range(0, 9000).Select(i => new Entry(new StructuralRow([i * 0.5]), Z64.One)), chunked: false);
        foreach (var batch in new Dual[] { new(left, right), new(left, null), new(null, right), new(null, null), new(ListOf([], true), right) })
        {
            var rows = (batch.Left?.Count ?? 0L) + (batch.Right?.Count ?? 0L);
            var back = RoundTrip(codec, batch, rows);
            foreach (var (sent, got) in new[] { (batch.Left, back.Left), (batch.Right, back.Right) })
            {
                Assert.Equal(sent?.GetType(), got?.GetType());
                AssertSameEntries(sent ?? [], got ?? []);
            }
        }
    }

    [Fact]
    public void A_range_ranks_batches_come_back_equal()
    {
        List<StructuralRow> sample = [SimpleRow(3), SimpleRow(1, null), SimpleRow(3), SimpleRow(2, "")];
        var samples = new RowsCodec(Name, FormatOf(Simple));
        Assert.Equal(sample, RoundTrip(samples, sample, 4));
        Assert.Empty(RoundTrip(samples, [], 0));

        List<Entry> route = [.. sample.Select((r, i) => new Entry(r, new Z64(i - 2)))];
        AssertSameEntries(route, RoundTrip(new WeightedRowsCodec(Name, FormatOf(Simple)), route, 4));

        // A sample has no weights: a frame that brings one is not a sample.
        var weighted = Encode(new WeightedRowsCodec(Name, FormatOf(Simple)), route, 4);
        AssertRefused(() => Decode(samples, weighted, out _));

        // The sizes exchange only completes.
        Assert.Contains(Name, Assert.Throws<NotSupportedException>(() => Encode(new NoBatchCodec<string>(Name), "x", 1)).Message, StringComparison.Ordinal);
        AssertRefused(() => new NoBatchCodec<string>(Name).NewDecoder());
    }

    [Fact]
    public void A_completion_comes_back_equal()
    {
        foreach (var metadata in new Int128[]?[] { null, [], [0], [Int128.MaxValue, Int128.MinValue, -1, 42] })
        {
            using var frame = new ExchangeCompletion(3, long.MaxValue, metadata).Encode();
            var back = ExchangeCompletion.Decode(Name, frame.Memory);
            Assert.Equal((3L, long.MaxValue), (back.Batches, back.Rows));
            Assert.Equal(metadata, back.Metadata);
        }
    }

    // ---- 2: spilled buckets ----

    private static (ZSet<StructuralRow, Z64> Set, IndexedZSet<StructuralRow, StructuralRow, Z64> Groups, int Count) Spilled(int rows)
    {
        var set = DeltaSpill.Rows(TraceBlockFormats.Create(Simple, Schema.Empty), 0);
        var groups = DeltaSpillGroups.For<StructuralRow, StructuralRow, Z64>(TraceBlockFormats.Create(KeySchema, Simple));
        for (var i = 0; i < rows; i++)
        {
            // Rows repeat across runs with weights that partly cancel.
            var (row, weight) = (SimpleRow(i % 600, i % 7 == 0 ? null : "v" + (i % 5)), new Z64(i % 3 == 0 ? -2 : 1));
            set.Add(row, weight);
            groups.Add(KeyOf(row), row, weight);
        }

        return (set.Build(), groups.Build(), rows);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public void A_spilled_bucket_comes_back_spilled(int parts)
    {
        using var spill = SpillSettings.UseStepSpill(100, 100);
        var (set, groups, count) = Spilled(2000);
        Assert.True(set.External is BlockedRows { RunCount: > 1 } && groups.External is BlockedGroups { RunCount: > 1 });
        var codec = new BucketCodec(Name, Section(Simple, parts));

        var setBack = Assert.IsType<ExchangeBuckets.SetBucket<StructuralRow, Z64>>(
            RoundTrip(codec, new ExchangeBuckets.SetBucket<StructuralRow, Z64>(set), set.Count));
        var blocked = Assert.IsType<BlockedRows>(setBack.Set.External);

        // Buckets held side by side freeze at their share of the step chunk, so into that many more runs.
        var whole = Assert.IsType<ExchangeBuckets.SetBucket<StructuralRow, Z64>>(
            RoundTrip(new BucketCodec(Name, Section(Simple)), new ExchangeBuckets.SetBucket<StructuralRow, Z64>(set), set.Count));
        Assert.Equal(parts * ((BlockedRows)whole.Set.External!).RunCount, blocked.RunCount);
        Assert.True(blocked.Format.SameAs(TraceBlockFormats.Create(Simple, Schema.Empty)!));
        Assert.True(set.Equals(setBack.Set));

        var groupedBack = Assert.IsType<GroupedBucket<StructuralRow, StructuralRow, Z64>>(
            RoundTrip(codec, new GroupedBucket<StructuralRow, StructuralRow, Z64>(groups, count), count));
        Assert.Equal(count, groupedBack.Count);
        Assert.IsType<BlockedGroups>(groupedBack.Set.External);
        Assert.True(groups.Equals(groupedBack.Set));
    }

    [Fact]
    public void A_spilled_buckets_weights_are_not_narrowed_on_the_way()
    {
        // Two runs hold 2^63 − 1 of one row each: their sum fits no long, but another source may bring it back.
        using var spill = SpillSettings.UseStepSpill(1, 1);
        var format = TraceBlockFormats.Create(Simple, Schema.Empty)!;
        var builder = DeltaSpill.Rows(format, 0);
        builder.Add(SimpleRow(1), new Z64(long.MaxValue));
        builder.Add(SimpleRow(1), new Z64(long.MaxValue));
        var set = builder.Build();
        Assert.Throws<OverflowException>(() => set.WeightOf(SimpleRow(1)));

        var back = Assert.IsType<ExchangeBuckets.SetBucket<StructuralRow, Z64>>(
            RoundTrip(new BucketCodec(Name, Section(Simple)), new ExchangeBuckets.SetBucket<StructuralRow, Z64>(set), set.Count)).Set;
        var rest = DeltaSpill.Rows(format, 0);
        rest.Add(SimpleRow(1), new Z64(-long.MaxValue));
        var sum = BlockedRows.Union([(BlockedRows)back.External!, (BlockedRows)rest.Build().External!], format);
        Assert.Equal(long.MaxValue, sum.WeightOf(SimpleRow(1)).Value);
    }

    // Five runs hold the same extreme weight of a row, and the receiver's one chunk takes all of them: the total is five
    // times past a long, which only the other sources' rows bring back.
    [Theory]
    [InlineData(long.MaxValue, -long.MaxValue)]
    [InlineData(long.MinValue + 1, long.MaxValue)]
    public void Runs_that_meet_in_one_chunk_keep_their_exact_sum(long weight, long inverse)
    {
        var rowsFormat = TraceBlockFormats.Create(Simple, Schema.Empty)!;
        var groupsFormat = TraceBlockFormats.Create(new Schema([Simple[0]]), Simple)!;
        var row = SimpleRow(1);
        (BlockedRows Set, BlockedGroups Groups) Runs(long w, int copies)
        {
            using var spill = SpillSettings.UseStepSpill(1, 1);
            var set = DeltaSpill.Rows(rowsFormat, 0);
            var groups = DeltaSpillGroups.For<StructuralRow, StructuralRow, Z64>(groupsFormat);
            for (var i = 0; i < copies; i++)
            {
                set.Add(row, new Z64(w));
                groups.Add(KeyOf(row), row, new Z64(w));
            }

            return ((BlockedRows)set.Build().External!, (BlockedGroups)groups.Build().External!);
        }

        var (set, groups) = Runs(weight, 5);
        var (otherSet, otherGroups) = Runs(inverse, 4);
        Assert.Equal((5, 5), (set.RunCount, groups.RunCount));

        using var spill = SpillSettings.UseStepSpill(100, 100);
        var codec = new BucketCodec(Name, Section(Simple));
        var setBack = Assert.IsType<ExchangeBuckets.SetBucket<StructuralRow, Z64>>(
            RoundTrip(codec, new ExchangeBuckets.SetBucket<StructuralRow, Z64>(new ZSet<StructuralRow, Z64>(set)), 5)).Set;
        Assert.Equal(weight, BlockedRows.Union([(BlockedRows)setBack.External!, otherSet], rowsFormat).WeightOf(row).Value);

        var groupsBack = Assert.IsType<GroupedBucket<StructuralRow, StructuralRow, Z64>>(
            RoundTrip(codec, new GroupedBucket<StructuralRow, StructuralRow, Z64>(new IndexedZSet<StructuralRow, StructuralRow, Z64>(groups), 5), 5)).Set;
        var union = BlockedGroups.Union([(BlockedGroups)groupsBack.External!, otherGroups], groupsFormat);
        Assert.Equal(weight, union.GroupFor(KeyOf(row)).WeightOf(row).Value);
    }

    // The same with one chunk size at both ends: a grouped chunk counts adds, so each run here is eight of them and the
    // four entries sent meet in one.
    [Fact]
    public void Grouped_runs_keep_their_exact_sum_under_the_senders_own_settings()
    {
        using var spill = SpillSettings.UseStepSpill(8, 8);
        var format = TraceBlockFormats.Create(new Schema([Simple[0]]), Simple)!;
        var row = SimpleRow(1);
        BlockedGroups Runs(int sign, int runs)
        {
            var groups = DeltaSpillGroups.For<StructuralRow, StructuralRow, Z64>(format);
            for (var i = 0; i < 8 * runs; i++)
            {
                groups.Add(KeyOf(row), row, new Z64(sign * (i % 8 == 0 ? long.MaxValue - 7 : 1)));
            }

            return (BlockedGroups)groups.Build().External!;
        }

        var sent = Runs(1, 4);
        Assert.Equal(4, sent.RunCount);
        var back = Assert.IsType<GroupedBucket<StructuralRow, StructuralRow, Z64>>(RoundTrip(
            new BucketCodec(Name, Section(Simple)),
            new GroupedBucket<StructuralRow, StructuralRow, Z64>(new IndexedZSet<StructuralRow, StructuralRow, Z64>(sent), 32), 32)).Set;
        var union = BlockedGroups.Union([(BlockedGroups)back.External!, Runs(-1, 3)], format);
        Assert.Equal(long.MaxValue, union.GroupFor(KeyOf(row)).WeightOf(row).Value);
    }

    [Fact]
    public void A_spilled_grouped_bucket_with_no_layout_here_is_refused()
    {
        using var spill = SpillSettings.UseStepSpill(0, 10);
        var (_, groups, count) = Spilled(50);
        var frames = Encode(new BucketCodec(Name, Section(Simple)), new GroupedBucket<StructuralRow, StructuralRow, Z64>(groups, count), count);
        AssertRefused(() => Decode(new BucketCodec(Name, Section(Simple) with { GroupFormat = () => null }), frames, out _));
        AssertRefused(() => Decode(new BucketCodec(Name, Section(Simple) with { KeyOf = null }), frames, out _));
    }

    // ---- 3: any size ----

    [Fact]
    public void A_large_batch_travels_in_bounded_frames()
    {
        var codec = new BucketCodec(Name, Section(Simple));
        var many = ListOf(Enumerable.Range(0, (2 * SectionCodec.MaxFrameRows) + 1).Select(i => new Entry(SimpleRow(i), Z64.One)), chunked: true);
        var frames = Encode(codec, many, many.Count);
        Assert.Equal(3, frames.Count);
        AssertSameEntries(many, Decode(codec, frames, out _));

        // Exactly full: no empty frame follows.
        var full = ListOf(many.Take(SectionCodec.MaxFrameRows), chunked: false);
        Assert.Single(Encode(codec, full, full.Count));

        // Wide rows cut a frame by its bytes, and a row larger than a frame is one of its own.
        var wide = ListOf(Enumerable.Range(0, 40).Select(i => new Entry(SimpleRow(i, new string('w', i == 20 ? 3 << 20 : 100_000)), Z64.One)), chunked: false);
        frames = Encode(codec, wide, wide.Count);
        Assert.InRange(frames.Count, 4, 8);
        Assert.All(frames, f => Assert.InRange(f.Length, 1, (4 << 20) + SectionCodec.TargetFrameBytes));
        AssertSameEntries(wide, Decode(codec, frames, out _));
    }

    // ---- 4: refusals ----

    private static void AssertRefused(Action decode) =>
        Assert.Contains($"exchange {Name}: refused a frame: ", Assert.Throws<ExchangeFrameException>(decode).Message, StringComparison.Ordinal);

    private static (BucketCodec Codec, List<byte[]> Frames) Sample(Random rnd)
    {
        var schema = RandomSchema(rnd, rnd.Next(1, 7));
        var kinds = Kinds(schema);
        var codec = new BucketCodec(Name, Section(schema));
        var entries = Enumerable.Range(0, rnd.Next(0, 40)).Select(_ => new Entry(RandomRow(rnd, kinds), new Z64(rnd.Next(-3, 4)))).ToList();
        var bucket = BucketOf((BucketKind)rnd.Next((int)BucketKind.List, (int)BucketKind.Grouped + 1), entries);
        return (codec, Encode(codec, bucket, bucket.Count));
    }

    private static Bucket BucketOf(BucketKind kind, List<Entry> entries)
    {
        var set = new ZSetBuilder<StructuralRow, Z64>();
        var groups = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
        foreach (var (row, weight) in entries)
        {
            set.Add(row, weight);
            groups.Add(KeyOf(row), row, weight);
        }

        return kind switch
        {
            BucketKind.Set => new ExchangeBuckets.SetBucket<StructuralRow, Z64>(set.Build()),
            BucketKind.Grouped => new GroupedBucket<StructuralRow, StructuralRow, Z64>(groups.Build(), entries.Count),
            _ => ListOf(entries, kind == BucketKind.Chunked),
        };
    }

    private static void Reseal(byte[] frame) =>
        BinaryPrimitives.WriteUInt64LittleEndian(frame.AsSpan(frame.Length - 8), ContentChecksum.Of(frame.AsSpan(0, frame.Length - 8)));

    [Theory]
    [MemberData(nameof(Seeds))]
    public void Altered_and_cut_bytes_are_refused(int seed)
    {
        var rnd = new Random(seed);
        var (codec, frames) = Sample(rnd);
        var frame = frames[0];
        for (var i = 0; i < 200; i++)
        {
            var bad = (byte[])frame.Clone();
            bad[rnd.Next(bad.Length)] ^= (byte)(1 << rnd.Next(8));
            AssertRefused(() => codec.NewDecoder().Add(bad));
            AssertRefused(() => codec.NewDecoder().Add(frame.AsMemory(0, rnd.Next(frame.Length))));
            AssertRefused(() => codec.NewDecoder().Add((byte[])[.. frame, .. new byte[rnd.Next(1, 20)]]));
        }

        using var completion = new ExchangeCompletion(1, 2, [3, 4]).Encode();
        var done = completion.Memory.ToArray();
        for (var bit = 0; bit < done.Length * 8; bit++)
        {
            var bad = (byte[])done.Clone();
            bad[bit / 8] ^= (byte)(1 << (bit % 8));
            AssertRefused(() => ExchangeCompletion.Decode(Name, bad));
        }

        AssertRefused(() => ExchangeCompletion.Decode(Name, frame));
        AssertRefused(() => codec.NewDecoder().Add(done));
    }

    /// <summary>One bit flipped anywhere in a batch of any types. Flip i is seeded by i, so a failure names it
    /// (<c>DBSPNET_CORRUPTION_FLIPS=&lt;i + 1&gt;</c> replays it); the nightly runs thousands.</summary>
    [Fact]
    [Trait("Category", "Corruption")]
    public void A_flipped_bit_in_any_frame_is_refused()
    {
        var flips = DbspNet.Core.Configuration.DbspNetSettings.Current.CorruptionFlips ?? ChecksumCorruptionTests.PrFlips;
        for (var i = 0; i < flips; i++)
        {
            var rnd = new Random(i);
            var (codec, frames) = Sample(rnd);
            var bit = rnd.Next(frames[0].Length * 8);
            frames[0][bit / 8] ^= (byte)(1 << (bit % 8));
            var error = Record.Exception(() => codec.NewDecoder().Add(frames[0]));
            Assert.True(error is ExchangeFrameException, $"flip {i} (bit {bit}): {error?.ToString() ?? "accepted"}");
        }
    }

    // What the checksum cannot catch: a peer that encodes wrongly. The bytes then either are a batch (a cell's value, a
    // weight, a hash changed) or are refused; no other error, and no allocation the frame's own size does not explain.
    [Theory]
    [MemberData(nameof(Seeds))]
    public void Altered_bytes_with_a_right_checksum_are_a_batch_or_refused(int seed)
    {
        var rnd = new Random(seed);
        var (codec, frames) = Sample(rnd);
        var refused = 0;
        for (var i = 0; i < 400; i++)
        {
            var bad = (byte[])frames[0].Clone();
            var at = rnd.Next(bad.Length - 8);
            if (rnd.Next(2) == 0)
            {
                bad[at] ^= (byte)(1 << rnd.Next(8));
            }
            else
            {
                bad.AsSpan(at, Math.Min(rnd.Next(1, 9), bad.Length - 8 - at)).Fill((byte)(rnd.Next(2) * 0xFF));
            }

            Reseal(bad);
            var before = GC.GetAllocatedBytesForCurrentThread();
            try
            {
                var decoder = codec.NewDecoder();
                if (decoder.Add(bad))
                {
                    decoder.Finish(out _);
                }
            }
            catch (ExchangeFrameException)
            {
                refused++;
            }

            Assert.InRange(GC.GetAllocatedBytesForCurrentThread() - before, 0, 1_000_000 + (100L * bad.Length));
        }

        Assert.True(refused > 0);
    }

    // Each check behind the checksum, by the field it reads.
    [Theory]
    [InlineData(5, 2)] // type: a completion
    [InlineData(6, 1)] // section
    [InlineData(7, 0)] // not the last
    [InlineData(7, 3)] // unknown flag
    [InlineData(12, 1)] // index
    [InlineData(16, 1)] // rows
    [InlineData(20, 1)] // reserved
    [InlineData(24, 1)] // first row
    [InlineData(32, 1)] // format
    [InlineData(47, 0x80)] // the sender's row count: negative
    [InlineData(48, 0)] // kind: none, with rows
    [InlineData(48, 9)] // kind: unknown
    [InlineData(49, 1)] // spilled, a list
    [InlineData(49, 2)] // spilled: unknown
    [InlineData(50, 1)] // reserved
    [InlineData(56, 3)] // entries: one more than come
    [InlineData(63, 0x7F)] // entries: absurdly many
    [InlineData(64, 9)] // count
    [InlineData(72, 0)] // the block's own start
    [InlineData(76, 0)] // the block's metadata length
    public void A_wrong_header_field_is_refused(int at, byte value)
    {
        var codec = new BucketCodec(Name, Section(Simple));
        var frame = Encode(codec, ListOf([new(SimpleRow(1), Z64.One), new(SimpleRow(2, null), Z64.One)], chunked: false), 2)[0];
        Assert.NotEqual(value, frame[at]);
        frame[at] = value;
        Reseal(frame);
        AssertRefused(() => codec.NewDecoder().Add(frame));
    }

    [Fact]
    public void A_wrong_block_is_refused()
    {
        // One nullable string column of 3 rows: 'ab', NULL, 'c'. Its body: validity (1 byte and padding), 4 offsets, 'abc'
        // and padding, 3 weights, 3 hashes and padding.
        var schema = new Schema([new SchemaColumn("s", new SqlVarcharType(null, true))]);
        var codec = new BucketCodec(Name, Section(schema));
        var good = Encode(codec, ListOf(
            [new(new([Utf8String.Of("ab")]), Z64.One), new(new([null]), Z64.One), new(new([Utf8String.Of("c")]), Z64.One)], chunked: false), 3)[0];
        var body = good.Length - 8 - (16 + 24 + 8 + 16 + 8);
        Assert.Equal(0b101, good[body]);
        Assert.Equal("abc"u8.ToArray(), good[(body + 24)..(body + 27)]);
        foreach (var (at, value) in new (int, byte)[]
        {
            (body, 0b111), // a NULL fewer than counted
            (body, 0b1101), // a bit past the rows, for one of them
            (body + 1, 1), // padding of the validity
            (body + 8, 1), // the first offset is not 0
            (body + 12, 9), // an offset past the end
            (body + 16, 1), // offsets that go back
            (body + 20, 2), // the last offset short of the end
            (body + 27, 1), // padding of the strings
            (good.Length - 9, 1), // padding of the hashes
        })
        {
            var bad = (byte[])good.Clone();
            Assert.NotEqual(value, bad[at]);
            bad[at] = value;
            Reseal(bad);
            AssertRefused(() => codec.NewDecoder().Add(bad));
        }
    }

    [Fact]
    public void Frames_out_of_their_place_are_refused()
    {
        var codec = new BucketCodec(Name, Section(Simple));
        var frames = Encode(codec, ListOf(Enumerable.Range(0, 3 * SectionCodec.MaxFrameRows).Select(i => new Entry(SimpleRow(i), Z64.One)), true), 3);
        Assert.Equal(3, frames.Count);
        foreach (var order in new int[][] { [1], [0, 0], [0, 2], [0, 1, 1], [0, 1, 2, 2], [0, 1, 2, 0] })
        {
            var decoder = codec.NewDecoder();
            foreach (var i in order[..^1])
            {
                decoder.Add(frames[i]);
            }

            AssertRefused(() => decoder.Add(frames[order[^1]]));
            Assert.Throws<InvalidOperationException>(() => decoder.Add(frames[1])); // refused once, refused for good
        }

        var part = codec.NewDecoder();
        Assert.False(part.Add(frames[0]));
        Assert.Throws<InvalidOperationException>(() => part.Finish(out _));

        // Another plan's rows, a column's name apart.
        var renamed = new Schema([Simple[0], new SchemaColumn("t", Simple[1].Type)]);
        AssertRefused(() => new BucketCodec(Name, Section(renamed)).NewDecoder().Add(frames[0]));
    }

    // No managed set or grouped set holds a row twice, whether or not the weights' sum fits a weight: here a list's frame,
    // relabelled.
    [Theory]
    [InlineData(1, 1)]
    [InlineData(1, -1)]
    [InlineData(long.MaxValue, 1)]
    [InlineData(long.MinValue, -1)]
    public void A_set_that_repeats_a_row_is_refused(long first, long second)
    {
        var codec = new BucketCodec(Name, Section(Simple));
        foreach (var kind in new[] { BucketKind.Set, BucketKind.Grouped })
        {
            var twice = Encode(codec, ListOf([new(SimpleRow(1), new Z64(first)), new(SimpleRow(1), new Z64(second))], false), 2);
            twice[0][48] = (byte)kind;
            Reseal(twice[0]);
            AssertRefused(() => Decode(codec, twice, out _));
        }
    }

    // Grouping merges rows, so a grouped set can hold fewer than its split counted, never more.
    [Theory]
    [InlineData(2, false)]
    [InlineData(1, true)]
    [InlineData(0, true)]
    public void A_grouped_set_of_more_rows_than_were_counted_is_refused(int count, bool refused)
    {
        var codec = new BucketCodec(Name, Section(Simple));
        var frames = Encode(codec, BucketOf(BucketKind.Grouped, [new(SimpleRow(1), Z64.One), new(SimpleRow(2), Z64.One)]), 2);
        BinaryPrimitives.WriteInt64LittleEndian(frames[0].AsSpan(64), count);
        Reseal(frames[0]);
        if (refused)
        {
            AssertRefused(() => codec.NewDecoder().Add(frames[0]));
        }
        else
        {
            Assert.Equal(count, Decode(codec, frames, out _).Count);
        }
    }

    [Theory]
    [InlineData(1L << 60)] // 16 times it is 2^64, which wraps to the 0 bytes that are there
    [InlineData((1L << 60) + 1)]
    [InlineData(long.MaxValue)]
    [InlineData(1)]
    [InlineData(-2)]
    [InlineData(long.MinValue)]
    public void A_completion_with_a_wrong_metadata_count_is_refused(long count)
    {
        foreach (var metadata in new Int128[]?[] { null, [], [7, 8] })
        {
            using var frame = new ExchangeCompletion(1, 2, metadata).Encode();
            var bad = frame.Memory.ToArray();
            BinaryPrimitives.WriteInt64LittleEndian(bad.AsSpan(ExchangeFrames.HeaderBytes + 16), count);
            Reseal(bad);
            AssertRefused(() => ExchangeCompletion.Decode(Name, bad));
        }
    }

    [Fact]
    public void Types_with_no_block_encoding_have_no_format()
    {
        Assert.Null(ExchangeRowFormat.TryCreate(new Schema([new SchemaColumn("i", new SqlIntervalType(default, true))])));
        Assert.Null(ExchangeRowFormat.TryCreate(new Schema([Simple[0], new SchemaColumn("n", new SqlNullType())])));
    }

    [Fact]
    public void A_bucket_of_another_kind_is_not_sent()
    {
        var error = Assert.Throws<NotSupportedException>(() => Encode(new BucketCodec(Name, Section(Simple)), new Entry[] { new(SimpleRow(1), Z64.One) }, 1));
        Assert.Contains(Name, error.Message, StringComparison.Ordinal);
    }

    // ---- 5: the same bytes as a run file's block ----

    [Theory]
    [MemberData(nameof(Seeds))]
    public void A_block_on_the_wire_is_the_block_a_run_holds(int seed)
    {
        var rnd = new Random(seed);
        var schema = RandomSchema(rnd, rnd.Next(1, 9));
        var kinds = Kinds(schema);
        var rows = Enumerable.Range(0, rnd.Next(1, 200)).Select(_ => RandomRow(rnd, kinds)).ToArray();
        var weights = rows.Select(_ => Weights[rnd.Next(Weights.Length)]).ToArray();
        var hashes = rows.Select(r => r.GetHashCode()).ToArray();

        // A pooled buffer comes with the bytes of its last use.
        var dirty = System.Buffers.ArrayPool<byte>.Shared.Rent(1 << 16);
        Array.Fill(dirty, (byte)0xFF);
        System.Buffers.ArrayPool<byte>.Shared.Return(dirty);
        using var writer = new FrameWriter();
        FormatOf(schema).Write(rows, weights, hashes, rows.Length, writer);
        using var frame = writer.Finish(default);
        var wire = frame.Memory[ExchangeFrames.HeaderBytes..^ExchangeFrames.ChecksumBytes].ToArray();

        var blocks = BlockSchema.TryCreate(schema, Schema.Empty)!;
        var empty = Enumerable.Repeat(new StructuralRow(), rows.Length).ToArray();
        Assert.Equal(blocks.Encode(rows, empty, weights, hashes, rows.Length).Message.ToArray(), wire);
    }
}
