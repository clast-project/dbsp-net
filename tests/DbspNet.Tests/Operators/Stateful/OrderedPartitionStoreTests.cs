// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Aggregators;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence.Blocks;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Operators.Stateful;

/// <summary>
/// <see cref="OrderedPartitionStore"/> (docs/design-flat-trace-state.md §3.15) against a model of
/// each partition's rows: random batches of inserts, deletes and partial cancellations, with tiny
/// promotion and chunk sizes so partitions move to chunks, chunks split, merge away and empty. Every
/// read must be ordered and consolidated, cover its range, and — when it carries a prefix partial —
/// that partial must equal a fold over exactly the rows below what was read.
/// </summary>
public class OrderedPartitionStoreTests
{
    private static readonly Schema KeySchema = new([new SchemaColumn("p", new SqlIntegerType(false))]);

    private static readonly Schema RowSchema = new([
        new SchemaColumn("v", new SqlBigintType(false)),
        new SchemaColumn("s", new SqlVarcharType(null, true)),
        new SchemaColumn("p", new SqlIntegerType(false)),
    ]);

    // An exact test aggregate: (row count, sum of v), weighted.
    private sealed class CountSum : IPartialAggregator<StructuralRow, StructuralRow>
    {
        public bool IsExactPartial => true;

        public object NewAccumulator() => new long[2];

        public void Add(object accumulator, StructuralRow row, long weight)
        {
            var a = (long[])accumulator;
            a[0] += weight;
            a[1] += weight * (long)row[0]!;
        }

        public void CombineInto(object accumulator, object other)
        {
            var a = (long[])accumulator;
            var o = (long[])other;
            a[0] += o[0];
            a[1] += o[1];
        }

        public object Clone(object accumulator) => ((long[])accumulator).Clone();

        public Optional<StructuralRow> Result(object accumulator)
        {
            var a = (long[])accumulator;
            return Optional<StructuralRow>.Some(new StructuralRow(a[0], a[1]));
        }
    }

    private static int Compare(StructuralRow a, StructuralRow b) => StructuralRowComparer.Instance.Compare(a, b);

    [Theory]
    [InlineData(1, 3, 2, false)]
    [InlineData(2, 3, 1, false)]
    [InlineData(3, 6, 4, false)]
    [InlineData(4, 1, 1, false)]
    [InlineData(5, 50, 8, false)]
    [InlineData(1, 3, 2, true)]
    [InlineData(2, 3, 1, true)]
    [InlineData(3, 6, 4, true)]
    [InlineData(4, 1, 1, true)]
    [InlineData(5, 50, 8, true)]
    public void Reads_MatchTheModel(int seed, int promoteAt, int chunkRows, bool cold)
    {
        // cold: small partitions' record is a blocked trace, the managed map a per-batch read
        // cache (§3.22); Freeze below drops the cache.
        using var tiny = TraceBlocksMode.Use(join: true, freezeEntries: 3, blockEntries: 2);
        var rnd = new Random(seed);
        var partial = new CountSum();
        var store = new OrderedPartitionStore(
            BlockSchema.TryCreate(Schema.Empty, RowSchema)!,
            row => (long)row[0]!,
            StructuralRowComparer.Instance,
            partial,
            promoteAt: promoteAt,
            chunkRows: chunkRows,
            coldFormat: cold ? BlockSchema.TryCreate(KeySchema, RowSchema) : null);
        // Enough partitions that new ones keep arriving (read from the tick's own rows, §3.17).
        var partitions = 3 + (seed * 7);
        var model = new Dictionary<int, Dictionary<StructuralRow, long>>();
        for (var p = 0; p < partitions; p++)
        {
            model[p] = new();
        }

        string?[] strings = [null, "a", "bb", "é"];
        for (var batch = 0; batch < 80; batch++)
        {
            if (rnd.Next(40) == 0)
            {
                store.Clear(); // every key new again
                foreach (var m in model.Values)
                {
                    m.Clear();
                }
            }

            var delta = new Dictionary<(int P, StructuralRow Row), long>();
            for (var n = rnd.Next(1, 12); n > 0; n--)
            {
                var p = rnd.Next(partitions);
                StructuralRow row;
                long w;
                if (model[p].Count > 0 && rnd.Next(3) == 0)
                {
                    // Retract (all or part of) a live row.
                    var (r, live) = model[p].ElementAt(rnd.Next(model[p].Count));
                    row = r;
                    w = -rnd.Next(1, (int)live + 1);
                }
                else
                {
                    // Few distinct values, so peer groups grow and chunks cut between them.
                    row = new StructuralRow((long)rnd.Next(0, 15), strings[rnd.Next(strings.Length)] is { } s ? Utf8String.Of(s) : null, p);
                    w = rnd.Next(1, 3);
                }

                delta[(p, row)] = delta.GetValueOrDefault((p, row)) + w;
            }

            var changes = new List<(StructuralRow Key, StructuralRow Row, long Weight)>();
            foreach (var ((p, row), w) in delta)
            {
                if (w == 0 || model[p].GetValueOrDefault(row) + w < 0)
                {
                    continue; // keep every live weight positive, as a window's input is
                }

                changes.Add((new StructuralRow(p), row, w));
                var next = model[p].GetValueOrDefault(row) + w;
                if (next == 0)
                {
                    model[p].Remove(row);
                }
                else
                {
                    model[p][row] = next;
                }
            }

            store.Integrate(changes);
            if (rnd.Next(4) == 0)
            {
                store.Freeze();
            }
            else if (rnd.Next(6) == 0)
            {
                store.DropCache();
            }

            for (var p = 0; p < partitions; p++)
            {
                var expected = model[p].OrderBy(e => e.Key, Comparer<StructuralRow>.Create(Compare)).ToList();
                long from = rnd.Next(-2, 17), to = rnd.Next(-2, 17);
                if (from > to)
                {
                    (from, to) = (to, from);
                }

                var needPrefix = rnd.Next(2) == 0;
                var rows = store.Read(new StructuralRow(p), from, to, needPrefix, out var before);

                // Ordered, consolidated, every weight the model's.
                for (var i = 1; i < rows.Count; i++)
                {
                    Assert.True(Compare(rows[i - 1].Row, rows[i].Row) < 0, $"batch {batch} p {p}: out of order at {i}");
                }

                foreach (var (row, weight, value) in rows)
                {
                    Assert.NotEqual(0, weight); // consolidated: nothing held at zero
                    Assert.Equal(model[p].GetValueOrDefault(row), weight);
                    Assert.Equal((long)row[0]!, value);
                }

                // Covers its range: every model row with a value in [from, to] was read.
                foreach (var (row, _) in expected.Where(e => (long)e.Key[0]! >= from && (long)e.Key[0]! <= to))
                {
                    Assert.Contains(rows, r => r.Row.Equals(row));
                }

                if (needPrefix)
                {
                    // Everything below what was read is in the prefix partial, or the read starts
                    // at the partition's first row.
                    var firstRead = rows.Count > 0 ? rows[0].Row : null;
                    // (Nothing read: every chunk from the one reaching `from` lies above `to`, so
                    // the prefix is exactly the rows below `from`.)
                    var below = firstRead is null
                        ? expected.Where(e => (long)e.Key[0]! < from).ToList()
                        : expected.TakeWhile(e => Compare(e.Key, firstRead) < 0).ToList();
                    if (before is null)
                    {
                        Assert.Empty(below);
                    }
                    else
                    {
                        var acc = partial.NewAccumulator();
                        foreach (var (row, weight) in below)
                        {
                            partial.Add(acc, row, weight);
                        }

                        Assert.Equal(partial.Result(acc), partial.Result(before));
                    }
                }
            }

            // The whole state, for a full write.
            var all = store.All().GroupBy(e => e.Row).ToDictionary(g => g.Key, g => g.Sum(e => e.Weight));
            Assert.Equal(model.Values.Sum(m => m.Count), all.Count(e => e.Value != 0));
            foreach (var m in model.Values)
            {
                foreach (var (row, weight) in m)
                {
                    Assert.Equal(weight, all.GetValueOrDefault(row));
                }
            }
        }

        Assert.True(promoteAt > 40 || store.LargePartitions > 0, "no partition was promoted");
    }

    private static OrderedPartitionStore Cold() => new(
        BlockSchema.TryCreate(Schema.Empty, RowSchema)!,
        row => (long)row[0]!,
        StructuralRowComparer.Instance,
        new CountSum(),
        coldFormat: BlockSchema.TryCreate(KeySchema, RowSchema));

    private static StructuralRow Row(long v, int p) => new(v, null, p);

    // Rows v < `rows` of partition p, with this weight, as a step.
    private static void Tick(OrderedPartitionStore store, int p, int rows, long weight)
    {
        store.Integrate([.. Enumerable.Range(0, rows).Select(v => (new StructuralRow(p), Row(v, p), weight))]);
        store.EndTick();
    }

    /// <summary>What a partition's rows changed by waits for a checkpoint to write it, and without one for ever. Rows that come and
    /// go are nothing once the partition is empty, however few they are, and nothing is counted for them.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    [InlineData(100)]
    public void APartitionThatEmpties_LeavesNothing(int rows)
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // the cache these assert stays
        using var blocks = TraceBlocksMode.Use(join: true);
        var store = Cold();
        for (var cycle = 0; cycle < 50; cycle++)
        {
            Tick(store, cycle, rows, 1);
            Assert.Equal(rows, store.Entries);
            Assert.True(store.CacheBytes > 0);
            Tick(store, cycle, rows, -1);
            Assert.Equal((0, 0), (store.Entries, store.CacheBytes));
        }
    }

    /// <summary>One that keeps a row holds at most twice what is left, or a few.</summary>
    [Fact]
    public void APartitionThatKeepsARow_HoldsFewChanges()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // the cache these assert stays
        using var blocks = TraceBlocksMode.Use(join: true);
        var store = Cold();
        store.Integrate([(new StructuralRow(0), Row(100, 0), 1)]);
        long most = 0, bytes = 0;
        for (var cycle = 0; cycle < 500; cycle++)
        {
            foreach (var weight in new[] { 1, -1 })
            {
                Tick(store, 0, 8, weight);
                most = Math.Max(most, store.Entries);
                bytes = Math.Max(bytes, store.CacheBytes);
            }
        }

        Assert.InRange(most, 9, 64);
        Assert.InRange(bytes, 1, 20_000);
        store.DropCache();
        Assert.Equal((1, 0), (store.Entries, store.CacheBytes));
        Assert.Equal([(Row(100, 0), 1L, 100L)], store.Read(new StructuralRow(0), long.MinValue, long.MaxValue, false, out _));
    }

    /// <summary>The rows left are counted by their own sizes: one wide row among narrow ones that come and go stays counted.</summary>
    [Fact]
    public void AWideRowThatStays_IsCountedAsWide()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // the cache these assert stays
        using var blocks = TraceBlocksMode.Use(join: true);
        var store = Cold();
        store.Integrate([(new StructuralRow(0), new StructuralRow(100L, new string('x', 50_000), 0), 1)]);
        store.EndTick();
        var alone = store.CacheBytes;
        for (var cycle = 0; cycle < 50; cycle++)
        {
            foreach (var weight in new[] { 1, -1 })
            {
                Tick(store, 0, 8, weight);
                Assert.InRange(store.CacheBytes, alone, alone + 20_000);
            }
        }
    }

    /// <summary>Once the record has the rows, the queue is the difference to it: a deletion for each while they are gone.</summary>
    [Fact]
    public void AfterAFlush_TheQueueIsTheDifferenceToTheRecord()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // the cache these assert stays
        using var blocks = TraceBlocksMode.Use(join: true);
        var store = Cold();
        Tick(store, 0, 8, 1);
        store.DropCache();
        Assert.Equal((8, 0), (store.Entries, store.CacheBytes));
        for (var cycle = 0; cycle < 50; cycle++)
        {
            Tick(store, 0, 8, -1);
            Assert.Equal(16, store.Entries);
            Assert.Empty(store.Read(new StructuralRow(0), long.MinValue, long.MaxValue, false, out _));
            Tick(store, 0, 8, 1);
            Assert.InRange(store.Entries, 8, 8 + 64);
            Assert.InRange(store.CacheBytes, 1, 20_000);
        }

        store.DropCache();
        Assert.Equal(0, store.CacheBytes);
        Assert.Equal(8, store.Read(new StructuralRow(0), long.MinValue, long.MaxValue, false, out _).Count);
    }

    // New partition p with one row, straight to the record, as a bulk step writes it (§5.52).
    private static void Append(OrderedPartitionStore store, int p)
    {
        store.AppendNew([(new StructuralRow(p), Row(0, p), 1)], [new StructuralRow(p)]);
        store.EndStep();
    }

    /// <summary>#221: a new partition's row is in the record, so its deletion waits in the queue when it empties. The queue is
    /// written once most of its partitions are not cached, and the ones that are stay cached.</summary>
    [Fact]
    public void PartitionsThatComeAndGo_DoNotPileUpInTheQueue()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // the cache these assert stays
        using var blocks = TraceBlocksMode.Use(join: true);
        var store = Cold();
        for (var p = 0; p < 10; p++)
        {
            Tick(store, p, 2, 1);
        }

        long most = 0, bytes = 0;
        for (var p = 100; p < 5_100; p++)
        {
            Append(store, p);
            Tick(store, p, 1, -1);
            most = Math.Max(most, store.Entries);
            bytes = Math.Max(bytes, store.CacheBytes);
        }

        Assert.InRange(store.Flushes, 1, 5);
        Assert.InRange(most, 1_000, 2_500);
        Assert.InRange(bytes, 1, 600_000);
        Assert.Equal(10, store.SmallManaged.Partitions);
        Assert.True(store.CacheBytes > 0);

        // The cached partitions change on, and the record has all of it.
        Tick(store, 3, 1, -1);
        store.DropCache();
        Assert.Equal((19, 0), (store.Entries, store.CacheBytes));
        Assert.Equal([(Row(1, 3), 1L, 1L)], store.Read(new StructuralRow(3), long.MinValue, long.MaxValue, false, out _));
        Assert.Empty(store.Read(new StructuralRow(200), long.MinValue, long.MaxValue, false, out _));
    }

    /// <summary>A cached partition's queue is not written with the others: what it gained stays counted, and only the others'
    /// changes are written, however many it has.</summary>
    [Fact]
    public void ACachedPartitionsQueue_StaysWhenTheOthersAreWritten()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low);
        using var blocks = TraceBlocksMode.Use(join: true);
        var store = Cold();
        var next = 100;
        void WriteQueue()
        {
            var flushes = store.Flushes;
            for (var end = next + 2_000; store.Flushes == flushes; next++)
            {
                Assert.True(next < end, "the queue was not written");
                Append(store, next);
                Tick(store, next, 1, -1);
            }
        }

        Tick(store, 0, 1, 1);
        var narrow = store.CacheBytes;
        var wide = Enumerable.Range(1, 3).Select(v => new StructuralRow((long)v, Utf8String.Of(new string('x', 50_000)), 0)).ToList();
        store.Integrate([.. wide.Select(row => (new StructuralRow(0), row, 1L))]);
        store.EndTick();
        var grown = store.CacheBytes;
        Assert.True(grown > narrow + 100_000);

        // Each write takes one deletion for each partition that went, and none of the cached partition's four rows.
        for (var writes = 1; writes <= 2; writes++)
        {
            var first = next;
            WriteQueue();
            Assert.Equal(grown, store.CacheBytes);
            Assert.Equal(next - 100, store.FlushedEntries);
            Assert.True(next > first);
        }

        // All its rows go, and what they were counted for with them.
        store.Integrate([.. wide.Select(row => (new StructuralRow(0), row, -1L))]);
        store.EndTick();
        Tick(store, 0, 1, -1);
        WriteQueue();
        Assert.Equal(0, store.CacheBytes);
        store.DropCache();
        Assert.Equal(0, store.Entries);
    }

    /// <summary>A queue that is not large next to the cache waits.</summary>
    [Fact]
    public void AQueueSmallNextToTheCache_IsNotWritten()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low);
        using var blocks = TraceBlocksMode.Use(join: true);
        var store = Cold();
        for (var p = 0; p < 1_000; p++)
        {
            Tick(store, p, 1, 1);
        }

        for (var p = 2_000; p < 3_900; p++)
        {
            Append(store, p);
            Tick(store, p, 1, -1);
        }

        Assert.Equal(0, store.Flushes);
    }

    /// <summary>A partition that grows into chunks is counted in the cache no more.</summary>
    [Fact]
    public void APartitionThatLeavesForChunks_IsCountedNoMore()
    {
        using var blocks = TraceBlocksMode.Use(join: true);
        var store = Cold();
        for (var v = 0; v < 40; v++)
        {
            store.Integrate([.. Enumerable.Range(0, 500).Select(i => (new StructuralRow(0), Row((v * 500) + i, 0), 1L))]);
            store.Read(new StructuralRow(0), 0, 1, false, out _);
        }

        Assert.Equal((0, 0L), (store.SmallManaged.Partitions, store.CacheBytes));
        Assert.Equal(20_000, store.Entries);
    }

    /// <summary>A partition loaded from its record and a queue that was summed on the way has the model's rows.</summary>
    [Theory]
    [InlineData(1, 1)]
    [InlineData(2, 1)]
    [InlineData(3, long.MaxValue / 3)]
    public void AQueueSummedOnTheWay_IsTheModelsRows(int seed, long unit)
    {
        using var blocks = TraceBlocksMode.Use(join: true);
        var rnd = new Random(seed);
        var store = Cold();
        var model = new[] { new Dictionary<StructuralRow, long>(), new Dictionary<StructuralRow, long>() };
        for (var batch = 0; batch < 600; batch++)
        {
            var changes = new List<(StructuralRow Key, StructuralRow Row, long Weight)>();
            foreach (var p in new[] { 0, 1 })
            {
                foreach (var v in Enumerable.Range(0, 100).OrderBy(_ => rnd.Next()).Take(rnd.Next(1, 9)))
                {
                    var row = Row(v, p);
                    var had = model[p].GetValueOrDefault(row);
                    var has = rnd.Next(3) == 0 ? 0 : unit * rnd.Next(1, 4);
                    if (has != had)
                    {
                        changes.Add((new StructuralRow(p), row, has - had));
                        model[p][row] = has;
                    }
                }
            }

            store.Integrate(changes);
            store.EndTick();
            if (rnd.Next(5) == 0)
            {
                store.DropCache();
            }

            if (rnd.Next(100) == 0)
            {
                store.Freeze();
            }

            foreach (var p in new[] { 0, 1 })
            {
                Assert.Equal(
                    model[p].Where(m => m.Value != 0).Select(m => (m.Key, m.Value)).OrderBy(m => m.Key, StructuralRowComparer.Instance),
                    store.Read(new StructuralRow(p), long.MinValue, long.MaxValue, false, out _).Select(r => (r.Row, r.Weight)));
            }
        }
    }
}
