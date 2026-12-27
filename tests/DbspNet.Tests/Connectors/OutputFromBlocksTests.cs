// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// A full output write built from the view's blocks (docs/design-bounded-memory.md §3h): Arrow
// batches copied from the blocks' columns and the connector's row index gathered from the same
// entries, no row decoded. The oracle is the row path: the same program and input written by a
// runner with block writes off must leave an identical Delta table after every batch, and later
// incremental batches (deletes found through the gathered index) must keep it identical. Every
// column kind, nulls, multiplicities above one, serial and parallel, and tiny blocks so the views
// hold several runs and an unfrozen level when written.
using Apache.Arrow;
using DbspNet.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO.Local;
using Xunit;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Connectors;

public sealed class OutputFromBlocksTests : IDisposable
{
    internal static readonly string[] Sql =
    [
        "CREATE TABLE r (k INT NOT NULL, b BIGINT, s VARCHAR)",
        "CREATE VIEW wide AS SELECT k, b, s, CAST(b AS DOUBLE) / 3 AS f, CAST(b AS REAL) AS r4, b > 3 AS flag, " +
        "CAST(b AS DECIMAL(12, 2)) / 4 AS x, CASE WHEN b > 5 THEN DATE '2024-01-02' ELSE DATE '2023-12-31' END AS d, " +
        "CASE WHEN b % 2 = 0 THEN TIMESTAMP '2024-01-02 03:04:05' ELSE NULL END AS ts FROM r",
        // A bag: rows in both branches, and repeated input rows, have multiplicity above one.
        "CREATE VIEW bag AS SELECT s, k FROM r UNION ALL SELECT s, k FROM r WHERE k > 1",
        "CREATE VIEW grp AS SELECT k, s, COUNT(*) AS c FROM r GROUP BY k, s",
    ];

    internal static readonly string[] Views = ["wide", "bag", "grp"];

    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-outblocks-" + Guid.NewGuid().ToString("N"));

    // Every runner a test made: a parallel program's workers stop when the test ends, whether it passed or not.
    private readonly List<ProgramRunner> _runners = [];

    public void Dispose()
    {
        foreach (var runner in _runners)
        {
            runner.ParallelProgram?.Dispose();
        }

        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    internal static SqlSchema Input() =>
        new([
            new SchemaColumn("k", new SqlIntegerType(false)),
            new SchemaColumn("b", new SqlBigintType(true)),
            new SchemaColumn("s", new SqlVarcharType(null, true)),
        ]);

    private static readonly string[] Strings = ["", "a", "é", "日本語", "longer string value", "\U0001F600"];

    // Inserts (some repeated, so multiplicities exceed one; some with nulls) and deletes of live rows.
    internal static List<(object?[] Row, long Weight)> NextVersion(Random rng, List<object?[]> live, int size)
    {
        var version = new List<(object?[] Row, long Weight)>();
        for (var i = 0; i < size; i++)
        {
            if (live.Count > 0 && rng.Next(4) == 0)
            {
                var at = rng.Next(live.Count);
                version.Add((live[at], -1));
                live.RemoveAt(at);
                continue;
            }

            var row = live.Count > 0 && rng.Next(6) == 0
                ? live[rng.Next(live.Count)]
                : new object?[]
                {
                    rng.Next(0, 6),
                    rng.Next(5) == 0 ? null : (long)rng.Next(-3, 12),
                    rng.Next(5) == 0 ? null : Strings[rng.Next(Strings.Length)] + rng.Next(0, 3),
                };
            version.Add((row, 1));
            live.Add(row);
        }

        return version;
    }

    private string Dir(string arm, string view)
    {
        var dir = Path.Combine(_root, arm, view);
        Directory.CreateDirectory(dir);
        return dir;
    }

    // native: the batches' buffers from Arrow's native allocator, or managed and reused. batchRows / batchBytes:
    // the stream's batch limits (issue #71): 0 the defaults (one batch per view here); 1 row, so an entry of
    // count n is cut across n batches; 7 rows, batches ending mid-run; 1 byte, every row its own batch by bytes.
    [Theory]
    [InlineData(1, 1, false, 0, 0L)]
    [InlineData(2, 1, true, 0, 0L)]
    [InlineData(1, 3, true, 0, 0L)]
    [InlineData(2, 3, false, 0, 0L)]
    [InlineData(3, 1, false, 1, 0L)]
    [InlineData(4, 3, false, 7, 0L)]
    [InlineData(5, 3, true, 7, 0L)]
    [InlineData(6, 1, false, 0, 1L)]
    public async Task AFullWriteFromBlocks_LeavesTheSameTableAsTheRowPath_AndIncrementalBatchesCarryOn(
        int seed, int workers, bool native, int batchRows, long batchBytes)
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var buffers = DbspNet.Persistence.Blocks.ViewArrow.UseNative(native);
        using var limits = batchRows > 0 || batchBytes > 0
            ? DbspNet.Persistence.Blocks.ViewArrow.UseBatchLimits(batchRows > 0 ? batchRows : 1 << 20, batchBytes > 0 ? batchBytes : 64L << 20)
            : null;
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(seed);
        for (var v = 0; v < 6; v++)
        {
            versions.Add(NextVersion(rng, live, 40));
        }

        var fromBlocks = await Runner("blocks", versions, workers);
        var fromRows = await Runner("rows", versions, workers);
        fromRows.Runner.ViewBlocks = false;
        for (var batch = 0; batch < 5; batch++)
        {
            await fromBlocks.Runner.RunBatchAsync();
            await fromRows.Runner.RunBatchAsync();
            foreach (var view in Views)
            {
                var a = await ReadSink(Dir("blocks", view));
                var b = await ReadSink(Dir("rows", view));
                Assert.True(Same(a, b), $"batch {batch} view {view}:\nblocks {Show(a)}\nrows   {Show(b)}");
                Assert.NotEmpty(a);
            }

            // The first batch's write is the full one: every view from blocks, none by rows.
            Assert.Equal(Views.Length, fromBlocks.Runner.ViewBlockWrites);
            Assert.Equal(0, fromRows.Runner.ViewBlockWrites);
            Assert.Equal(0, fromBlocks.Runner.ViewBlockFallbacks);
            if (batch == 0)
            {
                Assert.Equal(native, fromBlocks.Runner.LastViewBuildNative);
                if (batchRows > 0 || batchBytes > 0)
                {
                    Assert.True(fromBlocks.Runner.LastViewBlockBatches > 1, $"batches {fromBlocks.Runner.LastViewBlockBatches}");
                }
            }
            versions.Add(NextVersion(rng, live, 15));
        }

        foreach (var o in fromBlocks.Outputs.Concat(fromRows.Outputs))
        {
            await o.DisposeAsync();
        }
    }

    /// <summary>
    /// Issue #71: a full write holds one batch. The managed buffers it reuses grow to the largest batch, not to the
    /// view: written 3 rows at a time, a view's write holds a small fraction of what the same write in one batch
    /// holds. Both leave the same table.
    /// </summary>
    [Fact]
    public async Task AStreamedWrite_ReusesOneBatchsBuffers()
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var managed = DbspNet.Persistence.Blocks.ViewArrow.UseNative(false);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        versions.Add(NextVersion(new Random(11), live, 200));

        long Held(ProgramRunner r) => r.LastOutputBufferBytes;
        var (whole, wholeOutputs) = await Runner("whole", versions, workers: 1);
        await whole.RunBatchAsync();
        long streamedHeld;
        ProgramRunner streamed;
        List<IOutputConnector> streamedOutputs;
        using (DbspNet.Persistence.Blocks.ViewArrow.UseBatchLimits(3, 64L << 20))
        {
            (streamed, streamedOutputs) = await Runner("streamed", versions, workers: 1);
            await streamed.RunBatchAsync();
            streamedHeld = Held(streamed);
        }

        // The last view written (grp) in 3-row batches against one batch.
        Assert.Equal(1, whole.LastViewBlockBatches);
        Assert.True(streamed.LastViewBlockBatches > 10, $"batches {streamed.LastViewBlockBatches}");
        Assert.True(streamedHeld > 0 && streamedHeld * 8 < Held(whole), $"held {streamedHeld} streamed vs {Held(whole)} whole");
        foreach (var view in Views)
        {
            Assert.True(Same(await ReadSink(Dir("whole", view)), await ReadSink(Dir("streamed", view))), view);
        }

        foreach (var o in wholeOutputs.Concat(streamedOutputs))
        {
            await o.DisposeAsync();
        }
    }

    /// <summary>
    /// Issue #71: a stream merges the workers' entries in hash order, so its batches cover ascending hash ranges
    /// (the output row index concatenates each batch's run instead of merging runs). Every entry comes out,
    /// each count's copies included, whatever the batch limit. A batch keeps to the byte limit, counted as the
    /// buffers it built, validity included (only a row larger than it would make a larger one), and the entries
    /// past a shorter batch name no block of an earlier one.
    /// </summary>
    [Theory]
    [InlineData(5, 0L)]
    [InlineData(64, 0L)]
    [InlineData(1000, 100L)]
    public void AStream_MergesTheWorkers_InHashOrder(int batchRows, long batchBytes)
    {
        var keySchema = new SqlSchema([
            new SchemaColumn("k", new SqlIntegerType(false)),
            new SchemaColumn("s", new SqlVarcharType(null, true)),
        ]);
        var layout = DbspNet.Persistence.Blocks.BlockSchema.TryCreate(keySchema, new SqlSchema([]))!;
        var rng = new Random(5);
        var expected = new Dictionary<(int, string?), long>();
        var shards = new List<BlockedIndexedTrace>();
        for (var w = 0; w < 3; w++)
        {
            var rows = Enumerable.Range(0, 200).Select(i => (Row: new DbspNet.Core.Collections.StructuralRow([(w * 1000) + i, i % 7 == 0 ? null : (object)Utf8String.Of("v" + i)]), Weight: (long)rng.Next(1, 3))).ToArray();
            var trace = new BlockedIndexedTrace(layout, blockEntries: 16, blockBytes: 4096);
            trace.IntegrateEntries(rows.Length, i => rows[i].Row, _ => new DbspNet.Core.Collections.StructuralRow([]), i => rows[i].Weight);
            shards.Add(trace);
            foreach (var (row, weight) in rows)
            {
                expected[((int)row[0]!, row[1]?.ToString())] = weight;
            }
        }

        var arrow = new Apache.Arrow.Schema.Builder()
            .Field(f => f.Name("k").DataType(Apache.Arrow.Types.Int32Type.Default).Nullable(false))
            .Field(f => f.Name("s").DataType(Apache.Arrow.Types.StringType.Default).Nullable(true))
            .Build();
        using var stream = DbspNet.Persistence.Blocks.ViewStream.Open(arrow, shards, batchRows: batchRows, batchBytes: batchBytes)!;
        var seen = new Dictionary<(int, string?), long>();
        uint last = 0;
        while (stream.Next() is { } batch)
        {
            Assert.True(batch.Batch.Length <= batchRows);
            Assert.Equal(batch.Batch.Arrays.Sum(a => a.Data.Buffers.Sum(b => (long)b.Length)), batch.Bytes);
            Assert.True(batchBytes == 0 || batch.Bytes <= batchBytes, $"a batch of {batch.Batch.Length} rows holds {batch.Bytes} bytes");
            var e = batch.Entries;
            Assert.All(e.Blocks.Skip(e.Count), b => Assert.Null(b));
            for (var i = 0; i < e.Count; i++)
            {
                var hash = e.Blocks[i].Hashes[e.Indexes[i]];
                Assert.True(hash >= last, $"hash {hash} after {last}");
                last = hash;
                var key = e.Blocks[i].Key(e.Indexes[i]);
                var k = ((int)key[0]!, key[1]?.ToString());
                seen[k] = seen.GetValueOrDefault(k) + 1;
            }
        }

        Assert.False(stream.Refused);
        Assert.Equal(expected.OrderBy(p => p.Key), seen.OrderBy(p => p.Key));
    }

    /// <summary>
    /// Issue #150: entries of one hash that several workers hold are summed across them, so a worker's negative count
    /// meets the others' for the same row: a row cancelled across workers is absent, one at +2 and -1 is written once,
    /// one only negative is dropped, and rows colliding on the hash are summed apart. Nothing refuses, batches still
    /// come in hash order, and each entry written is one holding its row. A sum past a long either way refuses.
    /// </summary>
    [Fact]
    public void AStream_SumsEqualRowsAcrossTheWorkers()
    {
        var keySchema = new SqlSchema([new SchemaColumn("k", new SqlBigintType(false))]);
        var layout = DbspNet.Persistence.Blocks.BlockSchema.TryCreate(keySchema, new SqlSchema([]))!;
        var arrow = new Apache.Arrow.Schema.Builder()
            .Field(f => f.Name("k").DataType(Apache.Arrow.Types.Int64Type.Default).Nullable(false))
            .Build();
        BlockedIndexedTrace Shard(IReadOnlyList<KeyValuePair<DbspNet.Core.Collections.StructuralRow, long>> rows)
        {
            var trace = new BlockedIndexedTrace(layout, blockEntries: 16, blockBytes: 4096);
            trace.IntegrateEntries(rows.Count, i => rows[i].Key, _ => new DbspNet.Core.Collections.StructuralRow([]), i => rows[i].Value);
            return trace;
        }

        var (sources, expected) = OutputByRowsTests.SignedShards();
        using (var stream = DbspNet.Persistence.Blocks.ViewStream.Open(arrow, [.. sources.Select(s => Shard([.. s]))], batchRows: 7)!)
        {
            var seen = new Dictionary<DbspNet.Core.Collections.StructuralRow, long>();
            uint last = 0;
            while (stream.Next() is { } batch)
            {
                Assert.True(stream.Rows <= expected.Values.Sum(), $"{stream.Rows} rows streamed"); // a repeated batch ends here
                var e = batch.Entries;
                for (var i = 0; i < e.Count; i++)
                {
                    var hash = e.Blocks[i].Hashes[e.Indexes[i]];
                    Assert.True(hash >= last, $"hash {hash} after {last}");
                    last = hash;
                    var key = e.Blocks[i].Key(e.Indexes[i]);
                    Assert.Equal(key[0], ((Apache.Arrow.Int64Array)batch.Batch.Column(0)).GetValue(i));
                    seen[key] = seen.GetValueOrDefault(key) + 1;
                }
            }

            Assert.False(stream.Refused);
            Assert.Equal(
                expected.OrderBy(p => (long)p.Key[0]!).Select(p => $"{p.Key[0]}x{p.Value}"),
                seen.OrderBy(p => (long)p.Key[0]!).Select(p => $"{p.Key[0]}x{p.Value}"));
        }

        var (x, _) = OutputByRowsTests.HashCollision();
        foreach (var (a, b) in new[] { (long.MaxValue, 1L), (long.MinValue, -1L) })
        {
            using var overflow = DbspNet.Persistence.Blocks.ViewStream.Open(arrow, [Shard([new(x, a)]), Shard([new(x, b)])])!;
            Assert.Null(overflow.Next());
            Assert.True(overflow.Refused, $"{a} + {b}");
        }

        // Within a worker too: a frozen run and the rows not yet frozen sum exactly, not wrapping to a sum of the
        // other sign (dropped, or passed off as in range).
        foreach (var (a, b) in new[] { (long.MaxValue, 1L), (long.MinValue, -1L) })
        {
            using var pressure = MemoryPressure.Use(PressureLevel.Low); // the pending row stays unfrozen: at High or above every insert freezes (§5.28), and the merge refuses the overflow
            var shard = Shard([new(x, a)]);
            var pending = new DbspNet.Core.Collections.ZSetBuilder<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>();
            pending.Add(x, new DbspNet.Core.Algebra.Z64(b));
            shard.IntegrateRows(pending.Build());
            using var overflow = DbspNet.Persistence.Blocks.ViewStream.Open(arrow, [shard])!;
            Assert.Null(overflow.Next());
            Assert.True(overflow.Refused, $"runs {a} + {b}");
            Assert.Equal((Int128)a + b, Assert.Single(shard.StreamEntries()!).Weight);
        }

        // A worker's stream is consolidated on its own: a row its run and its rows not yet frozen cancel is gone, and
        // one they both hold comes once, summed.
        var (_, y) = OutputByRowsTests.HashCollision();
        var consolidated = Shard([new(x, 3), new(y, 1)]);
        var more = new DbspNet.Core.Collections.ZSetBuilder<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>();
        more.Add(x, new DbspNet.Core.Algebra.Z64(-3));
        more.Add(y, new DbspNet.Core.Algebra.Z64(4));
        consolidated.IntegrateRows(more.Build());
        var entry = Assert.Single(consolidated.StreamEntries()!);
        Assert.Equal((y, (Int128)5), (entry.Block.Key(entry.Index), entry.Weight));

        // A hash every row collides on (the trace's hash is a constant): rows summed across the workers by a lookup,
        // each worker's own runs too. Row i is +1 on worker i % 3 and on worker (i + 1) % 3, and -1 on the third for
        // every fifth row: sums 2, or 1.
        BlockedIndexedTrace Colliding(int w)
        {
            var trace = new BlockedIndexedTrace(layout, blockEntries: 16, hash: _ => 7, blockBytes: 4096);
            var rows = Enumerable.Range(0, 3000)
                .Select(i => (Row: new DbspNet.Core.Collections.StructuralRow((long)i), Weight: i % 3 == w || (i + 1) % 3 == w ? 1L : i % 5 == 0 ? -1L : 0L))
                .Where(r => r.Weight != 0)
                .ToArray();
            trace.IntegrateEntries(rows.Length / 2, i => rows[i].Row, _ => new DbspNet.Core.Collections.StructuralRow([]), i => rows[i].Weight);
            trace.IntegrateEntries(rows.Length - rows.Length / 2, i => rows[(rows.Length / 2) + i].Row, _ => new DbspNet.Core.Collections.StructuralRow([]), i => rows[(rows.Length / 2) + i].Weight);
            return trace;
        }

        using (var bucket = DbspNet.Persistence.Blocks.ViewStream.Open(arrow, [.. Enumerable.Range(0, 3).Select(Colliding)], batchRows: 64)!)
        {
            var counts = new Dictionary<long, long>();
            while (bucket.Next() is { } batch)
            {
                var k = (Apache.Arrow.Int64Array)batch.Batch.Column(0);
                for (var i = 0; i < batch.Batch.Length; i++)
                {
                    counts[k.GetValue(i)!.Value] = counts.GetValueOrDefault(k.GetValue(i)!.Value) + 1;
                }
            }

            Assert.False(bucket.Refused);
            Assert.Equal(3000, counts.Count);
            Assert.All(counts, p => Assert.Equal(p.Key % 5 == 0 ? 1 : 2, p.Value));
        }
    }

    /// <summary>
    /// Issue #71: a batch's byte cut counts the validity bitmaps. Eight nullable int columns, with nulls in every
    /// column of some batches: left out, their bits (a byte per row) would take a 4,000-byte batch past its limit
    /// (design-memory-limits.md §7.6). Every tenth row is held 40 times, so the cut also splits an entry's copies
    /// (a cut that took them all would overshoot).
    /// </summary>
    [Fact]
    public void ABatchsByteCut_CountsItsValidityBitmaps()
    {
        const int columns = 8;
        static long Weight(int i) => i % 10 == 0 ? 40 : 1;
        var keySchema = new SqlSchema([.. Enumerable.Range(0, columns).Select(c => new SchemaColumn("c" + c, new SqlIntegerType(true)))]);
        var layout = DbspNet.Persistence.Blocks.BlockSchema.TryCreate(keySchema, new SqlSchema([]))!;
        var rows = Enumerable.Range(0, 2000)
            .Select(i => new DbspNet.Core.Collections.StructuralRow([.. Enumerable.Range(0, columns).Select(c => (i + c) % 5 == 0 ? null : (object)(i * columns + c))]))
            .ToArray();
        var trace = new BlockedIndexedTrace(layout, blockEntries: 64, blockBytes: 16384);
        trace.IntegrateEntries(rows.Length, i => rows[i], _ => new DbspNet.Core.Collections.StructuralRow([]), Weight);
        var builder = new Apache.Arrow.Schema.Builder();
        for (var c = 0; c < columns; c++)
        {
            builder.Field(f => f.Name("c" + c).DataType(Apache.Arrow.Types.Int32Type.Default).Nullable(true));
        }

        using var stream = DbspNet.Persistence.Blocks.ViewStream.Open(builder.Build(), [trace], batchRows: 1 << 20, batchBytes: 4000)!;
        long total = 0;
        var allNull = 0;
        while (stream.Next() is { } batch)
        {
            Assert.Equal(batch.Batch.Arrays.Sum(a => a.Data.Buffers.Sum(b => (long)b.Length)), batch.Bytes);
            Assert.True(batch.Bytes <= 4000, $"a batch of {batch.Batch.Length} rows holds {batch.Bytes} bytes");
            allNull += batch.Batch.Arrays.All(a => a.NullCount > 0) ? 1 : 0;
            total += batch.Batch.Length;
        }

        Assert.False(stream.Refused);
        Assert.Equal(Enumerable.Range(0, rows.Length).Sum(i => Weight(i)), total);
        Assert.True(allNull > 0, "no batch has nulls in every column");
    }

    /// <summary>
    /// Issue #71: managed output buffers are reused best-fit, whatever order a batch asks for them in (views of
    /// other shapes share them), each comes back zeroed, no request takes an array more than twice its size, and
    /// what is held is what the last batch used and this one's new arrays: memory bounded by bytes, not counts.
    /// </summary>
    [Fact]
    public void OutputBuffers_AreReusedBestFit_Zeroed_AndBounded()
    {
        using var buffers = new DbspNet.Persistence.Blocks.ViewArrow.OutputBuffers(native: false);
        static byte[] ArrayOf(Memory<byte> m) =>
            System.Runtime.InteropServices.MemoryMarshal.TryGetArray<byte>(m, out var segment) ? segment.Array! : throw new InvalidOperationException();

        buffers.NextBatch();
        var first = new[] { 100, 50, 10 }.Select(n => buffers.Allocate(n)).ToArray();
        foreach (var m in first)
        {
            m.Span.Fill(0xAB);
        }

        var arrays = first.Select(ArrayOf).ToHashSet();
        buffers.NextBatch();
        var second = new[] { 10, 100, 50 }.Select(n => buffers.Allocate(n)).ToArray();
        Assert.All(second, m => Assert.Contains(ArrayOf(m), arrays));
        Assert.Equal(new[] { 10, 100, 50 }, second.Select(m => ArrayOf(m).Length));
        Assert.All(second, m => Assert.True(m.Span.IndexOfAnyExcept((byte)0) < 0, "a reused buffer was not cleared"));

        // A request takes no array more than twice its size: 20 takes neither the 50 nor the 100 (a new one), 40 takes the 50.
        buffers.NextBatch();
        var third = new[] { 20, 40 }.Select(n => buffers.Allocate(n)).ToArray();
        Assert.Equal(new[] { 20, 50 }, third.Select(m => ArrayOf(m).Length));

        // Arrays the last batch did not use go at the next: held is what the last batch used, and this one's new arrays.
        buffers.NextBatch();
        var large = ArrayOf(buffers.Allocate(400));
        _ = buffers.Allocate(5);
        Assert.Equal(20 + 50 + 400 + 5, buffers.HeldBytes);

        // A rotation that used nothing (the Next that finds a view's end) keeps the arrays: the next view's first
        // batch reuses them rather than allocating its own.
        buffers.NextBatch();
        buffers.NextBatch();
        Assert.Equal(400 + 5, buffers.HeldBytes);
        Assert.Same(large, ArrayOf(buffers.Allocate(300)));
    }

    /// <summary>
    /// Issue #71: a view found unreadable from its blocks after batches were written (a negative count on some worker,
    /// simulated at the second batch) is written by rows instead, as a first write. The abandoned session's files are
    /// deleted, not left behind uncommitted, and the table is the row path's, as are the incremental batches after it.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task ARefusalPartWay_AbandonsTheStreamedWrite_AndWritesByRows(int workers)
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var limits = DbspNet.Persistence.Blocks.ViewArrow.UseBatchLimits(5, 64L << 20);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(21);
        versions.Add(NextVersion(rng, live, 60));
        var fromBlocks = await Runner("refused", versions, workers, smallFiles: true);
        var fromRows = await Runner("rows", versions, workers);
        fromRows.Runner.ViewBlocks = false;
        var batchesSeen = 0;
        fromBlocks.Runner.BeforeViewBatch = (_, _) => batchesSeen++;
        using (DbspNet.Persistence.Blocks.ViewArrow.UseRefusalAtBatch(2))
        {
            await fromBlocks.Runner.RunBatchAsync();
        }

        await fromRows.Runner.RunBatchAsync();
        // The refusal at the second batch refuses the row stream too (design-memory-limits.md §7.7), so each view goes
        // from blocks to rows to one whole-view call, and its first batch went to both sessions before the refusals.
        Assert.Equal(Views.Length, fromBlocks.Runner.ViewBlockFallbacks);
        Assert.Equal(Views.Length, fromBlocks.Runner.ViewRowFallbacks);
        Assert.Equal(0, fromBlocks.Runner.ViewBlockWrites);
        Assert.Equal(0, fromBlocks.Runner.ViewRowWrites);
        Assert.Equal(2 * Views.Length, batchesSeen);
        for (var batch = 0; batch < 3; batch++)
        {
            foreach (var view in Views)
            {
                var a = await ReadSink(Dir("refused", view));
                Assert.True(Same(a, await ReadSink(Dir("rows", view))), $"batch {batch} view {view}: {Show(a)}");
                Assert.Empty(await UncommittedFiles(Dir("refused", view)));
            }

            versions.Add(NextVersion(rng, live, 15));
            await fromBlocks.Runner.RunBatchAsync();
            await fromRows.Runner.RunBatchAsync();
        }

        foreach (var o in fromBlocks.Outputs.Concat(fromRows.Outputs))
        {
            await o.DisposeAsync();
        }
    }

    /// <summary>
    /// Issue #71 and docs/design-memory-limits.md §6.3: an out-of-memory part way through a streamed full write is the
    /// output write's budget error, which names the batch in flight and poisons nothing. The session is abandoned:
    /// nothing is committed and its files are deleted. The next batch writes the whole view again, and the table is
    /// the row path's.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task AnOutOfMemoryPartWay_IsTheBudgetError_LeavesNoFiles_AndTheRetryWritesTheView(int workers)
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var limits = DbspNet.Persistence.Blocks.ViewArrow.UseBatchLimits(5, 64L << 20);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(31);
        versions.Add(NextVersion(rng, live, 60));
        var fromBlocks = await Runner("oom", versions, workers, smallFiles: true);
        var fromRows = await Runner("rows", versions, workers);
        fromRows.Runner.ViewBlocks = false;
        var armed = true;
        var filesBeforeAbandon = 0;
        fromBlocks.Runner.BeforeViewBatch = (view, batch) =>
        {
            if (armed && view == "bag" && batch == 3)
            {
                armed = false;
                filesBeforeAbandon = Directory.EnumerateFiles(Dir("oom", "bag"), "*.parquet", SearchOption.AllDirectories).Count();
#pragma warning disable CA2201 // an injected out-of-memory, as the memory-limit tests raise
                throw new OutOfMemoryException("injected: out of memory building a batch");
#pragma warning restore CA2201
            }
        };

        var e = await Assert.ThrowsAsync<DbspNet.Core.Circuit.DbspMemoryBudgetException>(async () => await fromBlocks.Runner.RunBatchAsync());
        Assert.Equal(DbspNet.Core.Circuit.MemoryBudgetPhase.OutputWrite, e.Phase);
        Assert.Equal("bag", e.View);
        Assert.Contains("In flight: batch 3 of its full write", e.Message, StringComparison.Ordinal);
        Assert.Contains("5 rows", e.Message, StringComparison.Ordinal);
        Assert.Contains("one batch at a time", e.Message, StringComparison.Ordinal);
        Assert.False(fromBlocks.Runner.Poisoned);

        // The bag's session was abandoned: no commit names its rows, and the files it wrote (on disk before it was
        // abandoned) are gone.
        Assert.True(filesBeforeAbandon > 0, "the streamed write had no file on disk yet");
        Assert.Empty(await ReadSink(Dir("oom", "bag")));
        Assert.Empty(await UncommittedFiles(Dir("oom", "bag")));

        // The retry, with memory: every view's sink equals the row path's.
        await fromRows.Runner.RunBatchAsync();
        versions.Add(NextVersion(rng, live, 15));
        await fromBlocks.Runner.RunBatchAsync();
        await fromRows.Runner.RunBatchAsync();
        foreach (var view in Views)
        {
            Assert.True(Same(await ReadSink(Dir("oom", view)), await ReadSink(Dir("rows", view))), view);
            Assert.Empty(await UncommittedFiles(Dir("oom", view)));
        }

        foreach (var o in fromBlocks.Outputs.Concat(fromRows.Outputs))
        {
            await o.DisposeAsync();
        }
    }

    /// <summary>
    /// Issue #71 review: an out-of-memory building a batch, before any size is known, is the budget error naming
    /// that batch as being built, not the batch before it with its sizes.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task AnOutOfMemoryBuildingABatch_NamesThatBatch(int workers)
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        using var limits = DbspNet.Persistence.Blocks.ViewArrow.UseBatchLimits(5, 64L << 20);
        var live = new List<object?[]>();
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>> { NextVersion(new Random(41), live, 60) };
        var fromBlocks = await Runner("build", versions, workers);
        DbspNet.Core.Circuit.DbspMemoryBudgetException e;
        using (DbspNet.Persistence.Blocks.ViewArrow.UseOutOfMemoryAtBatch(3))
        {
            e = await Assert.ThrowsAsync<DbspNet.Core.Circuit.DbspMemoryBudgetException>(async () => await fromBlocks.Runner.RunBatchAsync());
        }

        Assert.Equal(DbspNet.Core.Circuit.MemoryBudgetPhase.OutputWrite, e.Phase);
        Assert.Contains("In flight: batch 3 of its full write", e.Message, StringComparison.Ordinal);
        var inFlight = e.Message.Split('\n').Single(l => l.StartsWith("In flight:", StringComparison.Ordinal));
        Assert.EndsWith("being built (its size is not known yet).", inFlight, StringComparison.Ordinal);

        // So is the first batch's, built before the sink is called.
        var first = await Runner("build-first", versions, workers);
        using (DbspNet.Persistence.Blocks.ViewArrow.UseOutOfMemoryAtBatch(1))
        {
            e = await Assert.ThrowsAsync<DbspNet.Core.Circuit.DbspMemoryBudgetException>(async () => await first.Runner.RunBatchAsync());
        }

        Assert.Contains("In flight: batch 1 of its full write", e.Message, StringComparison.Ordinal);
        Assert.Contains("being built", e.Message, StringComparison.Ordinal);
        foreach (var o in fromBlocks.Outputs.Concat(first.Outputs))
        {
            await o.DisposeAsync();
        }
    }

    /// <summary>
    /// Issue #71 review: the runner fails after a sink committed its write (its own bookkeeping, here an injected
    /// out-of-memory). The sink holds the write and counted it done; the runner resets it, so the retry's whole view
    /// is a first write (truncate) and not a change appended to what the sink holds. Streamed from blocks, streamed by
    /// rows, and whole (a table the streamed append refuses): a streamed retry's begin truncates whatever the sink
    /// holds, so only the whole write shows a sink left unreset.
    /// </summary>
    [Theory]
    [InlineData(1, true, false)]
    [InlineData(1, false, false)]
    [InlineData(1, false, true)]
    [InlineData(3, true, false)]
    [InlineData(3, false, false)]
    [InlineData(3, false, true)]
    public async Task AFailureAfterTheSinkCommits_ResetsTheSink_AndTheRetryRewritesTheView(int workers, bool viewBlocks, bool whole)
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(51);
        versions.Add(NextVersion(rng, live, 40));
        var failed = await Runner("failed", versions, workers, refuseStreamed: whole);
        var fromRows = await Runner("rows", versions, workers);
        failed.Runner.ViewBlocks = viewBlocks;
        fromRows.Runner.ViewBlocks = false;
        var armed = true;
        failed.Runner.AfterSinkCommit = view =>
        {
            if (armed && view == "bag")
            {
                armed = false;
#pragma warning disable CA2201 // an injected out-of-memory, as the memory-limit tests raise
                throw new OutOfMemoryException("injected: out of memory after the sink committed");
#pragma warning restore CA2201
            }
        };

        await Assert.ThrowsAsync<DbspNet.Core.Circuit.DbspMemoryBudgetException>(async () => await failed.Runner.RunBatchAsync());
        Assert.False(failed.Runner.Poisoned);
        await fromRows.Runner.RunBatchAsync();
        for (var batch = 0; batch < 3; batch++)
        {
            versions.Add(NextVersion(rng, live, 15));
            await failed.Runner.RunBatchAsync();
            await fromRows.Runner.RunBatchAsync();
            foreach (var view in Views)
            {
                var a = await ReadSink(Dir("failed", view));
                Assert.True(Same(a, await ReadSink(Dir("rows", view))), $"batch {batch} view {view}: {Show(a)}");
            }
        }

        foreach (var o in failed.Outputs.Concat(fromRows.Outputs))
        {
            await o.DisposeAsync();
        }
    }

    /// <summary>
    /// Issue #71 review: a sink that cannot take a streamed write (engineered-wood's streamed append refuses the table)
    /// declines it before anything is staged, and the row path writes the view as a first write; the tables then hold
    /// what the row path's hold, batch after batch.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task ARefusedStreamedAppend_IsDeclined_AndTheViewIsWrittenByRows(int workers)
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        var live = new List<object?[]>();
        var rng = new Random(61);
        versions.Add(NextVersion(rng, live, 40));
        var declined = await Runner("declined", versions, workers, refuseStreamed: true);
        var fromRows = await Runner("rows", versions, workers);
        fromRows.Runner.ViewBlocks = false;
        for (var batch = 0; batch < 4; batch++)
        {
            await declined.Runner.RunBatchAsync();
            await fromRows.Runner.RunBatchAsync();
            foreach (var view in Views)
            {
                var a = await ReadSink(Dir("declined", view));
                Assert.True(Same(a, await ReadSink(Dir("rows", view))), $"batch {batch} view {view}: {Show(a)}");
                Assert.Empty(await UncommittedFiles(Dir("declined", view)));
            }

            versions.Add(NextVersion(rng, live, 15));
        }

        Assert.Equal(Views.Length, declined.Runner.ViewBlockDeclines);
        Assert.Equal(0, declined.Runner.ViewBlockWrites);
        foreach (var o in declined.Outputs.Concat(fromRows.Outputs))
        {
            await o.DisposeAsync();
        }
    }

    /// <summary>
    /// Issue #71 review: Incremental mode finds a row by where it was written, and a partitioned table's write splits
    /// rows by partition, so its deletes would remove other rows. An existing partitioned table is refused at bind,
    /// as one without deletion vectors is.
    /// </summary>
    [Fact]
    public async Task APartitionedTable_IsRefusedInIncrementalMode()
    {
        var dir = Dir("partitioned", "pv");
        var arrow = new Apache.Arrow.Schema.Builder()
            .Field(new Field("s", Apache.Arrow.Types.StringType.Default, true))
            .Field(new Field("k", Apache.Arrow.Types.Int32Type.Default, false))
            .Build();
        using (await DeltaTable.CreateAsync(new LocalTableFileSystem(dir), arrow, partitionColumns: ["k"], enableDeletionVectors: true))
        {
        }

        var output = new DeltaOutputConnector("pv", dir, OutputMode.Incremental);
        var schema = new SqlSchema([
            new SchemaColumn("s", new SqlVarcharType(null, true)),
            new SchemaColumn("k", new SqlIntegerType(false)),
        ]);
        var e = await Assert.ThrowsAsync<InvalidOperationException>(async () => await output.BindSchemaAsync(schema, CancellationToken.None));
        Assert.Contains("is partitioned", e.Message, StringComparison.Ordinal);
        await output.DisposeAsync();
    }

    /// <summary>
    /// Issue #71: a view with no rows at its first write still takes the streamed write: the session commits the
    /// truncate alone, with no data file, and the rows that come later arrive as incremental batches.
    /// </summary>
    [Fact]
    public async Task AnEmptyView_IsAStreamedWriteOfNoBatches()
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        string[] sql = ["CREATE TABLE r (k INT NOT NULL, b BIGINT, s VARCHAR)", "CREATE VIEW late AS SELECT k, s FROM r WHERE k > 100"];
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>> { new[] { (new object?[] { 1, 2L, "a" }, 1L) } };
        var dir = Dir("empty", "late");
        var output = new DeltaOutputConnector("late", dir, OutputMode.Incremental);
        var program = SqlProgram.Compile(sql, new HashSet<string>(["late"], StringComparer.Ordinal));
        var runner = await ProgramRunner.CreateAsync(program, [new FakeInputConnector("r", Input(), versions)], [output]);
        await runner.RunBatchAsync();
        Assert.Equal(1, runner.ViewBlockWrites);
        Assert.Equal(0, runner.LastViewBlockBatches);
        Assert.Empty(await ReadSink(dir));
        Assert.Empty(Directory.EnumerateFiles(dir, "*.parquet", SearchOption.AllDirectories));

        versions.Add(new[] { (new object?[] { 101, 3L, "b" }, 1L), (new object?[] { 102, null, null }, 1L) });
        await runner.RunBatchAsync();
        Assert.Equal(new Dictionary<string, long> { ["101|'b'"] = 1, ["102|<null>"] = 1 }, await ReadSink(dir));
        await output.DisposeAsync();
    }

    /// <summary>
    /// Issue #71: a failure after a streamed write's commit but before it counts as done (an out-of-memory error
    /// writing the output trace, say) leaves the write unstarted: the runner's retry is a first write again, which
    /// replaces what the commit wrote, rather than a refusal to begin one. Retried streamed (from blocks or by rows),
    /// the begin truncates whatever was written; retried whole (a table the streamed append refuses), the first write
    /// truncates only if the connector forgot the failed write, else it appends the view to what the commit wrote.
    /// </summary>
    [Theory]
    [InlineData("blocks")]
    [InlineData("rows")]
    [InlineData("whole")]
    public async Task AFailureAfterTheCommit_LeavesTheWriteToRedo(string retry)
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 8, blockEntries: 4, view: true);
        string[] sql = ["CREATE TABLE r (k INT NOT NULL, b BIGINT, s VARCHAR)", "CREATE VIEW v AS SELECT k, s FROM r"];
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>> { new[] { (new object?[] { 1, 2L, "a" }, 1L) } };
        var dir = Dir("aftercommit", "v");
        var armed = true;
        var output = new DeltaOutputConnector("v", dir, OutputMode.Incremental)
        {
            AfterViewCommit = () =>
            {
                if (armed)
                {
                    armed = false;
#pragma warning disable CA2201 // an injected out-of-memory, as the memory-limit tests raise
                    throw new OutOfMemoryException("injected: out of memory after the commit");
#pragma warning restore CA2201
                }
            },
        };
        var program = SqlProgram.Compile(sql, new HashSet<string>(["v"], StringComparer.Ordinal));
        var runner = await ProgramRunner.CreateAsync(program, [new FakeInputConnector("r", Input(), versions)], [output]);
        var e = await Assert.ThrowsAsync<DbspNet.Core.Circuit.DbspMemoryBudgetException>(async () => await runner.RunBatchAsync());
        Assert.Equal(DbspNet.Core.Circuit.MemoryBudgetPhase.OutputWrite, e.Phase);

        versions.Add(new[] { (new object?[] { 3, 4L, "b" }, 1L) });
        runner.ViewBlocks = retry == "blocks";
        output.RefuseStreamedAppend = retry == "whole";
        await runner.RunBatchAsync();
        Assert.Equal(retry == "blocks" ? 1 : 0, runner.ViewBlockWrites);
        Assert.Equal(retry == "rows" ? 1 : 0, runner.ViewRowWrites);
        Assert.Equal(new Dictionary<string, long> { ["1|'a'"] = 1, ["3|'b'"] = 1 }, await ReadSink(dir));
        Assert.Empty(await UncommittedFiles(dir));
        await output.DisposeAsync();
    }

    // Data files on disk that no commit of the table ever added: what an abandoned write would leave behind.
    internal static async Task<List<string>> UncommittedFiles(string dir)
    {
        var added = new HashSet<string>(StringComparer.Ordinal);
        foreach (var file in Directory.EnumerateFiles(Path.Combine(dir, "_delta_log"), "*.json"))
        {
            foreach (var line in await File.ReadAllLinesAsync(file))
            {
                using var doc = System.Text.Json.JsonDocument.Parse(line);
                if (doc.RootElement.TryGetProperty("add", out var add))
                {
                    added.Add(Uri.UnescapeDataString(add.GetProperty("path").GetString()!));
                }
            }
        }

        return Directory.EnumerateFiles(dir, "*.parquet", SearchOption.AllDirectories)
            .Select(f => Path.GetRelativePath(dir, f).Replace('\\', '/'))
            .Where(f => !added.Contains(f))
            .ToList();
    }

    // Tiny files and row groups: a streamed write puts files on disk batch by batch, before it completes, so an
    // abandoned one has files of its own to delete.
    internal static DeltaTableOptions SmallFiles(DeltaTableOptions o) =>
        o with { TargetFileSize = 1, ParquetWriteOptions = o.ParquetWriteOptions with { RowGroupMaxRows = 2 } };

    private async Task<(ProgramRunner Runner, List<IOutputConnector> Outputs)> Runner(
        string arm, List<IReadOnlyList<(object?[] Row, long Weight)>> versions, int workers, bool smallFiles = false,
        bool refuseStreamed = false)
    {
        var outputs = Views.Select(v => (IOutputConnector)new DeltaOutputConnector(v, Dir(arm, v), OutputMode.Incremental)
        {
            AdjustOptions = smallFiles ? SmallFiles : null,
            RefuseStreamedAppend = refuseStreamed,
        }).ToList();
        IInputConnector[] inputs = [new FakeInputConnector("r", Input(), versions)];
        ProgramRunner runner;
        if (workers == 1)
        {
            var program = SqlProgram.Compile(Sql, new HashSet<string>(Views, StringComparer.Ordinal));
            runner = await ProgramRunner.CreateAsync(program, inputs, outputs);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(Sql, new HashSet<string>(Views, StringComparer.Ordinal), workers, out var parallel));
            runner = await ProgramRunner.CreateAsync(parallel!, inputs, outputs);
        }

        _runners.Add(runner);
        return (runner, outputs);
    }

    // Each row of the table, every column formatted from its Arrow bytes, with its count.
    internal static async Task<Dictionary<string, long>> ReadSink(string dir)
    {
        var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(dir), cancellationToken: CancellationToken.None);
        var map = new Dictionary<string, long>(StringComparer.Ordinal);
        await foreach (var batch in table.ReadAllAsync(null, CancellationToken.None))
        {
            for (var i = 0; i < batch.Length; i++)
            {
                var key = FormatRow(batch, i);
                map[key] = map.GetValueOrDefault(key) + 1;
            }
        }

        table.Dispose();
        return map;
    }

    // Row i of the batch, every column formatted from its Arrow bytes.
    internal static string FormatRow(RecordBatch batch, int i)
    {
        var cells = new string[batch.ColumnCount];
        for (var c = 0; c < batch.ColumnCount; c++)
        {
            var column = batch.Column(c);
            cells[c] = column.IsNull(i) ? "<null>" : column switch
            {
                StringArray a => "'" + a.GetString(i) + "'",
                Int32Array a => a.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
                Int64Array a => a.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
                DoubleArray a => BitConverter.DoubleToInt64Bits(a.GetValue(i)!.Value).ToString("x", System.Globalization.CultureInfo.InvariantCulture),
                FloatArray a => BitConverter.SingleToInt32Bits(a.GetValue(i)!.Value).ToString("x", System.Globalization.CultureInfo.InvariantCulture),
                BooleanArray a => a.GetValue(i)!.Value ? "T" : "F",
                Date32Array a => "d" + a.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
                Time64Array a => "h" + a.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
                TimestampArray a => "t" + a.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
                Decimal128Array a => "x" + Convert.ToHexString(a.ValueBuffer.Span.Slice((a.Offset + i) * 16, 16)),
                var other => throw new InvalidOperationException($"unexpected column type {other.GetType().Name}"),
            };
        }

        return string.Join("|", cells);
    }

    internal static bool Same(Dictionary<string, long> a, Dictionary<string, long> b) =>
        a.Count == b.Count && a.All(kv => b.TryGetValue(kv.Key, out var v) && v == kv.Value);

    internal static string Show(Dictionary<string, long> m) =>
        string.Join(", ", m.OrderBy(e => e.Key, StringComparer.Ordinal).Take(40).Select(e => $"{e.Key}:{e.Value}"));
}

/// <summary>
/// Issue #71 review: a stream over a spilled view does not keep the view's bodies alive. Its run cursors hold the
/// runs, as the trace does, but a run holds file blocks (handles), and a cursor holds only its current block's
/// body: once the cache evicts a body and the stream has moved past it, it can be collected while the stream is
/// open. Serial: sets the process-wide cache budget and spiller.
/// </summary>
[Collection(nameof(DbspNet.Tests.Persistence.BlockedCheckpointTests))]
public sealed class ViewStreamOverSpilledRunsTests
{
    [Fact]
    public void AStreamOverSpilledRuns_LetsThePassedBodiesGo()
    {
        var savedSpiller = BlockAccess.Spiller;
        var savedBudget = DbspNet.Persistence.Blocks.BlockCache.Budget;
        var dir = Path.Combine(Path.GetTempPath(), "dbspnet-stream-spilled-" + Guid.NewGuid().ToString("N"));
        DbspNet.Persistence.Blocks.BlockCache.Budget = 1; // every admitted body is evicted at once
        BlockAccess.Spiller = new DbspNet.Persistence.Blocks.RunSpiller(dir, 0);
        try
        {
            Stream(out var passed, out var alive, out var spilledBlocks);
            Assert.True(spilledBlocks >= 20, $"only {spilledBlocks} file blocks");
            Assert.True(passed >= 20, $"only {passed} bodies passed");

            // The bodies of the last batch and the cursors' current blocks may still be held; the rest are gone.
            Assert.True(alive <= 4, $"{alive} of {passed} passed bodies still alive");
        }
        finally
        {
            BlockAccess.Spiller = savedSpiller;
            DbspNet.Persistence.Blocks.BlockCache.Budget = savedBudget;
            DbspNet.Persistence.Blocks.BlockCache.Clear();
            if (Directory.Exists(dir))
            {
                Directory.Delete(dir, recursive: true);
            }
        }
    }

    // Not inlined, so no local of the test's frame holds a body.
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static void Stream(out int passed, out int alive, out int spilledBlocks)
    {
        var keySchema = new SqlSchema([new SchemaColumn("k", new SqlIntegerType(false)), new SchemaColumn("s", new SqlVarcharType(null, false))]);
        var layout = DbspNet.Persistence.Blocks.BlockSchema.TryCreate(keySchema, new SqlSchema([]))!;
        var trace = new BlockedIndexedTrace(layout, blockEntries: 16, blockBytes: 4096);
        for (var tick = 0; tick < 4; tick++)
        {
            var rows = Enumerable.Range(0, 200)
                .Select(i => new DbspNet.Core.Collections.StructuralRow([(tick * 1000) + i, Utf8String.Of("v" + i)]))
                .ToArray();
            trace.IntegrateEntries(rows.Length, i => rows[i], _ => new DbspNet.Core.Collections.StructuralRow([]), _ => 1L);
        }

        Assert.All(trace.Runs, r => Assert.NotNull(r.Persisted));
        spilledBlocks = trace.Runs.Sum(r => r.Blocks.Count(b => b is DbspNet.Persistence.Blocks.LazyTraceBlock));
        var arrow = new Apache.Arrow.Schema.Builder()
            .Field(f => f.Name("k").DataType(Apache.Arrow.Types.Int32Type.Default).Nullable(false))
            .Field(f => f.Name("s").DataType(Apache.Arrow.Types.StringType.Default).Nullable(false))
            .Build();
        using var stream = DbspNet.Persistence.Blocks.ViewStream.Open(arrow, [trace], batchRows: 8)!;
        var bodies = new List<WeakReference<DbspNet.Persistence.Blocks.TraceBlock>>();
        var seen = new HashSet<DbspNet.Persistence.Blocks.TraceBlock>(ReferenceEqualityComparer.Instance);
        while (stream.Next() is { } batch)
        {
            for (var i = 0; i < batch.Entries.Count; i++)
            {
                if (seen.Add(batch.Entries.Blocks[i]))
                {
                    bodies.Add(new WeakReference<DbspNet.Persistence.Blocks.TraceBlock>(batch.Entries.Blocks[i]));
                }
            }

            seen.Clear(); // only this batch's: the set must not hold the bodies itself
        }

        Assert.False(stream.Refused);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        passed = bodies.Count;
        alive = bodies.Count(w => w.TryGetTarget(out _));
        GC.KeepAlive(stream);
    }
}
