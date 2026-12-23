// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// A run gathered from other blocks' entries (docs/design-bounded-memory.md §3h), as an output row
// index takes a view's rows: it holds what the same entries integrated as rows hold, and its blocks
// are cut as a freeze cuts rows — by bytes as well as entries, never inside a hash — so wide rows
// make small-count blocks rather than blocks of blockEntries rows.
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence.Blocks;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Persistence;

public class GatheredRunTests
{
    private static readonly Schema Key = new([
        new SchemaColumn("k", new SqlIntegerType(false)),
        new SchemaColumn("s", new SqlVarcharType(null, true)),
    ]);

    private static readonly Schema Address = new([new SchemaColumn("address", new SqlBigintType(false))]);

    [Theory]
    [InlineData(10, 1)]
    [InlineData(400, 2)]
    public void AGatheredRun_HoldsTheRowsRun_AndIsCutByBytes(int width, int seed)
    {
        var view = BlockSchema.TryCreate(Key, new Schema([]))!;
        var index = BlockSchema.TryCreate(Key, Address)!;
        var rng = new Random(seed);

        // Source blocks of view rows (keys only), in hash order as a view's runs are.
        var rows = Enumerable.Range(0, 3000)
            .Select(i => new StructuralRow([rng.Next(0, 50), rng.Next(6) == 0 ? null : (object)Utf8String.Of(new string((char)('a' + (i % 26)), rng.Next(0, width)))]))
            .OrderBy(r => (uint)r.GetHashCode())
            .ToList();
        var sources = new List<TraceBlock>();
        for (var at = 0; at < rows.Count; at += 500)
        {
            var part = rows.Skip(at).Take(500).ToArray();
            sources.Add(view.Encode(part, [.. part.Select(_ => new StructuralRow([]))], [.. part.Select(_ => 1L)], [.. part.Select(r => r.GetHashCode())], part.Length));
        }

        var blocks = sources.SelectMany(b => Enumerable.Range(0, b.Count).Select(_ => (ITraceBlock)b)).ToArray();
        var indexes = sources.SelectMany(b => Enumerable.Range(0, b.Count)).ToArray();
        var addresses = Enumerable.Range(0, rows.Count).Select(i => (long)i * 7).ToArray();

        const int BlockBytes = 4096;
        var gathered = new BlockedIndexedTrace(index, blockEntries: 1024, blockBytes: BlockBytes);
        Assert.True(gathered.IntegrateGathered(blocks, indexes, addresses));
        var byRows = new BlockedIndexedTrace(index, blockEntries: 1024, blockBytes: BlockBytes);
        byRows.IntegrateEntries(rows.Count, i => blocks[i].Key(indexes[i]), i => new StructuralRow([addresses[i]]), _ => 1);
        Assert.True(gathered.Materialize().Equals(byRows.Materialize()), "the gathered run holds other entries than the rows' run");

        // Every block but a hash's own stays within the budget plus one entry, and wide rows give
        // blocks well under blockEntries.
        var run = Assert.Single(gathered.Runs);
        foreach (var b in run.Blocks)
        {
            var bytes = Enumerable.Range(0, b.Count).Sum(i => ((ITraceBlockFormat)index).GatheredEntryBytes(Source(blocks, indexes, b, i), SourceIndex(blocks, indexes, b, i)));
            Assert.True(bytes < BlockBytes + 1024 || b.FirstHash == b.LastHash, $"a block of {b.Count} entries holds {bytes} bytes");
        }

        if (width > 100)
        {
            Assert.True(run.Blocks.Length > rows.Count / 1024 + 1, $"{run.Blocks.Length} blocks for {rows.Count} wide rows: cut by entries only");
        }
    }

    // A streamed view write (issue #71) gathers batch after batch in ascending hash order: runs are concatenated,
    // with no merge, also with mid-batch spilling on (the forced suites): a gathered run is not spilled until its
    // index commits. A batch whose hashes overlap a run's merges with it as usual. Either way the trace holds what
    // the rows integrated in one go hold.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void GatheredBatches_InHashOrder_ExtendOneRun(bool overlap)
    {
        var trace = GatherInBatches(4, overlap, out var batches);
        if (overlap)
        {
            Assert.True(trace.Concatenations < batches - 1, "an overlapping batch was concatenated");
        }
        else
        {
            Assert.Equal(batches - 1, trace.Concatenations);
            Assert.Single(trace.Runs);
        }
    }

    // Many batches: concatenating at Compact's levels copies each block reference a few times, not once per later
    // batch as extending one run batch by batch would (about 32 times each at 64 batches).
    [Fact]
    public void ManyGatheredBatches_CopyBlockReferences_AFewTimesEach()
    {
        var trace = GatherInBatches(64, overlap: false, out _);
        var blocks = trace.Runs.Sum(r => r.Blocks.Length);
        Assert.True(trace.ConcatenatedBlocks <= 10L * blocks, $"{trace.ConcatenatedBlocks} block references copied for {blocks} blocks");
        Assert.True(trace.Runs.Count <= 4, $"{trace.Runs.Count} runs after 64 batches");
    }

    // Rows gathered in batches in hash order (with overlap, the third starts back inside the second's hashes),
    // checked against the same rows integrated in one go.
    private static BlockedIndexedTrace GatherInBatches(int batches, bool overlap, out int count)
    {
        var view = BlockSchema.TryCreate(Key, new Schema([]))!;
        var index = BlockSchema.TryCreate(Key, Address)!;
        var rng = new Random(3);
        var rows = Enumerable.Range(0, 2000 * Math.Max(1, batches / 4))
            .Select(i => new StructuralRow([i, Utf8String.Of(new string('x', rng.Next(0, 20)))]))
            .GroupBy(r => (uint)r.GetHashCode()).Select(g => g.First())
            .OrderBy(r => (uint)r.GetHashCode())
            .ToList();
        var source = view.Encode([.. rows], [.. rows.Select(_ => new StructuralRow([]))], [.. rows.Select(_ => 1L)], [.. rows.Select(r => r.GetHashCode())], rows.Count);

        var trace = new BlockedIndexedTrace(index, blockEntries: 64, blockBytes: 4096);
        var size = rows.Count / batches;
        for (var b = 0; b < batches; b++)
        {
            var from = overlap && b == 2 ? (b * size) - (size / 2) : b * size;
            var to = b == batches - 1 ? rows.Count : (b + 1) * size;
            var indexes = Enumerable.Range(from, to - from).ToArray();
            var blocks = indexes.Select(_ => (ITraceBlock)source).ToArray();
            Assert.True(trace.IntegrateGathered(blocks, indexes, [.. indexes.Select(i => (long)i)]));
        }

        var expected = new BlockedIndexedTrace(index, blockEntries: 64, blockBytes: 4096);
        var all = Enumerable.Range(0, rows.Count).ToList();
        if (overlap)
        {
            all.AddRange(Enumerable.Range((2 * size) - (size / 2), size / 2));
        }

        expected.IntegrateEntries(all.Count, i => rows[all[i]], i => new StructuralRow([(long)all[i]]), _ => 1);
        Assert.True(trace.Materialize().Equals(expected.Materialize()), "the gathered batches hold other entries than the rows");
        count = batches;
        return trace;
    }

    // The source entry of gathered block b's entry i: matched by key and address order.
    private static ITraceBlock Source(ITraceBlock[] blocks, int[] indexes, ITraceBlock b, int i) =>
        blocks[Find(blocks, indexes, b, i)];

    private static int SourceIndex(ITraceBlock[] blocks, int[] indexes, ITraceBlock b, int i) =>
        indexes[Find(blocks, indexes, b, i)];

    private static int Find(ITraceBlock[] blocks, int[] indexes, ITraceBlock b, int i) =>
        (int)((long)b.Value(i)[0]! / 7);
}

/// <summary>
/// Issue #71: with mid-batch spilling on (a spiller that spills every run), gathered batches in hash order are still
/// concatenated into one run: no run is spilled until its index commits, so a later batch has a run to join rather
/// than a spilled one to merge with and read back.
/// </summary>
[Collection(nameof(BlockedCheckpointTests))] // sets the process-wide spiller
public class GatheredRunTestsUnderSpill
{
    [Fact]
    public void GatheredBatches_InHashOrder_ExtendOneRun_WhileSpillingIsOn()
    {
        var savedSpiller = BlockAccess.Spiller;
        var savedBudget = BlockCache.Budget;
        var dir = Path.Combine(Path.GetTempPath(), "dbspnet-gathered-spill-" + Guid.NewGuid().ToString("N"));
        BlockCache.Budget = 1; // as the forced suites: every body evictable, every run spillable
        BlockAccess.Spiller = new RunSpiller(dir, 0);
        try
        {
            new GatheredRunTests().GatheredBatches_InHashOrder_ExtendOneRun(overlap: false);
        }
        finally
        {
            BlockAccess.Spiller = savedSpiller;
            BlockCache.Budget = savedBudget;
            BlockCache.Clear();
            if (Directory.Exists(dir))
            {
                Directory.Delete(dir, recursive: true);
            }
        }
    }
}
