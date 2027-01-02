// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Reflection;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Persistence;

namespace DbspNet.Tests.Sql;

/// <summary>
/// The outer rows of a correlated scalar comparison are kept, within each key, in the order of the compared value
/// (<see cref="ScalarOrder.WithinKey"/>, issue #250). Answers are computed here from the raw rows; the trace's own search is held
/// against a scan of everything it was given.
/// </summary>
[Collection(nameof(BlockedCheckpointTests))] // the spill test sets the process-wide spiller and block cache
public class CorrelatedScalarOrderTests
{
    private static readonly HashSet<string> Output = ["v"];

    private static string[] Program(string where) =>
    [
        "CREATE TABLE o (id BIGINT NOT NULL, k BIGINT, amt BIGINT)",
        "CREATE TABLE i (id BIGINT NOT NULL, k BIGINT, qty BIGINT)",
        "CREATE VIEW v AS SELECT o.id, o.amt FROM o WHERE " + where,
    ];

    private const string Above = "o.amt > (SELECT SUM(i.qty) FROM i WHERE i.k = o.k)";

    private static CompiledProgram Compile(string where) => SqlProgram.Compile(Program(where), Output, ArrowSqlSnapshotCodecs.Instance);

    private static ParallelCompiledProgram Parallel(string where, int workers) =>
        SqlProgram.TryCompileParallel(Program(where), Output, workers, out var p, ArrowSqlSnapshotCodecs.Instance) ? p! : throw new InvalidOperationException();

    private static FilteredScalarJoinOp Join(RootCircuit circuit) => circuit.Operators.OfType<FilteredScalarJoinOp>().Single();

    private static object? Field(FilteredScalarJoinOp join, string name) =>
        typeof(FilteredScalarJoinOp).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(join);

    private static BlockedIndexedTrace Left(RootCircuit circuit) => Assert.IsType<BlockedGroupTrace>(Field(Join(circuit), "_leftTrace")).Trace;

    private static void CheckOrder(BlockedIndexedTrace trace)
    {
        trace.CheckRuns();
        trace.CheckValueOrder();
    }

    private static SortedDictionary<long, long?> Shown(ZSet<StructuralRow, Z64> view)
    {
        Assert.All(view, e => Assert.Equal(1, e.Value.Value));
        return new(view.ToDictionary(e => (long)e.Key[0]!, e => (long?)e.Key[1]));
    }

    public static TheoryData<string> Operators => [">", ">=", "<", "<=", "="];

    /// <summary>Groups large enough to be searched, in small runs that merge, with NULL keys and values, deletes, and scalars that
    /// become NULL.</summary>
    [Theory]
    [MemberData(nameof(Operators))]
    public void MatchesTheAnswerFromTheRows(string op)
    {
        bool Passes(long? a, long? s) => op switch { ">" => a > s, ">=" => a >= s, "<" => a < s, "<=" => a <= s, _ => a is not null && a == s };
        for (var seed = 0; seed < 12; seed++)
        {
            foreach (var (blocks, freeze, workers) in new[] { (true, 1, 0), (true, 40, 0), (true, 1, 3), (false, 1, 0) })
            {
                using var _ = TraceBlocksMode.Use(join: blocks, freezeEntries: freeze, blockEntries: 4);
                var where = $"o.amt {op} (SELECT SUM(i.qty) FROM i WHERE i.k = o.k)";
                var serial = workers == 0 ? Compile(where) : null;
                using var parallel = workers == 0 ? null : Parallel(where, workers);
                var rng = new Random(seed);
                var (outer, inner) = (new List<(long Id, long? K, long? V)>(), new List<(long Id, long? K, long? V)>());
                long id = 0;
                List<(object?[], long)> Change(List<(long Id, long? K, long? V)> rows, int inserts, int deletes, int lo, int hi)
                {
                    var change = new List<(object?[], long)>();
                    for (var n = 0; n < inserts; n++)
                    {
                        (long Id, long? K, long? V) row = (id++, rng.Next(20) == 0 ? null : rng.Next(3), rng.Next(12) == 0 ? null : rng.Next(lo, hi));
                        rows.Add(row);
                        change.Add(([row.Id, row.K, row.V], 1));
                    }

                    for (var n = 0; n < deletes && rows.Count > 0; n++)
                    {
                        var at = rng.Next(rows.Count);
                        change.Add(([rows[at].Id, rows[at].K, rows[at].V], -1));
                        rows.RemoveAt(at);
                    }

                    return change;
                }

                for (var t = 0; t < 25; t++)
                {
                    var o = Change(outer, t == 0 ? 120 : rng.Next(12), rng.Next(12), -30, 30);
                    var i = Change(inner, rng.Next(4), t % 9 == 8 ? inner.Count : rng.Next(3), -12, 14);
                    ZSet<StructuralRow, Z64> view;
                    if (serial is not null)
                    {
                        serial.Table("o").Push(o);
                        serial.Table("i").Push(i);
                        serial.Step();
                        view = serial.Outputs["v"].CurrentView;
                    }
                    else
                    {
                        parallel!.Table("o").Push(o);
                        parallel.Table("i").Push(i);
                        parallel.Step();
                        view = parallel.Outputs["v"].CurrentView;
                    }

                    long? Sum(long? k) => inner.Where(r => k is not null && r.K == k && r.V is not null).Select(r => r.V).ToList() is { Count: > 0 } qs ? qs.Sum() : null;
                    var expected = new SortedDictionary<long, long?>(outer.Where(r => Passes(r.V, Sum(r.K))).ToDictionary(r => r.Id, r => r.V));
                    Assert.True(expected.SequenceEqual(Shown(view)), $"seed {seed}, blocks {blocks}, freeze {freeze}, W={workers}, tick {t}");
                }

                if (blocks)
                {
                    Assert.All(serial is null ? parallel!.Circuit.Replicas : [serial.Circuit], c => CheckOrder(Left(c)));
                }
            }
        }
    }

    // 1,000 rows of key 1 with values 0 to 999 and as many of key 2, then a scalar of 300 each.
    private static List<(object?[], long)> TwoGroups => [.. Enumerable.Range(0, 2000).Select(n => (new object?[] { (long)n, (long)(1 + (n / 1000)), (long)(n % 1000) }, 1L))];

    private static List<(object?[], long)> TwoScalars => [([0L, 1L, 300L], 1L), ([1L, 2L, 300L], 1L)];

    /// <summary>A move reads the rows of its own key between the thresholds, and one bucket at each end.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(1 << 16)]
    public void AMove_ReadsOnlyTheRowsBetweenTheThresholds(int freezeEntries)
    {
        using var _ = TraceBlocksMode.Use(join: true, freezeEntries: freezeEntries, blockEntries: 16);
        var p = Compile(Above);
        p.Table("o").Push(TwoGroups);
        p.Table("i").Push(TwoScalars);
        p.Step();
        Assert.Equal(1398, p.Outputs["v"].CurrentView.Count);
        Assert.Equal(0, Join(p.Circuit).ScannedRows);
        p.Table("i").Push([([2L, 1L, 5L], 1L)]);
        p.Step();
        Assert.Equal(1393, p.Outputs["v"].CurrentView.Count);
        Assert.InRange(Join(p.Circuit).ScannedRows, 6, 8); // 299 or 300 to 305 or 306
    }

    /// <summary>A scalar that raises is an error of every row of its key, one whose value is NULL too.</summary>
    [Fact]
    public void AScalarThatRaises_FailsForEveryRow()
    {
        var p = Compile("o.amt > (SELECT 12 / (COUNT(*) - 2) FROM i WHERE i.k = o.k)");
        Assert.True(Assert.IsType<ScalarOrder>(Field(Join(p.Circuit), "_order")).WithinKey);
        p.Table("o").Push([.. Enumerable.Range(0, 50).Select(n => (new object?[] { (long)n, 1L, n == 0 ? null : (long)n }, 1L))]);
        p.Table("i").Push([([0L, 1L, 1L], 1L)]);
        p.Step();
        Assert.Equal(49, p.Outputs["v"].CurrentView.Count); // above -12

        // The one row left when the scalar comes to raise has a NULL value.
        p.Table("o").Push([.. Enumerable.Range(1, 49).Select(n => (new object?[] { (long)n, 1L, (long)n }, -1L))]);
        p.Table("i").Push([([1L, 1L, 1L], 1L)]);
        Assert.ThrowsAny<ArithmeticException>(p.Step);
    }

    /// <summary>A bulk change that comes in blocks is in the order of its value hashes: it must not be adopted as it is.</summary>
    [Fact]
    public void ABulkChange_ThatIsSpilled()
    {
        using var mode = TraceBlocksMode.Use(join: true);
        using var spill = SpillSettings.UseStepSpill(0);
        var p = Compile(Above);
        p.Table("o").Push(TwoGroups);
        p.Table("i").Push(TwoScalars);
        p.Step();
        CheckOrder(Left(p.Circuit));
        p.Table("i").Push([([2L, 1L, 5L], 1L)]);
        p.Step();
        Assert.Equal(1393, p.Outputs["v"].CurrentView.Count);
    }

    /// <summary>What a checkpoint or a re-shard writes keeps the order, from either kind of trace to either, and a restored trace
    /// finds its rows without reading the others.</summary>
    [Theory]
    [InlineData(2, 2, true, true)]
    [InlineData(2, 3, true, true)]
    [InlineData(4, 2, true, true)]
    [InlineData(2, 2, false, true)]
    [InlineData(2, 3, false, true)]
    [InlineData(2, 2, true, false)]
    [InlineData(2, 2, false, false)]
    public async Task ACheckpoint_KeepsTheOrder(int from, int to, bool blocksBefore, bool blocksAfter)
    {
        using var layout = StateLayout.Use(true);
        var fs = new InMemoryTableFileSystem();
        using (TraceBlocksMode.Use(join: blocksBefore, freezeEntries: 50, blockEntries: 16))
        using (var before = Parallel(Above, from))
        {
            before.Table("o").Push(TwoGroups);
            before.Table("i").Push(TwoScalars);
            before.Step();

            // Enough checkpoints, each with a change, for a managed trace's chain to be worth compacting.
            for (var n = 0; n < 12; n++)
            {
                before.Table("o").Push([([3000L + n, 1L, 290L + n], 1L)]);
                before.Step();
                await ParallelSnapshot.WriteAsync(before.Circuit, fs);
                await RunCheckpoint.WhenAllCompactedAsync();
            }

            Assert.Equal(1399, before.Outputs["v"].CurrentView.Count); // and 301
        }

        using var mode = TraceBlocksMode.Use(join: blocksAfter, freezeEntries: 50, blockEntries: 16);
        using var after = Parallel(Above, to);
        if (from != to)
        {
            await ParallelReshard.RewriteAsync(fs, after);
        }

        await ParallelSnapshot.ReadAsync(after.Circuit, fs);
        if (blocksAfter)
        {
            Assert.All(after.Circuit.Replicas, r => CheckOrder(Left(r)));
        }

        after.Table("o").Push([([0L, 1L, 0L], -1L), ([302L, 1L, 302L], -1L), ([1500L, 2L, 500L], -1L)]);
        after.Table("i").Push([([2L, 1L, 5L], 1L)]);
        after.Step();
        Assert.Equal(1392, after.Outputs["v"].CurrentView.Count); // 301 to 305 twice at 301, and 1500
        if (blocksAfter)
        {
            Assert.InRange(after.Circuit.Replicas.Sum(r => Join(r).ScannedRows), 7, 24);
        }

        after.Table("i").Push([([2L, 1L, 5L], -1L), ([0L, 1L, 300L], -1L)]);
        after.Step(); // the sum of key 1 is NULL
        Assert.Equal(698, after.Outputs["v"].CurrentView.Count);
    }

    private static readonly Schema Key = new([new SchemaColumn("k", new SqlBigintType(false))]);

    private static readonly Schema Value = new([new SchemaColumn("id", new SqlBigintType(false)), new SchemaColumn("v", new SqlBigintType(false))]);

    private static int OrderOf(IReadOnlyList<object?> row) => (int)(uint)(long)row[1]!;

    private struct Collect : ITraceVisitor
    {
        public Dictionary<(long, long), long> Rows;

        public int Visited;

        public void Row(StructuralRow value, Z64 weight)
        {
            Visited++;
            var key = ((long)value[0]!, (long)value[1]!);
            Rows[key] = Rows.GetValueOrDefault(key) + weight.Value;
        }

        public void Entry(ITraceBlock block, int index, Z64 weight) => Row(block.Value(index), weight);
    }

    private struct CountOnly : ITraceVisitor
    {
        public int Visited;

        public void Row(StructuralRow value, Z64 weight) => Visited++;

        public void Entry(ITraceBlock block, int index, Z64 weight) => Visited++;
    }

    // Random changes, and after each every key's ranges against all that was given. Small blocks by bytes, so that a key's entries
    // span many; with sharedHash, two keys have one hash.
    private static void TraceFindsItsRows(int seed, bool sharedHash, bool copy, bool floor)
    {
        var format = TraceBlockFormats.CreateOrdered(Key, Value, OrderOf)!;
        var trace = new BlockedIndexedTrace(format, freezeEntries: 30, blockEntries: 8, blockBytes: 400, hash: sharedHash ? static k => (int)((long)k[0]! / 2) : null);
        var rng = new Random(seed);
        var held = new Dictionary<(long K, long Id, long V), long>();
        for (var t = 0; t < 30; t++)
        {
            var delta = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
            for (var n = rng.Next(60); n > 0; n--)
            {
                var delete = held.Count > 0 && rng.Next(3) == 0;
                var row = delete ? held.Keys.ElementAt(rng.Next(held.Count)) : ((long)rng.Next(4), (long)rng.Next(1000), (long)rng.Next(25));
                var w = delete ? -held[row] : 1;
                delta.Add(new StructuralRow([row.Item1]), new StructuralRow([row.Item2, row.Item3]), new Z64(w));
                if ((held[row] = held.GetValueOrDefault(row) + w) == 0)
                {
                    held.Remove(row);
                }
            }

            trace.Integrate(delta.Build());
            if (floor && t == 20)
            {
                trace.DropKeysBelow(1, static k => (long)k[0]!);
                foreach (var row in held.Keys.Where(r => r.K < 1).ToList())
                {
                    held.Remove(row);
                }
            }

            for (var k = 0L; k < 5; k++)
            {
                List<(uint, uint)> ranges = [(0, 0), ((uint)rng.Next(1, 8), (uint)rng.Next(8, 12)), ((uint)rng.Next(14, 20), (uint)rng.Next(20, 40))];
                var visitor = new Collect { Rows = [] };
                trace.ProbeWithin(new StructuralRow([k]), ranges, ref visitor);
                bool In(long v) => ranges.Any(r => v >= r.Item1 && v <= r.Item2);
                var got = visitor.Rows.Where(e => e.Value != 0 && In(e.Key.Item2)).OrderBy(e => e.Key);
                var expected = held.Where(e => e.Key.K == k && In(e.Key.V)).Select(e => KeyValuePair.Create((e.Key.Id, e.Key.V), e.Value)).OrderBy(e => e.Key);
                Assert.True(expected.SequenceEqual(got), $"seed {seed}, tick {t}, key {k}, shared {sharedHash}, copy {copy}");
            }

            CheckOrder(trace);
            var some = held.Keys.FirstOrDefault();
            Assert.Equal(held.GetValueOrDefault(some), trace.GroupView(new StructuralRow([some.K])).WeightOf(new StructuralRow([some.Id, some.V])).Value);
        }

        Assert.Contains(trace.Runs, r => r.Blocks.Length > 3);
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public void TheTrace_FindsTheRowsInARange(bool sharedHash, bool copy)
    {
        var saved = BlockedIndexedTrace.CopyMerges;
        var giant = BlockedIndexedTrace.GiantGroupEntries;
        BlockedIndexedTrace.CopyMerges = copy;
        try
        {
            for (var seed = 0; seed < 24; seed++)
            {
                BlockedIndexedTrace.GiantGroupEntries = seed % 2 == 0 ? giant : 50; // merged streaming
                TraceFindsItsRows(seed, sharedHash, copy, floor: seed % 3 == 0);
            }
        }
        finally
        {
            BlockedIndexedTrace.CopyMerges = saved;
            BlockedIndexedTrace.GiantGroupEntries = giant;
        }
    }

    /// <summary>A search reads what is in the range, not the whole group.</summary>
    [Fact]
    public void TheTrace_SkipsWhatIsOutside()
    {
        var trace = new BlockedIndexedTrace(TraceBlockFormats.CreateOrdered(Key, Value, OrderOf)!, freezeEntries: 1, blockBytes: 400);
        var b = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
        foreach (var n in Enumerable.Range(0, 5000))
        {
            b.Add(new StructuralRow([1L]), new StructuralRow([(long)n, (long)n]), Z64.One);
        }

        trace.Integrate(b.Build());
        Assert.True(Assert.Single(trace.Runs).Blocks.Length > 100);
        var visitor = new Collect { Rows = [] };
        trace.ProbeWithin(new StructuralRow([1L]), [(0, 0), (900, 1100), (4990, 9000)], ref visitor);
        Assert.Equal(1 + 201 + 10, visitor.Visited);
    }

    /// <summary>Blocks of another order are not taken as they are, either way round.</summary>
    [Fact]
    public void AnOrderedFormat_AdoptsNoOther()
    {
        var (plain, ordered, other) = (
            TraceBlockFormats.Create(Key, Value)!, TraceBlockFormats.CreateOrdered(Key, Value, OrderOf)!, TraceBlockFormats.CreateOrdered(Key, Value, static r => 1)!);
        Assert.False(ordered.Adopts(plain));
        Assert.False(plain.Adopts(ordered));
        Assert.False(ordered.Adopts(other));
        Assert.True(ordered.Adopts(ordered));
        Assert.False(ordered.SameAs(plain));
    }

    private static async Task EvictingAsync(Func<Task> body)
    {
        using var layout = StateLayout.Use(true);
        var (savedBudget, savedSpiller) = (BlockCache.Budget, BlockAccess.Spiller);
        var dir = Path.Combine(Path.GetTempPath(), "dbspnet-scalarorder-test-" + Guid.NewGuid().ToString("N"));
        BlockAccess.Spiller = new RunSpiller(dir, 0);
        BlockCache.Budget = 1; // every admitted body is evicted at once
        try
        {
            await body();
        }
        finally
        {
            BlockAccess.Spiller = savedSpiller;
            BlockCache.Budget = savedBudget;
            BlockCache.Clear();
            TestDirectory.Delete(dir);
        }
    }

    /// <summary>The search reads the orders evicted blocks keep: it loads the key's first and last block and those it visits.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task ASearch_LoadsOnlyTheBlocksItVisits(bool sharedHash) => EvictingAsync(() =>
    {
        var trace = new BlockedIndexedTrace(
            TraceBlockFormats.CreateOrdered(Key, Value, OrderOf)!, freezeEntries: 1, hash: sharedHash ? static _ => 7 : null);
        var b = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
        foreach (var n in Enumerable.Range(0, 60_000))
        {
            b.Add(new StructuralRow([1L]), new StructuralRow([(long)n, (long)n]), Z64.One);
            if (sharedHash && n % 50 == 0)
            {
                b.Add(new StructuralRow([2L]), new StructuralRow([(long)n, (long)n]), Z64.One);
            }
        }

        trace.Integrate(b.Build());
        var blocks = Assert.Single(trace.Runs).Blocks;
        Assert.True(blocks.Length > 30, $"{blocks.Length} blocks");
        Assert.All(blocks, x => Assert.False(x.Resident));

        // The orders they keep are in memory, and reported; a loaded body has the same array, counted once.
        Assert.Equal(4 * trace.Memory.BlockEntries, trace.Memory.BlockBytes);
        BlockCache.Budget = 1 << 20;
        var body = Assert.IsType<TraceBlock>(blocks[0].Body);
        Assert.Equal(body.ResidentBytes, blocks[0].ResidentBytes);
        Assert.Equal(body.ResidentBytes + (4 * (trace.Memory.BlockEntries - body.Count)), trace.Memory.BlockBytes);
        BlockCache.Budget = 1;
        BlockCache.Clear();
        var visitor = new Collect { Rows = [] };
        var before = BlockCache.Admissions;
        trace.ProbeWithin(new StructuralRow([1L]), [(1700, 1701)], ref visitor);
        Assert.Equal(2, visitor.Visited);
        Assert.InRange(BlockCache.Admissions - before, 1, 4);
        return Task.CompletedTask;
    });

    /// <summary>A restored block that is evicted as soon as it is loaded keeps its order: the next move computes none.</summary>
    [Fact]
    public Task ARestoredBlock_KeepsItsOrderWhenEvicted() => EvictingAsync(async () =>
    {
        using var mode = TraceBlocksMode.Use(join: true, blockEntries: 16);
        var fs = new InMemoryTableFileSystem();
        var before = Compile(Above);
        before.Table("o").Push(TwoGroups);
        before.Table("i").Push(TwoScalars);
        before.Step();
        await Snapshot.WriteAsync(before.Circuit, fs);

        var p = Compile(Above);
        await Snapshot.ReadAsync(p.Circuit, fs);
        Assert.All(Left(p.Circuit).Runs, r => Assert.All(r.Blocks, x => Assert.False(Assert.IsType<LazyTraceBlock>(x).KeepsValueHashes)));

        // The trace alone: the program's other restored blocks compute hashes too.
        var range = (uint)ScalarOrder.HashOf(ScalarOrder.FirstValue);
        Assert.True(Computes() > 0);
        Assert.Equal(0, Computes());

        long Computes()
        {
            var start = TraceBlock.ThreadValueHashComputes;
            var visitor = new CountOnly();
            Left(p.Circuit).ProbeWithin(new StructuralRow([1L]), [(range, uint.MaxValue)], ref visitor);
            Assert.Equal(1000, visitor.Visited);
            return TraceBlock.ThreadValueHashComputes - start;
        }
    });

    /// <summary>Runs written to files and dropped from memory at once keep their order, and an evicted block is not decoded
    /// again to know it.</summary>
    [Fact]
    public void SpilledRuns_KeepTheOrder()
    {
        using var layout = StateLayout.Use(true);
        using var mode = TraceBlocksMode.Use(join: true);
        var (savedBudget, savedSpiller) = (BlockCache.Budget, BlockAccess.Spiller);
        var dir = Path.Combine(Path.GetTempPath(), "dbspnet-scalarorder-test-" + Guid.NewGuid().ToString("N"));
        BlockAccess.Spiller = new RunSpiller(dir, 0);
        BlockCache.Budget = 1; // every admitted body is evicted at once
        try
        {
            var p = Compile(Above);
            p.Table("o").Push(TwoGroups);
            p.Table("i").Push(TwoScalars);
            p.Step();
            for (var n = 0L; n < 20; n++)
            {
                p.Table("o").Push([.. Enumerable.Range(0, 100).Select(r => (new object?[] { 5000 + (n * 100) + r, 1L, 5000L + r }, 1L))]);
                p.Table("i").Push([([10 + n, 1L, 5L], 1L)]);
                p.Step();
                Assert.Equal(1398 + ((n + 1) * 95), p.Outputs["v"].CurrentView.Count);
            }

            Assert.All(Left(p.Circuit).Runs, r => Assert.NotNull(r.Persisted));
            Assert.InRange(Join(p.Circuit).ScannedRows, 20 * 6, 20 * 24);
            CheckOrder(Left(p.Circuit));

            // The trace alone: no block's order is computed from its rows again.
            var trace = new BlockedIndexedTrace(TraceBlockFormats.CreateOrdered(Key, Value, OrderOf)!, freezeEntries: 1, blockBytes: 400);
            var computed = TraceBlock.ThreadValueHashComputes;
            for (var n = 0; n < 20; n++)
            {
                var b = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
                foreach (var r in Enumerable.Range(0, 200))
                {
                    b.Add(new StructuralRow([1L]), new StructuralRow([(n * 1000L) + r, (long)r]), Z64.One);
                }

                trace.Integrate(b.Build());
                var visitor = new Collect { Rows = [] };
                trace.ProbeWithin(new StructuralRow([1L]), [(50, 59)], ref visitor);
                Assert.Equal(10 * (n + 1), visitor.Visited);
            }

            Assert.All(trace.Runs, r => Assert.All(r.Blocks, b => Assert.IsType<LazyTraceBlock>(b)));
            Assert.Equal(computed, TraceBlock.ThreadValueHashComputes);
        }
        finally
        {
            BlockAccess.Spiller = savedSpiller;
            BlockCache.Budget = savedBudget;
            BlockCache.Clear();
            TestDirectory.Delete(dir);
        }
    }
}
