// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;
using DbspNet.Core.Operators.Stateful.Aggregators;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Operators.Stateful;

/// <summary>
/// The window operators' per-partition scratch (docs/design-tpcdi-batch1.md §8g): the delta grouped
/// once into a kept buffer, store reads into lists handed back for reuse, union buffers reused across
/// partitions, and whole-partition aggregates read in place instead of through two Z-sets.
/// <list type="bullet">
///   <item>Identity: every window shape on blocked state (tiny chunks, so partitions promote and
///   chunks split and empty; a cold record), where all of the scratch lives, emits what the managed
///   state emits, every tick over inserts, deletes and partial retractions, serially and at two
///   workers. (Both arms of the temporary switch were checked equal before it was removed.)</item>
///   <item>Escape: a list a store read handed out and the reader kept is never reused, so it keeps its
///   rows after later reads; a list handed back is emptied before it is reused.</item>
///   <item>No intermediate Z-set: a whole-partition aggregate is handed the rows in place, never a
///   Z-set built from them, on managed and on blocked state.</item>
/// </list>
/// Step spill is off: a spilled delta re-reads its rows, which this does not test.
/// </summary>
public class WindowScratchTests
{
    private const string Ddl = "CREATE TABLE s (g INT NOT NULL, ts INT NOT NULL, v INT NOT NULL, d DOUBLE NOT NULL)";

    public static TheoryData<string> Queries => new()
    {
        // Whole partition: every aggregate the composite supports, integer and floating.
        "SELECT g, ts, v, SUM(v) OVER (PARTITION BY g) AS sv, COUNT(v) OVER (PARTITION BY g) AS c, " +
        "COUNT(*) OVER (PARTITION BY g) AS n, AVG(d) OVER (PARTITION BY g) AS a, SUM(d) OVER (PARTITION BY g) AS sd, " +
        "MIN(v) OVER (PARTITION BY g) AS lo, MAX(d) OVER (PARTITION BY g) AS hi FROM s",
        // Running RANGE frame with exact partials (chunks carry them).
        "SELECT g, ts, v, SUM(v) OVER w AS sv, COUNT(*) OVER w AS n, AVG(v) OVER w AS a FROM s " +
        "WINDOW w AS (PARTITION BY g ORDER BY ts)",
        // Running RANGE frame without partials (MIN/MAX, floating SUM): the ordered fold.
        "SELECT g, ts, v, MIN(v) OVER w AS lo, MAX(v) OVER w AS hi, SUM(d) OVER w AS sd FROM s " +
        "WINDOW w AS (PARTITION BY g ORDER BY ts)",
        // Descending running frame.
        "SELECT g, ts, v, SUM(v) OVER (PARTITION BY g ORDER BY ts DESC) AS sv FROM s",
        // Bounded RANGE frames.
        "SELECT g, ts, v, SUM(v) OVER w AS sv, MAX(v) OVER w AS hi, COUNT(*) OVER w AS n FROM s " +
        "WINDOW w AS (PARTITION BY g ORDER BY ts RANGE BETWEEN 3 PRECEDING AND CURRENT ROW)",
        // Positional (ROWS-like) offsets: LAG/LEAD reach a margin, FIRST/LAST_VALUE the ends.
        "SELECT g, ts, v, LAG(v) OVER w AS p, LEAD(v, 2, 0) OVER w AS nx FROM s WINDOW w AS (PARTITION BY g ORDER BY ts)",
        "SELECT g, ts, FIRST_VALUE(v) OVER (PARTITION BY g ORDER BY ts) AS fv, " +
        "LAST_VALUE(v) OVER (PARTITION BY g ORDER BY ts) AS lv FROM s",
        // Rank and TOP-K read the same store.
        "SELECT g, ts, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY ts, v) AS rn FROM s",
        "SELECT * FROM (SELECT g, ts, v, RANK() OVER (PARTITION BY g ORDER BY ts) AS r FROM s) x WHERE r <= 2",
    };

    [Theory]
    [MemberData(nameof(Queries))]
    public void Serial_BlockedState_EmitsWhatManagedStateEmits(string sql) => AssertSame(sql, workers: 1);

    [Theory]
    [MemberData(nameof(Queries))]
    public void Parallel_BlockedState_EmitsWhatManagedStateEmits(string sql) => AssertSame(sql, workers: 2);

    private static void AssertSame(string sql, int workers)
    {
        using var spill = SpillSettings.UseStepSpill(null);
        using var chunks = TraceBlocksMode.UseChunks(promoteRows: 4, chunkRows: 3);
        var on = Build(sql, workers, blocked: true);
        var off = Build(sql, workers, blocked: false);
        try
        {
            var rnd = new Random(sql.Length + workers);
            var live = new List<object?[]>();
            for (var tick = 0; tick < 30; tick++)
            {
                // A bulk tick now and then (partitions past the promotion threshold at once).
                var inserts = tick % 10 == 0 ? 40 : rnd.Next(0, 8);
                for (var i = 0; i < inserts; i++)
                {
                    // Few partitions and order values: peers, promotion, and a row inserted twice.
                    object?[] row = [rnd.Next(4), rnd.Next(12), rnd.Next(-5, 20), rnd.Next(1, 1000) / 7.0];
                    var copies = rnd.Next(4) == 0 ? 2 : 1;
                    for (var c = 0; c < copies; c++)
                    {
                        Insert(on, row);
                        Insert(off, row);
                        live.Add(row);
                    }
                }

                // Deletes, and partial retractions (one copy of a doubled row), within partitions.
                for (var k = rnd.Next(0, 6); k > 0 && live.Count > 0; k--)
                {
                    var at = rnd.Next(live.Count);
                    Delete(on, live[at]);
                    Delete(off, live[at]);
                    live.RemoveAt(at);
                }

                // Now and then a partition emptied entirely.
                if (rnd.Next(8) == 0 && live.Count > 0)
                {
                    var g = (int)live[rnd.Next(live.Count)][0]!;
                    foreach (var row in live.Where(r => (int)r[0]! == g).ToList())
                    {
                        Delete(on, row);
                        Delete(off, row);
                        live.Remove(row);
                    }
                }

                var a = Step(on);
                var b = Step(off);
                Assert.True(Same(a, b), $"tick {tick}: blocked and managed differ\n  blocked: {Show(a)}\n  managed: {Show(b)}");
            }
        }
        finally
        {
            (on as IDisposable)?.Dispose();
            (off as IDisposable)?.Dispose();
        }
    }

    private static object Build(string sql, int workers, bool blocked)
    {
        using var mode = TraceBlocksMode.Use(join: blocked, freezeEntries: 3, blockEntries: 2);
        var plan = Resolve(sql);
        if (workers == 1)
        {
            return PlanToCircuit.Compile(plan);
        }

        Assert.True(PlanToCircuit.TryCompileParallel(plan, workers, out var q));
        return q!;
    }

    private static void Insert(object q, object?[] row)
    {
        if (q is ParallelStructuralCompiledQuery p)
        {
            p.Table("s").Insert(row);
        }
        else
        {
            ((CompiledQuery)q).Table("s").Insert(row);
        }
    }

    private static void Delete(object q, object?[] row)
    {
        if (q is ParallelStructuralCompiledQuery p)
        {
            p.Table("s").Delete(row);
        }
        else
        {
            ((CompiledQuery)q).Table("s").Delete(row);
        }
    }

    private static ZSet<StructuralRow, Z64> Step(object q)
    {
        if (q is ParallelStructuralCompiledQuery p)
        {
            p.Step();
            return p.Current;
        }

        var c = (CompiledQuery)q;
        c.Step();
        return c.Current;
    }

    // Equal as Z-sets (bit-equal cells: a floating aggregate folded in another order would differ).
    private static bool Same(ZSet<StructuralRow, Z64> a, ZSet<StructuralRow, Z64> b)
    {
        var x = Consolidate(a);
        var y = Consolidate(b);
        return x.Count == y.Count && x.All(e => y.TryGetValue(e.Key, out var w) && w == e.Value);
    }

    private static Dictionary<StructuralRow, long> Consolidate(ZSet<StructuralRow, Z64> z)
    {
        var d = new Dictionary<StructuralRow, long>();
        foreach (var (row, w) in z)
        {
            d[row] = d.GetValueOrDefault(row) + w.Value;
        }

        foreach (var k in d.Where(e => e.Value == 0).Select(e => e.Key).ToList())
        {
            d.Remove(k);
        }

        return d;
    }

    private static string Show(ZSet<StructuralRow, Z64> z) =>
        string.Join("; ", Consolidate(z).Select(e => $"{e.Key} x{e.Value}").OrderBy(s => s, StringComparer.Ordinal).Take(12));

    private static LogicalPlan Resolve(string sql)
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(Ddl));
        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
    }

    // ---- No intermediate Z-set ----

    // SUM of column 0 over what it is handed, recording what kind of multiset that was.
    private sealed class RecordingSum : IAggregator<StructuralRow, StructuralRow>
    {
        public readonly List<Type> Handed = [];

        public Optional<StructuralRow> Compute(IMultiset<StructuralRow, Z64> multiset)
        {
            Handed.Add(multiset.GetType());
            long sum = 0, n = 0;
            foreach (var (row, w) in multiset)
            {
                sum += w.Value * (long)row[0]!;
                n += w.Value;
            }

            return n == 0 ? Optional<StructuralRow>.None : Optional<StructuralRow>.Some(new StructuralRow(sum));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void WholePartitionAggregate_IsHandedTheRowsInPlace(bool blocked)
    {
        using var spill = SpillSettings.UseStepSpill(null);
        var sum = new RecordingSum();
        InputHandle<ZSet<StructuralRow, Z64>>? input = null;
        OutputHandle<ZSet<StructuralRow, Z64>>? output = null;
        var circuit = DbspNet.Core.Circuit.RootCircuit.Build(b =>
        {
            var (h, s) = b.ZSetInput<StructuralRow, Z64>();
            input = h;
            output = b.Output(b.PartitionedWindowAggregate(
                s,
                row => new StructuralRow(row[1]),
                StructuralRowComparer.Instance,
                orderValueOf: null,
                preceding: null,
                descending: false,
                sum,
                aggCount: 1,
                partitionComparer: null,
                snapshotCodec: null,
                frontier: null,
                blockFormat: blocked ? BlockSchema.TryCreate(KeySchema, RowSchema) : null,
                chunkFormat: blocked ? BlockSchema.TryCreate(Schema.Empty, RowSchema) : null));
        });

        // (v, p): partition 0 holds 1, 2, 3; partition 1 holds 10.
        input!.Push(ZSet.FromEntries(new[]
        {
            (new StructuralRow(1L, 0), new Z64(1)), (new StructuralRow(2L, 0), new Z64(1)),
            (new StructuralRow(3L, 0), new Z64(1)), (new StructuralRow(10L, 1), new Z64(1)),
        }));
        circuit.Step();
        Assert.Equal(1, output!.Current.WeightOf(new StructuralRow(2L, 0, 6L)).Value);
        Assert.Equal(1, output.Current.WeightOf(new StructuralRow(10L, 1, 10L)).Value);

        // A retraction: both sides of partition 0 are aggregated, the old one from the rows in place too.
        input.Push(ZSet.FromEntries(new[] { (new StructuralRow(3L, 0), new Z64(-1)) }));
        circuit.Step();
        Assert.Equal(-1, output.Current.WeightOf(new StructuralRow(2L, 0, 6L)).Value);
        Assert.Equal(1, output.Current.WeightOf(new StructuralRow(2L, 0, 3L)).Value);

        Assert.NotEmpty(sum.Handed);
        Assert.All(sum.Handed, t => Assert.False(
            t.IsGenericType && t.GetGenericTypeDefinition() == typeof(ZSet<,>),
            $"handed a {t.Name}: a Z-set was built to aggregate"));
    }

    // ---- Store reads: a kept list is never reused; a recycled one is emptied ----

    private static readonly Schema KeySchema = new([new SchemaColumn("p", new SqlIntegerType(false))]);

    private static readonly Schema RowSchema = new([
        new SchemaColumn("v", new SqlBigintType(false)),
        new SchemaColumn("p", new SqlIntegerType(false)),
    ]);

    private static OrderedPartitionStore NewStore() =>
        new OrderedPartitionStore(
            BlockSchema.TryCreate(Schema.Empty, RowSchema)!,
            row => (long)row[0]!,
            StructuralRowComparer.Instance,
            partial: null,
            promoteAt: 4,
            chunkRows: 3,
            coldFormat: BlockSchema.TryCreate(KeySchema, RowSchema));

    // Partition p holds rows (v, p) for v in 0..size-1: 0 and 2 small, 1 and 3 large (chunks).
    private static (OrderedPartitionStore Store, int[] Sizes) Filled()
    {
        int[] sizes = [3, 12, 2, 9];
        var store = NewStore();
        var changes = new List<(StructuralRow Key, StructuralRow Row, long Weight)>();
        for (var p = 0; p < sizes.Length; p++)
        {
            for (var v = 0; v < sizes[p]; v++)
            {
                changes.Add((new StructuralRow(p), new StructuralRow((long)v, p), 1));
            }
        }

        store.Integrate(changes);
        return (store, sizes);
    }

    private static List<(StructuralRow Row, long Weight, long Value)> ReadAll(OrderedPartitionStore store, int p, bool around) =>
        around
            ? store.ReadAround(new StructuralRow(p), long.MinValue, long.MaxValue, long.MaxValue, out _, out _)
            : store.Read(new StructuralRow(p), long.MinValue, long.MaxValue, needPrefix: false, out _);

    private static void AssertPartition(List<(StructuralRow Row, long Weight, long Value)> rows, int p, int size)
    {
        Assert.Equal(size, rows.Count);
        for (var v = 0; v < size; v++)
        {
            Assert.Equal(new StructuralRow((long)v, p), rows[v].Row);
            Assert.Equal(1, rows[v].Weight);
            Assert.Equal(v, rows[v].Value);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void KeptRead_KeepsItsRows_AfterLaterReads(bool around)
    {
        var (store, sizes) = Filled();

        // A list handed back, so the store has one to reuse; the next read's list is then kept.
        store.Recycle(ReadAll(store, 0, around));
        for (var p = 0; p < sizes.Length; p++)
        {
            var kept = ReadAll(store, p, around);
            var copy = kept.ToArray();

            // Later reads of every partition, each handed back (and so reused) in turn.
            for (var q = 0; q < sizes.Length; q++)
            {
                var later = ReadAll(store, q, around);
                Assert.NotSame(kept, later);
                AssertPartition(later, q, sizes[q]);
                store.Recycle(later);
            }

            Assert.Equal(copy, kept.ToArray());
            AssertPartition(kept, p, sizes[p]);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RecycledRead_IsEmptiedAndReused(bool around)
    {
        var (store, sizes) = Filled();
        var first = ReadAll(store, 1, around);
        var allocated = store.ReadListsAllocated;
        store.Recycle(first);
        Assert.Empty(first); // handed back: it holds no row

        for (var round = 0; round < 3; round++)
        {
            for (var p = 0; p < sizes.Length; p++)
            {
                var rows = ReadAll(store, p, around);
                Assert.Same(first, rows); // the one list, reused
                AssertPartition(rows, p, sizes[p]); // nothing left from the partition before
                store.Recycle(rows);
            }
        }

        Assert.Equal(allocated, store.ReadListsAllocated);
    }

    [Fact]
    public void Slices_GroupInFirstAppearanceOrder_AndReleaseEveryReference()
    {
        var slices = new PartitionSlices<string, StructuralRow>(null);
        string[] keys = ["b", "a", "b", "c", "a", "b"];
        var rows = keys.Select((k, i) => new StructuralRow(i)).ToArray();
        slices.Begin(keys.Length);
        foreach (var k in keys)
        {
            slices.Assign(k);
        }

        slices.Seal();
        for (var i = 0; i < rows.Length; i++)
        {
            slices.Place(i, rows[i]);
        }

        Assert.Equal(3, slices.Count);
        Assert.Equal(["b", "a", "c"], Enumerable.Range(0, 3).Select(slices.Key));
        Assert.Equal([rows[0], rows[2], rows[5]], slices.Slice(0).ToArray());
        Assert.Equal([rows[1], rows[4]], slices.Slice(1).ToArray());
        Assert.Equal([rows[3]], slices.Slice(2).ToArray());

        slices.Release();
        Assert.Equal(0, slices.Count);
        for (var i = 0; i < rows.Length; i++)
        {
            Assert.Null(slices.ItemAt(i)); // no row outlives the step in the kept buffer
        }
    }
}
