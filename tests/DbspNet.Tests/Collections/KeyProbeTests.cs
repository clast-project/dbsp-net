// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Collections;

/// <summary>
/// A key row only for a new group (docs/design-tpcdi-batch1.md §8i): an index operator whose key is
/// bare columns probes its builder with the source row and builds the key row only on a miss.
/// <list type="bullet">
///   <item>Identity: grouped and joined output is the same with the probe on and off, every tick over
///   inserts, deletes and emptied groups, serially and at two workers, for every key type.</item>
///   <item>Agreement: the probe's hash is <see cref="StructuralRow.GetHashCode"/> of the key row it
///   stands for, and its match is that key row's equality, over random rows of every cell type
///   (NULLs, ±0.0 and NaN, decimals of differing scale, non-ASCII strings, boxed numerics of
///   different types).</item>
///   <item>No key per row: a row joining an existing group allocates no key row.</item>
/// </list>
/// Serial runs pin the structural compile, where the probe is. Step spill is off: a spilling builder
/// takes built keys, so it is not on the probe path.
/// </summary>
public class KeyProbeTests
{
    private const string DdlT =
        "CREATE TABLE t (id INT NOT NULL, ki INT, kb BIGINT, kd DOUBLE, ks VARCHAR, kdec DECIMAL(10, 2), kts TIMESTAMP, kbool BOOLEAN, v BIGINT NOT NULL)";

    private const string DdlU =
        "CREATE TABLE u (ki INT, kb BIGINT, kd DOUBLE, ks VARCHAR, kdec DECIMAL(10, 2), kts TIMESTAMP, kbool BOOLEAN, w BIGINT NOT NULL)";

    private static readonly string[] KeyColumns = ["ki", "kb", "kd", "ks", "kdec", "kts", "kbool"];

    public static TheoryData<string> Queries()
    {
        var q = new TheoryData<string>();
        foreach (var c in KeyColumns)
        {
            q.Add($"SELECT {c}, COUNT(*) AS n, SUM(v) AS s FROM t GROUP BY {c}");
            q.Add($"SELECT t.id, t.v, u.w FROM t JOIN u ON t.{c} = u.{c}");
        }

        // Multi-column keys, mixed types, NULLs in any position.
        q.Add("SELECT ki, ks, kd, COUNT(*) AS n, SUM(v) AS s FROM t GROUP BY ki, ks, kd");
        q.Add("SELECT kbool, kts, kdec, kb, COUNT(*) AS n FROM t GROUP BY kbool, kts, kdec, kb");
        q.Add("SELECT ks, ki, MIN(v) AS lo, MAX(v) AS hi FROM t GROUP BY ks, ki");
        q.Add("SELECT t.id, u.w FROM t JOIN u ON t.ki = u.ki AND t.ks = u.ks");
        q.Add("SELECT t.id, u.w FROM t JOIN u ON t.kd = u.kd AND t.kdec = u.kdec AND t.kbool = u.kbool");
        q.Add("SELECT t.id, u.w FROM t LEFT JOIN u ON t.kts = u.kts AND t.kb = u.kb");

        // A grouped join: the join's output is indexed again by the aggregate.
        q.Add("SELECT u.ks, COUNT(*) AS n, SUM(t.v) AS s FROM t JOIN u ON t.ki = u.ki GROUP BY u.ks");
        return q;
    }

    [Theory]
    [MemberData(nameof(Queries))]
    public void Serial_ProbeOnAndOff_EmitAlike(string sql) => AssertSame(sql, workers: 1);

    [Theory]
    [MemberData(nameof(Queries))]
    public void Parallel_ProbeOnAndOff_EmitAlike(string sql) => AssertSame(sql, workers: 2);

    // Small pools, so keys collide: equal values, NULLs, -0.0 against 0.0, NaN, non-ASCII text.
    private static readonly object?[] Ints = [null, 0, -1, 7, int.MaxValue];
    private static readonly object?[] Longs = [null, 0L, -1L, 1L << 40, long.MinValue];
    private static readonly object?[] Doubles = [null, 0.0, -0.0, 1.5, double.NaN, double.NegativeInfinity, 1e-300];
    private static readonly object?[] Strings = [null, "", "a", "héllo", "日本語", "😀", "A"];
    private static readonly object?[] Decimals = [null, "0", "-0.10", "1.20", "1.2", "99999999.99"];
    private static readonly object?[] Stamps =
        [null, new Timestamp(0), new Timestamp(-1), Timestamp.Parse("2026-05-04 12:30:45.5"), Timestamp.Parse("9999-12-31 23:59:59.999999")];

    private static readonly object?[] Bools = [null, true, false];

    private static object?[] RandomRow(Random rnd, int id)
    {
        object? Pick(object?[] from) => from[rnd.Next(from.Length)];
        return [id, Pick(Ints), Pick(Longs), Pick(Doubles), Pick(Strings), Pick(Decimals), Pick(Stamps), Pick(Bools), (long)rnd.Next(-50, 50)];
    }

    private static void AssertSame(string sql, int workers)
    {
        using var spill = SpillSettings.UseStepSpill(null);
        var on = Build(sql, workers, probe: true);
        var off = Build(sql, workers, probe: false);
        try
        {
            var rnd = new Random(sql.Length * 31 + workers);
            var liveT = new List<object?[]>();
            var liveU = new List<object?[]>();
            var id = 0;
            var usesU = sql.Contains("JOIN u", StringComparison.Ordinal);
            for (var tick = 0; tick < 24; tick++)
            {
                // A bulk tick now and then: many rows into few groups in one delta.
                var inserts = tick % 8 == 0 ? 60 : rnd.Next(0, 10);
                for (var i = 0; i < inserts; i++)
                {
                    var row = RandomRow(rnd, id++);
                    var copies = rnd.Next(5) == 0 ? 2 : 1;
                    for (var c = 0; c < copies; c++)
                    {
                        Insert(on, "t", row);
                        Insert(off, "t", row);
                        liveT.Add(row);
                    }

                    if (usesU && rnd.Next(2) == 0)
                    {
                        object?[] u = [.. row[1..8], (long)rnd.Next(100)];
                        Insert(on, "u", u);
                        Insert(off, "u", u);
                        liveU.Add(u);
                    }
                }

                // Deletes, including one copy of a doubled row.
                for (var k = rnd.Next(0, 6); k > 0 && liveT.Count > 0; k--)
                {
                    var at = rnd.Next(liveT.Count);
                    Delete(on, "t", liveT[at]);
                    Delete(off, "t", liveT[at]);
                    liveT.RemoveAt(at);
                }

                for (var k = rnd.Next(0, 3); k > 0 && liveU.Count > 0; k--)
                {
                    var at = rnd.Next(liveU.Count);
                    Delete(on, "u", liveU[at]);
                    Delete(off, "u", liveU[at]);
                    liveU.RemoveAt(at);
                }

                // Now and then every row with one int key value goes: its groups empty.
                if (rnd.Next(5) == 0 && liveT.Count > 0)
                {
                    var gone = liveT[rnd.Next(liveT.Count)][1];
                    foreach (var row in liveT.Where(r => Equals(r[1], gone)).ToList())
                    {
                        Delete(on, "t", row);
                        Delete(off, "t", row);
                        liveT.Remove(row);
                    }
                }

                var a = Step(on);
                var b = Step(off);
                Assert.True(Same(a, b), $"tick {tick}: probe on and off differ\n  on:  {Show(a)}\n  off: {Show(b)}");
            }
        }
        finally
        {
            (on as IDisposable)?.Dispose();
            (off as IDisposable)?.Dispose();
        }
    }

    // ---- The probe stands for the key row ----

    // Cells of every type a row holds, with values that are equal across representations or not:
    // ±0.0, NaN, decimals (unscaled: 12 and 120 are 1.2 and 1.20 at scales 1 and 2, unequal cells), a
    // long and an int of one value, a string and its UTF-8 form, non-ASCII text.
    private static readonly object?[] Cells =
    [
        null, 0, 1, -1, 0L, 1L, -1L, 0.0, -0.0, 1.0, double.NaN, -double.NaN, 1.5f, -0.0f, float.NaN,
        true, false, "é", "e", "日本", Utf8String.Of("é"), Utf8String.Of("日本"), Utf8String.Of(""),
        new Decimal128((Int128)12), new Decimal128((Int128)120), new Decimal128((Int128)(-10)), new Decimal128((Int128)0), new Decimal128(Int128.MaxValue / 3),
        new Timestamp(0), new Timestamp(-1), new Date32(0), new Date32(1), (short)1, (byte)1,
    ];

    [Fact]
    public void ProbeHash_IsTheKeyRowsHash_AndMatch_IsItsEquality()
    {
        var rnd = new Random(8_1);
        var checkedPairs = 0;
        var equalPairs = 0;
        for (var trial = 0; trial < 20_000; trial++)
        {
            var width = rnd.Next(1, 7);
            var row = new object?[width];
            for (var i = 0; i < width; i++)
            {
                row[i] = Cells[rnd.Next(Cells.Length)];
            }

            // 1 to 6 key columns, in any order, repeats allowed (enough to cross every hash lane).
            var columns = new int[rnd.Next(1, 7)];
            for (var i = 0; i < columns.Length; i++)
            {
                columns[i] = rnd.Next(width);
            }

            var key = new StructuralKeyColumns(columns);
            var source = new StructuralRow(row);
            var built = key.Of(source);
            Assert.Equal(built.GetHashCode(), key.HashOf(source));
            Assert.Equal(StructuralRow.ComputeHash([.. built]), key.HashOf(source));
            Assert.Equal(built, key.Of(source, key.HashOf(source)));

            // Another row: some key cells changed, often to an equal value of another representation.
            var other = (object?[])row.Clone();
            for (var i = 0; i < width; i++)
            {
                if (rnd.Next(3) == 0)
                {
                    other[i] = Cells[rnd.Next(Cells.Length)];
                }
            }

            var otherKey = key.Of(new StructuralRow(other));
            var equal = otherKey.Equals(built);
            Assert.Equal(equal, key.Matches(otherKey, source));
            Assert.True(key.Matches(built, source));
            checkedPairs++;
            equalPairs += equal ? 1 : 0;
        }

        // Both outcomes were exercised.
        Assert.InRange(equalPairs, 2_000, checkedPairs - 2_000);
    }

    [Fact]
    public void ProbeHash_AgreesAcrossEqualRepresentations()
    {
        // Values the key row's equality joins must also hash alike; the probe must agree with it either way.
        foreach (var (a, b) in new (object?, object?)[] { (0.0, -0.0), (new Decimal128((Int128)12), new Decimal128((Int128)120)), (double.NaN, double.NaN) })
        {
            var key = new StructuralKeyColumns([1, 0]);
            var ra = new StructuralRow(a, 7L);
            var rb = new StructuralRow(b, 7L);
            Assert.Equal(key.Of(ra).Equals(key.Of(rb)), key.Matches(key.Of(rb), ra));
            Assert.Equal(key.Of(ra).GetHashCode(), key.HashOf(ra));
            Assert.Equal(key.Of(rb).GetHashCode(), key.HashOf(rb));
        }
    }

    [Fact]
    public void Builder_Probed_EqualsBuilder_WithBuiltKeys_InOrder()
    {
        var rnd = new Random(5);
        var key = new StructuralKeyColumns([2, 0]);
        var probed = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
        var plain = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
        for (var i = 0; i < 5_000; i++)
        {
            var row = new StructuralRow(Cells[rnd.Next(12)], (long)rnd.Next(4), Cells[rnd.Next(Cells.Length)]);
            var w = new Z64(rnd.Next(-2, 3));
            probed.Add(key, row, row, w);
            plain.Add(key.Of(row), row, w);
        }

        var x = Groups(probed.Build());
        var y = Groups(plain.Build());
        Assert.Equal(y.Count, x.Count);
        for (var i = 0; i < y.Count; i++)
        {
            Assert.Equal(y[i].Key, x[i].Key);
            Assert.Equal(y[i].Rows, x[i].Rows);
        }
    }

    private static List<(StructuralRow Key, List<(StructuralRow, long)> Rows)> Groups(IndexedZSet<StructuralRow, StructuralRow, Z64> set)
    {
        var list = new List<(StructuralRow, List<(StructuralRow, long)>)>();
        foreach (var (k, group) in set)
        {
            var rows = new List<(StructuralRow, long)>();
            foreach (var (row, w) in group)
            {
                rows.Add((row, w.Value));
            }

            list.Add((k, rows));
        }

        return list;
    }

    // ---- No key row per row ----

    [Fact]
    public void Builder_RowsJoiningAnExistingGroup_AllocateNoKeyRow()
    {
        var key = new StructuralKeyColumns([1]);
        var rows = Enumerable.Range(0, 3).Select(g => new StructuralRow((long)g, Utf8String.Of("g" + g))).ToArray();
        var b = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
        foreach (var r in rows)
        {
            b.Add(key, r, r, Z64.One); // the three groups, built
        }

        const int n = 20_000;
        void AddAll()
        {
            for (var i = 0; i < n; i++)
            {
                var r = rows[i % 3];
                b.Add(key, r, r, Z64.One);
            }
        }

        // Once unmeasured: the runtime's one-off allocations on this thread (tier-up, OSR) land
        // here and not in the measured pass (CI arm64 once charged ~3.7 KB of them to it). They can
        // still land later (CI x64 charged 3.1 KB to the measured pass), so the cheapest of three
        // passes counts: a key row per row is 1.28 MB on every pass, a one-off only on one.
        AddAll();
        var bytes = long.MaxValue;
        for (var pass = 0; pass < 3; pass++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            AddAll();
            bytes = Math.Min(bytes, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        Assert.True(bytes < 1024, $"{bytes} B for {n} rows into existing groups (a key row is 64 B)");
    }

    // The compiled key functions reach the probe: a delta of many rows in few groups allocates a key
    // row per row with the probe off, and not with it on.
    [Theory]
    [InlineData("SELECT ki, COUNT(*) AS n FROM t GROUP BY ki")]
    [InlineData("SELECT ks, kb, SUM(v) AS s FROM t GROUP BY ks, kb")]
    [InlineData("SELECT t.id, u.w FROM t JOIN u ON t.ki = u.ki")]
    public void Serial_CompiledKeys_BuildAKeyRowOnlyPerGroup(string sql)
    {
        using var spill = SpillSettings.UseStepSpill(null);
        const int n = 20_000;
        long Measure(bool probe)
        {
            var q = (CompiledQuery)Build(sql, 1, probe);
            if (sql.Contains("JOIN u", StringComparison.Ordinal))
            {
                Insert(q, "u", [1, 1L, null, "x", null, null, null, 1L]);
            }

            for (var i = 0; i < n; i++)
            {
                Insert(q, "t", [i, i % 3, 1L, null, "x", null, null, null, (long)i]);
            }

            var before = GC.GetAllocatedBytesForCurrentThread();
            q.Step();
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }

        // Warm the compiled paths, then the least of three per arm: under the forced+critical suite a
        // parallel test's memory pressure can add spill work to any one step on this thread.
        Measure(true);
        long off = long.MaxValue, on = long.MaxValue;
        for (var i = 0; i < 3; i++)
        {
            off = Math.Min(off, Measure(false));
            on = Math.Min(on, Measure(true));
        }

        Assert.True(off - on >= n * 56L, $"probe off {off:N0} B, on {on:N0} B: expected ≥ {n * 56L:N0} B fewer with the probe");
    }

    // ---- Harness ----

    // Sharing arrangements pins the structural compile (a single query has nothing to share).
    private static readonly CompileOptions Structural = CompileOptions.Default with { ShareArrangements = true };

    private static object Build(string sql, int workers, bool probe)
    {
        using var mode = StructuralKeyColumns.UseProbe(probe);
        var plan = Resolve(sql);
        if (workers == 1)
        {
            // Serially the typed pipeline would take most of these; the probe is on the structural path.
            return PlanToCircuit.Compile(plan, Structural, StructuralRowCodec.Instance);
        }

        Assert.True(PlanToCircuit.TryCompileParallel(plan, workers, out var q));
        return q!;
    }

    private static void Insert(object q, string table, object?[] row)
    {
        if (q is ParallelStructuralCompiledQuery p)
        {
            p.Table(table).Insert(row);
        }
        else
        {
            ((CompiledQuery)q).Table(table).Insert(row);
        }
    }

    private static void Delete(object q, string table, object?[] row)
    {
        if (q is ParallelStructuralCompiledQuery p)
        {
            p.Table(table).Delete(row);
        }
        else
        {
            ((CompiledQuery)q).Table(table).Delete(row);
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
        resolver.Resolve(Parser.ParseStatement(DdlT));
        resolver.Resolve(Parser.ParseStatement(DdlU));
        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
    }
}
