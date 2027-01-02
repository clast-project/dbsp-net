// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Real programs whose exchanges encode and decode every batch (docs/design-distributed.md, D14). Required, against the same
// program over LocalExchange:
//   1. every worker's output delta and view is the same after every tick, row for row, and in the same order;
//   2. a checkpoint is the same files, byte for byte, and restores into either;
//   3. together the programs send every exchange label and every kind of bucket.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Circuit;

public class CodecExchangeProgramTests
{
    private const long Sec = 1_000_000;

    internal static readonly string[] Sql =
    [
        "CREATE TABLE f (id INT NOT NULL, a INT, s VARCHAR, amt BIGINT NOT NULL, r DOUBLE)",
        "CREATE TABLE lk (a INT NOT NULL, cp VARCHAR)",
        "CREATE TABLE prof (cp VARCHAR, p INT NOT NULL)",
        "CREATE TABLE d1 (a INT, x VARCHAR NOT NULL)",
        "CREATE TABLE d4 (h BIGINT NOT NULL, hk INT NOT NULL)",
        "CREATE TABLE e (t BIGINT NOT NULL LATENESS 10, v INT)",
        "CREATE TABLE n (ts TIMESTAMP NOT NULL, v INT)",

        // Plain exchanges, with the chain in the sender, without one, and with a chain folded into the join below.
        "CREATE VIEW dist AS SELECT DISTINCT s, CAST(amt AS DECIMAL(12, 2)) AS d, a % 2 = 0 AS even FROM f WHERE amt > 1",
        "CREATE VIEW dall AS SELECT DISTINCT * FROM d1",
        "CREATE VIEW dagg AS SELECT DISTINCT n % 3 AS m, a FROM (SELECT a, s, COUNT(*) AS n FROM f GROUP BY a, s) q",
        "CREATE VIEW topk AS SELECT id, a, x FROM (SELECT f.id, f.a, d1.x, ROW_NUMBER() OVER (PARTITION BY f.a ORDER BY d1.x, f.id) AS rn " +
            "FROM f LEFT JOIN d1 ON f.a = d1.a) q WHERE rn <= 3",
        "CREATE VIEW win AS SELECT id, a, SUM(amt) OVER (PARTITION BY a) AS w FROM f",

        // Aggregates; one over no input, one whose HAVING repeats an aggregate, and one over a join.
        "CREATE VIEW agg AS SELECT a, COUNT(*) AS n, SUM(r) AS sr, MIN(s) AS ms FROM f GROUP BY a HAVING COUNT(*) > 1",
        "CREATE VIEW nothing AS SELECT COUNT(*) AS n, SUM(amt) AS s FROM f WHERE amt > 1000",
        "CREATE VIEW total AS SELECT COUNT(*) AS n, SUM(amt) AS s FROM f",
        "CREATE VIEW joinagg AS SELECT q.x, COUNT(*) AS n FROM (SELECT f.id, d1.x FROM f JOIN d1 ON f.a = d1.a) q GROUP BY q.x",

        // Joins: residuals, every outer kind, and the preserved rows' anti-join.
        "CREATE VIEW inn AS SELECT f.id, f.r, d4.hk FROM f JOIN d4 ON f.amt = d4.h AND f.a < d4.hk",
        "CREATE VIEW leftr AS SELECT f.id, d4.hk FROM f LEFT JOIN d4 ON f.amt = d4.h AND f.a < d4.hk",
        "CREATE VIEW rightr AS SELECT f.id, d1.x FROM f RIGHT JOIN d1 ON f.a = d1.a",
        "CREATE VIEW fullj AS SELECT f.id, d1.x FROM f FULL JOIN d1 ON f.a = d1.a",
        "CREATE VIEW fullr AS SELECT f.id, d4.hk FROM f FULL JOIN d4 ON f.amt = d4.h AND f.a < d4.hk",
        "CREATE VIEW star AS SELECT f.id, d1.x, d4.hk FROM f LEFT JOIN d1 ON f.a = d1.a LEFT JOIN d4 ON f.amt = d4.h",
        "CREATE VIEW hot AS SELECT x.id, x.cp, prof.p FROM (SELECT f.id, LOWER(COALESCE(lk.cp, 'NOT APPLICABLE')) AS cp " +
            "FROM f LEFT JOIN lk ON f.a = lk.a) x LEFT JOIN prof ON x.cp = prof.cp",

        // Subqueries: semi and anti joins, a scalar for all rows, and one per row over an aggregate.
        "CREATE VIEW semi AS SELECT id, a FROM f WHERE a IN (SELECT a FROM lk)",
        "CREATE VIEW anti AS SELECT id, a FROM f WHERE NOT EXISTS (SELECT 1 FROM d1 WHERE d1.a = f.a)",
        "CREATE VIEW notin AS SELECT id, a FROM f WHERE a NOT IN (SELECT a FROM lk)",
        "CREATE VIEW scalar AS SELECT id, amt FROM f WHERE amt > (SELECT AVG(hk) FROM d4)",
        "CREATE VIEW perrow AS SELECT a, SUM((SELECT COUNT(*) FROM d1 WHERE d1.a = f.a)) AS n FROM f GROUP BY a",

        // Subqueries without an equality: pairs over a grid of the workers.
        "CREATE VIEW below AS SELECT id, amt FROM f WHERE EXISTS (SELECT 1 FROM d4 WHERE d4.hk < f.a)",
        "CREATE VIEW near AS SELECT id, (SELECT COUNT(*) FROM d4 WHERE d4.h > f.id) AS n FROM f",

        // One rank over all rows, LATENESS and NOW().
        "CREATE VIEW ranked AS SELECT id, amt, RANK() OVER (ORDER BY amt, id) AS rk FROM f",
        "CREATE VIEW late AS SELECT t, COUNT(*) AS n, SUM(v) AS s FROM e GROUP BY t",
        "CREATE VIEW recent AS SELECT v, COUNT(*) AS n FROM n WHERE ts > NOW() - INTERVAL '6' SECOND GROUP BY v",
    ];

    internal static readonly string[] Views =
        [.. Sql.Where(s => s.StartsWith("CREATE VIEW", StringComparison.Ordinal)).Select(s => s.Split(' ')[2])];

    /// <summary>How a program is compiled; between them they build every exchange.</summary>
    public enum Layout
    {
        Default,
        FusedJoins,
        Broadcast,
        Unfused,
        Spilled,
        SomeSpilled,
        SomeSpilledUnfused,
    }

    public static TheoryData<Layout, int> Cases
    {
        get
        {
            var data = new TheoryData<Layout, int>();
            foreach (var layout in Enum.GetValues<Layout>())
            {
                data.Add(layout, 4);
            }

            data.Add(Layout.Default, 2);
            data.Add(Layout.Spilled, 2);
            data.Add(Layout.Default, 3);
            return data;
        }
    }

    internal static IDisposable? Spill(Layout layout) => layout switch
    {
        Layout.Spilled => SpillSettings.UseStepSpill(0, 2),
        Layout.SomeSpilled => SpillSettings.UseStepSpill(8, 4096),
        Layout.SomeSpilledUnfused => SpillSettings.UseStepSpill(24, 4096),
        _ => null,
    };

    private static ParallelCompiledProgram Compile(Layout layout, int workers, IExchangeFactory? exchanges)
    {
        var shape = ExecutionShape.SingleProcess(workers);
        return Compile(layout, exchanges is null ? shape : shape.WithExchanges(() => exchanges));
    }

    internal static ParallelCompiledProgram Compile(Layout layout, ExecutionShape shape)
    {
        var options = layout switch
        {
            Layout.FusedJoins => new CompileOptions { CoalesceJoinExchange = true },
            Layout.Broadcast => new CompileOptions
            {
                BroadcastMaxRows = 100,
                RelationRowCounts = new Dictionary<string, long>(StringComparer.Ordinal) { ["f"] = 10_000_000, ["d1"] = 10, ["d4"] = 10, ["lk"] = 10_000_000, ["prof"] = 10_000_000 },
            },
            _ => new CompileOptions(),
        };
        var (minRows, fusion, plain) = (RangeRankMode.MinRows, ExchangeFusionMode.Enabled, PlainExchangeFusionMode.Enabled);
        try
        {
            RangeRankMode.MinRows = 20;
            ExchangeFusionMode.Enabled = PlainExchangeFusionMode.Enabled = layout is not (Layout.Unfused or Layout.SomeSpilledUnfused);
            Assert.True(SqlProgram.TryCompileParallel(
                Sql, new HashSet<string>(Views, StringComparer.Ordinal), shape,
                out var program, ArrowSqlSnapshotCodecs.Instance, options));
            return program!;
        }
        finally
        {
            (RangeRankMode.MinRows, ExchangeFusionMode.Enabled, PlainExchangeFusionMode.Enabled) = (minRows, fusion, plain);
        }
    }

    private static List<(string Table, object?[] Row)> Rows(int tick)
    {
        var rng = new Random(7000 + tick);
        var rows = new List<(string, object?[])>();
        // In a large tick a worker's delta passes the SomeSpilled layouts' thresholds while its share for one worker does not.
        for (var i = 0; i < (tick % 3 == 1 ? 280 : 60); i++)
        {
            rows.Add(("f",
                [rng.Next(0, 60), rng.Next(6) == 0 ? null : rng.Next(0, 9), rng.Next(5) == 0 ? null : "s" + rng.Next(6), (long)rng.Next(0, 12),
                    rng.Next(7) == 0 ? null : rng.Next(100) / 7.0]));
        }

        for (var i = 0; i < 6; i++)
        {
            rows.Add(("d1", [rng.Next(5) == 0 ? null : rng.Next(0, 9), "x" + rng.Next(4)]));
            rows.Add(("d4", [(long)rng.Next(0, 12), rng.Next(0, 9)]));
            rows.Add(("e", [(long)((tick * 4) + rng.Next(0, 6) - (i == 0 ? 20 : 0)), rng.Next(5)]));
            rows.Add(("n", [new Timestamp(((2 * tick) - rng.Next(0, 9)) * Sec), rng.Next(4)]));
        }

        rows.Add(("lk", [rng.Next(0, 9), rng.Next(3) == 0 ? "Not Applicable" : "c" + rng.Next(2)]));
        rows.Add(("prof", [rng.Next(3) switch { 0 => "not applicable", 1 => null, _ => "c" + rng.Next(2) }, rng.Next(9)]));
        return rows;
    }

    // Inserts, and deletes of a third of the rows of two ticks before. Tick 5 deletes rows that were never inserted, which
    // leaves negative weights until tick 7 inserts them. LATENESS takes no deletes.
    private static void Step(ParallelCompiledProgram p, int tick)
    {
        p.AdvanceClock(Clock(tick));
        PushTick(p, tick);
        p.Step();
    }

    internal static long Clock(int tick) => 2 * tick * Sec;

    internal static void PushTick(ParallelCompiledProgram p, int tick)
    {
        foreach (var (table, row, insert) in Changes(tick))
        {
            if (insert)
            {
                p.Table(table).Insert(row);
            }
            else
            {
                p.Table(table).Delete(row);
            }
        }
    }

    internal static List<(string Table, object?[] Row, bool Insert)> Changes(int tick)
    {
        var changes = new List<(string, object?[], bool)>();
        void Add(IEnumerable<(string Table, object?[] Row)> rows, bool insert) =>
            changes.AddRange(rows.Where(r => insert || r.Table != "e").Select(r => (r.Table, r.Row, insert)));

        Add(Rows(tick), insert: true);
        if (tick >= 2)
        {
            Add(Rows(tick - 2).Where((_, i) => i % 3 == 0), insert: false);
        }

        if (tick is 5 or 7)
        {
            Add(Rows(100).Where(r => r.Table != "e").Take(10), insert: tick == 7);
        }

        return changes;
    }

    internal static IEnumerable<string> Lines(IEnumerable<KeyValuePair<StructuralRow, Z64>> rows, int width) =>
        rows.Select(kv => string.Join("|", Enumerable.Range(0, width).Select(i =>
            kv.Key[i] switch { null => "<null>", double d => "d" + BitConverter.DoubleToInt64Bits(d), var v => FormattableString.Invariant($"{v}") })) + " x" + kv.Value.Value);

    private static void AssertSame(ParallelCompiledProgram expected, ParallelCompiledProgram actual, int tick)
    {
        foreach (var view in Views)
        {
            var (e, a, width) = (expected.Outputs[view], actual.Outputs[view], expected.Outputs[view].Schema.Count);
            void Same(string what, IEnumerable<KeyValuePair<StructuralRow, Z64>> x, IEnumerable<KeyValuePair<StructuralRow, Z64>> y) =>
                Assert.True(Lines(x, width).SequenceEqual(Lines(y, width)), $"{view}: {what} differs after tick {tick}");

            // Worker by worker: the sums below are the same when a row is on the wrong worker.
            Assert.Equal(expected.Workers, e.ShardDeltas.Count);
            Assert.Equal(expected.Workers, a.ShardDeltas.Count);
            for (var w = 0; w < expected.Workers; w++)
            {
                Same($"worker {w}'s delta", e.ShardDeltas[w], a.ShardDeltas[w]);
                Same($"worker {w}'s view", e.ShardViews[w], a.ShardViews[w]);
            }

            Same("the delta", e.CurrentDelta, a.CurrentDelta);
            Same("the view", e.CurrentView, a.CurrentView);
        }
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void EveryTick_IsWhatLocalExchangeGives(Layout layout, int workers)
    {
        using var spill = Spill(layout);
        var stats = new CodecStats();
        using var local = Compile(layout, workers, null);
        using var codec = Compile(layout, workers, new CodecExchanges(stats));
        for (var tick = 0; tick < 9; tick++)
        {
            Step(local, tick);
            Step(codec, tick);
            AssertSame(local, codec, tick);
        }

        foreach (var view in Views)
        {
            Assert.True(!codec.Outputs[view].CurrentView.IsEmpty, $"{view} is empty: the test exercises nothing");
        }

        // Each worker completes each exchange to each worker, every tick; a range rank takes samples only in some.
        foreach (var exchanges in codec.Circuit.Exchanges.GroupBy(e => e.Label))
        {
            var (all, sent) = (9L * exchanges.Count() * workers * workers, stats.CompletionsOf.GetValueOrDefault(exchanges.Key));
            Assert.True(exchanges.Key == "range-rank-samples" ? sent > 0 && sent < all : sent == all, $"{exchanges.Key}: {sent} completions of {all}");
        }

        Assert.True(stats.BatchCount > 100);
    }

    /// <summary>Nothing an exchange can send is left untried by these programs.</summary>
    [Fact]
    public void EveryExchangeAndEveryKindOfBucket_IsSent()
    {
        var stats = new CodecStats();
        foreach (var layout in Enum.GetValues<Layout>())
        {
            using var spill = Spill(layout);
            using var codec = Compile(layout, 4, new CodecExchanges(stats));
            for (var tick = 0; tick < 9; tick++)
            {
                Step(codec, tick);
            }
        }

        var seen = stats.Batches.Keys.ToHashSet();
        (string, string)[] expected =
        [
            ("exchange", "Chunked"), ("exchange", "Set"), ("exchange", "Set-spilled"),
            ("exchange-step", "Chunked"), ("exchange-step", "Set"), ("exchange-step", "Set-spilled"),
            ("exchange-index", "Chunked"), ("exchange-index", "Grouped"), ("exchange-index", "Grouped-spilled"),
            ("exchange-index-step", "Chunked"), ("exchange-index-step", "Grouped"), ("exchange-index-step", "Grouped-spilled"),
            ("exchange-index-join", "Chunked+Chunked"), ("exchange-index-join", "Chunked+None"), ("exchange-index-join", "None+Chunked"),
            ("broadcast", "Chunked"),
            // No "Set": a line of the 2 x 2 grid gets half of a delta, and a bucket stays in memory below a quarter of what spills.
            ("grid", "Chunked"), ("grid", "Set-spilled"),
            ("range-rank-samples", "List"), ("range-rank-route", "List"),
        ];
        Assert.Equal([], expected.Except(seen).ToArray());
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task ACheckpoint_IsTheSameBytes_AndRestoresIntoEither(Layout layout, int workers)
    {
        using var spill = Spill(layout);
        using var local = Compile(layout, workers, null);
        using var codec = Compile(layout, workers, new CodecExchanges(new CodecStats()));
        for (var tick = 0; tick < 6; tick++)
        {
            Step(local, tick);
            Step(codec, tick);
        }

        var (localFiles, codecFiles) = (new InMemoryTableFileSystem(), new InMemoryTableFileSystem());
        await ParallelSnapshot.WriteAsync(local.Circuit, localFiles);
        await ParallelSnapshot.WriteAsync(codec.Circuit, codecFiles);
        var (expected, actual) = (await Files(localFiles), await Files(codecFiles));
        Assert.True(expected.Count > 50);
        Assert.Equal(expected.Keys, actual.Keys);
        Assert.Equal([], expected.Keys.Where(k => !expected[k].AsSpan().SequenceEqual(actual[k])));

        using var restoredLocal = Compile(layout, workers, null);
        using var restoredCodec = Compile(layout, workers, new CodecExchanges(new CodecStats()));
        await ParallelSnapshot.ReadAsync(restoredLocal.Circuit, codecFiles);
        await ParallelSnapshot.ReadAsync(restoredCodec.Circuit, localFiles);
        for (var tick = 6; tick < 9; tick++)
        {
            Step(restoredLocal, tick);
            Step(restoredCodec, tick);
            AssertSame(restoredLocal, restoredCodec, tick);
        }
    }

    private static async Task<SortedDictionary<string, byte[]>> Files(InMemoryTableFileSystem fs)
    {
        var files = new SortedDictionary<string, byte[]>(StringComparer.Ordinal);
        await foreach (var file in fs.ListAsync(""))
        {
            files[file.Path] = await fs.ReadAllBytesAsync(file.Path);
        }

        return files;
    }

    /// <summary>A recursive program has no parallel circuit, and so no exchange.</summary>
    [Fact]
    public void Recursion_IsStillCompiledSerially() =>
        Assert.False(SqlProgram.TryCompileParallel(
            [
                "CREATE TABLE g (x INT NOT NULL, y INT NOT NULL)",
                "CREATE VIEW v AS WITH RECURSIVE r AS (SELECT x, y FROM g UNION ALL SELECT r.x, g.y FROM r JOIN g ON r.y = g.x) SELECT * FROM r",
            ],
            new HashSet<string>(["v"]), ExecutionShape.SingleProcess(2).WithExchanges(() => new CodecExchanges(new CodecStats())), out _));
}
