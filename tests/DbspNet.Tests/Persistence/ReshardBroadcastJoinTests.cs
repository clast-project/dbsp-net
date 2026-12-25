// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Re-sharding a broadcast join (#145, docs/design-durable-state.md §1d). Its output claims the partition
// its left input arrived with, and a consumer trusts the claim (an aggregate skips its exchange, a temporal
// filter keeps the row where it is). So the re-shard must put the stored left rows where that partition
// says: on any other worker, a later change of the right side joins them there and the consumer has no
// such group. Required: every shape below equals the serial program after a change of the worker count.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Persistence;

public class ReshardBroadcastJoinTests
{
    private const string Sums = "(SELECT k, SUM(v) AS s FROM o GROUP BY k) x";
    private const string Count = "(SELECT COUNT(*) AS n FROM o) g";

    private static readonly Dictionary<string, string> Queries = new(StringComparer.Ordinal)
    {
        ["cross"] = $"SELECT x.k, SUM(x.s) AS s, SUM(g.n) AS n FROM {Sums} CROSS JOIN {Count} GROUP BY x.k",
        ["two_cross"] = $"SELECT x.k, SUM(x.s) AS s, SUM(g.n) AS n, SUM(h.m) AS m FROM {Sums} CROSS JOIN {Count} "
            + "CROSS JOIN (SELECT SUM(w) AS m FROM d) h GROUP BY x.k",
        ["inner"] = $"SELECT x.k, SUM(x.s) AS s, SUM(d.id) AS i, SUM(d.w) AS w FROM {Sums} JOIN d ON x.s = d.id GROUP BY x.k",
        ["left"] = $"SELECT x.k, SUM(x.s) AS s, SUM(d.id) AS i, SUM(d.w) AS w FROM {Sums} LEFT JOIN d ON x.s = d.id GROUP BY x.k",
        ["left_residual"] = $"SELECT x.k, SUM(x.s) AS s, SUM(d.id) AS i, SUM(d.w) AS w FROM {Sums} "
            + "LEFT JOIN d ON x.s = d.id AND d.w > x.k GROUP BY x.k",
        // the left input is gathered on worker 0: an empty partition key, and no hash to place by
        ["gathered"] = "SELECT t.k, SUM(t.v) AS v, SUM(g.n) AS n FROM (SELECT k, v FROM o ORDER BY v DESC, k LIMIT 6) t "
            + $"CROSS JOIN {Count} GROUP BY t.k",
        // the consumer that trusts the claim is a temporal filter, not an aggregate
        ["temporal"] = "SELECT * FROM (SELECT x.ts, x.s, g.n FROM (SELECT ts, SUM(v) AS s FROM e GROUP BY ts) x "
            + $"CROSS JOIN {Count}) y WHERE ts > NOW() - INTERVAL '1' HOUR",
        // an uncorrelated scalar subquery is a broadcast LEFT JOIN with no key
        ["scalar"] = $"SELECT y.k, SUM(y.s) AS s, SUM(y.n) AS n FROM (SELECT x.k, x.s, (SELECT COUNT(*) FROM o) AS n FROM {Sums}) y GROUP BY y.k",
        ["two_scalars"] = "SELECT y.k, SUM(y.s) AS s, SUM(y.n) AS n, SUM(y.m) AS m FROM (SELECT x.k, x.s, "
            + $"(SELECT COUNT(*) FROM o) AS n, (SELECT SUM(w) FROM d) AS m FROM {Sums}) y GROUP BY y.k",
        ["scalar_gathered"] = "SELECT y.k, SUM(y.v) AS v, SUM(y.n) AS n FROM (SELECT t.k, t.v, (SELECT COUNT(*) FROM o) AS n "
            + "FROM (SELECT k, v FROM o ORDER BY v DESC, k LIMIT 6) t) y GROUP BY y.k",
        ["scalar_unclaimed"] = "SELECT o.k, o.v, (SELECT COUNT(*) FROM o) AS n FROM o",
        // a correlated one is a hash join: both traces go by the key
        ["correlated"] = "SELECT y.s, SUM(y.k) AS k, SUM(y.n) AS n FROM (SELECT x.k, x.s, (SELECT SUM(w) FROM d WHERE d.id = x.s) AS n "
            + $"FROM {Sums}) y GROUP BY y.s",
        ["correlated_direct"] = "SELECT y.k, SUM(y.v) AS v, SUM(y.n) AS n FROM (SELECT o.k, o.v, (SELECT COUNT(*) FROM e WHERE e.v = o.k) AS n "
            + "FROM o) y GROUP BY y.k",
        ["except"] = "SELECT k, v FROM o EXCEPT SELECT w, w FROM d",
        // the left input claims no partition: its rows may go anywhere
        ["unclaimed"] = $"SELECT o.k, o.v, g.n FROM o CROSS JOIN {Count}",
    };

    private static readonly HashSet<string> Views = new(["v"], StringComparer.Ordinal);

    public static TheoryData<string, int, int> Cases()
    {
        var data = new TheoryData<string, int, int>();
        foreach (var query in Queries.Keys)
        {
            foreach (var (from, to) in new[] { (2, 3), (2, 4), (3, 2), (4, 3), (5, 2), (4, 12), (12, 4) })
            {
                data.Add(query, from, to);
            }
        }

        return data;
    }

    private static string[] Sql(string query) =>
    [
        "CREATE TABLE o (k INT NOT NULL, v INT NOT NULL)",
        "CREATE TABLE d (id BIGINT NOT NULL, w INT NOT NULL)",
        "CREATE TABLE e (ts TIMESTAMP NOT NULL, v INT NOT NULL)",
        "CREATE VIEW v AS " + Queries[query],
    ];

    private static ParallelCompiledProgram Compile(string query, int workers)
    {
        Assert.True(SqlProgram.TryCompileParallel(
            Sql(query), Views, workers, out var p, ArrowSqlSnapshotCodecs.Instance,
            new CompileOptions { BroadcastSmallDimensionJoins = true }));
        return p!;
    }

    /// <summary>Tick 0 fills the tables; each later tick changes one left group and the right sides.</summary>
    private static IEnumerable<(string Table, object?[] Row, bool Insert)> Feed(int tick)
    {
        if (tick == 0)
        {
            for (var k = 0; k < 24; k++)
            {
                yield return ("o", [k, 10 + (k % 5)], true);
                yield return ("e", [new Timestamp(1000 + k), k], true);
            }

            for (var i = 10; i < 13; i++)
            {
                yield return ("d", [(long)i, i], true);
            }

            yield break;
        }

        yield return ("o", [tick % 3, 1], true);
        yield return ("d", [(long)(12 + tick), 20], true);
        if (tick == 2)
        {
            yield return ("d", [10L, 10], false);
        }
    }

    private static void Tick(CompiledProgram p, int tick)
    {
        p.AdvanceClock(2000 + tick);
        foreach (var (table, row, insert) in Feed(tick))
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

        p.Step();
    }

    private static void Tick(ParallelCompiledProgram p, int tick)
    {
        p.AdvanceClock(2000 + tick);
        foreach (var (table, row, insert) in Feed(tick))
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

        p.Step();
    }

    private static string Dump(IEnumerable<KeyValuePair<StructuralRow, Z64>> view, int width) =>
        string.Join("\n", view.Where(e => e.Value.Value != 0)
            .Select(e => string.Join("|", Enumerable.Range(0, width).Select(i => FormattableString.Invariant($"{e.Key[i]}")))
                + "#" + e.Value.Value)
            .OrderBy(s => s, StringComparer.Ordinal));

    // The left traces of the broadcast joins: the ones whose right trace is on every worker.
    private static List<ReshardPlacement> BroadcastLefts(ParallelCompiledProgram p) =>
        p.ReshardSpecs.Values
            .Where(IsBroadcastJoin)
            .Select(s => s.Files.Single(f => f.Name == "left.arrows").Placement)
            .ToList();

    private static bool IsBroadcastJoin(ReshardSpec spec) =>
        spec.Files.Any(f => f.Name == "right.arrows" && f.Placement is ReshardPlacement.Replicated);

    /// <summary>Each query builds the broadcast join it is here for, placed as its left input's claim says.</summary>
    [Theory]
    [InlineData("cross", typeof(ReshardPlacement.HashOfValue), 1)]
    [InlineData("two_cross", typeof(ReshardPlacement.HashOfValue), 2)]
    [InlineData("inner", typeof(ReshardPlacement.HashOfValue), 1)]
    [InlineData("left", typeof(ReshardPlacement.HashOfValue), 1)]
    [InlineData("left_residual", typeof(ReshardPlacement.HashOfValue), 1)]
    [InlineData("gathered", typeof(ReshardPlacement.Worker0), 1)]
    [InlineData("temporal", typeof(ReshardPlacement.HashOfValue), 1)]
    [InlineData("unclaimed", typeof(ReshardPlacement.Linear), 1)]
    [InlineData("scalar", typeof(ReshardPlacement.HashOfValue), 1)]
    [InlineData("two_scalars", typeof(ReshardPlacement.HashOfValue), 2)]
    [InlineData("scalar_gathered", typeof(ReshardPlacement.Worker0), 1)]
    [InlineData("scalar_unclaimed", typeof(ReshardPlacement.Linear), 1)]
    public void The_left_trace_is_placed_where_its_input_claims(string query, Type placement, int joins)
    {
        using var p = Compile(query, 3);
        var lefts = BroadcastLefts(p);
        Assert.Equal(joins, lefts.Count);
        Assert.All(lefts, l => Assert.IsType(placement, l));
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task A_resharded_run_equals_the_serial_one(string query, int from, int to)
    {
        var fs = new InMemoryTableFileSystem();
        var serial = SqlProgram.Compile(Sql(query), Views);
        var width = serial.Outputs["v"].Schema.Count;
        Tick(serial, 0);
        using (var producer = Compile(query, from))
        {
            Tick(producer, 0);
            Assert.Equal(Dump(serial.Outputs["v"].CurrentView, width), Dump(producer.Outputs["v"].CurrentView, width));
            await ParallelSnapshot.WriteAsync(producer.Circuit, fs);
        }

        using var restored = Compile(query, to);
        Assert.Equal(from, await ParallelReshard.RewriteAsync(fs, restored));
        await ParallelSnapshot.ReadAsync(restored.Circuit, fs);
        for (var tick = 1; tick < 5; tick++)
        {
            Tick(serial, tick);
            Tick(restored, tick);
            var expected = Dump(serial.Outputs["v"].CurrentView, width);
            Assert.NotEmpty(expected);
            Assert.Equal(expected, Dump(restored.Outputs["v"].CurrentView, width));
        }
    }

    /// <summary>A snapshot re-sharded before the fix, its left rows spread anywhere, is refused at its next
    /// re-shard, with nothing committed.</summary>
    [Theory]
    [InlineData("cross", "does not match where the state actually is")]
    [InlineData("left", "does not match where the state actually is")]
    [InlineData("gathered", "is stated to live on worker 0")]
    public async Task A_snapshot_already_resharded_wrongly_is_refused(string query, string error)
    {
        var fs = new InMemoryTableFileSystem();
        using (var producer = Compile(query, 2))
        {
            Tick(producer, 0);
            await ParallelSnapshot.WriteAsync(producer.Circuit, fs);
        }

        using var four = Compile(query, 4);
        var before = four.ReshardSpecs.ToDictionary(
            kv => kv.Key,
            kv => !IsBroadcastJoin(kv.Value) ? kv.Value : kv.Value with
            {
                Files = kv.Value.Files
                    .Select(f => f is IndexedReshardFile { Name: "left.arrows" } left ? left with { Placement = ReshardPlacement.Anywhere } : f)
                    .ToList(),
            });
        Assert.Equal(2, await ParallelReshard.RewriteAsync(
            fs, new ParallelCompiledProgram(four.Circuit, four.Inputs, four.Outputs, before)));

        var pointer = await fs.ReadAllBytesAsync("current.txt");
        using var three = Compile(query, 3);
        var ex = await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelReshard.RewriteAsync(fs, three));
        Assert.Contains(error, ex.Message, StringComparison.Ordinal);
        Assert.Equal(pointer, await fs.ReadAllBytesAsync("current.txt"));
    }
}
