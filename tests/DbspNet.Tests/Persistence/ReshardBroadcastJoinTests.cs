// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Re-sharding a broadcast join (#145, docs/design-durable-state.md §1d). Its output claims the partition
// its left input arrived with, and a consumer trusts the claim (an aggregate skips its exchange, a temporal
// filter keeps the row where it is). So the re-shard must put the stored left rows where that partition
// says: on any other worker, a later change of the right side joins them there and the consumer has no
// such group. Required: every shape below equals the serial program after a change of the worker count.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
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
        // a predicate on the outer rows alone runs below the join, whose stored rows stay where they arrive
        ["scalar_prefiltered"] = "SELECT y.k, SUM(y.s) AS s, SUM(y.n) AS n FROM (SELECT x.k, x.s, (SELECT COUNT(*) FROM o) AS n "
            + $"FROM {Sums} WHERE x.s <> 11) y WHERE y.k > 0 GROUP BY y.k",
        ["scalar_unclaimed_prefiltered"] = "SELECT * FROM (SELECT o.k, o.v, (SELECT COUNT(*) FROM o) AS n FROM o) y WHERE y.k <> 1",
        ["scalar_gathered_prefiltered"] = "SELECT * FROM (SELECT t.k, t.v, (SELECT COUNT(*) FROM o) AS n "
            + "FROM (SELECT k, v FROM o ORDER BY v DESC, k LIMIT 6) t) y WHERE y.k > 4",
        ["scalar_compared_prefiltered"] = "SELECT o.k, o.v FROM o WHERE o.k <> 1 AND o.v * 3 > (SELECT COUNT(*) FROM o)",
        // a correlated one is a hash join: both traces go by the key
        ["correlated"] = "SELECT y.s, SUM(y.k) AS k, SUM(y.n) AS n FROM (SELECT x.k, x.s, (SELECT SUM(w) FROM d WHERE d.id = x.s) AS n "
            + $"FROM {Sums}) y GROUP BY y.s",
        ["correlated_direct"] = "SELECT y.k, SUM(y.v) AS v, SUM(y.n) AS n FROM (SELECT o.k, o.v, (SELECT COUNT(*) FROM e WHERE e.v = o.k) AS n "
            + "FROM o) y GROUP BY y.k",
        // one evaluated for the values the outer rows have: their domain, its join with the subquery's rows and the join
        // back, whose keys match NULL to NULL
        ["domain"] = "SELECT y.k, SUM(y.v) AS v, SUM(y.n) AS n FROM (SELECT o.k, o.v, (SELECT COUNT(*) FROM e WHERE e.v = o.k AND e.v < o.v) AS n "
            + "FROM o) y GROUP BY y.k",
        ["domain_of_groups"] = "SELECT y.k, SUM(y.s) AS s, SUM(y.n) AS n FROM (SELECT x.k, x.s, (SELECT SUM(w) FROM d WHERE d.id = x.s AND d.w > x.k) AS n "
            + $"FROM {Sums}) y GROUP BY y.k",
        ["domain_nulls"] = "SELECT y.v, COUNT(*) AS c, SUM(y.n) AS n FROM (SELECT z.v, (SELECT COUNT(*) FROM e WHERE COALESCE(z.v, 3) = e.v AND e.v < COALESCE(z.v, 5)) AS n "
            + "FROM (SELECT NULLIF(k, 3) AS v FROM o) z) y GROUP BY y.v",
        ["domain_exists"] = "SELECT z.v, COUNT(*) AS c FROM (SELECT NULLIF(k, 3) AS v FROM o) z "
            + "WHERE NOT EXISTS (SELECT 1 FROM e WHERE e.v = COALESCE(z.v, 3) AND (z.v IS NULL OR e.v > 20)) GROUP BY z.v",
        ["domain_gathered"] = "SELECT y.k, SUM(y.v) AS v, SUM(y.n) AS n FROM (SELECT t.k, t.v, (SELECT COUNT(*) FROM e WHERE e.v = t.k AND e.v < t.v) AS n "
            + "FROM (SELECT k, v FROM o ORDER BY v DESC, k LIMIT 6) t) y GROUP BY y.k",
        ["except"] = "SELECT k, v FROM o EXCEPT SELECT w, w FROM d",
        // the left input claims no partition: its rows go where the table's own split puts them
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
    [InlineData("unclaimed", typeof(ReshardPlacement.Arrival), 1)]
    [InlineData("scalar", typeof(ReshardPlacement.HashOfValue), 1)]
    [InlineData("two_scalars", typeof(ReshardPlacement.HashOfValue), 2)]
    [InlineData("scalar_gathered", typeof(ReshardPlacement.Worker0), 1)]
    [InlineData("scalar_unclaimed", typeof(ReshardPlacement.Arrival), 1)]
    [InlineData("scalar_prefiltered", typeof(ReshardPlacement.HashOfValue), 1)]
    [InlineData("scalar_unclaimed_prefiltered", typeof(ReshardPlacement.Arrival), 1)]
    [InlineData("scalar_gathered_prefiltered", typeof(ReshardPlacement.Worker0), 1)]
    [InlineData("scalar_compared_prefiltered", typeof(ReshardPlacement.Arrival), 1)]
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

    /// <summary>
    /// A join on event times is collected by the frontier, which within a step is each worker's own: only the worker that
    /// got the latest row knows of it. The copies of the right side are the same after every step all the same, so a
    /// checkpoint taken after any of them can be re-sharded, and the run goes on as the serial one.
    /// </summary>
    [Theory]
    [InlineData("JOIN", 2, 3)]
    [InlineData("JOIN", 4, 2)]
    [InlineData("LEFT JOIN", 2, 3)]
    [InlineData("LEFT JOIN", 3, 5)]
    public async Task A_join_on_a_lateness_key_can_be_resharded_after_any_step(string join, int from, int to)
    {
        var sql = LatenessSql(join);
        const int Steps = 12;
        var random = new Random(7);
        var feed = Enumerable.Range(0, Steps + 2).Select(step => Enumerable.Range(0, random.Next(4))
            .Select(_ => (Table: random.Next(2) == 0 ? "l" : "m", Row: new object?[] { (long)((2 * step) + random.Next(4)), random.Next(5) })).ToList()).ToList();
        using var p = CompileLateness(join, from);
        var serial = SqlProgram.Compile(sql, Views);
        var collectedBelow = new long[from];
        for (var step = 0; step < Steps; step++)
        {
            Push((table, row) => serial.Table(table).Insert(row), step);
            serial.Step();
            Push((table, row) => p.Table(table).Insert(row), step);
            collectedBelow = [.. p.Circuit.Replicas.Select(worker => Reached(worker) ?? long.MinValue)];
            p.Step();
            Assert.Equal(Dump(serial.Outputs["v"].CurrentView, 3), Dump(p.Outputs["v"].CurrentView, 3));

            var fs = new InMemoryTableFileSystem();
            await ParallelSnapshot.WriteAsync(p.Circuit, fs);
            using var restored = CompileLateness(join, to);
            Assert.Equal(from, await ParallelReshard.RewriteAsync(fs, restored));
            await ParallelSnapshot.ReadAsync(restored.Circuit, fs);
            var again = SqlProgram.Compile(sql, Views);
            for (var i = 0; i <= step + 2; i++)
            {
                Push((table, row) => again.Table(table).Insert(row), i);
                again.Step();
                if (i > step)
                {
                    Push((table, row) => restored.Table(table).Insert(row), i);
                    restored.Step();
                }
            }

            Assert.Equal(Dump(again.Outputs["v"].CurrentView, 3), Dump(restored.Outputs["v"].CurrentView, 3));
        }

        // It is collected all the same, on every worker by the frontier that both tables have reached together: of the keys
        // below the one that the last step began with, none is left. A worker that dropped nothing would hold every key of m.
        for (var worker = 0; worker < from; worker++)
        {
            var reached = Reached(p.Circuit.Replicas[worker]);
            Assert.InRange(reached!.Value, Steps, 2 * Steps);
            var held = Assert.Single(Operators(p.Circuit.Replicas[worker]), o => o.MetricName.Contains("Join", StringComparison.Ordinal));
            Assert.Equal(reached, held.GcFrontier);

            var most = Keys("l", collectedBelow[worker]) + Keys("m", collectedBelow[worker]);
            Assert.True(most < Keys("m", long.MinValue));
            Assert.InRange(held.RetainedRows, 1, most);
        }

        static List<IIntrospectable> Operators(RootCircuit worker) => [.. worker.Operators.OfType<IIntrospectable>()];

        static long? Reached(RootCircuit worker) => Operators(worker).Where(o => o.MetricName == "Lateness").Min(o => o.GcFrontier);

        int Keys(string table, long atLeast) => feed.Take(Steps).SelectMany(rows => rows)
            .Where(e => e.Table == table && (long)e.Row[0]! >= atLeast).Select(e => e.Row[0]).Distinct().Count();

        void Push(Action<string, object?[]> insert, int step) => feed[step].ForEach(e => insert(e.Table, e.Row));
    }

    /// <summary>
    /// A checkpoint whose copies differ, as an earlier version could write it: worker 1 still holds the rows that worker 0
    /// has dropped. A re-shard refuses it. Restored on as many workers, one step drops them on every worker, since the
    /// restored frontier is one that all have, and the checkpoint after it can be re-sharded.
    /// </summary>
    [Theory]
    [InlineData("JOIN", false)]
    [InlineData("JOIN", true)]
    [InlineData("LEFT JOIN", false)]
    [InlineData("LEFT JOIN", true)]
    public async Task A_checkpoint_whose_copies_differ_is_put_right_by_one_step(string join, bool newRows)
    {
        var serial = SqlProgram.Compile(LatenessSql(join), Views);
        var states = new InMemoryTableFileSystem();
        using (var producer = CompileLateness(join, 2))
        {
            Both(producer, 1);
            Both(producer, 10);
            await SaveOperators(producer, "before");
            Both(producer, null);
            await SaveOperators(producer, "after");
        }

        var fs = new InMemoryTableFileSystem();
        using (var differing = CompileLateness(join, 2))
        {
            foreach (var (path, op) in States(differing))
            {
                var behind = path.StartsWith("1/", StringComparison.Ordinal) && op is IIntrospectable o && o.MetricName.Contains("Join", StringComparison.Ordinal);
                await op.LoadAsync(new TableFileSystemSnapshotContext(states, (behind ? "before/" : "after/") + path));
            }

            await ParallelSnapshot.WriteAsync(differing.Circuit, fs);
        }

        using (var refused = CompileLateness(join, 3))
        {
            var ex = await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelReshard.RewriteAsync(fs, refused));
            Assert.Contains("is stated replicated, but worker 1 holds 2 entries and worker 0 1", ex.Message, StringComparison.Ordinal);
        }

        using (var same = CompileLateness(join, 2))
        {
            await ParallelSnapshot.ReadAsync(same.Circuit, fs);
            Both(same, newRows ? 11 : null);
            await ParallelSnapshot.WriteAsync(same.Circuit, fs);
        }

        using var restored = CompileLateness(join, 3);
        Assert.Equal(2, await ParallelReshard.RewriteAsync(fs, restored));
        await ParallelSnapshot.ReadAsync(restored.Circuit, fs);
        Both(restored, 10);
        Both(restored, 14);
        Both(restored, 13);

        // One step of the serial program and of the parallel one, whose view then is the same.
        void Both(ParallelCompiledProgram p, long? ts)
        {
            if (ts is { } at)
            {
                foreach (var table in new[] { "l", "m" })
                {
                    serial.Table(table).Insert(at, 1);
                    p.Table(table).Insert(at, 1);
                }
            }

            serial.Step();
            p.Step();
            Assert.Equal(Dump(serial.Outputs["v"].CurrentView, 3), Dump(p.Outputs["v"].CurrentView, 3));
        }

        async Task SaveOperators(ParallelCompiledProgram p, string name)
        {
            foreach (var (path, op) in States(p))
            {
                await op.SaveAsync(new TableFileSystemSnapshotContext(states, $"{name}/{path}"));
            }
        }

        // The operators with state, by worker and place.
        static IEnumerable<(string Path, ISnapshotable Op)> States(ParallelCompiledProgram p) =>
            p.Circuit.Replicas.SelectMany((replica, worker) => replica.Operators.OfType<ISnapshotable>().Select((op, i) => ($"{worker}/{i}", op)));
    }

    private static string[] LatenessSql(string join) =>
    [
        "CREATE TABLE l (ts BIGINT NOT NULL LATENESS 2, x INT)",
        "CREATE TABLE m (ts BIGINT NOT NULL LATENESS 2, y INT)",
        $"CREATE VIEW v AS SELECT l.ts, l.x, m.y FROM l {join} m ON l.ts = m.ts",
    ];

    private static ParallelCompiledProgram CompileLateness(string join, int workers)
    {
        Assert.True(SqlProgram.TryCompileParallel(
            LatenessSql(join), Views, workers, out var compiled, ArrowSqlSnapshotCodecs.Instance, new CompileOptions { BroadcastSmallDimensionJoins = true }));
        Assert.Single(compiled!.ReshardSpecs.Values, IsBroadcastJoin);
        return compiled;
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

    // Each raises (4 - 4) for an outer row with amt = 2 once the right side has its second row.
    private static readonly Dictionary<string, string> Raising = new(StringComparer.Ordinal)
    {
        ["scalar"] = "SELECT o.id, o.amt FROM o WHERE 12 / (o.amt + (SELECT COUNT(*) FROM i) - 4) > 2",
        ["scalar_filtered"] = "SELECT o.id FROM o WHERE o.k = 1 AND 12 / (o.amt + (SELECT COUNT(*) FROM i) - 4) > 2",
        ["scalar_shown_filtered"] = "SELECT * FROM (SELECT o.id, o.k, 12 / (o.amt + (SELECT COUNT(*) FROM i) - 4) AS x FROM o) y WHERE y.k = 1",
        ["second_scalar"] = "SELECT o.id, (SELECT MAX(i.k) FROM i) AS m, 12 / (o.amt + (SELECT COUNT(*) FROM i) - 4) AS x FROM o",
        ["inner"] = "SELECT o.id, o.k, 12 / (o.amt + c.n - 4) AS x FROM o CROSS JOIN (SELECT COUNT(*) AS n FROM i) c",
        ["left"] = "SELECT o.id, o.k, 12 / (o.amt + i.id - 4) AS x FROM o LEFT JOIN i ON o.k = i.k",
        // two LEFT joins to small tables are one star join, which keeps the rows of o itself
        ["star"] = "SELECT o.id, 12 / (o.amt + i.id - 4) AS x, j.id AS j FROM o LEFT JOIN i ON o.k = i.k LEFT JOIN i j ON o.amt = j.k",
        ["star_filtered"] = "SELECT o.id, 12 / (o.amt + i.id - 4) AS x, j.id AS j FROM (SELECT * FROM o WHERE k = 1) o LEFT JOIN i ON o.k = i.k LEFT JOIN i j ON o.amt = j.k",
        // the chain fused into the star projects, but its input is gathered on worker 0
        ["star_gathered"] = "SELECT o.id, 12 / (o.amt + i.id - 4) AS x, j.id AS j FROM (SELECT id, k, amt + 0 AS amt FROM (SELECT * FROM o ORDER BY id LIMIT 100) t) o "
            + "LEFT JOIN i ON o.k = i.k LEFT JOIN i j ON o.amt = j.k",
        // a second join over the output of a first
        ["star_scalar"] = "SELECT o.id, o.k, o.amt, i.id AS i1, i.k AS i2, j.id AS j1, j.k AS j2, 12 / (o.amt + (SELECT COUNT(*) FROM i) - 4) AS x "
            + "FROM o LEFT JOIN i ON o.k = i.k LEFT JOIN i j ON o.amt = j.k",
        ["left_scalar"] = "SELECT o.id, o.k, o.amt, i.id AS i1, i.k AS i2, 12 / (o.amt + (SELECT COUNT(*) FROM i) - 4) AS x FROM o LEFT JOIN i ON o.k = i.k",
        ["left_filter_scalar"] = "SELECT o.id, o.k, o.amt, i.id AS i1, i.k AS i2, 12 / (o.amt + (SELECT COUNT(*) FROM i) - 4) AS x "
            + "FROM o LEFT JOIN i ON o.k = i.k WHERE COALESCE(i.k, 1) > 0",
        ["inner_scalar"] = "SELECT o.id, o.k, o.amt, c.n, 12 / (o.amt + (SELECT COUNT(*) FROM i) - 4) AS x "
            + "FROM o CROSS JOIN (SELECT MIN(k) AS n FROM i) c WHERE o.k + c.n > 0",
        // over another view, whose rows sit where its table, its GROUP BY or its LIMIT puts them
        ["view_filtered"] = "SELECT f.id, 12 / (f.amt + (SELECT COUNT(*) FROM i) - 4) AS x FROM f",
        ["view_grouped"] = "SELECT f.id, 12 / (f.amt + (SELECT COUNT(*) FROM i) - 4) AS x FROM f",
        ["view_gathered"] = "SELECT f.id, 12 / (f.amt + (SELECT COUNT(*) FROM i) - 4) AS x FROM f",
    };

    private static string FeedingView(string query) => "CREATE VIEW f AS " + query switch
    {
        "view_grouped" => "SELECT id, k, SUM(amt) AS amt FROM o GROUP BY id, k",
        "view_gathered" => "SELECT * FROM o ORDER BY id LIMIT 100",
        _ => "SELECT * FROM o WHERE k = 1",
    };

    // The stored rows a broadcast join pairs with its right side.
    private static bool IsBroadcastLeft(ReshardSpec spec, ReshardFile file) =>
        (file.Name == "left.arrows" && IsBroadcastJoin(spec)) || file.Name == StarLeftJoinOp.FactFileName;

    public static TheoryData<string, bool, bool> RaisingCases()
    {
        var data = new TheoryData<string, bool, bool>();
        foreach (var query in Raising.Keys)
        {
            data.Add(query, false, false);
            data.Add(query, false, true);
            data.Add(query, true, false);
        }

        return data;
    }

    /// <summary>After a re-shard a row's delete reaches the worker that holds the row. Elsewhere the row would stay,
    /// cancelled only in the sum over workers, and raise when the right side moves: a step that must not fail would.
    /// Also for a snapshot that a re-shard before the fix spread anywhere, whose deletes had already gone elsewhere.</summary>
    [Theory]
    [MemberData(nameof(RaisingCases))]
    public async Task A_deleted_row_raises_nothing_after_a_reshard(string query, bool sameTick, bool spreadBefore)
    {
        string[] sql =
        [
            "CREATE TABLE o (id BIGINT NOT NULL, k BIGINT, amt BIGINT)",
            "CREATE TABLE i (id BIGINT NOT NULL, k BIGINT)",
            FeedingView(query),
            "CREATE VIEW v AS " + Raising[query],
        ];
        ParallelCompiledProgram Program(int workers)
        {
            Assert.True(SqlProgram.TryCompileParallel(
                sql, Views, workers, out var p, ArrowSqlSnapshotCodecs.Instance, new CompileOptions { BroadcastSmallDimensionJoins = true }));
            return p!;
        }

        static void Outer(ParallelCompiledProgram p, long weight) =>
            p.Table("o").Push([.. Enumerable.Range(0, 20).Select(n => (new object?[] { (long)n, 1L, 2L }, weight))]);

        static void Count(ParallelCompiledProgram p, long id) => p.Table("i").Push([(new object?[] { id, 1L }, 1L)]);

        var fs = new InMemoryTableFileSystem();
        using (var producer = Program(2))
        {
            var lefts = producer.ReshardSpecs.Values.SelectMany(s => s.Files.Where(f => IsBroadcastLeft(s, f))).ToList();
            Assert.NotEmpty(lefts);
            Assert.DoesNotContain(lefts, f => f.Placement is ReshardPlacement.Linear);
            Assert.Equal(
                query.StartsWith("star", StringComparison.Ordinal) ? 1 : 0,
                producer.ReshardSpecs.Values.Count(s => s.OperatorType.StartsWith("StarLeftJoinOp", StringComparison.Ordinal)));
            Outer(producer, 1);
            Count(producer, 1);
            producer.Step();
            await ParallelSnapshot.WriteAsync(producer.Circuit, fs);
        }

        var deleted = false;
        if (spreadBefore)
        {
            using var four = Program(4);
            var anywhere = four.ReshardSpecs.ToDictionary(
                kv => kv.Key,
                kv => kv.Value with
                {
                    Files = kv.Value.Files
                        .Select(f => f is IndexedReshardFile left && IsBroadcastLeft(kv.Value, f) ? left with { Placement = ReshardPlacement.Anywhere } : f)
                        .ToList(),
                });
            await ParallelReshard.RewriteAsync(fs, new ParallelCompiledProgram(four.Circuit, four.Inputs, four.Outputs, anywhere));
            await ParallelSnapshot.ReadAsync(four.Circuit, fs);
            Outer(four, -1);
            four.Step();
            deleted = true;
            await ParallelSnapshot.WriteAsync(four.Circuit, fs);
        }

        using var restored = Program(3);
        await ParallelReshard.RewriteAsync(fs, restored);
        await ParallelSnapshot.ReadAsync(restored.Circuit, fs);
        if (!deleted)
        {
            Outer(restored, -1);
            if (!sameTick)
            {
                restored.Step();
            }
        }

        Count(restored, 2);
        restored.Step();
        Assert.Empty(restored.Outputs["v"].CurrentView);
    }
}
