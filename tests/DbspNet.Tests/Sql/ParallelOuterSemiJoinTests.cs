// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Parallel ≡ serial for the joins the structural parallel program compile used to
/// refuse: equi LEFT / RIGHT / FULL outer joins, outer joins with a residual (the
/// anti-join lowering keyed on the whole preserved row), and semi / anti joins
/// (EXISTS / IN / NOT EXISTS / NOT IN), scalar subqueries, and EXCEPT. The same program is compiled serially
/// (<see cref="SqlProgram.Compile"/>) and at W = 1/2/4
/// (<see cref="SqlProgram.TryCompileParallel"/>), driven with the same random
/// <b>arbitrary signed</b> deltas (weights ±1/±2, including deletes of rows never
/// inserted, so accumulated weights go negative), and every output view's integrated
/// contents must match after every tick.
/// <para>
/// Keys come from tiny domains with NULLs, so preserved-side NULL keys, duplicate
/// rows and many-to-many matches all occur. Several views aggregate a join's output
/// on its key, which exercises the partition each join records: a dishonest
/// partition would let the aggregate skip its shuffle and split a group.
/// </para>
/// </summary>
public class ParallelOuterSemiJoinTests
{
    private static readonly string[] Tables =
    [
        "CREATE TABLE a (k1 INT, k2 VARCHAR, v BIGINT, ts INT)",
        "CREATE TABLE b (k1 INT, k2 VARCHAR, w BIGINT, eff INT, en INT)",
        // NOT NULL operands, deliberately of different types (INT probe, BIGINT
        // subquery column) so the IN / NOT IN key takes the resolver's common-type cast.
        "CREATE TABLE c (x INT NOT NULL, tag VARCHAR NOT NULL)",
        "CREATE TABLE d (y BIGINT NOT NULL, g INT NOT NULL)",
        // A DATE correlated against a TIMESTAMP (the common type), and a REAL column:
        // every column type must partition-hash, at ingest and as a key.
        "CREATE TABLE e (dt DATE NOT NULL, r REAL)",
        "CREATE TABLE f (ts TIMESTAMP NOT NULL, n INT NOT NULL)",
    ];

    private static readonly (string Name, string Sql)[] Views =
    [
        // Equi outer joins: single key, multi-column key, all three join types.
        ("lj", "SELECT a.k1, a.k2, a.v, b.w FROM a LEFT JOIN b ON a.k1 = b.k1"),
        ("lj2", "SELECT a.k1, a.k2, a.v, b.w FROM a LEFT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2"),
        ("rj2", "SELECT a.v, b.k1, b.k2, b.w FROM a RIGHT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2"),
        ("fj", "SELECT a.k1, a.v, b.k1 AS bk, b.w FROM a FULL JOIN b ON a.k1 = b.k1"),
        // INT = BIGINT equi-key: both sides must hash the coerced key alike.
        ("lj_mixed", "SELECT c.x, c.tag, d.g FROM c LEFT JOIN d ON c.x = d.y"),
        ("fj_mixed", "SELECT c.x, d.y, d.g FROM c FULL JOIN d ON c.x = d.y"),

        // Outer joins with a residual: the temporal-SCD BETWEEN shape on LEFT, plus
        // RIGHT and FULL so both preserved-side anti-joins run.
        ("scd", "SELECT a.k1, a.ts, a.v, b.w FROM a LEFT JOIN b ON a.k1 = b.k1 AND a.ts BETWEEN b.eff AND b.en"),
        ("rres", "SELECT a.v, b.k1, b.w FROM a RIGHT JOIN b ON a.k1 = b.k1 AND a.v < b.w"),
        ("fres", "SELECT a.k1, a.v, b.k2, b.w FROM a FULL JOIN b ON a.k2 = b.k2 AND a.ts >= b.eff"),

        // An outer join feeding an aggregate, grouped on the join key (LEFT: the
        // recorded left-key partition lets the aggregate skip its shuffle; RIGHT: the
        // offset right-key partition; FULL: unpartitioned, so it must re-shuffle).
        ("lj_agg", "SELECT a.k1, COUNT(*) AS n, SUM(b.w) AS sw FROM a LEFT JOIN b ON a.k1 = b.k1 GROUP BY a.k1"),
        ("rj_agg", "SELECT b.k1, b.k2, COUNT(*) AS n, SUM(a.v) AS sv FROM a RIGHT JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY b.k1, b.k2"),
        ("fj_agg", "SELECT a.k1, COUNT(*) AS n FROM a FULL JOIN b ON a.k1 = b.k1 GROUP BY a.k1"),
        ("scd_agg", "SELECT a.k1, COUNT(*) AS n, SUM(b.w) AS sw FROM a LEFT JOIN b ON a.k1 = b.k1 AND a.ts BETWEEN b.eff AND b.en GROUP BY a.k1"),

        // The views above reach their aggregate through a column-pruning projection,
        // which drops partition tracking. These use every join column, so the
        // aggregate reads the join output DIRECTLY and consults the partition the join
        // recorded. Grouping by a.k1 makes a dishonest claim bite: the NULL a.k1 group
        // (LEFT: NULL-key bypass rows; RIGHT: unmatched right rows) would split.
        ("lj_direct", "SELECT a.k1, COUNT(*) AS n, SUM(b.w) AS sw, SUM(b.k1) AS sk FROM a LEFT JOIN b ON a.k1 = b.k1 GROUP BY a.k1"),
        ("rj_direct", "SELECT a.k1, COUNT(*) AS n, SUM(a.v) AS sv, SUM(b.k1) AS sk FROM a RIGHT JOIN b ON a.k1 = b.k1 GROUP BY a.k1"),
        ("fj_direct", "SELECT a.k1, COUNT(*) AS n, SUM(a.v) AS sv, SUM(b.k1) AS sk FROM a FULL JOIN b ON a.k1 = b.k1 GROUP BY a.k1"),

        // Semi / anti joins: uncorrelated and correlated, EXISTS and IN.
        ("ex", "SELECT a.k1, a.v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k1 = a.k1)"),
        ("nex", "SELECT a.k1, a.k2, a.v FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k1 = a.k1 AND b.k2 = a.k2)"),
        ("inq", "SELECT a.k1, a.v FROM a WHERE a.k1 IN (SELECT k1 FROM b)"),
        ("inq_corr", "SELECT a.k1, a.k2 FROM a WHERE a.k2 IN (SELECT k2 FROM b WHERE b.k1 = a.k1)"),
        ("notin", "SELECT c.x, c.tag FROM c WHERE c.x NOT IN (SELECT y FROM d)"),
        ("notin_corr", "SELECT c.x, c.tag FROM c WHERE c.x NOT IN (SELECT y FROM d WHERE d.g = c.x)"),
        ("ex_agg", "SELECT a.k1, COUNT(*) AS n FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k1 = a.k1) GROUP BY a.k1"),
        // Semi / anti join read directly by an aggregate (every outer column used).
        ("ex_direct", "SELECT a.k1, COUNT(*) AS n, SUM(a.v) AS sv, MIN(a.k2) AS mk, SUM(a.ts) AS st FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k1 = a.k1) GROUP BY a.k1"),
        ("ex_mixed", "SELECT e.dt, e.r FROM e WHERE EXISTS (SELECT 1 FROM f WHERE f.ts = e.dt)"),
        // DATE outer against TIMESTAMP inner, at the common type.
        ("nex_mixed", "SELECT e.dt FROM e WHERE NOT EXISTS (SELECT 1 FROM f WHERE f.ts = e.dt)"),
        // The inner key under a truncating cast, projected as the key (TPC-DI's daily_market_pulse).
        ("nex_trunc", "SELECT e.dt FROM e WHERE NOT EXISTS (SELECT 1 FROM f WHERE CAST(f.ts AS DATE) = e.dt)"),
        ("real_agg", "SELECT e.r, COUNT(*) AS n FROM e GROUP BY e.r"),
        ("nex_direct", "SELECT a.k1, COUNT(*) AS n, SUM(a.v) AS sv, MIN(a.k2) AS mk, SUM(a.ts) AS st FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k1 = a.k1) GROUP BY a.k1"),

        // Uncorrelated scalar subqueries: the one row is broadcast. MAX is NULL and COUNT 0 over no rows.
        ("s_max", "SELECT a.k1, a.v, (SELECT MAX(w) FROM b) AS m FROM a"),
        ("s_where", "SELECT a.k1, a.v FROM a WHERE a.v > (SELECT MIN(w) FROM b)"),
        ("s_two", "SELECT a.k1, (SELECT COUNT(*) FROM b WHERE b.w > 3) AS n, (SELECT SUM(y) FROM d) AS s FROM a"),
        ("s_nested", "SELECT a.k1, (SELECT COUNT(*) FROM b WHERE b.w > (SELECT MIN(y) FROM d)) AS n FROM a"),
        ("s_ex", "SELECT a.k1, a.v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.w = 3) OR a.v = 5"),
        // The outer side is grouped, so partitioned, on k1, and the scalar join's output claims that to
        // the aggregate above, which skips its exchange.
        ("s_direct", "SELECT x.k1, SUM(x.n) AS n, SUM(x.m) AS m FROM (SELECT g.k1, g.n, (SELECT MAX(w) FROM b) AS m "
            + "FROM (SELECT k1, COUNT(*) AS n FROM a GROUP BY k1) AS g) AS x GROUP BY x.k1"),

        // Correlated: a keyed LEFT JOIN. An unmatched or NULL key reads the subquery over no rows.
        ("c_count", "SELECT a.k1, a.v, (SELECT COUNT(*) FROM b WHERE b.k1 = a.k1) AS n FROM a"),
        ("c_sum2", "SELECT a.k1, a.k2, (SELECT SUM(w) FROM b WHERE b.k1 = a.k1 AND b.k2 = a.k2) AS s FROM a"),
        ("c_mixed", "SELECT c.x, (SELECT MAX(d.g) FROM d WHERE d.y = c.x) AS m FROM c"),
        ("c_date", "SELECT e.dt, (SELECT SUM(f.n) FROM f WHERE f.ts = e.dt) AS s FROM e"),
        ("c_layered", "SELECT a.v, (SELECT COUNT(*) FROM b WHERE b.k1 = a.k1) AS n, (SELECT MAX(w) FROM b WHERE b.k2 = a.k2) AS m FROM a"),
        // The aggregate above reads the claimed partition; the NULL k1 group would split if it were false.
        ("c_direct", "SELECT x.k1, COUNT(*) AS c, SUM(x.v) AS v, MIN(x.k2) AS k2, SUM(x.ts) AS ts, SUM(x.n) AS n FROM "
            + "(SELECT a.k1, a.k2, a.v, a.ts, (SELECT COUNT(*) FROM b WHERE b.k1 = a.k1) AS n FROM a) AS x GROUP BY x.k1"),
        // The subquery's input is already partitioned on k1, so its GROUP BY (k1, k2) skips its exchange and
        // leaves the groups placed by k1, not by the join's key tuple: the join has to move them.
        ("c_elided", "SELECT a.k1, a.k2, (SELECT SUM(t.w) FROM (SELECT k1, MIN(k2) AS k2, SUM(w) AS w FROM b GROUP BY k1) AS t "
            + "WHERE t.k1 = a.k1 AND t.k2 = a.k2) AS s FROM a"),

        // Hidden counts: IN and EXISTS outside a top-level AND, and NOT IN over nullable operands.
        ("h_in_or", "SELECT a.k1, a.v FROM a WHERE a.k1 IN (SELECT k1 FROM b) OR a.v > 4"),
        ("h_exists", "SELECT a.k1, EXISTS (SELECT 1 FROM b WHERE b.k1 = a.k1) AS e FROM a"),
        ("h_notin", "SELECT a.k1, a.v FROM a WHERE a.k1 NOT IN (SELECT k1 FROM b WHERE b.w = 6 AND b.en = 3 AND b.eff = 1)"),
        ("h_notin_corr", "SELECT a.k1, a.v FROM a WHERE a.k1 NOT IN (SELECT k1 FROM b WHERE b.k2 = a.k2)"),

        // EXCEPT, and what reads it.
        ("exc", "SELECT k1, k2 FROM a EXCEPT SELECT k1, k2 FROM b"),
        ("exc3", "SELECT k1, v FROM a EXCEPT SELECT k1, w FROM b EXCEPT SELECT eff, w FROM b"),
        ("exc_agg", "SELECT t.k1, COUNT(*) AS n FROM (SELECT k1, k2 FROM a EXCEPT SELECT k1, k2 FROM b) AS t GROUP BY t.k1"),
        ("exc_dist", "SELECT DISTINCT t.k2 FROM (SELECT k1, k2 FROM a EXCEPT SELECT k1, k2 FROM b) AS t"),
        ("exc_lj", "SELECT t.k1, t.k2, b.w FROM (SELECT k1, k2 FROM a EXCEPT SELECT k1, k2 FROM b) AS t LEFT JOIN b ON t.k1 = b.k1"),
    ];

    // Constructs whose rows never go negative: an EXCEPT's sides are DISTINCT.
    private static readonly HashSet<string> NeverNegative = ["exc", "exc3", "exc_dist"];

    private static string[] Program(params (string Name, string Sql)[] views) =>
        [.. Tables, .. views.Select(v => $"CREATE VIEW {v.Name} AS {v.Sql}")];

    private static Dictionary<string, long> Materialize(ZSet<StructuralRow, Z64> zset, int width)
    {
        var map = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var kv in zset)
        {
            var cells = new string[width];
            for (var i = 0; i < width; i++)
            {
                // -0.0 equals +0.0, so a group keeps whichever copy arrived first —
                // an order serial and parallel need not share. Compare by value.
                cells[i] = kv.Key[i] switch
                {
                    null => "<null>",
                    float f when f == 0 => "0",
                    double d when d == 0 => "0",
                    var v => v.ToString()!,
                };
            }

            var key = string.Join("|", cells);
            map[key] = map.GetValueOrDefault(key) + kv.Value.Value;
            if (map[key] == 0)
            {
                map.Remove(key);
            }
        }

        return map;
    }

    private const long Day = 86_400_000_000L;

    private static object? Pick(Random rng, params object?[] domain) => domain[rng.Next(domain.Length)];

    // One tick's deltas per table. Weights are ±1 / ±2 with no regard for what was
    // inserted before, so deletes of never-inserted rows (negative accumulations) occur.
    // Tables e/f draw from their own generator (typedRng) so adding them left the a–d
    // streams, and so every existing view's coverage, unchanged.
    private static Dictionary<string, List<(object?[] Values, long Weight)>> RandomTick(Random rng, Random typedRng)
    {
        List<(object?[], long)> Rows(int max, Func<object?[]> row, Random? from = null)
        {
            var r = from ?? rng;
            var list = new List<(object?[], long)>();
            for (var n = r.Next(max + 1); n > 0; n--)
            {
                list.Add((row(), r.Next(4) switch { 0 => -2, 1 => -1, 2 => 1, _ => 2 }));
            }

            return list;
        }

        return new Dictionary<string, List<(object?[] Values, long Weight)>>(StringComparer.Ordinal)
        {
            ["a"] = Rows(6, () => [Pick(rng, null, 1, 2, 3), Pick(rng, null, "x", "y"), Pick(rng, 1L, 2L, 5L), Pick(rng, null, 0, 1, 2, 3)]),
            ["b"] = Rows(6, () => [Pick(rng, null, 1, 2, 3), Pick(rng, null, "x", "y"), Pick(rng, 1L, 3L, 6L), Pick(rng, null, 0, 1), Pick(rng, 1, 2, 3)]),
            ["c"] = Rows(4, () => [Pick(rng, 1, 2, 3, 4)!, Pick(rng, "p", "q")!]),
            ["d"] = Rows(4, () => [Pick(rng, 1L, 2L, 3L)!, Pick(rng, 1, 2, 3, 4)!]),
            ["e"] = Rows(
                4,
                () => [Pick(typedRng, new Date32(1), new Date32(2), new Date32(3))!, Pick(typedRng, null, 0.5f, -0.0f, 0.0f, 2.25f)],
                typedRng),
            ["f"] = Rows(
                4,
                () => [Pick(typedRng, new Timestamp(Day), new Timestamp(2 * Day), new Timestamp((2 * Day) + 7))!, Pick(typedRng, 1, 2)!],
                typedRng),
        };
    }

    private static void AssertParallelMatchesSerial(string[] program, string[] outputs, int workers, int seed, int ticks = 25)
    {
        var outputSet = new HashSet<string>(outputs, StringComparer.Ordinal);
        var serial = SqlProgram.Compile(program, outputSet);
        Assert.True(
            SqlProgram.TryCompileParallel(program, outputSet, workers, out var parallel),
            "parallel program compile refused");

        // Non-vacuity: every view must be non-empty at some tick, and (see below) hold
        // a negative weight at some tick (the arbitrary-signed case), across the run.
        var sawRows = new HashSet<string>(StringComparer.Ordinal);
        var sawNegative = new HashSet<string>(StringComparer.Ordinal);
        using (parallel)
        {
            var rng = new Random(seed);
            var typedRng = new Random(seed + 1_000);
            for (var t = 0; t < ticks; t++)
            {
                foreach (var (table, deltas) in RandomTick(rng, typedRng))
                {
                    serial.Table(table).Push(deltas);
                    parallel!.Table(table).Push(deltas);
                }

                serial.Step();
                parallel!.Step();

                foreach (var name in outputs)
                {
                    var s = serial.Outputs[name];
                    var p = parallel.Outputs[name];
                    var expected = Materialize(s.CurrentView, s.Schema.Count);
                    var actual = Materialize(p.CurrentView, p.Schema.Count);
                    if (expected.Count > 0)
                    {
                        sawRows.Add(name);
                    }

                    if (expected.Values.Any(w => w < 0))
                    {
                        sawNegative.Add(name);
                    }

                    if (!expected.OrderBy(kv => kv.Key).SequenceEqual(actual.OrderBy(kv => kv.Key)))
                    {
                        Assert.Fail(
                            $"view {name}, W={workers}, seed={seed}, tick {t}: parallel != serial\n"
                            + $"serial:   {string.Join(", ", expected.OrderBy(kv => kv.Key).Select(kv => $"[{kv.Key}]x{kv.Value}"))}\n"
                            + $"parallel: {string.Join(", ", actual.OrderBy(kv => kv.Key).Select(kv => $"[{kv.Key}]x{kv.Value}"))}");
                    }

                    // The delta-maintained row count (weights summed, SQL COUNT(*)), first read at a
                    // seed-dependent tick (before it the count is untracked), then advanced by every Step.
                    if (t >= seed % 3)
                    {
                        var weights = s.CurrentView.Sum(kv => kv.Value.Value);
                        Assert.True(
                            weights == p.RowCount && weights == s.RowCount,
                            $"view {name}, W={workers}, seed={seed}, tick {t}: RowCount {p.RowCount} (serial {s.RowCount}) != {weights}");
                    }
                }
            }
        }

        Assert.True(sawRows.SetEquals(outputs), "some view never produced a row: " + string.Join(", ", outputs.Except(sawRows)));
        // An aggregate emits each group at weight +1 (its COUNT/SUM carry the sign), so
        // only the non-aggregate views must surface a negative row weight.
        var signed = outputs.Where(o => !o.EndsWith("_agg", StringComparison.Ordinal) && !o.EndsWith("_direct", StringComparison.Ordinal) && o != "top" && !NeverNegative.Contains(o)).ToArray();
        Assert.True(
            sawNegative.IsSupersetOf(signed),
            "some view never held a negative weight: " + string.Join(", ", signed.Except(sawNegative)));
    }

    public static TheoryData<string, int> ViewCases()
    {
        var data = new TheoryData<string, int>();
        foreach (var (name, _) in Views)
        {
            foreach (var w in new[] { 1, 2, 4 })
            {
                data.Add(name, w);
            }
        }

        return data;
    }

    /// <summary>One view per program, so a refusal or mismatch names its construct.</summary>
    [Theory]
    [MemberData(nameof(ViewCases))]
    public void View_ParallelMatchesSerial_ArbitrarySignedStreams(string view, int workers)
    {
        var program = Program(Views.Single(v => v.Name == view));
        for (var seed = 1; seed <= 8; seed++)
        {
            AssertParallelMatchesSerial(program, [view], workers, seed);
        }
    }

    /// <summary>
    /// Every view in one program: views share the table inputs, and the parallel
    /// compile must accept the whole program.
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(4)]
    public void WholeProgram_ParallelMatchesSerial(int workers)
    {
        AssertParallelMatchesSerial(
            Program(Views), Views.Select(v => v.Name).ToArray(), workers, seed: 4242, ticks: 40);
    }

    /// <summary>
    /// A view reading another view's outer-join output: the downstream join and
    /// aggregate see a stream compiled in a different view's context.
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(4)]
    public void ChainedViews_ParallelMatchesSerial(int workers)
    {
        var program = Program(
            ("base_lj", "SELECT a.k1, a.k2, a.v, b.w FROM a LEFT JOIN b ON a.k1 = b.k1 AND a.ts BETWEEN b.eff AND b.en"),
            ("top", "SELECT base_lj.k1, COUNT(*) AS n FROM base_lj WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k2 = base_lj.k2) GROUP BY base_lj.k1"));
        for (var seed = 1; seed <= 5; seed++)
        {
            AssertParallelMatchesSerial(program, ["base_lj", "top"], workers, seed);
        }
    }
}
