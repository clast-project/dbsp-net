// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// What the parallel compile of scalar subqueries and EXCEPT gains (#161, docs/design-structural-parallel.md
// §9.6): programs that used to fall back to the serial circuit, timed serial and at several W, for one
// bulk-load tick and then for small ticks on the loaded state. `skip` prices the correlated join's
// subquery-side exchange: it replaces that operator, in the built circuit only, by one that indexes the
// rows where they are, after checking that every row is already on the worker its key hashes to.
//   dotnet run --project src/DbspNet.Benchmarks -c Release -- scalarpar scale [programs] [Ws] [reps] [outer] [inner]
//   ... scalarpar prof [programs] [Ws] [reps]      per-operator profile (perturbs the step)
//   ... scalarpar proto [programs] [Ws] [reps]     the plain join against the prototypes of #165; gt_* only, W = 0 is serial
//   ... scalarpar check [seeds]                    the prototypes' views against answers from the raw rows
//   ... scalarpar skip [programs] [Ws] [reps]      base and skip interleaved; corr, corr_wide and except only
//   ... scalarpar pairs [programs] [Ws] [reps]     the placements of a subquery's pairs without an equality (§9.7); lt_* only
using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Circuit.Operators;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;

namespace DbspNet.Benchmarks;

internal static class ScalarSubqueryParallelBenchmark
{
    private sealed record Shape(string Name, string Sql, int Outer, int Inner, int Keys, (int Rows, int Ticks)[] Ticks);

    private static readonly (int, int)[] Fine = [(10, 200), (100, 200), (1_000, 50), (10_000, 10)];

    // Ticks that rewrite the whole view (a broadcast scalar that moves) are few: each one is O(|outer|).
    private static readonly (int, int)[] Coarse = [(100, 5), (10_000, 5)];

    private static Shape[] Shapes(int outer, int inner) =>
    [
        // A scalar the ticks never move: only the loaded rows with g = 9 count, and no tick touches one. (A global
        // MAX would price MAX instead: a tick that deletes from its one group rescans the group.)
        new("uncorr_same", "SELECT o.id, o.amt, (SELECT SUM(i.qty) FROM i WHERE i.g = 9) AS m FROM o", outer, inner, inner / 5, Fine),
        new("uncorr_sum", "SELECT o.id, o.amt, (SELECT SUM(i.qty) FROM i) AS m FROM o", outer, inner, inner / 5, Coarse),
        // The same moving scalar, but only compared with a constant (#165): its answer never changes.
        new("uncorr_cmp", "SELECT o.id, o.amt FROM o WHERE (SELECT SUM(i.qty) FROM i) > 0", outer, inner, inner / 5, Coarse),
        new("corr_cmp", "SELECT o.id, (SELECT SUM(i.qty) FROM i WHERE i.k = o.k) > 1000 AS b FROM o", outer, inner, inner / 5, Coarse),
        // Outer rows compared with a scalar (#165, docs/design-scalar-comparison-join.md). gt_sum is the issue's
        // query: 999 distinct compared values, so a value that is crossed moves ~1,000 rows. gt_fine has ~1M
        // distinct values: a tick crosses a few rows.
        new("gt_sum", "SELECT o.id, o.amt FROM o WHERE o.amt * 1000000 > (SELECT SUM(i.qty) FROM i)", outer, inner, inner / 5, Coarse),
        new("gt_fine", "SELECT o.id, o.amt FROM o WHERE (o.amt * 1000 + o.id % 1000) * 1000 > (SELECT SUM(i.qty) FROM i)", outer, inner, inner / 5, Coarse),
        // gt_fine with ticks large enough that option 2's runs merge into the loaded one (a quarter of its rows).
        new("gt_merge", "SELECT o.id, o.amt FROM o WHERE (o.amt * 1000 + o.id % 1000) * 1000 > (SELECT SUM(i.qty) FROM i)", outer, inner, inner / 5, [(200_000, 6)]),
        // The scalar never moves (g = 9): what the ordinary outer changes pay.
        new("gt_still", "SELECT o.id, o.amt FROM o WHERE (o.amt * 1000 + o.id % 1000) * 10 > (SELECT SUM(i.qty) FROM i WHERE i.g = 9)", outer, inner, inner / 5, Fine),
        // Correlated: four groups of a quarter of the table each, and 200k groups of five rows.
        new("gt_corr_big", "SELECT o.id, o.amt FROM o WHERE (o.amt * 1000 + o.id % 1000) * 250 > (SELECT SUM(i.qty) FROM i WHERE i.g = o.g)", outer, inner, inner / 5, Coarse),
        new("gt_corr_small", "SELECT o.id, o.amt FROM o WHERE o.amt * 5 > (SELECT SUM(i.qty) FROM i WHERE i.k = o.k)", outer, inner, inner / 5, Fine),
        // The scalar jumps between 100 and 900 each tick, so 80% of the outer rows really change.
        new("gt_jump", "SELECT o.id, o.amt FROM o WHERE o.amt > (SELECT SUM(i.qty) FROM i WHERE i.g = 8)", outer, inner, inner / 5, [(100, 6)]),
        // A predicate on outer columns alone beside the comparison: the join need not store the rows it drops, 3 of 4 here.
        new("and_sum", "SELECT o.id, o.amt FROM o WHERE o.g = 1 AND o.amt * 1000000 > (SELECT SUM(i.qty) FROM i)", outer, inner, inner / 5, Coarse),
        new("and_corr", "SELECT o.id, o.amt FROM o WHERE o.g = 1 AND o.amt * 5 > (SELECT SUM(i.qty) FROM i WHERE i.k = o.k)", outer, inner, inner / 5, Fine),
        // The scalar is shown, so a move rewrites every row that passes. (A WHERE beside a select-list scalar is below its join anyway.)
        new("and_shown", "SELECT x.id, x.s FROM (SELECT o.id, o.g, (SELECT SUM(i.qty) FROM i) AS s FROM o) x WHERE x.g = 1", outer, inner, inner / 5, Coarse),
        // Nothing but the outer predicate reads a row, and no one reads the scalar.
        new("and_unread", "SELECT x.id FROM (SELECT o.id, o.g, (SELECT SUM(i.qty) FROM i) AS s FROM o) x WHERE x.g = 1", outer, inner, inner / 5, Coarse),
        // The worst case: the predicate drops nothing.
        new("and_all", "SELECT o.id, o.amt FROM o WHERE o.g < 4 AND o.amt * 1000000 > (SELECT SUM(i.qty) FROM i)", outer, inner, inner / 5, Coarse),
        new("corr", "SELECT o.id, o.amt, (SELECT SUM(i.qty) FROM i WHERE i.k = o.k) AS s FROM o", outer, inner, inner / 5, Fine),
        // The exchange's worst case: one inner row per group, and few outer rows to join.
        new("corr_wide", "SELECT o.id, o.amt, (SELECT SUM(i.qty) FROM i WHERE i.k = o.k) AS s FROM o", outer / 10, inner, inner, Fine),
        new("notin", "SELECT o.id, o.amt FROM o WHERE o.k NOT IN (SELECT i.k FROM i WHERE i.qty > 900)", outer, inner, inner / 5, Coarse),
        // The nullable forms that join the subquery's status (#164): per group, and beside a match count in SELECT.
        new("notin_corr", "SELECT o.id, o.amt FROM o WHERE o.k NOT IN (SELECT i.k FROM i WHERE i.qty > 900 AND i.g = o.g)", outer, inner, inner / 5, Coarse),
        new("in_select", "SELECT o.id, o.k IN (SELECT i.k FROM i WHERE i.qty > 900) AS b FROM o", outer, inner, inner / 5, Coarse),
        new("except", "SELECT o.k, o.g FROM o EXCEPT SELECT i.k, i.g FROM i", outer, inner, inner / 2, Fine),
    ];

    // Correlated without an equality (#115 step 4): about 3M pairs of an outer value and an inner row each, half of
    // which match, but for lt_near, where 1 in 200 does. o.amt has 999 values; with the outer id there are as many as rows.
    private static readonly Shape[] PairShapes =
    [
        new("lt_few", "SELECT o.id, (SELECT SUM(i.id) FROM i WHERE i.qty < o.amt) AS n FROM o", 30_000, 3_000, 600, [(4, 50), (40, 10)]),
        new("lt_near", "SELECT o.id, (SELECT SUM(i.id) FROM i WHERE i.qty < o.amt AND i.qty > o.amt - 6) AS n FROM o", 30_000, 3_000, 600, [(4, 50), (40, 10)]),
        new("lt_even", "SELECT o.id, (SELECT SUM(i.id) FROM i WHERE i.qty < o.amt AND i.id <> o.id) AS n FROM o", 1_800, 1_800, 360, [(4, 50), (40, 10)]),
        new("lt_many", "SELECT o.id, (SELECT SUM(i.id) FROM i WHERE i.qty < o.amt AND i.id <> o.id) AS n FROM o", 10_000, 300, 60, [(4, 50), (40, 10)]),
    ];

    // What `pairs` runs beside the grid, which has no name: both sides on one worker, or one of them on every worker.
    private static readonly string[] PairArms = ["gather", "outer", "inner"];

    private static CompileOptions? PairOptions(string how) => how switch
    {
        "gather" => new CompileOptions { GatherSubqueryPairs = true },
        "outer" or "inner" => new CompileOptions
        {
            BroadcastMaxRows = 1,
            RelationRowCounts = new Dictionary<string, long>(StringComparer.Ordinal) { ["o"] = how == "outer" ? 1 : 2, ["i"] = how == "inner" ? 1 : 2 },
        },
        _ => null,
    };

    private static string[] Program(Shape s) =>
    [
        "CREATE TABLE o (id BIGINT NOT NULL, k BIGINT, g BIGINT, amt BIGINT NOT NULL)",
        "CREATE TABLE i (id BIGINT NOT NULL, k BIGINT, g BIGINT, qty BIGINT NOT NULL)",
        "CREATE VIEW v AS " + s.Sql,
    ];

    private sealed record Data(Rows Bulk, Rows[][] Ticks);

    private sealed record Rows(List<(object?[] Values, long Weight)> O, List<(object?[] Values, long Weight)> I);

    private sealed record Result(double BulkPush, double BulkStep, double BulkGc, double BulkAllocMiB, double LiveMiB, double[] TickMeanUs, double[] TickStepUs, double[] TickP95Us, long Digest, long RowCount);

    public static int Run(string[] args)
    {
        if (args.Length > 1 && args[1] == "check")
        {
            return ScalarCompareJoinCheck.Run(args.Length > 2 ? int.Parse(args[2], CultureInfo.InvariantCulture) : 20);
        }

        string At(int i, string d) => args.Length > i ? args[i] : d;
        int IntAt(int i, int d) => args.Length > i ? int.Parse(args[i], CultureInfo.InvariantCulture) : d;
        var mode = At(1, "scale");
        var names = At(2, "all");
        var ws = At(3, "1,2,4,8,10,12").Split(',').Select(x => int.Parse(x, CultureInfo.InvariantCulture)).ToArray();
        var reps = IntAt(4, 5);
        var shapes = (OfPairs(mode, names) ? PairShapes : Shapes(IntAt(5, 1_000_000), IntAt(6, 1_000_000)))
            .Where(s => names == "all" ? (mode != "skip" || Skippable(s)) && (mode != "proto" || Comparison(s)) : names.Split(',').Contains(s.Name)).ToArray();
        if (Problem(mode, names, shapes) is { } problem)
        {
            Console.Error.WriteLine("scalarpar: " + problem);
            return 1;
        }

        // The prototypes replace the plain join, and their base is the engine before it had FilteredScalarJoinOp.
        ScalarFilterFoldMode.Enabled = mode != "proto";

        // SCALAR_ORDER=0: a move of the scalar reads every outer row (docs/design-scalar-comparison-join.md section 10).
        ScalarOrderMode.Enabled = Environment.GetEnvironmentVariable("SCALAR_ORDER") != "0";
        Console.WriteLine($"# scalarpar {mode} ServerGC={System.Runtime.GCSettings.IsServerGC} DATAS={Environment.GetEnvironmentVariable("DOTNET_GCDynamicAdaptationMode") ?? "default"} reps={reps}");
        foreach (var s in shapes)
        {
            var data = Generate(s);
            Console.WriteLine();
            Console.WriteLine($"## {s.Name}: outer={s.Outer:N0} inner={s.Inner:N0} keys={s.Keys:N0}  {s.Sql}");
            if (mode == "prof")
            {
                foreach (var w in ws)
                {
                    Profile(s, data, w, reps);
                }

                continue;
            }

            // Arm: (W, what replaces part of the circuit). W = 0 is the serial program, what the server ran before #161.
            var arms = mode == "skip"
                ? ws.Where(w => w > 1).SelectMany(w => new[] { (W: w, How: ""), (W: w, How: "skip") }).ToArray()
                : mode == "proto"
                ? ws.SelectMany(w => ScalarCompareJoinPrototypes.Kinds.Prepend("").Select(k => (W: w, How: k))).ToArray()
                : mode == "pairs"
                ? [(0, ""), .. ws.Where(w => w > 1).SelectMany(w => PairArms.Prepend("").Select(k => (w, k)))]
                : [(0, ""), .. ws.Select(w => (w, ""))];
            var results = arms.ToDictionary(a => a, _ => new List<Result>());
            for (var r = -1; r < reps; r++)
            {
                // r = -1 warms the JIT and is dropped. Alternate the order so drift favors no arm.
                foreach (var arm in r % 2 == 0 ? arms : arms.Reverse())
                {
                    IndexInPlaceOp.Verify = r < 0;
                    var res = RunOnce(s, data, arm.W, arm.How);
                    if (r >= 0)
                    {
                        results[arm].Add(res);
                    }
                }
            }

            var all = results.Values.SelectMany(x => x).ToList();
            if (all.Select(x => (x.Digest, x.RowCount)).Distinct().Count() != 1)
            {
                Console.Error.WriteLine($"scalarpar: {s.Name}: the arms' final views differ, so their timings mean nothing:");
                foreach (var (arm, rs) in results)
                {
                    Console.Error.WriteLine($"  W={arm.W}{(arm.How == "" ? "" : " " + arm.How)}: {string.Join(", ", rs.Select(x => $"{x.RowCount} rows/{x.Digest:x}").Distinct())}");
                }

                return 1;
            }

            Console.WriteLine($"   final view {all[0].RowCount:N0} rows; every arm's view identical: yes");
            Report(s, arms, results, sameW: mode is not ("scale" or "pairs"));
        }

        return 0;
    }

    // The shapes whose circuits have an exchange to skip: the correlated join's subquery side, and the inputs of
    // EXCEPT's matching join.
    private static bool Skippable(Shape s) => s.Name is "corr" or "corr_wide" or "except";

    private static bool OfPairs(string mode, string names) => mode == "pairs" || names.StartsWith("lt_", StringComparison.Ordinal);

    private static bool Comparison(Shape s) => s.Name.StartsWith("gt_", StringComparison.Ordinal);

    private static string? Problem(string mode, string names, Shape[] shapes)
    {
        if (mode is not ("scale" or "prof" or "skip" or "proto" or "pairs"))
        {
            return $"unknown mode '{mode}': scale, prof, skip, proto, pairs or check";
        }

        if (shapes.Length == 0 || (names != "all" && shapes.Length != names.Split(',').Length))
        {
            return $"unknown program in '{names}': {string.Join(", ", (OfPairs(mode, names) ? PairShapes : Shapes(100, 100)).Select(s => s.Name))}";
        }

        if (mode == "skip" && shapes.FirstOrDefault(s => !Skippable(s)) is { } none)
        {
            return $"{none.Name} has no exchange that skip can replace";
        }

        if (mode == "proto" && shapes.FirstOrDefault(s => !Comparison(s)) is { } other)
        {
            return $"{other.Name} does not compare outer rows with a scalar";
        }

        foreach (var s in shapes)
        {
            // Generate deletes each loaded row at most once, and never one of the inner side's last 1% (g = 9).
            var outer = s.Ticks.Sum(t => t.Ticks * ((t.Rows + 1) / 4));
            var inner = s.Ticks.Sum(t => t.Ticks * (t.Rows / 4));
            if (s.Outer < outer || s.Inner - (s.Inner / 100) < inner)
            {
                return $"{s.Name}: the ticks delete {outer:N0} outer and {inner:N0} inner rows, more than the {s.Outer:N0} and " +
                    $"{s.Inner - (s.Inner / 100):N0} loaded for them (corr_wide loads a tenth of [outer])";
            }
        }

        return null;
    }

    private static double Med(IEnumerable<double> xs)
    {
        var a = xs.Order().ToArray();
        return a.Length % 2 == 1 ? a[a.Length / 2] : (a[(a.Length / 2) - 1] + a[a.Length / 2]) / 2;
    }

    private static void Report(Shape s, (int W, string How)[] arms, Dictionary<(int W, string How), List<Result>> results, bool sameW)
    {
        void Line(string what, Func<Result, double> f, string unit)
        {
            foreach (var arm in arms)
            {
                var xs = results[arm].Select(f).ToArray();
                // scale, pairs: against serial. skip, proto: against the same W's base, paired by round.
                var b = results[sameW ? (arm.W, "") : (0, "")].Select(f).ToArray();
                var name = (arm.W == 0 ? "serial" : "W=" + arm.W) + (arm.How == "" ? "" : " " + arm.How);
                var ratio = Med(b) / Med(xs);
                var pairs = xs.Zip(b, (x, y) => x < y).Count(x => x);
                Console.WriteLine(
                    $"   {what,-22} {name,-13} {Med(xs),10:F1} {unit}  [{xs.Min(),9:F1} {xs.Max(),9:F1}]  {ratio,6:F2}x  faster in {pairs}/{xs.Length}");
            }
        }

        Line("bulk step", r => r.BulkStep, "ms");
        Line("bulk push", r => r.BulkPush, "ms");
        Line("bulk step gc pause", r => r.BulkGc, "ms");
        Line("bulk step alloc", r => r.BulkAllocMiB, "MiB");
        Line("live after bulk", r => r.LiveMiB, "MiB");
        for (var t = 0; t < s.Ticks.Length; t++)
        {
            var at = t;
            // The mean is the cost: state merges land on some ticks and not others, which a median hides.
            Line($"tick {s.Ticks[t].Rows} step mean", r => r.TickMeanUs[at], "us");
            Line($"tick {s.Ticks[t].Rows} step median", r => r.TickStepUs[at], "us");
            Line($"tick {s.Ticks[t].Rows} step p95", r => r.TickP95Us[at], "us");
        }
    }

    private static Data Generate(Shape s)
    {
        var rng = new Random(42);
        long nextId = 0;
        object?[] Outer() => [nextId++, rng.Next(100) == 0 ? null : (object)(long)rng.Next(s.Keys), (long)rng.Next(4), (long)rng.Next(1, 1000)];
        object?[] Inner(long? k = null) => [nextId++, k ?? (long)rng.Next(s.Keys), (long)rng.Next(4), (long)rng.Next(1, 1000)];
        var o = Enumerable.Range(0, s.Outer).Select(_ => (Outer(), 1L)).ToList();
        // Keys == Inner: one row per group exactly, not on average.
        var i = Enumerable.Range(0, s.Inner).Select(n => (s.Keys == s.Inner ? Inner(n) : Inner(), 1L)).ToList();

        // The last 1% of the loaded inner rows, past any a tick deletes, are the g = 9 ones.
        for (var n = s.Inner - (s.Inner / 100); n < s.Inner; n++)
        {
            i[n].Item1[2] = 9L;
        }

        // gt_jump's scalar is one row (g = 8), replaced every tick by one whose qty is 900 or 100 in turn.
        object?[] JumpRow(int tick) => [-1L - tick, null, 8L, tick % 2 == 0 ? 100L : 900L];
        var jump = s.Name == "gt_jump";
        var jumps = 0;
        if (jump)
        {
            i.Add((JumpRow(0), 1L));
        }

        // Each tick changes `rows` rows: a quarter each of outer inserts, outer deletes, inner inserts,
        // inner deletes. Deletes take loaded rows, each once.
        int od = 0, id = 0;
        var ticks = s.Ticks.Select(spec => Enumerable.Range(0, spec.Ticks).Select(_ =>
        {
            var to = new List<(object?[], long)>();
            var ti = new List<(object?[], long)>();
            for (var n = 0; n < spec.Rows; n++)
            {
                switch (n % 4)
                {
                    case 0: to.Add((Outer(), 1)); break;
                    case 1: ti.Add((Inner(), 1)); break;
                    case 2: to.Add((o[od++].Item1, -1)); break;
                    default: ti.Add((i[id++].Item1, -1)); break;
                }
            }

            if (jump)
            {
                ti.Add((JumpRow(jumps++), -1));
                ti.Add((JumpRow(jumps), 1));
            }

            return new Rows(to, ti);
        }).ToArray()).ToArray();
        return new Data(new Rows(o, i), ticks);
    }

    private static ParallelCompiledProgram Compile(Shape s, int w, CompileOptions? options = null) =>
        SqlProgram.TryCompileParallel(Program(s), new HashSet<string>(["v"], StringComparer.Ordinal), w, out var p, ArrowSqlSnapshotCodecs.Instance, options)
            ? p!
            : throw new InvalidOperationException("parallel compile refused: " + s.Name);

    private static Result RunOnce(Shape s, Data data, int w, string how)
    {
        if (w == 0)
        {
            var p = SqlProgram.Compile(Program(s), new HashSet<string>(["v"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);
            Prototype(p.Circuit);
            return Drive(s, data, r => { p.Table("o").Push(r.O); p.Table("i").Push(r.I); }, p.Step, () => p.Outputs["v"].CurrentView);
        }

        var placement = PairOptions(how);
        using var q = Compile(s, w, placement);
        if (how == "skip")
        {
            SkipExchanges(q, all: s.Name == "except");
        }
        else if (placement is null)
        {
            for (var r = 0; r < q.Workers; r++)
            {
                Prototype(q.Circuit.Replicas[r]);
            }
        }

        return Drive(s, data, r => { q.Table("o").Push(r.O); q.Table("i").Push(r.I); }, q.Step, () => q.Outputs["v"].CurrentView);

        // A circuit's own operators, so each has its own compiled expressions.
        void Prototype(RootCircuit c)
        {
            if (how != "")
            {
                var view = SqlProgram.Resolve(Program(s), new HashSet<string>(["v"], StringComparer.Ordinal)).Views[0].Query;
                ScalarCompareJoinPrototypes.Swap(c, new ScalarCompareJoinPrototypes.Shape(view), how);
            }
        }
    }

    private static Result Drive(Shape s, Data data, Action<Rows> push, Action step, Func<ZSet<StructuralRow, Z64>> view)
    {
        GC.Collect();
        GC.WaitForPendingFinalizers();
        var live0 = GC.GetTotalMemory(forceFullCollection: true);
        var t0 = Stopwatch.GetTimestamp();
        push(data.Bulk);
        var bulkPush = Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
        var gc0 = GC.GetTotalPauseDuration();
        var a0 = GC.GetTotalAllocatedBytes(precise: true);
        t0 = Stopwatch.GetTimestamp();
        step();
        var bulkStep = Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
        var gc = (GC.GetTotalPauseDuration() - gc0).TotalMilliseconds;
        var alloc = (GC.GetTotalAllocatedBytes(precise: true) - a0) / 1048576.0;

        // The managed heap the loaded program holds, the view's own rows included.
        var live = (GC.GetTotalMemory(forceFullCollection: true) - live0) / 1048576.0;

        var meanUs = new double[data.Ticks.Length];
        var stepUs = new double[data.Ticks.Length];
        var p95Us = new double[data.Ticks.Length];
        for (var g = 0; g < data.Ticks.Length; g++)
        {
            GC.Collect();
            var steps = new double[data.Ticks[g].Length];
            for (var t = 0; t < steps.Length; t++)
            {
                push(data.Ticks[g][t]);
                t0 = Stopwatch.GetTimestamp();
                step();
                steps[t] = Stopwatch.GetElapsedTime(t0).TotalMicroseconds;
            }

            meanUs[g] = steps.Average();
            stepUs[g] = Med(steps);
            p95Us[g] = steps.Order().ElementAt((int)(steps.Length * 0.95));
        }

        long digest = 0, count = 0;
        foreach (var (row, weight) in view())
        {
            ulong h = 14695981039346656037;
            for (var c = 0; c < row.Count; c++)
            {
                h = (h ^ (row[c] is { } v ? (ulong)Convert.ToInt64(v, CultureInfo.InvariantCulture) : 0xdeadbeefUL)) * 1099511628211;
                h ^= h >> 29;
            }

            digest += (long)h * weight.Value;
            count += weight.Value;
        }

        return new Result(bulkPush, bulkStep, gc, alloc, live, meanUs, stepUs, p95Us, digest, count);
    }

    // ---- the ablation ----

    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;

    private static T Field<T>(object o, string name) =>
        (T)(o.GetType().GetField(name, Private) ?? throw new InvalidOperationException(o.GetType() + "." + name)).GetValue(o)!;

    // The correlated join registers its subquery-side exchange after both inputs' operators, so it is the
    // circuit's last ExchangeIndexOp.
    private static int SubqueryExchange(RootCircuit c) =>
        Enumerable.Range(0, c.Operators.Count).Last(i => c.Operators[i] is ExchangeIndexOp<StructuralRow, StructuralRow, Z64>);

    // `all` is for EXCEPT, whose ExchangeIndexOps are the two inputs of its matching join, each fed by a DISTINCT.
    private static void SkipExchanges(ParallelCompiledProgram p, bool all)
    {
        for (var w = 0; w < p.Workers; w++)
        {
            var c = p.Circuit.Replicas[w];
            var last = SubqueryExchange(c);
            for (var at = 0; at <= last; at++)
            {
                var x = c.Operators[at];
                if (x is not ExchangeIndexOp<StructuralRow, StructuralRow, Z64> || (!all && at != last))
                {
                    continue;
                }

                Field<List<IOperator>>(c, "_operators")[at] = new IndexInPlaceOp(
                    Field<Stream<ZSet<StructuralRow, Z64>>>(x, "_input"),
                    Field<Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>>>(x, "_output"),
                    Field<Func<StructuralRow, int>>(x, "_partition"),
                    Field<Func<StructuralRow, StructuralRow>>(x, "_keyOf"),
                    w, p.Workers);
            }
        }
    }

    // What GroupProject does, plus (in the warm-up round only) the check that each row is already where the
    // exchange would send it.
    private sealed class IndexInPlaceOp(
        Stream<ZSet<StructuralRow, Z64>> input,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> output,
        Func<StructuralRow, int> partition,
        Func<StructuralRow, StructuralRow> keyOf,
        int worker,
        int workers) : IOperator
    {
        private readonly StructuralKeyColumns? _probe = IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>.ProbeFor(keyOf);

        internal static bool Verify { get; set; } = true;

        public void Step()
        {
            var b = DeltaSpillGroups.For<StructuralRow, StructuralRow, Z64>(output.DeltaFormat);
            foreach (var (row, w) in input.Current)
            {
                if (Verify && ((partition(row) % workers) + workers) % workers != worker)
                {
                    throw new InvalidOperationException("a subquery row is not on its key's worker: the exchange cannot be skipped");
                }

                b.AddKeyed(_probe, keyOf, row, row, w);
            }

            output.SetCurrent(b.Build());
        }
    }

    // ---- the profile ----

    private static void Profile(Shape s, Data data, int w, int reps)
    {
        for (var r = -1; r < reps; r++)
        {
            using var p = Compile(s, w);
            var exchange = w > 1 && s.Name.StartsWith("corr", StringComparison.Ordinal) ? SubqueryExchange(p.Circuit.Replicas[0]) : -1;
            p.Circuit.ProfileOperators = true;
            void Section(string what, IEnumerable<Rows> ticks)
            {
                p.Circuit.ResetOperatorProfile();
                GC.Collect();
                double wall = 0;
                var gc0 = GC.GetTotalPauseDuration();
                var n = 0;
                foreach (var rows in ticks)
                {
                    p.Table("o").Push(rows.O);
                    p.Table("i").Push(rows.I);
                    var t0 = Stopwatch.GetTimestamp();
                    p.Step();
                    wall += Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
                    n++;
                }

                if (r != reps - 1)
                {
                    return;
                }

                var ops = p.Circuit.CollectOperatorProfile();
                var work = ops.Sum(x => x.WorkMs);
                Console.WriteLine(
                    $"   -- W={w} {what}: {n} tick(s), wall {wall:F2} ms, gc pause {(GC.GetTotalPauseDuration() - gc0).TotalMilliseconds:F1} ms; " +
                    $"summed over workers: own work {work:F2} ms, exchange wait {ops.Sum(x => x.WaitMs):F2} ms");
                foreach (var x in ops)
                {
                    var phases = x.Phases is { } ph && x.SplitRows + x.GatherRows > 0
                        ? $" split {ph[1].Ms - ph[1].GcPauseMs:F2} wait {ph[2].Ms - ph[2].GcPauseMs:F2} gather {ph[4].Ms - ph[4].GcPauseMs:F2}"
                        : string.Empty;
                    Console.WriteLine(
                        $"      [{x.Index,2}] {Short(p.Circuit.Replicas[0].Operators[x.Index]),-34} work {x.WorkMs,9:F2} ms {100 * x.WorkMs / work,5:F1}%  " +
                        $"alloc {x.AllocBytes / 1048576.0,8:F1} MiB  rows {x.SplitRows,9}/{x.GatherRows,9}{phases}{(x.Index == exchange ? "   <== subquery side" : "")}");
                }
            }

            Section("bulk", [data.Bulk]);
            for (var g = 0; g < data.Ticks.Length; g++)
            {
                Section($"tick {s.Ticks[g].Rows}", data.Ticks[g]);
            }
        }
    }

    private static string Short(IOperator op)
    {
        var n = op.GetType().Name;
        var tick = n.IndexOf('`', StringComparison.Ordinal);
        return tick < 0 ? n : n[..tick];
    }
}
