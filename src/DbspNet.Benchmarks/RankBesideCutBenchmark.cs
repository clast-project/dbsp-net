// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Globalization;
using DbspNet.Benchmarks.Nexmark;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using static DbspNet.Benchmarks.Nexmark.NexmarkGenerator;

namespace DbspNet.Benchmarks;

/// <summary>
/// The cost of reading the rank beside its cut (issue #159): Nexmark q19 as it is on the typed path,
/// the same forced onto the structural path, and q19 returning <c>rank_number</c>, from the TOP-K itself
/// and from a second operator over its rows (what it was). Every arm goes
/// through a parallel compile at every W; W=0 is the serial <c>PlanToCircuit.Compile</c>. Step (push + step) and read (enumerating the
/// output delta) are priced apart: a typed output is only decoded when it is read.
/// <c>dotnet run -c Release -- rankbeside [events] [batch] [W,W,..] [runs] [k]</c>
/// </summary>
internal static class RankBesideCutBenchmark
{
    private const string Columns = "auction, bidder, price, channel, url, date_time, extra";

    private static string Q19(string select, int k) =>
        $"SELECT {select} FROM (SELECT {Columns}, ROW_NUMBER() OVER (PARTITION BY auction ORDER BY price DESC) " +
        $"AS rank_number FROM bid) ranked WHERE rank_number <= {k.ToString(CultureInfo.InvariantCulture)}";

    private sealed record Arm(string Name, string Sql, bool ForceStructural, bool TwoOperators = false);

    private sealed record Result(
        double StepNs, double ReadNs, double StepBytes, double ReadBytes, long DeltaRows, long Net, long Live, string Path);

    public static int Run(string[] args)
    {
        int Arg(int i, int d) => args.Length > i ? int.Parse(args[i], CultureInfo.InvariantCulture) : d;
        var total = Arg(1, 1_000_000);
        var batch = Arg(2, 10_000);
        var ws = args.Length > 3 ? args[3].Split(',').Select(s => int.Parse(s, CultureInfo.InvariantCulture)).ToArray() : [0, 1, 4, 8];
        var runs = Arg(4, 5);
        var k = Arg(5, 10);
        Arm[] arms =
        [
            new("q19 typed", Q19(Columns, k), false),
            new("q19 structural", Q19(Columns, k), true),
            new("q19 + rank", Q19(Columns + ", rank_number", k), false),
            new("q19 + rank, two operators", Q19(Columns + ", rank_number", k), false, TwoOperators: true),
        ];

        var bids = Generate(total).Where(e => e.Table == NexmarkTable.Bid).Select(e => e.Row).ToList();
        var perTick = (int)((long)batch * bids.Count / total);
        Console.WriteLine($"# rankbeside events={total:N0} bids={bids.Count:N0} batch={batch:N0} runs={runs} k={k} cores={Environment.ProcessorCount} serverGC={System.Runtime.GCSettings.IsServerGC}");
        Console.WriteLine("| W | arm | path | step ns/ev (min-max) | read ns/ev | step B/ev | read B/ev | live MB | delta rows | net rows |");
        Console.WriteLine("|--:|:--|:--|--:|--:|--:|--:|--:|--:|--:|");
        foreach (var w in ws)
        {
            var results = arms.ToDictionary(a => a.Name, _ => new List<Result>());

            // Arms interleaved, the first pass a warmup.
            for (var run = 0; run <= runs; run++)
            {
                foreach (var arm in arms)
                {
                    var r = Measure(arm, bids, perTick, total, w);
                    if (run > 0)
                    {
                        results[arm.Name].Add(r);
                    }
                }
            }

            foreach (var arm in arms)
            {
                var rs = results[arm.Name].OrderBy(r => r.StepNs).ToList();
                var m = rs[rs.Count / 2];
                var read = rs.Select(r => r.ReadNs).Order().ElementAt(rs.Count / 2);
                Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
                    $"| {w} | {arm.Name} | {m.Path} | {m.StepNs:F0} ({rs[0].StepNs:F0}-{rs[^1].StepNs:F0}) | {read:F0} | {m.StepBytes:F0} | {m.ReadBytes:F0} | {m.Live / 1e6:F0} | {m.DeltaRows:N0} | {m.Net:N0} |"));
            }
        }

        return 0;
    }

    private static Result Measure(Arm arm, List<object?[]> bids, int perTick, int events, int workers)
    {
        var plan = Plan(arm.Sql);
        RankInTopKMode.Enabled = !arm.TwoOperators;
        if (workers == 0)
        {
            // Arrangement sharing keeps the serial compile off the typed path, and has nothing to share here.
            var serial = PlanToCircuit.Compile(plan, options: new CompileOptions { ShareArrangements = arm.ForceStructural });
            return Drive(rows => serial.Table("bid").Push(rows), serial.Step,
                () => Count(serial.Current.Select(kv => (kv.Key.Count, kv.Value.Value))), serial, "serial", bids, perTick, events);
        }

        if (!arm.ForceStructural && TypedPlanCompiler.TryCompileParallel(plan, workers, out var typedQuery))
        {
            using var typed = typedQuery!;
            return Drive(rows => typed.Table("bid").Push(rows), typed.Step,
                () => Count(typed.Current.Select(r => (r.Values.Length, r.Weight))), typed, "typed", bids, perTick, events);
        }

        if (!PlanToCircuit.TryCompileParallel(plan, workers, out var structuralQuery))
        {
            throw new InvalidOperationException($"{arm.Name}: no parallel plan");
        }

        using var structural = structuralQuery!;
        return Drive(rows => structural.Table("bid").Push(rows), structural.Step,
            () => Count(structural.Current.Select(kv => (kv.Key.Count, kv.Value.Value))), structural, "structural", bids, perTick, events);
    }

    private static (long Rows, long Net) Count(IEnumerable<(int Width, long Weight)> rows)
    {
        long n = 0, net = 0;
        foreach (var (_, weight) in rows)
        {
            n++;
            net += weight;
        }

        return (n, net);
    }

    private static Result Drive(
        Action<List<(object?[], long)>> push, Action step, Func<(long Rows, long Net)> read, object circuit, string path,
        List<object?[]> bids, int perTick, int events)
    {
        var live0 = GC.GetTotalMemory(forceFullCollection: true);
        var buffer = new List<(object?[], long)>(perTick);
        long stepTicks = 0, readTicks = 0, stepBytes = 0, readBytes = 0, rows = 0, net = 0;
        for (var at = 0; at < bids.Count; at += perTick)
        {
            buffer.Clear();
            for (var i = at; i < Math.Min(at + perTick, bids.Count); i++)
            {
                buffer.Add((bids[i], 1L));
            }

            var b0 = GC.GetTotalAllocatedBytes(precise: true);
            var t0 = Stopwatch.GetTimestamp();
            push(buffer);
            step();
            var t1 = Stopwatch.GetTimestamp();
            var b1 = GC.GetTotalAllocatedBytes(precise: true);
            var t2 = Stopwatch.GetTimestamp();
            var (r, n) = read();
            readTicks += Stopwatch.GetTimestamp() - t2;
            readBytes += GC.GetTotalAllocatedBytes(precise: true) - b1;
            stepTicks += t1 - t0;
            stepBytes += b1 - b0;
            rows += r;
            net += n;
        }

        var live = GC.GetTotalMemory(forceFullCollection: true) - live0;
        GC.KeepAlive(circuit);
        double Ns(long t) => t * 1e9 / Stopwatch.Frequency / events;
        return new Result(Ns(stepTicks), Ns(readTicks), stepBytes / (double)events, readBytes / (double)events, rows, net, live, path);
    }

    private static LogicalPlan Plan(string sql)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var s in NexmarkQueries.Ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        return PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query);
    }
}
