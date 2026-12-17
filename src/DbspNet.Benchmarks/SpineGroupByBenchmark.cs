// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Globalization;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Benchmarks;

/// <summary>
/// Standalone runner for the "Joined GROUP BY — flat vs spine" incremental
/// step (issue #5): <c>spinegroupby [--family flat|spine|both] [--reps R]
/// [--warmup W] [--steps S] [--amounts K] [--staging K] N...</c>.
/// </summary>
/// <remarks>
/// Two measurements per (N, family). "harness" repeats exactly what
/// <c>docs/benchmarks.md</c> does (fresh circuit, 20 warmup steps, median of
/// the next 100) <c>R</c> times and reports the median and range of those
/// medians. "steady" runs one circuit for <c>W</c> warmup steps (long enough
/// for tiered JIT to settle) and reports the median of the next <c>S</c>
/// steps, plus the median of each quarter of them to show drift as state
/// grows. The data generator is the one in <c>RunJoinedGroupBySpineBenchmark</c>;
/// <c>--amounts K</c> draws <c>amount</c> from [1, K) instead of [1, 1000), which
/// sets how many distinct values a region's group can hold. <c>--staging K</c>
/// sets <c>CompileOptions.SpineStagingCapacity</c> for the spine arm (the default
/// is the compile option's own, 8,192; 0 turns the memtable off).
/// This file deliberately uses only APIs that existed in June 2026 (3792efb)
/// so the same file builds at both commits.
/// </remarks>
internal static class SpineGroupByBenchmark
{
    private const string Sql =
        "SELECT c.region, SUM(o.amount) AS total " +
        "FROM orders o JOIN customers c ON o.cust_id = c.id " +
        "GROUP BY c.region";

    private static readonly string[] Ddl =
    {
        "CREATE TABLE customers (id INT NOT NULL, region VARCHAR NOT NULL)",
        "CREATE TABLE orders (cust_id INT NOT NULL, amount INT NOT NULL)",
    };

    public static int Run(string[] args)
    {
        var family = "both";
        var reps = 5;
        var warmup = 2_000;
        var steps = 2_000;
        var amounts = 1_000;
        int? staging = null;
        var ns = new List<int>();
        for (var i = 1; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--family": family = args[++i]; break;
                case "--reps": reps = Parse(args[++i]); break;
                case "--warmup": warmup = Parse(args[++i]); break;
                case "--steps": steps = Parse(args[++i]); break;
                case "--amounts": amounts = Parse(args[++i]); break;
                case "--staging": staging = Parse(args[++i]); break;
                default: ns.Add(Parse(args[i])); break;
            }
        }

        if (family is not ("flat" or "spine" or "both"))
        {
            Console.Error.WriteLine($"spinegroupby: --family must be flat, spine or both, not '{family}'");
            return 2;
        }

        if (reps < 1 || steps < 4 || warmup < 0 || amounts < 2 || staging < 0)
        {
            Console.Error.WriteLine(
                "spinegroupby: needs --reps >= 1, --steps >= 4 (one per quarter), --warmup >= 0, --amounts >= 2, " +
                "--staging >= 0 (0 turns the memtable off; the trace treats every value <= 0 as off, so a " +
                "negative one would silently rerun the 0 arm)");
            return 2;
        }

        if (ns.Count == 0)
        {
            ns.AddRange(new[] { 100, 1_000, 10_000, 100_000, 1_000_000 });
        }

        Console.WriteLine(
            $"# spinegroupby family={family} reps={reps} warmup={warmup} steps={steps} amounts={amounts} staging={staging?.ToString(CultureInfo.InvariantCulture) ?? "(default)"} " +
            $".NET {Environment.Version} {Environment.ProcessorCount}c " +
            $"CallCountingDelayMs={Environment.GetEnvironmentVariable("DOTNET_TC_CallCountingDelayMs") ?? "(default)"}");
        Console.WriteLine("N\tfamily\tharness_med_us\tharness_min\tharness_max\tsteady_med_us\tsteady_p90\tq1\tq2\tq3\tq4");

        foreach (var n in ns)
        {
            var (customers, orders, custCount) = Data(n, amounts);
            foreach (var f in family == "both" ? new[] { "flat", "spine" } : new[] { family })
            {
                Func<CompiledQuery> compile = f == "spine" ? () => CompileSpine(staging) : CompileFlat;

                var harness = new List<double>();
                for (var r = 0; r < reps; r++)
                {
                    var t = Times(compile, customers, orders, custCount, amounts, 20, 100);
                    harness.Add(Median(t));
                }

                var steady = Times(compile, customers, orders, custCount, amounts, warmup, steps);
                var q = steady.Count / 4;
                Console.WriteLine(string.Join('\t', new[]
                {
                    n.ToString(CultureInfo.InvariantCulture), f,
                    F(Median(harness)), F(harness.Min()), F(harness.Max()),
                    F(Median(steady)), F(Percentile(steady, 0.9)),
                    F(Median(steady.GetRange(0, q))), F(Median(steady.GetRange(q, q))),
                    F(Median(steady.GetRange(2 * q, q))), F(Median(steady.GetRange(3 * q, q))),
                }));
            }
        }

        return 0;
    }

    private static List<double> Times(
        Func<CompiledQuery> compile,
        List<(object?[] Values, long Weight)> customers,
        List<(object?[] Values, long Weight)> orders,
        int custCount,
        int amounts,
        int warmup,
        int steps)
    {
        var query = compile();
        query.Table("customers").Push(customers);
        query.Table("orders").Push(orders);
        query.Step();
        var rng = new Random(99);
        var sw = new Stopwatch();
        var times = new List<double>(steps);
        for (var i = 0; i < warmup + steps; i++)
        {
            sw.Restart();
            query.Table("orders").Insert(rng.Next(custCount), rng.Next(1, amounts));
            query.Step();
            sw.Stop();
            if (i >= warmup)
            {
                times.Add(sw.Elapsed.TotalMilliseconds * 1000.0);
            }
        }

        return times;
    }

    private static (List<(object?[] Values, long Weight)> Customers, List<(object?[] Values, long Weight)> Orders, int CustCount) Data(int n, int amounts)
    {
        var rng = new Random(13);
        var custCount = Math.Min(100, n / 4 + 1);
        var regionCount = Math.Min(10, custCount);
        var customers = new List<(object?[] Values, long Weight)>(custCount);
        for (var i = 0; i < custCount; i++)
        {
            customers.Add((new object?[] { i, "r" + (i % regionCount) }, 1L));
        }

        var orders = new List<(object?[] Values, long Weight)>(n);
        for (var i = 0; i < n; i++)
        {
            orders.Add((new object?[] { rng.Next(custCount), rng.Next(1, amounts) }, 1L));
        }

        return (customers, orders, custCount);
    }

    private static CompiledQuery CompileFlat() => PlanToCircuit.Compile(Plan());

    private static CompiledQuery CompileSpine(int? staging)
    {
        var options = new CompileOptions { TraceFamily = TraceFamily.Spine };
        if (staging is { } capacity)
        {
            // Set by reflection so this file still builds at 3792efb (June), which
            // predates CompileOptions.SpineStagingCapacity.
            var property = typeof(CompileOptions).GetProperty("SpineStagingCapacity")
                ?? throw new InvalidOperationException("--staging needs a build with CompileOptions.SpineStagingCapacity");
            property.SetValue(options, capacity);
        }

        return PlanToCircuit.Compile(Plan(), snapshotCodecs: null, options);
    }

    private static LogicalPlan Plan()
    {
        var resolver = new Resolver(new Catalog());
        foreach (var s in Ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        return PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(Sql))).Query);
    }

    private static int Parse(string s) => int.Parse(s, NumberStyles.Integer, CultureInfo.InvariantCulture);

    private static string F(double us) => us.ToString("0.0", CultureInfo.InvariantCulture);

    private static double Median(List<double> xs) => Percentile(xs, 0.5);

    private static double Percentile(List<double> xs, double p)
    {
        var sorted = xs.OrderBy(x => x).ToList();
        return sorted[Math.Min(sorted.Count - 1, (int)(p * sorted.Count))];
    }
}
