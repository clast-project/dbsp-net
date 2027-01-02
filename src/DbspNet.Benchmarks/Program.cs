// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text;
using DbspNet.Benchmarks;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

// First, since a cluster's launcher starts this program again as each of its processes (TpcdiCluster).
if (DbspNet.Cluster.ClusterProgram.TryRun(args, DeltaProgramWorkload.Make, out var ofCluster))
{
    return ofCluster;
}

// Nexmark B/ev gate (nightly): `dotnet run -c Release -- bevgate check|write [baseline] [events] [batch] [runs]`
// Exact per-query W=1 allocation against a pinned baseline; see docs/benchmarks-bev-gate.md.
if (args.Length > 0 && args[0] == "bevgate")
{
    return DbspNet.Benchmarks.BevGate.Run(args);
}

// TPC-DI gold-output gate (nightly): `dotnet run -c Release -- tpcdigate check|write [baseline] [dataRoot] [workers]`
// SF=3 batches 1-3 through DbspNetEngine, each output view's digest against a pinned baseline;
// see docs/benchmarks-tpcdi-gate.md.
// Exchange codecs and loopback over captured buckets (docs/design-distributed.md, I3.1 and I7.1):
// `exchangecodec <DBSPNET_EXCHANGE_CAPTURE dir> [runs] [outDir] [--loopback-only]`.
if (args.Length > 0 && args[0] == "exchangecodec")
{
    return DbspNet.Benchmarks.ExchangeCodecBenchmark.Run(args);
}

if (args.Length > 0 && args[0] == "tpcdigate")
{
    return DbspNet.Benchmarks.TpcdiGate.Run(args);
}

// TPC-DI on a cluster of processes (docs/design-distributed.md, §6.5): `tpcdicluster <dataRoot> [--batches N] [--delta] [--out file.json] [12 | 1x12 | 2x6 ...]`
if (args is ["tpcdicluster" or TpcdiCluster.WholeVerb, ..])
{
    return TpcdiCluster.Run(args);
}

// State-representation round 3: deterministic live-bytes / B/ev at W>1.
// `dotnet run -- r3par [events] [batch] [W,W,..] [q..]`
if (args.Length > 0 && args[0] == "r3par")
{
    return DbspNet.Benchmarks.ParallelStateBenchmark.Run(args);
}

// Reading the rank beside its cut (issue #159): `dotnet run -c Release -- rankbeside [events] [batch] [W,W,..] [runs] [k]`
if (args.Length > 0 && args[0] == "rankbeside")
{
    return DbspNet.Benchmarks.RankBesideCutBenchmark.Run(args);
}

// §5.50 stage 1: range-partitioned global rank stand-in: `dotnet run -c Release -- globalrank [rows] [runs] [arms] [workers]`
if (args.Length > 0 && args[0] == "globalrank")
{
    return DbspNet.Benchmarks.GlobalRankStandIn.Run(args);
}

// §5.52: bulk-load TOP-K stand-in: `dotnet run -c Release -- topkbulk [rows] [runs] [workers] [arms]`
if (args.Length > 0 && args[0] == "topkbulk")
{
    return DbspNet.Benchmarks.TopKBulkStandIn.Run(args);
}

// §5.48 stage 1: star join stand-in: `dotnet run -c Release -- starjoin [factRows] [runs] [arms]`
if (args.Length > 0 && args[0] == "starjoin")
{
    return DbspNet.Benchmarks.StarJoinStandIn.Run(args);
}

// State-variant census of an ivm-bench program spec: `dotnet run -- statecensus program.json`
if (args.Length > 0 && args[0] == "statecensus")
{
    return DbspNet.Benchmarks.StateCensus.Run(args);
}

// Structural-path state instrument (live bytes / alloc per arm): `dotnet run -- structstate [scale] [shapePrefix]`
if (args.Length > 0 && args[0] == "structstate")
{
    return DbspNet.Benchmarks.StructuralStateBenchmark.Run(args);
}

// Profiling sub-command: `dotnet run -- profile {typed|structural|handwired} [seconds]`
if (args.Length > 0 && args[0] == "profile")
{
    return DbspNet.Benchmarks.ProfileHotPath.Run(args);
}

// Cross-system comparison sub-commands (Feldera-compatible workloads).
//   dotnet run -- nexmark    [totalEvents] [batchSize] [runs]
//   dotnet run -- fraud      [historyTxns] [customers] [batchSize]
//   dotnet run -- fraud-dump <outDir> [historyTxns] [customers]   (CSV for Feldera)
//   dotnet run -- comparison                       (runs both with defaults)
if (args.Length > 0 && args[0] is "nexmark" or "fraud" or "fraud-dump" or "comparison")
{
    return DbspNet.Benchmarks.ComparisonBenchmarks.Run(args);
}

// Parallel LATENESS frontier cost (docs/design-parallel-frontier.md §5):
// `dotnet run -- parlat [workers] [ticks] [rowsPerTick] [runs]`
if (args.Length > 0 && args[0] == "parlat")
{
    int Arg(int i, int d) => args.Length > i ? int.Parse(args[i], System.Globalization.CultureInfo.InvariantCulture) : d;
    DbspNet.Benchmarks.ParallelLatenessBenchmark.Run(Arg(1, 12), Arg(2, 20_000), Arg(3, 100), Arg(4, 5));
    return 0;
}

// Parallel scalar subqueries and EXCEPT (docs/design-structural-parallel.md §9.6):
// `dotnet run -- scalarpar [scale|prof|skip|proto|pairs|check] [programs] [Ws] [reps] [outer] [inner]`
if (args.Length > 0 && args[0] == "scalarpar")
{
    return DbspNet.Benchmarks.ScalarSubqueryParallelBenchmark.Run(args);
}

// Temporal filters (#255): `dotnet run -- temporal [rows] [reps]`
if (args.Length > 0 && args[0] == "temporal")
{
    return DbspNet.Benchmarks.TemporalFilterBenchmark.Run(args);
}

// Parallel-scaling sub-command: `dotnet run -- parallel [maxWorkers]`
if (args.Length > 0 && args[0] == "parallel")
{
    return DbspNet.Benchmarks.ParallelScalingBenchmark.RunConsole(args);
}

// Merge-probe prototype sub-command: `dotnet run -- mergeprobe`
// Point probe vs galloping merge over the spine indexed trace
// (docs/design-row-representation.md §6.1).
if (args.Length > 0 && args[0] == "mergeprobe")
{
    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — merge-probe prototype");
    sb.AppendLine();
    sb.AppendLine($"Host: .NET {Environment.Version}, {Environment.ProcessorCount} cores.");
    sb.AppendLine();
    DbspNet.Benchmarks.MergeProbeBenchmark.Run(sb);
    var mpPath = Path.Combine(FindDocsDir(), "merge-probe-bench.md");
    File.WriteAllText(mpPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(mpPath)}");
    return 0;
}

// Row-hash A/B: `dotnet run -- rowhash [rows] [runs]`
// The shipped StructuralRowHash against the System.HashCode formulation it replaced, over
// identical cells in one process — the isolated form of what w1profile prices in situ.
if (args.Length > 0 && args[0] == "rowhash")
{
    var rhRows = args.Length > 1 ? int.Parse(args[1], CultureInfo.InvariantCulture) : 2_000_000;
    var rhRuns = args.Length > 2 ? int.Parse(args[2], CultureInfo.InvariantCulture) : 5;
    RowHashBenchmark.Run(rhRows, rhRuns);
    return 0;
}

// W=1 per-row cost profile: `dotnet run -- w1profile [events] [batch] [runs]`
// Per-tuple ns/event + bytes/event + GC across the Nexmark queries at W=1, to
// locate where per-row execution cost goes (docs/design-row-representation.md §16).
// SCRATCH: parallel output-view integrate probe — `dotnet run -- parallelview [ticks] [rows]`
if (args.Length > 0 && args[0] == "parallelview")
{
    int P(int i, int fb) => args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
        CultureInfo.InvariantCulture, out var v) ? v : fb;
    DbspNet.Benchmarks.ParallelViewProbe.Run(P(1, 200), P(2, 200));
    return 0;
}

// SCRATCH: q9 alloc-mode probe — `dotnet run -- allocmode [query] [events] [batch] [iters]`
// Apply-chain census on one Nexmark query: `dotnet run -- applycensus [q] [events] [batch]`
if (args.Length > 0 && args[0] == "applycensus")
{
    int A(int i, int fb) => args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
        CultureInfo.InvariantCulture, out var v) ? v : fb;
    DbspNet.Benchmarks.Q9AllocProbe.Census(args.Length > 1 ? args[1] : "q4", A(2, 1_000_000), A(3, 10_000));
    return 0;
}

if (args.Length > 0 && args[0] == "allocmode")
{
    int A(int i, int fb) => args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
        CultureInfo.InvariantCulture, out var v) ? v : fb;
    if (args.Contains("verify"))
    {
        DbspNet.Benchmarks.Q9AllocProbe.Verify(args.Length > 1 ? args[1] : "q9", A(2, 1_000_000), A(3, 10_000));
        return 0;
    }

    DbspNet.Benchmarks.Q9AllocProbe.Run(args.Length > 1 ? args[1] : "q9", A(2, 1_000_000), A(3, 10_000), A(4, 3));
    return 0;
}

// Nexmark generator sanity probe: `dotnet run -- genstats [events] [legacy|feldera]`
if (args.Length > 0 && args[0] == "genstats")
{
    return DbspNet.Benchmarks.Nexmark.NexmarkGenStats.Run(args);
}

// MIN/MAX sliding-window retraction check: `dotnet run -- minmaxslide [groups] [window] [perTick] [ticks] [reps] [append] [structural]`
if (args.Length > 0 && args[0] == "minmaxslide")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    DbspNet.Benchmarks.MinMaxSlideBenchmark.Run(Arg(1, 100), Arg(2, 10_000), Arg(3, 10), Arg(4, 500), Arg(5, 2),
        args.Contains("append"), args.Contains("structural"));
    return 0;
}

// Throughput-vs-state-size profile: `dotnet run -- decay [events] [batch] [segments] [stream|pregen] [q..]`
// Per-segment W=1 throughput + in-step GC pause + heap + retained state, to tell
// state-representation decay apart from GC-tracing-a-live-heap decay.
if (args.Length > 0 && args[0] == "decay")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var pregen = args.Contains("pregen");
    var ids = args.Skip(1).Where(a => a.StartsWith('q')).ToArray();
    if (ids.Length == 0)
    {
        ids = ["q0", "q22", "q4", "q9", "q15", "q16", "q18", "q20"];
    }

    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — throughput decay vs state size");
    sb.AppendLine();
    DbspNet.Benchmarks.DecayBenchmark.Run(sb, ids, Arg(1, 10_000_000), Arg(2, 10_000), Arg(3, 10), pregen);
    var decayPath = Path.Combine(FindDocsDir(), $"decay-{(pregen ? "pregen" : "stream")}.md");
    File.WriteAllText(decayPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(decayPath)}");
    return 0;
}

if (args.Length > 0 && args[0] == "w1profile")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var narrow = args.Any(a => a is "narrow" or "narrowNonLinear");
    var pool = args.Any(a => a is "pool" or "deltapool");
    var prune = args.Any(a => a is "prune" or "joinprune");
    var topKMode = args.Any(a => a is "narrowtopk" or "topk")
        ? DbspNet.Core.Operators.Stateful.PartitionedTopKNarrowing.ForceNarrow
        : args.Any(a => a is "wholerowtopk")
            ? DbspNet.Core.Operators.Stateful.PartitionedTopKNarrowing.ForceWholeRow
            : DbspNet.Core.Operators.Stateful.PartitionedTopKNarrowing.Auto;
    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — W=1 per-row execution cost");
    sb.AppendLine();
    DbspNet.Benchmarks.W1ProfileBenchmark.Run(sb, Arg(1, 1_000_000), Arg(2, 10_000), Arg(3, 3), narrow, pool, prune, topKMode);
    var w1Path = Path.Combine(FindDocsDir(), "w1-profile.md");
    File.WriteAllText(w1Path, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(w1Path)}");
    return 0;
}

// TOP-K narrow crossover sweep: `dotnet run -- topkcrossover [events] [batch] [runs]`
// Sweep limit ∈ {1,2,3,5,10} on the q18 (tiny-partition) and q19 (accumulating) shapes,
// A/Bing whole-row vs narrow on the real W=1 path, to set the §22.7 limit gate.
if (args.Length > 0 && args[0] == "topkcrossover")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var sb = new StringBuilder();
    DbspNet.Benchmarks.TopKCrossoverBenchmark.Run(sb, Arg(1, 1_000_000), Arg(2, 10_000), Arg(3, 3));
    var tkPath = Path.Combine(FindDocsDir(), "topk-crossover-bench.md");
    File.WriteAllText(tkPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(tkPath)}");
    return 0;
}

// Exchange-gather whole-row-hash share: `dotnet run -- gatherbench [delta] [runs]`
// A/B wide vs narrow {order,ref} payload through the exchange gather's IndexedZSet
// rebuild — prices the only width-attributable phase of q18's step (§22.8).
if (args.Length > 0 && args[0] == "gatherbench")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var sb = new StringBuilder();
    DbspNet.Benchmarks.ExchangeGatherBenchmark.Run(sb, Arg(1, 256), Arg(2, 5));
    var gbPath = Path.Combine(FindDocsDir(), "exchange-gather-bench.md");
    File.WriteAllText(gbPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(gbPath)}");
    return 0;
}

// Representation/execution decomposition: `dotnet run -- reprbench [ticks] [delta] [runs]`
// Apportions the Layer-A per-tuple floor between the representation axis (heap
// allocation + wide-key hash) and the execution axis (delegate dispatch + generic
// ZSet abstraction), across key widths (docs/design-row-representation.md §17).
if (args.Length > 0 && args[0] == "reprbench")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — representation/execution decomposition");
    sb.AppendLine();
    DbspNet.Benchmarks.ReprDecompBenchmark.Run(sb, Arg(1, 20_000), Arg(2, 256), Arg(3, 5));
    var rbPath = Path.Combine(FindDocsDir(), "repr-decomp-bench.md");
    File.WriteAllText(rbPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(rbPath)}");
    return 0;
}

// Nexmark plan dump: `dotnet run -- nexmarkplan <qid>`
// Compile a Nexmark query to its optimized LogicalPlan and dump the operator tree
// + per-kind counts, tagging reference-shared subtrees — surfaces structural
// redundancy (e.g. a subquery materialized twice because it isn't reference-shared).
if (args.Length > 0 && args[0] == "nexmarkplan")
{
    var sb = new StringBuilder();
    DbspNet.Benchmarks.Nexmark.NexmarkPlanDump.Run(sb, args.Length > 1 ? args[1] : "q5");
    var npPath = Path.Combine(FindDocsDir(), $"nexmark-plan-{(args.Length > 1 ? args[1] : "q5")}.md");
    File.WriteAllText(npPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(npPath)}");
    return 0;
}

// Calcite rule-applicability census: `dotnet run -- rulecensus`
// Counts sites where each candidate Calcite rewrite would match the OPTIMIZED plan
// across the Nexmark + fraud corpora — the measurement instrument for the
// rule-mining research project (docs/research-calcite-rules.md).
if (args.Length > 0 && args[0] == "rulecensus")
{
    var sb = new StringBuilder();
    DbspNet.Benchmarks.CalciteRuleCensus.Run(sb, args.Length > 1 ? args[1] : null);
    var rcPath = Path.Combine(FindDocsDir(), "calcite-rule-census.md");
    File.WriteAllText(rcPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(rcPath)}");
    return 0;
}

// ApplyOp alloc split: `dotnet run -- applysplit [ticks] [delta] [runs]`
// Row-wise vs columnar (SoA) projection ApplyOp, apportioning per-row allocation
// (container / StructuralRow wrapper+hash / object[] / boxed compute) and the
// P→COL reduction — the B ceiling (docs/design-columnar-batch1.md §1 / §2.3).
if (args.Length > 0 && args[0] == "applysplit")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — ApplyOp alloc split (row-wise vs columnar)");
    sb.AppendLine();
    DbspNet.Benchmarks.ApplyOpAllocSplitBenchmark.Run(sb, Arg(1, 20_000), Arg(2, 256), Arg(3, 5));
    var asPath = Path.Combine(FindDocsDir(), "applyop-alloc-split.md");
    File.WriteAllText(asPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(asPath)}");
    return 0;
}

// Pool reclaimability microbench: `dotnet run -- poolbench`
// Fresh vs pre-sized vs pooled delta Z-set dictionary — bounds the lever-1 prize
// before any operator wiring (docs/design-row-representation.md §16.5/§16.7).
if (args.Length > 0 && args[0] == "poolbench")
{
    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — pool reclaimability microbench");
    sb.AppendLine();
    DbspNet.Benchmarks.PoolBenchmark.Run(sb);
    var pbPath = Path.Combine(FindDocsDir(), "pool-bench.md");
    File.WriteAllText(pbPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(pbPath)}");
    return 0;
}

// TOP-K egest profile: `dotnet run -- q18profile [events] [runs] [q18,q19,...]`
// Sweep W; split/step/gather(egest) to confirm out-of-Step output is ~0 (§22 phase d).
if (args.Length > 0 && args[0] == "q18profile")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var profileIds = args.Length > 3
        ? args[3].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
        : null;
    var sb = new StringBuilder();
    DbspNet.Benchmarks.Q18ProfileBenchmark.Run(sb, Arg(1, 1_000_000), Arg(2, 3), profileIds);
    var q18Path = Path.Combine(FindDocsDir(), "q18-profile.md");
    File.WriteAllText(q18Path, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(q18Path)}");
    return 0;
}

// Step decomposition: `dotnet run -- stepprofile [events] [q18,q4,q19,...]`
// Split the parallel step into movement / coordination / op / imbalance to
// locate the W-scaling ceiling (docs/design-row-representation.md §15).
if (args.Length > 0 && args[0] == "stepprofile")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var events = Arg(1, 1_000_000);
    var queryIds = args.Length > 2
        ? args[2].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
        : new[] { "q18", "q4", "q19", "q22" };
    int[]? sweep = args.Length > 3
        ? args[3].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(s => int.Parse(s, CultureInfo.InvariantCulture)).ToArray()
        : null;

    var sb = new StringBuilder();
    DbspNet.Benchmarks.StepProfileBenchmark.Run(sb, queryIds, events, sweep);
    var spPath = Path.Combine(FindDocsDir(), "step-profile.md");
    File.WriteAllText(spPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(spPath)}");
    return 0;
}

// Join exchange-barrier fusion gate: `dotnet run -- exchangefuse [events] [W] [runs] [q4,q9,...]`
// Unfused vs fused (CoalesceJoinExchange) step A/B + Wait% (docs §15).
if (args.Length > 0 && args[0] == "exchangefuse")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var events = Arg(1, 1_000_000);
    var workers = Arg(2, Environment.ProcessorCount);
    var runs = Arg(3, 5);
    var queryIds = args.Length > 4
        ? args[4].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
        : new[] { "q4", "q9", "q20", "q3" };

    var sb = new StringBuilder();
    DbspNet.Benchmarks.ExchangeFuseBenchmark.Run(sb, queryIds, events, workers, runs);
    var efPath = Path.Combine(FindDocsDir(), "exchange-fuse-bench.md");
    File.WriteAllText(efPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(efPath)}");
    return 0;
}

// Window-agg order-key monomorphization gate: `dotnet run -- windowmono [txns] [customers] [batch] [W] [runs]`
// Boxed vs unboxed (LongKeyComparer) order key on the fraud rolling-window feature
// view, A/B step throughput + allocation at W=1 and W (docs §23.7).
if (args.Length > 0 && args[0] == "windowmono")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var txns = Arg(1, 1_000_000);
    var customers = Arg(2, 2_000);
    var batch = Arg(3, 10_000);
    int? workers = args.Length > 4 && int.TryParse(args[4], System.Globalization.NumberStyles.Integer,
        CultureInfo.InvariantCulture, out var w) ? w : null;
    var runs = Arg(5, 3);

    var sb = new StringBuilder();
    DbspNet.Benchmarks.WindowMonoBenchmark.Run(sb, txns, customers, batch, workers, runs);
    var wmPath = Path.Combine(FindDocsDir(), "window-mono-bench.md");
    File.WriteAllText(wmPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(wmPath)}");
    return 0;
}

// q4 end-to-end flat lazy-view gate: `dotnet run -- q4flat [workers] [runs]`
// Whole q4 parallel pipeline, flat·eager vs flat·lazy aggregate
// (docs/design-row-representation.md §14.10).
if (args.Length > 0 && args[0] == "q4flat")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var totalEvents = Arg(1, 1_000_000);
    int? workers = args.Length > 2 && int.TryParse(args[2], System.Globalization.NumberStyles.Integer,
        CultureInfo.InvariantCulture, out var w) ? w : null;
    var runs = Arg(3, 3);

    var sb = new StringBuilder();
    DbspNet.Benchmarks.Q4FlatBenchmark.Run(sb, totalEvents, workers, runs);
    var q4fPath = Path.Combine(FindDocsDir(), "q4-flat-bench.md");
    File.WriteAllText(q4fPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(q4fPath)}");
    return 0;
}

// q4 non-linear narrowing gate (W>1 in-Step): `dotnet run -- q4narrow [workers] [runs] [events]`
// Whole q4 parallel pipeline, flat·full vs flat·narrow inner-aggregate input
// (docs/design-row-representation.md §18).
if (args.Length > 0 && args[0] == "q4narrow")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    int? workers = args.Length > 1 && int.TryParse(args[1], System.Globalization.NumberStyles.Integer,
        CultureInfo.InvariantCulture, out var w) ? w : null;
    var runs = Arg(2, 3);
    var totalEvents = Arg(3, 1_000_000);

    var sb = new StringBuilder();
    DbspNet.Benchmarks.Q4NarrowBenchmark.Run(sb, totalEvents, workers, runs);
    var q4nPath = Path.Combine(FindDocsDir(), "q4-narrow-bench.md");
    File.WriteAllText(q4nPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(q4nPath)}");
    return 0;
}

// Single-core path A/B (structural vs typed W=1): `dotnet run -- ingestpath [events] [batch] [runs]`
// Quantifies how much of the single-core gap is the structural-boundary path choice vs a
// real per-row floor (docs/design-row-representation.md §21 scoping).
if (args.Length > 0 && args[0] == "ingestpath")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var sb = new StringBuilder();
    DbspNet.Benchmarks.IngestPathBenchmark.Run(sb, Arg(1, 1_000_000), Arg(2, 10_000), Arg(3, 3));
    var ipPath = Path.Combine(FindDocsDir(), "ingest-path-bench.md");
    File.WriteAllText(ipPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(ipPath)}");
    return 0;
}

// q4 join column-pruning gate (W>1 in-Step): `dotnet run -- q4prune [workers] [runs] [events]`
// Whole q4 parallel pipeline, flat·full vs flat·prune stored join rows
// (docs/design-row-representation.md §21).
if (args.Length > 0 && args[0] == "q4prune")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    int? workers = args.Length > 1 && int.TryParse(args[1], System.Globalization.NumberStyles.Integer,
        CultureInfo.InvariantCulture, out var w) ? w : null;
    var runs = Arg(2, 3);
    var totalEvents = Arg(3, 1_000_000);

    var sb = new StringBuilder();
    DbspNet.Benchmarks.Q4PruneBenchmark.Run(sb, totalEvents, workers, runs);
    var q4prPath = Path.Combine(FindDocsDir(), "q4-prune-bench.md");
    File.WriteAllText(q4prPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(q4prPath)}");
    return 0;
}

// q18/q19 narrow-key TOP-K gate (W>1 in-Step): `dotnet run -- q18narrow [q18|q19] [workers] [runs] [events]`
// Whole pipeline, flat·wholerow vs flat·narrow partitioned TOP-K state
// (docs/design-row-representation.md §22).
if (args.Length > 0 && args[0] == "q18narrow")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var queryId = args.Length > 1 && args[1] is "q18" or "q19" ? args[1] : "q18";
    var argShift = args.Length > 1 && args[1] is "q18" or "q19" ? 1 : 0;
    int? workers = args.Length > 1 + argShift && int.TryParse(args[1 + argShift],
        System.Globalization.NumberStyles.Integer, CultureInfo.InvariantCulture, out var w) ? w : null;
    var runs = Arg(2 + argShift, 3);
    var totalEvents = Arg(3 + argShift, 1_000_000);

    var sb = new StringBuilder();
    DbspNet.Benchmarks.Q18NarrowBenchmark.Run(sb, queryId, totalEvents, workers, runs);
    var q18nPath = Path.Combine(FindDocsDir(), $"{queryId}-narrow-bench.md");
    File.WriteAllText(q18nPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(q18nPath)}");
    return 0;
}

// q4 cross-tick delta-pooling gate (W>1 in-Step): `dotnet run -- q4pool [workers] [runs] [events]`
// (docs/design-row-representation.md §20).
if (args.Length > 0 && args[0] == "q4pool")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    int? workers = args.Length > 1 && int.TryParse(args[1], System.Globalization.NumberStyles.Integer,
        CultureInfo.InvariantCulture, out var w) ? w : null;
    var runs = Arg(2, 3);
    var totalEvents = Arg(3, 1_000_000);

    var sb = new StringBuilder();
    DbspNet.Benchmarks.Q4PoolBenchmark.Run(sb, totalEvents, workers, runs);
    var q4pPath = Path.Combine(FindDocsDir(), "q4-pool-bench.md");
    File.WriteAllText(q4pPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(q4pPath)}");
    return 0;
}

// Flat aggregate lazy merge-view A/B gate: `dotnet run -- flatagg`
// Eager rebuild vs lazy LazyMergeMultiset on the q4 growing-group shape
// (docs/design-row-representation.md §14.9).
if (args.Length > 0 && args[0] == "flatagg")
{
    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — flat aggregate lazy merge-view");
    sb.AppendLine();
    sb.AppendLine($"Host: .NET {Environment.Version}, {Environment.ProcessorCount} cores.");
    sb.AppendLine();
    DbspNet.Benchmarks.FlatAggBenchmark.Run(sb);
    var faPath = Path.Combine(FindDocsDir(), "flat-agg-bench.md");
    File.WriteAllText(faPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(faPath)}");
    return 0;
}

// Surrogate-key microbench: `dotnet run -- surrogatebench`
// Whole-row dictionary keys vs interned int surrogates — locates the §14.3(a)
// re-touch crossover (docs/design-row-representation.md §14.6).
if (args.Length > 0 && args[0] == "surrogatebench")
{
    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — surrogate-key microbench");
    sb.AppendLine();
    sb.AppendLine($"Host: .NET {Environment.Version}, {Environment.ProcessorCount} cores.");
    sb.AppendLine();
    DbspNet.Benchmarks.SurrogateKeyBenchmark.Run(sb);
    var skPath = Path.Combine(FindDocsDir(), "surrogate-key-bench.md");
    File.WriteAllText(skPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(skPath)}");
    return 0;
}

// Shared-arrangement gate sub-command: `dotnet run -- sharedarr`
// One shared index vs F private right traces across a join fan-out
// (docs/design-row-representation.md §6.2, Option 2 — cross-operator sharing).
if (args.Length > 0 && args[0] == "sharedarr")
{
    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — shared arrangement");
    sb.AppendLine();
    sb.AppendLine($"Host: .NET {Environment.Version}, {Environment.ProcessorCount} cores.");
    sb.AppendLine();
    DbspNet.Benchmarks.SharedArrangementBenchmark.Run(sb);
    var saPath = Path.Combine(FindDocsDir(), "shared-arrangement-bench.md");
    File.WriteAllText(saPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(saPath)}");
    return 0;
}

// Spine + memtable fuller evaluation: `dotnet run -- spineeval [events] [W] [runs]`
// flat vs spine·merge·staged across stateful Nexmark queries + a q4 capacity sweep
// (docs/design-row-representation.md §10 — the "flip the default?" decision).
if (args.Length > 0 && args[0] == "spineeval")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var sb = new StringBuilder();
    DbspNet.Benchmarks.SpineEvalBenchmark.Run(sb, Arg(1, 1_000_000), Arg(2, Environment.ProcessorCount), Arg(3, 3));
    var sePath = Path.Combine(FindDocsDir(), "spine-eval-bench.md");
    File.WriteAllText(sePath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(sePath)}");
    return 0;
}

// DISTINCT flat-vs-spine-vs-staged gate: `dotnet run -- distinct`
// Shows the SpineZSetTrace memtable (docs §13) closing the spine DISTINCT gap.
if (args.Length > 0 && args[0] == "distinct")
{
    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — distinct (flat vs spine vs staged)");
    sb.AppendLine();
    sb.AppendLine($"Host: .NET {Environment.Version}, {Environment.ProcessorCount} cores.");
    sb.AppendLine();
    DbspNet.Benchmarks.DistinctBenchmark.Run(sb);
    var dPath = Path.Combine(FindDocsDir(), "distinct-bench.md");
    File.WriteAllText(dPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(dPath)}");
    return 0;
}

// Arrangement-CSE optimizer-rule gate: `dotnet run -- sharedarrsql`
// Star-schema SQL (F facts joined to one wide dim) compiled with vs without
// CompileOptions.ShareArrangements (docs/design-row-representation.md §9.6).
if (args.Length > 0 && args[0] == "sharedarrsql")
{
    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — shared arrangement (SQL optimizer rule)");
    sb.AppendLine();
    sb.AppendLine($"Host: .NET {Environment.Version}, {Environment.ProcessorCount} cores.");
    sb.AppendLine();
    DbspNet.Benchmarks.SharedArrangementSqlBenchmark.Run(sb);
    var sqPath = Path.Combine(FindDocsDir(), "shared-arrangement-sql-bench.md");
    File.WriteAllText(sqPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(sqPath)}");
    return 0;
}

// Join merge-probe sub-command: `dotnet run -- joinprobe`
// Point probe vs galloping merge driving the whole SpineIncrementalJoinOp.Step
// (docs/design-row-representation.md §8).
if (args.Length > 0 && args[0] == "joinprobe")
{
    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — join merge-probe");
    sb.AppendLine();
    sb.AppendLine($"Host: .NET {Environment.Version}, {Environment.ProcessorCount} cores.");
    sb.AppendLine();
    DbspNet.Benchmarks.JoinProbeBenchmark.Run(sb);
    var jpPath = Path.Combine(FindDocsDir(), "join-probe-bench.md");
    File.WriteAllText(jpPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(jpPath)}");
    return 0;
}

// Aggregate merge-probe sub-command: `dotnet run -- aggprobe`
// Point probe vs galloping merge driving SpineIncrementalAggregateOp.Step
// (docs/design-row-representation.md §8, the IMultiset increment).
if (args.Length > 0 && args[0] == "aggprobe")
{
    var sb = new StringBuilder();
    sb.AppendLine("# DbspNet — aggregate merge-probe");
    sb.AppendLine();
    sb.AppendLine($"Host: .NET {Environment.Version}, {Environment.ProcessorCount} cores.");
    sb.AppendLine();
    DbspNet.Benchmarks.AggregateProbeBenchmark.Run(sb);
    var apPath = Path.Combine(FindDocsDir(), "aggregate-probe-bench.md");
    File.WriteAllText(apPath, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(apPath)}");
    return 0;
}

// Joined GROUP BY flat-vs-spine incremental step alone (issue #5):
// `dotnet run -c Release -- spinegroupby [--family flat|spine|both] [--reps R] [--warmup W] [--steps S] [--amounts K] [--staging K] N...`
if (args.Length > 0 && args[0] == "spinegroupby")
{
    return DbspNet.Benchmarks.SpineGroupByBenchmark.Run(args);
}

// q4 spine merge-probe gate: `dotnet run -- q4spine [totalEvents] [workers] [runs]`
// End-to-end test of the spine merge-probe on Nexmark q4 at the host core count
// (docs/design-row-representation.md §8 — the deferred "q4 gate").
if (args.Length > 0 && args[0] == "q4spine")
{
    int Arg(int i, int fallback) =>
        args.Length > i && int.TryParse(args[i], System.Globalization.NumberStyles.Integer,
            CultureInfo.InvariantCulture, out var v) ? v : fallback;

    var totalEvents = Arg(1, 1_000_000);
    int? workers = args.Length > 2 && int.TryParse(args[2], System.Globalization.NumberStyles.Integer,
        CultureInfo.InvariantCulture, out var w) ? w : null;
    var runs = Arg(3, 3);

    var sb = new StringBuilder();
    DbspNet.Benchmarks.Q4SpineBenchmark.Run(sb, totalEvents, workers, runs);
    var q4Path = Path.Combine(FindDocsDir(), "q4-spine-bench.md");
    File.WriteAllText(q4Path, sb.ToString());
    Console.WriteLine();
    Console.WriteLine($"Report written to {Path.GetFullPath(q4Path)}");
    return 0;
}

var output = new StringBuilder();
output.AppendLine("# DbspNet — benchmarks");
output.AppendLine();
output.AppendLine(
    "Cold-batch vs. steady-state incremental latency. The query shapes below cover " +
    "the canonical SQL surface (filter, joined group-by, transitive closure via " +
    "`WITH RECURSIVE`) plus row-layout variants (nullable column, emitted-equality " +
    "codec, hand-wired typed rows) and pure-trace microbenchmarks against the " +
    "spine.");
output.AppendLine(
    "Each row: load the circuit fresh, measure the full compile-load-step time " +
    "(\"batch\"); separately, load the circuit once, push one additional row and " +
    "measure just `Step()` (\"incremental\"). Both are medians of multiple runs " +
    "with a warmup pass.");
output.AppendLine();
output.AppendLine("Every measurement uses the plan optimizer (`PlanOptimizer.Optimize`).");
output.AppendLine();
output.AppendLine(
    $"Host: .NET {Environment.Version}, {Environment.ProcessorCount} cores, " +
    $"{System.Runtime.InteropServices.RuntimeInformation.OSDescription} " +
    $"({System.Runtime.InteropServices.RuntimeInformation.OSArchitecture}). " +
    $"Generated {DateTime.UtcNow:yyyy-MM-dd}.");
output.AppendLine();

RunFilterBenchmark(output);
FusionBenchmark.Run(output);
RunMultiAggregateBenchmark(output);
RunJoinedGroupByBenchmark(output);
RunJoinedGroupBySpineBenchmark(output);
RunJoinedGroupByNullableBenchmark(output);
RunJoinedGroupByEmittedCodecBenchmark(output);
RunJoinedGroupByTypedBenchmark(output);
RunTransitiveClosureBenchmark(output);
PureTraceBenchmark.Run(output);
DistinctBenchmark.Run(output);
ParallelScalingBenchmark.Run(output);

AppendInterpretation(output);

var outPath = args.Length > 0 ? args[0] : Path.Combine("..", "..", "docs", "benchmarks.md");
File.WriteAllText(outPath, output.ToString());
Console.WriteLine();
Console.WriteLine($"Report written to {Path.GetFullPath(outPath)}");
return 0;

// ---------- Shared helpers ----------

static CompiledQuery Compile(string[] ddl, string sql)
{
    var catalog = new Catalog();
    var resolver = new Resolver(catalog);
    foreach (var s in ddl)
    {
        resolver.Resolve(Parser.ParseStatement(s));
    }

    var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
    return PlanToCircuit.Compile(PlanOptimizer.Optimize(plan));
}

static CompiledQuery CompileWithEmittedCodec(string[] ddl, string sql)
{
    var catalog = new Catalog();
    var resolver = new Resolver(catalog);
    foreach (var s in ddl)
    {
        resolver.Resolve(Parser.ParseStatement(s));
    }

    var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
    return PlanToCircuit.Compile(PlanOptimizer.Optimize(plan), EmittedEqualityCodec.Instance);
}

static CompiledQuery CompileSpine(string[] ddl, string sql)
{
    var catalog = new Catalog();
    var resolver = new Resolver(catalog);
    foreach (var s in ddl)
    {
        resolver.Resolve(Parser.ParseStatement(s));
    }

    var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
    return PlanToCircuit.Compile(
        PlanOptimizer.Optimize(plan),
        snapshotCodecs: null,
        new CompileOptions { TraceFamily = TraceFamily.Spine });
}

// Walk up from the current directory to the repo's docs/ folder, so the
// report lands in the right place regardless of the run's working directory.
static string FindDocsDir()
{
    var dir = new DirectoryInfo(Directory.GetCurrentDirectory());
    while (dir is not null)
    {
        var candidate = Path.Combine(dir.FullName, "docs");
        if (Directory.Exists(candidate) && File.Exists(Path.Combine(dir.FullName, "README.md")))
        {
            return candidate;
        }

        dir = dir.Parent;
    }

    return Directory.GetCurrentDirectory();
}

static void PrintHeader(string name)
{
    Console.WriteLine();
    Console.WriteLine($"=== {name} ===");
}

static void PrintRow(int n, double batchMs, double incrUs)
{
    Console.WriteLine(
        $"  N={n,-7} batch={BenchmarkHarness.FormatMs(batchMs)}  incr={BenchmarkHarness.FormatMicros(incrUs)}  speedup={BenchmarkHarness.FormatRatio(batchMs * 1000.0 / incrUs)}");
}

static void AppendTable(StringBuilder sb, string title, string description,
    IReadOnlyList<(int N, double BatchMs, double IncrUs)> rows)
{
    sb.AppendLine($"## {title}");
    sb.AppendLine();
    sb.AppendLine(description);
    sb.AppendLine();
    sb.AppendLine("| N          | Batch         | Incremental    | Speedup |");
    sb.AppendLine("|-----------:|--------------:|---------------:|--------:|");
    foreach (var (n, batchMs, incrUs) in rows)
    {
        sb.AppendLine(
            $"| {n,10} | {BenchmarkHarness.FormatMs(batchMs).Trim()} | {BenchmarkHarness.FormatMicros(incrUs).Trim()} | {BenchmarkHarness.FormatRatio(batchMs * 1000.0 / incrUs).Trim()} |");
    }

    sb.AppendLine();
}

// ---------- Benchmark 1: Filter (pipelined, stateless) ----------

static void RunFilterBenchmark(StringBuilder output)
{
    PrintHeader("Filter");
    const string sql = "SELECT id, value FROM events WHERE value > 500 AND status = 'active'";
    var ddl = new[] { "CREATE TABLE events (id INT NOT NULL, value INT NOT NULL, status VARCHAR NOT NULL)" };

    var rows = new List<(int, double, double)>();
    foreach (var n in new[] { 100, 1_000, 10_000, 100_000 })
    {
        var rng = new Random(42);
        var data = GenerateEvents(n, rng);
        var eventsDelta = data.Select(d => (Values: new object?[] { d.Id, d.Value, d.Status }, Weight: 1L)).ToList();

        var batchMs = BenchmarkHarness.MedianColdMs(
            setup: () => Compile(ddl, sql),
            run: q =>
            {
                // Bulk push — all N rows become a single Z-set before Step(),
                // so the circuit sees this as one batch. Using Insert() in a
                // loop is O(N²) because each Insert re-merges into the
                // pending delta; not representative of batch behavior.
                q.Table("events").Push(eventsDelta);
                q.Step();
            });

        var incrUs = BenchmarkHarness.MedianPerStepMicros(
            setup: () =>
            {
                var q = Compile(ddl, sql);
                q.Table("events").Push(eventsDelta);
                q.Step();
                return (Query: q, Next: n);
            },
            oneStep: state =>
            {
                state.Query.Table("events").Insert(state.Next, 750, "active");
                state.Query.Step();
                state.Next++;
            });

        PrintRow(n, batchMs, incrUs);
        rows.Add((n, batchMs, incrUs));
    }

    AppendTable(output, "Filter — `WHERE value > 500 AND status = 'active'`",
        "Pipelined filter over a flat table. No stateful operators — the per-update cost should be flat in N.",
        rows);
}

static List<(int Id, int Value, string Status)> GenerateEvents(int n, Random rng)
{
    var data = new List<(int, int, string)>(n);
    for (var i = 0; i < n; i++)
    {
        data.Add((i, rng.Next(0, 1000), rng.Next(2) == 0 ? "active" : "inactive"));
    }

    return data;
}

// ---------- Benchmark 2: Multi-aggregate GROUP BY ----------

static void RunMultiAggregateBenchmark(StringBuilder output)
{
    PrintHeader("Multi-aggregate GROUP BY");
    const string sql =
        "SELECT k, SUM(v) AS s, COUNT(*) AS c, MIN(v) AS mn, MAX(v) AS mx FROM data GROUP BY k";
    var ddl = new[] { "CREATE TABLE data (k INT NOT NULL, v INT NOT NULL)" };

    var rows = new List<(int, double, double)>();
    foreach (var n in new[] { 100, 1_000, 10_000, 100_000 })
    {
        var rng = new Random(7);
        var data = new List<(int K, int V)>(n);
        for (var i = 0; i < n; i++)
        {
            data.Add((rng.Next(0, 100), rng.Next(0, 10_000)));
        }

        var dataDelta = data.Select(d => (Values: new object?[] { d.K, d.V }, Weight: 1L)).ToList();

        var batchMs = BenchmarkHarness.MedianColdMs(
            setup: () => Compile(ddl, sql),
            run: q =>
            {
                q.Table("data").Push(dataDelta);
                q.Step();
            });

        var incrUs = BenchmarkHarness.MedianPerStepMicros(
            setup: () =>
            {
                var q = Compile(ddl, sql);
                q.Table("data").Push(dataDelta);
                q.Step();
                return (Query: q, Rng: new Random(99));
            },
            oneStep: state =>
            {
                state.Query.Table("data").Insert(state.Rng.Next(0, 100), state.Rng.Next(0, 10_000));
                state.Query.Step();
            });

        PrintRow(n, batchMs, incrUs);
        rows.Add((n, batchMs, incrUs));
    }

    AppendTable(output, "Multi-aggregate — `SUM / COUNT / MIN / MAX` over 100 groups",
        "Stateful composite aggregator with retractions on every group-key hit. " +
        "All four aggregators are now O(|delta|) per changed group: SUM / COUNT " +
        "fold the delta into running state; MIN / MAX maintain a per-group " +
        "sorted set of distinct values with positive net weight, indexed for " +
        "O(log n) extremum lookup.",
        rows);
}

// ---------- Benchmark 3: Joined GROUP BY ----------

static void RunJoinedGroupByBenchmark(StringBuilder output)
{
    PrintHeader("Joined GROUP BY");
    const string sql =
        "SELECT c.region, SUM(o.amount) AS total " +
        "FROM orders o JOIN customers c ON o.cust_id = c.id " +
        "GROUP BY c.region";
    var ddl = new[]
    {
        "CREATE TABLE customers (id INT NOT NULL, region VARCHAR NOT NULL)",
        "CREATE TABLE orders (cust_id INT NOT NULL, amount INT NOT NULL)",
    };

    var rows = new List<(int, double, double)>();
    foreach (var n in new[] { 100, 1_000, 10_000, 100_000 })
    {
        // Fix customer cardinality at 100 (10 regions × 10 customers per region);
        // vary orders count.
        var rng = new Random(13);
        var custCount = Math.Min(100, n / 4 + 1);
        var regionCount = Math.Min(10, custCount);
        var customers = new List<(int Id, string Region)>(custCount);
        for (var i = 0; i < custCount; i++)
        {
            customers.Add((i, "r" + (i % regionCount)));
        }

        var orders = new List<(int CustId, int Amount)>(n);
        for (var i = 0; i < n; i++)
        {
            orders.Add((rng.Next(custCount), rng.Next(1, 1_000)));
        }

        var customersDelta = customers.Select(c => (Values: new object?[] { c.Id, c.Region }, Weight: 1L)).ToList();
        var ordersDelta = orders.Select(o => (Values: new object?[] { o.CustId, o.Amount }, Weight: 1L)).ToList();

        var batchMs = BenchmarkHarness.MedianColdMs(
            setup: () => Compile(ddl, sql),
            run: q =>
            {
                q.Table("customers").Push(customersDelta);
                q.Table("orders").Push(ordersDelta);
                q.Step();
            });

        var incrUs = BenchmarkHarness.MedianPerStepMicros(
            setup: () =>
            {
                var q = Compile(ddl, sql);
                q.Table("customers").Push(customersDelta);
                q.Table("orders").Push(ordersDelta);
                q.Step();
                return (Query: q, Rng: new Random(99), CustCount: custCount);
            },
            oneStep: state =>
            {
                state.Query.Table("orders").Insert(state.Rng.Next(state.CustCount), state.Rng.Next(1, 1_000));
                state.Query.Step();
            });

        PrintRow(n, batchMs, incrUs);
        rows.Add((n, batchMs, incrUs));
    }

    AppendTable(output, "Joined GROUP BY — `SUM(amount)` per region over `orders ⋈ customers`",
        "Inner join feeding a SUM aggregator. Per-update cost = probing the " +
        "fixed customers trace + folding the one new order's amount into the " +
        "per-region running sum.",
        rows);
}

// ---------- Benchmark 3c: Joined GROUP BY, flat vs spine trace family ----------

static void RunJoinedGroupBySpineBenchmark(StringBuilder output)
{
    PrintHeader("Joined GROUP BY (flat vs spine)");
    const string sql =
        "SELECT c.region, SUM(o.amount) AS total " +
        "FROM orders o JOIN customers c ON o.cust_id = c.id " +
        "GROUP BY c.region";
    var ddl = new[]
    {
        "CREATE TABLE customers (id INT NOT NULL, region VARCHAR NOT NULL)",
        "CREATE TABLE orders (cust_id INT NOT NULL, amount INT NOT NULL)",
    };

    output.AppendLine("## Joined GROUP BY — flat vs spine trace family");
    output.AppendLine();
    output.AppendLine(
        "The same query and data as the Joined GROUP BY benchmark above, " +
        "compiled once onto the flat dictionary traces and once onto the spine " +
        "(LSM) traces via `CompileOptions { TraceFamily = TraceFamily.Spine }`. " +
        "Both go through the same compiler, so the delta is the trace family " +
        "alone: the spine pays a " +
        "per-batch bloom + binary search on each probe where the flat trace does " +
        "one dictionary lookup, in exchange for immutable batches that snapshot " +
        "per-file and spill to disk. Operators: `IncrementalJoinOp` + " +
        "`LinearAggregateOp` (flat) vs `SpineIncrementalJoinOp` + " +
        "`SpineIncrementalAggregateOp`. The flat SUM keeps no aggregate trace, so its " +
        "step is O(1). The spine aggregate rebuilds the touched group from its trace on " +
        "every tick, so the spine step grows with the group's distinct values until they " +
        "saturate (`amount` has 999 of them). See `docs/decision-trace-family.md` §7.");
    output.AppendLine();
    output.AppendLine("| N          | Flat batch    | Flat incr      | Spine batch   | Spine incr     | Spine incr vs flat |");
    output.AppendLine("|-----------:|--------------:|---------------:|--------------:|---------------:|-------------------:|");

    foreach (var n in new[] { 100, 1_000, 10_000, 100_000 })
    {
        var rng = new Random(13);
        var custCount = Math.Min(100, n / 4 + 1);
        var regionCount = Math.Min(10, custCount);
        var customers = new List<(int Id, string Region)>(custCount);
        for (var i = 0; i < custCount; i++)
        {
            customers.Add((i, "r" + (i % regionCount)));
        }

        var orders = new List<(int CustId, int Amount)>(n);
        for (var i = 0; i < n; i++)
        {
            orders.Add((rng.Next(custCount), rng.Next(1, 1_000)));
        }

        var customersDelta = customers.Select(c => (Values: new object?[] { c.Id, c.Region }, Weight: 1L)).ToList();
        var ordersDelta = orders.Select(o => (Values: new object?[] { o.CustId, o.Amount }, Weight: 1L)).ToList();

        var (flatBatch, flatIncr) = MeasureGroupByFamily(() => Compile(ddl, sql), customersDelta, ordersDelta, custCount);
        var (spineBatch, spineIncr) = MeasureGroupByFamily(() => CompileSpine(ddl, sql), customersDelta, ordersDelta, custCount);

        var ratio = flatIncr > 0 ? spineIncr / flatIncr : 0.0;
        Console.WriteLine(
            $"  N={n,-7} flat batch={BenchmarkHarness.FormatMs(flatBatch)} incr={BenchmarkHarness.FormatMicros(flatIncr)}" +
            $"  spine batch={BenchmarkHarness.FormatMs(spineBatch)} incr={BenchmarkHarness.FormatMicros(spineIncr)}");
        output.AppendLine(
            $"| {n,10} | {BenchmarkHarness.FormatMs(flatBatch).Trim()} | {BenchmarkHarness.FormatMicros(flatIncr).Trim()} | " +
            $"{BenchmarkHarness.FormatMs(spineBatch).Trim()} | {BenchmarkHarness.FormatMicros(spineIncr).Trim()} | " +
            $"{BenchmarkHarness.FormatRatio(ratio).Trim()} |");
    }

    output.AppendLine();
}

static (double BatchMs, double IncrUs) MeasureGroupByFamily(
    Func<CompiledQuery> compile,
    List<(object?[] Values, long Weight)> customersDelta,
    List<(object?[] Values, long Weight)> ordersDelta,
    int custCount)
{
    var batchMs = BenchmarkHarness.MedianColdMs(
        setup: compile,
        run: q =>
        {
            q.Table("customers").Push(customersDelta);
            q.Table("orders").Push(ordersDelta);
            q.Step();
        });

    var incrUs = BenchmarkHarness.MedianPerStepMicros(
        setup: () =>
        {
            var q = compile();
            q.Table("customers").Push(customersDelta);
            q.Table("orders").Push(ordersDelta);
            q.Step();
            return (Query: q, Rng: new Random(99), CustCount: custCount);
        },
        oneStep: state =>
        {
            state.Query.Table("orders").Insert(state.Rng.Next(state.CustCount), state.Rng.Next(1, 1_000));
            state.Query.Step();
        });

    return (batchMs, incrUs);
}

// ---------- Benchmark 3.5: Joined GROUP BY, nullable amount ----------

static void RunJoinedGroupByNullableBenchmark(StringBuilder output)
{
    PrintHeader("Joined GROUP BY (nullable amount)");
    const string sql =
        "SELECT c.region, SUM(o.amount) AS total " +
        "FROM orders o JOIN customers c ON o.cust_id = c.id " +
        "GROUP BY c.region";
    // Same shape as Benchmark 3, but `orders.amount` is nullable —
    // exercises the per-column nullability (N4) path: typed SUM
    // routes through TypedSumLongNullableAggregator with HasValue
    // checks and DistinctNonNullRows bookkeeping. Join key
    // (cust_id) and group key (region) stay NOT NULL because
    // those gates are still on (deferred to a later phase).
    var ddl = new[]
    {
        "CREATE TABLE customers (id INT NOT NULL, region VARCHAR NOT NULL)",
        "CREATE TABLE orders (cust_id INT NOT NULL, amount INT)",
    };

    var rows = new List<(int, double, double)>();
    foreach (var n in new[] { 100, 1_000, 10_000, 100_000 })
    {
        var rng = new Random(13);
        var custCount = Math.Min(100, n / 4 + 1);
        var regionCount = Math.Min(10, custCount);
        var customers = new List<(int Id, string Region)>(custCount);
        for (var i = 0; i < custCount; i++)
        {
            customers.Add((i, "r" + (i % regionCount)));
        }

        // ~10% of orders carry NULL amount.
        var orders = new List<(int CustId, int? Amount)>(n);
        for (var i = 0; i < n; i++)
        {
            int? amt = rng.Next(10) == 0 ? null : rng.Next(1, 1_000);
            orders.Add((rng.Next(custCount), amt));
        }

        var customersDelta = customers.Select(c => (Values: new object?[] { c.Id, c.Region }, Weight: 1L)).ToList();
        var ordersDelta = orders.Select(o => (Values: new object?[] { o.CustId, o.Amount }, Weight: 1L)).ToList();

        var batchMs = BenchmarkHarness.MedianColdMs(
            setup: () => Compile(ddl, sql),
            run: q =>
            {
                q.Table("customers").Push(customersDelta);
                q.Table("orders").Push(ordersDelta);
                q.Step();
            });

        var incrUs = BenchmarkHarness.MedianPerStepMicros(
            setup: () =>
            {
                var q = Compile(ddl, sql);
                q.Table("customers").Push(customersDelta);
                q.Table("orders").Push(ordersDelta);
                q.Step();
                return (Query: q, Rng: new Random(99), CustCount: custCount);
            },
            oneStep: state =>
            {
                int? amt = state.Rng.Next(10) == 0 ? null : state.Rng.Next(1, 1_000);
                state.Query.Table("orders").Insert(state.Rng.Next(state.CustCount), amt);
                state.Query.Step();
            });

        PrintRow(n, batchMs, incrUs);
        rows.Add((n, batchMs, incrUs));
    }

    AppendTable(output, "Joined GROUP BY (nullable `amount`) — same query shape",
        "Identical query to the Joined GROUP BY benchmark, but `orders.amount` is nullable " +
        "and ~10% of input rows have `NULL amount`. Exercises the typed " +
        "pipeline's nullable-arg SUM path (Phase N4): per-row `HasValue` " +
        "check, `DistinctNonNullRows` bookkeeping for the linear gate, " +
        "and `Nullable<long>`-typed aggregate output slot. Compare to " +
        "the non-null Joined GROUP BY to read off the per-row overhead of the nullable " +
        "wrapper versus the non-null fast path.",
        rows);
}

// ---------- Benchmark 3a: Joined GROUP BY, EmittedEqualityCodec ----------

static void RunJoinedGroupByEmittedCodecBenchmark(StringBuilder output)
{
    PrintHeader("Joined GROUP BY (emitted-eq codec)");
    const string sql =
        "SELECT c.region, SUM(o.amount) AS total " +
        "FROM orders o JOIN customers c ON o.cust_id = c.id " +
        "GROUP BY c.region";
    var ddl = new[]
    {
        "CREATE TABLE customers (id INT NOT NULL, region VARCHAR NOT NULL)",
        "CREATE TABLE orders (cust_id INT NOT NULL, amount INT NOT NULL)",
    };

    var rows = new List<(int, double, double)>();
    foreach (var n in new[] { 100, 1_000, 10_000, 100_000 })
    {
        var rng = new Random(13);
        var custCount = Math.Min(100, n / 4 + 1);
        var regionCount = Math.Min(10, custCount);
        var customers = new List<(int Id, string Region)>(custCount);
        for (var i = 0; i < custCount; i++)
        {
            customers.Add((i, "r" + (i % regionCount)));
        }

        var orders = new List<(int CustId, int Amount)>(n);
        for (var i = 0; i < n; i++)
        {
            orders.Add((rng.Next(custCount), rng.Next(1, 1_000)));
        }

        var customersDelta = customers.Select(c => (Values: new object?[] { c.Id, c.Region }, Weight: 1L)).ToList();
        var ordersDelta = orders.Select(o => (Values: new object?[] { o.CustId, o.Amount }, Weight: 1L)).ToList();

        var batchMs = BenchmarkHarness.MedianColdMs(
            setup: () => CompileWithEmittedCodec(ddl, sql),
            run: q =>
            {
                q.Table("customers").Push(customersDelta);
                q.Table("orders").Push(ordersDelta);
                q.Step();
            });

        var incrUs = BenchmarkHarness.MedianPerStepMicros(
            setup: () =>
            {
                var q = CompileWithEmittedCodec(ddl, sql);
                q.Table("customers").Push(customersDelta);
                q.Table("orders").Push(ordersDelta);
                q.Step();
                return (Query: q, Rng: new Random(99), CustCount: custCount);
            },
            oneStep: state =>
            {
                state.Query.Table("orders").Insert(state.Rng.Next(state.CustCount), state.Rng.Next(1, 1_000));
                state.Query.Step();
            });

        PrintRow(n, batchMs, incrUs);
        rows.Add((n, batchMs, incrUs));
    }

    AppendTable(output, "Joined GROUP BY (`EmittedEqualityCodec`) — same query shape",
        "Identical query and circuit shape as the preceding Joined GROUP BY " +
        "benchmark, but compiled with `EmittedEqualityCodec` — input rows, " +
        "join outputs (via `MergeRows`), and group keys (via `ExtractKey`) " +
        "are constructed as per-schema emitted subclasses of " +
        "`StructuralRow`. Stays inside the existing pipeline (no generic " +
        "lift). Measures the perf delta achievable from typed equality " +
        "alone, before any field-access optimisation.",
        rows);
}

// ---------- Benchmark 3b: Joined GROUP BY, typed rows ----------

static void RunJoinedGroupByTypedBenchmark(StringBuilder output)
{
    PrintHeader("Joined GROUP BY (typed rows)");

    var rows = new List<(int, double, double)>();
    foreach (var n in new[] { 100, 1_000, 10_000, 100_000 })
    {
        var rng = new Random(13);
        var custCount = Math.Min(100, n / 4 + 1);
        var regionCount = Math.Min(10, custCount);
        var customers = new List<(int Id, string Region)>(custCount);
        for (var i = 0; i < custCount; i++)
        {
            customers.Add((i, "r" + (i % regionCount)));
        }

        var orders = new List<(int CustId, int Amount)>(n);
        for (var i = 0; i < n; i++)
        {
            orders.Add((rng.Next(custCount), rng.Next(1, 1_000)));
        }

        var customersDelta = TypedJoinedGroupBy.BuildCustomersDelta(customers);
        var ordersDelta = TypedJoinedGroupBy.BuildOrdersDelta(orders);

        var batchMs = BenchmarkHarness.MedianColdMs(
            setup: () => TypedJoinedGroupBy.Build(),
            run: q =>
            {
                q.Customers.Push(customersDelta);
                q.Orders.Push(ordersDelta);
                q.Circuit.Step();
            });

        var incrUs = BenchmarkHarness.MedianPerStepMicros(
            setup: () =>
            {
                var q = TypedJoinedGroupBy.Build();
                q.Customers.Push(customersDelta);
                q.Orders.Push(ordersDelta);
                q.Circuit.Step();
                return (Query: q, Rng: new Random(99), CustCount: custCount);
            },
            oneStep: state =>
            {
                var oneOrder = ZSet.Singleton(
                    new TypedJoinedGroupBy.OrderRow(state.Rng.Next(state.CustCount), state.Rng.Next(1, 1_000)),
                    new Z64(1));
                state.Query.Orders.Push(oneOrder);
                state.Query.Circuit.Step();
            });

        PrintRow(n, batchMs, incrUs);
        rows.Add((n, batchMs, incrUs));
    }

    AppendTable(output, "Joined GROUP BY (typed rows, hand-wired) — same query shape",
        "Identical circuit to the preceding Joined GROUP BY benchmark, but " +
        "hand-wired in the Core using `readonly record struct` rows — no " +
        "`StructuralRow`, no `object?[]`, no SQL compilation: the ceiling the " +
        "SQL compilers are measured against.",
        rows);
}

// ---------- Benchmark 4: Transitive closure (recursive CTE) ----------

static void RunTransitiveClosureBenchmark(StringBuilder output)
{
    PrintHeader("Transitive closure (recursive)");
    const string sql =
        "WITH RECURSIVE reach AS ( " +
        "    SELECT src, dst FROM edges " +
        "    UNION ALL " +
        "    SELECT r.src, e.dst FROM reach r JOIN edges e ON r.dst = e.src) " +
        "SELECT src, dst FROM reach";
    var ddl = new[] { "CREATE TABLE edges (src INT NOT NULL, dst INT NOT NULL)" };

    var rows = new List<(int, double, double)>();
    foreach (var n in new[] { 50, 100, 200, 500 })
    {
        // Path graph: 1→2→3→…→n. Closure has n(n−1)/2 pairs (quadratic
        // output). The semi-naïve loop converges in O(n) iterations.
        var edgesDelta = new List<(object?[] Values, long Weight)>(n - 1);
        for (var i = 1; i < n; i++)
        {
            edgesDelta.Add((new object?[] { i, i + 1 }, 1L));
        }

        var batchMs = BenchmarkHarness.MedianColdMs(
            setup: () => Compile(ddl, sql),
            run: q =>
            {
                q.Table("edges").Push(edgesDelta);
                q.Step();
            },
            warmups: 1,
            runs: 3);

        var incrUs = BenchmarkHarness.MedianPerStepMicros(
            setup: () =>
            {
                var q = Compile(ddl, sql);
                q.Table("edges").Push(edgesDelta);
                q.Step();
                return (Query: q, Next: n);
            },
            oneStep: state =>
            {
                // Extend the path by one edge: n → n+1, n+1 → n+2, …
                state.Query.Table("edges").Insert(state.Next, state.Next + 1);
                state.Query.Step();
                state.Next++;
            },
            warmupSteps: 5,
            measureSteps: 30);

        PrintRow(n, batchMs, incrUs);
        rows.Add((n, batchMs, incrUs));
    }

    AppendTable(output, "Transitive closure — recursive CTE over a path graph",
        "`WITH RECURSIVE reach AS (…)` over edges where the graph is a path `1→2→…→n`. Batch: fresh fixed-point, iterations × |R|. Incremental: the semi-naïve operator propagates only the rows newly reachable through the single added leaf edge (O(n) per update).",
        rows);
}

// ---------- Interpretation ----------

static void AppendInterpretation(StringBuilder output)
{
    output.AppendLine("## Interpretation");
    output.AppendLine();
    output.AppendLine(
        "The number to read is the **Speedup** column — how many times faster an " +
        "incremental update is than a cold recompute. Absolute numbers vary by host; " +
        "the shape of the curve is the interesting signal.");
    output.AppendLine();
    output.AppendLine(
        "- **Stateless (Filter, fusion).** Incremental cost is flat in N, about a " +
        "microsecond, so the speedup grows linearly with the data. Fusing a " +
        "`map → filter → map` chain into one `MapFilterRows` pass cuts per-step " +
        "time by roughly 3× and allocation by about 70%, independent of N. That is " +
        "what the compilers emit for any run of adjacent Filter/Project nodes.");
    output.AppendLine(
        "- **Aggregates and joins.** Joined GROUP BY stays at a few microseconds per " +
        "update across N, and its nullable and hand-wired typed-row variants track " +
        "it closely: the SQL path is at the hand-wired ceiling. Multi-aggregate " +
        "(SUM / COUNT / MIN / MAX) grows slowly with N because MIN / MAX keep a " +
        "per-group ordered set. The `EmittedEqualityCodec` variant runs on the " +
        "structural path only, so it is slower than the default, which compiles typed.");
    output.AppendLine(
        "- **Transitive closure.** Batch grows roughly as n³ (n iterations over a " +
        "closure of n² rows), and one leaf-edge insert costs O(n), so the speedup " +
        "grows superlinearly with N.");
    output.AppendLine(
        "- **Spine vs flat.** The flat traces win every per-step probe and integrate. " +
        "The spine's case is immutable batches (per-file snapshots, spill), not " +
        "step latency; flat stays the default (docs/decision-trace-family.md).");
    output.AppendLine(
        "- **Parallel scaling.** Exchange-free work scales with W. An exchange adds " +
        "a barrier per tick, so GROUP BY scales less well; see the section notes above.");
    output.AppendLine();
    _ = CultureInfo.InvariantCulture;
}
