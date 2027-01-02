// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using DbspNet.Cluster;
using DbspNet.Core.Circuit;
using DbspNet.Sql.Compiler;

namespace DbspNet.Benchmarks;

/// <summary>
/// TPC-DI on a cluster of processes on this host (docs/design-distributed.md, §6.5, "TPC-DI on a cluster"), against one process with as many workers, and against the gate's pinned digests (<see cref="TpcdiGate"/>).
/// <para>Usage: <c>tpcdicluster &lt;dataRoot&gt; [--batches N] [--delta] [--out results.json] [--spec program.json] [--baseline digests.json] [layout ...]</c>, with the data as the gate has it. A layout is <c>2x6</c> (two processes of six workers), or <c>12</c>: one
/// process that is no cluster. <c>1x12</c> is a cluster of one. Without any: <c>12</c> and <c>2x6</c>. They run one after another. The data is only read. Exits with 1 if two layouts give another result, or one another
/// than the baseline, which is compared if the data has its row counts, and its log says them: another scale factor needs no other option.</para>
/// </summary>
/// <remarks>Every process gets as many GC heaps as it has workers, so that each layout has the same number, unless the environment says otherwise.</remarks>
internal static class TpcdiCluster
{
    internal const string WholeVerb = "tpcdicluster-whole";

    private const string HeapCount = "DOTNET_GCHeapCount";
    private const string NoAffinity = "DOTNET_GCNoAffinitize";

    /// <summary>A tick, in seconds.</summary>
    internal sealed record Tick(string Version, double Ingest, double Step, double Output, double Whole);

    /// <param name="PeakRssGiB">By process, when the last batch's ticks had run.</param>
    /// <param name="Written">By view: the longest that any process took to write it, in any batch.</param>
    internal sealed record Result(
        string Layout, List<Tick> Ticks, List<TpcdiGate.BatchDigest> Batches, double[] PeakRssGiB, SortedDictionary<string, double> Written);

    internal static int Run(string[] args)
    {
        if (args is [WholeVerb, var workers, var workload, var directory])
        {
            return Whole(int.Parse(workers, CultureInfo.InvariantCulture), workload, directory);
        }

        var (root, outPath, batches, delta, layouts) = ((string?)null, (string?)null, (int?)null, false, new List<string>());
        var (spec, baseline) = (TpcdiGate.DefaultSpec, TpcdiGate.DefaultBaseline);
        for (var i = 1; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--batches" when i + 1 < args.Length && int.TryParse(args[i + 1], NumberStyles.None, CultureInfo.InvariantCulture, out var most) && most > 0:
                    batches = most;
                    i++;
                    break;
                case "--out" when i + 1 < args.Length:
                    outPath = args[++i];
                    break;
                case "--spec" when i + 1 < args.Length:
                    spec = args[++i];
                    break;
                case "--baseline" when i + 1 < args.Length:
                    baseline = args[++i];
                    break;
                case "--delta":
                    delta = true;
                    break;
                case var other when root is null && !other.StartsWith('-'):
                    root = Path.GetFullPath(other);
                    break;
                case var other when Parse(other) is not null:
                    layouts.Add(other);
                    break;
                default:
                    Console.Error.WriteLine($"tpcdicluster: what is {args[i]}?");
                    return 2;
            }
        }

        if (root is null || !Directory.Exists(Path.Combine(root, "staging")))
        {
            Console.Error.WriteLine("usage: tpcdicluster <dataRoot> [--batches N] [--delta] [--out results.json] [--spec program.json] [--baseline digests.json] [12 | 1x12 | 2x6 ...]; the data root has batch1/, audit/ and staging/");
            return 2;
        }

        if (layouts.Count == 0)
        {
            layouts.AddRange(["12", "2x6"]);
        }

        var arguments = new DeltaProgramWorkload.Arguments(Path.GetFullPath(spec), root, batches, delta);
        var input = new DeltaProgramWorkload(arguments).Fix();
        var results = new List<Result>();
        foreach (var layout in layouts)
        {
            try
            {
                results.Add(Run(layout, arguments, input));
            }
            catch (Exception e)
            {
                Console.Error.WriteLine($"tpcdicluster: {layout} failed: {e}");
                return 1;
            }

            Print(results[^1]);
        }

        if (outPath is not null)
        {
            File.WriteAllText(outPath, JsonSerializer.Serialize(results, TpcdiGate.Json));
        }

        var differences = results.Skip(1).SelectMany(r => Differences(results[0].Layout, results[0].Batches, r.Layout, r.Batches)).ToList();
        var gold = JsonSerializer.Deserialize<TpcdiGate.Baseline>(File.ReadAllText(baseline), TpcdiGate.Json)!;
        if (OtherInput(gold, input) is { } why)
        {
            Console.WriteLine($"NOT compared with {baseline}: {why}");
        }
        else
        {
            differences.AddRange(results.SelectMany(r => Differences("gold", gold.Batches.Take(r.Batches.Count).ToList(), r.Layout, r.Batches)));
            Console.WriteLine($"compared with {baseline}");
        }

        differences.ForEach(Console.WriteLine);
        Console.WriteLine(differences.Count == 0 ? $"the digests of {string.Join(" and ", layouts)} are the same" : $"{differences.Count} difference(s)");
        return differences.Count == 0 ? 0 : 1;
    }

    /// <summary>A layout's groups; null for no layout. <c>12</c> is one group too.</summary>
    internal static int[][]? Parse(string layout)
    {
        var parts = layout.Split('x');
        if (parts.Length > 2 || !parts.All(p => int.TryParse(p, NumberStyles.None, CultureInfo.InvariantCulture, out var n) && n > 0))
        {
            return null;
        }

        var (groups, each) = (parts.Length == 2 ? int.Parse(parts[0], CultureInfo.InvariantCulture) : 1, int.Parse(parts[^1], CultureInfo.InvariantCulture));
        return [.. Enumerable.Range(0, groups).Select(g => Enumerable.Range(g * each, each).ToArray())];
    }

    private static Result Run(string layout, DeltaProgramWorkload.Arguments arguments, ClusterInput input)
    {
        var output = Directory.CreateTempSubdirectory("tpcdicluster-").FullName;
        try
        {
            var groups = Parse(layout)!;
            Console.WriteLine($"=== {layout}: {groups.Length} process(es) of {groups[0].Length} workers ===");
            var ticks = layout.Contains('x') ? RunCluster(new ClusterPlacement(groups), arguments, output) : RunWhole(groups[0].Length, arguments, output);
            var batches = new List<TpcdiGate.BatchDigest>();
            var peaks = new double[groups.Length];
            var written = new SortedDictionary<string, double>(StringComparer.Ordinal);
            foreach (var batch in input.Ticks.Select(DeltaProgramWorkload.BatchOf).Distinct())
            {
                var parts = groups.Select(g => JsonSerializer.Deserialize<DeltaProgramWorkload.Output>(File.ReadAllText(DeltaProgramWorkload.OutputPath(output, batch, g[0])))!).ToList();
                batches.Add(new(batch, new SortedDictionary<string, TpcdiGate.ViewDigest>(
                    parts[0].Views.Keys.ToDictionary(v => v, v => TpcdiGate.Sum([.. parts.Select(p => p.Views[v])])), StringComparer.Ordinal)));
                peaks = [.. parts.Select(p => p.PeakRssGiB)];
                foreach (var (view, seconds) in parts.SelectMany(p => p.Written))
                {
                    written[view] = Math.Max(written.GetValueOrDefault(view), seconds);
                }
            }

            return new Result(layout, ticks, batches, peaks, written);
        }
        finally
        {
            Directory.Delete(output, recursive: true);
        }
    }

    private static Dictionary<string, string?> Heaps(int workers) => Environment.GetEnvironmentVariable(HeapCount) is null
        ? new() { [HeapCount] = workers.ToString("x", CultureInfo.InvariantCulture), [NoAffinity] = "1" } // or both processes' heaps would be on the same first cores
        : [];

    private static List<Tick> RunCluster(ClusterPlacement placement, DeltaProgramWorkload.Arguments arguments, string output)
    {
        using var cluster = ClusterLauncher.Start(new ClusterOptions
        {
            Placement = placement,
            Workloads = DeltaProgramWorkload.Make,
            Workload = DeltaProgramWorkload.Name,
            Arguments = arguments.ToString(),
            Output = output,
            Groups = g => new GroupOptions(Heaps(placement.WorkersOf(g).Length)),
            Heard = (group, line) => Console.Error.WriteLine($"[group {group}] {line}"),
        });
        var ticks = cluster.Input.Ticks.Select(cluster.Tick).Select(t => new Tick(t.Input.Version, t.Ingest, t.Step, t.Groups.Max(g => g.Output), t.Seconds)).ToList();
        cluster.Stop();
        return ticks;
    }

    // One process that is no cluster, in a process of its own all the same: with its own GC settings, and with nothing in it from an earlier layout.
    private static List<Tick> RunWhole(int workers, DeltaProgramWorkload.Arguments arguments, string output)
    {
        var start = ClusterCommand.Own.StartInfo(WholeVerb);
        start.ArgumentList.Add(workers.ToString(CultureInfo.InvariantCulture));
        start.ArgumentList.Add(arguments.ToString());
        start.ArgumentList.Add(output);
        foreach (var (name, value) in Heaps(workers))
        {
            start.Environment[name] = value;
        }

        start.RedirectStandardInput = true; // nothing is written to it: its end tells the process that this one is gone
        using var process = Process.Start(start)!;
        process.WaitForExit();
        return process.ExitCode == 0
            ? JsonSerializer.Deserialize<List<Tick>>(File.ReadAllText(Path.Combine(output, "ticks.json")))!
            : throw new InvalidOperationException($"the process with {workers} workers ended with exit code {process.ExitCode}");
    }

    private static int Whole(int workers, string arguments, string output)
    {
        new Thread(EndWithLauncher) { IsBackground = true, Name = "launcher watch" }.Start();
        using var workload = (DeltaProgramWorkload)DeltaProgramWorkload.Make(DeltaProgramWorkload.Name, arguments);
        var input = workload.Fix();
        using var program = workload.Compile(ExecutionShape.SingleProcess(workers), input);
        var ticks = new List<Tick>();
        foreach (var tick in input.Ticks)
        {
            var began = Stopwatch.GetTimestamp();
            foreach (var table in tick.Tables)
            {
                var read = workload.Read(program, tick, table);
                if (table.Rows is { } rows && rows != read)
                {
                    throw new InvalidDataException($"read {read} rows of version {table.Version} of table {table.Table}, whose log says {rows}");
                }
            }

            var ingested = Stopwatch.GetTimestamp();
            program.Step();
            var stepped = Stopwatch.GetTimestamp();
            workload.Write(program, tick, [.. Enumerable.Range(0, workers)], output);
            ticks.Add(new(
                tick.Version, Stopwatch.GetElapsedTime(began, ingested).TotalSeconds, Stopwatch.GetElapsedTime(ingested, stepped).TotalSeconds,
                Stopwatch.GetElapsedTime(stepped).TotalSeconds, Stopwatch.GetElapsedTime(began).TotalSeconds));
        }

        File.WriteAllText(Path.Combine(output, "ticks.json"), JsonSerializer.Serialize(ticks));
        return 0;
    }

    // It has no guard, as a cluster's processes do. Exit deletes its spill files; if that takes too long it is killed, and the next process that spills there deletes them.
    private static void EndWithLauncher()
    {
        using var input = Console.OpenStandardInput();
        while (input.ReadByte() >= 0)
        {
        }

        new Thread(() =>
        {
            Thread.Sleep(TimeSpan.FromSeconds(10));
            Process.GetCurrentProcess().Kill();
        }) { IsBackground = true }.Start();
        Console.Error.WriteLine("tpcdicluster: the launcher is gone");
        Environment.Exit(1);
    }

    private static void Print(Result result)
    {
        foreach (var batch in result.Ticks.GroupBy(t => t.Version[..t.Version.IndexOf('/', StringComparison.Ordinal)]))
        {
            var (read, stepped) = (batch.MaxBy(t => t.Ingest)!, batch.MaxBy(t => t.Step)!);
            Console.WriteLine(
                $"batch {batch.Key}: {batch.Count()} ticks; ingest {batch.Sum(t => t.Ingest):F3} s (longest {read.Ingest:F3} s, {read.Version}), " +
                $"step {batch.Sum(t => t.Step):F3} s (longest {stepped.Step:F3} s, {stepped.Version}), output {batch.Sum(t => t.Output):F3} s");
        }

        Console.WriteLine($"peak RSS by process: {string.Join(" / ", result.PeakRssGiB.Select(p => $"{p:F2}"))} GiB");
        if (result.Written.Count > 0)
        {
            Console.WriteLine("longest write of a view: " + string.Join(", ", result.Written.OrderByDescending(w => w.Value).Take(5).Select(w => $"{w.Key} {w.Value:F2} s")));
        }
    }

    /// <summary>Why the input is not the one that the baseline was made from; null if its row counts are the same.</summary>
    internal static string? OtherInput(TpcdiGate.Baseline gold, ClusterInput input)
    {
        var tables = input.Ticks.SelectMany(t => t.Tables.Select(v => (v.Table, Batch: DeltaProgramWorkload.BatchOf(t), v.Rows))).ToLookup(t => t.Table, StringComparer.Ordinal);
        foreach (var (table, digest) in gold.Inputs)
        {
            var total = 0L;
            for (var batch = 1; batch <= Math.Min(digest.RowsByBatch.Length, input.Ticks.Max(DeltaProgramWorkload.BatchOf)); batch++)
            {
                foreach (var version in tables[table].Where(t => t.Batch == batch))
                {
                    if (version.Rows is not { } rows)
                    {
                        return $"the log of table {table} does not say how many rows came in batch {batch}";
                    }

                    total += rows;
                }

                if (total != digest.RowsByBatch[batch - 1])
                {
                    return $"table {table} has {total} rows in batch {batch}, and {digest.RowsByBatch[batch - 1]} there";
                }
            }
        }

        return null;
    }

    internal static IEnumerable<string> Differences(string nameA, IReadOnlyList<TpcdiGate.BatchDigest> a, string nameB, IReadOnlyList<TpcdiGate.BatchDigest> b)
    {
        if (!a.Select(x => x.Batch).SequenceEqual(b.Select(x => x.Batch)))
        {
            yield return $"{nameA} has {a.Count} batches, {nameB} {b.Count}";
            yield break;
        }

        foreach (var (x, y) in a.Zip(b))
        {
            foreach (var view in x.Views.Keys.Union(y.Views.Keys, StringComparer.Ordinal))
            {
                if (x.Views.GetValueOrDefault(view) is not { } p || y.Views.GetValueOrDefault(view) is not { } q)
                {
                    yield return $"batch {x.Batch}, {view}: only in one of {nameA} and {nameB}";
                    continue;
                }

                // By name: a dictionary that was read from a file has another order than one that was made here.
                var columns = p.Columns.Keys.Union(q.Columns.Keys, StringComparer.Ordinal).Where(c => p.Columns.GetValueOrDefault(c) != q.Columns.GetValueOrDefault(c)).ToList();
                if (p.Rows != q.Rows || p.Hash != q.Hash || ((p.Rows != 0 || p.Hash != TpcdiGate.Hex(0)) && columns.Count != 0)) // one without rows need not say its columns
                {
                    yield return $"batch {x.Batch}, {view}: {nameA} has {p.Rows} rows, {nameB} {q.Rows}; columns that differ: {string.Join(", ", columns)}";
                }
            }
        }
    }
}
