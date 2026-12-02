// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace DbspNet.Benchmarks;

/// <summary>
/// The Nexmark B/ev gate (docs/design-robustness.md, Phase 0; nightly workflow job
/// <c>nexmark-bev</c>). Measures each <c>w1profile</c> query's managed allocation at W=1
/// and compares it with a pinned baseline. Bytes allocated per event at W=1 are
/// deterministic and host-independent (docs/design-row-representation.md §25), so the
/// gate fails on any per-query difference above measurement noise (±0.1 B/ev, ~10^-4 of
/// a typical query), in either direction, and on any change in a query's output summed over every tick.
///
/// <para>Usage: <c>bevgate check|write [baseline.json] [events] [batch] [runs]</c>.
/// <c>check</c> exits 1 on drift; <c>write</c> re-pins the baseline (see
/// docs/benchmarks-bev-gate.md for when that is the right thing to do).</para>
///
/// <para>Unlike <c>w1profile</c>, the gate leaves every optimizer and operator mode at
/// its default, so it measures the configuration that ships. <c>w1profile</c> without
/// lever arguments turns join-column pruning off and pins non-linear narrowing to
/// <c>Never</c>, so its q3/q4/q20 numbers are not comparable with the gate's.</para>
/// </summary>
internal static class BevGate
{
    // Repeated processes on one host agree to within a few KB per query out of ~10^8–10^9
    // bytes (the odd one-off runtime allocation on the measuring thread); the smallest real
    // engine change seen on this instrument moves ~1 B/ev. 0.1 B/ev separates the two.
    private const double DefaultTolerance = 0.1;

    internal const string DefaultBaseline = "src/DbspNet.Benchmarks/Baselines/nexmark-bev.json";

    private static readonly JsonSerializerOptions Json = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping, // "+dirty", not "\u002Bdirty"
    };

    internal sealed record QueryEntry(long Bytes, double BytesPerEvent, long OutputDeltaRows, long OutputNetWeight);

    internal sealed record Baseline(
        int Events, int Batch, int Runs, double? ToleranceBytesPerEvent, string? Runtime, string? Architecture, string? Commit,
        SortedDictionary<string, QueryEntry> Queries);

    public static int Run(string[] args)
    {
        var mode = args.Length > 1 ? args[1] : "check";
        if (mode is not ("check" or "write"))
        {
            Console.Error.WriteLine("usage: bevgate check|write [baseline.json] [events] [batch] [runs]");
            return 2;
        }

        var path = args.Length > 2 ? args[2] : DefaultBaseline;
        // Both modes read the existing baseline: a write keeps its tolerance and parameters.
        Baseline? pinned = null;
        if (File.Exists(path))
        {
            pinned = JsonSerializer.Deserialize<Baseline>(File.ReadAllText(path), Json)
                ?? throw new InvalidDataException($"empty baseline {path}");
        }
        else if (mode == "check")
        {
            Console.Error.WriteLine($"bevgate: no baseline at {Path.GetFullPath(path)}");
            return 2;
        }

        // A check measures with the baseline's parameters, so the two always agree. A write
        // takes them from the command line, then the existing baseline, then the defaults
        // (the documented w1profile run).
        int Arg(int i, int fallback) =>
            args.Length > i && mode == "write" ? int.Parse(args[i], CultureInfo.InvariantCulture) : fallback;
        var events = Arg(3, pinned?.Events ?? 1_000_000);
        var batch = Arg(4, pinned?.Batch ?? 10_000);
        var runs = Arg(5, pinned?.Runs ?? 5);

        Console.WriteLine(
            $"=== Nexmark B/ev gate: {mode} (events={events:N0}, batch={batch:N0}, runs={runs}, " +
            $".NET {Environment.Version}, {System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture}) ===");
        var measured = W1ProfileBenchmark.MeasureAllocations(events, batch, runs, out var eventCount);
        var current = new SortedDictionary<string, QueryEntry>(StringComparer.Ordinal);
        foreach (var a in measured)
        {
            current[a.Id] = new QueryEntry(
                a.TotalBytes, Math.Round(a.TotalBytes / (double)eventCount, 1), a.DeltaRows, a.NetWeight);
        }

        var measuredBaseline = new Baseline(
            events, batch, runs, pinned?.ToleranceBytesPerEvent ?? DefaultTolerance, Environment.Version.ToString(),
            System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture.ToString(), CurrentCommit(path), current);
        if (mode == "write")
        {
            WriteBaseline(path, measuredBaseline);
            return 0;
        }

        // CI uploads this file, so a deliberate change can be re-pinned from the run itself.
        var measuredOut = Environment.GetEnvironmentVariable("BEVGATE_MEASURED_OUT");
        if (!string.IsNullOrEmpty(measuredOut))
        {
            WriteBaseline(measuredOut, measuredBaseline);
        }

        return Compare(pinned!, current, eventCount);
    }

    private static void WriteBaseline(string path, Baseline baseline)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
        File.WriteAllText(path, JsonSerializer.Serialize(baseline, Json) + "\n");
        Console.WriteLine($"Baseline written to {Path.GetFullPath(path)}");
    }

    /// <summary>
    /// The commit the measured binary was built from: <c>HEAD</c>, with <c>+dirty</c> when the
    /// tree has uncommitted changes other than the baseline file itself (the numbers then come
    /// from code that no commit records). On CI, <c>GITHUB_SHA</c>.
    /// </summary>
    private static string? CurrentCommit(string baselinePath)
    {
        var sha = Environment.GetEnvironmentVariable("GITHUB_SHA");
        if (!string.IsNullOrEmpty(sha))
        {
            return sha;
        }

        var head = Git("rev-parse HEAD");
        if (head is null)
        {
            return null;
        }

        var baseline = Path.GetFullPath(baselinePath);
        var top = Git("rev-parse --show-toplevel");
        var dirty = Git("status --porcelain")?
            .Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(line => line.Length > 3 ? line[3..].Trim('"') : line)
            .Any(rel => top is null || !string.Equals(
                Path.GetFullPath(Path.Combine(top, rel)), baseline, StringComparison.Ordinal)) ?? false;
        return dirty ? head + "+dirty" : head;
    }

    internal static string? Git(string arguments)
    {
        try
        {
            using var git = System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo("git", arguments)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            });
            if (git is null)
            {
                return null;
            }

            // TrimEnd only: a porcelain status line starts with a significant space.
            var output = git.StandardOutput.ReadToEnd().TrimEnd();
            git.WaitForExit();
            return git.ExitCode == 0 && output.Length > 0 ? output : null;
        }
        catch (System.ComponentModel.Win32Exception)
        {
            return null;
        }
    }

    private static string ShortCommit(string commit) =>
        commit.EndsWith("+dirty", StringComparison.Ordinal) ? commit[..Math.Min(7, commit.Length)] + "+dirty"
            : commit[..Math.Min(7, commit.Length)];

    private static string Output(QueryEntry? e) =>
        e is null ? "—" : string.Create(CultureInfo.InvariantCulture, $"{e.OutputDeltaRows} / {e.OutputNetWeight}");

    private static int QueryNumber(string id) =>
        id.Length > 1 && int.TryParse(id.AsSpan(1), NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) ? n : int.MaxValue;

    private static int Compare(Baseline pinned, SortedDictionary<string, QueryEntry> current, int eventCount)
    {
        var tolerance = pinned.ToleranceBytesPerEvent ?? DefaultTolerance;
        var failures = 0;
        var summary = new List<string>
        {
            "| Query | baseline B | measured B | Δ B | Δ B/ev | output Δ rows / net (base → now) | Verdict |",
            "|:--|--:|--:|--:|--:|:--|:--|",
        };

        foreach (var id in pinned.Queries.Keys.Union(current.Keys).OrderBy(QueryNumber).ThenBy(id => id, StringComparer.Ordinal))
        {
            pinned.Queries.TryGetValue(id, out var b);
            current.TryGetValue(id, out var c);
            string verdict;
            if (b is null || c is null)
            {
                verdict = b is null ? "NEW (not in baseline)" : "MISSING (not measured)";
                failures++;
            }
            else if (b.OutputDeltaRows != c.OutputDeltaRows || b.OutputNetWeight != c.OutputNetWeight)
            {
                verdict = "OUTPUT CHANGED";
                failures++;
            }
            else if (Math.Abs(c.Bytes - b.Bytes) / (double)eventCount > tolerance)
            {
                verdict = "DRIFT";
                failures++;
            }
            else
            {
                verdict = "ok";
            }

            var delta = b is not null && c is not null ? c.Bytes - b.Bytes : 0;
            summary.Add(
                $"| {id} | {b?.Bytes.ToString("N0", CultureInfo.InvariantCulture) ?? "—"} | " +
                $"{c?.Bytes.ToString("N0", CultureInfo.InvariantCulture) ?? "—"} | {delta:+#,0;-#,0;0} | " +
                $"{delta / (double)eventCount:+0.000;-0.000;0} | {Output(b)} → {Output(c)} | {verdict} |");
            if (verdict != "ok")
            {
                Console.WriteLine(
                    $"::error title=Nexmark B/ev drift::{id}: {verdict} — baseline {b?.Bytes:N0} B, " +
                    $"measured {c?.Bytes:N0} B ({delta / (double)eventCount:+0.000;-0.000;0} B/ev, tolerance {tolerance} B/ev). " +
                    "If intended, re-baseline (docs/benchmarks-bev-gate.md).");
            }
        }

        summary.Insert(0, $"### Nexmark B/ev gate: {(failures == 0 ? "pass" : $"{failures} query(ies) drifted")}");
        summary.Insert(1, "");
        summary.Insert(2,
            $"Baseline: .NET {pinned.Runtime ?? "?"} {pinned.Architecture ?? "?"}" +
            $"{(pinned.Commit is null ? "" : $" @ {ShortCommit(pinned.Commit)}")}; " +
            $"measured: .NET {Environment.Version} {System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture}. " +
            $"Tolerance ±{tolerance} B/ev; output (delta rows and net weight over all ticks) must match exactly.");
        summary.Insert(3, "");
        var text = string.Join('\n', summary) + "\n";
        Console.WriteLine();
        Console.WriteLine(text);
        var stepSummary = Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY");
        if (!string.IsNullOrEmpty(stepSummary))
        {
            File.AppendAllText(stepSummary, text);
        }

        return failures == 0 ? 0 : 1;
    }
}
