// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.IO.Compression;
using System.Text;
using DbspNet.Core.Configuration;
using Xunit.Abstractions;

namespace DbspNet.Tests.EndToEnd.SqlLogicTest;

/// <summary>
/// The sqllogictest gate (docs/design-robustness.md, Phase 1 item 3; docs/ci.md). Every query of a
/// corpus file runs incrementally on the engine (<see cref="SltRunner"/>) and passes, is skipped for a
/// documented reason (<see cref="SltClasses"/>), or fails.
/// <para>
/// <b>PR slice</b> (<see cref="PrSlice_MatchesTheBaseline"/>): the vendored files in <c>corpus/</c>
/// (scripts/sqllogictest/slice.py). Every query that does not pass, and why, is listed in
/// <c>baseline.txt</c>; the run must match it exactly, so a query that passed and now fails or is
/// skipped fails the gate, and so does one that now passes (the baseline moves only deliberately: copy
/// the file the failure names over <c>baseline.txt</c> and review the diff).
/// </para>
/// <para>
/// <b>Nightly</b> (<see cref="Nightly_HasNoUnexplainedFailure"/>, with <c>DBSPNET_SLT_CORPUS</c>):
/// select4 and select5 whole, and the day's rotation of the full corpus (or <c>DBSPNET_SLT_FILES</c>). It
/// fails on any failure no class explains; each names its file, line and SQL and the setting that
/// replays it.
/// </para>
/// </summary>
public sealed class SltGateTests(ITestOutputHelper output)
{
    /// <summary>Files the nightly rotation runs each day, after its fixed files.</summary>
    internal const int FilesPerNight = 20;

    /// <summary>The nightly stops starting files after this long (the rotation's tail waits a day).</summary>
    private static readonly TimeSpan NightlyBudget = TimeSpan.FromMinutes(20);

    /// <summary>Files the nightly runs every night: the PR slice cuts select4, and leaves select5 out.</summary>
    internal static readonly string[] NightlyFixed = ["select4.test", "select5.test"];

    private static string Here => Path.Combine(RepoRoot(), "tests", "DbspNet.Tests", "EndToEnd", "SqlLogicTest");

    [Fact]
    public void PrSlice_MatchesTheBaseline()
    {
        var corpus = Path.Combine(Here, "corpus");
        var files = System.IO.Directory.EnumerateFiles(corpus, "*.test.gz", SearchOption.AllDirectories)
            .Select(f => Path.GetRelativePath(corpus, f).Replace('\\', '/')[..^".gz".Length])
            .Order(StringComparer.Ordinal)
            .ToList();
        Assert.NotEmpty(files);

        var results = RunFiles(files, name =>
        {
            using var gz = new GZipStream(File.OpenRead(Path.Combine(corpus, name + ".gz")), CompressionMode.Decompress);
            using var reader = new StreamReader(gz, Encoding.UTF8);
            return reader.ReadToEnd();
        }, deadline: null);
        output.WriteLine(Summary(results));

        var actual = BaselineLines(results);
        var expected = File.ReadAllLines(Path.Combine(Here, "baseline.txt"))
            .Where(l => l.Length > 0 && !l.StartsWith('#'))
            .ToList();
        if (actual.SequenceEqual(expected, StringComparer.Ordinal))
        {
            return;
        }

        var written = Path.Combine(Path.GetTempPath(), "dbspnet-slt-baseline.txt");
        File.WriteAllLines(written, [.. BaselineHeader, .. actual]);
        var gone = new HashSet<string>(actual, StringComparer.Ordinal);
        var known = new HashSet<string>(expected, StringComparer.Ordinal);
        var sb = new StringBuilder("The PR slice does not match tests/DbspNet.Tests/EndToEnd/SqlLogicTest/baseline.txt.\n");
        foreach (var line in actual.Where(l => !known.Contains(l)))
        {
            sb.Append("  new:  ").Append(line).Append('\n');
            sb.Append(Explain(results, line));
        }

        foreach (var line in expected.Where(l => !gone.Contains(l)))
        {
            sb.Append("  gone: ").Append(line).Append(" (passes now, or its reason changed)\n");
        }

        sb.Append("This run's baseline is ").Append(written)
            .Append("; if every change is deliberate (a fix, a new class), copy it over baseline.txt.");
        Assert.Fail(sb.ToString());
    }

    [Fact]
    public void Nightly_HasNoUnexplainedFailure()
    {
        var settings = DbspNetSettings.Current;
        if (settings.SltCorpus is not { } corpus)
        {
            return; // the nightly job sets DBSPNET_SLT_CORPUS; PR CI runs the slice
        }

        var files = settings.SltFiles?.ToList() ?? [.. NightlyFixed, .. Rotation(AllFiles(corpus), DateTime.UtcNow)];
        output.WriteLine($"sqllogictest nightly: {files.Count} files from {corpus}");
        // A replay (DBSPNET_SLT_FILES) runs every file it names; the rotation stops starting files at the budget.
        var deadline = settings.SltFiles is null ? DateTime.UtcNow + NightlyBudget : (DateTime?)null;
        var results = RunFiles(files, name => File.ReadAllText(Path.Combine(corpus, name)), deadline);
        output.WriteLine(Summary(results));

        var sb = new StringBuilder();
        foreach (var r in results.Where(r => r.Result is not null))
        {
            foreach (var o in r.Result!.Statements.Concat(r.Result.Queries).Where(o => o.Status == SltStatus.Fail))
            {
                sb.Append(CultureInfo.InvariantCulture, $"{r.File}:{o.Line}: {o.Detail}\n");
                if (Record(r.Text, o.Line) is { } sql)
                {
                    sb.Append("  ").Append(sql.Replace("\n", "\n  ", StringComparison.Ordinal)).Append('\n');
                }

                sb.Append(CultureInfo.InvariantCulture,
                    $"  replay: DBSPNET_SLT_CORPUS={corpus} DBSPNET_SLT_FILES={r.File} dotnet test tests/DbspNet.Tests -c Release --filter \"FullyQualifiedName~SltGateTests.Nightly\"\n");
            }
        }

        Assert.True(sb.Length == 0, "sqllogictest failures no class explains:\n" + sb);
    }

    [Fact]
    public void EveryClass_PointsAtAWrittenReason()
    {
        var skipped = File.ReadAllText(Path.Combine(RepoRoot(), "docs", "skipped.md"));
        foreach (var c in SltClasses.All)
        {
            Assert.False(string.IsNullOrWhiteSpace(c.Reference), c.Name);
            if (c.SkippedAnchor is not null)
            {
                Assert.StartsWith("docs/skipped.md", c.Reference, StringComparison.Ordinal);
                Assert.True(skipped.Contains(c.SkippedAnchor, StringComparison.Ordinal), $"{c.Name}: docs/skipped.md has no '{c.SkippedAnchor}'");
            }
            else
            {
                Assert.StartsWith("dialect:", c.Reference, StringComparison.Ordinal);
            }
        }

        var names = SltClasses.All.Select(c => c.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var line in File.ReadAllLines(Path.Combine(Here, "baseline.txt")).Where(l => l.Length > 0 && !l.StartsWith('#')))
        {
            Assert.Contains(line.Split(' ')[1], names);
        }
    }

    [Fact]
    public void Rotation_CoversTheCorpus_AndMovesDaily()
    {
        var all = Enumerable.Range(0, 95).Select(i => $"f{i:D3}.test").ToList();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var day = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        for (var d = 0; d < 5; d++)
        {
            var today = Rotation(all, day.AddDays(d));
            Assert.Equal(FilesPerNight, today.Count);
            seen.UnionWith(today);
        }

        Assert.Equal(all.Count, seen.Count);
        Assert.NotEqual(Rotation(all, day), Rotation(all, day.AddDays(1)));
    }

    // ---------------------------------------------------------------- running

    private sealed record FileRun(string File, string Text, SltFileResult? Result, TimeSpan Elapsed);

    private static List<FileRun> RunFiles(List<string> files, Func<string, string> read, DateTime? deadline)
    {
        // Dedicated threads, not the thread pool: the slice runs for half a minute or more beside the rest of
        // the suite, and holding pool threads that long starves tests that wait on pool work with a timeout
        // (ParallelSnapshotConcurrencyTests' rendezvous failed so under forced-critical on #29).
        var runs = new ConcurrentDictionary<string, FileRun>(StringComparer.Ordinal);
        var queue = new ConcurrentQueue<string>(files);
        var errors = new ConcurrentQueue<Exception>();
        var threads = Enumerable.Range(0, Math.Max(1, Math.Min(files.Count, Environment.ProcessorCount / 2))).Select(_ => new Thread(() =>
        {
            while (queue.TryDequeue(out var name))
            {
                try
                {
                    var text = read(name);
                    if (deadline is { } d && DateTime.UtcNow > d)
                    {
                        runs[name] = new FileRun(name, text, null, TimeSpan.Zero);
                        continue;
                    }

                    var sw = Stopwatch.StartNew();
                    var result = SltRunner.Run(SltFile.Parse(name, text));
                    runs[name] = new FileRun(name, text, result, sw.Elapsed);
                }
                catch (Exception ex)
                {
                    errors.Enqueue(ex);
                }
            }
        }, maxStackSize: 16 * 1024 * 1024) { IsBackground = true, Name = "slt-file" }).ToList();
        threads.ForEach(t => t.Start());
        threads.ForEach(t => t.Join());
        if (!errors.IsEmpty)
        {
            throw new AggregateException(errors);
        }

        return [.. files.Select(f => runs[f])];
    }

    /// <summary>Every corpus file but <c>evidence/</c> (SQLite's language-feature files: triggers, REINDEX and the like) and the fixed nightly files, sorted.</summary>
    internal static List<string> AllFiles(string corpus) =>
        System.IO.Directory.EnumerateFiles(corpus, "*.test", SearchOption.AllDirectories)
            .Select(f => Path.GetRelativePath(corpus, f).Replace('\\', '/'))
            .Where(f => !f.StartsWith("evidence/", StringComparison.Ordinal) && !NightlyFixed.Contains(f))
            .Order(StringComparer.Ordinal)
            .ToList();

    /// <summary>The day's <see cref="FilesPerNight"/> files: consecutive runs of the sorted list, by UTC day.</summary>
    internal static List<string> Rotation(IReadOnlyList<string> all, DateTime utc)
    {
        if (all.Count == 0)
        {
            return [];
        }

        var days = (long)(utc.Date - DateTime.UnixEpoch).TotalDays;
        var start = (int)(days * FilesPerNight % all.Count);
        return [.. Enumerable.Range(0, Math.Min(FilesPerNight, all.Count)).Select(i => all[(start + i) % all.Count])];
    }

    // ---------------------------------------------------------------- reporting

    private static readonly string[] BaselineHeader =
    [
        "# Every PR-slice record the engine does not pass, as file:line class (docs/design-robustness.md, Phase 1",
        "# item 3). Classes are in SltClasses.cs; records the file's own skipif/onlyif excludes are not listed.",
        "# The gate must match this exactly. Regenerate it only deliberately: SltGateTests writes this run's copy",
        "# to $TMPDIR/dbspnet-slt-baseline.txt on a mismatch.",
    ];

    private static List<string> BaselineLines(List<FileRun> runs)
    {
        var lines = new List<string>();
        foreach (var r in runs)
        {
            foreach (var o in r.Result!.Statements.Concat(r.Result.Queries).OrderBy(o => o.Line))
            {
                if (o.Status == SltStatus.Pass || o.Class == SltClasses.Condition)
                {
                    continue;
                }

                lines.Add($"{r.File}:{o.Line.ToString(CultureInfo.InvariantCulture)} {(o.Status == SltStatus.Skip ? o.Class : "FAIL")}");
            }
        }

        return lines;
    }

    private static string Explain(List<FileRun> runs, string baselineLine)
    {
        var at = baselineLine.Split(' ')[0];
        var colon = at.LastIndexOf(':');
        var run = runs.First(r => r.File == at[..colon]);
        var line = int.Parse(at[(colon + 1)..], CultureInfo.InvariantCulture);
        var o = run.Result!.Statements.Concat(run.Result.Queries).First(x => x.Line == line);
        var sql = Record(run.Text, line) ?? "";
        return $"        {o.Detail.Replace("\n", "\n        ", StringComparison.Ordinal)}\n        {sql.Replace("\n", "\n        ", StringComparison.Ordinal)}\n";
    }

    /// <summary>The record at <paramref name="line"/> (1-based), up to its expected results.</summary>
    private static string? Record(string text, int line)
    {
        var lines = text.Split('\n');
        if (line < 1 || line > lines.Length)
        {
            return null;
        }

        return string.Join("\n", lines.Skip(line - 1).TakeWhile(l => l.Trim().Length > 0 && l != "----"));
    }

    /// <summary>Pass / skip / fail per directory and in total, and each class's count.</summary>
    internal static string Summary(IReadOnlyList<(string File, SltFileResult Result)> results)
    {
        var sb = new StringBuilder();
        sb.Append("| corpus | queries | pass | skip (condition) | skip (classified) | fail | pass rate (of run) |\n|---|---:|---:|---:|---:|---:|---:|\n");
        var groups = results.GroupBy(r => CorpusDirectory(r.File)).Append(results.GroupBy(_ => "total").Single());
        foreach (var g in groups)
        {
            var q = g.SelectMany(r => r.Result.Queries).ToList();
            var cond = q.Count(o => o.Class == SltClasses.Condition);
            var pass = q.Count(o => o.Status == SltStatus.Pass);
            var fail = q.Count(o => o.Status == SltStatus.Fail);
            var skip = q.Count - pass - fail - cond;
            var run = q.Count - cond;
            sb.Append(CultureInfo.InvariantCulture,
                $"| {g.Key} | {q.Count} | {pass} | {cond} | {skip} | {fail} | {(run == 0 ? 0 : 100.0 * pass / run):F1}% |\n");
        }

        sb.Append("\nclasses:\n");
        foreach (var c in results.SelectMany(r => r.Result.Queries.Concat(r.Result.Statements)).Where(o => o.Class is not null)
                     .GroupBy(o => o.Class!).OrderByDescending(g => g.Count()))
        {
            sb.Append(CultureInfo.InvariantCulture, $"  {c.Key}: {c.Count()}\n");
        }

        return sb.ToString();
    }

    private static string Summary(List<FileRun> runs)
    {
        var done = runs.Where(r => r.Result is not null).Select(r => (r.File, r.Result!)).ToList();
        var sb = new StringBuilder(Summary(done));
        foreach (var r in runs)
        {
            if (r.Result is null)
            {
                sb.Append(CultureInfo.InvariantCulture, $"  {r.File}: not reached (budget)\n");
            }
            else
            {
                sb.Append(CultureInfo.InvariantCulture,
                    $"  {r.File}: pass {r.Result.Count(SltStatus.Pass)} skip {r.Result.Count(SltStatus.Skip)} fail {r.Result.Count(SltStatus.Fail)} in {r.Elapsed.TotalSeconds:F1}s\n");
            }
        }

        return sb.ToString();
    }

    /// <summary>A file's corpus directory: <c>select</c> for select1–5, else its path to the last level
    /// that is not a table size (<c>index/between</c>, <c>random/expr</c>).</summary>
    private static string CorpusDirectory(string file)
    {
        var parts = file.Split('/');
        if (parts.Length == 1)
        {
            return parts[0].StartsWith("select", StringComparison.Ordinal) ? "select" : parts[0];
        }

        return string.Join('/', parts[..^1].Where(p => !p.All(char.IsDigit)));
    }

    internal static string RepoRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "global.json")) && System.IO.Directory.Exists(Path.Combine(dir.FullName, "docs")))
            {
                return dir.FullName;
            }
        }

        throw new DirectoryNotFoundException("repository root (global.json) not found above " + AppContext.BaseDirectory);
    }
}
