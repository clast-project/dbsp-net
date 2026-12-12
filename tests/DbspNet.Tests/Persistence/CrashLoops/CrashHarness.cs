// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using DbspNet.Persistence;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>One configuration of the crash loops: the engine, the layout, the durability policy and
/// whether the bounded-memory settings force every run and every in-step delta to spill.</summary>
/// <param name="RestartWorkers">Parallel only: the worker counts a restart picks from (a re-shard when
/// it differs from the last); empty: the same W every time.</param>
/// <param name="Managed">Managed traces (<c>DBSPNET_TRACE_BLOCKS=off</c>): in the run layout their
/// checkpoint chains grow delta by delta and a background compaction merges them; blocked traces
/// (the default) write their own in-memory runs instead and never compact.</param>
/// <param name="Delta">Delta sources and Delta sinks (<see cref="CrashDelta"/>): the final sinks must
/// equal the uninterrupted run's, the changelog row for row with its batch ids.</param>
internal sealed record CrashConfig(
    string Name,
    bool Wal = false,
    int Workers = 1,
    bool Runs = true,
    bool Journal = false,
    int? SnapshotEvery = null,
    bool Forced = false,
    int[]? RestartWorkers = null,
    bool Managed = false,
    bool Delta = false)
{
    public override string ToString() => Name;

    /// <summary>The child's DBSPNET_* environment: nothing inherited, so a suite run under other
    /// settings (the forced nightly) runs these loops as configured.</summary>
    public Dictionary<string, string> Environment(string spill)
    {
        var env = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["DBSPNET_STATE_LAYOUT"] = Runs ? "runs" : "stream",
            ["DBSPNET_BLOCK_SPILL_DIR"] = spill,
        };
        if (Managed)
        {
            env["DBSPNET_TRACE_BLOCKS"] = "off";
        }

        if (Forced)
        {
            // The forced bounded-memory suite's settings (.github/workflows/nightly.yml).
            env["DBSPNET_RUN_SPAN_BLOCK_BYTES"] = "8192";
            env["DBSPNET_RUN_SPAN_BLOCK_ENTRIES"] = "16";
            env["DBSPNET_SPILL"] = "on";
            env["DBSPNET_SPILL_MIN_MIB"] = "0";
            env["DBSPNET_BLOCK_CACHE_MIB"] = "1";
            env["DBSPNET_STEP_SPILL_FORCED_CHUNK"] = "2";
            env["DBSPNET_STEP_SPILL_ROWS"] = "0";
        }

        return env;
    }
}

/// <summary>One child process's run: its exit, and its protocol lines (<see cref="CrashChild"/>).</summary>
internal sealed record Launch(int ExitCode, IReadOnlyList<string> Lines, string Stderr, TimeSpan Elapsed, bool KilledByParent)
{
    /// <summary>Died of SIGKILL (exit status 128 + 9).</summary>
    public bool Killed => ExitCode == 137;

    public long? Restored => Ticks("restored ").Cast<long?>().FirstOrDefault();

    /// <summary>In-process recoveries from a step fault (<see cref="CrashSpec.StepFaultTick"/>).</summary>
    public IEnumerable<long> Recovered => Ticks("recovered ");

    public IEnumerable<long> Committed => Ticks("committed ");

    public IEnumerable<long> Drained => Ticks("drained ");

    public string? Fault => Lines.FirstOrDefault(l => l.StartsWith("fault ", StringComparison.Ordinal));

    public IEnumerable<string> Errors => Lines.Where(l => l.StartsWith("error ", StringComparison.Ordinal));

    public IEnumerable<string> Verifies => Lines.Where(l => l.StartsWith("verify ", StringComparison.Ordinal));

    public bool Done => Lines.Contains("done");

    public Dictionary<string, long> Counts => Lines
        .Where(l => l.StartsWith("count ", StringComparison.Ordinal))
        .Select(l => l.Split(' '))
        .ToDictionary(p => p[1], p => long.Parse(p[2], CultureInfo.InvariantCulture), StringComparer.Ordinal);

    private IEnumerable<long> Ticks(string prefix) => Lines
        .Where(l => l.StartsWith(prefix, StringComparison.Ordinal))
        .Select(l => long.Parse(l[prefix.Length..], CultureInfo.InvariantCulture));
}

/// <summary>
/// The parent side of the real-process crash loops (docs/design-robustness.md, Phase 2): one store
/// on disk, and the child processes that run over it one after another, each killed, failed or let
/// finish as the test plans. <see cref="Check"/> holds every launch to the recovery contract; the
/// final views must equal <see cref="CrashWorkload.OracleAsync"/>.
/// </summary>
internal sealed class CrashHarness : IDisposable
{
    private static readonly ConcurrentDictionary<(int, int), Task<string>> Oracles = new();

    private readonly StringBuilder _log = new();
    private int _launches;
    private long _committed;
    private long _reached;

    /// <param name="under">The directory to work in (a small volume); null: the temp directory.</param>
    public CrashHarness(CrashConfig config, int seed, int batches = 12, string? under = null)
    {
        Config = config;
        Seed = seed;
        Batches = batches;
        Root = Path.Combine(under ?? Path.GetTempPath(), "dbspnet-crash-" + Guid.NewGuid().ToString("N")[..12]);
        Directory.CreateDirectory(Root);
        Directory.CreateDirectory(Spill);
    }

    public CrashConfig Config { get; }

    public int Seed { get; }

    public int Batches { get; }

    public string Root { get; }

    public string Store => Path.Combine(Root, "store");

    public string WalDir => Path.Combine(Root, "wal");

    public string Spill => Path.Combine(Root, "spill");

    private string DumpPath => Path.Combine(Root, "views.txt");

    public string DeltaDir => Path.Combine(Root, "delta");

    private bool _sourcesWritten;

    /// <summary>Every launch's spec and output so far: a failure message's replay recipe.</summary>
    /// <remarks>The seed prints as its unsigned bit pattern: <c>DBSPNET_RANDOM_SEED</c> takes no
    /// negative value, and casts that one back to the same seed.</remarks>
    public string Log => $"config {Config.Name}, seed {unchecked((uint)Seed)}, {Batches} batches\n{_log}";

    /// <summary>The last committed tick seen, and the furthest tick any launch reached.</summary>
    public (long Committed, long Reached) Progress => (_committed, _reached);

    public static Task<string> OracleAsync(int seed, int batches) =>
        Oracles.GetOrAdd((seed, batches), k => CrashWorkload.OracleAsync(k.Item1, k.Item2));

    /// <summary>A spec for this harness's store, with <paramref name="with"/> applied.</summary>
    public CrashSpec Spec(Func<CrashSpec, CrashSpec>? with = null, int? workers = null)
    {
        var spec = new CrashSpec
        {
            Seed = Seed,
            Batches = Batches,
            Wal = Config.Wal,
            Workers = workers ?? Config.Workers,
            Journal = Config.Journal,
            SnapshotEvery = Config.SnapshotEvery,
            Store = Store,
            WalDir = Config.Wal ? WalDir : string.Empty,
            Spill = Spill,
            Delta = Config.Delta,
            DeltaDir = Config.Delta ? DeltaDir : string.Empty,
            Dump = DumpPath,
        };
        return with is null ? spec : with(spec);
    }

    /// <summary>Run one child to its end (or until <paramref name="killAfter"/>, when the parent sends
    /// SIGKILL), then hold it to the recovery contract.</summary>
    public async Task<Launch> RunAsync(CrashSpec spec, TimeSpan? killAfter = null)
    {
        if (Config.Delta && !_sourcesWritten)
        {
            await CrashDelta.WriteSourcesAsync(DeltaDir, Seed, Batches);
            _sourcesWritten = true;
        }

        var n = ++_launches;
        var specPath = Path.Combine(Root, $"spec-{n}.json");
        await File.WriteAllTextAsync(specPath, JsonSerializer.Serialize(spec));
        _log.Append(CultureInfo.InvariantCulture, $"launch {n}: {Describe(spec)}{(killAfter is { } k ? $", parent kills after {k.TotalMilliseconds:F0} ms" : string.Empty)}\n");

        var psi = new ProcessStartInfo(DotnetHost)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add(typeof(CrashHarness).Assembly.Location);
        psi.ArgumentList.Add("crash-child");
        psi.ArgumentList.Add(specPath);
        foreach (var key in psi.Environment.Keys.Where(k => k.StartsWith("DBSPNET_", StringComparison.Ordinal)).ToList())
        {
            psi.Environment.Remove(key);
        }

        foreach (var (key, value) in Config.Environment(Spill))
        {
            psi.Environment[key] = value;
        }

        var sw = Stopwatch.StartNew();
        using var process = Process.Start(psi) ?? throw new InvalidOperationException("could not start a crash-loop child");
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        var killedByParent = false;
        using (var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3)))
        {
            if (killAfter is { } delay)
            {
                var exited = process.WaitForExitAsync(timeout.Token);
                if (await Task.WhenAny(exited, Task.Delay(delay)) != exited)
                {
                    try
                    {
                        process.Kill(); // SIGKILL
                        killedByParent = true;
                    }
                    catch (InvalidOperationException) when (process.HasExited)
                    {
                        // It finished on its own as the timer fired: an ordinary exit, checked as one.
                    }
                }
            }

            try
            {
                await process.WaitForExitAsync(timeout.Token);
            }
            catch (OperationCanceledException)
            {
                process.Kill(entireProcessTree: true);
                throw new TimeoutException($"a crash-loop child ran for 3 minutes\n{Log}");
            }
        }

        var launch = new Launch(
            process.ExitCode,
            (await stdout).Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries),
            await stderr,
            sw.Elapsed,
            killedByParent);
        _log.Append(CultureInfo.InvariantCulture, $"  exit {launch.ExitCode} after {launch.Elapsed.TotalMilliseconds:F0} ms: {string.Join(" | ", launch.Lines.Where(l => !l.StartsWith("count ", StringComparison.Ordinal) && !l.StartsWith("drained ", StringComparison.Ordinal)))}\n");
        if (launch.Stderr.Length > 0 && !launch.Killed)
        {
            _log.Append("  stderr: ").Append(launch.Stderr.Length > 4000 ? launch.Stderr[..4000] : launch.Stderr).Append('\n');
        }

        Check(launch);
        return launch;
    }

    /// <summary>
    /// The recovery contract for one launch.
    /// <list type="bullet">
    /// <item>It restored to a commit: no earlier than the last commit any launch reported (a commit
    /// that returned is durable against a process crash), no later than the furthest tick any launch
    /// drained, and at a batch boundary (the child checks that).</item>
    /// <item>Every in-process recovery from a step fault held to the same bounds as a restore, at
    /// the moment it ran (commits after it are counted after it).</item>
    /// <item>It ended as its fault allows: done; a SIGKILL only with a planned kill; a failed batch
    /// only under an injected full disk; never an error no fault explains.</item>
    /// <item>Every verify it ran after a failure found the store intact.</item>
    /// </list>
    /// </summary>
    private void Check(Launch launch)
    {
        if (launch.Restored is { } restored)
        {
            if (restored < _committed)
            {
                Fail($"restored to tick {restored}, but tick {_committed} had been committed");
            }

            if (restored > Math.Max(_reached, _committed))
            {
                Fail($"restored to tick {restored}, but no launch drained past tick {_reached}");
            }

            _reached = Math.Max(_reached, restored);
        }

        // In protocol order: a recovery is checked against the commits and drains before it.
        foreach (var line in launch.Lines)
        {
            var space = line.IndexOf(' ', StringComparison.Ordinal);
            if (space < 0 || !long.TryParse(line.AsSpan(space + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var t))
            {
                continue;
            }

            switch (line[..space])
            {
                case "committed":
                    _committed = Math.Max(_committed, t);
                    break;
                case "drained":
                    _reached = Math.Max(_reached, t);
                    break;
                case "recovered":
                    if (t < _committed)
                    {
                        Fail($"recovered in process to tick {t}, but tick {_committed} had been committed");
                    }

                    if (t > Math.Max(_reached, _committed))
                    {
                        Fail($"recovered in process to tick {t}, but no launch drained past tick {_reached}");
                    }

                    break;
            }
        }

        foreach (var v in launch.Verifies.Where(v => !v.StartsWith("verify ok", StringComparison.Ordinal)))
        {
            Fail($"the store did not verify after a failure: {v}");
        }

        var expectedKill = launch.KilledByParent || (launch.Fault?.StartsWith("fault kill ", StringComparison.Ordinal) ?? false);
        switch (launch.ExitCode)
        {
            case CrashChild.ExitDone:
                if (!launch.Done && !launch.Lines.Any(l => l.StartsWith("restored ", StringComparison.Ordinal)))
                {
                    Fail("exited 0 without restoring");
                }

                break;
            case 137 when expectedKill:
                break;
            case CrashChild.ExitFaultedBatch when launch.Fault?.StartsWith("fault full ", StringComparison.Ordinal) ?? false:
                break;
            default:
                Fail($"exit {launch.ExitCode}: {string.Join(" | ", launch.Errors)}");
                break;
        }
    }

    /// <summary>Run a last child with no fault, then <see cref="CheckFinishedAsync"/>.</summary>
    public async Task FinishAsync(int? workers = null)
    {
        var last = await RunAsync(Spec(workers: workers));
        if (!last.Done)
        {
            Fail("the final run did not finish");
        }

        await CheckFinishedAsync();
    }

    /// <summary>A launch finished the stream: its views must equal the oracle's, the store must
    /// verify, and no dead child's spill directory may be left behind.</summary>
    public async Task CheckFinishedAsync()
    {
        var expected = await OracleAsync(Seed, Batches);
        var actual = await File.ReadAllTextAsync(DumpPath);
        if (expected != actual)
        {
            Fail("the finished views differ from the uninterrupted run\n" + LineDiff(expected, actual));
        }

        // Exactly-once at the sinks: each Delta sink as the uninterrupted run left it; the changelog
        // row for row, batch ids included, so a change written twice or never shows.
        if (Config.Delta)
        {
            var sinks = await CrashDelta.DumpSinksAsync(DeltaDir);
            var oracle = await CrashDelta.OracleAsync(DeltaDir, Seed, Batches);
            if (oracle != sinks)
            {
                Fail("the finished Delta sinks differ from the uninterrupted run's\n" + LineDiff(oracle, sinks));
            }
        }

        // A WAL configuration keeps two stores, the snapshots and the WAL; both must verify.
        foreach (var store in Config.Wal ? [Store, WalDir] : new[] { Store })
        {
            if (Directory.Exists(store))
            {
                var report = await CheckpointVerifier.VerifyAsync(store);
                if (report.Problems.Count > 0)
                {
                    Fail($"the finished store {Path.GetFileName(store)} does not verify: " + string.Join("; ", report.Problems));
                }
            }
        }

        // Each child sweeps its dead predecessors' spill directories at its first spill and removes
        // its own at a clean exit; with spilling on, none may be left.
        if (Config.Forced && Directory.EnumerateDirectories(Spill).ToList() is { Count: > 0 } left)
        {
            Fail("spill directories left behind: " + string.Join(", ", left.Select(Path.GetFileName)));
        }
    }

    /// <summary>A fresh store (and spill directory), as before the first launch.</summary>
    public void Reset()
    {
        foreach (var dir in new[] { Store, WalDir, Spill, CrashDelta.SinkRoot(DeltaDir) })
        {
            if (Directory.Exists(dir))
            {
                Directory.Delete(dir, recursive: true);
            }
        }

        Directory.CreateDirectory(Spill);
        _committed = 0;
        _reached = 0;
    }

    /// <summary>Oracle self-tests only: forget every commit and drained tick seen, keeping the files,
    /// as if another session had written the store.</summary>
    public void ForgetProgressForTest()
    {
        _committed = 0;
        _reached = 0;
    }

    /// <summary>Add a line to <see cref="Log"/>.</summary>
    public void Note(string line) => _log.Append(line).Append('\n');

    public void Fail(string message) => throw new CrashLoopException($"{message}\n{Log}");

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(Store))
            {
                CrashChild.SetWritable(Store, true);
            }

            Directory.Delete(Root, recursive: true);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
        }
    }

    private static string Describe(CrashSpec s) =>
        string.Create(CultureInfo.InvariantCulture, $"W={s.Workers}, {s.Fault}") +
        (s.Fault switch
        {
            CrashFault.Kill or CrashFault.Full => string.Create(CultureInfo.InvariantCulture, $" at {s.Category?.ToString() ?? "any"} mutation {s.At}"),
            CrashFault.Slow => string.Create(CultureInfo.InvariantCulture, $" {s.SlowMs} ms per sync"),
            CrashFault.ReadOnly => string.Create(CultureInfo.InvariantCulture, $" before committing batch {s.ReadOnlyBatch}"),
            CrashFault.RealFull => " (a small volume, filled)",
            _ => string.Empty,
        }) +
        (s.StepFaultTick >= 0 ? string.Create(CultureInfo.InvariantCulture, $", step fault at tick {s.StepFaultTick} op {s.StepFaultOp}") : string.Empty) +
        (s.StopAfter >= 0 ? string.Create(CultureInfo.InvariantCulture, $", stop after batch {s.StopAfter}") : string.Empty) +
        (s.SkipRestore ? ", skip restore" : string.Empty);

    private static string LineDiff(string expected, string actual)
    {
        var e = expected.Split('\n').ToHashSet(StringComparer.Ordinal);
        var a = actual.Split('\n').ToHashSet(StringComparer.Ordinal);
        return string.Join('\n', e.Except(a).Take(8).Select(l => "  - " + l).Concat(a.Except(e).Take(8).Select(l => "  + " + l)));
    }

    /// <summary>The dotnet host to run the test assembly with: the one running this test.</summary>
    private static string DotnetHost =>
        System.Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } host ? host
        : System.Environment.ProcessPath is { } p && Path.GetFileNameWithoutExtension(p) == "dotnet" ? p
        : "dotnet";
}

/// <summary>A broken recovery contract, with the loop's replay recipe.</summary>
internal sealed class CrashLoopException(string message) : Exception(message);

/// <summary>
/// A small real volume for the full-disk test, made without root where the platform allows: a disk
/// image on macOS (<c>hdiutil</c>), a tmpfs on Linux when <c>sudo -n</c> works (as on the GitHub
/// runners). Null where neither does.
/// </summary>
internal sealed class SmallVolume : IDisposable
{
    private readonly string _image;

    private SmallVolume(string mount, string image)
    {
        Mount = mount;
        _image = image;
    }

    public string Mount { get; }

    public static SmallVolume? TryCreate(int mib, out string why)
    {
        var dir = Path.Combine(Path.GetTempPath(), "dbspnet-vol-" + Guid.NewGuid().ToString("N")[..12]);
        Directory.CreateDirectory(dir);
        var mount = Path.Combine(dir, "mnt");
        Directory.CreateDirectory(mount);
        if (OperatingSystem.IsMacOS())
        {
            var image = Path.Combine(dir, "vol.dmg");
            if (Run("hdiutil", out why, "create", "-size", $"{mib}m", "-fs", "HFS+", "-volname", "dbspnetcrash", "-o", image)
                && Run("hdiutil", out why, "attach", "-nobrowse", "-mountpoint", mount, image))
            {
                return new SmallVolume(mount, image);
            }
        }
        else if (OperatingSystem.IsLinux())
        {
            if (Run("sudo", out why, "-n", "mount", "-t", "tmpfs", "-o", $"size={mib}m,mode=0777", "tmpfs", mount))
            {
                return new SmallVolume(mount, string.Empty);
            }
        }
        else
        {
            why = "no small-volume recipe for this OS";
        }

        Directory.Delete(dir, recursive: true);
        return null;
    }

    /// <summary>Fill the volume but for <paramref name="leaveBytes"/>; returns the ballast's path.</summary>
    public string Fill(long leaveBytes)
    {
        var ballast = Path.Combine(Mount, "ballast");
        var free = new DriveInfo(Mount).AvailableFreeSpace;
        using var f = new FileStream(ballast, FileMode.Create, FileAccess.Write);
        var chunk = new byte[1 << 16];
        for (var left = free - leaveBytes; left > 0; left -= chunk.Length)
        {
            f.Write(chunk, 0, (int)Math.Min(chunk.Length, left));
        }

        return ballast;
    }

    public void Dispose()
    {
        if (OperatingSystem.IsMacOS())
        {
            Run("hdiutil", out _, "detach", Mount, "-force");
        }
        else
        {
            Run("sudo", out _, "-n", "umount", Mount);
        }

        try
        {
            Directory.Delete(Path.GetDirectoryName(Mount)!, recursive: true);
        }
        catch (IOException)
        {
        }

        _ = _image;
    }

    private static bool Run(string file, out string why, params string[] args)
    {
        try
        {
            var psi = new ProcessStartInfo(file) { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
            foreach (var a in args)
            {
                psi.ArgumentList.Add(a);
            }

            using var p = Process.Start(psi)!;
            var err = p.StandardError.ReadToEnd();
            p.StandardOutput.ReadToEnd();
            p.WaitForExit();
            why = $"{file} {string.Join(' ', args)}: exit {p.ExitCode} {err.Trim()}";
            return p.ExitCode == 0;
        }
        catch (System.ComponentModel.Win32Exception e)
        {
            why = $"{file}: {e.Message}";
            return false;
        }
    }
}

