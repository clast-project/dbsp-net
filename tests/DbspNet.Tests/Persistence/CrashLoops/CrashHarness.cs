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
/// <param name="Bounded">Bounded-memory mode as a host would run it (docs/settings.md): spilling on, a 64 MiB
/// block cache and in-step deltas frozen every 65,536 rows. Sized for the cgroup gate's 1 GiB scope on the
/// 16 GiB CI runner (docs/design-memory-limits.md §6.5).</param>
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
    bool Delta = false,
    bool Bounded = false)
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

        if (Bounded)
        {
            env["DBSPNET_SPILL"] = "on";
            env["DBSPNET_SPILL_MIN_MIB"] = "1";
            env["DBSPNET_BLOCK_CACHE_MIB"] = "64";
            env["DBSPNET_STEP_SPILL_ROWS"] = "65536";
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
    /// <summary>Killed: SIGKILL on Unix (exit status 128 + 9); on Windows <see cref="Process.Kill()"/>, by the
    /// parent or by the child itself, is TerminateProcess with exit code -1.</summary>
    public bool Killed => IsKill(ExitCode);

    /// <summary>Whether <paramref name="exitCode"/> is a kill's (<see cref="Killed"/>).</summary>
    public static bool IsKill(int exitCode) => exitCode == 137 || (OperatingSystem.IsWindows() && exitCode == -1);

    public long? Restored => Ticks("restored ").Cast<long?>().FirstOrDefault();

    /// <summary>In-process recoveries from a step fault (<see cref="CrashSpec.StepFaultTick"/>).</summary>
    public IEnumerable<long> Recovered => Ticks("recovered ");

    public IEnumerable<long> Committed => Ticks("committed ");

    public IEnumerable<long> Drained => Ticks("drained ");

    public string? Fault => Lines.FirstOrDefault(l => l.StartsWith("fault ", StringComparison.Ordinal));

    public IEnumerable<string> Errors => Lines.Where(l => l.StartsWith("error ", StringComparison.Ordinal));

    public IEnumerable<string> Verifies => Lines.Where(l => l.StartsWith("verify ", StringComparison.Ordinal));

    public bool Done => Lines.Contains("done");

    /// <summary>A planned budget error's report line (<c>budget PHASE …</c>), or null.</summary>
    public string? Budget => Lines.FirstOrDefault(l => l.StartsWith("budget ", StringComparison.Ordinal));

    /// <summary>In a cgroup scope (<see cref="CrashHarness.CgroupMiB"/>): the scope's <c>oom_kill</c> count, read
    /// from inside it after the child ended; null outside one, or if it could not be read.</summary>
    public long? OomKills => CgroupValue("cgroup oom_kill ");

    /// <summary>In a cgroup scope: the scope's <c>memory.peak</c> in bytes.</summary>
    public long? CgroupPeak => CgroupValue("cgroup peak ");

    /// <summary>D2's startup check as the child saw it (<c>none</c> when it did not warn); null if not reported.</summary>
    public string? StartupWarning => Lines.FirstOrDefault(l => l.StartsWith("startup-warning ", StringComparison.Ordinal))?["startup-warning ".Length..];

    private long? CgroupValue(string prefix) =>
        Lines.FirstOrDefault(l => l.StartsWith(prefix, StringComparison.Ordinal)) is { } line
        && long.TryParse(line.AsSpan(prefix.Length), NumberStyles.None, CultureInfo.InvariantCulture, out var v) ? v : null;

    /// <summary>Its message, on one line.</summary>
    public string? BudgetMessage => Lines.FirstOrDefault(l => l.StartsWith("budget-message ", StringComparison.Ordinal))?["budget-message ".Length..];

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
    private static readonly ConcurrentDictionary<(string, int, int), Task<string>> Oracles = new();

    private readonly StringBuilder _log = new();
    private int _launches;
    private long _committed;
    private long _reached;
    private bool _pointerSeen;

    /// <param name="under">The directory to work in (a small volume); null: the temp directory.</param>
    /// <param name="memory">Every spec runs <see cref="MemoryWorkload"/> in this shape; null: the crash workload.</param>
    /// <param name="cgroupMiB">Run every child in its own cgroup v2 scope with this <c>MemoryMax</c> (and no swap),
    /// through <c>sudo -n systemd-run --scope</c> (Linux; docs/design-memory-limits.md §1.5 and §6.5); null: none.</param>
    public CrashHarness(CrashConfig config, int seed, int batches = 12, string? under = null, string? memory = null, int? cgroupMiB = null)
    {
        Config = config;
        Memory = memory;
        CgroupMiB = cgroupMiB;
        Seed = seed;
        Batches = batches;
        Root = Path.Combine(under ?? Path.GetTempPath(), "dbspnet-crash-" + Guid.NewGuid().ToString("N")[..12]);
        Directory.CreateDirectory(Root);
        Directory.CreateDirectory(Spill);
    }

    public CrashConfig Config { get; }

    /// <summary>The memory workload's shape, or null (<see cref="CrashSpec.Memory"/>).</summary>
    public string? Memory { get; }

    /// <summary>Each child's cgroup scope's <c>MemoryMax</c> in MiB, or null for none.</summary>
    /// <remarks>Settable between launches: a test may build state in a larger scope than it tests in.</remarks>
    public int? CgroupMiB { get; set; }

    /// <summary>The program every launch runs.</summary>
    public CrashProgram Program => Memory is null ? CrashWorkload.Program : MemoryWorkload.For(Memory);

    public int Seed { get; }

    public int Batches { get; }

    public string Root { get; }

    public string Store => Path.Combine(Root, "store");

    public string WalDir => Path.Combine(Root, "wal");

    public string Spill => Path.Combine(Root, "spill");

    private string Pointer => Path.Combine(Store, "current.txt");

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
        Oracles.GetOrAdd((CrashWorkload.Program.Name, seed, batches), k => CrashWorkload.OracleAsync(k.Item2, k.Item3));

    /// <summary>The oracle for <paramref name="program"/>.</summary>
    public static Task<string> OracleAsync(CrashProgram program, int seed, int batches) =>
        Oracles.GetOrAdd((program.Name, seed, batches), k => program.OracleAsync(k.Item2, k.Item3));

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
            Memory = Memory,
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

        // Before the launch, too: it may write a new one.
        await CheckPointerAsync();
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

        // A memory spec's heap is the spec's alone: no inherited limit, and the workstation GC, so the
        // limit is one heap's (the server GC divides a hard limit among its heaps).
        if (spec.Memory is not null)
        {
            foreach (var key in psi.Environment.Keys.Where(IsGcLimitKey).ToList())
            {
                psi.Environment.Remove(key);
            }

            psi.Environment["DOTNET_gcServer"] = "0";

            // A runtime abort (exit 134, "Out of memory.": the runtime's own fail-fast, not an exception the
            // engine can map) leaves a crash report, whose stacks a failure prints (§6.5).
            psi.Environment["DOTNET_DbgEnableMiniDump"] = "1";
            psi.Environment["DOTNET_EnableCrashReportOnly"] = "1";
            psi.Environment["DOTNET_DbgMiniDumpName"] = Path.Combine(Root, $"crash-{n}.%p");
            if (spec.HeapLimitMiB > 0)
            {
                psi.Environment["DOTNET_GCHeapHardLimit"] = "0x" + ((long)spec.HeapLimitMiB << 20).ToString("x", CultureInfo.InvariantCulture);
            }
        }

        if (CgroupMiB is { } cap)
        {
            psi = InScope(psi, cap);
        }

        var sw = Stopwatch.StartNew();
        using var process = Process.Start(psi) ?? throw new InvalidOperationException("could not start a crash-loop child");
        var (outText, errText) = (new StringBuilder(), new StringBuilder());
        var stdout = PumpAsync(process.StandardOutput, outText, ChildWrote);
        var stderr = PumpAsync(process.StandardError, errText, null);
        var killedByParent = false;
        using (var timeout = CancellationTokenSource.CreateLinkedTokenSource(GiveUp))
        {
            timeout.CancelAfter(TimeSpan.FromMinutes(3));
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
                // What it was doing, for a failure nobody can rerun: the processes while they live, then all it wrote.
                var pid = process.Id;
                var processes = await ProcessesAsync();
                var stacks = await EndChildAsync(process, n, specPath, spec.Memory is not null);
                var kill = string.Empty;
                try
                {
                    if (!process.HasExited)
                    {
                        process.Kill(entireProcessTree: true);
                    }
                }
                catch (Exception e) when (e is AggregateException or System.ComponentModel.Win32Exception or InvalidOperationException)
                {
                    // The sudo of a scope is root's, and not ours to kill (its child, above, is): still report what there is.
                    kill = $"  the kill failed: {e.Message}\n";
                }

                try
                {
                    await Task.WhenAll(stdout, stderr).WaitAsync(TimeSpan.FromSeconds(10));
                }
                catch (TimeoutException)
                {
                    // A process that outlived the kill holds the pipes: what was read so far will do.
                }

                _log.Append(CultureInfo.InvariantCulture, $"  pid {pid} killed after {sw.Elapsed.TotalSeconds:F0} s, having written:\n{Text(outText)}\n  stderr: {Text(errText)}\n{kill}{processes}{stacks}");
                throw new TimeoutException($"a crash-loop child ran for {sw.Elapsed.TotalSeconds:F0} s without ending\n{Log}");
            }
        }

        var launch = new Launch(
            process.ExitCode,
            (await Finished(stdout, outText)).Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries),
            await Finished(stderr, errText),
            sw.Elapsed,
            killedByParent);
        _log.Append(CultureInfo.InvariantCulture, $"  exit {launch.ExitCode} after {launch.Elapsed.TotalMilliseconds:F0} ms: {string.Join(" | ", launch.Lines.Where(l => !l.StartsWith("count ", StringComparison.Ordinal) && !l.StartsWith("drained ", StringComparison.Ordinal)))}\n");
        if (launch.Stderr.Length > 0 && !launch.Killed)
        {
            _log.Append("  stderr: ").Append(launch.Stderr.Length > 4000 ? launch.Stderr[..4000] : launch.Stderr).Append('\n');
        }

        if (spec.Memory is not null)
        {
            foreach (var report in Directory.EnumerateFiles(Root, $"crash-{n}.*crashreport.json"))
            {
                _log.Append("  crash report ").Append(Path.GetFileName(report)).Append(":\n").Append(CrashStacks(report));
            }
        }

        await CheckPointerAsync();
        _pointerSeen |= File.Exists(Pointer);
        Check(launch, spec);
        return launch;
    }

    /// <summary>Tests: ends a launch as its 3-minute limit would.</summary>
    internal CancellationToken GiveUp { get; set; }

    /// <summary>Tests: called before a timed-out child's stacks are collected. It may throw, to stand for a
    /// collection that fails: the child must be killed all the same.</summary>
    internal Action? Diagnosing { get; set; }

    /// <summary>Tests: called with all a child has written to stdout so far, each time it writes; null: nothing.</summary>
    internal Action<string>? ChildWrote { get; set; }

    // Read a child's pipe to its end into text, so that what it wrote is there even if it never ends.
    private static async Task PumpAsync(StreamReader from, StringBuilder text, Action<string>? wrote)
    {
        var buffer = new char[4096];
        int n;
        while ((n = await from.ReadAsync(buffer)) > 0)
        {
            lock (text)
            {
                text.Append(buffer, 0, n);
            }

            wrote?.Invoke(Text(text));
        }
    }

    private static string Text(StringBuilder text)
    {
        lock (text)
        {
            return text.ToString();
        }
    }

    private static async Task<string> Finished(Task pump, StringBuilder text)
    {
        await pump;
        return Text(text);
    }

    // End a timed-out child that Process.Kill may not reach or that can say where it is stuck (issue #187). In a scope,
    // the process started is root's sudo, but the child under it is this user's, so it is found and signalled itself. A
    // memory child (Linux) first gets SIGABRT, on which the runtime writes the crash report RunAsync's settings ask for
    // (its threads' stacks) and then goes on, so SIGKILL follows. Returns those, or why there are none. Best effort, and bounded.
    private async Task<string> EndChildAsync(Process process, int launch, string specPath, bool memory)
    {
        if (!OperatingSystem.IsLinux() || (CgroupMiB is null && !memory))
        {
            return string.Empty; // the caller's kill does it
        }

        var said = new StringBuilder();
        try
        {
            if ((CgroupMiB is null ? process.Id : FindChild(specPath)) is not { } pid)
            {
                return "  no child process: the wrapper (sudo, systemd-run) never started it, or it had already ended\n";
            }

            using var child = Process.GetProcessById(pid);
            try
            {
                if (memory)
                {
                    Diagnosing?.Invoke();
                    await OutputAsync(TimeSpan.FromSeconds(10), "kill", "-ABRT", pid.ToString(CultureInfo.InvariantCulture));
                    string? report = null;
                    for (var waited = Stopwatch.StartNew(); waited.Elapsed < TimeSpan.FromSeconds(30); await Task.Delay(100))
                    {
                        var ended = child.HasExited; // read first: a report it finished just before it ended counts
                        report = Directory.GetFiles(Root, $"crash-{launch}.*crashreport.json").FirstOrDefault(IsWhole);
                        if (report is not null || ended)
                        {
                            break;
                        }
                    }

                    said.Append(report is null
                        ? $"  child {pid} wrote no crash report\n"
                        : $"  child {pid}'s threads when it was killed:\n{CrashStacks(report, all: true)}");
                }
            }
            finally
            {
                // Whatever became of the stacks: nothing else can kill a scope's child.
                if (!child.HasExited)
                {
                    child.Kill();
                }
            }

            await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5)); // a scope's wrapper ends with its child
        }
        catch (Exception e) when (e is ArgumentException or System.ComponentModel.Win32Exception or InvalidOperationException
            or IOException or UnauthorizedAccessException or TimeoutException)
        {
            said.Append(CultureInfo.InvariantCulture, $"  ending the child: {e.Message}\n");
        }

        return said.ToString();
    }

    // Whether a crash report is written to its end.
    private static bool IsWhole(string path)
    {
        try
        {
            using var doc = JsonDocument.Parse(File.ReadAllBytes(path));
            return true;
        }
        catch (Exception e) when (e is IOException or JsonException)
        {
            return false;
        }
    }

    /// <summary>The process running <paramref name="specPath"/> itself (Linux), not a wrapper, whose command line also
    /// names it; null: none.</summary>
    internal static int? FindChild(string specPath)
    {
        foreach (var dir in Directory.EnumerateDirectories("/proc"))
        {
            if (!int.TryParse(Path.GetFileName(dir), NumberStyles.None, CultureInfo.InvariantCulture, out var pid))
            {
                continue;
            }

            try
            {
                var args = File.ReadAllText(Path.Combine(dir, "cmdline")).Split('\0');
                if (args[0] == DotnetHost && args.Contains(specPath))
                {
                    return pid;
                }
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
                // It ended meanwhile, or is not ours to read.
            }
        }

        return null;
    }

    // Every process that may be the child's: its state and its CPU time tell one that is stuck from one that is slow,
    // and from a wrapper (sudo, systemd-run) that never started it. Unix only; best effort, and bounded: the child is
    // not killed until this returns.
    private static async Task<string> ProcessesAsync()
    {
        if (OperatingSystem.IsWindows())
        {
            return string.Empty;
        }

        try
        {
            var lines = (await OutputAsync(TimeSpan.FromSeconds(10), "ps", "-eo", "pid,ppid,stat,etime,time,rss,comm")).Split('\n')
                .Where((l, i) => i == 0 || l.Contains("dotnet", StringComparison.Ordinal) || l.Contains("sudo", StringComparison.Ordinal)
                    || l.Contains("systemd-run", StringComparison.Ordinal) || l.Contains("bash", StringComparison.Ordinal)
                    || l.Contains("createdump", StringComparison.Ordinal));
            return "  processes when it was killed:\n" + string.Join('\n', lines) + "\n";
        }
        catch (Exception e) when (e is System.ComponentModel.Win32Exception or InvalidOperationException or IOException or TimeoutException)
        {
            return $"  processes: ps failed ({e.Message})\n";
        }
    }

    /// <summary>All a command writes to stdout; one that has not closed it within <paramref name="limit"/> is killed,
    /// and a <see cref="TimeoutException"/> thrown.</summary>
    internal static async Task<string> OutputAsync(TimeSpan limit, string command, params string[] args)
    {
        using var process = Process.Start(new ProcessStartInfo(command, args) { RedirectStandardOutput = true, UseShellExecute = false })!;
        try
        {
            return await process.StandardOutput.ReadToEndAsync().WaitAsync(limit);
        }
        catch (TimeoutException)
        {
            process.Kill();
            throw;
        }
    }

    /// <summary>
    /// The threads of a .NET crash report that ran managed code or were aborting, at most 25 frames each: a
    /// frame is its managed method, or its native symbol, or module and offset. <paramref name="all"/>: every thread,
    /// for a child that was stuck, perhaps in the GC, and not crashing.
    /// </summary>
    internal static string CrashStacks(string path, bool all = false)
    {
        var sb = new StringBuilder();
        try
        {
            using var doc = JsonDocument.Parse(File.ReadAllBytes(path));
            var root = doc.RootElement.TryGetProperty("payload", out var payload) ? payload : doc.RootElement;
            if (!root.TryGetProperty("threads", out var threads))
            {
                return "    (no threads)\n";
            }

            foreach (var thread in threads.EnumerateArray())
            {
                var frames = thread.TryGetProperty("stack_frames", out var f) ? f.EnumerateArray().ToList() : [];
                var text = frames.Select(Frame).ToList();
                var aborting = text.Any(t => t.Contains("abort", StringComparison.OrdinalIgnoreCase)
                    || t.Contains("FatalError", StringComparison.Ordinal) || t.Contains("FailFast", StringComparison.Ordinal)
                    || t.Contains("OutOfMemory", StringComparison.Ordinal));
                if (!all && !aborting && !frames.Any(x => x.TryGetProperty("method_name", out _)))
                {
                    continue;
                }

                sb.Append("    -- thread ").Append(thread.TryGetProperty("native_thread_id", out var id) ? id.ToString() : "?")
                    .Append(aborting ? " (aborting)" : string.Empty).Append('\n');
                foreach (var line in text.Take(25))
                {
                    sb.Append("       ").Append(line).Append('\n');
                }
            }
        }
        catch (Exception e) when (e is IOException or JsonException)
        {
            sb.Append("    (unreadable: ").Append(e.Message).Append(")\n");
        }

        return sb.ToString();

        static string Frame(JsonElement f)
        {
            string? Str(string name) => f.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;
            if (Str("method_name") is { } method)
            {
                return $"{Str("class_name")}.{method}";
            }

            return $"{Str("native_module") ?? Str("filename") ?? "?"}!{Str("unmanaged_name")}+{Str("native_image_offset") ?? Str("native_offset")}";
        }
    }

    /// <summary>
    /// The scope's own <c>memory.events</c> and <c>memory.peak</c>, printed by a shell inside the scope after the
    /// child ends: the kernel's OOM killer picks the largest task, the child, so the shell survives it, and
    /// <c>OOMPolicy=continue</c> keeps systemd from stopping the scope on the kill. The slice's count would also
    /// count other kills in it (docs/design-memory-limits.md §1.5).
    /// </summary>
    private const string ScopeWrapper = """
        "$@"; rc=$?
        cg=$(sed -n 's/^0:://p' /proc/self/cgroup)
        echo "cgroup oom_kill $(awk '/^oom_kill /{print $2}' "/sys/fs/cgroup$cg/memory.events" 2>/dev/null)"
        echo "cgroup peak $(cat "/sys/fs/cgroup$cg/memory.peak" 2>/dev/null)"
        echo "cgroup max $(cat "/sys/fs/cgroup$cg/memory.max" 2>/dev/null)"
        exit $rc
        """;

    /// <summary>
    /// <paramref name="child"/> run in a transient scope with <c>MemoryMax=<paramref name="cap"/>M</c> and no swap
    /// (both runner images have swap on), as the runner's own user. sudo resets the environment, so the child's
    /// is passed through <c>env</c>: its DBSPNET_, DOTNET_ and COMPlus_ settings, and HOME, PATH, TMPDIR, LANG.
    /// </summary>
    private static ProcessStartInfo InScope(ProcessStartInfo child, int cap)
    {
        var (uid, gid) = Ids();
        var psi = new ProcessStartInfo("sudo")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        foreach (var a in new[]
        {
            "-n", "systemd-run", "--scope", "--quiet", $"--uid={uid}", $"--gid={gid}",
            "-p", string.Create(CultureInfo.InvariantCulture, $"MemoryMax={cap}M"), "-p", "MemorySwapMax=0", "-p", "OOMPolicy=continue",
            "--", "/bin/bash", "-c", ScopeWrapper, "scope", "/usr/bin/env",
        })
        {
            psi.ArgumentList.Add(a);
        }

        foreach (var (key, value) in child.Environment.OrderBy(e => e.Key, StringComparer.Ordinal))
        {
            if (value is not null && (key is "HOME" or "PATH" or "TMPDIR" or "LANG"
                || key.StartsWith("DBSPNET_", StringComparison.Ordinal) || key.StartsWith("DOTNET_", StringComparison.Ordinal)
                || key.StartsWith("COMPlus_", StringComparison.Ordinal)))
            {
                psi.ArgumentList.Add($"{key}={value}");
            }
        }

        psi.ArgumentList.Add(child.FileName);
        foreach (var a in child.ArgumentList)
        {
            psi.ArgumentList.Add(a);
        }

        return psi;
    }

    /// <summary>This process's real uid and gid (from <c>/proc/self/status</c>).</summary>
    private static (string Uid, string Gid) Ids()
    {
        var lines = File.ReadAllLines("/proc/self/status");
        static string Field(string[] lines, string name) =>
            lines.First(l => l.StartsWith(name, StringComparison.Ordinal)).Split('\t', StringSplitOptions.RemoveEmptyEntries)[1];
        return (Field(lines, "Uid:"), Field(lines, "Gid:"));
    }

    private static bool IsGcLimitKey(string key) =>
        (key.StartsWith("DOTNET_", StringComparison.OrdinalIgnoreCase) || key.StartsWith("COMPlus_", StringComparison.OrdinalIgnoreCase))
        && (key.Contains("GCHeapHardLimit", StringComparison.OrdinalIgnoreCase) || key.EndsWith("gcServer", StringComparison.OrdinalIgnoreCase));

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
    private void Check(Launch launch, CrashSpec spec)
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

        // In a cgroup scope a kill shows two ways, and either fails a launch that did not plan one: exit 137,
        // below, and the scope's oom_kill count (a kill of the child the exit status might not show).
        if (CgroupMiB is not null)
        {
            if (launch.OomKills is not { } kills)
            {
                Fail("the scope's oom_kill count was not reported");
            }
            else if (kills > 0 && !spec.ExpectKill)
            {
                Fail($"the kernel's OOM killer killed the child in its {CgroupMiB} MiB cgroup (oom_kill {kills}, exit {launch.ExitCode})");
            }
            else if (spec.ExpectKill && (kills == 0 || launch.ExitCode != 137))
            {
                Fail($"the planned kernel OOM kill did not happen (oom_kill {kills}, exit {launch.ExitCode})");
            }
        }
        switch (launch.ExitCode)
        {
            case CrashChild.ExitDone:
                if (!launch.Done && !launch.Lines.Any(l => l.StartsWith("restored ", StringComparison.Ordinal)))
                {
                    Fail("exited 0 without restoring");
                }

                break;
            case var code when Launch.IsKill(code) && (expectedKill || spec.ExpectKill):
                break;
            case CrashChild.ExitFaultedBatch when launch.Fault?.StartsWith("fault full ", StringComparison.Ordinal) ?? false:
                break;
            case CrashChild.ExitBudget when spec.ExpectBudget:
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
        var expected = await OracleAsync(Program, Seed, Batches);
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

        await CheckPointerAsync();

        // verify calls an empty or missing WAL store whole, and the snapshots alone do not hold the last ticks.
        if (Config.Wal && !File.Exists(Path.Combine(WalDir, "manifest.json")))
        {
            Fail("the finished WAL store has no manifest.json");
        }

        // A WAL configuration keeps two stores, the snapshots and the WAL; both must verify.
        foreach (var store in Config.Wal ? [Store, WalDir] : new[] { Store })
        {
            if (Directory.Exists(store))
            {
                var problems = (await CheckpointVerifier.VerifyAsync(store)).Problems.ToList();
                if (store == Store && !File.Exists(Pointer) && Config.Wal && _committed == 0)
                {
                    // No snapshot ever committed (issue #185): each was killed, and every restart replayed the
                    // WAL. To the verifier that looks like a lost pointer: it cannot see the WAL, which is
                    // another store, and is there (above) and verified in its turn.
                    problems.RemoveAll(p => p.Path == "current.txt");
                }

                if (problems.Count > 0)
                {
                    var state = await StoreStateAsync(store);
                    Fail($"the finished store {Path.GetFileName(store)} does not verify: {string.Join("; ", problems)}\n{state}");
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

    /// <summary>A pointer that was there after a launch must still be, whatever verify can tell from the store alone
    /// (nothing, if the whole store is gone).</summary>
    private async Task CheckPointerAsync()
    {
        if (_pointerSeen && !File.Exists(Pointer))
        {
            Fail($"current.txt was there after an earlier launch, and is gone\n{await StoreStateAsync(Store)}");
        }
    }

    /// <summary>A store that did not verify, looked at again: <c>verify</c> sees only what one listing of the directory
    /// returned, so a file it calls missing may be gone, or only left out of that listing (issue #185).</summary>
    private static async Task<string> StoreStateAsync(string store)
    {
        var sb = new StringBuilder();
        try
        {
            // By name before anything lists the directory again.
            var pointer = Path.Combine(store, "current.txt");
            sb.Append(CultureInfo.InvariantCulture, $"  current.txt by name: {(File.Exists(pointer) ? "exists" : "does not exist")}\n");
            var top = new DirectoryInfo(store).EnumerateFileSystemInfos().OrderBy(f => f.Name, StringComparer.Ordinal).ToList();
            sb.Append(CultureInfo.InvariantCulture, $"  listed again: {(top.Any(f => f.Name == "current.txt") ? "current.txt is there" : "no current.txt")}; ");
            sb.AppendJoin(", ", top.Select(f => string.Create(
                CultureInfo.InvariantCulture, $"{f.Name}{(f is FileInfo file ? $" ({file.Length} bytes)" : "/")} {f.LastWriteTimeUtc:HH:mm:ss.fff}")));
            sb.Append(CultureInfo.InvariantCulture, $" (now {DateTime.UtcNow:HH:mm:ss.fff})\n");
            var again = await CheckpointVerifier.VerifyAsync(store);
            sb.Append("  verified again: ").Append(again.Ok ? "ok" : string.Join("; ", again.Problems)).Append('\n');
            if (File.Exists(pointer))
            {
                sb.Append("  current.txt holds: ").Append(Convert.ToHexString(await File.ReadAllBytesAsync(pointer))).Append('\n');
            }

            sb.Append(CultureInfo.InvariantCulture, $"  on {new DriveInfo(store).DriveFormat}, {System.Runtime.InteropServices.RuntimeInformation.OSDescription}\n");
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException or ArgumentException)
        {
            sb.Append(CultureInfo.InvariantCulture, $"  could not look further: {e.GetType().Name}: {e.Message}\n");
        }

        return sb.ToString();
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
        _pointerSeen = false;
    }

    /// <summary>Oracle self-tests only: forget every commit and drained tick seen, keeping the files,
    /// as if another session had written the store.</summary>
    public void ForgetProgressForTest()
    {
        _committed = 0;
        _reached = 0;
    }

    /// <summary>Oracle self-tests only: hold a launch the test made up to the recovery contract.</summary>
    internal void CheckForTest(Launch launch, CrashSpec spec) => Check(launch, spec);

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
    internal static string DotnetHost =>
        System.Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } host ? host
        : System.Environment.ProcessPath is { } p && Path.GetFileNameWithoutExtension(p) == "dotnet" ? p
        : "dotnet";
}

/// <summary>A broken recovery contract, with the loop's replay recipe.</summary>
internal sealed class CrashLoopException(string message) : Exception(message);

/// <summary>
/// A small real volume for the full-disk test, made without root where the platform allows: a disk
/// image on macOS (<c>hdiutil</c>), a tmpfs on Linux when <c>sudo -n</c> works (as on the GitHub
/// runners). Null where neither does. Disposal unmounts it (retrying, then forcing) and deletes its
/// directory, never through a mount that is still there. Volumes are made in this user's private root
/// (<see cref="PrivateRoot"/>), and what an earlier run left there (a killed test host, a detach that
/// failed) is swept when the next volume is made.
/// </summary>
internal sealed class SmallVolume : IDisposable
{
    private const string Prefix = "dbspnet-vol-";

    // A volume's directory this old is no running test's: the full-disk tests hold one for minutes.
    private static readonly TimeSpan StaleAfter = TimeSpan.FromHours(12);

    private const UnixFileMode OwnerOnly = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;

    private SmallVolume(string mount) => Mount = mount;

    public string Mount { get; }

    public static SmallVolume? TryCreate(int mib, out string why)
    {
        // In this user's private root, swept of what earlier runs left; without one (not made, or not safe), in the
        // temp folder, unswept.
        var root = PrivateRoot(Path.GetTempPath());
        if (root is not null)
        {
            SweepStale(root, DateTime.UtcNow);
        }

        var dir = Path.Combine(root ?? Path.GetTempPath(), Prefix + Guid.NewGuid().ToString("N")[..12]);
        Directory.CreateDirectory(dir);
        var mount = Path.Combine(dir, "mnt");
        Directory.CreateDirectory(mount);
        if (OperatingSystem.IsMacOS())
        {
            var image = Path.Combine(dir, "vol.dmg");
            if (Run("hdiutil", out why, "create", "-size", $"{mib}m", "-fs", "HFS+", "-volname", "dbspnetcrash", "-o", image)
                && Run("hdiutil", out why, "attach", "-nobrowse", "-mountpoint", mount, image))
            {
                return new SmallVolume(mount);
            }
        }
        else if (OperatingSystem.IsLinux())
        {
            if (Run("sudo", out why, "-n", "mount", "-t", "tmpfs", "-o", $"size={mib}m,mode=0777", "tmpfs", mount))
            {
                return new SmallVolume(mount);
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
        if (!Release(Path.GetDirectoryName(Mount)!, out var why))
        {
            Console.Error.WriteLine($"SmallVolume: {why}; the next volume made sweeps it once it is {StaleAfter.TotalHours:F0} h old");
        }
    }

    /// <summary>Unmounts the volume in <paramref name="dir"/> if it is mounted, then deletes the directory. False,
    /// with the reason, if either is still there after the retries, or if whether it is mounted cannot be told.
    /// <paramref name="mounted"/> and <paramref name="wait"/> stand in for the mount query and the backoff (tests).</summary>
    internal static bool Release(string dir, out string why, Func<string, string, bool?>? mounted = null, Action<int>? wait = null)
    {
        var mount = Path.Combine(dir, "mnt");
        var image = Path.Combine(dir, "vol.dmg");
        mounted ??= Mounted;
        wait ??= Thread.Sleep;

        // A detach right after the test can find the volume busy (the child's files just closed, Spotlight): retry,
        // forcing after the first try. Never delete through a mount: that would delete the volume's files and fail.
        // A mount query that fails counts as mounted, so the directory is deleted only once it is known unmounted.
        why = string.Empty;
        for (var attempt = 0; mounted(mount, image) is not false; attempt++)
        {
            if (attempt == 5)
            {
                why = $"{dir} is still mounted, or its mount state is unknown ({why})";
                return false;
            }

            if (attempt > 0)
            {
                wait(250 << attempt);
            }

            var force = attempt > 0;
            _ = OperatingSystem.IsMacOS()
                ? Run("hdiutil", out why, force ? ["detach", mount, "-force"] : ["detach", mount])
                : Run("sudo", out why, force ? ["-n", "umount", "-l", mount] : ["-n", "umount", mount]);
        }

        // The image can stay open a moment after its detach returns.
        for (var attempt = 0; Directory.Exists(dir); attempt++)
        {
            try
            {
                Directory.Delete(dir, recursive: true);
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
                if (attempt == 4)
                {
                    why = $"{dir} could not be deleted: {e.Message}";
                    return false;
                }

                wait(250 << attempt);
            }
        }

        return true;
    }

    /// <summary>
    /// This user's directory for volumes in <paramref name="temp"/> (<c>dbspnet-vols-&lt;user&gt;</c>), made owner-only,
    /// or null where there is none to trust (Windows, which makes no volume; or a path that is a link, is open to
    /// others, or is not writable). The temp folder can be shared (Linux <c>/tmp</c>), and the sweep unmounts with
    /// sudo and deletes: it trusts only a directory no one else can have put anything in. A directory that is not a
    /// link, has mode 0700 and that this process can write in is its user's (or root's).
    /// </summary>
    internal static string? PrivateRoot(string temp, Func<string, bool?>? ownedByMe = null)
    {
        ownedByMe ??= OwnedByMe;
        if (OperatingSystem.IsWindows())
        {
            return null;
        }

        var user = string.Concat(System.Environment.UserName.Select(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.' ? c : '_'));
        var root = Path.Combine(temp, "dbspnet-vols-" + user);
        try
        {
            if (!Directory.Exists(root))
            {
                Directory.CreateDirectory(root, OwnerOnly); // fails, as it should, on a dangling link or a file
            }

            var info = new DirectoryInfo(root);
            // The mode and the write probe do not show who made it: root can write a 0700 directory another user
            // made, so its owner must be this process's effective user too.
            if (info.LinkTarget is not null || info.UnixFileMode != OwnerOnly || ownedByMe(root) is not true)
            {
                return null;
            }

            var probe = Path.Combine(root, ".probe-" + Guid.NewGuid().ToString("N"));
            File.WriteAllBytes(probe, []);
            File.Delete(probe);
            return root;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>Releases the volumes earlier runs left in <paramref name="root"/> (a <see cref="PrivateRoot"/>):
    /// directories older than <see cref="StaleAfter"/> at <paramref name="now"/> by their last write (set when their
    /// entries were made, with the volume; creation times are not kept everywhere). One that cannot be released is
    /// passed over and the sweep goes on, in name order. Returns how many it released. <paramref name="wait"/> stands
    /// in for the release's backoff (tests).</summary>
    internal static int SweepStale(string root, DateTime now, Action<int>? wait = null)
    {
        string[] dirs;
        try
        {
            dirs = Directory.GetDirectories(root, Prefix + "*");
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return 0;
        }

        Array.Sort(dirs, StringComparer.Ordinal);
        var released = 0;
        foreach (var dir in dirs)
        {
            try
            {
                if (now - Directory.GetLastWriteTimeUtc(dir) > StaleAfter && Release(dir, out _, wait: wait))
                {
                    released++;
                }
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
                // Gone or unreadable meanwhile: the next sweep tries again.
            }
        }

        return released;
    }

    // Whether the volume is mounted, or null when that cannot be told: macOS lists an attached image's path in
    // `hdiutil info`, Linux lists mounts in /proc/mounts. No small volume is made elsewhere.
    internal static bool? Mounted(string mount, string image)
    {
        // Only a mount point known to be absent is known to be unmounted: Directory.Exists also says false when the
        // path cannot be inspected (a permission or I/O error), and that state is unknown.
        try
        {
            if ((File.GetAttributes(mount) & FileAttributes.Directory) == 0)
            {
                return false;
            }
        }
        catch (Exception e) when (e is FileNotFoundException or DirectoryNotFoundException)
        {
            return false;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return null;
        }

        if (OperatingSystem.IsMacOS())
        {
            return Output("hdiutil", "info") is { } info ? info.Contains(image, StringComparison.Ordinal) : null;
        }

        if (!OperatingSystem.IsLinux())
        {
            return false;
        }

        try
        {
            return File.ReadLines("/proc/mounts").Any(l => l.Split(' ') is [_, var at, ..] && UnescapeMountField(at) == mount);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>A /proc/mounts field as the path it names: the kernel writes space, tab, newline and backslash as
    /// three-digit octal escapes (<c>\040</c>, <c>\011</c>, <c>\012</c>, <c>\134</c>).</summary>
    internal static string UnescapeMountField(string field)
    {
        if (!field.Contains('\\', StringComparison.Ordinal))
        {
            return field;
        }

        var text = new StringBuilder(field.Length);
        for (var i = 0; i < field.Length; i++)
        {
            if (field[i] == '\\' && i + 3 < field.Length && IsOctal(field[i + 1]) && IsOctal(field[i + 2]) && IsOctal(field[i + 3]))
            {
                text.Append((char)(((field[i + 1] - '0') << 6) | ((field[i + 2] - '0') << 3) | (field[i + 3] - '0')));
                i += 3;
            }
            else
            {
                text.Append(field[i]);
            }
        }

        return text.ToString();

        static bool IsOctal(char c) => c is >= '0' and <= '7';
    }

    // Whether the path's owner is this process's effective user, or null when either cannot be told.
    private static bool? OwnedByMe(string path)
    {
        // macOS: the system's BSD stat, not a GNU one on PATH, where -f means something else.
        var owner = (OperatingSystem.IsMacOS() ? Output("/usr/bin/stat", "-f", "%u", path) : Output("stat", "-c", "%u", path))?.Trim();
        var me = Output("id", "-u")?.Trim();
        return owner is { Length: > 0 } && me is { Length: > 0 } ? owner == me : null;
    }

    private static string? Output(string file, params string[] args)
    {
        try
        {
            var psi = new ProcessStartInfo(file) { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
            foreach (var a in args)
            {
                psi.ArgumentList.Add(a);
            }

            using var p = Process.Start(psi)!;
            var stdout = p.StandardOutput.ReadToEnd();
            p.StandardError.ReadToEnd();
            p.WaitForExit();
            return p.ExitCode == 0 ? stdout : null;
        }
        catch (System.ComponentModel.Win32Exception)
        {
            return null;
        }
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

