// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Core.Configuration;
using Xunit.Abstractions;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>
/// The kernel's OOM kill under a real cgroup v2 memory limit (docs/design-memory-limits.md, D8 "Kernel kill
/// (b)", and §6.5): each child runs in its own <c>systemd-run</c> scope with <c>MemoryMax</c> and no swap,
/// and a kill is seen two ways, exit 137 and the scope's <c>oom_kill</c> count (<see cref="CrashHarness"/>).
/// <list type="bullet">
/// <item><b>The gate.</b> The heap limit left at .NET's default (75% of the cgroup), bounded-memory mode, and
/// workloads too big for it: each must end in completion or a <c>DbspMemoryBudgetException</c>, never a
/// kill.</item>
/// <item><b>The recovery test.</b> A heap limit above the cgroup (D2's misconfiguration, on purpose), so the
/// kernel kills the child in a checkpoint. The restart is held to the recovery contract and reports the D5
/// marker once. This shows a kill does no damage; it is not acceptance.</item>
/// </list>
/// </summary>
/// <remarks>
/// Linux only, and only with <c>DBSPNET_CGROUP_TESTS=on</c> (PR CI sets it on both arches); with it set, a
/// scope that cannot be created fails the test. The cap is 1 GiB, sized for the 16 GiB CI runner; the
/// workloads and the bounded-memory settings are sized for that cap (<see cref="CrashConfig.Bounded"/>).
/// </remarks>
[Trait("Category", "MemoryLimits")]
public sealed class CgroupMemoryLimitTests(ITestOutputHelper output)
{
    /// <summary>The scope's <c>MemoryMax</c>, sized for the 16 GiB CI runner.</summary>
    internal const int CgroupMiB = 1024;

    /// <summary>The recovery test's heap limit: above the cgroup, so the GC never refuses before the kernel kills.</summary>
    internal const int MisconfiguredHeapMiB = 4096;

    private static readonly CrashConfig GateRuns = new("cgroup gate, bounded, serial runs, snapshot every batch", Bounded: true);
    private static readonly CrashConfig GateRunsParallel = new("cgroup gate, bounded, parallel runs, snapshot every batch", Workers: 2, Bounded: true);
    private static readonly CrashConfig GateJournal = new("cgroup gate, bounded, serial runs, journal + snapshot every 20", Journal: true, SnapshotEvery: 20, Bounded: true);
    private static readonly CrashConfig GateStream = new("cgroup gate, bounded, serial stream, snapshot every batch", Runs: false, Bounded: true);
    /// <summary>The scope the gate's restore case builds its state in (setup only): sized for the 16 GiB CI runner.</summary>
    private const int SetupCgroupMiB = 4096;

    private static readonly CrashConfig KillStream = new("cgroup kill, serial stream, journal + snapshot every 4", Runs: false, Journal: true, SnapshotEvery: 4);

    /// <summary>
    /// The gate: a skewed step at W=1 and W=2 (a 3000² transient join, far past the heap), a 600,000-row state
    /// built over 20 journaled batches and snapshotted once, and the same state, committed in a 4 GiB scope, restored.
    /// Every launch must end done or in a budget error, with no kill (the harness fails any launch the kernel
    /// killed), and without D2's warning (the heap limit is .NET's default). At least one must have pressed
    /// the cap, or the gate tested nothing.
    /// </summary>
    [Fact]
    public async Task Gate_DefaultHeapLimit_BoundedMode_EndsInCompletionOrABudgetError_NeverAKill()
    {
        if (!Enabled())
        {
            return;
        }

        var launches = new List<(string Case, Launch Launch)>();
        foreach (var (name, config, shape, batches) in new[]
        {
            ("skewed step, W=1", GateRuns, "step:4000:3000", 3),
            ("skewed step, W=2", GateRunsParallel, "step:4000:3000", 3),
            ("600k-row state, one snapshot", GateJournal, "checkpoint:600000:0:20", 21),
        })
        {
            using var h = new CrashHarness(config, CrashLoopTests.PrSeed, batches, memory: shape, cgroupMiB: CgroupMiB);
            launches.Add((name, await h.RunAsync(h.Spec(s => s with { ExpectBudget = true }))));
        }

        // The restore case's state is committed in a larger scope (setup, not the gate: in 1 GiB that commit
        // sometimes ends in its own budget error, and then nothing is restored), then restored in the gate's.
        using (var h = new CrashHarness(GateStream, CrashLoopTests.PrSeed, batches: 3, memory: "restore:600000", cgroupMiB: SetupCgroupMiB))
        {
            var setup = await h.RunAsync(h.Spec(s => s with { StopAfter = 1 }));
            Assert.Equal([2L], setup.Committed);
            output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"600k-row state, setup commit in {SetupCgroupMiB} MiB: memory.peak {setup.CgroupPeak >> 20} MiB"));
            h.CgroupMiB = CgroupMiB;
            launches.Add(("600k-row state, restore", await h.RunAsync(h.Spec(s => s with { ExpectBudget = true }))));
        }

        foreach (var (name, launch) in launches)
        {
            var outcome = launch.Budget is { } budget ? string.Join(' ', budget.Split(' ').Take(3)) : launch.Done || launch.ExitCode == 0 ? "done" : $"exit {launch.ExitCode}";
            output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{name}: {outcome}, oom_kill {launch.OomKills}, memory.peak {launch.CgroupPeak >> 20} MiB of {CgroupMiB}, {launch.Elapsed.TotalSeconds:F1} s"));
            Assert.True(launch.ExitCode is CrashChild.ExitDone or CrashChild.ExitBudget, $"{name}: exit {launch.ExitCode}");
            Assert.Equal(0, launch.OomKills);
            Assert.Equal("none", launch.StartupWarning);
            if (launch.Budget is { } b)
            {
                Assert.Contains("poisoned=True", b, StringComparison.Ordinal);
                // In bounded mode a block read that runs out of memory rethrows as InsufficientMemoryException
                // (an OutOfMemoryException) naming the block (design-bounded-memory.md §5.37); seen on x64 CI.
                Assert.Matches(@"inner=(OutOfMemoryException|InsufficientMemoryException) ", b);
                Assert.Contains("Largest operators by resident bytes", launch.BudgetMessage, StringComparison.Ordinal);
            }
        }

        Assert.Contains(launches, l => l.Launch.CgroupPeak >= (long)CgroupMiB * 7 / 10 << 20);
    }

    /// <summary>
    /// The recovery test: a heap limit of 4 GiB in the 1 GiB cgroup. In the fourth batch's snapshot, the state's
    /// first, after its D5 marker is written, the child fills its cgroup with managed arrays
    /// (<see cref="CrashSpec.BallastBatch"/>) until the kernel kills it there. D2's warning fires in that
    /// child. The restart, with the heap limit back at the default, restores, reports the D5 marker for the
    /// checkpoint of tick 8 once (cause unknown), and finishes to the oracle; the next start reports nothing.
    /// </summary>
    /// <remarks>Nine batches, so the restart takes the next snapshot (batch 8): the killed first snapshot leaves an
    /// uncommitted directory that only a later snapshot's commit prunes (journal commits do not), and verify
    /// refuses a store with one and nothing committed.</remarks>
    [Fact]
    public async Task Recovery_HeapLimitAboveTheCgroup_KernelKillsTheCheckpoint_RestartReportsTheMarkerOnce_ToTheOracle()
    {
        if (!Enabled())
        {
            return;
        }

        using var h = new CrashHarness(KillStream, CrashLoopTests.PrSeed, batches: 9, memory: "checkpoint:200000:0:4", cgroupMiB: CgroupMiB);
        var killed = await h.RunAsync(h.Spec(s => s with { HeapLimitMiB = MisconfiguredHeapMiB, BallastBatch = 3, ExpectKill = true }));
        output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"killed: exit {killed.ExitCode}, oom_kill {killed.OomKills}, memory.peak {killed.CgroupPeak >> 20} MiB, {killed.Lines.FirstOrDefault(l => l.StartsWith("ballast ", StringComparison.Ordinal))}"));
        Assert.True(killed.Killed, h.Log);
        Assert.True(killed.OomKills >= 1, h.Log);
        Assert.Contains(killed.Lines, l => l.StartsWith("ballast ", StringComparison.Ordinal));
        Assert.Contains(killed.Lines, l => l.StartsWith("ballast-at ", StringComparison.Ordinal));
        Assert.DoesNotContain(killed.Lines, l => l.StartsWith("error ", StringComparison.Ordinal));
        Assert.Equal([2L, 4L, 6L], killed.Committed); // journaled; the snapshot at tick 8 never committed
        Assert.Contains(string.Create(CultureInfo.InvariantCulture, $"explicit heap limit ({MisconfiguredHeapMiB} MiB"), killed.StartupWarning, StringComparison.Ordinal);

        var restart = await h.RunAsync(h.Spec());
        Assert.True(restart.Done, h.Log);
        Assert.Equal("none", restart.StartupWarning);
        Assert.Single(Occurrences(restart.Stderr, "ended during the checkpoint of tick 8 "));
        Assert.Contains("; cause unknown", restart.Stderr, StringComparison.Ordinal);
        Assert.DoesNotContain("out of memory", restart.Stderr, StringComparison.OrdinalIgnoreCase);
        await h.CheckFinishedAsync();

        var after = await h.RunAsync(h.Spec());
        Assert.True(after.Done, h.Log);
        Assert.DoesNotContain("ended during the", after.Stderr, StringComparison.Ordinal);
        await h.CheckFinishedAsync();
    }

    /// <summary>A child stuck in a scope (issue #187) fails its test with its threads' stacks, and does not outlive it,
    /// though the process the harness started is root's sudo: here one whose every sync sleeps. It is killed even if
    /// asking for its stacks fails.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStuckChild_FailsWithItsStacks_AndIsKilled(bool noStacks)
    {
        if (!Enabled())
        {
            return;
        }

        using var h = new CrashHarness(GateRuns, CrashLoopTests.PrSeed, batches: 3, memory: "step", cgroupMiB: CgroupMiB);
        using var giveUp = new CancellationTokenSource();
        h.GiveUp = giveUp.Token;
        h.Diagnosing = noStacks ? () => throw new IOException("no stacks today") : null;
        h.ChildWrote = text =>
        {
            if (text.Contains("drained 2", StringComparison.Ordinal))
            {
                giveUp.CancelAfter(TimeSpan.FromSeconds(1)); // into the commit, and its first sync
            }
        };
        var e = await Assert.ThrowsAsync<TimeoutException>(() => h.RunAsync(h.Spec(s => s with { Fault = CrashFault.Slow, SlowMs = 600_000 })));
        output.WriteLine(e.Message);
        if (noStacks)
        {
            Assert.Contains("ending the child: no stacks today", e.Message, StringComparison.Ordinal);
        }
        else
        {
            Assert.Contains("threads when it was killed:", e.Message, StringComparison.Ordinal);
            Assert.Contains("Faults.OnMutation", e.Message, StringComparison.Ordinal); // where it sleeps
        }

        Assert.Null(CrashHarness.FindChild(Path.Combine(h.Root, "spec-1.json")));
    }

    private static IEnumerable<int> Occurrences(string text, string what)
    {
        for (var i = text.IndexOf(what, StringComparison.Ordinal); i >= 0; i = text.IndexOf(what, i + what.Length, StringComparison.Ordinal))
        {
            yield return i;
        }
    }

    /// <summary>Whether to run: Linux with <c>DBSPNET_CGROUP_TESTS=on</c>. Set and not Linux fails.</summary>
    private bool Enabled()
    {
        if (!DbspNetSettings.Current.CgroupTests)
        {
            output.WriteLine("skipped: DBSPNET_CGROUP_TESTS is off");
            return false;
        }

        Assert.True(OperatingSystem.IsLinux(), "DBSPNET_CGROUP_TESTS=on needs Linux (cgroup v2 and systemd)");
        return true;
    }
}

/// <summary>The cgroup harness's own rule (any OS): a kernel kill fails a launch that did not plan one, seen by
/// exit status or by the scope's <c>oom_kill</c> count, and a planned kill must show both.</summary>
[Trait("Category", "MemoryLimits")]
public sealed class CgroupHarnessOracleTests
{
    [Theory]
    [InlineData(CrashChild.ExitDone, 1, false, "the kernel's OOM killer killed the child")]
    [InlineData(137, 1, false, "the kernel's OOM killer killed the child")]
    [InlineData(137, 0, false, "exit 137")]
    [InlineData(CrashChild.ExitDone, -1, false, "oom_kill count was not reported")]
    [InlineData(137, 0, true, "the planned kernel OOM kill did not happen")]
    [InlineData(CrashChild.ExitDone, 1, true, "the planned kernel OOM kill did not happen")]
    public void AKill_FailsTheLaunch_UnlessPlanned(int exit, int kills, bool planned, string expected)
    {
        using var h = new CrashHarness(new CrashConfig("oracle"), CrashLoopTests.PrSeed, memory: "step", cgroupMiB: CgroupMemoryLimitTests.CgroupMiB);
        var e = Assert.Throws<CrashLoopException>(() => h.CheckForTest(Launched(exit, kills), h.Spec(s => s with { ExpectKill = planned })));
        Assert.Contains(expected, e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(CrashChild.ExitDone, 0, false)]
    [InlineData(137, 1, true)]
    public void NoKill_OrAPlannedOne_Passes(int exit, int kills, bool planned)
    {
        using var h = new CrashHarness(new CrashConfig("oracle"), CrashLoopTests.PrSeed, memory: "step", cgroupMiB: CgroupMemoryLimitTests.CgroupMiB);
        h.CheckForTest(Launched(exit, kills), h.Spec(s => s with { ExpectKill = planned }));
    }

    /// <summary>The harness prints a crash report's aborting and managed threads, and skips idle native ones.</summary>
    [Fact]
    public void CrashStacks_PrintsTheAbortingAndManagedThreads()
    {
        var path = Path.Combine(Path.GetTempPath(), $"dbspnet-crashreport-{Guid.NewGuid():N}.json");
        File.WriteAllText(path, """
            {"payload":{"threads":[
              {"native_thread_id":"0x1","stack_frames":[{"native_module":"libc.so.6","unmanaged_name":"abort","native_image_offset":"0x10"},
                                                       {"native_module":"libcoreclr.so","unmanaged_name":"EEPolicy::HandleFatalError","native_image_offset":"0x20"}]},
              {"native_thread_id":"0x2","stack_frames":[{"native_module":"libc.so.6","unmanaged_name":"futex_wait","native_image_offset":"0x30"}]},
              {"native_thread_id":"0x3","stack_frames":[{"is_managed":true,"class_name":"DbspNet.Core.Op","method_name":"Step"}]}]}}
            """);
        try
        {
            var text = CrashHarness.CrashStacks(path);
            Assert.Contains("thread 0x1 (aborting)", text, StringComparison.Ordinal);
            Assert.Contains("libcoreclr.so!EEPolicy::HandleFatalError+0x20", text, StringComparison.Ordinal);
            Assert.DoesNotContain("futex_wait", text, StringComparison.Ordinal);
            Assert.Contains("DbspNet.Core.Op.Step", text, StringComparison.Ordinal);
            Assert.Contains("futex_wait", CrashHarness.CrashStacks(path, all: true), StringComparison.Ordinal);
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static Launch Launched(int exit, int kills) =>
        new(exit, kills < 0 ? ["restored 0", "done"] : ["restored 0", "done", $"cgroup oom_kill {kills}"], string.Empty, TimeSpan.Zero, KilledByParent: false);
}
