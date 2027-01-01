// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Configuration;
using DbspNet.Persistence;
using Xunit.Abstractions;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>
/// Real-process crash loops (docs/design-robustness.md, Phase 2; docs/persistence.md, "Crash
/// recovery"): a child process runs <see cref="CrashWorkload"/> against a store on disk and is
/// killed with SIGKILL at a chosen file mutation (during a step's spill, a checkpoint, a journal
/// append, a WAL write or a background compaction), or has its disk fill, its store turn read-only,
/// or its fsyncs slow down; the next child restores, and the last one's views must equal an
/// uninterrupted run. Every kill point is (category, k), so a failure replays from the log it prints.
/// </summary>
/// <remarks>
/// PR CI runs one fixed seed per configuration. The nightly <c>crash-loops</c> job sets
/// <c>DBSPNET_RANDOM_PROGRAMS</c> and <c>DBSPNET_RANDOM_SEED</c>: each configuration then runs
/// <c>max(1, n / 200)</c> loops from that seed (loop i has seed base + i), and also kills on a timer
/// from the parent; a failure prints its seed, and that seed with <c>DBSPNET_RANDOM_PROGRAMS=1</c>
/// replays it. <c>DBSPNET_CRASH_SHARD=k/n</c> runs only loops i with <c>i mod n = k - 1</c>, so n jobs
/// split the loops evenly and each still runs every configuration and test.
/// </remarks>
[Trait("Category", "CrashLoops")]
public sealed class CrashLoopTests(ITestOutputHelper output)
{
    internal const int PrSeed = 20261211;

    internal const int KillsPerLoop = 6;

    internal static readonly CrashConfig[] Configs =
    [
        new("serial runs, snapshot every batch"),
        new("serial runs, managed traces (compaction), snapshot every batch", Managed: true),
        new("parallel runs, managed traces (compaction), journal + snapshot every 2", Workers: 2, Journal: true, SnapshotEvery: 2, Managed: true),
        new("serial stream, journal + snapshot every 2", Runs: false, Journal: true, SnapshotEvery: 2),
        new("parallel runs, journal only, restart at W=2|3", Workers: 2, Journal: true, RestartWorkers: [2, 3]),
        new("parallel stream, snapshot every batch", Workers: 2, Runs: false),
        new("serial runs, forced spill, snapshot every batch", Forced: true),
        new("parallel runs, forced spill, journal + snapshot every 3, restart at W=2|3", Workers: 2, Journal: true, SnapshotEvery: 3, Forced: true, RestartWorkers: [2, 3]),
        new("WAL runs, snapshot every 2", Wal: true, SnapshotEvery: 2),
        new("WAL stream, forced spill, snapshot every 3", Wal: true, Runs: false, SnapshotEvery: 3, Forced: true),
        new("serial runs, Delta in and out, snapshot every batch", Delta: true),
        new("parallel runs, Delta in and out, journal + snapshot every 2", Workers: 2, Journal: true, SnapshotEvery: 2, Delta: true),
    ];

    public static TheoryData<string> ConfigNames() => new(Configs.Select(c => c.Name));

    internal static CrashConfig Config(string name) => Configs.Single(c => c.Name == name);

    /// <summary>The loops a configuration runs, and their seeds.</summary>
    internal static IEnumerable<int> Seeds() => Seeds(DbspNetSettings.Current);

    /// <summary>The loops <paramref name="settings"/> run: loop i has seed base + i, and a shard
    /// k/n keeps the loops with i mod n = k - 1 (none, when there are fewer than k loops).</summary>
    internal static IEnumerable<int> Seeds(DbspNetSettings settings)
    {
        var loops = settings.RandomPrograms is { } n ? Math.Max(1, n / 200) : 1;
        var seed = settings.RandomSeed is { } s ? unchecked((int)s) : PrSeed;
        var (k, count) = settings.CrashShard ?? (1, 1);
        return Enumerable.Range(0, loops).Where(i => i % count == k - 1).Select(i => unchecked(seed + i));
    }

    internal static bool Nightly => DbspNetSettings.Current.RandomPrograms is not null;

    /// <summary>
    /// Kill the child at <see cref="KillsPerLoop"/> seeded mutation points, one per launch, each in
    /// a category chosen evenly among those the configuration writes (so a spill or a compaction is
    /// hit as often as a checkpoint), then finish; every restart must land on a commit, and the views
    /// must equal the uninterrupted run.
    /// </summary>
    [Theory]
    [MemberData(nameof(ConfigNames))]
    public async Task KillAtFileMutations_RecoversToTheOracle(string config)
    {
        var landed = 0;
        var planned = 0;
        foreach (var seed in Seeds())
        {
            using var h = new CrashHarness(Config(config), seed);
            var counts = await CountAsync(h);
            var r = new Random(seed);
            var categories = Categories(counts);
            var kills = 0;
            for (var attempt = 0; kills < KillsPerLoop && attempt < 3 * KillsPerLoop; attempt++)
            {
                var category = categories[r.Next(categories.Count)];

                // A fresh run's count, scaled to the batches not yet committed: after a restart
                // there is only that much work left to kill in.
                var left = (double)(h.Batches - (h.Progress.Committed / CrashWorkload.TicksPerBatch)) / h.Batches;
                var at = r.Next(1, (int)Math.Max(1, counts[Key(category)] * left) + 1);
                planned++;
                var launch = await h.RunAsync(h.Spec(s => s with { Fault = CrashFault.Kill, Category = category, At = at }, Workers(h.Config, r)));
                if (launch.Killed)
                {
                    landed++;
                    kills++;
                }
                else if (launch.Done)
                {
                    // The kill point lay past the work left: the stream is finished. Check it, and
                    // start over on a fresh store for the kills still to come.
                    Reached(counts, launch, category);
                    await h.CheckFinishedAsync();
                    h.Reset();
                }
            }

            if (Nightly)
            {
                // Kills on a timer, anywhere: in pure compute, in an fsync, in a restore.
                var full = counts["elapsed-ms"];
                for (var i = 0; i < KillsPerLoop; i++)
                {
                    await h.RunAsync(h.Spec(workers: Workers(h.Config, r)), TimeSpan.FromMilliseconds(r.Next(50, (int)Math.Max(100, full))));
                }
            }

            await h.FinishAsync(Workers(h.Config, r));
            output.WriteLine(h.Log);
        }

        output.WriteLine($"{landed} of {planned} planned kills landed");

        // A kill point past the work left after earlier restarts lets the child finish instead; most
        // must land, or the loop tests nothing.
        Assert.True(landed * 2 >= planned, $"only {landed} of {planned} planned kills landed");
    }

    /// <summary>A clean run over a fresh store: it must match the oracle too, and it counts each
    /// category's mutations (and how long a run takes) for the kill plan. The store is reset after.</summary>
    internal static async Task<Dictionary<string, long>> CountAsync(CrashHarness h)
    {
        var launch = await h.RunAsync(h.Spec());
        var expected = await CrashHarness.OracleAsync(h.Seed, h.Batches);
        if (!launch.Done || expected != await File.ReadAllTextAsync(Path.Combine(h.Root, "views.txt")))
        {
            h.Fail("an uninterrupted run with a store does not match the oracle");
        }

        var counts = launch.Counts;
        h.Note("mutations: " + string.Join(", ", counts.Select(c => $"{c.Key} {c.Value}")));
        counts["elapsed-ms"] = (long)launch.Elapsed.TotalMilliseconds;
        h.Reset();
        return counts;
    }

    internal static List<MutationCategory> Categories(Dictionary<string, long> counts) =>
        [.. Enum.GetValues<MutationCategory>().Where(c => c != MutationCategory.Other && counts.GetValueOrDefault(Key(c)) > 0)];

    internal static string Key(MutationCategory c) => c.ToString().ToLowerInvariant();

    /// <summary>
    /// A launch whose fault point never came: lower the category's count to what that launch
    /// reached, so the next point is drawn within it. A background compaction's mutations depend on
    /// timing: the count run can see hundreds and a later run on a slower machine far fewer, and
    /// points drawn from the first count can all miss.
    /// </summary>
    internal static void Reached(Dictionary<string, long> counts, Launch launch, MutationCategory category)
    {
        if (launch.Counts.TryGetValue(Key(category), out var reached) && reached > 0 && reached < counts[Key(category)])
        {
            counts[Key(category)] = reached;
        }
    }

    internal static int? Workers(CrashConfig config, Random r) =>
        config.RestartWorkers is { Length: > 0 } ws ? ws[r.Next(ws.Length)] : null;

    /// <summary>A child that never ends is killed at the limit, and the failure prints what it had written: here one
    /// whose every sync sleeps, given up on once it has restored.</summary>
    [Fact]
    public async Task AChildThatNeverEnds_FailsWithWhatItWrote()
    {
        using var h = new CrashHarness(Config("serial runs, snapshot every batch"), PrSeed);
        using var giveUp = new CancellationTokenSource();
        h.GiveUp = giveUp.Token;
        h.ChildWrote = text =>
        {
            if (text.Contains("restored 0", StringComparison.Ordinal))
            {
                giveUp.Cancel();
            }
        };
        var e = await Assert.ThrowsAsync<TimeoutException>(() => h.RunAsync(h.Spec(s => s with { Fault = CrashFault.Slow, SlowMs = 600_000 })));
        Assert.Contains("having written:\nrestored 0", e.Message.ReplaceLineEndings("\n"), StringComparison.Ordinal);
        var pid = System.Text.RegularExpressions.Regex.Match(e.Message, @"  pid (\d+) killed after").Groups[1].Value;
        Assert.NotEmpty(pid);
        if (!OperatingSystem.IsWindows())
        {
            Assert.Matches($@"processes when it was killed:\s+PID .*\n(.*\n)*\s*{pid} .*dotnet", e.Message);
        }
    }

    /// <summary>The process listing is taken before a stuck child is killed, so a listing that never ends must not
    /// hold that up.</summary>
    [Fact]
    public async Task ACommandThatNeverEnds_IsGivenUpOn()
    {
        var limit = TimeSpan.FromMilliseconds(200);
        var run = OperatingSystem.IsWindows()
            ? CrashHarness.OutputAsync(limit, "ping", "-n", "120", "127.0.0.1")
            : CrashHarness.OutputAsync(limit, "sleep", "120");
        await Assert.ThrowsAsync<TimeoutException>(() => run.WaitAsync(TimeSpan.FromSeconds(60)));
        Assert.True(run.IsCompleted, "the command was still being read after 60 s");
    }

    /// <summary>A finished store that does not verify fails with what a second look found: whether the pointer is
    /// there by name, which the verifier's one listing cannot say.</summary>
    [Fact]
    public async Task AStoreThatDoesNotVerify_FailsWithWhatASecondLookFound()
    {
        using var h = new CrashHarness(Config("serial runs, snapshot every batch"), PrSeed, batches: 2);
        await h.FinishAsync();
        var pointer = Path.Combine(h.Store, "current.txt");
        await File.WriteAllTextAsync(pointer, "damaged");
        var e = await Assert.ThrowsAsync<CrashLoopException>(h.CheckFinishedAsync);
        Assert.Contains("current.txt by name: exists", e.Message, StringComparison.Ordinal);
        Assert.Contains("listed again: current.txt is there", e.Message, StringComparison.Ordinal);
        Assert.Contains("current.txt holds: " + Convert.ToHexString("damaged"u8), e.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("could not look further", e.Message, StringComparison.Ordinal);

        File.Delete(pointer);
        e = await Assert.ThrowsAsync<CrashLoopException>(h.CheckFinishedAsync);
        Assert.Contains("current.txt by name: does not exist", e.Message, StringComparison.Ordinal);
        Assert.Contains("listed again: no current.txt", e.Message, StringComparison.Ordinal);
        Assert.Contains("verified again: current.txt: missing", e.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("could not look further", e.Message, StringComparison.Ordinal);
        output.WriteLine(e.Message);
    }

    /// <summary>
    /// Every launch is killed in its first snapshot, so none ever commits, and the last finishes the stream from the
    /// journal or the WAL alone (issue #185). The store has snapshot directories and no <c>current.txt</c>, and
    /// nothing is wrong with it. Killed in the operator files, and at the pointer's own write, when the snapshot is
    /// complete but for it.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task NoSnapshotEverCommits_TheFinishedStoreIsWhole(bool wal, bool atPointer)
    {
        // The stream layout: its first files are the snapshot directory's own, not runs.
        var config = new CrashConfig(wal ? "WAL stream, snapshot every 2" : "serial stream, journal + snapshot every 2", Wal: wal, Runs: false, Journal: !wal, SnapshotEvery: 2);
        using var h = new CrashHarness(config, PrSeed, batches: 4);
        var pointer = Path.Combine(h.Store, "current.txt");
        var at = 12;
        if (atPointer)
        {
            at = await PointerMutationAsync(h);
        }

        for (var i = 0; ; i++)
        {
            Assert.True(i < 10, "the stream never finished\n" + h.Log);
            var launch = await h.RunAsync(h.Spec(s => s with { Fault = CrashFault.Kill, Category = MutationCategory.Checkpoint, At = at }));
            Assert.False(File.Exists(pointer), "a snapshot committed\n" + h.Log);
            if (launch.Done)
            {
                break;
            }

            if (atPointer && i == 0)
            {
                // Once is enough: a later launch's snapshot takes other mutations, and is killed in its files.
                Assert.EndsWith("current.txt", launch.Fault, StringComparison.Ordinal);
                at = 12;
            }
        }

        Assert.False(File.Exists(pointer), "a snapshot committed\n" + h.Log);
        Assert.NotEmpty(Directory.GetDirectories(h.Store, "snap-*"));
        Assert.Equal(atPointer, Directory.GetDirectories(h.Store, "snap-*").Any(d => File.Exists(Path.Combine(d, "manifest.json"))));
        await h.FinishAsync();
        output.WriteLine(h.Log);

        if (wal)
        {
            // All of it was in the WAL, so without that nothing is whole: emptied, or gone.
            Directory.Delete(h.WalDir, recursive: true);
            Directory.CreateDirectory(h.WalDir);
            var e = await Assert.ThrowsAsync<CrashLoopException>(h.CheckFinishedAsync);
            Assert.Contains("the finished WAL store has no manifest.json", e.Message, StringComparison.Ordinal);
            Directory.Delete(h.WalDir);
            e = await Assert.ThrowsAsync<CrashLoopException>(h.CheckFinishedAsync);
            Assert.Contains("the finished WAL store has no manifest.json", e.Message, StringComparison.Ordinal);
        }
    }

    // Which checkpoint mutation of a first launch writes the pointer: found by killing at later and later ones.
    private static async Task<int> PointerMutationAsync(CrashHarness h)
    {
        var (low, high) = (1, 4096);
        while (low < high)
        {
            // The first mutation after which the pointer is there, less one.
            var mid = (low + high) / 2;
            await h.RunAsync(h.Spec(s => s with { Fault = CrashFault.Kill, Category = MutationCategory.Checkpoint, At = mid }));
            (low, high) = File.Exists(Path.Combine(h.Store, "current.txt")) ? (low, mid) : (mid + 1, high);
            h.Reset();
        }

        return low - 1;
    }

    /// <summary>A pointer that was there and is gone fails: at the next launch, before it can write a new one, and at the
    /// end, even when the whole store is gone and there is nothing left to verify.</summary>
    [Fact]
    public async Task ALostPointer_Fails()
    {
        const string Gone = "was there after an earlier launch, and is gone";
        using var h = new CrashHarness(Config("WAL runs, snapshot every 2"), PrSeed, batches: 2);
        await h.FinishAsync();
        File.Delete(Path.Combine(h.Store, "current.txt"));
        var e = await Assert.ThrowsAsync<CrashLoopException>(() => h.RunAsync(h.Spec()));
        Assert.Contains(Gone, e.Message, StringComparison.Ordinal);
        e = await Assert.ThrowsAsync<CrashLoopException>(h.CheckFinishedAsync);
        Assert.Contains(Gone, e.Message, StringComparison.Ordinal);

        Directory.Delete(h.Store, recursive: true);
        e = await Assert.ThrowsAsync<CrashLoopException>(h.CheckFinishedAsync);
        Assert.Contains(Gone, e.Message, StringComparison.Ordinal);
    }
}

/// <summary>Real-process crash loops: a full disk in each category (see <see cref="CrashLoopTests"/>).</summary>
[Trait("Category", "CrashLoops")]
public sealed class CrashDiskFullTests(ITestOutputHelper output)
{
    /// <summary>
    /// A full disk (ENOSPC on every write from a seeded mutation on, until the child frees space)
    /// in each category the configuration writes: a checkpoint, a journal append, a WAL segment, a
    /// spill, a compaction. The failure must surface as the full disk it is (not as damage, or
    /// another error), the last commit must still verify, and the run must finish oracle-equal: in
    /// the same process when the commit failed (it retries once there is room), after a restart
    /// when a step's spill failed, and untouched when only a background compaction failed (the next
    /// checkpoint drops the merge). Every other attempt stops the child right after a retried commit
    /// reports success, so the next restore proves the retry wrote what it reported (a retry that
    /// returned early with nothing written is otherwise covered up by the next batch's commit).
    /// </summary>
    [Theory]
    [MemberData(nameof(CrashLoopTests.ConfigNames), MemberType = typeof(CrashLoopTests))]
    public async Task DiskFull_FailsLoudly_AndRecovers(string config)
    {
        foreach (var seed in CrashLoopTests.Seeds())
        {
            using var h = new CrashHarness(CrashLoopTests.Config(config), seed);
            var counts = await CrashLoopTests.CountAsync(h);
            var r = new Random(seed ^ 0x5eed);
            foreach (var category in CrashLoopTests.Categories(counts))
            {
                var tripped = 0;
                for (var attempt = 0; attempt < (CrashLoopTests.Nightly ? 3 : 1) || (tripped == 0 && attempt < 6); attempt++)
                {
                    var at = r.Next(1, (int)Math.Min(int.MaxValue, counts[CrashLoopTests.Key(category)]) + 1);
                    var stop = (attempt + (int)category) % 2 == 0;
                    var launch = await h.RunAsync(h.Spec(s => s with { Fault = CrashFault.Full, Category = category, At = at, StopAfterRetry = stop }));
                    if (launch.Fault is null)
                    {
                        CrashLoopTests.Reached(counts, launch, category);
                    }
                    else
                    {
                        tripped++;
                        foreach (var e in launch.Errors.Where(e => !e.Contains("No space left on device", StringComparison.Ordinal)))
                        {
                            h.Fail($"a full disk surfaced as another error: {e}");
                        }
                    }

                    if (launch.ExitCode == CrashChild.ExitFaultedBatch || !launch.Done)
                    {
                        await h.FinishAsync();
                    }
                    else
                    {
                        await h.CheckFinishedAsync();
                    }

                    h.Reset();
                }

                Assert.True(tripped > 0, $"no full-disk fault tripped in {category}\n{h.Log}");
            }

            output.WriteLine(h.Log);
        }
    }
}

/// <summary>Real-process crash loops: a read-only store, slow storage, the WAL's two-store commit (see <see cref="CrashLoopTests"/>).</summary>
[Trait("Category", "CrashLoops")]
public sealed class CrashStorageTests(ITestOutputHelper output)
{
    /// <summary>
    /// A store that turns read-only (a real chmod) before a commit: the commit fails loudly, the
    /// last commit verifies, and once write access is back the same runner commits and finishes
    /// oracle-equal. And a restart over a read-only store: the restore only reads, so it succeeds,
    /// and the first commit is what fails. The WAL is left out: opening a WAL writes its manifest.
    /// </summary>
    [Theory]
    [MemberData(nameof(CrashLoopTests.ConfigNames), MemberType = typeof(CrashLoopTests))]
    public async Task ReadOnlyStore_FailsTheCommit_AndRecovers(string config)
    {
        var c = CrashLoopTests.Config(config);
        if (c.Wal || Environment.IsPrivilegedProcess || OperatingSystem.IsWindows())
        {
            return; // root ignores the mode bits; the read-only store is a chmod, Unix only
        }

        foreach (var seed in CrashLoopTests.Seeds())
        {
            using var h = new CrashHarness(c, seed);
            var r = new Random(seed ^ 0x0d0);

            // Mid-run.
            var batch = r.Next(1, h.Batches);
            var launch = await h.RunAsync(h.Spec(s => s with { Fault = CrashFault.ReadOnly, ReadOnlyBatch = batch }));
            ExpectRefusedCommit(h, launch);
            await h.CheckFinishedAsync();
            h.Reset();

            // From a restart.
            var stop = r.Next(1, h.Batches);
            await h.RunAsync(h.Spec(s => s with { StopAfter = stop }));
            CrashChild.SetWritable(h.Store, false);
            launch = await h.RunAsync(h.Spec(s => s with { Fault = CrashFault.ReadOnly, ReadOnlyBatch = stop }));
            if (launch.Restored is null)
            {
                h.Fail("the restore from a read-only store failed");
            }

            ExpectRefusedCommit(h, launch);
            await h.CheckFinishedAsync();
            output.WriteLine(h.Log);
        }

        static void ExpectRefusedCommit(CrashHarness h, Launch launch)
        {
            if (!launch.Done || !launch.Errors.Any(e => e.StartsWith("error commit ", StringComparison.Ordinal)
                && (e.Contains("UnauthorizedAccessException", StringComparison.Ordinal) || e.Contains("denied", StringComparison.Ordinal))))
            {
                h.Fail("a commit to a read-only store was not refused as a permission error");
            }
        }
    }

    /// <summary>
    /// Slow storage: every fsync takes 25 ms longer, and the parent kills the child on a seeded timer,
    /// so most kills land inside a sync, a checkpoint or a restore rather than at a mutation
    /// boundary. A timer kill does not replay exactly; the log names each delay.
    /// </summary>
    [Theory]
    [InlineData("serial runs, snapshot every batch")]
    [InlineData("parallel runs, managed traces (compaction), journal + snapshot every 2")]
    [InlineData("WAL runs, snapshot every 2")]
    public async Task SlowStorage_TimerKills_RecoverToTheOracle(string config)
    {
        foreach (var seed in CrashLoopTests.Seeds())
        {
            using var h = new CrashHarness(CrashLoopTests.Config(config), seed);
            var slow = h.Spec(s => s with { Fault = CrashFault.Slow, SlowMs = 25 });
            var clean = await h.RunAsync(slow);
            await h.CheckFinishedAsync();
            h.Reset();
            var r = new Random(seed ^ 0x510);
            var killed = 0;
            for (var i = 0; i < CrashLoopTests.KillsPerLoop; i++)
            {
                var launch = await h.RunAsync(slow, TimeSpan.FromMilliseconds(r.Next(150, Math.Max(200, (int)clean.Elapsed.TotalMilliseconds))));
                if (launch.KilledByParent)
                {
                    killed++;
                }
                else if (launch.Done)
                {
                    await h.CheckFinishedAsync();
                    h.Reset();
                }
            }

            await h.FinishAsync();
            output.WriteLine(h.Log);
            Assert.True(killed > 0, "no timer kill landed");
        }
    }

    /// <summary>
    /// A real full disk: the store (and the spill directory) on a small volume filled but for
    /// 256 KiB, so a real write fails with ENOSPC. The child frees space (deletes the ballast) and
    /// goes on, in-process for a commit, after a restart for a step's spill; the views must equal the
    /// uninterrupted run. Skipped (and says so) where no small volume can be made without root.
    /// </summary>
    [Theory]
    [InlineData("serial runs, snapshot every batch")]
    [InlineData("serial runs, forced spill, snapshot every batch")]
    [InlineData("parallel stream, snapshot every batch")]
    [InlineData("WAL runs, snapshot every 2")]
    public async Task RealFullDisk_FailsLoudly_AndRecovers(string config)
    {
        using var volume = SmallVolume.TryCreate(64, out var why);
        if (volume is null)
        {
            output.WriteLine($"skipped: no small volume ({why})");
            return;
        }

        using var h = new CrashHarness(CrashLoopTests.Config(config), CrashLoopTests.PrSeed, under: volume.Mount);
        var ballast = volume.Fill(256 << 10);
        var launch = await h.RunAsync(h.Spec(s => s with { Fault = CrashFault.RealFull, Ballast = ballast }));
        if (launch.Fault is null)
        {
            h.Fail("the volume never filled");
        }

        if (launch.ExitCode == CrashChild.ExitFaultedBatch)
        {
            await h.FinishAsync();
        }
        else
        {
            await h.CheckFinishedAsync();
        }

        output.WriteLine(h.Log);
    }

    /// <summary>
    /// The WAL's two stores commit separately: the snapshot, then the WAL manifest. A kill after the
    /// snapshot's pointer moved (here, at its first prune delete) and before the manifest records the
    /// segment it closed left a snapshot ahead of every tick the WAL records, which the next open
    /// refused as a stranger's store. The manifest is now written first.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task Wal_KillAfterTheSnapshotCommits_Reopens(int delete)
    {
        using var h = new CrashHarness(CrashLoopTests.Config("WAL runs, snapshot every 2"), CrashLoopTests.PrSeed);
        var launch = await h.RunAsync(h.Spec(s => s with { Fault = CrashFault.Kill, Category = MutationCategory.Checkpoint, Op = DbspNet.Persistence.IO.Local.LocalFileOp.Delete, At = delete }));
        Assert.True(launch.Killed, h.Log);
        await h.FinishAsync();
    }

    /// <summary>
    /// docs/design-memory-limits.md, D5: the checkpoint marker is a file mutation the loops kill at (a kill lands
    /// just before the mutation it names). Killed at the marker's write (the run's first checkpoint mutation), no
    /// marker exists yet and nothing is reported. Killed at the next mutation, or at the marker's removal (a delete
    /// right after the commit), the restart holds the recovery contract and its restore reports the leftover, as an
    /// incomplete checkpoint of unknown cause, once.
    /// </summary>
    [Theory]
    [InlineData(1, false, false)]
    [InlineData(2, false, true)]
    [InlineData(1, true, true)]
    public async Task Kill_AtTheCheckpointMarker_RestartReportsIt(int at, bool atRemoval, bool reported)
    {
        using var h = new CrashHarness(CrashLoopTests.Config("serial runs, snapshot every batch"), CrashLoopTests.PrSeed);
        DbspNet.Persistence.IO.Local.LocalFileOp? op = atRemoval ? DbspNet.Persistence.IO.Local.LocalFileOp.Delete : null;
        var launch = await h.RunAsync(h.Spec(s => s with { Fault = CrashFault.Kill, Category = MutationCategory.Checkpoint, Op = op, At = at }));
        Assert.True(launch.Killed, h.Log);
        Assert.Equal(at == 1, launch.Fault!.Contains(OperationMarkers.Checkpoint, StringComparison.Ordinal));

        var next = await h.RunAsync(h.Spec(s => s with { StopAfter = 1 }));
        if (reported)
        {
            Assert.Contains("ended during the checkpoint of tick ", next.Stderr, StringComparison.Ordinal);
            Assert.Contains("; cause unknown", next.Stderr, StringComparison.Ordinal);
            Assert.DoesNotContain("out of memory", next.Stderr, StringComparison.OrdinalIgnoreCase);
        }
        else
        {
            Assert.DoesNotContain("ended during the", next.Stderr, StringComparison.Ordinal);
        }

        var after = await h.RunAsync(h.Spec(s => s with { StopAfter = 2 }));
        Assert.DoesNotContain("ended during the", after.Stderr, StringComparison.Ordinal);
        await h.FinishAsync();
    }
}

/// <summary>The crash loops' own rules: each must fail when the recovery it checks is broken (see <see cref="CrashLoopTests"/>).</summary>
[Trait("Category", "CrashLoops")]
public sealed class CrashOracleTests
{
    /// <summary>A restart that does not restore lands before the last commit.</summary>
    [Fact]
    public async Task Oracle_ARestartThatSkipsTheRestore_IsCaught()
    {
        using var h = new CrashHarness(CrashLoopTests.Config("serial stream, journal + snapshot every 2"), CrashLoopTests.PrSeed);
        await h.RunAsync(h.Spec(s => s with { StopAfter = 4 }));
        var e = await Assert.ThrowsAsync<CrashLoopException>(() => h.RunAsync(h.Spec(s => s with { SkipRestore = true })));
        Assert.Contains("had been committed", e.Message, StringComparison.Ordinal);
    }

    /// <summary>A restart that restores and then takes one stray row lands on the right tick; only the
    /// view comparison can see it.</summary>
    [Fact]
    public async Task Oracle_AStrayRowAfterRestore_IsCaught()
    {
        using var h = new CrashHarness(CrashLoopTests.Config("serial runs, snapshot every batch"), CrashLoopTests.PrSeed);
        await h.RunAsync(h.Spec(s => s with { StopAfter = 4 }));
        await h.RunAsync(h.Spec(s => s with { StrayRow = true }));
        var e = await Assert.ThrowsAsync<CrashLoopException>(h.CheckFinishedAsync);
        Assert.Contains("finished views differ", e.Message, StringComparison.Ordinal);
    }

    /// <summary>A restore later than any tick drained cannot be a commit of this session.</summary>
    [Fact]
    public async Task Oracle_ARestoreAheadOfEveryDrainedTick_IsCaught()
    {
        using var h = new CrashHarness(CrashLoopTests.Config("serial runs, snapshot every batch"), CrashLoopTests.PrSeed);
        await h.RunAsync(h.Spec(s => s with { StopAfter = 6 }));
        h.ForgetProgressForTest();
        var e = await Assert.ThrowsAsync<CrashLoopException>(() => h.RunAsync(h.Spec()));
        Assert.Contains("no launch drained past", e.Message, StringComparison.Ordinal);
    }
}

/// <summary>Real-process crash loops: a step that throws, recovered in process (docs/design-robustness.md, Phase 3).</summary>
[Trait("Category", "CrashLoops")]
public sealed class CrashStepFaultTests(ITestOutputHelper output)
{
    /// <summary>The runner configurations: the WAL recorder is fail-stop only (a failed step is
    /// recovered by reopening it, covered in process by FailStopTests).</summary>
    public static TheoryData<string> RunnerConfigNames() => new(CrashLoopTests.Configs.Where(c => !c.Wal).Select(c => c.Name));

    /// <summary>
    /// A step throws inside a seeded operator at a seeded tick (on whichever worker gets there
    /// first): the child's runner refuses to go on, recovers in process from the last commit, and
    /// finishes. Every other attempt also kills the child at a seeded file mutation, so the kill lands
    /// before the step fault, in the recovery's own restore, or in a commit after it, and the next
    /// launch restores over a store an in-process recovery wrote to. Every recovery is held to the
    /// restore contract, and the views must equal the uninterrupted run.
    /// </summary>
    /// <remarks>
    /// A launch without a kill must recover: its fault tick is drawn no earlier than any tick its
    /// restore can land on, and every operator steps every tick, so a miss is a recovery bug. The
    /// one exception is a restore past the fault tick, possible only when an earlier launch drained
    /// the last tick and the restore lands there, with no step left to fault; that launch is
    /// skipped. A kill launch recovers only when the kill lands after its fault, which is chance
    /// (44 to 66% per configuration over 100 seeds), so it is counted and not asserted.
    /// </remarks>
    [Theory]
    [MemberData(nameof(RunnerConfigNames))]
    public async Task StepFault_RecoversInProcess_AndSurvivesKills(string config)
    {
        var recoveries = 0;
        var attempts = 0;
        var skipped = 0;
        foreach (var seed in CrashLoopTests.Seeds())
        {
            using var h = new CrashHarness(CrashLoopTests.Config(config), seed);
            var counts = await CrashLoopTests.CountAsync(h);
            var categories = CrashLoopTests.Categories(counts);
            var r = new Random(seed ^ 0x57e9);
            for (var i = 0; i < (CrashLoopTests.Nightly ? 6 : 4); i++)
            {
                attempts++;
                var ticks = (long)h.Batches * CrashWorkload.TicksPerBatch;

                // A restore lands anywhere from the last commit reported to the furthest tick drained
                // (a journaled batch restores past its commit), and a fault below the restore never
                // fires: draw from the furthest, but no later than the last tick, the one a launch with
                // any step left still runs.
                var from = Math.Min(Math.Max(h.Progress.Committed, h.Progress.Reached), ticks - 1);
                var tick = from + r.NextInt64(ticks - from);
                var op = r.Next(1000);
                var kill = i % 2 == 1;
                var category = categories[r.Next(categories.Count)];

                // A launch without a kill finishes and resets the store, so a kill launch starts on a
                // fresh one: here the whole run is left.
                var left = (double)(h.Batches - (h.Progress.Committed / CrashWorkload.TicksPerBatch)) / h.Batches;
                var at = r.Next(1, (int)Math.Max(1, counts[CrashLoopTests.Key(category)] * left) + 1);
                var launch = await h.RunAsync(h.Spec(
                    s => s with
                    {
                        StepFaultTick = tick,
                        StepFaultOp = op,
                        Fault = kill ? CrashFault.Kill : CrashFault.None,
                        Category = kill ? category : null,
                        At = kill ? at : 0,
                    },
                    CrashLoopTests.Workers(h.Config, r)));
                if (launch.Recovered.Any())
                {
                    recoveries++;
                }
                else if (!kill)
                {
                    if (launch.Restored > tick)
                    {
                        skipped++;
                        h.Note($"(restored past the step fault at tick {tick}: no step left to fault)");
                    }
                    else
                    {
                        h.Fail($"a launch without a kill did not recover from its step fault at tick {tick}");
                    }
                }

                if (launch.Done)
                {
                    await h.CheckFinishedAsync();
                    h.Reset();
                }
            }

            await h.FinishAsync(CrashLoopTests.Workers(h.Config, r));
            output.WriteLine(h.Log);
        }

        output.WriteLine($"{recoveries} of {attempts} launches recovered in process ({skipped} restored past the fault)");
    }
}

/// <summary>The nightly's split of the crash loops across jobs (<c>DBSPNET_CRASH_SHARD</c>).</summary>
public sealed class CrashShardTests
{
    [Fact]
    public void TheShards_SplitTheLoopsEvenly_AndCoverEachOnce()
    {
        // .github/workflows/nightly.yml, crash-loops: 2000 programs (10 loops) over 5 shards.
        var all = CrashLoopTests.Seeds(new DbspNetSettings { RandomPrograms = 2000, RandomSeed = 49038439898 }).ToList();
        Assert.Equal(10, all.Count);
        var shards = Enumerable.Range(1, 5)
            .Select(k => CrashLoopTests.Seeds(new DbspNetSettings { RandomPrograms = 2000, RandomSeed = 49038439898, CrashShard = (k, 5) }).ToList())
            .ToList();
        Assert.All(shards, s => Assert.Equal(2, s.Count));
        Assert.Equal(all, shards.SelectMany(s => s).Order());
    }

    [Fact]
    public void AShardPastTheLastLoop_RunsNone()
    {
        var s = new DbspNetSettings { RandomPrograms = 600, RandomSeed = 7 }; // 3 loops
        Assert.Equal([7], CrashLoopTests.Seeds(s with { CrashShard = (1, 5) }));
        Assert.Equal([9], CrashLoopTests.Seeds(s with { CrashShard = (3, 5) }));
        Assert.Empty(CrashLoopTests.Seeds(s with { CrashShard = (4, 5) }));
        Assert.Equal([CrashLoopTests.PrSeed], CrashLoopTests.Seeds(new DbspNetSettings())); // PR CI: one fixed loop
    }
}
