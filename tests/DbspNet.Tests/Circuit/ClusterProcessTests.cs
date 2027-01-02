// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// A cluster of real processes on this host (docs/design-distributed.md, D14). Required:
//   1. after every tick each worker's delta and view is what the same worker of one circuit has, row for row and in the same order;
//   2. a process that fails, ends or never starts ends every other one within a bound, with an error that names it;
//   3. whatever happens, also when the launcher is killed, no process, socket or spill file is left.
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using System.Runtime.InteropServices;
using System.Text;
using DbspNet.Cluster;
using DbspNet.Core.Circuit;
using DbspNet.Sql.Compiler;
using DbspNet.Tests.EndToEnd.RandomPrograms;
using DbspNet.Tests.Persistence.CrashLoops;
using Xunit.Abstractions;
using Layout = DbspNet.Tests.Circuit.CodecExchangeProgramTests.Layout;
using What = DbspNet.Tests.Circuit.ProcessWorkloads.What;

namespace DbspNet.Tests.Circuit;

public sealed class ClusterProcessTests(ITestOutputHelper output) : IDisposable
{
    // Beyond every limit of the cluster's own, so that what fails is one of those.
    private static readonly TimeSpan Patience = TimeSpan.FromMinutes(4);

    // Short where a test waits for them to pass. Silence is long enough for a loaded runner.
    private static readonly ClusterTimes Short = ClusterTimes.Shipped with
    {
        Failed = TimeSpan.FromSeconds(3), Orphaned = TimeSpan.FromSeconds(2), Guard = TimeSpan.FromSeconds(4), Silence = TimeSpan.FromSeconds(6),
    };

    private readonly string _root = Directory.CreateTempSubdirectory("dbspnet-processes-").FullName;
    private readonly List<ProcessIdentity> _processes = []; // of every cluster of the test, guards too
    private readonly List<(int Group, string Line)> _heard = []; // its own lock

    private string Spills => Path.Combine(_root, "spills");

    private string Output => Path.Combine(_root, "output");

    public void Dispose()
    {
        foreach (var process in _processes.Where(p => p.Kill()))
        {
            output.WriteLine($"killed {process}, which the test left");
        }

        Directory.Delete(_root, recursive: true);
    }

    // The test host is not the program to start again: that is the test assembly, by its own Main.
    private static ClusterCommand Own(string? assembly = null) => new(CrashHarness.DotnetHost, [assembly ?? typeof(ClusterProcessTests).Assembly.Location]);

    private ClusterOptions Options(string groups, ProcessWorkloads.Arguments arguments, ClusterTimes? times = null, Func<int, GroupOptions>? of = null) => new()
    {
        Placement = ClusterProgramTests.Placement(groups),
        Workloads = ProcessWorkloads.Make,
        Workload = arguments.Family is null ? ProcessWorkloads.Views : ProcessWorkloads.Random,
        Arguments = arguments.ToString(),
        Output = Output,
        Command = Own(),
        Times = times ?? Short,
        Heard = (group, line) =>
        {
            lock (_heard)
            {
                _heard.Add((group, line));
            }
        },
        Groups = g => of?.Invoke(g) is { } own ? own with { Environment = Spilling(own.Environment) } : new GroupOptions(Spilling(null)),
    };

    // What a group receives goes through a file, so that there is one to leave behind.
    private Dictionary<string, string?> Spilling(IReadOnlyDictionary<string, string?>? more) => new(more ?? new Dictionary<string, string?>())
    {
        ["DBSPNET_BLOCK_SPILL_DIR"] = Spills,
        ["DBSPNET_EXCHANGE_INBOX_MIB"] = "0",
    };

    private ClusterLauncher Start(ClusterOptions options)
    {
        Directory.CreateDirectory(Spills);
        var cluster = ClusterLauncher.Start(options);
        _processes.AddRange(cluster.Groups.Append(cluster.Guard).Select(c => c.Identity!));
        return cluster;
    }

    private string Heard(int group)
    {
        lock (_heard)
        {
            return string.Join("\n", _heard.Where(h => h.Group == group).Select(h => h.Line));
        }
    }

    // On a thread of its own, since the launcher waits. What hangs here fails, and Dispose ends the processes.
    private static void Bounded(Action body)
    {
        Exception? failure = null;
        var thread = new Thread(() => failure = Record.Exception(body)) { IsBackground = true, Name = "cluster-process-test" };
        thread.Start();
        Assert.True(thread.Join(Patience), "the cluster did not come to an end");
        if (failure is not null)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
        }
    }

    private void AssertNothingLeft(ClusterLauncher? cluster = null, TimeSpan patience = default)
    {
        Assert.NotEmpty(_processes);
        Assert.True(SpinWait.SpinUntil(() => _processes.TrueForAll(p => !p.Runs), patience), $"left: {string.Join(", ", _processes.Where(p => p.Runs))}");
        Assert.Empty(Directory.GetFileSystemEntries(Spills));
        if (cluster is not null)
        {
            Assert.Equal(0, cluster.Left);
            AssertNobodyListens(cluster.ControlAddress);
        }
    }

    private static void AssertNobodyListens(IPEndPoint address)
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        Assert.Throws<SocketException>(() => socket.Connect(address));
    }

    private static readonly GroupOptions s_plain = new();

    // ---- the same results ----

    [Theory]
    [InlineData(Layout.Default, "0 1|2 3")]
    [InlineData(Layout.Broadcast, "3|0 1 2")]
    [InlineData(Layout.SomeSpilled, "0|1|2")]
    public void TheViews_AreWhatOneCircuitGives(Layout layout, string groups) => Bounded(() =>
    {
        var compared = Compare(Options(groups, new ProcessWorkloads.Arguments(layout), ClusterTimes.Shipped));
        Assert.Equal(9, compared.Ticks);
        Assert.True(compared.Rows > 1000);
    });

    /// <summary>Programs of several families. One whose tick fails does so in the cluster with the same error.</summary>
    [Fact]
    public void RandomPrograms_AreWhatOneCircuitGives() => Bounded(() =>
    {
        var (rows, failed) = (0, 0);
        foreach (var (family, signed, groups) in new[]
        {
            ("int", false, "0|1"), ("varchar", true, "1 2|0"), ("decimal", false, "0|1|2"), ("double", false, "0 3|1 2"), ("temporal", false, "1|0"), ("edge-decimal", false, "0|1"),
        })
        {
            var seed = Seed(family, signed, fails: family == "edge-decimal");
            var compared = Compare(Options(groups, new ProcessWorkloads.Arguments(Family: family, Seed: seed, Signed: signed), ClusterTimes.Shipped));
            output.WriteLine($"{family} {seed}: {compared}");
            rows += compared.Rows;
            failed += compared.Failed ? 1 : 0;
        }

        Assert.True(rows >= 100, $"{rows}");
        Assert.Equal(1, failed);
    });

    // The first program that says something: whose views hold rows after several ticks, or one of whose ticks fails.
    private static long Seed(string family, bool signed, bool fails)
    {
        for (var seed = 1000L; seed < 1400; seed++)
        {
            var workload = ProcessWorkloads.Make(ProcessWorkloads.Random, new ProcessWorkloads.Arguments(Family: family, Seed: seed, Signed: signed).ToString());
            var input = workload.Fix();
            using var whole = workload.Compile(ExecutionShape.SingleProcess(2), input);
            var rows = 0;
            var failure = Record.Exception(() =>
            {
                foreach (var tick in input.Ticks)
                {
                    Step(workload, whole, tick);
                    rows += whole.Outputs.Values.Sum(v => v.ShardViews.Sum(s => s.Count()));
                }
            });
            if (fails ? failure is not null : failure is null && rows >= 20)
            {
                return seed;
            }
        }

        throw new InvalidOperationException("the family has no such program");
    }

    private static void Step(IClusterWorkload workload, ParallelCompiledProgram program, TickInput tick)
    {
        foreach (var table in tick.Tables)
        {
            workload.Read(program, tick, table);
        }

        if (tick.Clock is { } clock)
        {
            program.AdvanceClock(clock);
        }

        program.Step();
    }

    private (int Ticks, int Rows, bool Failed) Compare(ClusterOptions options)
    {
        var workload = options.Workloads(options.Workload, options.Arguments);
        using var held = workload as IDisposable;
        using var whole = workload.Compile(ExecutionShape.SingleProcess(options.Placement.Workers), workload.Fix());
        using var cluster = Start(options);
        var (ticks, rows) = (0, 0);
        foreach (var tick in cluster.Input.Ticks)
        {
            if (Record.Exception(() => Step(workload, whole, tick)) is { } expected)
            {
                var failure = Assert.Throws<GroupFailedException>(() => cluster.Tick(tick));
                Assert.EndsWith(": " + ClusterControl.Root(expected).Message, failure.Message, StringComparison.Ordinal);
                AssertNothingLeft(cluster);
                return (ticks, rows, Failed: true);
            }

            var ran = cluster.Tick(tick);
            Assert.Equal(options.Placement.Groups, ran.Groups.Count);
            Assert.All(ran.Groups, g => Assert.Equal(tick.Tables.Select(t => (t.Table, t.Rows!.Value)), g.Tables.Select(t => (t.Table, t.Read))));
            Assert.True(ran is { Ingest: > 0, Step: > 0 } && ran.Seconds >= ran.Groups.Max(g => g.Ingest + g.Step + g.Output));
            foreach (var (name, view) in whole.Outputs)
            {
                for (var w = 0; w < options.Placement.Workers; w++)
                {
                    var (delta, all) = (File.ReadAllLines(ClusterOutput.DeltaPath(Output, tick.Version, name, w)), File.ReadAllLines(ClusterOutput.ViewPath(Output, tick.Version, name, w)));
                    Assert.True(ClusterOutput.Lines(view.ShardDeltas[w], view.Schema.Count).SequenceEqual(delta), $"{name}: worker {w}'s delta differs after {tick.Version}");
                    Assert.True(ClusterOutput.Lines(view.ShardViews[w], view.Schema.Count).SequenceEqual(all), $"{name}: worker {w}'s view differs after {tick.Version}");
                    rows += all.Length;
                }
            }

            ticks++;
        }

        cluster.Stop();
        Assert.All(cluster.Groups, g => Assert.Equal(0, g.ExitCode));
        Assert.Equal(0, cluster.Guard.ExitCode);
        AssertNothingLeft(cluster);
        Assert.Throws<ObjectDisposedException>(cluster.Stop);
        return (ticks, rows, Failed: false);
    }

    // ---- what is read ----

    /// <summary>A group that reads something else than the others, or than was fixed, fails the tick.</summary>
    [Theory]
    [InlineData(What.ReadsLess, true, "group 1 of the cluster failed: it read 59 rows of version v0 of table f, which had 60 when the cluster started")]
    [InlineData(What.ReadsLess, false, "the groups did not read the same input for tick 1: table f: group 0 read 60 rows, and group 1 59")]
    [InlineData(What.LosesRow, true, "the groups did not read the same input for tick 1: table f: group 0 split rows of weight ")]
    public void AGroupThatReadsSomethingElse_FailsTheTick(What what, bool counted, string why) => Bounded(() =>
    {
        using var cluster = Start(Options("0|1", new ProcessWorkloads.Arguments(Ticks: 1, Counted: counted, Trouble: new(what, 1, "read"))));
        var e = Record.Exception(() => cluster.Tick(cluster.Input.Ticks[0]))!;
        Assert.StartsWith(why, e.Message, StringComparison.Ordinal);
        AssertNothingLeft(cluster);
    });

    /// <summary>The others wait meanwhile, which is no hang, and the time is the input's, not the step's.</summary>
    [Fact]
    public void AGroupThatReadsSlowly_IsWaitedFor() => Bounded(() =>
    {
        using var cluster = Start(Options("0|1", new ProcessWorkloads.Arguments(Ticks: 2, Trouble: new(What.Dawdles, 1, "read", 1))));
        cluster.Tick(cluster.Input.Ticks[0]);
        var ran = cluster.Tick(cluster.Input.Ticks[1]);
        Assert.True(ran.Ingest >= 2, $"{ran.Ingest}");
        Assert.True(ran.Groups[0].Step > ran.Step + 1, $"{ran.Groups[0].Step} {ran.Step}"); // it waited in its step
        cluster.Stop();
        AssertNothingLeft(cluster);
    });

    /// <summary>The groups would read theirs, whatever this one says.</summary>
    [Fact]
    public void ATickThatIsNotTheNext_IsRefused_AndOneWhoseOutputCannotBeHeardIsNot() => Bounded(() =>
    {
        var options = Options("0|1", new ProcessWorkloads.Arguments(Ticks: 2)) with { Heard = (_, _) => throw new IOException("a test's ear") };
        var loud = options with { Groups = g => options.Groups!(g) with { Environment = new Dictionary<string, string?>(options.Groups(g).Environment!) { ["DBSPNET_SPILL"] = "on", ["DBSPNET_BLOCK_CACHE_MIB"] = "1" } } }; // says so
        using var cluster = Start(loud);
        Assert.Throws<ArgumentException>(() => cluster.Tick(cluster.Input.Ticks[0] with { Clock = 1 }));
        Assert.Throws<ArgumentException>(() => cluster.Tick(cluster.Input.Ticks[1]));
        cluster.Tick(cluster.Input.Ticks[0]);
        Assert.Throws<ArgumentException>(() => cluster.Tick(cluster.Input.Ticks[0]));
        cluster.Tick(cluster.Input.Ticks[1]);
        Assert.Throws<ArgumentException>(() => cluster.Tick(cluster.Input.Ticks[1]));
        var e = Assert.Throws<InvalidOperationException>(cluster.Stop);
        Assert.EndsWith("a test's ear", e.Message, StringComparison.Ordinal);
        AssertNothingLeft(cluster);
    });

    // ---- a group that ends ----

    public static TheoryData<What, string, int, string> Troubles => new()
    {
        { What.Dies, "compile", 0, "its process" },
        { What.Throws, "compile", 0, "a test's trouble" },
        { What.Dies, "read", 1, "its process" },
        { What.Dies, "step", 1, "its process" },
        { What.Throws, "step", 1, "a test's trouble" },
        { What.Dies, "write", 1, "its process" },
    };

    /// <summary>Killed while it starts, and before, in and after a tick.</summary>
    [Theory]
    [MemberData(nameof(Troubles))]
    public void AGroupThatEnds_EndsTheOthers(What what, string where, int tick, string why) => Bounded(() =>
    {
        var began = Stopwatch.GetTimestamp();
        var e = Assert.Throws<GroupFailedException>(() =>
        {
            using var cluster = Start(Options("0|1|2", new ProcessWorkloads.Arguments(Ticks: 3, Trouble: new(what, 1, where, tick))));
            cluster.Tick(cluster.Input.Ticks[0]);
            Assert.Equal(3, Directory.GetDirectories(Spills).Length); // there is something to leave
            began = Stopwatch.GetTimestamp();
            cluster.Tick(cluster.Input.Ticks[1]);
        });
        Assert.InRange(Stopwatch.GetElapsedTime(began), TimeSpan.Zero, TimeSpan.FromSeconds(60));
        Assert.Equal(1, e.Group);
        Assert.StartsWith("group 1 of the cluster failed: " + why, e.Message, StringComparison.Ordinal);
        if (what == What.Dies)
        {
            Assert.Contains($" ended with exit code {Killed}", e.Message, StringComparison.Ordinal);
        }

        Assert.All((int[])[0, 2], g => Assert.Contains($"group {g} stops: group 1 of the cluster failed: ", Heard(g), StringComparison.Ordinal));
        if (_processes.Count > 0) // it came to a tick
        {
            AssertNothingLeft();
        }

        Assert.Empty(Directory.GetFileSystemEntries(Spills));
    });

    private static string Killed => OperatingSystem.IsWindows() ? "-1" : "137 (signal 9)";

    /// <summary>Between two ticks the others end at once, and do not wait for the next.</summary>
    [Fact]
    public void AGroupKilledBetweenTicks_EndsTheOthers_AndFailsWhatComesNext() => Bounded(() =>
    {
        foreach (var stop in (bool[])[false, true])
        {
            _processes.Clear();
            using var cluster = Start(Options("0|1|2", new ProcessWorkloads.Arguments(Ticks: 2)));
            cluster.Tick(cluster.Input.Ticks[0]);
            Assert.True(cluster.Groups[2].Identity!.Kill());
            Assert.All(cluster.Groups, g => Assert.True(g.Ended(TimeSpan.FromSeconds(30)), $"{g} goes on"));
            Assert.Contains("group 0 stops: group 2 of the cluster failed: its process ", Heard(0), StringComparison.Ordinal);
            var e = Assert.Throws<GroupFailedException>(() =>
            {
                if (stop)
                {
                    cluster.Stop();
                }
                else
                {
                    cluster.Tick(cluster.Input.Ticks[1]);
                }
            });
            Assert.Equal(2, e.Group);
            Assert.Contains($" ended with exit code {Killed}", e.Message, StringComparison.Ordinal);
            AssertNothingLeft(cluster);
        }
    });

    /// <summary>A worker that does not come back from its operator cannot be stopped, so its process is killed.</summary>
    [Fact]
    public void AGroupThatCannotStop_IsKilled() => Bounded(() =>
    {
        using var cluster = Start(Options("0|1", new ProcessWorkloads.Arguments(Ticks: 1, Trouble: new(What.Hangs, 1, "step"))));
        var ticks = new Thread(() => Record.Exception(() => cluster.Tick(cluster.Input.Ticks[0]))) { IsBackground = true };
        ticks.Start();
        Thread.Sleep(500);
        Assert.True(ticks.IsAlive);
        cluster.Dispose();
        Assert.True(ticks.Join(HangGuard.Timeout));
        AssertNothingLeft(cluster);
    });

    /// <summary>A process that is stopped says nothing. The others are told that it was it, and it is killed.</summary>
    [Fact]
    public void AStoppedGroup_IsSilent_AndIsKilled() => Bounded(() =>
    {
        using var cluster = Start(Options("0|1", new ProcessWorkloads.Arguments(Ticks: 2)));
        cluster.Tick(cluster.Input.Ticks[0]);
        Suspend(cluster.Groups[0].Pid);
        var e = Assert.Throws<GroupFailedException>(() => cluster.Tick(cluster.Input.Ticks[1]));
        Assert.Equal("group 0 of the cluster failed: nothing was heard of it for 6 s", e.Message);
        Assert.Contains("group 1 stops: group 0 of the cluster failed: nothing was heard of it", Heard(1), StringComparison.Ordinal);
        AssertNothingLeft(cluster);
    });

    /// <summary>Nor does one that is stopped end when the cluster does. It is the one that is named, though on macOS .NET sees no other end either while it is stopped.</summary>
    [Fact]
    public void AGroupThatDoesNotEnd_IsNamedByStop() => Bounded(() =>
    {
        using var cluster = Start(Options("0|1|2", new ProcessWorkloads.Arguments(Ticks: 1), Short with { Stop = TimeSpan.FromSeconds(3) }));
        cluster.Tick(cluster.Input.Ticks[0]);
        Suspend(cluster.Groups[1].Pid);
        var e = Assert.Throws<GroupFailedException>(cluster.Stop);
        Assert.Equal($"group 1 of the cluster failed: its process {cluster.Groups[1].Pid} did not end within 3 s, and was killed", e.Message);
        AssertNothingLeft(cluster);
    });

    private static void Suspend(int pid)
    {
        if (OperatingSystem.IsWindows())
        {
            using var process = Process.GetProcessById(pid);
            Assert.Equal(0, NtSuspendProcess(process.SafeHandle));
            return;
        }

        Assert.Equal(0, Signal(pid, OperatingSystem.IsMacOS() ? 17 : 19)); // SIGSTOP
    }

    [DllImport("libc", EntryPoint = "kill")]
    private static extern int Signal(int pid, int signal);

    [DllImport("ntdll", EntryPoint = "NtSuspendProcess")]
    private static extern int NtSuspendProcess(SafeHandle process);

    // ---- one that never starts ----

    /// <summary>A file that is not there, a program that ends at once, and one that never connects.</summary>
    [Fact]
    public void AGroupThatNeverStarts_IsNamed() => Bounded(() =>
    {
        Exception Failure(ClusterCommand command, ClusterTimes times)
        {
            var e = Assert.Throws<GroupFailedException>(() => Start(Options("0|1", new ProcessWorkloads.Arguments(), times, g => g == 1 ? new GroupOptions(Command: command) : s_plain)));
            Assert.Equal(1, e.Group);
            Assert.Empty(Directory.GetFileSystemEntries(Spills));
            return e;
        }

        Assert.StartsWith("group 1 of the cluster failed: its process could not be started: ", Failure(new(Path.Combine(_root, "nothing"), []), Short).Message, StringComparison.Ordinal);

        var began = Stopwatch.GetTimestamp();
        var ended = Failure(new(CrashHarness.DotnetHost, [typeof(ClusterProcessTests).Assembly.Location, "no-such-word"]), ClusterTimes.Shipped).Message;
        Assert.Contains(" ended with exit code 2; the last it wrote to its standard error: ", ended, StringComparison.Ordinal);
        Assert.Contains("usage: ", ended, StringComparison.Ordinal);
        Assert.InRange(Stopwatch.GetElapsedTime(began), TimeSpan.Zero, TimeSpan.FromSeconds(20)); // it does not wait for the time to connect

        Assert.Equal(
            "group 1 of the cluster failed: its process did not connect to the control side within 4 s",
            Failure(new(CrashHarness.DotnetHost, [typeof(ClusterProcessTests).Assembly.Location, LauncherWait]), Short with { Connect = TimeSpan.FromSeconds(4) }).Message);
    });

    internal const string LauncherWait = "cluster-waits";

    // ---- processes that are not alike ----

    /// <summary>Another setting, another build, and another plan.</summary>
    [Fact]
    public void GroupsThatAreNotAlike_DoNotStart() => Bounded(() =>
    {
        string Difference(ProcessWorkloads.Arguments arguments, GroupOptions other)
        {
            var e = Assert.Throws<PlanDisagreementException>(() => Start(Options("0|1", arguments, of: g => g == 1 ? other : s_plain)));
            Assert.Empty(Directory.GetFileSystemEntries(Spills));
            Assert.Contains("group 0 stops: ", Heard(0), StringComparison.Ordinal);
            return e.Message;
        }

        Assert.Contains(
            "setting DBSPNET_SIGNED_INPUTS: ", Difference(new(), new GroupOptions(new Dictionary<string, string?> { ["DBSPNET_SIGNED_INPUTS"] = "on" })), StringComparison.Ordinal);
        Assert.Contains("module DbspNet.Arrow.dll: ", Difference(new(), new GroupOptions(Command: Own(OtherBuild()))), StringComparison.Ordinal);
        Assert.Contains("range rank", Difference(new(Trouble: new(What.CompilesOtherwise, 1, "compile")), s_plain), StringComparison.Ordinal);
    });

    /// <summary>The workload's code runs after the settings were looked at, in the launcher and in a group. The others would not have what it sets.</summary>
    [Fact]
    public void AWorkloadThatSetsTheSettings_IsRefused() => Bounded(() =>
    {
        const string Why = "DbspNetSettings were already resolved";
        var configures = new Dictionary<string, string?> { [ProcessWorkloads.Configures] = "1" };
        var e = Assert.ThrowsAny<Exception>(() => Start(Options("0|1", new(), of: g => g == 1 ? new GroupOptions(configures) : s_plain)));
        Assert.Contains("group 1", e.Message, StringComparison.Ordinal);
        Assert.Contains(Why, Heard(1), StringComparison.Ordinal);
        Assert.Empty(Directory.GetFileSystemEntries(Spills));

        var start = Own().StartInfo(LauncherProcess.Verb);
        start.ArgumentList.Add(System.Text.Json.JsonSerializer.Serialize(new LauncherProcess.Plan("0|1", new(Ticks: 1), Short, Spills)));
        start.Environment[ProcessWorkloads.Configures] = "1"; // and not in its groups', which would refuse in its place
        var said = new System.Collections.Concurrent.ConcurrentQueue<string>();
        using var launcher = new ChildProcess("launcher", start, said.Enqueue, ended: null);
        _processes.Add(launcher.Identity!);
        launcher.CloseInput(); // one that does start stops at once
        Assert.True(launcher.Ended(HangGuard.Timeout));
        var all = string.Join("\n", said);
        Assert.Contains(Why, all, StringComparison.Ordinal);
        Assert.DoesNotContain("processes ", all, StringComparison.Ordinal);
        AssertNothingLeft();
    });

    // This program, but for the id of one of its modules. Returns the test assembly of that copy.
    private string OtherBuild()
    {
        var (from, to) = (AppContext.BaseDirectory, Path.Combine(_root, "other"));
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var copy = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(copy)!);
            File.Copy(file, copy);
        }

        var module = Path.Combine(to, "DbspNet.Arrow.dll");
        var bytes = File.ReadAllBytes(module);
        byte[] id;
        using (var pe = new PEReader(new MemoryStream(bytes)))
        {
            var metadata = pe.GetMetadataReader();
            id = metadata.GetGuid(metadata.GetModuleDefinition().Mvid).ToByteArray();
        }

        bytes[bytes.AsSpan().IndexOf(id)] ^= 1;
        File.WriteAllBytes(module, bytes);
        return Path.Combine(to, Path.GetFileName(typeof(ClusterProcessTests).Assembly.Location));
    }

    // ---- the launcher ends ----

    /// <summary>Between ticks; in one that a worker does not come back from; and with a group that is stopped, which only the guard can end.</summary>
    [Theory]
    [InlineData("idle")]
    [InlineData("hangs")]
    [InlineData("stopped")]
    public void TheLauncherKilled_LeavesNothing(string how) => Bounded(() =>
    {
        Directory.CreateDirectory(Spills);
        var plan = new LauncherProcess.Plan(
            "0|1", new ProcessWorkloads.Arguments(Ticks: 2, Trouble: how == "hangs" ? new(What.Hangs, 1, "step", 1) : null), Short, Spills);
        var start = Own().StartInfo(LauncherProcess.Verb);
        start.ArgumentList.Add(System.Text.Json.JsonSerializer.Serialize(plan));
        foreach (var (name, value) in Spilling(null))
        {
            start.Environment[name] = value;
        }

        var own = Path.Combine(_root, "launcher");
        start.Environment["DBSPNET_BLOCK_SPILL_DIR"] = own;
        (start.Environment["DBSPNET_SPILL"], start.Environment["DBSPNET_BLOCK_CACHE_MIB"]) = ("on", "1"); // so that it has a directory itself, as soon as it starts
        var said = new System.Collections.Concurrent.BlockingCollection<string>();
        using var launcher = new ChildProcess("launcher", start, said.Add, _ => said.CompleteAdding());
        _processes.Add(launcher.Identity!);
        string Until(string word)
        {
            var all = new StringBuilder();
            foreach (var line in said.GetConsumingEnumerable())
            {
                all.AppendLine(line);
                if (line.StartsWith(word, StringComparison.Ordinal))
                {
                    return line;
                }
            }

            throw new InvalidOperationException("the launcher ended: " + all);
        }

        _processes.AddRange(Until("processes ").Split(' ')[1..].Select(p => ProcessIdentity.Of(int.Parse(p, CultureInfo.InvariantCulture))!));
        Assert.Equal(4, _processes.Count); // the launcher, two groups and the guard
        Until(how == "hangs" ? "starts tick 1" : "idle");
        Assert.Equal(2, Directory.GetDirectories(Spills).Length);
        Assert.Contains(Directory.GetDirectories(own), d => d.EndsWith("-" + launcher.Pid, StringComparison.Ordinal));
        if (how == "hangs")
        {
            Thread.Sleep(500);
        }
        else if (how == "stopped")
        {
            Suspend(_processes[1].Pid);
        }

        var began = Stopwatch.GetTimestamp();
        Assert.True(_processes[0].Kill());

        // The groups by themselves, but for one that is stopped; then the guard, when it has seen them end.
        var byThemselves = _processes.GetRange(how == "stopped" ? 2 : 1, how == "stopped" ? 1 : 2);
        Assert.True(SpinWait.SpinUntil(() => byThemselves.TrueForAll(p => !p.Runs), TimeSpan.FromSeconds(30)));
        if (how == "stopped")
        {
            Assert.True(_processes[1].Runs);
        }

        AssertNothingLeft(patience: TimeSpan.FromSeconds(30));
        Assert.Empty(Directory.GetFileSystemEntries(own));
        var took = Stopwatch.GetElapsedTime(began);
        Assert.True(how == "stopped" == took >= Short.Guard, $"{took}"); // it did not wait for what had ended
    });

    /// <summary>A number that another process has by now is not the group's.</summary>
    [Fact]
    public void AnotherProcessWithTheSameNumber_IsNotKilled()
    {
        using var child = new ChildProcess("waits", Own().StartInfo(LauncherWait), heard: null, ended: null);
        var own = child.Identity!;
        Assert.Equal(own, ProcessIdentity.Of(child.Pid));
        Assert.False((own with { Started = own.Started + "0" }).Kill());
        Assert.False(child.Ended(TimeSpan.FromMilliseconds(200)));
        Assert.True(own.Kill());
        Assert.True(child.Ended(HangGuard.Timeout));
        Assert.False(own.Runs);
        Assert.False(own.Kill());
    }

    /// <summary>A process that it started holds its output: nobody waits for that one.</summary>
    [Fact]
    public void AProcessWhoseOutputIsHeld_CanBeDisposed() => Bounded(() =>
    {
        var began = Stopwatch.GetTimestamp();
        var start = OperatingSystem.IsWindows()
            ? new ProcessStartInfo("cmd.exe", "/c start /b ping -n 16 127.0.0.1 & exit 3") { UseShellExecute = false }
            : new ProcessStartInfo("/bin/sh") { ArgumentList = { "-c", "sleep 15 & exit 3" }, UseShellExecute = false };
        var child = new ChildProcess("leaves one", start, heard: null, ended: null);
        Assert.True(child.Ended(HangGuard.Timeout));
        Assert.Equal(3, child.ExitCode);
        child.Dispose();
        Assert.InRange(Stopwatch.GetElapsedTime(began), TimeSpan.Zero, TimeSpan.FromSeconds(10));
    });

    [Theory]
    [InlineData("12 (a b) c) S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 777 20", "777")]
    [InlineData("12 (x) Z 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 777 20", null)]
    [InlineData("12 (x) S 1", null)]
    public void AStartTime_IsReadBehindTheName(string stat, string? started) => Assert.Equal(started, ProcessIdentity.FromStat(stat));

    /// <summary>The guard, by itself: it kills what is left, but not another process with a number of the cluster's, and leaves that one's files.</summary>
    [Fact]
    public void TheGuard_KillsOnlyItsOwn() => Bounded(() =>
    {
        Directory.CreateDirectory(Spills);
        ChildProcess Waits() => new("waits", Own().StartInfo(LauncherWait), heard: null, ended: null);
        using ChildProcess own = Waits(), other = Waits();
        _processes.AddRange([own.Identity!, other.Identity!]);
        var start = Own().StartInfo(ClusterGuard.Verb);
        start.RedirectStandardInput = true;
        using var guard = Process.Start(start)!;
        void Tell(LauncherLine line) => guard.StandardInput.WriteLine(line.ToLine());
        Tell(new LauncherLine(LauncherWord.Guard, Grace: TimeSpan.FromSeconds(1)));
        foreach (var (process, identity) in new[] { (own, own.Identity!), (other, other.Identity! with { Started = "1" }) })
        {
            var spill = Path.Combine(Spills, "dbspnet-spill-" + process.Pid);
            Directory.CreateDirectory(spill);
            File.WriteAllText(Path.Combine(spill, "x"), "x");
            Tell(new LauncherLine(LauncherWord.Started, Process: identity, Spill: spill));
        }

        guard.StandardInput.WriteLine("nothing"); // passed over
        guard.StandardInput.Write("{\"Kind\":\"Sta"); // the launcher is gone, in the middle of a line
        guard.StandardInput.Close();
        Assert.True(guard.WaitForExit((int)HangGuard.Timeout.TotalMilliseconds));
        Assert.Equal(0, guard.ExitCode);
        Assert.True(own.Ended(HangGuard.Timeout));
        Assert.True(other.Identity!.Runs);
        Assert.Equal(["dbspnet-spill-" + other.Pid], Directory.GetDirectories(Spills).Select(d => Path.GetFileName(d)));
        Assert.True(other.Identity!.Kill());
        Assert.True(other.Ended(HangGuard.Timeout));
    });

    // ---- the secret ----

    /// <summary>It is in the line that a group reads, and nowhere that others can: not in arguments, environment or anything that is written, also when a start or a tick fails.</summary>
    [Fact]
    public void TheSecret_IsNowhereToBeSeen() => Bounded(() =>
    {
        using var cluster = Start(Options("0|1", new ProcessWorkloads.Arguments(Ticks: 2, Trouble: new(What.Throws, 1, "step", 1))));
        var secret = cluster.Secret.Reveal().ToArray();
        string[] forms = [Convert.ToBase64String(secret), Convert.ToHexString(secret), string.Join(",", secret), string.Join(", ", secret), BitConverter.ToString(secret)];
        Assert.Equal(32, secret.Length);
        var seen = new StringBuilder();
        foreach (var child in cluster.Groups.Append(cluster.Guard))
        {
            seen.AppendJoin(' ', child.StartInfo.ArgumentList).AppendLine().AppendJoin('\n', child.StartInfo.Environment).AppendLine();
            if (OperatingSystem.IsLinux())
            {
                seen.AppendLine(File.ReadAllText($"/proc/{child.Pid}/cmdline")).AppendLine(File.ReadAllText($"/proc/{child.Pid}/environ"));
            }
        }

        Assert.All(cluster.Groups, g => Assert.Equal([.. Own().Arguments, GroupProcess.Verb], g.StartInfo.ArgumentList));
        cluster.Tick(cluster.Input.Ticks[0]);
        seen.AppendLine(Record.Exception(() => cluster.Tick(cluster.Input.Ticks[1]))!.ToString());
        var spec = new GroupSpec(0, [[0]], 1, "127.0.0.1:1", "w", "", cluster.Input, null, Short, cluster.Secret);
        seen.AppendLine(spec.ToString()).AppendLine(cluster.Secret.ToString()).AppendLine(System.Text.Json.JsonSerializer.Serialize(cluster.Secret));
        seen.AppendLine(Record.Exception(() => GroupSpec.Parse(spec.ToLine()[..^3]))!.ToString()).AppendLine(Record.Exception(() => GroupSpec.Parse(spec.ToLine() + "x"))!.ToString());
        seen.AppendLine(Heard(0)).AppendLine(Heard(1));
        Assert.Contains("a test's trouble", Heard(1), StringComparison.Ordinal); // what is written is in there
        Assert.Contains("***", seen.ToString(), StringComparison.Ordinal);
        Assert.All(forms, f => Assert.DoesNotContain(f, seen.ToString(), StringComparison.OrdinalIgnoreCase));

        // As the group reads it; and another cluster has another.
        Assert.Contains(forms[0], System.Text.RegularExpressions.Regex.Unescape(spec.ToLine()), StringComparison.Ordinal);
        Assert.Equal(secret, GroupSpec.Parse(spec.ToLine()).Secret.Reveal().ToArray());
        Assert.NotEqual(secret, ClusterSecret.New().Reveal().ToArray());
        AssertNothingLeft(cluster);
    });

    /// <summary>What starts no group says so, and is no group.</summary>
    [Fact]
    public void AProcessThatIsToldNothing_Ends() => Bounded(() =>
    {
        foreach (var (line, why) in new[] { (null, "nothing came on the standard input"), ("{}", "is not what starts a group") })
        {
            using var child = new ChildProcess("group", Own().StartInfo(GroupProcess.Verb), heard: null, ended: null);
            if (line is not null)
            {
                child.Say(line);
            }
            else
            {
                child.CloseInput();
            }

            Assert.True(child.Ended(HangGuard.Timeout));
            Assert.Equal(GroupProcess.NotStarted, child.ExitCode);
            Assert.Contains(why, child.HowItEnded().Message, StringComparison.Ordinal);
        }
    });

    /// <summary>Equal lines are equal rows.</summary>
    [Fact]
    public void Lines_TellRowsApart()
    {
        object?[] cells = [null, Text("~"), Text(""), Text("a|"), Text("a"), Text("a\\7c"), Text("1"), 1, 1L, 1.0, 1f, 0.0, -0.0, true, Text("é"), Text("e")];
        var lines = cells.Select(c => Assert.Single(ClusterOutput.Lines(
            [new(new DbspNet.Core.Collections.StructuralRow([c, Text("z")]), new DbspNet.Core.Algebra.Z64(1))], 2))).ToList();
        Assert.Equal(cells.Length, lines.Distinct().Count());

        static object Text(string s) => DbspNet.Sql.TypeSystem.Utf8String.Of(s);
    }
}
