// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// How a cluster comes to its first tick (docs/design-distributed.md, D13). Required, with either control side:
//   1. nothing is compiled before the processes were compared, and no group hears where another is before the plans were;
//   2. a difference fails the start, and the error names the first one;
//   3. so does a group that fails, ends, is late or speaks out of turn, at every step: the error names it, every other one stops in bounded time, and nothing is left;
//   4. no tick runs before the start is over.
// SimulatedCluster starts every cluster this way, so all its tests have the case where nothing goes wrong.
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using DbspNet.Core.Circuit;
using DbspNet.Sql.Compiler;
using Xunit;

namespace DbspNet.Tests.Circuit;

public class ClusterStartUpTests
{
    private const string Count = "SELECT k, COUNT(*) AS n FROM t GROUP BY k";

    // ---- a cluster whose groups compile, listen and connect as real processes do ----

    private sealed class Starting : IDisposable
    {
        private readonly TcpControlServer? _server;
        private readonly TcpGroupTransport?[] _ends;

        public Starting(int groups, bool tcp, ControlTimes? times = null, Func<int, string>? setting = null)
        {
            var placement = new ClusterPlacement([.. Enumerable.Range(0, groups).Select(g => new[] { g })]);
            _ends = new TcpGroupTransport?[groups];
            Programs = new ParallelCompiledProgram?[groups];
            Control = new ClusterControl(groups, kinds: null, times ?? new ControlTimes());
            Agents = [.. Enumerable.Range(0, groups).Select(g => new GroupAgent(new GroupStart
            {
                Group = g,
                Build = () => [new PlanFact("setting", "S", setting?.Invoke(g) ?? "off")],
                Compile = () =>
                {
                    Log.Enqueue($"compile {g}");
                    Compiling?.Invoke(g);
                    Programs[g] = ClusterTests.Compile(
                        placement.Shape(g, () => new GroupExchanges(placement, g, _ends[g] = new TcpGroupTransport(g, groups, 1, TcpNetwork.Secret))), Query(g));
                    return Programs[g]!.Circuit;
                },
                Address = () => _ends[g]!.Address,
                Connect = to =>
                {
                    Log.Enqueue($"connect {g}");
                    Connecting?.Invoke(g);
                    _ends[g]!.Connect([.. to.Select(a => a!)], Links);
                },
                GiveUp = () => _ends[g]!.Dispose(),
            }))];
            if (!tcp)
            {
                Direct = [.. Agents.Select((a, g) => new DirectControl(Control, a, g))];
                return;
            }

            _server = new TcpControlServer(groups, 1, TcpNetwork.Secret, times);
            Clients = [.. Agents.Select((_, g) => new TcpControlClient(g, 1, TcpNetwork.Secret, times))];
            Exception? refused = null;
            var accepts = new Thread(() => refused = Record.Exception(() => _server.Accept(HangGuard.Timeout)));
            accepts.Start();
            try
            {
                Array.ForEach(Clients, c => c.Connect(_server.Address, HangGuard.Timeout));
                accepts.Join();
                Assert.Null(refused);
            }
            catch
            {
                Array.ForEach(Clients, c => c.Dispose());
                _server.Dispose(); // ends the accept
                accepts.Join();
                Control.Dispose();
                throw;
            }
        }

        public ClusterControl Control { get; }

        public GroupAgent[] Agents { get; }

        public DirectControl[] Direct { get; } = [];

        public TcpControlClient[] Clients { get; } = [];

        public ParallelCompiledProgram?[] Programs { get; }

        public ConcurrentQueue<string> Log { get; } = new();

        public Func<int, string> Query { get; init; } = _ => Count;

        public Action<int>? Compiling { get; set; }

        public Action<int>? Connecting { get; set; }

        public TimeSpan Links { get; init; } = HangGuard.Timeout;

        public void End(int group)
        {
            if (Direct.Length > 0)
            {
                Direct[group].Cut(new IOException("its process ended"));
            }
            else
            {
                Clients[group].Cut();
            }
        }

        public void StartUp()
        {
            if (_server is null)
            {
                Control.Attach(Direct);
            }
            else
            {
                _server.Start(Control);
            }

            for (var g = 0; g < Agents.Length; g++)
            {
                if (_server is null)
                {
                    Agents[g].Start(Direct[g]);
                }
                else
                {
                    Clients[g].Start(Agents[g]);
                }
            }

            Control.StartUp();
        }

        public void Dispose()
        {
            Control.Dispose();
            Array.ForEach(Clients, c => c.Dispose());
            _server?.Dispose();
            Array.ForEach(Agents, a => a.Dispose());
            Array.ForEach(Programs, p => p?.Dispose());
            Assert.Equal(0, Clients.Sum(c => c.Left) + (_server?.Left ?? 0));
            Assert.All(_ends, e => Assert.Equal(0, e?.Threads ?? 0));
            Assert.All(Agents, a => Assert.False(a.Busy));
            Assert.All(Agents, a => Assert.Null(a.CleanupFailure));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AGroup_CompilesAndConnects_OnlyWhenAllAgree(bool tcp)
    {
        using var compiles = new ManualResetEventSlim();
        using var cluster = new Starting(3, tcp)
        {
            Compiling = g =>
            {
                if (g == 2)
                {
                    compiles.Wait(HangGuard.Timeout);
                }
            },
        };
        Assert.Contains("has not started up", Assert.Throws<InvalidOperationException>(() => cluster.Control.Tick(0)).Message, StringComparison.Ordinal);
        Exception? thrown = null;
        var starts = new Thread(() => thrown = Record.Exception(cluster.StartUp));
        starts.Start();
        Assert.True(SpinWait.SpinUntil(() => cluster.Programs[0] is not null && cluster.Programs[1] is not null, HangGuard.Timeout));
        Thread.Sleep(50); // whoever does not wait for the third plan connects by now
        Assert.DoesNotContain(cluster.Log, l => l.StartsWith("connect", StringComparison.Ordinal));
        compiles.Set();
        starts.Join();
        Assert.Null(thrown);
        Assert.Equal(["connect 0", "connect 1", "connect 2"], cluster.Log.Skip(3).Order());
        Assert.Empty(cluster.Control.Running);
        for (var tick = 0; tick < 2; tick++)
        {
            Array.ForEach(cluster.Programs, p => p!.Table("t").Insert(1, tick));
            cluster.Control.Tick(0);
        }

        Assert.Equal(2, cluster.Programs[0]!.Circuit.TickCount);
        Assert.Throws<InvalidOperationException>(cluster.Control.StartUp);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ProcessesThatAreNotAlike_CompileNothing(bool tcp)
    {
        using var cluster = new Starting(3, tcp, setting: g => g == 2 ? "on" : "off");
        Assert.Equal(
            "the processes of the cluster are not alike: setting S: off in group 0, on in group 2",
            Assert.Throws<PlanDisagreementException>(cluster.StartUp).Message);
        Assert.Empty(cluster.Log);
        Assert.Throws<DbspPoisonedException>(() => cluster.Control.Tick(0));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void PlansThatDiffer_ConnectNobody(bool tcp)
    {
        using var cluster = new Starting(2, tcp) { Query = g => $"SELECT k, COUNT(*) AS n FROM t WHERE v > {g} GROUP BY k" };
        var message = Assert.Throws<PlanDisagreementException>(cluster.StartUp).Message;
        Assert.StartsWith("the groups of the cluster did not compile the same plan: plan fingerprint: ", message, StringComparison.Ordinal);
        Assert.Equal(2, cluster.Log.Count);
        Assert.All(cluster.Programs, p => Assert.Throws<DbspPoisonedException>(() => p!.Circuit.RunTick(new TickGo(1, 0, default))));
    }

    /// <summary>A group that throws, or whose process ends, while it compiles or connects, and the other waits for it: in its own wait for the word to go on, or in the middle of connecting.</summary>
    [Theory]
    [InlineData("compile", false, false)]
    [InlineData("compile", false, true)]
    [InlineData("compile", true, false)]
    [InlineData("compile", true, true)]
    [InlineData("connect", false, false)]
    [InlineData("connect", false, true)]
    [InlineData("connect", true, false)]
    [InlineData("connect", true, true)]
    public void AGroupThatFailsToStart_IsNamed(string at, bool ends, bool tcp)
    {
        using var cluster = new Starting(3, tcp);
        void Fail(int g)
        {
            if (g != 2)
            {
                return;
            }

            if (!ends)
            {
                throw new InvalidOperationException("no such table");
            }

            cluster.End(2); // and what it still does, nobody hears
            throw new OperationCanceledException();
        }

        if (at == "compile")
        {
            cluster.Compiling = Fail;
        }
        else
        {
            cluster.Connecting = Fail;
        }

        var sw = Stopwatch.StartNew();
        var e = Assert.Throws<GroupFailedException>(cluster.StartUp);
        Assert.Equal((2, (int?)null), (e.Group, e.Peer));
        Assert.Contains(ends ? "its process ended" : "no such table", e.Message, StringComparison.Ordinal);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(20), $"it took {sw.Elapsed}"); // the links' own patience is a minute
        Assert.Empty(cluster.Control.Running);
        Assert.All(cluster.Agents[..2], a => Assert.NotNull(a.Failure));
    }

    /// <summary>A group that the others cannot reach: both it and they say only that, and it is named with the link.</summary>
    [Fact]
    public void AGroupThatDoesNotConnect_IsNamedWithTheLink()
    {
        using var failed = new ManualResetEventSlim();
        using var cluster = new Starting(2, tcp: true, new ControlTimes { Word = TimeSpan.FromMilliseconds(100) })
        {
            Links = TimeSpan.FromMilliseconds(200),
            Connecting = g =>
            {
                if (g == 1)
                {
                    failed.Wait(HangGuard.Timeout); // it hangs
                }
            },
        };
        var releases = new Thread(() =>
        {
            SpinWait.SpinUntil(() => cluster.Control.Failure is not null, HangGuard.Timeout);
            failed.Set();
        });
        releases.Start();
        var e = Assert.Throws<GroupFailedException>(cluster.StartUp);
        releases.Join();
        Assert.Equal((0, (int?)1), (e.Group, e.Peer));
        Assert.Contains("waited for group 1 to connect", e.Message, StringComparison.Ordinal);
    }

    /// <summary>A failure while a group compiles does not wait for that, but disposing it does.</summary>
    [Fact]
    public void AGroupThatCompiles_DoesNotHoldUpTheError()
    {
        using var compiling = new ManualResetEventSlim();
        using var compiles = new ManualResetEventSlim();
        using var cluster = new Starting(2, tcp: true, new ControlTimes { Stop = TimeSpan.FromMilliseconds(50) })
        {
            Compiling = g =>
            {
                if (g == 0)
                {
                    compiling.Set();
                    compiles.Wait(HangGuard.Timeout);
                    return;
                }

                Assert.True(compiling.Wait(HangGuard.Timeout)); // else the other may hear of it before it compiles
                throw new InvalidOperationException("no such table");
            },
        };
        Assert.Equal(1, Assert.Throws<GroupFailedException>(cluster.StartUp).Group);
        Assert.Equal([0], cluster.Control.Running);
        compiles.Set();
        Assert.True(cluster.Agents[0].Stopped(HangGuard.Timeout));
        Assert.DoesNotContain(cluster.Log, l => l.StartsWith("connect", StringComparison.Ordinal));
    }

    /// <summary>A cluster that is disposed while it starts.</summary>
    [Fact]
    public void AStartThatIsNoLongerWanted_Ends()
    {
        using var compiles = new ManualResetEventSlim();
        using var cluster = new Starting(2, tcp: false) { Compiling = _ => compiles.Wait(HangGuard.Timeout) };
        Exception? thrown = null;
        var starts = new Thread(() => thrown = Record.Exception(cluster.StartUp));
        starts.Start();
        Assert.True(SpinWait.SpinUntil(() => cluster.Log.Count == 2, HangGuard.Timeout));
        cluster.Control.Dispose();
        Assert.True(starts.Join(TimeSpan.FromSeconds(20)), "it waits for the groups, which still compile");
        Assert.IsType<ObjectDisposedException>(thrown);
        compiles.Set();
    }

    /// <summary>Nobody told it to stop: it ends all the same, and does not wait as long as it would for the others.</summary>
    [Fact]
    public void AGroupThatIsDisposed_WhileItConnects_GivesUp()
    {
        using var gaveUp = new ManualResetEventSlim();
        using var connects = new ManualResetEventSlim();
        var placement = new ClusterPlacement([0], [1]);
        using var program = ClusterTests.Compile(placement.Shape(0, () => new GroupExchanges(placement, 0, new InMemoryNetwork(2).Connect(0))), Count);
        var heard = new Answers();
        var agent = new GroupAgent(new GroupStart
        {
            Group = 0,
            Build = () => [],
            Compile = () => program.Circuit,
            Connect = _ =>
            {
                connects.Set();
                Assert.True(gaveUp.Wait(HangGuard.Timeout));
                throw new IOException("closed");
            },
            GiveUp = () =>
            {
                gaveUp.Set();
                throw new InvalidOperationException("cleaning up failed"); // which neither ends the process nor hides why the group stopped
            },
        });
        agent.Start(heard);
        agent.Compile();
        agent.Join(new GroupIntroduction(program.Circuit.Signature().Digest(), [null, null]));
        Assert.True(connects.Wait(HangGuard.Timeout));
        agent.Dispose();
        Assert.True(gaveUp.IsSet);
        Assert.Equal("cleaning up failed", agent.CleanupFailure!.Message);
        Assert.Equal("closed", agent.Failure!.Message);
        Assert.Equal(["built", "planned"], heard.Said); // nobody is there to hear that it failed
    }

    /// <summary>A group that is stopped while it compiles has a circuit afterwards, and that is stopped too: nothing runs it any more.</summary>
    [Fact]
    public void AGroupThatIsStopped_WhileItCompiles_StopsWhatItCompiled()
    {
        using var compiling = new ManualResetEventSlim();
        using var compiles = new ManualResetEventSlim();
        var placement = new ClusterPlacement([0], [1]);
        using var program = ClusterTests.Compile(placement.Shape(0, () => new GroupExchanges(placement, 0, new InMemoryNetwork(2).Connect(0))), Count);
        var heard = new Answers();
        using var agent = new GroupAgent(new GroupStart
        {
            Group = 0,
            Build = () => [],
            Compile = () =>
            {
                compiling.Set();
                Assert.True(compiles.Wait(HangGuard.Timeout));
                return program.Circuit;
            },
        });
        agent.Start(heard);
        agent.Compile();
        Assert.True(compiling.Wait(HangGuard.Timeout));
        var reason = new IOException("another group failed");
        agent.Abort(reason);
        compiles.Set();
        Assert.True(SpinWait.SpinUntil(() => heard.Said.Contains("failed"), HangGuard.Timeout));
        Assert.Equal(["built", "failed"], heard.Said);
        Assert.Same(reason, program.Circuit.Fault);
        Assert.Same(reason, agent.Failure);
    }

    /// <summary>The facts do not say whose they are, so whoever sends them checks it: what it compiled, and the connection it speaks over.</summary>
    [Fact]
    public void AGroupThatCompiledForAnother_SaysSo()
    {
        var placement = new ClusterPlacement([0], [1]);
        using var program = ClusterTests.Compile(placement.Shape(0, () => new GroupExchanges(placement, 0, new InMemoryNetwork(2).Connect(0))), Count);
        var heard = new Answers();
        using var agent = new GroupAgent(new GroupStart { Group = 1, Build = () => [], Compile = () => program.Circuit });
        agent.Start(heard);
        agent.Compile();
        Assert.True(SpinWait.SpinUntil(() => heard.Said.Contains("failed"), HangGuard.Timeout));
        Assert.Equal(["built", "failed"], heard.Said);
        Assert.Contains("group 1 compiled the program for group 0", Assert.IsType<PlanDisagreementException>(agent.Failure).Message, StringComparison.Ordinal);

        using var client = new TcpControlClient(1, 1, TcpNetwork.Secret);
        Assert.Throws<PlanDisagreementException>(() => client.Built(Of(0)));
        Assert.Throws<PlanDisagreementException>(() => client.Planned(Of(0), null));
    }

    /// <summary>What a process has loaded and its files can change until it has compiled.</summary>
    [Theory]
    [InlineData("other", "what group 0's process is changed while it compiled: module M")]
    [InlineData("throws", "two builds")]
    public void AProcessThatChanges_WhileItCompiles_IsRefused(string how, string expected)
    {
        var placement = new ClusterPlacement([0], [1]);
        using var program = ClusterTests.Compile(placement.Shape(0, () => new GroupExchanges(placement, 0, new InMemoryNetwork(2).Connect(0))), Count);
        var heard = new Answers();
        var compiled = false;
        using var agent = new GroupAgent(new GroupStart
        {
            Group = 0,
            Build = () => compiled && how == "throws" ? throw new InvalidOperationException("two builds") : [new PlanFact("module", "M", compiled ? "b" : "a")],
            Compile = () =>
            {
                compiled = true;
                return program.Circuit;
            },
        });
        agent.Start(heard);
        agent.Compile();
        Assert.True(SpinWait.SpinUntil(() => heard.Said.Contains("failed"), HangGuard.Timeout));
        Assert.Equal(["built", "failed"], heard.Said);
        Assert.Contains(expected, agent.Failure!.Message, StringComparison.Ordinal);
    }

    /// <summary>A group that is told of another plan than its own fails before it connects, and says so.</summary>
    [Fact]
    public void AGroupThatHearsOfAnotherPlan_ConnectsToNobody()
    {
        var placement = new ClusterPlacement([0], [1]);
        using var program = ClusterTests.Compile(placement.Shape(0, () => new GroupExchanges(placement, 0, new InMemoryNetwork(2).Connect(0))), Count);
        var heard = new Answers();
        var connected = false;
        using var agent = new GroupAgent(new GroupStart { Group = 0, Build = () => [], Compile = () => program.Circuit, Connect = _ => connected = true });
        agent.Start(heard);
        agent.Compile();
        agent.Join(new GroupIntroduction("another", [null, null]));
        Assert.True(SpinWait.SpinUntil(() => heard.Said.Contains("failed"), HangGuard.Timeout));
        Assert.Equal(["built", "planned", "failed"], heard.Said);
        Assert.IsType<PlanDisagreementException>(agent.Failure);
        Assert.False(connected);
    }

    private sealed class Answers : IControlLink
    {
        public ConcurrentQueue<string> Said { get; } = new();

        public void Built(PlanSignature build) => Said.Enqueue("built");

        public void Planned(PlanSignature plan, IPEndPoint? address) => Said.Enqueue("planned");

        public void Ready() => Said.Enqueue("ready");

        public void Done(in TickDone done) => Said.Enqueue("done");

        public void Failed(Exception failure) => Said.Enqueue("failed");

        public void Faulted(Exception failure) => Said.Enqueue("faulted");

        public void Report(long round, GroupReport report, in GroupHealth health) => Said.Enqueue("report");
    }

    // ---- the control side, with groups that only listen ----

    private sealed class Silent : IGroupLink
    {
        public Action? OnCompile { get; init; }

        public Action? OnJoin { get; init; }

        public ConcurrentQueue<string> Heard { get; } = new();

        public GroupIntroduction? Introduction { get; private set; }

        public void Compile()
        {
            Heard.Enqueue("compile");
            OnCompile?.Invoke();
        }

        public void Join(GroupIntroduction introduction)
        {
            Introduction = introduction;
            Heard.Enqueue("join");
            OnJoin?.Invoke();
        }

        public void Go(in TickGo go) => Heard.Enqueue("go");

        public void Ask(long tick, long round)
        {
        }

        public void Mark(long tick, int to)
        {
        }

        public void Abort(Exception reason) => Heard.Enqueue("abort");
    }

    private static PlanSignature Of(int group) => new(group, [new PlanFact("plan", "fingerprint", "a"), new PlanFact(PlanSignature.Collective, "0", "Max")]);

    private static IPEndPoint At(int port) => new(IPAddress.Loopback, port);

    /// <summary>Each step has a limit of its own, from when it began, and the group that is late is named.</summary>
    [Theory]
    [InlineData(0, 10, "it has not said what it is within 10 s")]
    [InlineData(1, 300, "it has not compiled its program within 300 s")]
    [InlineData(2, 40, "it has not connected to the others within 40 s")]
    public void AGroupThatIsLate_IsNamed(int steps, int seconds, string expected)
    {
        var now = 0L;
        var looks = 0L;
        using var control = new ClusterControl(2, kinds: null, new ControlTimes
        {
            Beat = TimeSpan.FromHours(1), // so that no jump of the clock is taken for a standstill
            Stop = TimeSpan.Zero,
            Now = () =>
            {
                Interlocked.Increment(ref looks);
                return Interlocked.Read(ref now);
            },
        });
        Silent[] groups = [new(), new()];
        control.Attach(groups);
        Exception? thrown = null;
        var starts = new Thread(() => thrown = Record.Exception(control.StartUp));
        starts.Start();
        void Heard(string what) => Assert.True(SpinWait.SpinUntil(() => groups.All(g => g.Heard.Contains(what)), HangGuard.Timeout), "waited for " + what);
        control.Built(0, Of(0));
        if (steps > 0)
        {
            Pass(9); // which the next step is not charged
            control.Built(1, Of(1));
            Heard("compile");
            control.Planned(0, Of(0), At(1000));
        }

        if (steps > 1)
        {
            Pass(299);
            control.Planned(1, Of(1), At(1001));
            Heard("join");
            Assert.Equal([At(1000), At(1001)], groups[1].Introduction!.Addresses);
            Assert.Equal(Of(1).Digest(), groups[1].Introduction!.Agreed);
            control.Ready(0);
        }

        Pass(seconds - 1);
        Assert.Null(control.Failure);
        Pass(1);
        Assert.True(starts.Join(HangGuard.Timeout));
        Assert.Equal($"group 1 of the cluster failed: {expected}", Assert.IsType<GroupFailedException>(thrown).Message);
        Assert.All(groups, g => Assert.Contains("abort", g.Heard));

        // Once the step has begun, and until somebody has seen it.
        void Pass(int count)
        {
            Seen();
            Interlocked.Add(ref now, count * Stopwatch.Frequency);
            Seen();
        }

        void Seen()
        {
            var before = Interlocked.Read(ref looks);
            SpinWait.SpinUntil(() => Interlocked.Read(ref looks) >= before + 2 || control.Failure is not null, HangGuard.Timeout);
        }
    }

    [Theory]
    [InlineData("planned before built")]
    [InlineData("ready before built")]
    [InlineData("built twice")]
    [InlineData("done before the first tick")]
    public void AGroupThatSpeaksOutOfTurn_HasFailed(string how)
    {
        using var control = new ClusterControl(2, kinds: null, new ControlTimes { Stop = TimeSpan.Zero });
        Silent[] groups = [new(), new()];
        control.Attach(groups);
        switch (how)
        {
            case "planned before built":
                control.Planned(1, Of(1), At(1));
                break;
            case "ready before built":
                control.Ready(1);
                break;
            case "built twice":
                control.Built(1, Of(1));
                Assert.Null(control.Failure);
                control.Built(1, Of(1));
                break;
            default:
                control.Done(1, new TickDone(0, []));
                break;
        }

        Assert.Equal(1, Assert.Throws<GroupFailedException>(control.StartUp).Group);
        Assert.All(groups, g => Assert.Equal(["abort"], g.Heard));
    }

    /// <summary>A group that answers before it was told, while another one hears it: what it says cannot be so.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AGroupThatAnswersBeforeItIsTold_HasFailed(bool ready)
    {
        ClusterControl? control = null;
        Silent[] groups =
        [
            new() { OnCompile = () => control!.Planned(ready ? 0 : 1, Of(0), At(1)), OnJoin = () => control!.Ready(1) },
            new() { OnCompile = () => control!.Planned(1, Of(1), At(2)) },
        ];
        using (control = new ClusterControl(2, kinds: null, new ControlTimes { Stop = TimeSpan.Zero }))
        {
            control.Attach(groups);
            control.Built(0, Of(0));
            control.Built(1, Of(1));
            var e = Assert.Throws<GroupFailedException>(control.StartUp);
            Assert.Equal(1, e.Group);
            Assert.Contains(ready ? "says Ready out of turn" : "says Planned out of turn", e.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>An answer that comes after the limit is late, also if nobody has looked at the clock since.</summary>
    [Fact]
    public void AnAnswerAfterTheLimit_IsLate()
    {
        var (now, looks) = (0L, 0L);
        using var control = new ClusterControl(1, kinds: null, new ControlTimes
        {
            Beat = TimeSpan.FromHours(1),
            Stop = TimeSpan.Zero,
            Now = () =>
            {
                Interlocked.Increment(ref looks);
                return Interlocked.Read(ref now);
            },
        })
        {
            Poll = TimeSpan.FromHours(1),
        };
        control.Attach([new Silent()]);
        Exception? thrown = null;
        var before = Interlocked.Read(ref looks);
        var starts = new Thread(() => thrown = Record.Exception(control.StartUp));
        starts.Start();
        Assert.True(SpinWait.SpinUntil(() => Interlocked.Read(ref looks) >= before + 2, HangGuard.Timeout)); // the step has begun, and it waits
        Interlocked.Add(ref now, 10 * Stopwatch.Frequency);
        control.Built(0, Of(0));
        Assert.Equal("group 0 of the cluster failed: it has not said what it is within 10 s", control.Failure?.Message);
        Assert.True(starts.Join(HangGuard.Timeout));
        Assert.Same(control.Failure, thrown);
    }

    /// <summary>With one group there is nobody to compare it with.</summary>
    [Theory]
    [InlineData("Median")]
    [InlineData("99")]
    [InlineData("0")]
    public void AnUnknownCollective_IsThatGroupsFailure(string kind)
    {
        ClusterControl? control = null;
        using (control = new ClusterControl(1, kinds: null, new ControlTimes { Stop = TimeSpan.Zero }))
        {
            control.Attach([new Silent { OnCompile = () => control.Planned(0, new PlanSignature(0, [new PlanFact(PlanSignature.Collective, "0", kind)]), At(1)) }]);
            control.Built(0, Of(0));
            var e = Assert.Throws<GroupFailedException>(control.StartUp);
            Assert.Equal(0, e.Group);
            Assert.EndsWith("of no known kind, " + kind, e.Message, StringComparison.Ordinal);
        }
    }

    /// <summary>A group compares what it is told that all agreed on with what it compiled, before it connects.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AGroupThatIsToldOfAnotherAgreement_DoesNotConnect(bool count)
    {
        var placement = new ClusterPlacement([0], [1]);
        using var program = ClusterTests.Compile(placement.Shape(0, () => new GroupExchanges(placement, 0, new InMemoryNetwork(2).Connect(0))), Count);
        var agreed = program.Circuit.Signature().Digest();
        var e = Assert.Throws<PlanDisagreementException>(() => program.Circuit.RequireAgreed(count ? agreed : agreed + "0", count ? 3 : 2));
        Assert.Contains(count ? "3 groups came" : "is not what it compiled", e.Message, StringComparison.Ordinal);
        program.Circuit.RequireAgreed(agreed, 2);
    }

    /// <summary>What the start says goes over a connection whole.</summary>
    [Fact]
    public void TheMessagesOfTheStart_AreReadAsTheyWereWritten()
    {
        static ControlMessage Crossed(ControlMessage m) => ControlMessage.Decode(m.Encode().AsSpan(ControlMessage.PrefixBytes));
        var plan = Crossed(ControlMessage.Planned(Of(3), At(4711)));
        Assert.Equal((3, At(4711)), (plan.SignatureOf(3).Group, plan.OwnAddress));
        Assert.Equal(Of(3).Facts, plan.SignatureOf(3).Facts);
        Assert.Equal([CollectiveKind.Max], plan.SignatureOf(3).Kinds);
        Assert.Null(Crossed(ControlMessage.Planned(Of(3), null)).OwnAddress);
        var join = Crossed(ControlMessage.Join(new GroupIntroduction("abc", [At(1), null]))).ToIntroduction();
        Assert.Equal("abc", join.Agreed);
        Assert.Equal([At(1), null], join.Addresses);
        Assert.Throws<InvalidDataException>(() => Crossed(new ControlMessage(ControlKind.Planned, Facts: [new PlanFact("a", null!, "c")])).SignatureOf(0));
        Assert.Throws<InvalidDataException>(() => Crossed(new ControlMessage(ControlKind.Planned)).SignatureOf(0));
        Assert.Throws<InvalidDataException>(() => Crossed(new ControlMessage(ControlKind.Planned, Addresses: ["127.0.0.1"])).OwnAddress);
        Assert.Throws<InvalidDataException>(() => Crossed(new ControlMessage(ControlKind.Planned, Addresses: [null, null])).OwnAddress);
        Assert.Throws<InvalidDataException>(() => Crossed(new ControlMessage(ControlKind.Join, Addresses: [])).ToIntroduction());
    }
}
