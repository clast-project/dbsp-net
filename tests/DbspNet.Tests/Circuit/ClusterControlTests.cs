// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The control side of a cluster (docs/design-distributed.md, D2 and D10). Required:
//   1. whatever ends or stops a group, before, in, after or between ticks, every other group fails, in bounded time, and the error names the one that failed;
//   2. a link that breaks is blamed only if neither of its groups has a reason of its own;
//   3. a group that is slow is waited for, and so is one that the control side did not hear because it stood still itself;
//   4. a group whose control side is gone or silent fails too;
//   5. what is said over a connection arrives whole, the last words too, and what is no message ends the connection;
//   6. nobody joins who does not know the secret, or is of another life of the cluster.
// ClusterTests, ClusterProgramTests and ClusterRandomProgramTests run whole programs with either control side.
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using DbspNet.Core.Circuit;
using Xunit;

namespace DbspNet.Tests.Circuit;

public class ClusterControlTests
{
    private static readonly TimeSpan Short = TimeSpan.FromMilliseconds(300);

    private static void Until(Func<bool> done, string what) => Assert.True(SpinWait.SpinUntil(done, HangGuard.Timeout), "waited for " + what);

    // ---- the loop, with groups that only listen ----

    private sealed class Listener : IGroupLink
    {
        public ConcurrentQueue<string> Heard { get; } = new();

        public Exception? Aborted { get; private set; }

        public Action<TickGo>? OnGo { get; set; }

        public Action<long>? OnAsk { get; set; }

        public Action? OnAbort { get; set; }

        public Action? OnCompile { get; set; }

        public Action<GroupIntroduction>? OnJoin { get; set; }

        public void Compile()
        {
            Heard.Enqueue("compile");
            OnCompile?.Invoke();
        }

        public void Join(GroupIntroduction introduction)
        {
            Heard.Enqueue("join");
            OnJoin?.Invoke(introduction);
        }

        public void Go(in TickGo go)
        {
            Heard.Enqueue($"go {go.Tick}");
            OnGo?.Invoke(go);
        }

        public void Ask(long tick, long round) => OnAsk?.Invoke(round);

        public void Mark(long tick, int to) => Heard.Enqueue($"mark {to}");

        public void Abort(Exception reason)
        {
            OnAbort?.Invoke();
            Heard.Enqueue("abort");
            Assert.Null(Aborted);
            Aborted = reason;
        }
    }

    private static (ClusterControl Control, Listener[] Groups) Loop(int groups, ControlTimes? times = null, params CollectiveKind[] kinds)
    {
        var control = new ClusterControl(groups, kinds, times);
        var listeners = Enumerable.Range(0, groups).Select(_ => new Listener()).ToArray();
        control.Attach(listeners);
        return (control, listeners);
    }

    private static GroupLinkException Link(int peer) => new(peer, $"the connection to {peer} broke");

    private static T Thrown<T>(ClusterControl control)
        where T : Exception => Assert.IsType<T>(Record.Exception(() => control.Tick(0)));

    [Fact]
    public void ATick_CombinesWhatTheGroupsSay_AndGivesItWithTheNext()
    {
        var (control, groups) = Loop(2, null, CollectiveKind.Sum, CollectiveKind.Max);
        var previous = new List<(long, string)>();
        for (var g = 0; g < 2; g++)
        {
            var group = g;
            groups[g].OnGo = go =>
            {
                if (group == 0)
                {
                    previous.Add((go.Previous.Tick, string.Join(",", go.Previous.Values?.Select(v => v.Value) ?? [])));
                }

                control.Done(group, new TickDone(go.Tick, [CollectiveValue.Of(10 + group + go.Tick), CollectiveValue.Of(group)]));
            };
        }

        control.Tick(5);
        control.Tick(6);
        Assert.Equal([(0, ""), (1, "23,1")], previous);
        Assert.Empty(control.Running);
        groups[1].OnGo = go => control.Done(1, new TickDone(go.Tick, [default]));
        Assert.Contains("processes disagree", Thrown<InvalidOperationException>(control).Message, StringComparison.Ordinal);
        Assert.All(groups, g => Assert.NotNull(g.Aborted));
        Assert.Contains("processes disagree", Thrown<DbspPoisonedException>(control).Message, StringComparison.Ordinal);
    }

    /// <summary>A group is done with the tick it was told to run, and no other: also if all say the same.</summary>
    [Theory]
    [InlineData(1, -1)]
    [InlineData(2, -1)]
    [InlineData(2, 1)]
    public void ATickThatNobodyWasToldToRun_FailsTheGroupThatIsDoneWithIt(int wrong, int by)
    {
        var (control, groups) = Loop(2);
        for (var g = 0; g < 2; g++)
        {
            var group = g;
            groups[g].OnGo = go => control.Done(group, new TickDone(go.Tick + (go.Tick == 2 && group >= 2 - wrong ? by : 0), []));
        }

        control.Tick(0);
        Assert.Equal(
            (2 - wrong, $"group {2 - wrong} of the cluster failed: it is done with tick {2 + by}, where tick 2 was the last it was told to run"),
            Thrown<GroupFailedException>(control) is var e ? (e.Group, e.Message) : default);
        Assert.All(groups, g => Assert.NotNull(g.Aborted));
    }

    /// <summary>A group that only says that its link broke is heard, and not blamed, as long as the one it blames may still have a reason.</summary>
    [Fact]
    public void ABrokenLink_IsBlamedOnTheGroupThatFailed_HoweverLongTheChain()
    {
        var (control, groups) = Loop(4);
        groups[0].OnGo = _ => control.Failed(0, new AggregateException(Link(1)));
        groups[1].OnGo = _ => control.Failed(1, Link(2));
        groups[2].OnGo = _ => control.Faulted(2, Link(3));
        groups[3].OnGo = _ =>
        {
            Assert.Null(control.Failure);
            control.Gone(3, new IOException("its process ended"));
        };
        groups[2].OnAsk = _ => Assert.Fail("a tick that has failed is asked about");
        control.Poll = TimeSpan.Zero;
        var stops = new Thread(() =>
        {
            Until(() => groups[2].Aborted is not null, "the abort");
            control.Failed(2, groups[2].Aborted!);
        });
        stops.Start();
        var e = Thrown<GroupFailedException>(control);
        Assert.Equal((3, (int?)null, "group 3 of the cluster failed: its process ended"), (e.Group, e.Peer, e.Message));
        Assert.All(groups, g => Assert.Same(e, g.Aborted));
        stops.Join();
    }

    /// <summary>If the other one says the same of its end, nobody waits. If it says nothing, that is all there is to know, after a while.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ABrokenLink_IsBlamed_IfNeitherGroupHasAReason(bool both)
    {
        var clock = 0L;
        var (control, groups) = Loop(3, new ControlTimes { Word = both ? TimeSpan.FromDays(1) : TimeSpan.FromSeconds(5), Now = () => Interlocked.Read(ref clock) });
        control.Faulted(0, Link(1));
        Assert.Null(control.Failure);
        if (both)
        {
            control.Faulted(1, Link(0));
        }
        else
        {
            for (var second = 1; second <= 5; second++)
            {
                Assert.Null(control.Failure);
                Interlocked.Add(ref clock, Stopwatch.Frequency);
                control.Beat(2, default); // between two ticks, this is when somebody looks
            }
        }

        var e = Assert.IsType<GroupFailedException>(control.Failure);
        Assert.Equal((0, (int?)1), (e.Group, e.Peer));
        Assert.Equal("the connection between groups 0 and 1 of the cluster broke, and neither of them failed otherwise: the connection to 1 broke", e.Message);
        Assert.Same(e, Record.Exception(() => control.Tick(0)));
        Assert.All(groups, g => Assert.Equal(["abort"], g.Heard)); // told at once, and not told to go
    }

    /// <summary>Along a chain each one has its own time to speak, from when it was suspected. If it does not, the link to it is blamed, and not the first one.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EachOfAChain_HasTimeToSpeak(bool speaks)
    {
        var clock = 0L;
        var (control, _) = Loop(4, new ControlTimes { Word = TimeSpan.FromSeconds(5), Now = () => Interlocked.Read(ref clock) });
        void Pass(int seconds)
        {
            for (; seconds > 0; seconds--)
            {
                Assert.Null(control.Failure);
                Interlocked.Add(ref clock, Stopwatch.Frequency);
                control.Beat(3, default);
            }
        }

        control.Faulted(0, Link(1));
        Pass(4);
        control.Faulted(1, Link(2));
        Pass(4);
        Assert.Null(control.Failure);
        if (speaks)
        {
            control.Faulted(2, new IOException("no memory"));
        }
        else
        {
            control.Beat(1, new GroupHealth(Link(2), null)); // said again, which is no new word
            Pass(1);
        }

        var e = Assert.IsType<GroupFailedException>(control.Failure);
        Assert.Equal(speaks ? (2, null) : (1, (int?)2), (e.Group, e.Peer));
    }

    /// <summary>All have spoken, and none had a reason: the link whose two ends blame each other is named, or one of a ring.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(0)]
    public void AChainThatEndsInItself_IsJudgedAtOnce(int blamedByTheLast)
    {
        var (control, _) = Loop(3, new ControlTimes { Word = TimeSpan.FromDays(1) });
        control.Faulted(0, Link(1));
        control.Faulted(1, Link(2));
        Assert.Null(control.Failure);
        control.Faulted(2, Link(blamedByTheLast));
        var e = Assert.IsType<GroupFailedException>(control.Failure);
        Assert.Equal((1, (int?)2), (e.Group, e.Peer));
    }

    /// <summary>A tick that is told to run while a link's break is being judged waits for that.</summary>
    [Fact]
    public void ATick_WaitsForTheWordOnABrokenLink()
    {
        var (control, groups) = Loop(2);
        control.Faulted(0, Link(1));
        var speaks = new Thread(() =>
        {
            Thread.Sleep(20);
            control.Faulted(1, new IOException("no memory"));
        });
        speaks.Start();
        Assert.Equal((1, "group 1 of the cluster failed: no memory"), Thrown<GroupFailedException>(control) is var e ? (e.Group, e.Message) : default);
        Assert.All(groups, g => Assert.Equal(["abort"], g.Heard));
        speaks.Join();
    }

    /// <summary>All are done, but one failed after it, or a link did: the tick did not happen.</summary>
    [Fact]
    public void ATickThatAllAreDoneWith_FailsWithALinkThatBroke()
    {
        var (control, groups) = Loop(2);
        groups[0].OnGo = go =>
        {
            control.Done(0, new TickDone(go.Tick, []));
            control.Faulted(0, Link(1));
        };
        groups[1].OnGo = go =>
        {
            control.Done(1, new TickDone(go.Tick, []));
            control.Faulted(1, Link(0));
        };
        Assert.Equal((0, (int?)1), Thrown<GroupFailedException>(control) is var e ? (e.Group, e.Peer) : default);
    }

    /// <summary>All are done, but whose fault a broken link was is not known yet: the tick is not over before that, and nobody is asked where it is.</summary>
    [Fact]
    public void ATickThatAllAreDoneWith_WaitsForTheWordOnABrokenLink()
    {
        var (control, groups) = Loop(2);
        control.Poll = TimeSpan.Zero;
        groups[0].OnGo = go =>
        {
            control.Done(0, new TickDone(go.Tick, []));
            control.Faulted(0, Link(1));
        };
        groups[1].OnGo = go => control.Done(1, new TickDone(go.Tick, []));
        Assert.All(groups, g => g.OnAsk = _ => Assert.Fail("a tick that has failed is asked about"));
        var looks = 0;
        control.Polled = () =>
        {
            if (++looks == 3)
            {
                control.Faulted(1, new IOException("no memory"));
            }

            return null;
        };
        Assert.Equal("group 1 of the cluster failed: no memory", Thrown<GroupFailedException>(control).Message);
        Assert.Equal(3, looks);
    }

    /// <summary>A group whose word that it failed was lost still says so with its next heartbeat.</summary>
    [Fact]
    public void AFaultThatOnlyAHeartbeatTells_FailsTheCluster()
    {
        var (control, groups) = Loop(2);
        control.Beat(1, default);
        Assert.Null(control.Failure);
        control.Beat(1, new GroupHealth(new IOException("no memory"), null));
        Assert.Equal("group 1 of the cluster failed: no memory", control.Failure!.Message);
        Assert.All(groups, g => Assert.Same(control.Failure, g.Aborted));
    }

    /// <summary>A group that does not stop is not waited for without end, and the others were told long before.</summary>
    [Fact]
    public void AFailedTick_WaitsForTheGroupsToStop_ButNotForEver()
    {
        var (control, groups) = Loop(3, new ControlTimes { Stop = TimeSpan.FromMilliseconds(30) });
        groups[0].OnGo = _ => control.Failed(0, new IOException("no"));
        groups[1].OnGo = _ => control.Failed(1, groups[1].Aborted ?? new IOException("later"));
        Assert.Equal(0, Thrown<GroupFailedException>(control).Group);
        Assert.Equal([2], control.Running);
        Assert.NotNull(groups[2].Aborted);

        (control, groups) = Loop(2, new ControlTimes { Stop = TimeSpan.FromHours(1) });
        groups[0].OnGo = _ => control.Failed(0, new IOException("no"));
        var gone = new Thread(() =>
        {
            Until(() => groups[1].Aborted is not null, "the abort");
            Thread.Sleep(50); // whoever does not wait for it is back by now
            control.Gone(1, new IOException("its process ended"));
        });
        gone.Start();
        Assert.Equal(0, Thrown<GroupFailedException>(control).Group); // the first reason stands
        Assert.Empty(control.Running);
        gone.Join();
    }

    /// <summary>A go that cannot be sent, as with a result that is too long for a message, fails the tick: who has it is stopped, and who has not is not waited for.</summary>
    [Fact]
    public void AGoThatCannotBeSent_FailsTheTick()
    {
        var (control, groups) = Loop(3, new ControlTimes { Stop = TimeSpan.FromSeconds(1) });
        var tooLong = new InvalidDataException("too long");
        groups[0].OnAbort = () => control.Failed(0, tooLong);
        groups[1].OnGo = _ => throw tooLong;
        Assert.Same(tooLong, Record.Exception(() => control.Tick(0)));
        Assert.Empty(control.Running);
        Assert.Equal([["go 1", "abort"], ["go 1", "abort"], ["abort"]], groups.Select(g => g.Heard.ToArray()));
        Assert.Throws<DbspPoisonedException>(() => control.Tick(0));
    }

    /// <summary>A failed tick is not over while another thread still tells the groups: whoever gets its error may close what they would hear it by.</summary>
    [Fact]
    public void AFailedTick_IsNotOverBeforeEveryGroupWasTold()
    {
        var (control, groups) = Loop(2);
        using var telling = new ManualResetEventSlim();
        Thread? says = null;
        groups[0].OnAbort = () =>
        {
            telling.Set();
            Thread.Sleep(50); // whoever does not wait for it is back by now
        };
        groups[0].OnGo = _ =>
        {
            says = new Thread(() => control.Failed(0, new IOException("no memory")));
            says.Start();
            Assert.True(telling.Wait(HangGuard.Timeout));
        };
        groups[1].OnGo = go => control.Done(1, new TickDone(go.Tick, []));
        var e = Thrown<GroupFailedException>(control);
        Assert.Same(e, groups[1].Aborted);
        says!.Join();
    }

    private static readonly GroupReport Nowhere = new(GroupState.Quiet, [0, 0], [0, 0], [0, 0], [null, null], []);

    /// <summary>A tick can end while answers are still under way. They say nothing of the next one.</summary>
    [Fact]
    public void AnAnswerAboutTheLastTick_IsIgnored()
    {
        var (control, groups) = Loop(2);
        control.Poll = TimeSpan.FromMilliseconds(1);
        control.Asked = (_, _) => Assert.Fail("what was said of the last tick is judged");
        var asked = 0L;
        groups[1].OnAsk = round =>
        {
            asked = round;
            control.Done(0, new TickDone(1, []));
            control.Done(1, new TickDone(1, []));
        };
        control.Tick(0);
        Assert.NotEqual(0, asked);
        groups[0].OnGo = _ => control.Report(0, asked, Nowhere, default);
        groups[1].OnGo = _ => control.Report(1, asked, Nowhere, default);
        groups[1].OnAsk = round =>
        {
            Assert.NotEqual(asked, round);
            control.Done(0, new TickDone(2, []));
            control.Done(1, new TickDone(2, []));
        };
        control.Tick(0);
        Assert.Null(control.Failure);
    }

    /// <summary>Nothing moves any more, because of a link that one of the reports says is broken: that is what the tick fails with, not with a hang.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ABrokenLink_IsNotTakenForAHang(bool broken)
    {
        var (control, groups) = Loop(2, new ControlTimes { Word = TimeSpan.FromMilliseconds(20), Stop = TimeSpan.Zero });
        control.Poll = TimeSpan.FromMilliseconds(1);
        groups[0].OnAsk = round => control.Report(0, round, Nowhere, default);
        groups[1].OnAsk = round => control.Report(1, round, Nowhere, broken ? new GroupHealth(Link(0), null) : default);
        var e = Record.Exception(() => control.Tick(0));
        if (broken)
        {
            Assert.Equal((1, (int?)0), Assert.IsType<GroupFailedException>(e) is var f ? (f.Group, f.Peer) : default);
        }
        else
        {
            Assert.IsType<DbspHangException>(e);
        }
    }

    /// <summary>An answer to an earlier question says where the group was then.</summary>
    [Fact]
    public void AReportOfAnEarlierRound_IsIgnored()
    {
        var (control, groups) = Loop(2);
        control.Poll = TimeSpan.FromMilliseconds(1);
        GroupReport Quiet(long count) => new(GroupState.Quiet, [count, count], [count, count], [0, 0], [null, null], []);
        var rounds = new List<long[]>();
        control.Asked = (reports, _) => rounds.Add([.. reports.Select(r => r.Sent[0])]);
        groups[0].OnAsk = round =>
        {
            control.Report(0, round, Quiet(round), default);
        };
        groups[1].OnAsk = round =>
        {
            control.Report(1, round - 1, Quiet(-1), default);
            if (round == 3)
            {
                control.Failed(0, new IOException("enough"));
                control.Failed(1, new IOException("enough"));
                return;
            }

            control.Report(1, round, Quiet(round) with { State = GroupState.Running }, default);
            control.Report(1, round - 1, Quiet(-1), default); // nor does it replace the right one
        };
        Assert.Contains("enough", Thrown<GroupFailedException>(control).Message, StringComparison.Ordinal);
        Assert.Equal([1, 1], rounds[0]);
        Assert.Equal([2, 2], rounds[1]);
        Assert.Equal(2, rounds.Count);
    }

    /// <summary>A disk that does not answer is the failure of its group; one that is only slow is not. A cluster that is no longer wanted does not fail.</summary>
    [Fact]
    public void ADisk_IsJudgedByTheAgeOfItsOldestCall()
    {
        var (control, _) = Loop(2);
        control.Beat(1, new GroupHealth(null, new DiskWait("writing to /x", 59.9)));
        Assert.Null(control.Failure);
        control.Beat(1, new GroupHealth(null, new DiskWait("writing to /x", 60)));
        Assert.Equal("group 1 of the cluster failed: its disk has not answered for 60 s (writing to /x)", control.Failure!.Message);

        // It is a reason of the group's own, and so is an error, which came first; a broken link is none, also if the other end has said so.
        foreach (var own in new[] { false, true })
        {
            (control, _) = Loop(2);
            control.Faulted(0, Link(1));
            control.Beat(1, new GroupHealth(own ? new IOException("no memory") : Link(0), new DiskWait("writing to /x", 61)));
            Assert.Equal("group 1 of the cluster failed: " + (own ? "no memory" : "its disk has not answered for 61 s (writing to /x)"), control.Failure!.Message);
        }

        (control, var groups) = Loop(1);
        control.Dispose();
        control.Gone(0, new IOException("its process ended"));
        Assert.Null(control.Failure);
        Assert.Empty(groups[0].Heard);
        Assert.Throws<ObjectDisposedException>(() => control.Tick(0));
    }

    /// <summary>A tick that runs, or waits for the word on a link, ends when the cluster is no longer wanted, and is not taken for one that succeeded.</summary>
    [Theory]
    [InlineData("suspicion")]
    [InlineData("waits")]
    [InlineData("done")]
    public void ATickOfAClusterThatIsNoLongerWanted_Ends(string when)
    {
        var (control, groups) = Loop(2, new ControlTimes { Word = TimeSpan.FromDays(1) });
        control.Poll = TimeSpan.FromHours(1); // so that only being woken ends a wait
        if (when == "suspicion")
        {
            control.Faulted(0, Link(1));
        }

        groups[0].OnGo = go => control.Done(0, new TickDone(go.Tick, []));
        groups[1].OnGo = go =>
        {
            if (when == "done")
            {
                control.Dispose();
                control.Done(1, new TickDone(go.Tick, []));
            }
        };
        var disposes = new Thread(() =>
        {
            Thread.Sleep(50); // by then the tick waits; if not, it ends the same
            control.Dispose();
        });
        disposes.Start();
        Assert.Throws<ObjectDisposedException>(() => control.Tick(0));
        disposes.Join();
        Assert.Null(control.Failure);
    }

    // ---- time ----

    /// <summary>A standstill of one's own counts as one look, however long it was: neither silence nor a disk call grows by it.</summary>
    [Fact]
    public void AStandstillOfOnesOwn_IsNotCounted()
    {
        var now = 0L;
        void Pass(double seconds) => now += (long)(seconds * Stopwatch.Frequency);
        var clock = new AwakeClock(TimeSpan.FromSeconds(2), () => now);
        var disk = new DiskCalls(clock);
        Assert.Null(disk.Oldest());
        Pass(1);
        Assert.Equal(1, clock.Look().TotalSeconds, 3);
        Pass(3600);
        using (disk.Begin("writing to", "a"))
        {
            Assert.Equal(3, clock.Look().TotalSeconds, 3);
            Pass(1.5);
            var second = disk.Begin("reading from", "b");
            Pass(1);
            Assert.Equal(("writing to a", 2.5), disk.Oldest() is { } first ? (first.What, Math.Round(first.Seconds, 3)) : default);
            Pass(3600);
            Assert.Equal(4.5, disk.Oldest()!.Seconds, 3);
            Pass(-10); // no clock should
            Assert.Equal(4.5, disk.Oldest()!.Seconds, 3);
            second.Dispose();
        }

        Assert.Null(disk.Oldest());
        Assert.Equal((1, 30, 60), (ControlTimes.Shipped.Beat.TotalSeconds, ControlTimes.Shipped.Silence.TotalSeconds, ControlTimes.Shipped.Disk.TotalSeconds));
    }

    // ---- what goes over a connection ----

    [Fact]
    public void AMessage_IsReadAsItWasWritten()
    {
        static ControlMessage Cross(ControlMessage m)
        {
            var bytes = m.Encode();
            Assert.Equal(bytes.Length - ControlMessage.PrefixBytes, ControlMessage.ReadLength(bytes));
            return ControlMessage.Decode(bytes.AsSpan(ControlMessage.PrefixBytes));
        }

        CollectiveValue[] values = [default, CollectiveValue.Of(Int128.MaxValue), CollectiveValue.Of(Int128.MinValue), CollectiveValue.Of(0)];
        var go = Cross(ControlMessage.Go(new TickGo(7, long.MinValue, new BoundaryResult(6, values)))).ToGo();
        Assert.Equal((7, long.MinValue, 6), (go.Tick, go.Clock, go.Previous.Tick));
        Assert.Equal(values, go.Previous.Values);
        Assert.Equal(default, Cross(ControlMessage.Go(new TickGo(1, 5, default))).ToGo().Previous);
        Assert.Empty(Cross(ControlMessage.Go(new TickGo(2, 5, new BoundaryResult(1, [])))).ToGo().Previous.Values!);
        foreach (var previous in (BoundaryResult[])[default, new(6, null), new(0, values), new(5, values), new(7, values)])
        {
            Assert.Throws<InvalidDataException>(() => Cross(ControlMessage.Go(new TickGo(7, 5, previous))).ToGo());
        }

        var done = Cross(ControlMessage.Done(new TickDone(long.MaxValue, values))).ToDone();
        Assert.Equal((long.MaxValue, true), (done.Tick, done.Partials.SequenceEqual(values)));

        WorkerPosition[] workers = [new(3, 9, 2, "Join", "a \"view\"", WorkerState.AtExchange, 1.5), new(4, 9, -1, null, null, WorkerState.Idle, 0)];
        var report = new GroupReport(GroupState.Quiet, [0, 5], [0, 4], [0, 5], [null, new MissingMessage(1, "x", 2, 3)], workers);
        var back = Cross(ControlMessage.Reported(12, report, new GroupHealth(new IOException("why"), new DiskWait("writing to /x", 2.25))));
        var r = back.ReportOf(2);
        Assert.Equal((12L, GroupState.Quiet, new DiskWait("writing to /x", 2.25)), (back.Round, r.State, back.Health.Disk));
        Assert.Equal((report.Sent, report.Received, report.Marked), (r.Sent, r.Received, r.Marked), (x, y) => x.Item1.SequenceEqual(y.Item1) && x.Item2.SequenceEqual(y.Item2) && x.Item3.SequenceEqual(y.Item3));
        Assert.Equal(report.Missing, r.Missing);
        Assert.Equal(workers, r.Workers);
        Assert.Equal(("IOException", "why"), back.Health.Fault is RemoteFailureException f ? (f.Type, f.Message) : default);
        Assert.Throws<InvalidDataException>(() => back.ReportOf(3));
        foreach (var wrong in (GroupReport[])[report with { Sent = [0] }, report with { Received = [0] }, report with { Marked = [0] }, report with { Missing = [null] }])
        {
            Assert.Throws<InvalidDataException>(() => Cross(ControlMessage.Reported(12, wrong, default)).ReportOf(2));
        }

        Exception Failure(Exception e) => Cross(new ControlMessage(ControlKind.Failed, Failure: FailureWords.Of(e))).Failure!.ToException();
        var hang = Assert.IsType<DbspHangException>(Failure(new AggregateException(new DbspHangException("it hung", workers, [], 0), new IOException("then"))));
        Assert.Equal(("it hung", true), (hang.Message, hang.Workers.SequenceEqual(workers)));
        Assert.Equal((2, "broke"), Assert.IsType<GroupLinkException>(Failure(new AggregateException(new GroupLeftException(2, "broke")))) is var l ? (l.Peer, l.Message) : default);
        var many = Enumerable.Repeat(workers[0] with { OperatorName = new string('x', 1000) }, 20_000).ToArray(); // of every group together, more than a message may take
        hang = Assert.IsType<DbspHangException>(Failure(new DbspHangException("it hung", many, [], 0)));
        Assert.Equal(("it hung", 0), (hang.Message, hang.Workers.Count));
        var named = Assert.IsType<GroupFailedException>(Failure(new GroupFailedException(1, Link(2))));
        Assert.Equal((1, (int?)2), (named.Group, named.Peer));
        Assert.Equal("half \uFFFD of a pair", Failure(new IOException("half \uD800 of a pair")).Message);
        Assert.InRange(Failure(new IOException(new string('x', 40 << 20))).Message.Length, 1000, 200_000);
        Assert.Throws<InvalidDataException>(() => new ControlMessage(ControlKind.Failed, Failure: new FailureWords("x", new string('x', ControlMessage.MostBytes))).Encode());
    }

    private static (Socket A, Socket B) Pair()
    {
        using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        listener.Listen();
        var a = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        a.Connect(listener.LocalEndPoint!);
        return (a, listener.Accept());
    }

    /// <summary>What was queued before an end is disposed arrives, though the other end is speaking all the while, and nobody reads that. Then both ends are closed.</summary>
    [Fact]
    public void TheLastWords_Arrive()
    {
        var often = new ControlTimes { Beat = TimeSpan.FromMilliseconds(1) };
        var took = new List<TimeSpan>();
        for (var i = 0; i < 20; i++)
        {
            var (a, b) = Pair();
            var heard = new List<long>();
            using var lost = new ManualResetEventSlim();
            Exception? why = null;
            static ControlMessage Beat() => new(ControlKind.Beat);
            using var stays = new ControlConnection(b, "b", often, Beat, m =>
            {
                if (m.Kind == ControlKind.Mark)
                {
                    heard.Add(m.Tick!.Value);
                }
            }, e =>
            {
                why = e;
                lost.Set();
            });
            using var goes = new ControlConnection(a, "a", often, Beat, _ => { }, e => Assert.Fail("it left by itself: " + e));
            stays.Start();
            goes.Start();
            for (var n = 0; n < 300; n++)
            {
                goes.Send(new ControlMessage(ControlKind.Mark, n));
                stays.Send(new ControlMessage(ControlKind.Mark, n));
            }

            var from = Stopwatch.GetTimestamp();
            goes.Dispose();
            took.Add(Stopwatch.GetElapsedTime(from));
            Assert.True(lost.Wait(HangGuard.Timeout));
            Assert.Equal(Enumerable.Range(0, 300).Select(n => (long)n), heard);
            Assert.Equal("the control connection closed", Assert.IsType<IOException>(why).Message);
            Assert.Equal(0, goes.Threads);
            stays.Dispose();
            Assert.Equal((0, true), (stays.Threads, stays.IsClosed));
        }

        // The other end answers with its own close, also on macOS, so nobody waits out the patience.
        Assert.True(took.Min() < TimeSpan.FromMilliseconds(500), $"{took.Min()}");
    }

    /// <summary>A heartbeat does not wait for the queue to be empty: here it never is.</summary>
    [Fact]
    public void Heartbeats_GoOut_ThoughTheQueueIsNeverEmpty()
    {
        var (a, b) = Pair();
        using var other = new ControlConnection(b, "b", ControlTimes.Shipped, () => new ControlMessage(ControlKind.Beat), _ => { }, _ => { });
        var (writes, beats) = (0, 0);
        using var done = new ManualResetEventSlim();
        ControlConnection? end = null;
        using (end = new ControlConnection(a, "a", new ControlTimes { Beat = TimeSpan.FromMilliseconds(5) }, () =>
        {
            beats++; // on the writer, as what follows
            return new ControlMessage(ControlKind.Beat);
        }, _ => { }, _ => { })
        {
            Holding = () =>
            {
                if (++writes < 100)
                {
                    end!.Send(new ControlMessage(ControlKind.Mark, writes)); // before each write, one more
                    Thread.Sleep(1);
                }
                else
                {
                    done.Set();
                }

                return false;
            },
        })
        {
            end.Send(new ControlMessage(ControlKind.Mark, 0));
            other.Start();
            end.Start();
            Assert.True(done.Wait(HangGuard.Timeout));
            Assert.InRange(beats, 3, 99);
        }
    }

    /// <summary>On a connection so slow that a heartbeat is due whenever the last one is out, what is queued still goes out.</summary>
    [Fact]
    public void HeartbeatsThatTakeTooLong_LeaveRoomForTheRest()
    {
        var (a, b) = Pair();
        var heard = new ConcurrentQueue<int>();
        using var other = new ControlConnection(b, "b", ControlTimes.Shipped, () => new ControlMessage(ControlKind.Beat), m =>
        {
            if (m.Kind == ControlKind.Mark)
            {
                heard.Enqueue(m.To!.Value);
            }
        }, _ => { });
        var beats = 0;
        using var end = new ControlConnection(a, "a", new ControlTimes { Beat = TimeSpan.FromMilliseconds(1) }, () =>
        {
            Interlocked.Increment(ref beats);
            return new ControlMessage(ControlKind.Beat);
        }, _ => { }, _ => { })
        {
            Holding = () =>
            {
                Thread.Sleep(5); // each takes longer than it is to the next beat
                return false;
            },
        };
        for (var i = 0; i < 10; i++)
        {
            end.Send(new ControlMessage(ControlKind.Mark, 1, To: i));
        }

        other.Start();
        end.Start();
        Until(() => heard.Count == 10, "what was queued");
        Assert.Equal(Enumerable.Range(0, 10), heard);
        Assert.True(Volatile.Read(ref beats) >= 10, "a beat goes out before each");
    }

    /// <summary>An end is disposed in bounded time, though the other reads nothing and its connection is full.</summary>
    [Fact]
    public void AnEndThatNobodyReads_CanBeDisposed()
    {
        var (a, b) = Pair();
        using (b)
        {
            var end = new ControlConnection(a, "a", ControlTimes.Shipped, () => new ControlMessage(ControlKind.Beat), _ => { }, _ => { });
            end.Start();
            var words = new FailureWords("x", new string('x', 1 << 20));
            for (var i = 0; i < 20; i++)
            {
                end.Send(new ControlMessage(ControlKind.Abort, Failure: words));
            }

            var disposed = new Thread(end.Dispose);
            disposed.Start();
            Assert.True(disposed.Join(HangGuard.Timeout));
            Assert.Equal(0, end.Threads);
        }
    }

    private static byte[] Framed(string json, int? length = null, int? turned = null)
    {
        var text = System.Text.Encoding.UTF8.GetBytes(json);
        var bytes = new byte[8 + text.Length];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, length ?? text.Length);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(4), turned ?? ~(length ?? text.Length));
        text.CopyTo(bytes, 8);
        return bytes;
    }

    public static TheoryData<string, string> Nonsense => new()
    {
        { "prefix", "no control message starts so" },
        { "long", "is the most" },
        { "empty", "no control message starts so" },
        { "json", "is not what was sent" },
        { "null", "is null" },
        { "kind", "is not what was sent" },
        { "no kind", "is not what was sent" },
        { "other side", "does not say" },
        { "part", "lacks what a" },
        { "cut", "closed in the middle of a message" },
        { "closed", "the control connection closed" },
    };

    // "part" and "other side" depend on who reads it.
    private static byte[] Nonsensical(string how, bool toGroup) => how switch
    {
        "prefix" => Framed("{}", turned: 5),
        "long" => Framed("{}", length: ControlMessage.MostBytes + 1),
        "empty" => Framed(""),
        "json" => Framed("{\"Kind\":"),
        "null" => Framed("null"),
        "kind" => Framed("{\"Kind\":\"Sing\"}"),
        "no kind" => Framed("{}"),
        "other side" => Framed(toGroup ? "{\"Kind\":\"Done\"}" : "{\"Kind\":\"Go\"}"),
        "part" => Framed(toGroup ? "{\"Kind\":\"Ask\"}" : "{\"Kind\":\"Report\",\"Round\":1}"),
        "cut" => Framed("{\"Kind\":\"Beat\"}")[..12],
        _ => [],
    };

    private static ClusterDoor Door(int self, long incarnation = 1, byte[]? secret = null) =>
        new(DoorKind.Control, self, self == ClusterDoor.ControlSide ? [0] : [], incarnation, secret ?? TcpNetwork.Secret, listens: self == ClusterDoor.ControlSide);

    /// <summary>What no group says ends its connection, and the cluster fails by the group's name.</summary>
    [Theory]
    [MemberData(nameof(Nonsense))]
    public void WhatNoGroupSays_FailsIt(string how, string expected)
    {
        using var server = new TcpControlServer(1, 1, TcpNetwork.Secret);
        using var door = Door(0);
        Socket? socket = null;
        var connects = new Thread(() => socket = door.Connect([(ClusterDoor.ControlSide, server.Address)], HangGuard.Timeout)[0].Socket);
        connects.Start();
        server.Accept(HangGuard.Timeout);
        connects.Join();
        using var _ = socket;
        using var control = new ClusterControl(1, []);
        server.Start(control);
        ClusterDoor.SendAll(socket!, Framed("{\"Kind\":\"Beat\"}"));
        ClusterDoor.SendAll(socket!, Nonsensical(how, toGroup: false));
        if (how is "cut" or "closed")
        {
            socket!.Shutdown(SocketShutdown.Send);
        }

        Until(() => control.Failure is not null, "the failure");
        Assert.StartsWith("group 0 of the cluster failed: ", control.Failure!.Message, StringComparison.Ordinal);
        Assert.Contains(expected, control.Failure.Message, StringComparison.Ordinal);
        Assert.Equal(how is "cut" or "closed", control.Failure.Message.Contains("its process ended", StringComparison.Ordinal));
    }

    // A circuit that is a cluster by itself, with what reads and writes the control side's end of its connection.
    private sealed class Alone : IDisposable
    {
        private readonly InMemoryNetwork _network = new(1);
        private readonly DbspNet.Sql.Compiler.ParallelCompiledProgram _program;
        private readonly GroupAgent _agent;
        private readonly TcpControlClient _client;

        public Alone(ControlTimes? times = null)
        {
            var placement = ClusterProgramTests.Placement("0");
            _program = ClusterTests.Compile(placement.Shape(0, () => new GroupExchanges(placement, 0, _network.Connect(0))), "SELECT DISTINCT v FROM t");
            _program.Circuit.Admit([_program.Circuit.Signature()]);
            _agent = new GroupAgent(_program.Circuit, go => _program.RunTick(go));
            _client = new TcpControlClient(0, 1, TcpNetwork.Secret, times);
            using var door = Door(ClusterDoor.ControlSide);
            var connects = new Thread(() => _client.Connect(door.Address, HangGuard.Timeout));
            connects.Start();
            Socket = door.Connect([], HangGuard.Timeout)[0].Socket;
            connects.Join();
            _client.Start(_agent);
        }

        public Socket Socket { get; }

        public ParallelCircuit Circuit => _program.Circuit;

        /// <summary>The next message that is one of these, whatever comes before it.</summary>
        public ControlMessage Next(params ControlKind[] kinds)
        {
            Socket.ReceiveTimeout = (int)HangGuard.Timeout.TotalMilliseconds;
            while (true)
            {
                var prefix = Read(ControlMessage.PrefixBytes);
                var message = ControlMessage.Decode(Read(ControlMessage.ReadLength(prefix)));
                if (kinds.Contains(message.Kind))
                {
                    return message;
                }
            }
        }

        private byte[] Read(int bytes)
        {
            var buffer = new byte[bytes];
            for (var have = 0; have < bytes;)
            {
                var n = Socket.Receive(buffer.AsSpan(have));
                Assert.True(n > 0, "it closed");
                have += n;
            }

            return buffer;
        }

        public void Dispose()
        {
            Socket.Dispose();
            _client.Dispose();
            Assert.Equal(0, _client.Left);
            _agent.Dispose();
            _program.Dispose();
        }
    }

    /// <summary>What no control side says, or that it closes, fails the group.</summary>
    [Theory]
    [MemberData(nameof(Nonsense))]
    public void WhatNoControlSideSays_FailsTheGroup(string how, string expected)
    {
        using var alone = new Alone();
        ClusterDoor.SendAll(alone.Socket, Framed("{\"Kind\":\"Beat\"}"));
        ClusterDoor.SendAll(alone.Socket, Nonsensical(how, toGroup: true));
        if (how is "cut" or "closed")
        {
            alone.Socket.Shutdown(SocketShutdown.Send);
        }

        Until(() => alone.Circuit.Fault is not null, "the failure");
        Assert.StartsWith("the control side of the cluster is gone: ", Assert.IsType<ControlLostException>(alone.Circuit.Fault).Message, StringComparison.Ordinal);
        Assert.Contains(expected, alone.Circuit.Fault.Message, StringComparison.Ordinal);
    }

    /// <summary>A fault between two ticks is said at once, and again with every heartbeat.</summary>
    [Fact]
    public void AFaultAfterDone_IsSaidAtOnce_AndRepeated()
    {
        using var alone = new Alone(new ControlTimes { Beat = TimeSpan.FromMilliseconds(5) });
        ClusterDoor.SendAll(alone.Socket, ControlMessage.Go(new TickGo(1, 0, default)).Encode());
        Assert.Equal(1, alone.Next(ControlKind.Done).ToDone().Tick);
        Assert.Null(alone.Next(ControlKind.Beat).Failure);
        alone.Circuit.Abort(new IOException("a message was refused"));
        Assert.Equal("a message was refused", alone.Next(ControlKind.Faulted).Failure!.Message);
        for (var i = 0; i < 3; i++)
        {
            Assert.Equal("a message was refused", alone.Next(ControlKind.Beat).Failure!.Message);
        }

        // Told to go on, it says why it cannot.
        ClusterDoor.SendAll(alone.Socket, ControlMessage.Go(new TickGo(2, 0, new BoundaryResult(1, []))).Encode());
        Assert.Equal("a message was refused", alone.Next(ControlKind.Failed).Failure!.Message);
    }

    /// <summary>A connection that is refused is not waited for, also where the system does not say with the poll that it was (macOS).</summary>
    [Fact]
    public void ARefusedConnection_IsNotWaitedFor()
    {
        IPEndPoint nobody;
        using (var listened = Door(ClusterDoor.ControlSide))
        {
            nobody = listened.Address;
        }

        using var door = new ClusterDoor(DoorKind.Control, 0, [], 1, TcpNetwork.Secret, listens: false)
        {
            Reached = () =>
            {
                Thread.Sleep(1);
                return false;
            },
        };
        var e = Assert.Throws<GroupLinkException>(() => door.Connect([(ClusterDoor.ControlSide, nobody)], TimeSpan.FromSeconds(5)));
        Assert.Contains("refused", e.Message, StringComparison.Ordinal);
    }

    /// <summary>The first heartbeat comes with the start, and however much else there is to say, the others come too.</summary>
    [Fact]
    public void Heartbeats_ComeBetweenOtherMessages()
    {
        using var alone = new Alone(new ControlTimes { Beat = TimeSpan.FromMilliseconds(5) });
        alone.Next(ControlKind.Beat);
        using var stop = new CancellationTokenSource();
        var asks = new Thread(() =>
        {
            for (var round = 1L; !stop.IsCancellationRequested; round++)
            {
                ClusterDoor.SendAll(alone.Socket, new ControlMessage(ControlKind.Ask, 1, round).Encode());
            }
        });
        asks.Start();
        try
        {
            for (var beats = 0; beats < 5; beats++)
            {
                alone.Next(ControlKind.Beat);
                alone.Next(ControlKind.Report);
            }
        }
        finally
        {
            stop.Cancel();
            var drained = new Thread(() => Record.Exception(() => alone.Next()));
            drained.Start();
            asks.Join();
        }
    }

    // ---- who may join ----

    [Fact]
    public void WhoeverIsNotOfThisCluster_DoesNotJoinItsControlSide()
    {
        using var server = new TcpControlServer(1, 7, TcpNetwork.Secret);
        var accepts = new Thread(() => Record.Exception(() => server.Accept(HangGuard.Timeout)));
        accepts.Start();
        Exception Refused(int group, long incarnation, byte[] secret)
        {
            using var client = new TcpControlClient(group, incarnation, secret);
            return Assert.IsType<ControlLostException>(Record.Exception(() => client.Connect(server.Address, HangGuard.Timeout)));
        }

        foreach (var (group, incarnation, secret) in ((int, long, byte[])[])[(0, 6, TcpNetwork.Secret), (0, 8, TcpNetwork.Secret), (1, 7, TcpNetwork.Secret), (-1, 7, TcpNetwork.Secret), (0, 7, new byte[32])])
        {
            Assert.Contains("could not connect to the control side", Refused(group, incarnation, secret).Message, StringComparison.Ordinal);
        }

        // Another kind of connection of the same cluster.
        using (var data = new ClusterDoor(DoorKind.Data, 0, [], 7, TcpNetwork.Secret, listens: false))
        {
            Assert.Throws<GroupLinkException>(() => data.Connect([(ClusterDoor.ControlSide, server.Address)], HangGuard.Timeout));
        }

        // It is turned away at its first words: only what opens like a control connection gets an answer.
        foreach (var (magic, answered) in ((uint, bool)[])[(DoorKind.Data.Magic, false), (DoorKind.Control.Magic, true)])
        {
            using var raw = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = (int)HangGuard.Timeout.TotalMilliseconds };
            raw.Connect(server.Address);
            ClusterDoor.SendAll(raw, ClusterTcpTests.Hello(magic, from: 0, to: ClusterDoor.ControlSide));
            Assert.Equal(answered, raw.Receive(new byte[1]) == 1);
        }

        Assert.True(accepts.IsAlive);
        using var right = new TcpControlClient(0, 7, TcpNetwork.Secret);
        right.Connect(server.Address, HangGuard.Timeout);
        Assert.True(accepts.Join(HangGuard.Timeout));
        var from = Stopwatch.GetTimestamp();
        using var late = new TcpControlClient(0, 7, TcpNetwork.Secret);
        Assert.Contains("refused", Assert.Throws<ControlLostException>(() => late.Connect(server.Address, HangGuard.Timeout)).Message, StringComparison.Ordinal); // nobody listens any more
        Assert.True(Stopwatch.GetElapsedTime(from) < HangGuard.Timeout / 2, "a refusal was waited for");

        using var waits = new TcpControlServer(2, 7, TcpNetwork.Secret);
        Assert.Contains("the control side waited for group 0, 1", Assert.Throws<GroupLinkException>(() => waits.Accept(TimeSpan.FromMilliseconds(50))).Message, StringComparison.Ordinal);
        Assert.Throws<NotSupportedException>(() => new TcpControlServer(1, 7, TcpNetwork.Secret, address: IPAddress.Any));
        Assert.Throws<NotSupportedException>(() => right.Connect(new IPEndPoint(IPAddress.Parse("192.0.2.1"), 5), HangGuard.Timeout));
        Assert.Throws<ArgumentException>(() => new TcpControlClient(0, 7, new byte[15]));
        Assert.False(DoorKind.Control.Accepts.SequenceEqual(DoorKind.Data.Accepts) || DoorKind.Control.Connects.SequenceEqual(DoorKind.Data.Connects) || DoorKind.Control.Accepts.SequenceEqual(DoorKind.Control.Connects));
    }

    // ---- whole clusters over real connections ----

    private static SimulatedCluster Cluster(string placement, TcpNetwork? tcp, ControlWiring control, long? inbox = null) =>
        new(ClusterProgramTests.Placement(placement), (shape, _) => ClusterTests.Compile(shape, ClusterTests.TwoViews), tcp: tcp, inbox: inbox, control: control with { Tcp = true });

    private static void Tick(SimulatedCluster cluster)
    {
        ClusterTests.PushBoth(cluster);
        cluster.Step();
    }

    // Every survivor failed, and each says which group it was, itself or by its link to that one.
    private static void AssertNamed(SimulatedCluster cluster, int dead)
    {
        for (var g = 0; g < cluster.Programs.Count; g++)
        {
            var fault = SimulatedCluster.Root(cluster.Programs[g].Circuit.Fault!);
            Assert.True(g == dead || fault is GroupFailedException { Group: var named } && named == dead || fault is GroupLinkException { Peer: var peer } && peer == dead, $"group {g}: {fault}");
        }
    }

    /// <summary>A process ends while real connections join the groups. The system closes all of its connections, in any order: what the others say of their links must not hide whose end it was.</summary>
    [Theory]
    [InlineData("before", false)]
    [InlineData("during", false)]
    [InlineData("after", false)]
    [InlineData("between", false)]
    [InlineData("before", true)]
    [InlineData("between", true)]
    public void AProcessThatEnds_IsNamed(string when, bool linksFirst)
    {
        const int Dies = 1;
        var mute = false;
        using var tcp = new TcpNetwork(3) { Relayed = [(0, 1), (0, 2), (1, 2)] };
        using var cluster = Cluster("0|1|2", tcp, new ControlWiring { Holding = g => g == Dies && Volatile.Read(ref mute) });
        Tick(cluster);
        Exception Die()
        {
            if (linksFirst)
            {
                Volatile.Write(ref mute, true); // it is dead, though its threads are here
                tcp.CutAll(Dies, cluster.Incarnation);
                Until(() => cluster.Programs[0].Circuit.Fault is not null && cluster.Programs[2].Circuit.Fault is not null, "the links to break");
                Assert.Null(cluster.Control.Failure); // they wait for its word
            }

            return cluster.Crash(Dies);
        }

        cluster.BeforeTick = g =>
        {
            if (g == Dies && when is "before" or "during")
            {
                if (g == Dies && when == "during")
                {
                    // Its peers have sent all they can, and wait.
                    Until(() => cluster.Programs[0].Circuit.Progress.All(w => w.State == WorkerState.AtExchange), "group 0 to wait");
                }

                if (g == Dies)
                {
                    throw Die();
                }
            }
        };
        cluster.AfterTick = g => _ = when == "after" && g == Dies ? throw Die() : 0;
        if (when == "between")
        {
            Die();
            Until(() => cluster.Programs.All(p => p.Circuit.Fault is not null), "the others to fail, with no tick to tell them");
        }

        ClusterTests.PushBoth(cluster);
        var e = Assert.IsType<GroupFailedException>(Record.Exception(cluster.Step));
        Assert.Equal((Dies, (int?)null), (e.Group, e.Peer));
        Assert.Contains("its process ended", e.Message, StringComparison.Ordinal);
        AssertNamed(cluster, Dies);
        Assert.Throws<DbspPoisonedException>(cluster.Step);
    }

    /// <summary>A group of which nothing is heard has failed, in a tick and between two; it learns of that when it wakes. One that is only slow has not.</summary>
    [Theory]
    [InlineData("silent", true)]
    [InlineData("silent", false)]
    [InlineData("slow", true)]
    public void AGroupThatIsSilent_HasFailed_AndOneThatIsSlowHasNot(string how, bool inTick)
    {
        var quick = new ControlTimes { Beat = TimeSpan.FromMilliseconds(10), Silence = how == "slow" ? TimeSpan.FromSeconds(1) : Short };
        var held = false;
        using var cluster = Cluster("0|1|2", null, new ControlWiring
        {
            Times = end => end == 1 ? quick : ControlTimes.Shipped,
            TimesOf = group => group == 1 ? quick : ControlTimes.Shipped,
            Holding = group => group == 1 && Volatile.Read(ref held),
        });
        Tick(cluster);
        if (how == "slow")
        {
            cluster.BeforeTick = g =>
            {
                if (g == 1)
                {
                    Thread.Sleep(quick.Silence * 1.5);
                }
            };
            Tick(cluster);
            Assert.Null(cluster.Control.Failure);
            return;
        }

        void Silence()
        {
            Volatile.Write(ref held, true);
            Until(() => cluster.Programs[0].Circuit.Fault is not null && cluster.Programs[2].Circuit.Fault is not null, "the others to fail");
            Volatile.Write(ref held, false);
            Until(() => cluster.Programs[1].Circuit.Fault is not null, "the silent one to hear of it");
        }

        cluster.BeforeTick = g =>
        {
            if (g == 1 && inTick)
            {
                Silence();
            }
        };
        if (!inTick)
        {
            Silence();
        }

        var e = Assert.IsType<GroupFailedException>(Record.Exception(cluster.Step));
        Assert.Equal((1, true), (e.Group, e.Message.Contains("nothing was heard of it for 0 s", StringComparison.Ordinal)));
        AssertNamed(cluster, 1);
        Assert.Equal(1, Assert.IsType<GroupFailedException>(SimulatedCluster.Root(cluster.Programs[1].Circuit.Fault!)).Group);
    }

    /// <summary>The control side stands still for an hour, as with a machine that sleeps: neither it nor a group takes the other for silent.</summary>
    [Fact]
    public void AStandstill_FailsNobody()
    {
        var hours = 0L;
        var times = new ControlTimes { Beat = TimeSpan.FromMilliseconds(20), Silence = TimeSpan.FromSeconds(5), Now = () => Stopwatch.GetTimestamp() + (Interlocked.Read(ref hours) * 3600 * Stopwatch.Frequency) };
        using var cluster = Cluster("0|1", null, new ControlWiring { Times = _ => times });
        for (var i = 0; i < 5; i++)
        {
            Tick(cluster);
            Interlocked.Increment(ref hours);
            Thread.Sleep(times.Beat * 2); // every reader looks
        }

        Tick(cluster);
        Assert.All(cluster.Programs, p => Assert.Null(p.Circuit.Fault));
    }

    /// <summary>The groups' control side ends, or says nothing any more: every group fails, and says so.</summary>
    [Theory]
    [InlineData("ends", true)]
    [InlineData("ends", false)]
    [InlineData("silent", true)]
    [InlineData("silent", false)]
    public void AControlSideThatIsGone_FailsEveryGroup(string how, bool inTick)
    {
        var quick = new ControlTimes { Beat = TimeSpan.FromMilliseconds(10), Silence = Short };
        var held = false;
        using var cluster = Cluster("0|1", null, new ControlWiring
        {
            Times = end => end < 0 || how == "ends" ? ControlTimes.Shipped : quick,
            TimesOf = _ => how == "ends" ? ControlTimes.Shipped : quick with { Silence = TimeSpan.FromHours(1) },
            ControlHolding = _ => Volatile.Read(ref held),
        });
        Tick(cluster);
        void Go()
        {
            if (how == "ends")
            {
                cluster.Server!.Cut();
            }
            else
            {
                Volatile.Write(ref held, true);
            }

            Until(() => cluster.Programs.All(p => p.Circuit.Fault is not null), "the groups to fail");
            Volatile.Write(ref held, false);
        }

        cluster.BeforeTick = g =>
        {
            if (inTick && g == 1)
            {
                Until(() => cluster.Programs[0].Circuit.Progress.All(w => w.State == WorkerState.AtExchange), "group 0 to wait");
                Go();
            }
        };
        if (!inTick)
        {
            Go();
        }

        Assert.NotNull(Record.Exception(cluster.Step));
        Assert.All(cluster.Programs, p => Assert.Contains(
            how == "ends" ? "the control connection" : "nothing was heard of it", Assert.IsType<ControlLostException>(SimulatedCluster.Root(p.Circuit.Fault!)).Message, StringComparison.Ordinal));
    }

    /// <summary>A disk that does not answer, when a group writes what it has no room for or reads it back: the tick fails, and names the disk. Nothing is left once it answers.</summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public void ADiskThatDoesNotAnswer_FailsTheTick(bool write, bool tcp)
    {
        var limit = Short;
        var hangs = 0L; // since when; before that no time passes for a disk, which may be slow on a loaded machine
        using var answers = new ManualResetEventSlim();
        using var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0 1|2"), (shape, _) => ClusterTests.Compile(shape, ClusterTests.TwoViews), inbox: 0,
            control: new ControlWiring
            {
                Tcp = tcp,
                Times = end => new ControlTimes { Beat = end < 0 ? TimeSpan.FromSeconds(1) : TimeSpan.FromMilliseconds(10), Disk = limit, Stop = TimeSpan.FromMilliseconds(100) },
                DiskNow = group => () => group == 1 && Interlocked.Read(ref hangs) is > 0 and var since ? Stopwatch.GetTimestamp() - since : 0,
            });
        Tick(cluster);
        cluster.OnDisk = (group, w) =>
        {
            if (group == 1 && w == write)
            {
                Interlocked.CompareExchange(ref hangs, Stopwatch.GetTimestamp(), 0);
                answers.Wait(HangGuard.Timeout);
            }
        };
        ClusterTests.PushBoth(cluster);
        var e = Record.Exception(cluster.Step);
        Assert.Equal(1, Assert.IsType<GroupFailedException>(cluster.Control.Failure).Group);
        Assert.Contains("its disk has not answered for ", e!.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains($"({(write ? "writing to" : "reading from")} {cluster.FileDirectory}", e.Message, StringComparison.Ordinal);
        AssertNamed(cluster, 1);
        answers.Set();
    }

    /// <summary>A link breaks between two groups that are both well: they say so, both, and the error names the two.</summary>
    [Fact]
    public void ALinkBetweenTicks_FailsEveryGroup_WithNoTickToTellThem()
    {
        using var tcp = new TcpNetwork(3) { Relayed = [(0, 2)] };
        using var cluster = Cluster("0|1|2", tcp, new ControlWiring());
        Tick(cluster);
        tcp.Between(0, 2).Cut();
        Until(() => cluster.Programs.All(p => p.Circuit.Fault is not null), "every group to fail");
        var e = Assert.IsType<GroupFailedException>(cluster.Control.Failure);
        Assert.Equal([0, 2], new[] { e.Group, e.Peer!.Value }.Order());
        Assert.Same(e, Record.Exception(cluster.Step));
    }
    /// <summary>A link breaks while a group waits for what should come over it. Its tick ends with that, not with the wait that was ended, so the control side still waits for the other one's word.</summary>
    [Theory]
    [InlineData("0|1")] // a group of one worker has a thread for it too
    [InlineData("0 1|2")]
    public void AWaitThatABrokenLinkEnds_IsNoReasonOfTheGroupsOwn(string groups)
    {
        using var cluster = Cluster(groups, null, new ControlWiring());
        Tick(cluster);
        cluster.BeforeTick = g =>
        {
            if (g == 0)
            {
                return;
            }

            Until(() => cluster.Programs[0].Circuit.Progress.All(w => w.State == WorkerState.AtExchange), "group 0 to wait");
            cluster.Programs[0].Circuit.Abort(Link(1));
            Until(() => cluster.Failure(0) is not null, "its tick to end");
            throw new IOException("no memory");
        };
        Assert.Contains("no memory", Record.Exception(cluster.Step)!.Message, StringComparison.Ordinal);
        Assert.IsType<GroupLinkException>(SimulatedCluster.Root(cluster.Failure(0)!));
        Assert.IsType<GroupLinkException>(SimulatedCluster.Root(cluster.Programs[0].Circuit.Fault!));
        Assert.Equal((1, (int?)null), Assert.IsType<GroupFailedException>(cluster.Control.Failure) is var e ? (e.Group, e.Peer) : default);
    }

    /// <summary>What is told of an abort is what failed the circuit first.</summary>
    [Fact]
    public void AnAbortAfterAnErrorOfItsOwn_TellsThatError()
    {
        using var cluster = Cluster("0|1", null, new ControlWiring());
        var circuit = cluster.Programs[0].Circuit;
        Exception? said = null;
        circuit.Aborted = e => said = e;
        var own = Assert.Throws<InvalidOperationException>(() => circuit.RunTick(new TickGo(9, 0, default)));
        circuit.Abort(Link(1));
        Assert.Same(own, said);
        Assert.Same(own, circuit.Fault);

        // The control side has not heard, and says go: the tick never begins, and what the group gives as the reason is the same.
        Assert.Contains("told to run tick 9", Record.Exception(cluster.Step)!.Message, StringComparison.Ordinal);
        Assert.Same(own, cluster.Failure(0));
    }

    /// <summary>The end of a cluster that was replaced cuts nothing of the next one's.</summary>
    [Fact]
    public void ACrashOfAnEarlierLife_LeavesTheConnectionsAlone()
    {
        using var tcp = new TcpNetwork(2) { Relayed = [(0, 1)] };
        using var old = Cluster("0|1", tcp, new ControlWiring());
        using var cluster = Cluster("0|1", tcp, new ControlWiring());
        Tick(cluster);
        old.Crash(1);
        Tick(cluster);
        Assert.All(cluster.Programs, p => Assert.Null(p.Circuit.Fault));
    }
}
