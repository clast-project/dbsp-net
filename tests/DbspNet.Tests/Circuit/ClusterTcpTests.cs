// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The connections between the groups of a cluster (docs/design-distributed.md, D3, D5 and D10). Required:
//   1. what one group sends another comes whole and in order, markers behind what was sent before them, whatever is full or slow;
//   2. a full link holds up nobody but the workers that send on it, and those only until the abort;
//   3. a link that is cut, altered or closed fails by the name of the other group; one that is slow does not;
//   4. disposing an end waits for no peer, and leaves no thread, buffer or port;
//   5. nobody joins who does not know the secret, and whoever tries keeps nobody out;
//   6. nothing leaves the loopback interface.
// ClusterProgramTests and ClusterRandomProgramTests run whole programs over it.
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using DbspNet.Core.Circuit;
using DbspNet.Sql.Compiler;
using Xunit;

namespace DbspNet.Tests.Circuit;

public class ClusterTcpTests(Xunit.Abstractions.ITestOutputHelper output)
{
    private static ClusterPlacement Placement(string text) => ClusterProgramTests.Placement(text);

    private static TcpNetwork Connected(int groups, bool tight = false, params (int, int)[] relayed)
    {
        var network = new TcpNetwork(groups) { Tight = tight, Relayed = relayed };
        for (var g = 0; g < groups; g++)
        {
            network.Listen(g, 1);
        }

        network.Connect();
        return network;
    }

    private static GroupMessage Message(int from, int position) => new(1, 1, 0, from, GroupMessage.WholeGroup, position, Completes: false);

    // Its first bytes say which it is, the others follow from that.
    private static byte[] Frame(int seed, int length)
    {
        var frame = new byte[length];
        new Random(seed).NextBytes(frame);
        return frame;
    }

    private static void Send(TcpGroupTransport end, int to, int position, byte[] frame, CancellationToken? abort = null)
    {
        using var limit = new CancellationTokenSource(HangGuard.Timeout);
        end.Send(to, Message(0, position), frame, abort ?? limit.Token);
    }

    private static T Within<T>(Func<T> wait)
    {
        T result = default!;
        Exception? thrown = null;
        var thread = new Thread(() => thrown = Record.Exception(() => { result = wait(); })) { IsBackground = true };
        thread.Start();
        Assert.True(thread.Join(HangGuard.Timeout), "it hung");
        return thrown is null ? result : throw thrown;
    }

    private static (GroupMessage Message, byte[] Frame)? Receive(TcpGroupTransport end) => Within(() =>
    {
        if (!end.Receive(out var message, out var frame))
        {
            return ((GroupMessage, byte[])?)null;
        }

        using (frame)
        {
            return (message, frame.Memory.ToArray());
        }
    });

    // Fills the way to a group that is held, until a send would have to wait. Returns how many went.
    private static int Fill(TcpGroupTransport end, int to, int bytes)
    {
        var (sent, waited) = (0, 0);
        while (true)
        {
            Assert.True((long)sent * bytes < 64 << 20, "the link takes whatever it is given");
            using var soon = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
            try
            {
                end.Send(to, Message(0, sent), Frame(sent, bytes), soon.Token);
                sent++;
                waited = 0;
            }
            catch (OperationCanceledException) when (++waited < 2) // the first may be a machine that is busy
            {
            }
            catch (OperationCanceledException)
            {
                return sent;
            }
        }
    }

    // Once the way is full: a small message that waits for room, and how many went out before one did.
    private static (Thread Sender, Func<Exception?> Thrown, int Sent) SendThatWaits(TcpNetwork network, CancellationToken? abort = null)
    {
        for (var sent = 0; ; sent++)
        {
            Exception? thrown = null;
            var waited = network.Waits;
            var sender = new Thread(() => thrown = Record.Exception(() => Send(network.Ends[0], 1, 99, Frame(99, 10), abort)));
            sender.Start();
            Assert.True(SpinWait.SpinUntil(() => network.Waits > waited || !sender.IsAlive, HangGuard.Timeout));
            if (!sender.Join(50))
            {
                return (sender, () => thrown, sent);
            }

            Assert.Null(thrown);
        }
    }

    // ---- messages ----

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void WhatIsSent_ComesWholeAndInOrder(bool tight)
    {
        int[] sizes = [1, 60, 64, 1000, 65_472, 65_473, 200_000, 3, 70_000, 5 << 20, 17];
        const int Rounds = 6;
        using var network = Connected(3, tight);
        var senders = new[] { 0, 1 }.Select(from => new Thread(() =>
        {
            for (var i = 0; i < sizes.Length * Rounds; i++)
            {
                using var limit = new CancellationTokenSource(HangGuard.Timeout);
                network.Ends[from].Send(2, Message(from, i), Frame((from * 1000) + i, sizes[i % sizes.Length]), limit.Token);
                if (i % 10 == 9)
                {
                    network.Ends[from].SendMarker(2, GroupMessage.Marker(1, i, from), new byte[] { 1 });
                }
            }
        })).ToList();
        senders.ForEach(s => s.Start());
        var next = new int[2];
        while (next.Any(n => n < sizes.Length * Rounds))
        {
            var (m, frame) = Receive(network.Ends[2])!.Value;
            if (m.IsMarker)
            {
                Assert.Equal(m.Tick + 1, next[m.Source]);
                continue;
            }

            Assert.Equal(Message(m.Source, next[m.Source]), m);
            Assert.True(Frame((m.Source * 1000) + m.Position, sizes[m.Position % sizes.Length]).AsSpan().SequenceEqual(frame));
            next[m.Source]++;
        }

        senders.ForEach(s => s.Join());
        Assert.Equal(2 * sizes.Length * Rounds, network.Messages);
        Assert.Equal(2 * Rounds * sizes.Sum(s => s + 64L), network.Bytes);
        network.AssertNothingHeld();
    }

    /// <summary>A frame may be as long as the limit. A longer one is refused by its sender, which leaves the link whole, and by a reader, before it has a buffer.</summary>
    [Fact]
    public void AFrameThatIsTooLong_IsRefusedAtBothEnds()
    {
        using var a = new TcpGroupTransport(0, 2, 1, TcpNetwork.Secret) { MostFrameBytes = 1000 };
        using var b = new TcpGroupTransport(1, 2, 1, TcpNetwork.Secret) { MostFrameBytes = 1001 };
        IPEndPoint[] addresses = [a.Address, b.Address];
        var accepts = new Thread(() => a.Connect(addresses, HangGuard.Timeout)) { IsBackground = true };
        accepts.Start();
        b.Connect(addresses, HangGuard.Timeout);
        Assert.True(accepts.Join(HangGuard.Timeout));

        Assert.Contains("a frame of 1002 bytes: 1001 is the most", Assert.Throws<InvalidDataException>(() => Send(b, 0, 0, Frame(0, 1002))).Message, StringComparison.Ordinal);
        Send(b, 0, 0, Frame(0, 1000));
        Assert.Equal(Frame(0, 1000), Receive(a)!.Value.Frame);
        Send(b, 0, 1, Frame(1, 1001));
        var e = Assert.Throws<GroupLinkException>(() => Receive(a));
        Assert.Equal((1, true), (e.Peer, e.Message.Contains("a frame of 1001 bytes, where 1000 is the most", StringComparison.Ordinal)));
        Assert.Equal(0, a.Held);
    }

    /// <summary>The other group reads nothing: a send waits for the abort and leaves nothing behind, a marker waits for nothing, and once the group reads, all
    /// that was sent comes, and the marker last.</summary>
    [Fact]
    public void AFullLink_IsLeftByTheAbort_AndTakesAMarker()
    {
        using var network = Connected(2, tight: true, (0, 1));
        var relay = network.Between(0, 1);
        relay.Hold(toLow: false);
        var sent = Fill(network.Ends[0], 1, 30_000);
        Assert.True(sent > 0);

        using var abort = new CancellationTokenSource();
        var (sender, thrown, more) = SendThatWaits(network, abort.Token);
        Assert.Equal(0, network.Ends[0].Held); // whoever waits for room has no buffer yet, and the writer has put its message elsewhere
        Within(() =>
        {
            network.Ends[0].SendMarker(1, GroupMessage.Marker(1, 1, 0), new byte[] { 7 });
            return 0;
        });
        abort.Cancel();
        Assert.True(sender.Join(HangGuard.Timeout));
        Assert.IsAssignableFrom<OperationCanceledException>(thrown());

        relay.Release(toLow: false);
        for (var i = 0; i < sent + more; i++)
        {
            Assert.Equal(Message(0, i < sent ? i : 99), Receive(network.Ends[1])!.Value.Message);
        }

        Assert.True(Receive(network.Ends[1])!.Value.Message.IsMarker);
        network.AssertNothingHeld();
    }

    /// <summary>A group that stops in the middle of a message, and one whose messages nobody has taken yet, hold up no other's.</summary>
    [Fact]
    public void AStalledLink_HoldsUpNoOther()
    {
        using var network = Connected(3, tight: true, (0, 1));
        network.Between(0, 1).Alter = (toLow, passed, bytes) =>
        {
            if (toLow && passed + bytes.Length > 100)
            {
                network.Between(0, 1).Hold(toLow: true); // some of the frame went, the rest does not
            }

            return bytes.Length;
        };
        Send(network.Ends[1], 0, 0, Frame(1, 500_000));
        for (var i = 0; i < 20; i++)
        {
            using var limit = new CancellationTokenSource(HangGuard.Timeout);
            network.Ends[2].Send(0, Message(2, i), Frame(i, 1000), limit.Token);
            Assert.Equal(Message(2, i), Receive(network.Ends[0])!.Value.Message);
        }

        network.Between(0, 1).Alter = null;
        network.Between(0, 1).Release(toLow: true);
        Assert.Equal(Frame(1, 500_000), Receive(network.Ends[0])!.Value.Frame);
    }

    /// <summary>What came and was not taken is bounded: then the sender waits.</summary>
    [Fact]
    public void AGroupThatReceivesNothing_FillsUp()
    {
        using var network = Connected(2, tight: true);
        Assert.InRange(Fill(network.Ends[0], 1, 200_000), 1, 40);
    }

    // ---- links that fail ----

    [Theory]
    [InlineData("closed", "closed without a goodbye")]
    [InlineData("reset", "")] // it may see the relay close first
    [InlineData("in a header", "closed in the middle of a message")]
    [InlineData("in a frame", "closed in the middle of a message")]
    [InlineData("length", "carried something else than was sent: no message")]
    [InlineData("header", "carried something else than was sent: ")]
    public void ALinkThatIsCutOrAltered_FailsByName_AfterWhatCameBefore(string how, string expected)
    {
        using var network = Connected(2, tight: false, (0, 1));
        Send(network.Ends[0], 1, 0, Frame(0, 1000));
        Assert.Equal(1000, Receive(network.Ends[1])!.Value.Frame.Length);
        var relay = network.Between(0, 1);
        switch (how)
        {
            case "closed" or "reset":
                relay.Cut(reset: how == "reset");
                break;
            case "in a header":
                relay.Alter = TcpNetwork.Relay.CutAfter(20);
                break;
            case "in a frame":
                relay.Alter = TcpNetwork.Relay.CutAfter(200);
                break;
            default:
                relay.Alter = TcpNetwork.Relay.Damage(how == "length" ? 2 : 20, 0x40);
                break;
        }

        // It may be cut before this goes out.
        Record.Exception(() => Send(network.Ends[0], 1, 1, Frame(1, 1000)));
        var e = Record.Exception(() => Receive(network.Ends[1]));
        Assert.Contains(expected, e!.Message, StringComparison.Ordinal);
        Assert.Equal(0, Assert.IsType<GroupLinkException>(e).Peer);
        Assert.Contains("groups 1 and 0", e.Message, StringComparison.Ordinal);

        // Whoever sends learns of it too.
        Assert.Equal(0, Assert.Throws<GroupLinkException>(() => Send(network.Ends[1], 0, 0, Frame(0, 10))).Peer);
    }

    /// <summary>A write that fails says nothing about what had come before: whole messages are given out first, also one that the reader still has in hand.</summary>
    [Fact]
    public void AWriteThatFails_DoesNotOvertakeWhatCame()
    {
        using var network = Connected(2, tight: true, (0, 1));
        network.Ends[1].Send(0, Message(1, 0), Frame(0, 1000), default);
        network.Ends[1].Send(0, Message(1, 1), Frame(1, 1000), default);
        Assert.True(SpinWait.SpinUntil(() => network.Ends[0].Held == 2, HangGuard.Timeout)); // the reader waits, so it sees nothing of the link
        network.Between(0, 1).Cut(reset: true);
        Exception? failed = null;
        Assert.True(SpinWait.SpinUntil(() => (failed = Record.Exception(() => Send(network.Ends[0], 1, 0, Frame(0, 10)))) is not null, HangGuard.Timeout));
        Assert.Contains("written to", Assert.IsType<GroupLinkException>(failed).Message, StringComparison.Ordinal);
        Assert.Equal(Message(1, 0), Receive(network.Ends[0])!.Value.Message);
        Assert.Equal(Message(1, 1), Receive(network.Ends[0])!.Value.Message);
        Assert.Equal(1, Assert.Throws<GroupLinkException>(() => Receive(network.Ends[0])).Peer);
    }

    /// <summary>A worker that waits for room is told that the link is gone.</summary>
    [Fact]
    public void ACutLink_EndsASendThatWaits()
    {
        using var network = Connected(2, tight: true, (0, 1));
        network.Between(0, 1).Hold(toLow: false);
        Fill(network.Ends[0], 1, 30_000);
        var (sender, thrown, _) = SendThatWaits(network);
        network.Between(0, 1).Cut();
        Assert.True(sender.Join(HangGuard.Timeout));
        var e = thrown();
        if (e is null && OperatingSystem.IsWindows())
        {
            // There the relay's system still takes what was on its way, so the worker may get its room just before the link is known to be gone. Then the next ones are told.
            output.WriteLine("the send that waited got its room");
            Assert.True(SpinWait.SpinUntil(() => (e = Record.Exception(() => Send(network.Ends[0], 1, 100, Frame(100, 10)))) is not null, HangGuard.Timeout));
        }

        Assert.Equal(1, Assert.IsType<GroupLinkException>(e).Peer);
    }

    [Fact]
    public void AGroupThatLeaves_IsReportedOnce_AndCannotBeSentTo()
    {
        using var network = Connected(3);
        Send(network.Ends[1], 0, 0, Frame(0, 100));
        network.Ends[1].Dispose(); // what it has sent still goes out
        Assert.Equal(100, Receive(network.Ends[0])!.Value.Frame.Length);
        Assert.Equal(1, Assert.Throws<GroupLeftException>(() => Receive(network.Ends[0])).Peer);
        Assert.Contains("group 1 has left", Assert.Throws<GroupLinkException>(() => Send(network.Ends[0], 1, 0, Frame(0, 10))).Message, StringComparison.Ordinal);

        // The others go on.
        Send(network.Ends[2], 0, 0, Frame(0, 200));
        Assert.Equal(200, Receive(network.Ends[0])!.Value.Frame.Length);
    }

    /// <summary>What was sent, and the goodbye, arrive though the other end had yet to read them when this one was disposed.</summary>
    [Fact]
    public void WhatAGroupSentBeforeItLeft_Arrives()
    {
        using var a = new TcpGroupTransport(0, 2, 1, TcpNetwork.Secret) { WaitingBytes = 1 }; // its reader stops at the second message
        using var b = new TcpGroupTransport(1, 2, 1, TcpNetwork.Secret);
        IPEndPoint[] addresses = [a.Address, b.Address];
        var accepts = new Thread(() => a.Connect(addresses, HangGuard.Timeout)) { IsBackground = true };
        accepts.Start();
        b.Connect(addresses, HangGuard.Timeout);
        Assert.True(accepts.Join(HangGuard.Timeout));
        const int Frames = 10; // together more than the reader takes at once, so the last are still in the connection
        for (var i = 0; i < Frames; i++)
        {
            Send(b, 0, i, Frame(i, 10_000));
        }

        b.Dispose();
        for (var i = 0; i < Frames; i++)
        {
            Assert.Equal(Frame(i, 10_000), Receive(a)!.Value.Frame);
        }

        Assert.Equal(1, Assert.Throws<GroupLeftException>(() => Receive(a)).Peer);
    }

    /// <summary>Whoever is disposed with something left to send has not left in good order.</summary>
    [Fact]
    public void AnEndDisposedWithAFullQueue_SaysNoGoodbye_AndWaitsForNobody()
    {
        using var network = Connected(2, tight: true, (0, 1)); // its patience is short
        var relay = network.Between(0, 1);
        relay.Hold(toLow: false);
        var sent = Fill(network.Ends[0], 1, 30_000);
        network.Ends[0].SendMarker(1, GroupMessage.Marker(1, 1, 0), new byte[] { 7 }); // behind the one that is being written
        Within(() =>
        {
            network.Ends[0].Dispose();
            return 0;
        });
        Assert.Equal((0L, 0), (network.Ends[0].Held, network.Ends[0].Threads));
        relay.Release(toLow: false);
        Exception? e = null;
        for (var i = 0; i <= sent && e is null; i++)
        {
            e = Record.Exception(() => Receive(network.Ends[1]));
        }

        Assert.IsType<GroupLinkException>(e);
    }

    /// <summary>The same when the connection has room, and it is the writer that did not get to run in time: a goodbye would say that all was sent.</summary>
    [Fact]
    public void AnEndDisposedBeforeItsWriterWrote_SaysNoGoodbye()
    {
        using var writing = new ManualResetEventSlim();
        using var go = new ManualResetEventSlim();
        using var a = new TcpGroupTransport(0, 2, 1, TcpNetwork.Secret);
        using var b = new TcpGroupTransport(1, 2, 1, TcpNetwork.Secret)
        {
            GoodbyePatience = TimeSpan.FromMilliseconds(50),
            Writing = () =>
            {
                writing.Set();
                go.Wait(HangGuard.Timeout);
            },
        };
        IPEndPoint[] addresses = [a.Address, b.Address];
        var accepts = new Thread(() => a.Connect(addresses, HangGuard.Timeout)) { IsBackground = true };
        accepts.Start();
        b.Connect(addresses, HangGuard.Timeout);
        Assert.True(accepts.Join(HangGuard.Timeout));
        Send(b, 0, 0, Frame(0, 100));
        Assert.True(writing.Wait(HangGuard.Timeout));
        var disposes = new Thread(b.Dispose) { IsBackground = true }; // it waits for the writer's thread in the end
        disposes.Start();
        Exception? e;
        try
        {
            e = Record.Exception(() => Receive(a));
        }
        finally
        {
            go.Set();
        }

        Assert.True(disposes.Join(HangGuard.Timeout));
        Assert.Contains("closed without a goodbye", Assert.IsType<GroupLinkException>(e).Message, StringComparison.Ordinal);
        Assert.Equal(0, b.Held);
    }

    [Fact]
    public void DisposingAnEnd_EndsWhateverWaitsInIt()
    {
        using var network = Connected(2, tight: true, (0, 1));
        Send(network.Ends[0], 1, 0, Frame(0, 1000));
        Send(network.Ends[0], 1, 1, Frame(1, 1000));
        Assert.True(SpinWait.SpinUntil(() => network.Ends[1].Held == 2, HangGuard.Timeout)); // one that waits, and one in the reader's hand
        network.Between(0, 1).Hold(toLow: false);
        Fill(network.Ends[0], 1, 30_000);
        var (sender, thrown, _) = SendThatWaits(network);
        var got = true;
        var receiver = new Thread(() => got = network.Ends[0].Receive(out _, out _));
        receiver.Start();
        network.Ends[0].Dispose();
        Assert.True(sender.Join(HangGuard.Timeout) & receiver.Join(HangGuard.Timeout));
        Assert.IsType<ObjectDisposedException>(thrown());
        Assert.False(got);
        network.Ends[1].Dispose(); // with what it received and nobody took
        Assert.Equal(0, network.Ends[1].Held);
        Assert.Throws<ObjectDisposedException>(() => Send(network.Ends[0], 1, 0, Frame(0, 10)));
    }

    // ---- whole clusters ----

    private static SimulatedCluster Cluster(TcpNetwork tcp, string placement, bool control = false) =>
        new(Placement(placement), (shape, _) => ClusterTests.Compile(shape, ClusterTests.TwoViews), tcp: tcp, control: ClusterTests.Control(control));

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void ACutLink_FailsTheTickInEveryGroup(bool between, bool control)
    {
        using var tcp = new TcpNetwork(3) { Relayed = [(0, 2)] };
        using var cluster = Cluster(tcp, "0 1|2|3", control);
        ClusterTests.PushBoth(cluster);
        cluster.Step();
        if (between)
        {
            tcp.Between(0, 2).Cut();
            Assert.True(SpinWait.SpinUntil(() => cluster.Programs[0].Circuit.Fault is not null && cluster.Programs[2].Circuit.Fault is not null, HangGuard.Timeout));
        }
        else
        {
            tcp.Between(0, 2).Alter = TcpNetwork.Relay.CutAfter(0);
        }

        ClusterTests.PushBoth(cluster);
        var e = Record.Exception(cluster.Step);
        var link = Assert.IsType<GroupLinkException>(control ? Assert.IsType<GroupFailedException>(e).InnerException : e);
        Assert.Contains(link.Peer, new[] { 0, 2 });
        Assert.StartsWith(
            "the connection between groups ", Assert.IsType<GroupFailedException>(cluster.Control.Failure).Message, StringComparison.Ordinal); // both say so: nobody waits
        Assert.All(cluster.Programs, p => Assert.NotNull(p.Circuit.Fault));
        Assert.Throws<DbspPoisonedException>(cluster.Step);
    }

    /// <summary>A link that stands still has lost nothing: the tick waits, whatever the control side asks, and goes on when the link does.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AStalledLink_IsNotTakenForALoss(bool control)
    {
        using var tcp = new TcpNetwork(2) { Relayed = [(0, 1)] };
        using var whole = ClusterTests.Compile(ExecutionShape.SingleProcess(3), ClusterTests.TwoViews);
        using var cluster = Cluster(tcp, "0 1|2", control);
        cluster.Poll = TimeSpan.FromMilliseconds(1);
        var asked = 0;
        cluster.Asked = (_, found) =>
        {
            if (found.Unsettled.Count > 0 && ++asked == 20)
            {
                tcp.Between(0, 1).Release(toLow: true);
            }
        };
        tcp.Between(0, 1).Hold(toLow: true);
        foreach (var table in new[] { "t", "u" })
        {
            whole.Table(table).Push(Enumerable.Range(0, 50).Select(i => (new object?[] { i, i }, 1L)));
        }

        ClusterTests.PushBoth(cluster);
        whole.Step();
        cluster.Step();
        Assert.True(asked >= 20);
        Assert.Equal(whole.Outputs["q0"].CurrentView, cluster.CurrentView("q0"));
        Assert.Equal(whole.Outputs["q1"].CurrentView, cluster.CurrentView("q1"));
    }

    /// <summary>Between two ticks a group may leave, and the others stay whole. In a tick it may not: whoever is in one fails, also if it has sent all it
    /// has to.</summary>
    [Theory]
    [InlineData("between")]
    [InlineData("in")]
    [InlineData("before the next")]
    public void AGroupThatLeaves(string when)
    {
        using var tcp = new TcpNetwork(2);
        using var cluster = Cluster(tcp, "0|1");
        ClusterTests.PushBoth(cluster);
        cluster.Step();
        if (when == "in")
        {
            // Group 1 closes as it is told to begin. Group 0 has nothing more to send by then, and waits.
            cluster.BeforeTick = group =>
            {
                if (group == 1)
                {
                    Assert.True(SpinWait.SpinUntil(() => cluster.Programs[0].Circuit.Progress.All(w => w.State == WorkerState.AtExchange), HangGuard.Timeout));
                    cluster.Exchanges[1].Dispose(); // its own receive thread takes no offence: only group 0 can say so
                    Assert.True(SpinWait.SpinUntil(() => cluster.Programs[0].Circuit.Fault is not null, HangGuard.Timeout), "group 0 waits still");
                }
            };
            var e = Record.Exception(cluster.Step);
            Assert.Equal(1, Assert.IsType<GroupLeftException>(SimulatedCluster.Root(cluster.Failure(0)!)).Peer);
            Assert.NotNull(e);
            return;
        }

        cluster.Exchanges[1].Dispose();
        Assert.True(SpinWait.SpinUntil(() => Record.Exception(() => Send(tcp.Ends[0], 1, 0, Frame(0, 100))) is GroupLinkException, HangGuard.Timeout));
        Assert.True(cluster.Exchanges[0].Receiving);
        Assert.Null(cluster.Programs[0].Circuit.Fault);
        if (when == "before the next")
        {
            Assert.IsAssignableFrom<Exception>(Record.Exception(cluster.Step));
            Assert.All(cluster.Programs, p => Assert.NotNull(p.Circuit.Fault));
        }
    }

    // ---- who may join ----

    private static readonly IPAddress Loopback = IPAddress.Loopback;

    private static Socket Dial(IPEndPoint address)
    {
        var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = (int)HangGuard.Timeout.TotalMilliseconds };
        socket.Connect(address);
        return socket;
    }

    internal static byte[] Hello(uint magic = 0x48584244, uint version = 1, int from = 1, int to = 0, long incarnation = 7)
    {
        var hello = new byte[56];
        BinaryPrimitives.WriteUInt32LittleEndian(hello, magic);
        BinaryPrimitives.WriteUInt32LittleEndian(hello.AsSpan(4), version);
        BinaryPrimitives.WriteInt32LittleEndian(hello.AsSpan(8), from);
        BinaryPrimitives.WriteInt32LittleEndian(hello.AsSpan(12), to);
        BinaryPrimitives.WriteInt64LittleEndian(hello.AsSpan(16), incarnation);
        return hello;
    }

    private static int ReadToEnd(Socket socket)
    {
        var (total, buffer) = (0, new byte[1000]);
        try
        {
            while (socket.Receive(buffer) is > 0 and var n)
            {
                total += n;
            }
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.ConnectionReset)
        {
        }

        return total;
    }

    /// <summary>Whatever else connects is closed, and keeps no group out, not even by saying nothing.</summary>
    [Fact]
    public void Strangers_AreTurnedAway_AndTheClusterStarts()
    {
        using var a = new TcpGroupTransport(0, 2, 7, TcpNetwork.Secret) { HandshakePatience = TimeSpan.FromHours(1) };
        using var b = new TcpGroupTransport(1, 2, 7, TcpNetwork.Secret);
        IPEndPoint[] addresses = [a.Address, b.Address];
        var accepts = new Thread(() => a.Connect(addresses, HangGuard.Timeout)) { IsBackground = true };
        accepts.Start();
        using var silent = Dial(a.Address);
        for (var i = 0; i < 20; i++)
        {
            using var gone = Dial(a.Address);
            gone.LingerState = new LingerOption(true, 0); // a reset, perhaps before it is accepted
        }

        foreach (var hello in (byte[][])
            [Hello(magic: 1), Hello(version: 2), Hello(from: 0), Hello(from: 2), Hello(from: -1), Hello(to: 1), Hello(incarnation: 6), Hello(incarnation: 8),
             [.. "GET / HTTP/1.1\r\nHost: localhost\r\nAccept: text/html, */*\r\n\r\n"u8]])
        {
            using var stranger = Dial(a.Address);
            stranger.Send(hello);
            Assert.Equal(0, ReadToEnd(stranger)); // it is told nothing
        }

        // Someone who says the right things and does not know the secret.
        using (var stranger = Dial(a.Address))
        {
            stranger.Send(Hello());
            var answer = new byte[64];
            for (var n = 0; n < answer.Length;)
            {
                var more = stranger.Receive(answer.AsSpan(n));
                Assert.True(more > 0);
                n += more;
            }

            stranger.Send(answer.AsSpan(32)); // the proof it was given is not its own
            Assert.Equal(0, ReadToEnd(stranger));
        }

        Assert.True(accepts.IsAlive);
        b.Connect(addresses, HangGuard.Timeout);
        Assert.True(accepts.Join(HangGuard.Timeout));
        Assert.Equal(0, ReadToEnd(silent));
        Send(b, 0, 3, Frame(3, 100));
        Assert.Equal(Frame(3, 100), Receive(a)!.Value.Frame);

        // Nobody can connect any more.
        Assert.Throws<SocketException>(() => Dial(a.Address));
    }

    /// <summary>However many connect and say nothing, only so many are heard. The oldest goes, so whoever comes next is heard.</summary>
    [Fact]
    public void ACrowdOfStrangers_IsBounded_AndKeepsNoGroupOut()
    {
        using var a = new TcpGroupTransport(0, 2, 7, TcpNetwork.Secret) { HandshakePatience = TimeSpan.FromHours(1), MostHeard = 2 };
        using var b = new TcpGroupTransport(1, 2, 7, TcpNetwork.Secret);
        IPEndPoint[] addresses = [a.Address, b.Address];
        var accepts = new Thread(() => a.Connect(addresses, HangGuard.Timeout)) { IsBackground = true };
        accepts.Start();
        var strangers = Enumerable.Range(0, 5).Select(_ => Dial(a.Address)).ToList();
        try
        {
            strangers.Take(3).ToList().ForEach(s => Assert.Equal(0, ReadToEnd(s)));
            Assert.All(strangers.Skip(3), s => Assert.False(s.Poll(TimeSpan.Zero, SelectMode.SelectRead), "it was closed too"));
            b.Connect(addresses, HangGuard.Timeout);
            Assert.True(accepts.Join(HangGuard.Timeout));
            Send(b, 0, 3, Frame(3, 100));
            Assert.Equal(Frame(3, 100), Receive(a)!.Value.Frame);
        }
        finally
        {
            strangers.ForEach(s => s.Dispose());
        }
    }

    /// <summary>A connection that is neither made nor refused, as with a listener whose backlog is full, ends with the patience, and with disposal.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AConnectionThatIsNeverMade_HoldsNobodyUp(bool dispose)
    {
        using var asked = new ManualResetEventSlim();
        using var group = new TcpGroupTransport(1, 2, 1, TcpNetwork.Secret)
        {
            Reached = () =>
            {
                asked.Set();
                Thread.Sleep(1);
                return false;
            },
        };
        Exception? thrown = null;
        var connects = new Thread(() => thrown = Record.Exception(
            () => group.Connect([group.Address, group.Address], dispose ? TimeSpan.FromHours(1) : TimeSpan.FromMilliseconds(50)))) { IsBackground = true };
        connects.Start();
        Assert.True(asked.Wait(HangGuard.Timeout));
        if (dispose)
        {
            group.Dispose();
        }

        Assert.True(connects.Join(HangGuard.Timeout));
        Assert.True(dispose ? thrown is ObjectDisposedException : thrown is GroupLinkException { Peer: 0 }, thrown?.ToString());
    }

    /// <summary>A group does not talk to whoever happens to listen where it was told that another one does.</summary>
    [Fact]
    public void AListenerWithoutTheSecret_IsRefused()
    {
        using var other = new TcpGroupTransport(0, 2, 1, new byte[32]);
        using var group = new TcpGroupTransport(1, 2, 1, TcpNetwork.Secret);
        IPEndPoint[] addresses = [other.Address, group.Address];
        var accepts = new Thread(() => Record.Exception(() => other.Connect(addresses, HangGuard.Timeout)));
        accepts.Start();
        var e = Assert.Throws<GroupLinkException>(() => group.Connect(addresses, HangGuard.Timeout));
        Assert.Contains("does not know the cluster's secret", e.Message, StringComparison.Ordinal);
        Assert.Equal(0, e.Peer);
        other.Dispose();
        Assert.True(accepts.Join(HangGuard.Timeout));
    }

    [Fact]
    public void AGroupThatDoesNotCome_IsNamed()
    {
        // Its time is up once group 1 is here, however long that takes (#246).
        using var a = new TcpGroupTransport(0, 3, 1, TcpNetwork.Secret) { GivesUp = missing => !missing.Contains(1) };
        using var b = new TcpGroupTransport(1, 3, 1, TcpNetwork.Secret);
        using var c = new TcpGroupTransport(2, 3, 1, TcpNetwork.Secret);
        IPEndPoint[] addresses = [a.Address, b.Address, c.Address];
        var connects = new Thread(() => Record.Exception(() => b.Connect(addresses, HangGuard.Timeout)));
        connects.Start();
        var e = Assert.Throws<GroupLinkException>(() => a.Connect(addresses, HangGuard.Timeout));
        Assert.Equal((2, true), (e.Peer, e.Message.Contains("waited for group 2 to connect", StringComparison.Ordinal)));

        // One that listens and never answers.
        using var mute = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        mute.Bind(new IPEndPoint(Loopback, 0));
        mute.Listen();
        e = Assert.Throws<GroupLinkException>(() => c.Connect([(IPEndPoint)mute.LocalEndPoint!, b.Address, c.Address], TimeSpan.FromMilliseconds(100)));
        Assert.Equal((0, true), (e.Peer, e.Message.Contains("could not connect to group 0", StringComparison.Ordinal)));

        // Disposal ends the wait.
        b.Dispose();
        Assert.True(connects.Join(HangGuard.Timeout));
    }

    /// <summary>Disposal also ends a connection that is being made.</summary>
    [Fact]
    public void DisposingAnEndThatConnects_EndsThat()
    {
        using var a = new TcpGroupTransport(0, 2, 1, TcpNetwork.Secret); // listens, and does not answer
        using var b = new TcpGroupTransport(1, 2, 1, TcpNetwork.Secret);
        Exception? thrown = null;
        var connects = new Thread(() => thrown = Record.Exception(() => b.Connect([a.Address, b.Address], TimeSpan.FromHours(1))));
        connects.Start();
        Assert.False(connects.Join(50));
        b.Dispose();
        Assert.True(connects.Join(HangGuard.Timeout));
        Assert.NotNull(thrown);
        Assert.Throws<SocketException>(() => Dial(b.Address));
    }

    // ---- where ----

    [Fact]
    public void NothingLeavesTheLoopbackInterface()
    {
        foreach (var address in (IPAddress[])[IPAddress.Any, IPAddress.IPv6Any, IPAddress.Parse("192.0.2.1"), IPAddress.Parse("::ffff:192.0.2.1")])
        {
            Assert.Contains("loopback", Assert.Throws<NotSupportedException>(() => new TcpGroupTransport(0, 2, 1, TcpNetwork.Secret, address)).Message, StringComparison.Ordinal);
            using var end = new TcpGroupTransport(1, 2, 1, TcpNetwork.Secret);
            Assert.Contains("loopback", Assert.Throws<NotSupportedException>(
                () => end.Connect([new IPEndPoint(address, 5), end.Address], HangGuard.Timeout)).Message, StringComparison.Ordinal);
        }

        using var listens = new TcpGroupTransport(0, 1, 1, TcpNetwork.Secret);
        Assert.True(Loopback.Equals(listens.Address.Address) && listens.Address.Port > 0);
    }

    [Fact]
    public void Misuse_IsRefused()
    {
        Assert.Throws<ArgumentException>(() => new TcpGroupTransport(0, 2, 1, new byte[15]));
        Assert.Throws<ArgumentOutOfRangeException>(() => new TcpGroupTransport(2, 2, 1, TcpNetwork.Secret));
        using var network = Connected(2);
        Assert.Throws<ArgumentException>(() => Send(network.Ends[0], 0, 0, Frame(0, 10)));
        Assert.Throws<ArgumentException>(() => Send(network.Ends[0], 1, 0, []));
        Assert.Throws<InvalidOperationException>(() => network.Ends[0].Connect([.. network.Ends.Select(e => e.Address)], HangGuard.Timeout));
        using var alone = new TcpGroupTransport(0, 2, 1, TcpNetwork.Secret);
        Assert.Throws<InvalidOperationException>(() => Send(alone, 1, 0, Frame(0, 10)));
    }
}
