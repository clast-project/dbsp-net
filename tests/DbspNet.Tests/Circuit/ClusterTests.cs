// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The parts of a cluster's group (docs/design-distributed.md, D4, D5, D10, D13). Required:
//   1. a group's exchange keeps the contract of ExchangePort, across groups and inside one;
//   2. a message that is late, out of order, or there twice, or of an earlier life of the cluster, changes nothing; one that
//      cannot be for this group, or is not what it says, fails the circuit;
//   3. an operator that fails in one group fails the tick in every group, with the reason, and leaves nothing behind;
//   4. what needs every worker is refused in a group, what does not is allowed, and a partial circuit that is no group is
//      still refused both.
using System.Buffers.Binary;
using DbspNet.Core.IO;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Connectors;
using DbspNet.Tests.Persistence;
using Xunit;
using Bucket = System.Collections.Generic.IReadOnlyList<System.Collections.Generic.KeyValuePair<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>>;

namespace DbspNet.Tests.Circuit;

public class ClusterTests
{
    internal static readonly string[] Tables =
    [
        "CREATE TABLE t (k INT, v INT)",
        "CREATE TABLE u (k INT, w INT)",
    ];

    internal static ParallelCompiledProgram Compile(ExecutionShape shape, params string[] queries)
    {
        Assert.True(SqlProgram.TryCompileParallel(
            [.. Tables, .. queries.Select((q, i) => $"CREATE VIEW q{i} AS {q}")],
            new HashSet<string>(queries.Select((_, i) => "q" + i)), shape, out var program));
        return program!;
    }

    private static ClusterPlacement Placement(string text) => ClusterProgramTests.Placement(text);

    // ---- the port ----

    /// <summary>One exchange, joined by hand: a port for each worker.</summary>
    internal sealed class Ports : IDisposable
    {
        public Ports(string placement, Func<long, int, int, int[]>? order = null, NetworkFaults? faults = null, long incarnation = 1,
            long? inbox = null, int? capacity = null, Action<bool>? onDisk = null, string? directory = null, TimeSpan? patience = null, Action? onClose = null, Action? onCreate = null)
        {
            var p = Placement(placement);
            Network = new InMemoryNetwork(p.Groups, faults) { Capacity = capacity };
            FileDirectory = directory ?? FileDirectory;
            Endpoints = [.. Enumerable.Range(0, p.Groups).Select(g => Network.Connect(g, incarnation))];
            Groups = [.. Endpoints.Select((e, g) => new GroupExchanges(p, g, e)
            {
                SourceOrder = order,
                InboxBudget = inbox ?? long.MaxValue,
                FileDirectory = FileDirectory,
                OnDisk = onDisk,
                OnClose = onClose,
                OnCreate = onCreate,
                DisposePatience = patience ?? HangGuard.Timeout,
            })];
            Exchanges = [.. Groups.Select((g, i) => (GroupExchange<Bucket>)g.Create<Bucket>(p.Shape(i, () => g), 0, "test"))];
            var rows = new Stream<ZSet<StructuralRow, Z64>> { RowFormat = ExchangeRowFormat.Of(new Schema([new SchemaColumn("k", new SqlIntegerType(true))])) };
            All = new ExchangePort<Bucket>[p.Workers];
            for (var g = 0; g < p.Groups; g++)
            {
                for (var i = 0; i < p.WorkersOf(g).Length; i++)
                {
                    var codec = new CodecSource<Bucket>("0 (test)", "test", null, ExchangePayload.Bucket(rows));
                    Assert.Null(codec.Resolve());
                    var id = p.WorkersOf(g)[i];
                    All[id] = Exchanges[g].OpenPort(new WorkerIdentity(id, i), codec, Abort.Token);
                }
            }

            foreach (var g in Groups)
            {
                g.Start(1, e =>
                {
                    Failures.Enqueue(e);
                    OnFailure?.Invoke();
                    Abort.Cancel();
                });
            }
        }

        /// <summary>Where the groups write what they have no room for.</summary>
        public string FileDirectory { get; } = Path.Combine(Path.GetTempPath(), "dbspnet-ports-" + Guid.NewGuid().ToString("N"));

        public string[] Files => Directory.Exists(FileDirectory) ? Directory.GetFiles(FileDirectory) : [];

        public CancellationTokenSource Abort { get; } = new();

        public System.Collections.Concurrent.ConcurrentQueue<Exception> Failures { get; } = new();

        /// <summary>Called on the receive thread that refused a message, before the abort.</summary>
        public Action? OnFailure { get; set; }

        public InMemoryNetwork Network { get; }

        public IGroupTransport[] Endpoints { get; }

        public GroupExchanges[] Groups { get; }

        public GroupExchange<Bucket>[] Exchanges { get; }

        public ExchangePort<Bucket>[] All { get; }

        public void Dispose()
        {
            Array.ForEach(Groups, g => g.Dispose());
            Array.ForEach(Exchanges, e => e.Dispose());
            Abort.Dispose();
            Assert.Equal(0, Network.Queued);
            Assert.All(Groups, g => Assert.Equal((0L, false, 0L, 0L), (g.HeldFrames, g.Receiving, g.Inbox.Bytes, g.Inbox.FileBytes)));
            Assert.Empty(Files);
            if (Directory.Exists(FileDirectory))
            {
                Directory.Delete(FileDirectory);
            }
        }
    }

    internal static List<KeyValuePair<StructuralRow, Z64>> Rows(params int[] keys) =>
        [.. keys.Select(k => new KeyValuePair<StructuralRow, Z64>(new StructuralRow([k]), new Z64(k - 5)))];

    internal static string Text(Bucket batch) => string.Join(",", batch.Select(kv => $"{kv.Key[0]}x{kv.Value.Value}"));

    [Theory]
    [InlineData("0|1|2", 0)]
    [InlineData("0 2|1", 0)]
    [InlineData("0 1 2", 0)]
    [InlineData("0|1|2", 1)]
    [InlineData("0 2|1", 2)]
    [InlineData("0 2|1", 3)]
    public void Ports_KeepTheExchangeContract(string placement, int faults)
    {
        const int W = 3;
        using var ports = new Ports(placement, faults: faults == 0 ? null : new NetworkFaults(faults, Delayed: 60, Copied: 50) { LongestCopyDelay = 10 });
        var sending = false;
        ports.Network.Quiet = _ => !Volatile.Read(ref sending);
        Int128[]?[] metadata = [null, [], [Int128.MaxValue, -1]];
        for (var tick = 0; tick < 3; tick++)
        {
            // One thread will do: a send never waits, and every completion is sent before the first wait.
            Volatile.Write(ref sending, true);
            foreach (var p in ports.All)
            {
                var me = p.Worker.GlobalId;
                Assert.Equal(W, p.HeldBuckets);
                p.Send((me + 1) % W, Rows(me, tick), 2);
                p.Send((me + 1) % W, Rows(me + 10), 1);
                p.Broadcast(Rows(me + 20, 1, 2), 3);
                p.Multicast([.. Enumerable.Range(0, W).Where(j => j != (me + 1) % W)], Rows(me + 30), 1);
                p.Complete(metadata[me]);
            }

            Volatile.Write(ref sending, false);
            foreach (var p in ports.All)
            {
                var me = p.Worker.GlobalId;
                var got = new List<(int Source, string Rows)>();
                while (p.Receive(out var source, out var batch))
                {
                    got.Add((source, Text(batch)));
                }

                var from = (me + W - 1) % W;
                Assert.Equal(
                    Enumerable.Range(0, W).SelectMany(s => (string[])
                        [.. s == from ? [$"{s}x{s - 5},{tick}x{tick - 5}", $"{s + 10}x{s + 5}"] : Array.Empty<string>(), $"{s + 20}x{s + 15},1x-4,2x-3", .. s == from ? Array.Empty<string>() : [$"{s + 30}x{s + 25}"]],
                        (s, rows) => (s, rows)),
                    got);
                Assert.Equal((3 * W) + 3 + (W - 1), p.ReceivedRows);
                Assert.All(Enumerable.Range(0, W), s => Assert.Equal(metadata[s], p.Metadata(s)));
            }

            Array.ForEach(ports.Groups, g => g.EndTick());
        }

        Assert.Empty(ports.Failures);
        var met = ports.Groups.Select(g => g.Received).ToArray();
        Assert.Equal(faults > 0, met.Any(m => m.HeldBack > 0));
        Assert.Equal(faults > 0, met.Any(m => m.Duplicates + m.FinishedTick > 0));
        Assert.All(met, m => Assert.Equal(0, m.HeldBackNow));
    }

    /// <summary>However many workers a group has, it is sent a broadcast once, and each of them gets a batch of its own.</summary>
    [Fact]
    public void ABroadcast_GoesToEachGroupOnce()
    {
        using var ports = new Ports("0|1 2 3|4 5");
        ports.All[0].Broadcast(Rows(7, 8), 2);
        Assert.Equal((2L, 2L), (ports.Network.Messages, ports.Network.Broadcasts));
        Array.ForEach(ports.All, p => p.Complete());
        var batches = ports.All.Select(p =>
        {
            Assert.True(p.Receive(out var source, out var batch));
            Assert.Equal((0, "7x2,8x3"), (source, Text(batch)));
            Assert.False(p.Receive(out _, out _));
            return batch;
        }).ToArray();
        Assert.Equal(6, batches.Distinct(ReferenceEqualityComparer.Instance).Count());
    }

    /// <summary>A batch for some workers goes once to a group whose workers are all among them, once for each to another, and to
    /// nobody else.</summary>
    [Fact]
    public void AMulticast_GoesToTheWorkersItNames()
    {
        using var ports = new Ports("0 6|1 2 3|4 5|7 8");
        ports.All[0].Multicast([0, 1, 3, 4, 5], Rows(7, 8), 2);
        Assert.Equal((3L, 1L), (ports.Network.Messages, ports.Network.Broadcasts));
        Array.ForEach(ports.All, p => p.Complete());
        foreach (var p in ports.All)
        {
            var named = p.Worker.GlobalId is 0 or 1 or 3 or 4 or 5;
            Assert.Equal(named, p.Receive(out var source, out var batch));
            if (named)
            {
                Assert.Equal((0, "7x2,8x3"), (source, Text(batch)));
                Assert.False(p.Receive(out _, out _));
            }

            Assert.Equal(named ? 2 : 0, p.ReceivedRows);
        }

        Assert.Empty(ports.Failures);
    }

    [Fact]
    public void Misuse_IsRefused()
    {
        using var ports = new Ports("0|1");
        var (a, b) = (ports.All[0], ports.All[1]);
        Assert.Throws<InvalidOperationException>(() => a.Receive(out _, out _));
        a.Send(1, Rows(1), 1);
        a.Complete();
        Assert.Throws<InvalidOperationException>(() => a.Send(1, Rows(1), 1));
        Assert.Throws<InvalidOperationException>(() => a.Complete());
        Assert.Throws<InvalidOperationException>(() => a.ReceivedRows);
        Assert.Throws<InvalidOperationException>(() => a.Metadata(0));
        b.Complete();
        Assert.False(a.Receive(out _, out _));
        Assert.Equal(0, a.ReceivedRows);

        // b has yet to receive: its group is not done, and the tick after must wait for that.
        Assert.Contains("without receiving", Assert.Throws<InvalidOperationException>(ports.Groups[1].EndTick).Message, StringComparison.Ordinal);
        Assert.True(b.Receive(out _, out _));
        Assert.False(b.Receive(out _, out _));
        ports.Groups[1].EndTick();
        Assert.Empty(ports.Failures);
    }

    /// <summary>What an abort leaves in the inboxes goes back to the pool (<see cref="Ports.Dispose"/> looks).</summary>
    [Fact]
    public void WhatWasNotReceived_IsLetGo()
    {
        using var ports = new Ports("0|1 2");
        ports.All[0].Broadcast(Rows(1), 1);
        ports.All[0].Send(1, Rows(2), 1);
        ports.All[0].Complete();
        Assert.True(SpinWait.SpinUntil(() => ports.Groups[1].HeldFrames == 4, HangGuard.Timeout));
        ports.Abort.Cancel();
        ports.All[1].Complete();
        Assert.Throws<OperationCanceledException>(() => ports.All[1].Await());
    }

    /// <summary>A completion says how much its source sent, and nobody else can say it for a remote source.</summary>
    [Theory]
    [InlineData(0, 0)]
    [InlineData(2, 1)]
    [InlineData(1, 2)]
    public void ACompletionThatCountsOtherThanWhatCame_IsRefused(long batches, long rows)
    {
        using var ports = new Ports("0|1");
        ports.All[0].Send(1, Rows(1), 1);
        Forge(ports, new ExchangeCompletion(batches, rows, null), position: 1);
        ports.All[1].Complete();
        Assert.True(ports.All[1].Receive(out _, out _));
        Assert.Contains("completed with", Assert.Throws<ExchangeFrameException>(() => ports.All[1].Receive(out _, out _)).Message, StringComparison.Ordinal);
    }

    internal static void Forge(Ports ports, ExchangeCompletion completion, int position, int destination = 1, long tick = 1, long incarnation = 1)
    {
        using var frame = completion.Encode();
        using var limit = new CancellationTokenSource(HangGuard.Timeout); // the test's, not the circuit's: some send after its abort
        ports.Endpoints[0].Send(1, new GroupMessage(incarnation, tick, 0, 0, destination, position, Completes: true), frame.Memory, limit.Token);
    }

    internal static readonly ExchangeCompletion Nothing = new(0, 0, null);

    // Until group 1's receive thread has met this.
    internal static void AwaitReceived(Ports ports, Func<GroupReceiveCounts, bool> met) =>
        Assert.True(SpinWait.SpinUntil(() => met(ports.Groups[1].Received) || !ports.Failures.IsEmpty, HangGuard.Timeout));

    /// <summary>A message waits for the ones before it. A copy is ignored, whether its original waits, was filed, or is of a
    /// finished tick; so is whatever an earlier life of the cluster says.</summary>
    [Fact]
    public void WhatComesEarlyWaits_AndWhatComesAgainIsIgnored()
    {
        using var ports = new Ports("0|1 2", incarnation: 7);
        void Say(int position, int destination, long tick = 1, long incarnation = 7) =>
            Forge(ports, Nothing, position, destination, tick, incarnation);
        Say(0, 1, incarnation: 6);
        Forge(ports, new ExchangeCompletion(99, 99, null), position: 700, destination: 55, tick: 8, incarnation: 2);
        AwaitReceived(ports, m => m.OlderIncarnation == 2);

        Say(1, 2);
        Say(1, 2);
        AwaitReceived(ports, m => m.Duplicates == 1);
        Assert.Equal((1, 1, 1), (ports.Groups[1].Received.HeldBack, ports.Groups[1].Received.HeldBackNow, ports.Groups[1].Received.MostHeldBack));
        ports.All[1].Complete();
        ports.All[2].Complete();
        Exception? thrown = null;
        var waits = new Thread(() => thrown = Record.Exception(ports.All[2].Await)) { IsBackground = true };
        waits.Start();
        var early = waits.Join(50);
        Say(0, 1);
        if (!waits.Join(HangGuard.Timeout))
        {
            ports.Abort.Cancel();
            waits.Join();
        }

        Assert.Null(thrown);
        Assert.False(early);
        Say(0, 1);
        Say(1, 2);
        AwaitReceived(ports, m => m.Duplicates == 3);
        Assert.Equal((1, 0, 1), (ports.Groups[1].Received.HeldBack, ports.Groups[1].Received.HeldBackNow, ports.Groups[1].Received.MostHeldBack));

        Assert.False(ports.All[1].Receive(out _, out _));
        Assert.False(ports.All[2].Receive(out _, out _));
        ports.Groups[1].EndTick();
        Say(0, 1);
        Say(1, 2);
        AwaitReceived(ports, m => m.FinishedTick == 2);

        // It moved nothing on: the next tick's messages are no copies, and are in turn.
        Say(0, 1, tick: 2);
        Say(1, 2, tick: 2);
        Say(1, 2, tick: 2);
        AwaitReceived(ports, m => m.Duplicates == 4);
        Assert.Empty(ports.Failures);
        Assert.Equal((4, 2, 2), (ports.Groups[1].Received.Duplicates, ports.Groups[1].Received.FinishedTick, ports.Groups[1].Received.OlderIncarnation));
        Assert.Equal(1, ports.Groups[1].Received.HeldBack);
    }

    /// <summary>Two messages in one place are copies only if they say the same, whether the first was filed or waits.</summary>
    [Theory]
    [InlineData(0, "content")]
    [InlineData(1, "content")]
    [InlineData(0, "destination")]
    [InlineData(1, "destination")]
    public void AnotherMessageInTheSamePlace_IsRefused(int position, string differs)
    {
        using var ports = new Ports("0|1 2");
        Forge(ports, Nothing, position);
        Forge(ports, differs == "content" ? new ExchangeCompletion(1, 0, null) : Nothing, position, destination: differs == "content" ? 1 : 2);
        Assert.True(SpinWait.SpinUntil(() => !ports.Failures.IsEmpty, HangGuard.Timeout));
        Assert.Contains("another message came in its place", Assert.Single(ports.Failures).Message, StringComparison.Ordinal);
    }

    /// <summary>A copy that was damaged on the way is no copy, and nobody but the receive thread would see it.</summary>
    [Fact]
    public void ADamagedCopy_IsRefused()
    {
        using var ports = new Ports("0|1 2");
        Forge(ports, Nothing, position: 0);
        AwaitReceived(ports, _ => ports.Groups[1].HeldFrames == 1);
        ports.Network.Damage = (_, frame) => frame[30] ^= 1; // its checksum still says what the first one's did
        Forge(ports, Nothing, position: 0);
        Assert.True(SpinWait.SpinUntil(() => !ports.Failures.IsEmpty, HangGuard.Timeout));
        Assert.Contains("does not match its bytes", Assert.Single(ports.Failures).Message, StringComparison.Ordinal);
    }

    /// <summary>A message is refused, or the transport fails, when the workers have all they need, and the tick ends before the
    /// receive thread has failed the circuit: the tick must not be reported done.</summary>
    [Theory]
    [InlineData("refused")]
    [InlineData("damaged header")]
    [InlineData("closed")]
    public void ATickThatEndsAfterARefusal_Fails(string how)
    {
        using var refused = new ManualResetEventSlim();
        using var ended = new ManualResetEventSlim();
        using var ports = new Ports("0|1"); // disposed first: its receive threads use the events
        ports.OnFailure = () =>
        {
            refused.Set();
            ended.Wait(HangGuard.Timeout);
        };
        ports.All[0].Complete();
        ports.All[1].Complete();
        Assert.False(ports.All[1].Receive(out _, out _));
        Exception? e;
        try
        {
            if (how == "closed")
            {
                ports.Endpoints[1].Dispose();
            }
            else
            {
                ports.Network.DamageHeader = how == "refused" ? null : header => header[8] ^= 1;
                Forge(ports, new ExchangeCompletion(1, 0, null), position: 0);
            }

            Assert.True(refused.Wait(HangGuard.Timeout));
            e = Record.Exception(ports.Groups[1].EndTick);
        }
        finally
        {
            ended.Set();
        }

        Assert.NotNull(e);
        Assert.Same(Assert.Single(ports.Failures), e);
    }

    /// <summary>A copy that comes as the tick ends is filed before the end or after it, never while the positions are cleared:
    /// both take the group's gate.</summary>
    [Fact]
    public void FilingAMessage_AndEndingATick_ExcludeEachOther()
    {
        using var ports = new Ports("0|1");
        var group = ports.Groups[1];
        Forge(ports, Nothing, position: 0);
        ports.All[1].Complete();
        Assert.False(ports.All[1].Receive(out _, out _));
        Exception? thrown = null;
        var ends = new Thread(() => thrown = Record.Exception(group.EndTick)) { IsBackground = true };
        bool came, ended;
        GroupReceiveCounts whileHeld;
        lock (group.Gate)
        {
            // The receive thread takes the frame just before it takes the gate. Without the gate it would count it, and let it go.
            Forge(ports, Nothing, position: 0);
            came = SpinWait.SpinUntil(() => group.HeldFrames == 1 || group.Received.Duplicates == 1, HangGuard.Timeout);
            ends.Start();
            ended = ends.Join(100);
            whileHeld = group.Received;
        }

        Assert.True(ends.Join(HangGuard.Timeout));
        Assert.Null(thrown);
        Assert.True(came);
        Assert.False(ended);
        Assert.Equal((0, 0), (whileHeld.Duplicates, whileHeld.FinishedTick));
        AwaitReceived(ports, m => m.Duplicates + m.FinishedTick == 1);
        Assert.Empty(ports.Failures);
    }

    /// <summary>A message for which the tick has no place cannot wait for ever: the tick fails when it ends.</summary>
    [Fact]
    public void AMessageBeyondACompletion_FailsTheTick()
    {
        using var ports = new Ports("0|1");
        Forge(ports, Nothing, position: 5);
        AwaitReceived(ports, m => m.HeldBackNow == 1);
        ports.All[0].Complete();
        ports.All[1].Complete();
        Assert.False(ports.All[1].Receive(out _, out _));
        Assert.Contains("its source had completed", Assert.Throws<InvalidDataException>(ports.Groups[1].EndTick).Message, StringComparison.Ordinal);
    }

    /// <summary>A worker is woken by the last completion, wherever it comes from, and by nothing before it.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AWorkerWaits_ForEverySource(bool remoteLast)
    {
        using var ports = new Ports("0 1|2");
        ports.All[0].Complete();
        var (first, last) = remoteLast ? (1, 2) : (2, 1);
        ports.All[first].Complete();
        var done = new Thread(() =>
        {
            try
            {
                ports.All[0].Await();
            }
            catch (OperationCanceledException)
            {
            }
        });
        done.Start();
        Assert.False(done.Join(50));
        ports.All[last].Complete();
        var woke = done.Join(HangGuard.Timeout);
        ports.Abort.Cancel();
        done.Join();
        Assert.True(woke);
    }

    // ---- messages ----

    [Fact]
    public void AMessagesHeader_IsReadAsItWasWritten_OrRefused()
    {
        var message = new GroupMessage(long.MaxValue, 1L << 40, 70_000, 12, GroupMessage.WholeGroup, int.MaxValue, Completes: true);
        var bytes = new byte[GroupMessage.Bytes];
        message.Write(bytes);
        Assert.Equal(message, GroupMessage.Read(bytes));
        for (var i = 0; i < bytes.Length; i++)
        {
            bytes[i] ^= 0x10;
            Assert.Throws<InvalidDataException>(() => GroupMessage.Read(bytes));
            bytes[i] ^= 0x10;
        }

        Assert.Throws<InvalidDataException>(() => GroupMessage.Read(bytes.AsSpan(0, GroupMessage.Bytes - 1)));

        // A right checksum does not make every value one.
        bytes[40] = 2;
        BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(48), ContentChecksum.Of(bytes.AsSpan(0, 48)));
        Assert.Contains("0 or 1", Assert.Throws<InvalidDataException>(() => GroupMessage.Read(bytes)).Message, StringComparison.Ordinal);
    }

    /// <summary>A header that cannot be read fails every group, and its frame is let go (disposing the cluster checks that).</summary>
    [Fact]
    public void ADamagedHeader_FailsEveryGroup()
    {
        using var cluster = new SimulatedCluster(Placement("0 1|2"), (shape, _) => Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        var armed = 1;
        cluster.Network.DamageHeader = header => header[8] ^= (byte)Interlocked.Exchange(ref armed, 0);
        cluster.Push(p => p.Table("t").Push(Enumerable.Range(0, 50).Select(i => (new object?[] { i, i }, 1L))));
        Assert.IsType<InvalidDataException>(Assert.ThrowsAny<Exception>(cluster.Step));
        Assert.All(cluster.Programs, p => Assert.NotNull(p.Circuit.Fault));
    }

    public static TheoryData<string, string> Tampered => new()
    {
        { "newer incarnation", "which another has replaced" },
        { "later tick", "a message of tick 2 was expected" },
        { "exchange", "exchanges" },
        { "own source", "its source is no worker of another group" },
        { "no source", "its source is no worker of another group" },
        { "destination", "its destination is no worker of group" },
        { "no position", "it has no position" },
        { "another in its place", "another message came in its place" },
    };

    /// <summary>No fault of a transport does this (D10), so each is a bug, and fails the tick in every group.</summary>
    [Theory]
    [MemberData(nameof(Tampered))]
    public void AMessageThatCannotCome_FailsEveryGroup(string what, string expected)
    {
        using var cluster = new SimulatedCluster(Placement("0 1|2"), (shape, _) => Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        void Tick()
        {
            cluster.Push(p => p.Table("t").Push(Enumerable.Range(0, 50).Select(i => (new object?[] { i, i }, 1L))));
            cluster.Step();
        }

        Tick();
        var armed = 1;
        cluster.Network.Tamper = (to, m) => to == 0 && Interlocked.Exchange(ref armed, 0) == 1
            ? what switch
            {
                "newer incarnation" => [m with { Incarnation = m.Incarnation + 1 }],
                "later tick" => [m with { Tick = m.Tick + 1 }],
                "exchange" => [m with { Exchange = 99 }],
                "own source" => [m with { Source = 1 }],
                "no source" => [m with { Source = 3 }],
                "destination" => [m with { Destination = 2 }],
                "no position" => [m with { Position = -1 }],
                "another in its place" => [m with { Destination = 1 - m.Destination }, m],
                _ => throw new ArgumentException(what),
            }
            : [m];

        Assert.Contains(expected, Assert.Throws<InvalidDataException>(Tick).Message, StringComparison.Ordinal);
        Assert.All(cluster.Programs, p => Assert.NotNull(p.Circuit.Fault));
    }

    /// <summary>A peer that runs ahead can fail a group which has yet to begin the tick. It is that tick's failure, with its reason;
    /// only the next one finds a poisoned circuit.</summary>
    [Fact]
    public void AMessageThatFailsAGroupBeforeItBegins_IsTheTicksFailure()
    {
        using var cluster = new SimulatedCluster(Placement("0|1"), (shape, _) => Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        cluster.Network.Tamper = (to, m) => to == 0 ? [m with { Exchange = 99 }] : [m];
        cluster.BeforeTick = group =>
        {
            if (group == 0)
            {
                SpinWait.SpinUntil(() => cluster.Programs[0].Circuit.Fault is not null, HangGuard.Timeout);
            }
        };
        Assert.Contains("exchanges", Assert.Throws<InvalidDataException>(cluster.Step).Message, StringComparison.Ordinal);
        cluster.BeforeTick = null;
        Assert.Throws<DbspPoisonedException>(cluster.Step);
    }

    /// <summary>A frame that was damaged fails every group. Above all a completion that no longer looks like one, for which its
    /// worker would wait for ever.</summary>
    [Theory]
    [InlineData(true, 5, "not of the kind it says")]
    [InlineData(false, 5, "not of the kind it says")]
    [InlineData(true, 30, "")]
    [InlineData(false, 60, "")]
    public void ADamagedFrame_FailsEveryGroup(bool completion, int at, string expected)
    {
        using var cluster = new SimulatedCluster(Placement("0 1|2"), (shape, _) => Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        var armed = 1;
        cluster.Network.Damage = (m, frame) =>
        {
            if (m.Completes == completion && Interlocked.Exchange(ref armed, 0) == 1)
            {
                frame[at] ^= 3; // of a type, the other one
            }
        };
        cluster.Push(p => p.Table("t").Push(Enumerable.Range(0, 50).Select(i => (new object?[] { i, i }, 1L))));
        var e = Assert.ThrowsAny<Exception>(cluster.Step);
        Assert.Equal(0, armed);
        Assert.True(e is InvalidDataException or ExchangeFrameException, e.ToString());
        Assert.Contains(expected, e.Message, StringComparison.Ordinal);
        Assert.All(cluster.Programs, p => Assert.NotNull(p.Circuit.Fault));
    }

    /// <summary>More groups than one wait can take handles.</summary>
    [Fact]
    public void AClusterOfManyGroups_Runs()
    {
        using var cluster = new SimulatedCluster(
            new ClusterPlacement([.. Enumerable.Range(0, 66).Select(g => new[] { g })]), (shape, _) => Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        cluster.Push(p => p.Table("t").Push(Enumerable.Range(0, 200).Select(i => (new object?[] { i, i }, 1L))));
        cluster.Step();
        Assert.Equal(200, cluster.CurrentView("q0").Count);
    }

    /// <summary>The groups' shares of a row add up as in one circuit, whatever a part of the sum would be.</summary>
    [Fact]
    public void AWeightThatFitsOnlyInTotal_IsRead()
    {
        using var whole = Compile(ExecutionShape.SingleProcess(3), "SELECT 1 AS one FROM t");
        using var cluster = new SimulatedCluster(Placement("0|1|2"), (shape, _) => Compile(shape, "SELECT 1 AS one FROM t"));

        // A key of each worker.
        var keys = new int?[3];
        for (var k = 0; keys.Contains(null); k++)
        {
            var row = new object?[] { k, 0 };
            cluster.Push(p => p.Table("t").Push([(row, 1L)]));
            cluster.Step();
            keys[Array.FindIndex(cluster.ShardDeltas("q0"), d => !d.IsEmpty)] ??= k;
            cluster.Push(p => p.Table("t").Push([(row, -1L)]));
            cluster.Step();
        }

        var rows = keys.Zip(new[] { long.MaxValue, 1L, -1L }, (k, w) => (new object?[] { k, 0 }, w)).ToArray();
        cluster.Push(p => p.Table("t").Push(rows));
        whole.Table("t").Push(rows);
        cluster.Step();
        whole.Step();
        Assert.Equal(long.MaxValue, Assert.Single(cluster.CurrentDelta("q0")).Value.Value);
        Assert.Equal(whole.Outputs["q0"].CurrentDelta, cluster.CurrentDelta("q0"));
    }

    [Fact]
    public void ABatchAfterItsSourceCompleted_IsRefused()
    {
        using var ports = new Ports("0|1");
        ports.All[0].Complete();
        Forge(ports, new ExchangeCompletion(0, 0, null), position: 1);
        Assert.True(SpinWait.SpinUntil(() => !ports.Failures.IsEmpty, HangGuard.Timeout));
        Assert.Contains("its source had completed", Assert.Single(ports.Failures).Message, StringComparison.Ordinal);
    }

    // ---- failures ----

    /// <summary>The groups fail together, whichever has the bad row, and each says why.</summary>
    [Theory]
    [InlineData("0 1|2 3", false)]
    [InlineData("0|1|2|3", false)]
    [InlineData("3|0 1 2", false)]
    [InlineData("3|0 1 2", true)]
    public void AnOperatorThatFails_FailsTheTickInEveryGroup(string placement, bool tcp)
    {
        for (var bad = 0; bad < 4; bad++)
        {
            using var cluster = new SimulatedCluster(
                Placement(placement), (shape, _) => Compile(shape, "SELECT DISTINCT 100 / v AS q FROM t", "SELECT k, COUNT(*) AS n FROM t GROUP BY k"), control: Control(tcp));
            void Push(int n, bool zero) => cluster.Push(p =>
            {
                p.Table("t").Push(Enumerable.Range(1, n).Select(i => (new object?[] { i, i }, 1L)));
                if (zero)
                {
                    p.Table("t").Insert(1000 + bad, 0);
                }
            });

            Push(100, zero: false);
            cluster.Step();
            Assert.All(cluster.Exchanges, e => Assert.True(e.Receiving));
            Push(100, zero: true);
            var e = Assert.ThrowsAny<Exception>(cluster.Step);
            Assert.Contains("divide by zero", e.Message, StringComparison.OrdinalIgnoreCase);

            var failures = Enumerable.Range(0, cluster.Programs.Count).Select(g => SimulatedCluster.Root(cluster.Failure(g)!)).ToArray();
            Assert.All(failures, f => Assert.Contains("divide by zero", f.Message, StringComparison.OrdinalIgnoreCase));
            Assert.Single(failures, f => (tcp || f.GetType() == e.GetType()) && !f.Message.StartsWith("group ", StringComparison.Ordinal));
            Assert.All(cluster.Programs, p => Assert.NotNull(p.Circuit.Fault));
            Assert.Throws<DbspPoisonedException>(cluster.Step);
            var exchanges = cluster.Exchanges;
            cluster.Dispose(); // nothing held, nothing queued
            Assert.All(exchanges, x => Assert.False(x.Receiving));
        }
    }

    [Fact]
    public void ALinkThatFails_FailsTheTickInEveryGroup()
    {
        using var cluster = new SimulatedCluster(Placement("0 1|2"), (shape, _) => Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        cluster.Step();
        cluster.Network.Tamper = (_, _) => throw new IOException("the link is down");
        Assert.Equal("the link is down", Assert.Throws<IOException>(cluster.Step).Message);
        Assert.All(cluster.Programs, p => Assert.NotNull(p.Circuit.Fault));
    }

    // ---- the cluster's rule (ClusterWatch) ----

    internal static readonly string[] TwoViews = ["SELECT k, COUNT(*) AS n FROM t GROUP BY k", "SELECT w, COUNT(*) AS n FROM u GROUP BY w"];

    internal static void PushBoth(SimulatedCluster cluster) => cluster.Push(p =>
    {
        foreach (var table in new[] { "t", "u" })
        {
            p.Table(table).Push(Enumerable.Range(0, 50).Select(i => (new object?[] { i, i }, 1L)));
        }
    });

    /// <summary>How the groups reach the control side: over connections of its own, or by direct calls.</summary>
    internal static ControlWiring Control(bool tcp) => new() { Tcp = tcp };

    // The verdict, without where each worker was.
    internal static string Verdict(SimulatedCluster cluster, Exception e)
    {
        var hang = Assert.IsType<DbspHangException>(e);
        Assert.All(cluster.Programs, p =>
        {
            var fault = p.Circuit.Fault is AggregateException many ? Assert.Single(many.InnerExceptions) : p.Circuit.Fault;
            Assert.True(cluster.Server is null ? ReferenceEquals(hang, fault) : hang.Message == Assert.IsType<DbspHangException>(fault).Message, fault?.ToString());
        });
        Assert.Equal(cluster.Placement.Workers, hang.Workers.Count);
        return hang.Message.Split('\n')[0];
    }

    /// <summary>A message that never comes fails every group with the same exception, which says which one it was: the first or the
    /// last of its source, whether or not others are held back behind it.</summary>
    [Theory]
    [InlineData("0|1", 0, 1, 0, false)]
    [InlineData("0|1", 1, 0, 1, false)]
    [InlineData("0 1|2", 1, 0, 2, false)]
    [InlineData("0 1|2", 0, 1, 1, false)]
    [InlineData("2|3|0 1", 0, 2, 2, false)]
    [InlineData("0 1|2", 1, 0, 2, true)]
    [InlineData("2|3|0 1", 0, 2, 2, true)]
    public void AMessageThatIsLost_FailsEveryGroup_ByName(string placement, int from, int to, int position, bool tcp)
    {
        using var cluster = new SimulatedCluster(Placement(placement), (shape, _) => Compile(shape, TwoViews), control: Control(tcp));
        PushBoth(cluster);
        cluster.Step();
        var source = cluster.Placement.WorkersOf(from)[^1];
        var sent = 0;
        cluster.Network.Tamper = (g, m) =>
        {
            if ((g, m.Exchange, m.Source) != (to, 1, source))
            {
                return [m];
            }

            Interlocked.Increment(ref sent);
            return m.Position == position ? [] : [m];
        };
        PushBoth(cluster);
        var e = Record.Exception(cluster.Step);
        Assert.True(sent > position, $"only {sent} were sent");
        Assert.StartsWith(
            $"Tick 2 of the cluster hung: a message from group {from} to group {to} was lost: message {position} of worker {source} in exchange 1 (",
            Verdict(cluster, e!), StringComparison.Ordinal);
        Assert.True(cluster.Network.Markers > 0);
    }

    /// <summary>Whole links that carry nothing: nothing of a source came, so only the marker says that there was something.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ALinkThatLosesEverything_FailsEveryGroup(bool tcp)
    {
        using var cluster = new SimulatedCluster(Placement("0|1"), (shape, _) => Compile(shape, TwoViews), control: Control(tcp));
        cluster.Network.Tamper = (_, _) => [];
        Assert.StartsWith("Tick 1 of the cluster hung: a message from group 0 to group 1 was lost: message 0 of worker 0 in exchange 0 (",
            Verdict(cluster, Record.Exception(cluster.Step)!), StringComparison.Ordinal);
    }

    /// <summary>A link that is slow, for however long, has lost nothing. Its messages here come only once a marker is behind them, and
    /// each marker is sent once.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ASlowLink_IsNotTakenForALoss(bool tcp)
    {
        using var whole = Compile(ExecutionShape.SingleProcess(3), TwoViews);
        using var cluster = new SimulatedCluster(Placement("0 1|2"), (shape, _) => Compile(shape, TwoViews),
            network: new InMemoryNetwork(2, new NetworkFaults(5, Delayed: 100, Copied: 20)), control: Control(tcp));
        cluster.Network.Quiet = _ => false;
        cluster.Poll = TimeSpan.FromMilliseconds(1);
        for (var tick = 0; tick < 3; tick++)
        {
            foreach (var table in new[] { "t", "u" })
            {
                whole.Table(table).Push(Enumerable.Range(0, 50).Select(i => (new object?[] { i, i }, 1L)));
            }

            PushBoth(cluster);
            whole.Step();
            cluster.Step();
            Assert.Equal(whole.Outputs["q0"].CurrentView, cluster.CurrentView("q0"));
            Assert.Equal(whole.Outputs["q1"].CurrentView, cluster.CurrentView("q1"));
        }

        // Not against the reports: a group may send more between its report and its marker, which then has a total that no report had.
        var markers = cluster.Network.MarkersSent.Select(m => (m.From, m.To, GroupMarker.Decode(m.Bytes).Total)).ToArray();
        Assert.NotEmpty(markers);
        Assert.Distinct(markers);
    }

    /// <summary>The groups take two exchanges in opposite orders. Neither can tell: each waits for the other.</summary>
    [Theory]
    [InlineData("0|1", false)]
    [InlineData("0 1|2 3", false)]
    [InlineData("0 1|2 3", true)]
    public void GroupsThatWaitForEachOther_AreADeadlock(string placement, bool tcp)
    {
        using var cluster = new SimulatedCluster(Placement(placement), (shape, _) => Compile(shape, TwoViews), control: Control(tcp));
        foreach (var circuit in cluster.Programs[1].Circuit.Replicas)
        {
            var ops = (List<IOperator>)circuit.Operators;
            var order = ops.Select((op, i) => (op, at: circuit.OperatorLabel(i) switch { "q0" => 2, "q1" => 1, _ => 0 })).OrderBy(x => x.at).Select(x => x.op).ToList();
            Assert.False(order.SequenceEqual(ops));
            ops.Clear();
            ops.AddRange(order);
        }

        PushBoth(cluster);
        Assert.Equal("Tick 1 of the cluster hung: every group waits for another, and nothing is on its way (a deadlock).",
            Verdict(cluster, Record.Exception(cluster.Step)!));
    }

    // ---- a group's report ----

    /// <summary>What a report counts: each message once, whether filed or held back; and what a marker adds.</summary>
    [Fact]
    public void AReport_SaysWhatWasSentWhatCameAndWhatIsMissing()
    {
        using var ports = new Ports("0|1 2");
        var none = Array.Empty<WorkerProgress>();
        GroupReport Of(int g) => ports.Groups[g].Report(1, none);
        ports.Network.Tamper = (_, m) => m is { Destination: 1, Position: 1 } ? [] : [m, m];
        ports.All[0].Send(1, Rows(1), 1);
        ports.All[0].Send(1, Rows(2), 1);
        ports.All[0].Send(2, Rows(3), 1);
        ports.All[0].Complete();
        Assert.Equal(5, Of(0).Sent[1]);
        AwaitReceived(ports, m => m.Duplicates == 4);
        Assert.Equal((4, 0, null), (Of(1).Received[0], Of(1).Marked[0], Of(1).Missing[0]));

        // A group that runs says nothing; this one does so again once its worker waits.
        ports.Groups[0].Mark(1, [Worker(0)], 1);
        Assert.Equal(0, ports.Network.Markers);
        var waits = Worker(0);
        waits.EnterWait(WorkerState.AtExchange, new WaitPointTests.Gate(outside: true));
        for (var i = 0; i < 3; i++)
        {
            ports.Groups[0].Mark(1, [waits], 1);
        }

        Assert.Equal(1, ports.Network.Markers);
        Assert.True(SpinWait.SpinUntil(() => Of(1).Marked[0] == 5, HangGuard.Timeout));
        Assert.Equal(new MissingMessage(0, "test", 0, 1), Of(1).Missing[0]);
        Assert.Equal((4L, 0L), (Of(1).Received[0], ports.Groups[0].HeldFrames));
    }

    /// <summary>A group that is done still says what it sent in the tick, and its next tick is counted anew.</summary>
    [Fact]
    public void AGroupThatIsDone_StillMarksWhatItSent()
    {
        using var ports = new Ports("0|1");
        void Tick()
        {
            Array.ForEach(ports.All, p => p.Complete());
            foreach (var p in ports.All)
            {
                while (p.Receive(out _, out _))
                {
                }
            }
        }

        Tick();
        Array.ForEach(ports.Groups, g => g.EndTick());
        ports.All[0].Send(1, Rows(1), 1);
        Tick();
        ports.Groups[0].EndTick();
        Assert.Equal((GroupState.Done, GroupState.Running), (ports.Groups[0].Report(2, []).State, ports.Groups[0].Report(1, []).State));
        ports.Groups[0].Mark(2, [], 1);
        Assert.True(SpinWait.SpinUntil(() => ports.Groups[1].Report(2, []).Marked[0] == 3, HangGuard.Timeout));
        Assert.Null(ports.Groups[1].Report(2, []).Missing[0]);
        ports.Groups[1].EndTick();
        Assert.Equal(0, ports.Groups[1].Report(3, []).Marked[0]);
        Assert.Empty(ports.Failures);
    }

    /// <summary>An exchange may be left out of a tick: a marker does not count what was sent in it before.</summary>
    [Fact]
    public void AMarker_CountsThisTickAlone()
    {
        using var ports = new Ports("0|1");
        Array.ForEach(ports.All, p => p.Complete());
        Assert.All(ports.All, p => Assert.False(p.Receive(out _, out _)));
        Array.ForEach(ports.Groups, g => g.EndTick());
        var waits = Worker(0);
        waits.EnterWait(WorkerState.AtExchange, new WaitPointTests.Gate(outside: true));
        ports.Groups[0].Mark(2, [waits], 1);
        Assert.True(SpinWait.SpinUntil(() => ports.Groups[1].Report(2, []).Marked[0] == 1, HangGuard.Timeout));
        Assert.Null(ports.Groups[1].Report(2, []).Missing[0]);
    }

    /// <summary>A marker of another tick or life says nothing here, and is no fault that was counted.</summary>
    [Fact]
    public void AnOldMarker_IsIgnored_AndOneThatCannotBe_IsRefused()
    {
        using var ports = new Ports("0|1", incarnation: 4);
        void Say(long incarnation, long tick, params (int, int, int)[] sent) => SayTotal(9, incarnation, tick, sent);
        void SayTotal(long total, long incarnation, long tick, params (int, int, int)[] sent) =>
            ports.Endpoints[0].SendMarker(1, GroupMessage.Marker(incarnation, tick, 0), new GroupMarker(total, sent).Encode());
        Say(3, 1);
        AwaitReceived(ports, m => m.OlderIncarnation == 1);
        Say(4, 0);
        Say(4, 1, (0, 0, 9));
        Assert.True(SpinWait.SpinUntil(() => ports.Groups[1].Report(1, []).Marked[0] == 9, HangGuard.Timeout));
        Assert.Equal(new MissingMessage(0, "test", 0, 0), ports.Groups[1].Report(1, []).Missing[0]);
        Assert.Equal((0L, 0L), (ports.Groups[1].Received.FinishedTick, ports.Groups[1].HeldFrames));

        // A copy of an earlier one overtaken by it changes nothing; a later one counts. What an earlier life says shows when both have come.
        SayTotal(7, 4, 1);
        Say(3, 1);
        AwaitReceived(ports, m => m.OlderIncarnation == 2);
        Assert.Equal((9, true), (ports.Groups[1].Report(1, []).Marked[0], ports.Groups[1].Report(1, []).Missing[0] is not null));
        SayTotal(10, 4, 1);
        Assert.True(SpinWait.SpinUntil(() => ports.Groups[1].Report(1, []).Marked[0] == 10, HangGuard.Timeout));
        Assert.Empty(ports.Failures);

        foreach (var bad in new[] { (1, 0, 1), (-1, 0, 1), (0, 1, 1), (0, 2, 1), (0, -1, 1) })
        {
            using var others = new Ports("0|1");
            others.Endpoints[0].SendMarker(1, GroupMessage.Marker(1, 1, 0), new GroupMarker(1, [bad]).Encode());
            Assert.True(SpinWait.SpinUntil(() => !others.Failures.IsEmpty, HangGuard.Timeout));
            Assert.Contains("cannot have sent", Assert.Single(others.Failures).Message, StringComparison.Ordinal);
        }
    }

    /// <summary>A group that has refused a message is about to fail, whatever its workers do.</summary>
    [Fact]
    public void AGroupThatRefusedAMessage_IsNotQuiet()
    {
        using var ports = new Ports("0|1");
        var waits = Worker(1);
        waits.EnterWait(WorkerState.AtExchange, new WaitPointTests.Gate(outside: true));
        Assert.Equal(GroupState.Quiet, ports.Groups[1].Report(1, [waits]).State);
        Assert.Equal(GroupState.Running, ports.Groups[1].Report(2, [waits]).State); // it has yet to begin that one
        Forge(ports, Nothing, position: -1);
        Assert.True(SpinWait.SpinUntil(() => !ports.Failures.IsEmpty, HangGuard.Timeout));
        Assert.Equal(GroupState.Running, ports.Groups[1].Report(1, [waits]).State);
    }

    internal static WorkerProgress Worker(int id) => new(RootCircuit.Build(_ => { }), new WorkerIdentity(id, 0));

    /// <summary>An abort releases the workers, who read as waiting until their threads run.</summary>
    [Fact]
    public void AGroupThatWasAborted_IsNotQuiet()
    {
        using var cluster = new SimulatedCluster(Placement("0|1"), (shape, _) => Compile(shape, TwoViews));
        cluster.Step();
        Assert.All(cluster.Programs, p => Assert.Equal((GroupState.Done, GroupState.Running), (p.Circuit.Report(1).State, p.Circuit.Report(2).State)));
        cluster.Programs[0].Circuit.Abort(new InvalidOperationException("elsewhere"));
        Assert.Equal(GroupState.Running, cluster.Programs[0].Circuit.Report(1).State);
    }

    /// <summary>A group that is done with the tick fails while its peer still waits: it cannot send the marker it is asked for, or refuses a
    /// message. Its driver has finished, and the peer waits for a message that was lost; the tick fails with the group's reason.</summary>
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public void AGroupThatFailsOnceItIsDone_FailsTheTick(bool marker, bool tcp)
    {
        using var cluster = new SimulatedCluster(Placement("0|1"), (shape, _) => Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"), control: Control(tcp));
        cluster.Network.Tamper = (to, m) => to == 1 ? [] : [m];
        var done = false;
        cluster.AfterTick = group => done |= group == 0;
        cluster.Network.MarkersFail = marker ? new IOException("the link is down") : null;
        cluster.Asked = (reports, _) =>
        {
            Assert.True(SpinWait.SpinUntil(() => done, HangGuard.Timeout)); // or a marker that group 1 is asked for fails the tick while group 0 is in it
            if (!marker && reports[0].State == GroupState.Done)
            {
                cluster.Asked = null;
                using var frame = Nothing.Encode();
                cluster.Exchanges[1].Send(0, new GroupMessage(1, 3, 0, 1, 0, 0, Completes: true), frame, default);
                Assert.True(SpinWait.SpinUntil(() => cluster.Control.Failure is not null, HangGuard.Timeout)); // not only the group: this round may have found the message lost, and the first reason stands
            }
        };
        var e = Record.Exception(cluster.Step);
        Assert.Contains(marker ? "the link is down" : "a message of tick 2 was expected", e!.Message, StringComparison.Ordinal);
        Assert.Null(cluster.Failure(0));
        if (tcp)
        {
            // Group 0 has its own error, and the other was told whose it is.
            Assert.Equal(0, Assert.IsType<GroupFailedException>(e).Group);
            Assert.IsNotType<GroupFailedException>(SimulatedCluster.Root(cluster.Programs[0].Circuit.Fault!));
            Assert.Contains(marker ? "the link is down" : "a message of tick 2 was expected", cluster.Programs[0].Circuit.Fault!.ToString(), StringComparison.Ordinal);
            Assert.Equal((0, e.Message), Assert.IsType<GroupFailedException>(SimulatedCluster.Root(cluster.Programs[1].Circuit.Fault!)) is var told ? (told.Group, told.Message) : default);
        }
        else
        {
            Assert.All(cluster.Programs, p => Assert.Contains(e.Message, p.Circuit.Fault!.ToString(), StringComparison.Ordinal));
        }
    }

    /// <summary>A link that fails under a marker fails the circuit, not the control side.</summary>
    [Fact]
    public void AMarkerThatCannotBeSent_FailsItsGroup()
    {
        using var cluster = new SimulatedCluster(Placement("0|1"), (shape, _) => Compile(shape, TwoViews));
        cluster.Step();
        var dead = cluster.Crash(0);
        cluster.Programs[0].Circuit.Mark(1, 1);
        Assert.Same(dead, cluster.Programs[0].Circuit.Fault);
        using var whole = Compile(ExecutionShape.SingleProcess(2), TwoViews);
        Assert.Throws<InvalidOperationException>(() => whole.Circuit.Report(1));
    }

    /// <summary>Between ticks too: the group learns of it before it is told to run the next.</summary>
    [Fact]
    public void ATransportThatCloses_FailsItsGroup()
    {
        InMemoryNetwork network = new(2);
        var placement = Placement("0|1");
        InMemoryNetwork.Endpoint? end = null;
        using var p = Compile(placement.Shape(0, () => new GroupExchanges(placement, 0, end = network.Connect(0))), "SELECT DISTINCT v FROM t");
        using var q = Compile(placement.Shape(1, () => new GroupExchanges(placement, 1, network.Connect(1))), "SELECT DISTINCT v FROM t");
        p.Circuit.Admit([p.Circuit.Signature(), q.Circuit.Signature()]);
        end!.Dispose();
        Assert.True(SpinWait.SpinUntil(() => p.Circuit.Fault is not null, HangGuard.Timeout));
        Assert.Throws<DbspPoisonedException>(() => p.RunTick(new TickGo(1, long.MinValue, default)));
    }

    /// <summary>The harness keeps the transport's contract: what it cannot deliver, it does not take.</summary>
    [Fact]
    public void ASendToAClosedEnd_Fails()
    {
        var network = new InMemoryNetwork(2);
        using var from = network.Connect(0);
        network.Connect(1).Dispose();
        Assert.Throws<IOException>(() => from.Send(1, new GroupMessage(1, 1, 0, 0, 1, 0, Completes: false), new byte[8], default));
        Assert.Equal(0, network.Queued);
    }

    // ---- bounded links (D5) ----

    /// <summary>A sender waits while its link is full, and for that link alone. What ends the wait: the receiver takes a message, it closes its end, or
    /// the circuit is aborted.</summary>
    [Theory]
    [InlineData("taken")]
    [InlineData("closed")]
    [InlineData("aborted")]
    public void AFullLink_HoldsItsSender(string end)
    {
        var network = new InMemoryNetwork(3) { Capacity = 2 };
        using var from = network.Connect(0);
        using var other = network.Connect(1);
        using var to = network.Connect(2);
        using var abort = new CancellationTokenSource();
        static GroupMessage Message(int source, int position) => new(1, 1, 0, source, 2, position, Completes: false);
        from.Send(2, Message(0, 0), new byte[8], abort.Token);
        from.Send(2, Message(0, 1), new byte[8], abort.Token);
        Exception? thrown = null;
        var sends = new Thread(() => thrown = Record.Exception(() => from.Send(2, Message(0, 2), new byte[8], abort.Token))) { IsBackground = true };
        sends.Start();
        Assert.True(SpinWait.SpinUntil(() => Interlocked.Read(ref network.Blocked) == 1, HangGuard.Timeout));
        Assert.False(sends.Join(50));
        Exception? refused = null;
        var passes = new Thread(() => refused = Record.Exception(() =>
        {
            other.Send(2, Message(1, 0), new byte[8], default);
            from.SendMarker(2, GroupMessage.Marker(1, 1, 0), new byte[8]); // never waits
        })) { IsBackground = true };
        passes.Start();
        Assert.True(passes.Join(HangGuard.Timeout));
        Assert.Null(refused);
        Assert.False(sends.Join(50));
        GroupMessage Next()
        {
            Assert.True(to.Receive(out var m, out var frame));
            frame.Dispose();
            return m;
        }

        switch (end)
        {
            case "taken":
                Assert.Equal(Message(0, 0), Next());
                Assert.True(sends.Join(HangGuard.Timeout));
                Assert.Null(thrown);
                Assert.Equal([Message(0, 1), Message(1, 0), GroupMessage.Marker(1, 1, 0), Message(0, 2)], new[] { Next(), Next(), Next(), Next() });
                break;
            case "closed":
                to.Dispose();
                Assert.True(sends.Join(HangGuard.Timeout));
                Assert.IsType<IOException>(thrown);
                break;
            default:
                abort.Cancel();
                Assert.True(sends.Join(HangGuard.Timeout));
                Assert.IsType<OperationCanceledException>(thrown);
                break;
        }

        to.Dispose();
        Assert.Equal(0, network.Queued);
    }

    /// <summary>Every group sends to every other over links that hold one message: nobody waits for a worker, so they all get through.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void LinksThatAreAllFull_Drain(bool faults)
    {
        using var whole = Compile(ExecutionShape.SingleProcess(4), TwoViews);
        var network = new InMemoryNetwork(4, faults ? new NetworkFaults(21, Delayed: 50, Copied: 30) : null) { Capacity = 1 };
        using var cluster = new SimulatedCluster(Placement("0|1|2|3"), (shape, _) => Compile(shape, TwoViews), network: network);
        for (var tick = 0; tick < 20 || (network.Blocked == 0 && tick < 5000); tick++) // a quick receiver may keep a link from filling
        {
            foreach (var table in new[] { "t", "u" })
            {
                whole.Table(table).Push(Enumerable.Range(0, 50).Select(i => (new object?[] { i, i }, 1L)));
            }

            PushBoth(cluster);
            whole.Step();
            cluster.Step();
            Assert.Equal(whole.Outputs["q0"].CurrentView, cluster.CurrentView("q0"));
            Assert.Equal(whole.Outputs["q1"].CurrentView, cluster.CurrentView("q1"));
        }

        Assert.True(network.Blocked > 0);
    }

    /// <summary>A link that will never drain, since the group at its other end is gone or no longer receives: its sender is no waiter that the
    /// rule sees, and the abort is what frees it.</summary>
    [Theory]
    [InlineData("crashed")]
    [InlineData("deaf")]
    public void ASenderToAGroupThatIsGone_IsFreedByTheAbort(string how)
    {
        using var cluster = new SimulatedCluster(Placement("0 1|2"), (shape, _) => Compile(shape, TwoViews), network: new InMemoryNetwork(2) { Capacity = 1 });
        cluster.Step();
        cluster.CrashesUnnoticed = true; // until its own thread throws
        var asked = new List<(GroupState, bool)>();
        var times = 0;
        cluster.Asked = (reports, found) =>
        {
            asked.Add((reports[0].State, found.Verdict is not null || found.Unsettled.Count > 0));
            Interlocked.Increment(ref times);
        };
        cluster.Network.DamageHeader = how == "deaf" ? header => header[8] ^= 1 : null; // the receive threads stop at the first message
        Interlocked.Exchange(ref cluster.Network.Blocked, 0);
        using var gone = new ManualResetEventSlim();
        cluster.BeforeTick = g =>
        {
            if (g == 0)
            {
                gone.Wait(HangGuard.Timeout);
                return;
            }

            var dead = how == "crashed" ? cluster.Crash(1) : null;
            gone.Set();
            if (dead is null)
            {
                Assert.True(SpinWait.SpinUntil(() => cluster.Programs[0].Circuit.Fault is not null, HangGuard.Timeout));
                return;
            }

            Assert.True(SpinWait.SpinUntil(() => Interlocked.Read(ref cluster.Network.Blocked) > 0, HangGuard.Timeout));
            var before = Volatile.Read(ref times);
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref times) >= before + 2, HangGuard.Timeout)); // the second began after the link was full
            throw dead;
        };
        PushBoth(cluster);
        var e = Record.Exception(cluster.Step);
        if (how == "crashed")
        {
            Assert.IsType<GroupCrashedException>(e);
        }
        else
        {
            Assert.Contains("checksum", Assert.IsType<InvalidDataException>(e).Message, StringComparison.Ordinal);
        }

        Assert.True(how == "deaf" || asked.Count >= 2, $"{asked.Count} rounds"); // the deaf one may be asked too, until its receive thread gets to run
        Assert.All(asked, a => Assert.Equal((GroupState.Running, false), a));
        Assert.NotNull(cluster.Programs[0].Circuit.Fault);
    }

    /// <summary>A build that fails lets go of the transport: no thread was started, and the exchanges are disposed.</summary>
    [Fact]
    public void AFailedBuild_ClosesTheTransport()
    {
        var network = new InMemoryNetwork(2);
        var placement = Placement("0|1");
        InMemoryNetwork.Endpoint? end = null;
        GroupExchanges? made = null;
        var e = Assert.Throws<ExchangeFormatException>(() => Compile(
            placement.Shape(0, () => made = new GroupExchanges(placement, 0, end = network.Connect(0))), "SELECT k, NULL AS nothing FROM t ORDER BY k LIMIT 3"));
        Assert.Contains("untyped NULL", e.Message, StringComparison.Ordinal);
        Assert.False(made!.Receiving);
        Assert.False(end!.Receive(out _, out _));
    }

    /// <summary>A tick can end the moment its last message is filed, so the receive thread may do nothing for it afterwards: what
    /// it did late would count for the next tick. Many short ticks at once, so that some receive thread loses its core there.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)] // each message twice: the last one's copy comes as the tick ends
    public void ATickThatEndsAsItsLastMessageIsFiled_LeavesNothingForTheNext(bool copies)
    {
        Parallel.For(0, 2 * Environment.ProcessorCount, new ParallelOptions { MaxDegreeOfParallelism = 2 * Environment.ProcessorCount }, _ =>
        {
            using var cluster = new SimulatedCluster(Placement("0|1"), (shape, _) => Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"),
                network: copies ? new InMemoryNetwork(2, new NetworkFaults(1, Delayed: 0, Copied: 100) { LongestCopyDelay = 0 }) : null);
            for (var tick = 0; tick < 1500; tick++)
            {
                cluster.Step();
            }
        });
    }

    // ---- another life of the cluster ----

    private const string PerKey = "SELECT k, SUM(v) AS s FROM t GROUP BY k";

    // Rows that no other call gives, for the same keys.
    private static void PushLife(ParallelCompiledProgram p, int life) =>
        p.Table("t").Push(Enumerable.Range(0, 40).Select(i => (new object?[] { i, (100 * life) + i }, 1L)));

    /// <summary>What was still under way when a cluster ended reaches the next one, whose ticks and exchanges have the same numbers,
    /// and changes nothing there.</summary>
    [Fact]
    public void MessagesOfAnEarlierLife_AreIgnored()
    {
        var network = new InMemoryNetwork(2, new NetworkFaults(3, Delayed: 0, Copied: 0, Kept: 100));
        for (var life = 1; life <= 3; life++)
        {
            using var whole = Compile(ExecutionShape.SingleProcess(3), PerKey);
            using var cluster = new SimulatedCluster(Placement("0 1|2"), (shape, _) => Compile(shape, PerKey), network: network);
            Assert.Equal(life, cluster.Incarnation);
            for (var tick = 0; tick < 3; tick++)
            {
                PushLife(whole, (10 * life) + tick);
                cluster.Push(p => PushLife(p, (10 * life) + tick));
                whole.Step();
                cluster.Step();
                Assert.Equal(whole.Outputs["q0"].CurrentView, cluster.CurrentView("q0"));
            }

            Assert.Equal(life > 1, cluster.Received.OlderIncarnation > 0);
        }
    }

    /// <summary>A cluster that was replaced and does not know it still sends, to whoever has its place now.</summary>
    [Fact]
    public void AClusterThatOutlivesItsReplacement_IsIgnored()
    {
        var network = new InMemoryNetwork(2);
        using var old = new SimulatedCluster(Placement("0 1|2"), (shape, _) => Compile(shape, PerKey), network: network);
        using var cluster = new SimulatedCluster(Placement("0 1|2"), (shape, _) => Compile(shape, PerKey), network: network);
        using var whole = Compile(ExecutionShape.SingleProcess(3), PerKey);
        old.Push(p => PushLife(p, 1));
        Exception? failure = null;
        var step = new Thread(() => failure = Record.Exception(old.Step)) { IsBackground = true };
        step.Start();
        Assert.True(SpinWait.SpinUntil(() => cluster.Exchanges.All(e => e.Received.OlderIncarnation > 0), HangGuard.Timeout));
        PushLife(whole, 2);
        cluster.Push(p => PushLife(p, 2));
        whole.Step();
        cluster.Step();
        Assert.Equal(whole.Outputs["q0"].CurrentView, cluster.CurrentView("q0"));
        old.Programs[0].Circuit.Abort(new InvalidOperationException("told at last"));
        Assert.True(step.Join(HangGuard.Timeout));
        Assert.Contains("told at last", failure!.Message, StringComparison.Ordinal);

        old.Crash(1); // nor does the new one take the old one's end for its own
        PushLife(whole, 3);
        cluster.Push(p => PushLife(p, 3));
        whole.Step();
        cluster.Step();
        Assert.Equal(whole.Outputs["q0"].CurrentView, cluster.CurrentView("q0"));
    }

    /// <summary>A group's process ends: before it runs a tick, as it sends a message, after it has run it, or between two. Every group fails, and a
    /// new cluster on the same network runs all the ticks again, whatever still comes of the first.</summary>
    [Theory]
    [InlineData("before", "0 1|2", false)]
    [InlineData("during", "0 1|2", false)]
    [InlineData("during", "0|1|2", false)]
    [InlineData("after", "0 1|2", false)]
    [InlineData("between", "0|1|2", false)]
    [InlineData("before", "0 1|2", true)]
    [InlineData("during", "0 1|2", true)]
    [InlineData("during", "0|1|2", true)]
    [InlineData("after", "0 1|2", true)]
    [InlineData("between", "0|1|2", true)]
    public void ACrash_FailsEveryGroup_AndTheNextClusterStartsOver(string when, string placement, bool tcp)
    {
        const int Dies = 1;
        var network = new InMemoryNetwork(Placement(placement).Groups, new NetworkFaults(9, Kept: 10));
        using (var first = new SimulatedCluster(Placement(placement), (shape, _) => Compile(shape, PerKey), network: network, inbox: 0, control: Control(tcp)))
        {
            void Run(int tick)
            {
                first.Push(p => PushLife(p, 50 + tick)); // other rows than the next one's
                first.Step();
            }

            Run(1);
            Assert.False(network.Failing);
            first.BeforeTick = g => _ = when == "before" && g == Dies ? throw first.Crash(g) : 0;
            first.AfterTick = g => _ = when == "after" && g == Dies ? throw first.Crash(g) : 0;
            network.Tamper = (_, m) => when == "during" && first.Placement.GroupOf(m.Source) == Dies && m.Position == 1 ? throw first.Crash(Dies) : [m];
            if (when == "between")
            {
                first.Crash(Dies);
            }

            var e = Record.Exception(() => Run(2));
            Assert.Equal((Dies, 1L), (tcp ? Assert.IsType<GroupFailedException>(e).Group : Assert.IsType<GroupCrashedException>(e).Group, network.Crashes));
            Assert.Contains(tcp ? "group 1 of the cluster failed: its process ended" : "crashed", e!.Message, StringComparison.Ordinal);
            Assert.All(first.Programs.Where((_, g) => g != Dies || when is "during" or "between"), p => Assert.NotNull(p.Circuit.Fault));
            Assert.ThrowsAny<Exception>(first.Step);
        }

        network.Tamper = null;
        using var whole = Compile(ExecutionShape.SingleProcess(3), PerKey);
        using var next = new SimulatedCluster(Placement(placement), (shape, _) => Compile(shape, PerKey), network: network);
        for (var tick = 1; tick <= 3; tick++)
        {
            PushLife(whole, tick);
            next.Push(p => PushLife(p, tick));
            whole.Step();
            next.Step();
            Assert.Equal(whole.Outputs["q0"].CurrentView, next.CurrentView("q0"));
        }

        Assert.True(next.Received.OlderIncarnation > 0);
    }

    /// <summary>What was under way when a cluster ended comes to the next, before whatever that sends first.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void WhatWasUnderWay_ReachesTheNextLife(bool marker)
    {
        var network = new InMemoryNetwork(2, new NetworkFaults(1, Delayed: 0, Copied: 0));
        using (var from = network.Connect(0, 1))
        using (network.Connect(1, 1))
        {
            from.Send(1, new GroupMessage(1, 1, 0, 0, 1, 0, Completes: false), new byte[8], default);
        }

        using var sender = network.Connect(0, 2);
        using var end = network.Connect(1, 2);
        if (marker)
        {
            sender.SendMarker(1, GroupMessage.Marker(2, 1, 0), new byte[8]);
        }
        else
        {
            sender.Send(1, new GroupMessage(2, 1, 0, 0, 1, 0, Completes: false), new byte[8], default);
        }

        for (var life = 1; life <= 2; life++)
        {
            Assert.True(end.Receive(out var m, out var frame));
            frame.Dispose();
            Assert.Equal(life, m.Incarnation);
        }

        Assert.Equal((1, 0L), (end.Old, end.Repeated));
    }

    // ---- refusals ----

    [Fact]
    public void WhatNoCodecCanSend_IsRefusedByName()
    {
        var placement = Placement("0|1");
        ExecutionShape Shape() => placement.Shape(0, () => new GroupExchanges(placement, 0, new InMemoryNetwork(2).Connect(0)));
        ParallelCompiledProgram Intervals()
        {
            Assert.True(SqlProgram.TryCompileParallel(
                ["CREATE TABLE s (a TIMESTAMP, b TIMESTAMP)", "CREATE VIEW q AS SELECT DISTINCT b - a AS d FROM s"], new HashSet<string> { "q" }, Shape(), out var p));
            return p!;
        }

        var interval = Assert.Throws<ExchangeFormatException>(Intervals);
        Assert.Contains("view q: column 0 \"d\" is INTERVAL DAY TO SECOND, which has no block encoding", interval.Message, StringComparison.Ordinal);

        var resolver = new Resolver(new Catalog());
        resolver.Resolve(DbspNet.Sql.Parser.Parser.ParseStatement(Tables[0]));
        var plan = ((SelectPlan)resolver.Resolve(DbspNet.Sql.Parser.Parser.ParseStatement("SELECT k, SUM(v) AS s FROM t GROUP BY k"))).Query;
        Assert.Contains("not structural rows",
            Assert.Throws<ExchangeFormatException>(() => TypedPlanCompiler.TryCompileParallel(plan, Shape(), out _)).Message, StringComparison.Ordinal);
    }

    /// <summary>A group takes pushes and runs ticks. A sum over the workers, a checkpoint and a step of its own it refuses, even
    /// alone in its cluster.</summary>
    [Theory]
    [InlineData("0 1|2")]
    [InlineData("0 1 2")]
    public async Task AGroup_DoesItsShare_AndRefusesTheWhole(string text)
    {
        var placement = Placement(text);
        using var cluster = new SimulatedCluster(placement, (shape, _) => Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        cluster.Push(p => p.Table("t").Push(Enumerable.Range(0, 90).Select(i => (new object?[] { i, i }, 1L))));
        cluster.Step();
        Assert.Equal(90, cluster.CurrentView("q0").Count);

        var g = cluster.Programs[0];
        var view = g.Outputs["q0"];
        var fs = new InMemoryTableFileSystem();
        Action[] refused =
        [
            g.Step, () => _ = view.CurrentView, () => _ = view.CurrentDelta, () => _ = view.RowCount, () => _ = view.EnumerateView(),
            () => _ = view.ShardDeltas, () => _ = view.ShardViews, () => _ = view.TotalBytes,
        ];
        Assert.All(refused, r => Assert.Contains("group 0 of a cluster", Assert.Throws<NotSupportedException>(r).Message, StringComparison.Ordinal));
        await Assert.ThrowsAsync<NotSupportedException>(async () => await ParallelSnapshot.WriteAsync(g.Circuit, fs));
        await Assert.ThrowsAsync<NotSupportedException>(async () => await ParallelSnapshot.ReadAsync(g.Circuit, fs));
        await Assert.ThrowsAsync<NotSupportedException>(async () => await ParallelReshard.RewriteAsync(fs, g));
        Assert.Null(g.Circuit.Fault);
        cluster.Step();
    }

    [Fact]
    public void APartialCircuitThatIsNoGroup_IsStillRefusedAPush()
    {
        using var p = Compile(ExecutionShape.Partial(4, 1), "SELECT k, COUNT(*) AS n FROM t GROUP BY k");
        var e = Assert.Throws<NotSupportedException>(() => p.Table("t").Insert(1, 1));
        Assert.Contains("this process hosts 1 of the circuit's 4 workers", e.Message, StringComparison.Ordinal);
        Assert.Throws<InvalidOperationException>(() => p.Circuit.Signature());
        Assert.Throws<InvalidOperationException>(() => p.Circuit.Admit([]));
    }

    [Fact]
    public void APlacement_HoldsEveryWorkerOnce()
    {
        Assert.Throws<ArgumentException>(() => new ClusterPlacement());
        Assert.ThrowsAny<ArgumentException>(() => new ClusterPlacement([0, 1], [1]));
        Assert.ThrowsAny<ArgumentException>(() => new ClusterPlacement([0, 1], [3]));
        Assert.ThrowsAny<ArgumentException>(() => new ClusterPlacement([0], []));
        Assert.ThrowsAny<ArgumentException>(() => new ClusterPlacement([1, 0]));
        var p = Placement("1 3|0 2");
        Assert.Throws<ArgumentException>(() => ExecutionShape.Partial(4, 0, 1).InCluster(p, 0, () => null!));
        Assert.Throws<ArgumentException>(() => ExecutionShape.Partial(4, 1, 3).InCluster(p, 1, () => null!));
        Assert.Equal("[1,3] [0,2]", p.ToString());
    }

    /// <summary>The ordinary circuit hands over objects: no format, codec, inbox or thread is made for it (its row formats:
    /// <see cref="CodecExchangeTests.ACircuitWithoutATransport_HasNoRowFormats"/>), and no signature.</summary>
    [Fact]
    public void AnOrdinaryCircuit_PaysNothing()
    {
        using var p = Compile(ExecutionShape.SingleProcess(3), "SELECT k, COUNT(*) AS n FROM t GROUP BY k");
        Assert.All(p.Circuit.Exchanges, e => Assert.StartsWith("LocalExchange", e.GetType().Name, StringComparison.Ordinal));
        Assert.Empty(p.Circuit.BuildSettings);
        object? Field(string name) => typeof(ParallelCircuit).GetField(name, System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(p.Circuit);
        Assert.Null(Field("_factory"));
        Assert.Empty((IReadOnlyList<PlanFact>)Field("_exchangeFacts")!);
    }
}

/// <summary>What sets process-wide hooks: the deadlock rule in a group.</summary>
[Collection(nameof(FailStopTests))]
public sealed class ClusterHangTests : IDisposable
{
    private readonly HangHarness _harness = new();

    public void Dispose() => _harness.Dispose();

    /// <summary>A worker leaves its step early. Its own group can tell, once every other group has sent all it will: it fails, and
    /// takes the others with it. They cannot tell, and wait.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AWorkerThatSkipsAnExchange_FailsEveryGroup_AsItsOwnGroupsDeadlock(bool tcp)
    {
        using var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0 1|2 3"), (shape, _) => ClusterTests.Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"), control: ClusterTests.Control(tcp));
        cluster.Step();
        var circuit = cluster.Programs[0].Circuit.Replicas[1];
        StepFaults.Hook = (c, op, at) =>
        {
            if (at == StepFaultPoint.BeforeOperator && op == 0 && ReferenceEquals(c, circuit))
            {
                throw new StepFaults.SkipRest();
            }
        };
        var e = Assert.ThrowsAny<Exception>(cluster.Step);
        var hang = Assert.IsType<DbspHangException>(e is AggregateException many ? many.InnerExceptions[0] : tcp ? e.InnerException : e);
        Assert.StartsWith("The parallel step hung (W=2)", hang.Message, StringComparison.Ordinal); // not the cluster's rule
        Assert.All(cluster.Programs, p => Assert.NotNull(p.Circuit.Fault));
    }

    /// <summary>A worker alone in its group leaves its step early, and the group is done. What its peer sends it afterwards is of a finished tick:
    /// not lost, and yet the peer waits for ever.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AGroupThatIsDoneWithoutAnExchange_LeavesItsPeersInADeadlock(bool tcp)
    {
        using var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0|1"), (shape, _) => ClusterTests.Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"), control: ClusterTests.Control(tcp));
        cluster.Step();
        var circuits = cluster.Programs.Select(p => p.Circuit.Replicas[0]).ToArray();
        using var done = new ManualResetEventSlim();
        cluster.AfterTick = g =>
        {
            if (g == 1)
            {
                done.Set();
            }
        };
        StepFaults.Hook = (c, op, at) =>
        {
            if (at == StepFaultPoint.BeforeOperator && op == 0)
            {
                if (ReferenceEquals(c, circuits[1]))
                {
                    throw new StepFaults.SkipRest();
                }

                done.Wait(HangGuard.Timeout);
            }
        };
        Assert.Contains("(a deadlock)", ClusterTests.Verdict(cluster, Record.Exception(cluster.Step)!), StringComparison.Ordinal);
        Assert.Null(cluster.Failure(1));
    }

    /// <summary>However often the groups are asked, and whatever their waits do meanwhile, the verdict is the same. Two links lose a message here,
    /// and a third is slow: which one is named may not depend on which was seen first.</summary>
    [Theory]
    [InlineData(1, false, false)]
    [InlineData(7, false, false)]
    [InlineData(300, false, false)]
    [InlineData(1, true, false)]
    [InlineData(1, false, true)]
    public void HowOftenTheGroupsAreAsked_DoesNotChangeTheVerdict(int poll, bool pressure, bool tcp)
    {
        using var level = pressure ? MemoryPressure.Use(PressureLevel.High) : null;
        for (var i = 0; i < (poll == 1 ? 10 : 2); i++)
        {
            using var cluster = new SimulatedCluster(
                ClusterProgramTests.Placement("0|1|2"),
                (shape, _) => ClusterTests.Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k", "SELECT w, COUNT(*) AS n FROM u GROUP BY w"),
                network: new InMemoryNetwork(3, new NetworkFaults(i, Delayed: 50, Copied: 10)), control: ClusterTests.Control(tcp));
            cluster.Poll = TimeSpan.FromMilliseconds(poll);
            cluster.Network.Tamper = (to, m) => (to, m.Source, m.Position) is (0, 2, 0) or (1, 2, 0) or (2, 1, 0) ? [] : [m];
            Assert.StartsWith("Tick 1 of the cluster hung: a message from group 1 to group 2 was lost: message 0 of worker 1 in exchange 0 (",
                ClusterTests.Verdict(cluster, Record.Exception(cluster.Step)!), StringComparison.Ordinal);
        }
    }

    /// <summary>A slow peer is no deadlock: its group's workers wait at an exchange that the peer will end.</summary>
    [Fact]
    public void AGroupThatWaitsForASlowPeer_IsNoDeadlock()
    {
        using var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0 1|2 3"), (shape, _) => ClusterTests.Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        cluster.Step();
        var slow = cluster.Programs[1].Circuit.Replicas[0];
        var waiting = cluster.Programs[0].Circuit;
        var held = false;
        StepFaults.Hook = (c, op, at) =>
        {
            if (at == StepFaultPoint.BeforeOperator && op == 0 && ReferenceEquals(c, slow))
            {
                HangHarness.WaitForPeers(waiting, [0, 1], "the other group to wait");
                var from = Interlocked.Read(ref HangWatch.Looks);
                HangHarness.WaitUntil(() => Interlocked.Read(ref HangWatch.Looks) >= from + 20, "the hang watch to look");
                held = true;
            }
        };
        cluster.Step();
        Assert.True(held);
    }

    /// <summary>A worker's error fails the cluster at once, though another worker of its group is still in an operator, where nothing can stop it.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnErrorBesideASlowWorker_IsNotWaitedFor(bool tcp)
    {
        using var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0 1|2"), (shape, _) => ClusterTests.Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"),
            control: new ControlWiring { Tcp = tcp });
        cluster.Step();
        var (fails, slow) = (cluster.Programs[0].Circuit.Replicas[0], cluster.Programs[0].Circuit.Replicas[1]);
        Exception? known = null;
        StepFaults.Hook = (c, op, at) =>
        {
            if (at != StepFaultPoint.BeforeOperator || op != 0)
            {
                return;
            }

            if (ReferenceEquals(c, fails))
            {
                throw new InvalidOperationException("no such row");
            }

            if (ReferenceEquals(c, slow))
            {
                SpinWait.SpinUntil(() => cluster.Control.Failure is not null, HangGuard.Timeout / 2);
                known = cluster.Control.Failure;
            }
        };
        Assert.Contains("no such row", Assert.ThrowsAny<Exception>(cluster.Step).Message, StringComparison.Ordinal);
        Assert.Equal("group 0 of the cluster failed: no such row", known?.Message);
    }

    /// <summary>Out of memory comes before another worker's error, also if a third is still in an operator when both are known.</summary>
    [Fact]
    public void AnErrorAfterOutOfMemory_DoesNotHideIt()
    {
        using var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0 1 2|3"), (shape, _) => ClusterTests.Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        cluster.Step();
        var group = cluster.Programs[0].Circuit;
        var (rounds, early) = (0, (Exception?)null);
        cluster.Asked = (_, _) => Interlocked.Increment(ref rounds);
        StepFaults.Hook = (c, op, at) =>
        {
            if (at != StepFaultPoint.BeforeOperator || op != 0)
            {
                return;
            }

            if (ReferenceEquals(c, group.Replicas[0]))
            {
#pragma warning disable CA2201 // what the runtime throws is what is tested
                throw new OutOfMemoryException("injected");
#pragma warning restore CA2201
            }

            if (ReferenceEquals(c, group.Replicas[1]))
            {
                HangHarness.WaitForPeers(group, [0], "the first worker to have failed");
                throw new InvalidOperationException("no such row");
            }

            if (ReferenceEquals(c, group.Replicas[2]))
            {
                HangHarness.WaitForPeers(group, [0, 1], "both to have failed");
                var from = Volatile.Read(ref rounds);
                HangHarness.WaitUntil(() => cluster.Control.Failure is not null || Volatile.Read(ref rounds) >= from + 3, "the control side to ask");
                early = cluster.Control.Failure;
            }
        };
        Assert.IsType<DbspMemoryBudgetException>(Record.Exception(cluster.Step));
        Assert.Null(early);
    }

    /// <summary>The harness waits for a tick that moves, however long it takes, and fails one that does not, also while its
    /// waits relieve memory pressure.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ASlowTickIsWaitedFor_AndOneThatStandsStillIsNot(bool moves)
    {
        using var level = MemoryPressure.Use(PressureLevel.High);
        using var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0|1"), (shape, _) => ClusterTests.Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        cluster.Step();
        var circuit = cluster.Programs[1].Circuit;
        var slow = circuit.Replicas[0];
        cluster.Patience = TimeSpan.FromSeconds(1);
        var pause = 2000 / slow.Operators.Count;
        Assert.InRange(pause, 1, 500);
        StepFaults.Hook = (c, op, at) =>
        {
            if (at == StepFaultPoint.BeforeOperator && ReferenceEquals(c, slow))
            {
                if (moves)
                {
                    Thread.Sleep(pause);
                }
                else
                {
                    HangHarness.WaitUntil(() => circuit.Fault is not null, "the harness to give up");
                }
            }
        };
        if (moves)
        {
            var from = System.Diagnostics.Stopwatch.GetTimestamp();
            cluster.Step();
            Assert.True(System.Diagnostics.Stopwatch.GetElapsedTime(from) > cluster.Patience);
        }
        else
        {
            Assert.Contains("did not finish", Assert.Throws<TimeoutException>(cluster.Step).Message, StringComparison.Ordinal);
        }
    }

    /// <summary>A wait for another group relieves memory pressure between its slices, as any other.</summary>
    [Fact]
    public void AGroupThatWaits_RelievesPressure()
    {
        using var level = MemoryPressure.Use(PressureLevel.High);
        using var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0|1"), (shape, _) => ClusterTests.Compile(shape, "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        var (slow, waits) = (cluster.Programs[1].Circuit.Replicas[0], cluster.Programs[0].Circuit.Replicas[0]);
        var relieved = 0;
        StepFaults.Hook = (c, op, at) =>
        {
            if (at == StepFaultPoint.InRelief && ReferenceEquals(c, waits))
            {
                Interlocked.Increment(ref relieved);
            }
            else if (at == StepFaultPoint.BeforeOperator && op == 0 && ReferenceEquals(c, slow))
            {
                HangHarness.WaitUntil(() => Volatile.Read(ref relieved) >= 2, "two rounds of relief");
            }
        };
        cluster.Step();
        Assert.True(relieved >= 2);
    }
}

/// <summary>Runs spilled to files by a cluster whose tick fails.</summary>
[Collection(nameof(BlockedCheckpointTests))] // sets the process-wide spiller
public class ClusterSpillTests
{
    [Fact]
    public void AFailedTick_LeavesNoSpilledFile()
    {
        var (savedSpiller, savedBudget) = (BlockAccess.Spiller, BlockCache.Budget);
        var dir = Path.Combine(Path.GetTempPath(), "dbspnet-cluster-spill-" + Guid.NewGuid().ToString("N"));
        var spiller = new RunSpiller(dir, 0);
        BlockCache.Budget = 1;
        BlockAccess.Spiller = spiller;
        try
        {
            Assert.True(FailATick(spiller) > 0);
            for (var i = 0; i < 5 && spiller.Files > 0; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                spiller.Sweep();
            }

            Assert.Equal(0, spiller.Files);
        }
        finally
        {
            BlockAccess.Spiller = savedSpiller;
            BlockCache.Budget = savedBudget;
            BlockCache.Clear();
            Directory.Delete(dir, recursive: true);
        }
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static int FailATick(RunSpiller spiller)
    {
        using var forced = SpillSettings.UseStepSpill(0, 8);
        using var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0 1|2"),
            (shape, _) => ClusterTests.Compile(shape, "SELECT DISTINCT 100 / v AS q FROM t", "SELECT k, COUNT(*) AS n FROM t GROUP BY k"));
        cluster.Push(p => p.Table("t").Push(Enumerable.Range(1, 500).Select(i => (new object?[] { i, i }, 1L))));
        cluster.Step();
        cluster.Push(p => p.Table("t").Push(Enumerable.Range(0, 500).Select(i => (new object?[] { i, i }, 1L))));
        Assert.ThrowsAny<Exception>(cluster.Step);
        return spiller.Files;
    }
}
