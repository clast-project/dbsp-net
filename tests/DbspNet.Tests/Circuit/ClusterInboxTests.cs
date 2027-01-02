// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// What a group holds of what it received and its workers have yet to decode (docs/design-distributed.md, D5). Required:
//   1. in memory it is never more than the budget, held-back messages included; the rest is in a file, and comes back in order;
//   2. the file is gone once its frames are read, or let go of;
//   3. neither a report nor the end of a tick waits for the disk;
//   4. a disk that fails, fails the tick in every group and says so, and the links go on draining;
//   5. a frame that comes back altered, or in the place of another, is refused.
using System.Diagnostics;
using DbspNet.Core.Circuit;
using DbspNet.Core.Configuration;
using Xunit;
using Xunit.Abstractions;
using static DbspNet.Tests.Circuit.ClusterTests;

namespace DbspNet.Tests.Circuit;

public class ClusterInboxTests(ITestOutputHelper output)
{
    // What a completion takes: the network rents its buffers by the frame's length.
    private static readonly int OneBuffer = Buffer(Nothing);

    private static int Buffer(ExchangeCompletion c)
    {
        using var frame = c.Encode();
        return System.Buffers.ArrayPool<byte>.Shared.Rent(frame.Memory.Length).Length;
    }

    // Group 1's: group 0 has one too, for the completions it was sent.
    private static string[] Files(Ports ports) => [.. ports.Files.Where(f => Path.GetFileName(f).StartsWith("group-1-", StringComparison.Ordinal))];

    private static void Await(Ports ports, Func<bool> met) =>
        Assert.True(SpinWait.SpinUntil(() => met() || !ports.Failures.IsEmpty, HangGuard.Timeout));

    /// <summary>Whatever the budget, each worker gets the same batches in the same order, broadcasts too.</summary>
    [Theory]
    [InlineData(0L)]
    [InlineData(1000L)]
    [InlineData(null)]
    public void WhatHasNoRoom_GoesThroughAFile(long? budget)
    {
        using var ports = new Ports("0|1 2", inbox: budget);
        for (var tick = 0; tick < 3; tick++)
        {
            var expected = new List<string>[] { [], [], [] };
            foreach (var p in ports.All)
            {
                for (var i = 0; i < 20; i++)
                {
                    var rows = Rows([.. Enumerable.Range(tick * 100, 1 + (i * 3))]);
                    if (i % 4 == 0)
                    {
                        p.Broadcast(rows, rows.Count);
                        expected[0].Add(Text(rows));
                        expected[1].Add(Text(rows));
                        expected[2].Add(Text(rows));
                    }
                    else
                    {
                        p.Send(i % 3, rows, rows.Count);
                        expected[i % 3].Add(Text(rows));
                    }
                }

                p.Complete([p.Worker.GlobalId, tick]);
            }

            var group = ports.Groups[1];
            Await(ports, () => group.Report(tick + 1, []).Received[0] == ports.Groups[0].Report(tick + 1, []).Sent[1]);
            var inbox = group.Inbox;
            Assert.Equal(budget is null, Files(ports).Length == 0);
            Assert.InRange(inbox.MostBytes, budget is > 0 or null ? 1 : 0, group.InboxBudget);
            Assert.InRange(inbox.FileBytes, budget is null ? 0 : 1, inbox.MostFileBytes);
            foreach (var p in ports.All)
            {
                var got = new List<string>();
                while (p.Receive(out _, out var batch))
                {
                    got.Add(Text(batch));
                }

                Assert.Equal(expected[p.Worker.GlobalId], got);
                Assert.Equal([2, tick], p.Metadata(2)!);
            }

            Array.ForEach(ports.Groups, g => g.EndTick());
            Assert.Empty(ports.Files);
            Assert.All(ports.Groups, g => Assert.Equal((0, 0, 0), (g.HeldFrames, g.Inbox.Bytes, g.Inbox.FileBytes)));
        }

        Assert.Equal(budget is null ? 0 : 1, Math.Sign(ports.Groups[1].Inbox.SpilledBytes));
        Assert.Empty(ports.Failures);
    }

    /// <summary>The budget is one: for all exchanges and workers, and for what is held back too. A frame that finds no room is the one that goes to the file.</summary>
    [Fact]
    public void WhatIsHeldBack_CountsToo()
    {
        using var ports = new Ports("0|1 2", inbox: (2 * OneBuffer) + 1);
        var group = ports.Groups[1];
        Forge(ports, Nothing, position: 3, destination: 2);
        AwaitReceived(ports, m => m.HeldBack == 1);
        Assert.Equal((OneBuffer, 0), (group.Inbox.Bytes, group.Inbox.FileBytes));
        Forge(ports, Nothing, position: 0);
        Await(ports, () => group.Report(1, []).Received[0] == 2);
        Forge(ports, Nothing, position: 2, destination: 2);
        AwaitReceived(ports, m => m.HeldBack == 2);
        var inbox = group.Inbox;
        Assert.Equal((2 * OneBuffer, 2 * OneBuffer, 1L), (inbox.Bytes, inbox.MostBytes, inbox.SpilledFrames));
        Assert.Equal((inbox.SpilledBytes, inbox.SpilledBytes), (inbox.FileBytes, inbox.MostFileBytes));

        // What is read makes room.
        ports.All[1].Complete();
        ports.All[2].Complete();
        Assert.False(ports.All[1].Receive(out _, out _));
        Assert.Equal(OneBuffer, group.Inbox.Bytes);
        Assert.Empty(ports.Failures);
    } // two are held back, one of them in the file: let go of

    /// <summary>A copy that went to the file for nothing leaves nothing there.</summary>
    [Fact]
    public void ACopy_LeavesNothingInTheFile()
    {
        using var ports = new Ports("0|1 2", inbox: 0);
        Forge(ports, Nothing, position: 0);
        Forge(ports, Nothing, position: 0);
        AwaitReceived(ports, m => m.Duplicates == 1);
        ports.All[1].Complete();
        ports.All[2].Complete();
        Assert.False(ports.All[1].Receive(out _, out _));
        Assert.True(SpinWait.SpinUntil(() => Files(ports).Length == 0, HangGuard.Timeout));
        Assert.Equal((2, 0), (ports.Groups[1].Inbox.SpilledFrames, ports.Groups[1].Inbox.FileBytes));
    }

    /// <summary>While the receive thread writes, the group can say where it is and end the tick. What it then has in hand is a copy of a
    /// tick that is over: whether it could be written does not matter.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ASlowDisk_HoldsUpNeitherAReportNorTheEndOfATick(bool fails)
    {
        using var slow = new ManualResetEventSlim(initialState: true);
        using var writing = new SemaphoreSlim(0);
        using var ports = new Ports("0|1", inbox: 0, onDisk: write =>
        {
            if (write && Thread.CurrentThread.Name == "DbspGroup-1-receive") // group 0 writes what it is sent, whenever that comes
            {
                writing.Release();
                var held = !slow.IsSet;
                slow.Wait(HangGuard.Timeout);
                if (held && fails)
                {
                    throw new IOException("the disk is broken");
                }
            }
        });
        Forge(ports, Nothing, position: 0);
        ports.All[1].Complete();
        Assert.False(ports.All[1].Receive(out _, out _));
        Assert.True(writing.Wait(HangGuard.Timeout));
        slow.Reset();
        Forge(ports, Nothing, position: 0);
        Assert.True(writing.Wait(HangGuard.Timeout));
        GroupReport? report = null;
        Exception? thrown = null;
        var driver = new Thread(() => thrown = Record.Exception(() =>
        {
            ports.Groups[1].EndTick();
            report = ports.Groups[1].Report(1, []);
        }));
        driver.Start();
        var went = driver.Join(TimeSpan.FromSeconds(10));
        var received = ports.Groups[1].Received;
        slow.Set();
        driver.Join();
        Assert.True(went);
        Assert.Null(thrown);
        Assert.Equal((GroupState.Done, 0L), (report!.State, received.FinishedTick));
        AwaitReceived(ports, m => m.FinishedTick == 1);
        Assert.True(SpinWait.SpinUntil(() => Files(ports).Length == 0, HangGuard.Timeout));
        Assert.Empty(ports.Failures);
    }

    /// <summary>A write that fails is said once, with what was to be written and where. The frame does not stay in memory instead, and
    /// the links go on draining.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ADiskThatIsFull_FailsTheCircuit_AndTheLinksDrain(bool full)
    {
        var file = Path.GetTempFileName(); // no directory can be made in it
        try
        {
            using var ports = new Ports("0|1", inbox: full ? OneBuffer : 0, capacity: 1,
                onDisk: _ => throw new IOException("No space left on device"), directory: full ? null : Path.Combine(file, "x"));
            var group = ports.Groups[1];
            Forge(ports, Nothing, position: 4);
            Forge(ports, Nothing, position: 3);
            for (var i = 0; i < 20; i++)
            {
                Forge(ports, Nothing, position: 5 + i);
            }

            Assert.True(SpinWait.SpinUntil(() => !ports.Failures.IsEmpty && ports.Network.Queued == 0, HangGuard.Timeout));
            var e = Assert.IsType<IOException>(Assert.Single(ports.Failures));
            Assert.StartsWith("group 1 could not write ", e.Message, StringComparison.Ordinal);
            Assert.Contains(ports.FileDirectory, e.Message, StringComparison.Ordinal);
            Assert.Contains($"of at most {group.InboxBudget})", e.Message, StringComparison.Ordinal);
            Assert.EndsWith(e.InnerException!.Message, e.Message, StringComparison.Ordinal);
            Assert.Equal(full, e.Message.EndsWith("No space left on device", StringComparison.Ordinal));
            Assert.Same(e, Record.Exception(group.EndTick));
            Assert.True(SpinWait.SpinUntil(() => group.HeldFrames == (full ? 1 : 0), HangGuard.Timeout));
            Assert.Equal((full ? OneBuffer : 0, 0, 0), (group.Inbox.Bytes, group.Inbox.FileBytes, group.Inbox.SpilledFrames));
        }
        finally
        {
            File.Delete(file);
        }
    }

    /// <summary>In a cluster: every group fails with the reason, whichever of them has the bad disk, and nothing is left.</summary>
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public void ADiskThatFails_FailsTheTickInEveryGroup(bool write, bool control)
    {
        string directory;
        using (var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0 1|2"), (shape, _) => Compile(shape, TwoViews), network: new InMemoryNetwork(2) { Capacity = 1 }, inbox: 0, control: Control(control)))
        {
            directory = cluster.FileDirectory;
            PushBoth(cluster);
            cluster.Step();
            var count = 0;
            cluster.OnDisk = (group, w) =>
            {
                if (group == 1 && w == write && Interlocked.Increment(ref count) == 2)
                {
                    throw new IOException("the disk is broken");
                }
            };
            PushBoth(cluster);
            var e = Record.Exception(cluster.Step)!;
            Assert.True(control ? e is GroupFailedException { Group: 1 } : e is IOException, e.ToString());
            Assert.StartsWith(
                (control ? "group 1 of the cluster failed: " : "") + (write ? "group 1 could not write " : "group 1 could not read back "), e.Message, StringComparison.Ordinal);
            Assert.EndsWith("the disk is broken", e.Message, StringComparison.Ordinal);
            Assert.All(cluster.Programs, p => Assert.NotNull(p.Circuit.Fault));
            Assert.Throws<DbspPoisonedException>(cluster.Step);
        }

        Assert.False(Directory.Exists(directory));
    }

    /// <summary>A worker that the hang watch abandoned may be reading when the circuit is disposed: the file goes all the same.</summary>
    [Fact]
    public void AReaderThatIsLeftBehind_DoesNotKeepTheFile()
    {
        using var reading = new ManualResetEventSlim();
        using var go = new ManualResetEventSlim();
        using var ports = new Ports("0|1", inbox: 0, onDisk: write =>
        {
            if (!write)
            {
                reading.Set();
                go.Wait(HangGuard.Timeout);
            }
        });
        Array.ForEach(ports.All, p => p.Complete());
        Exception? thrown = null;
        var reader = new Thread(() => thrown = Record.Exception(() => ports.All[1].Receive(out _, out _)));
        reader.Start();
        Assert.True(reading.Wait(HangGuard.Timeout));
        Assert.Single(Files(ports));
        ports.Groups[1].Dispose();
        var left = Files(ports);
        go.Set();
        reader.Join();
        Assert.Empty(left);
        Assert.IsType<ObjectDisposedException>(thrown);
    }

    /// <summary>A disk that never answers holds the receive thread, but not whoever disposes the circuit. If it answers after all, or fails, the
    /// thread lets go of its frame, tells nobody and ends.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AWriteThatHangs_DoesNotHoldUpDispose(bool fails)
    {
        using var writing = new ManualResetEventSlim();
        using var go = new ManualResetEventSlim();
        using var ports = new Ports("0|1", inbox: 0, patience: TimeSpan.FromMilliseconds(50), onDisk: _ =>
        {
            writing.Set();
            go.Wait(HangGuard.Timeout);
            if (fails)
            {
                throw new IOException("the disk is broken");
            }
        });
        var group = ports.Groups[1];
        Forge(ports, Nothing, position: 0);
        Assert.True(writing.Wait(HangGuard.Timeout));
        var disposes = new Thread(group.Dispose) { IsBackground = true };
        disposes.Start();
        var went = disposes.Join(TimeSpan.FromSeconds(10));
        var receiving = group.Receiving;
        go.Set();
        Assert.True(went);
        Assert.True(receiving);
        Assert.True(SpinWait.SpinUntil(() => !group.Receiving && ports.Files.Length == 0, HangGuard.Timeout));
        Assert.Empty(ports.Failures);
    } // no frame, byte or file is left

    /// <summary>The same where closing the file is what hangs. The group can still be asked, since the close is not under the gate.</summary>
    [Fact]
    public void ACloseThatHangs_DoesNotHoldUpDispose()
    {
        using var closing = new ManualResetEventSlim();
        using var go = new ManualResetEventSlim();
        using var ports = new Ports("0|1", inbox: 0, patience: TimeSpan.FromMilliseconds(500), onClose: () =>
        {
            closing.Set();
            go.Wait(HangGuard.Timeout);
        });
        var group = ports.Groups[1];
        Forge(ports, Nothing, position: 0);
        Await(ports, () => group.Report(1, []).Received[0] == 1);
        var disposes = new Thread(group.Dispose) { IsBackground = true };
        disposes.Start();
        var hung = closing.Wait(HangGuard.Timeout);
        var asks = new Thread(() => group.Report(1, [])) { IsBackground = true };
        asks.Start();
        var answered = asks.Join(TimeSpan.FromSeconds(10));
        var went = disposes.Join(TimeSpan.FromSeconds(10));
        var kept = Files(ports).Length;
        go.Set();
        Assert.Equal((true, true, true, 1), (hung, answered, went, kept));
        Assert.True(SpinWait.SpinUntil(() => ports.Files.Length == 0, HangGuard.Timeout));
    }

    /// <summary>A file that the disk made only after the group was disposed is not used, and does not stay.</summary>
    [Fact]
    public void AFileThatComesTooLate_IsDeleted()
    {
        using var sweeping = new ManualResetEventSlim();
        using var go = new ManualResetEventSlim();
        var writes = 0;
        using var ports = new Ports("0|1", inbox: 0, patience: TimeSpan.FromMilliseconds(50), onDisk: _ => Interlocked.Increment(ref writes), onCreate: () =>
        {
            sweeping.Set();
            go.Wait(HangGuard.Timeout);
        });
        var group = ports.Groups[1];
        Forge(ports, Nothing, position: 0);
        Assert.True(sweeping.Wait(HangGuard.Timeout));
        group.Dispose();
        var receiving = group.Receiving;
        go.Set();
        Assert.True(receiving);
        Assert.True(SpinWait.SpinUntil(() => !group.Receiving, HangGuard.Timeout));
        Assert.Equal((0, 0), (writes, ports.Files.Length));
        Assert.Empty(ports.Failures);
    }

    /// <summary>It holds rows, and its directory may be one that everybody can read.</summary>
    [FactNotOnWindows("a file has no such mode there; the directory for temporary files is the user's own")]
    [System.Runtime.Versioning.UnsupportedOSPlatform("windows")]
    public void TheFile_IsItsOwnersOnly()
    {

        var directory = Path.Combine(Path.GetTempPath(), "dbspnet-mode-" + Guid.NewGuid().ToString("N"));
        using (var file = new FrameFile(directory, 0))
        {
            Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, File.GetUnixFileMode(file.Path));
        }

        Directory.Delete(directory);
    }

    /// <summary>What comes back from the disk is checked: that it is whole, and that it is what was written there.</summary>
    [Theory]
    [InlineData("altered", "does not match its bytes")]
    [InlineData("another", "read back other bytes than it wrote")]
    [InlineData("shorter", "the file is shorter than what was written to it")]
    public void AFrameThatComesBackOtherwise_IsRefused(string how, string expected)
    {
        using var ports = new Ports("0|1", inbox: 0);
        ports.All[0].Send(1, Rows(1, 2, 3), 3);
        ports.All[0].Send(1, Rows(4, 5, 6), 3);
        Array.ForEach(ports.All, p => p.Complete());
        ports.All[1].Await();
        lock (ports.Groups[1].Gate)
        {
            // The receive thread has let go of the last frame: it does so after it wakes the worker, still under the gate.
        }

        using (var file = File.Open(Assert.Single(Files(ports)), FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite | FileShare.Delete))
        {
            var bytes = new byte[file.Length];
            file.ReadExactly(bytes);
            var length = System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(8));
            switch (how)
            {
                case "altered":
                    file.Position = ExchangeFrames.HeaderBytes + 3;
                    file.WriteByte((byte)(bytes[ExchangeFrames.HeaderBytes + 3] ^ 1));
                    break;
                case "another":
                    file.Position = 0;
                    file.Write(bytes, length, length); // the second one, whole
                    break;
                default:
                    file.SetLength(length - 1);
                    break;
            }
        }

        var e = Record.Exception(() => ports.All[1].Receive(out _, out _));
        Assert.Contains(expected, e!.Message, StringComparison.Ordinal);
        Assert.Equal(0, ports.Groups[1].HeldFrames);
    }

    /// <summary>A frame for every worker of the group is in the file once, and stays until the last of them has read it.</summary>
    [Fact]
    public void ABroadcast_StaysInTheFile_UntilEveryWorkerHasReadIt()
    {
        using var ports = new Ports("0|1 2", inbox: 0);
        ports.All[0].Broadcast(Rows(1, 2), 2);
        Array.ForEach(ports.All, p => p.Complete());
        ports.All[1].Await();
        ports.All[2].Await();
        Assert.Equal(3, ports.Groups[1].Inbox.SpilledFrames); // and two completions
        void Drain(int worker)
        {
            Assert.True(ports.All[worker].Receive(out _, out var batch));
            Assert.Equal(Text(Rows(1, 2)), Text(batch));
            Assert.False(ports.All[worker].Receive(out _, out _));
        }

        Drain(1);
        Assert.Single(Files(ports));
        Drain(2);
        Assert.Empty(Files(ports));
    }

    /// <summary>The file itself: what it holds counts, it goes with the last frame, and does not come back.</summary>
    [Fact]
    public void AFile_GoesWithItsLastFrame()
    {
        var directory = Path.Combine(Path.GetTempPath(), "dbspnet-frames-" + Guid.NewGuid().ToString("N"));
        var file = new FrameFile(directory, 0);
        Assert.True(file.TryReserve(3, out var a));
        Assert.True(file.TryReserve(4, out var b));
        Assert.Equal((0, 3, 7), (a, b, file.Length));
        file.Write(b, [4, 5, 6, 7]);
        file.Write(a, [1, 2, 3]);
        file.Release();
        var back = new byte[4];
        file.Read(b, back);
        Assert.Equal([4, 5, 6, 7], back);
        Assert.True(File.Exists(file.Path));
        file.Release();
        Assert.False(File.Exists(file.Path));
        Assert.False(file.TryReserve(1, out _));
        Assert.Equal(0, file.Length);
        Assert.Throws<ObjectDisposedException>(() => file.Read(b, back));

        // One that an abandoned worker still has a frame in goes all the same.
        var left = new FrameFile(directory, 0);
        left.TryReserve(1, out _);
        left.Dispose();
        Assert.False(File.Exists(left.Path));
        left.Release();
        Directory.Delete(directory);
    }

    /// <summary>The budget is the setting's, and the file is in the process's spill directory, which the next process cleans up after a crash.</summary>
    [Fact]
    public void TheDefaults_AreTheSettings()
    {
        var network = new InMemoryNetwork(2);
        using var group = new GroupExchanges(ClusterProgramTests.Placement("0|1"), 0, network.Connect(0));
        Assert.Equal(DbspNetSettings.Current.ExchangeInboxMib << 20 ?? long.MaxValue, group.InboxBudget);
        Assert.Equal(256, new DbspNetSettings().ExchangeInboxMib);
        Assert.StartsWith(Core.IO.SpillDirectory.Root, group.FileDirectory, StringComparison.Ordinal);
    }

    /// <summary>I5.1: one worker receives most of a tick. Its group holds no more than the budget, however much comes; the rest is in the
    /// file, and the rows are the same.</summary>
    [Fact]
    public void OneWorkerThatReceivesMost_StaysWithinTheBudget()
    {
        // Where every operator spills, in chunks of two rows, the join of 60,000 rows of one key takes more than the harness's minute.
        // So there are fewer rows there, and no frame of them fits the budget.
        var forced = DbspNetSettings.Current.StepSpillRows == 0;
        var rows = forced ? 4_000 : 60_000;
        long budget = forced ? 8 << 10 : 128 << 10;
        var unbounded = Skewed(rows, long.MaxValue);
        var bounded = Skewed(rows, budget);
        Assert.Equal(unbounded.Rows, bounded.Rows);
        Assert.Equal(0, unbounded.Inbox.SpilledFrames);
        Assert.InRange(unbounded.Inbox.MostBytes, 5 * budget, long.MaxValue);
        Assert.InRange(bounded.Inbox.MostBytes, forced ? 0 : budget / 4, budget);
        Assert.InRange(bounded.Inbox.SpilledBytes, 3 * budget, long.MaxValue);
    }

    // The rows of one key, of which half come from the other group, joined with few. Beside the first, small tick.
    private (GroupInboxCounts Inbox, string Rows) Skewed(int rows, long budget)
    {
        using var cluster = new SimulatedCluster(
            ClusterProgramTests.Placement("0 1|2 3"),
            (shape, _) => Compile(shape, "SELECT t.k, SUM(t.v) AS s, COUNT(*) AS n FROM t JOIN u ON t.k = u.k GROUP BY t.k"),
            network: new InMemoryNetwork(2) { Capacity = 4 }, inbox: budget);
        cluster.Push(p => p.Table("u").Push([(new object?[] { 7, 1 }, 1L), (new object?[] { 8, 1 }, 1L)]));
        cluster.Step();
        cluster.Push(p => p.Table("t").Push(Enumerable.Range(0, rows).Select(i => (new object?[] { i % 50 == 0 ? 8 : 7, i }, 1L))));
        GC.Collect();
        var peak = 0L;
        using var done = new ManualResetEventSlim();
        var sampler = new Thread(() =>
        {
            while (!done.Wait(2))
            {
                peak = Math.Max(peak, GC.GetTotalMemory(false));
            }
        }) { IsBackground = true };
        var before = GC.GetTotalMemory(true);
        sampler.Start();
        var sw = Stopwatch.StartNew();
        try
        {
            cluster.Step();
        }
        finally
        {
            sw.Stop();
            done.Set();
            sampler.Join();
        }

        cluster.AssertNoFrameHeld();
        var most = cluster.Exchanges.Select(e => e.Inbox).MaxBy(i => i.MostBytes + i.SpilledBytes);
        output.WriteLine(
            $"{rows} rows, budget {budget}: {sw.Elapsed.TotalMilliseconds:F0} ms, {cluster.Network.Bytes} bytes sent; the group that received most held {most.MostBytes} bytes at most, "
            + $"wrote {most.SpilledFrames} frames of {most.SpilledBytes} bytes to a file of {most.MostFileBytes}; heap +{(peak - before) >> 20} MiB");
        return (most, string.Join(";", cluster.CurrentView("q0").Select(kv => $"{kv.Key[0]},{kv.Key[1]},{kv.Key[2]} x{kv.Value.Value}").Order(StringComparer.Ordinal)));
    }
}
