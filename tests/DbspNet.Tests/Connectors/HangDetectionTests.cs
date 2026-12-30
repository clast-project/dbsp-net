// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Tests.Persistence;

namespace DbspNet.Tests.Connectors;

/// <summary>
/// Hang detection (docs/design-robustness.md, Phase 3). A parallel step whose workers deadlock (one
/// skipped a rendezvous its peers wait at) fails at once with <see cref="DbspHangException"/>; one whose
/// worker makes no progress fails after the stall timeout, if one is set, and the worker's thread is
/// abandoned. Either poisons the run, and <see cref="ProgramRunner.RecoverAsync"/> recovers it. Nothing
/// here waits on the wall clock to pass: a deadlock needs no clock, and a stall's clock is the test's
/// (<see cref="HangHarness"/>), moved only once the stuck worker is in place.
/// </summary>
[Collection(nameof(FailStopTests))]
public sealed class HangDetectionTests : IDisposable
{
    private readonly HangHarness _harness = new();
    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-hang-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        _harness.Dispose();
        if (Directory.Exists(_root))
        {
            TestDirectory.Delete(_root);
        }
    }

    private static Exception Root(Exception e) => e is AggregateException a ? Root(a.InnerExceptions[0]) : e;

    private static async Task<(ProgramRunner Runner, ParallelCompiledProgram Program, List<IReadOnlyList<(object?[] Row, long Weight)>> Versions)> ParallelRunner(
        int workers, string policy)
    {
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>();
        Assert.True(SqlProgram.TryCompileParallel(FailStopTests.ProgramSql, FailStopTests.Views, workers, out var p, ArrowSqlSnapshotCodecs.Instance));
        var store = policy == "none" ? null : new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var checkpointPolicy = policy switch
        {
            "none" => null,
            "batch" => CheckpointPolicy.EveryBatch,
            _ => new CheckpointPolicy { Journal = true, SnapshotEveryBatches = 2 },
        };
        var r = await ProgramRunner.CreateAsync(p!, [new FakeInputConnector("t", FailStopTests.TwoInts(), versions)], [], store, checkpointPolicy);
        return (r, p!, versions);
    }

    private static void AssertOracle(ProgramRunner r)
    {
        var oracle = SqlProgram.Compile(FailStopTests.ProgramSql, FailStopTests.Views);
        foreach (var v in FailStopTests.Versions())
        {
            oracle.Inputs["t"].Push(v);
            oracle.Step();
        }

        foreach (var view in FailStopTests.Views)
        {
            var expected = oracle.Outputs[view].CurrentView;
            var got = r.Program is { } s ? s.Outputs[view].CurrentView : r.ParallelProgram!.Outputs[view].CurrentView;
            Assert.True(expected.Equals(got), $"{view}:\n  got    {FailStopTests.Show(got)}\n  oracle {FailStopTests.Show(expected)}");
        }
    }

    private static int FirstExchange(RootCircuit c) =>
        c.Operators.ToList().FindIndex(o => o.GetType().Name.StartsWith("Exchange", StringComparison.Ordinal));

    /// <summary>
    /// A deadlock: worker W−1 publishes into the first exchange and then leaves its step (as if it had
    /// skipped the exchange), so its peers wait there for ever, and it waits at "done". The step fails at
    /// once (no timeout is set), the dump names every worker's place, nothing is abandoned, and the run
    /// recovers to the oracle.
    /// </summary>
    [Theory]
    [InlineData(2, "none")]
    [InlineData(2, "batch")]
    [InlineData(3, "journal")]
    public async Task Deadlock_FailsTheStep_WithADump_ThenRecovers(int workers, string policy)
    {
        var abandonedBefore = ParallelCircuit.AbandonedWorkers;
        var (r, p, versions) = await ParallelRunner(workers, policy);
        try
        {
            var all = FailStopTests.Versions();
            versions.AddRange(all.Take(2));
            await r.RunBatchAsync();
            versions.AddRange(all.Skip(2));

            var exchange = FirstExchange(p.Circuit.Replicas[0]);
            Assert.True(exchange >= 0, "no exchange in the parallel program");
            var fired = HangHarness.SkipOnce(tick: 3, exchange, worker: workers - 1, StepFaultPoint.InExchange);
            var e = await Assert.ThrowsAnyAsync<Exception>(() => HangHarness.Bounded(r.RunBatchAsync().AsTask()));
            Assert.True(fired());
            var hang = Assert.IsType<DbspHangException>(Root(e));
            Assert.Contains("deadlock", hang.Message, StringComparison.Ordinal);
            Assert.Empty(hang.Abandoned);
            Assert.Equal(workers, hang.Workers.Count);
            Assert.Equal(WorkerState.AtDone, hang.Workers[workers - 1].State);
            for (var w = 0; w < workers - 1; w++)
            {
                Assert.Equal(WorkerState.AtExchange, hang.Workers[w].State);
                Assert.Equal(exchange, hang.Workers[w].Operator);
                Assert.Equal(4, hang.Workers[w].Tick);
                Assert.Contains($"worker {w}: tick 4, waiting in the exchange of operator {exchange} ", hang.Message, StringComparison.Ordinal);
            }

            Assert.Contains($"worker {workers - 1}: tick 3, finished, waiting for its peers", hang.Message, StringComparison.Ordinal);
            Assert.True(r.Poisoned);
            await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.RunBatchAsync());

            StepFaults.Hook = null;
            await HangHarness.Bounded(r.RecoverAsync().AsTask());
            await r.RunBatchAsync();
            AssertOracle(r);
            Assert.Equal(abandonedBefore, ParallelCircuit.AbandonedWorkers);
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// A stall: worker W−1 blocks (before an operator, or inside an exchange after publishing) and its
    /// peers wait for it. With a stall timeout, once the worker has made no progress for that long on the
    /// test's clock, the step fails, the worker is abandoned (counted), the recovery does not wait for it,
    /// and the run recovers to the oracle. Released afterwards, the worker's thread exits quietly.
    /// </summary>
    [Theory]
    [InlineData(2, "none", false)]
    [InlineData(2, "batch", true)]
    [InlineData(3, "journal", false)]
    [InlineData(3, "batch", true)]
    public async Task Stall_AbandonsTheWorker_ThenRecovers(int workers, string policy, bool inExchange)
    {
        var abandonedBefore = ParallelCircuit.AbandonedWorkers;
        var (r, p, versions) = await ParallelRunner(workers, policy);
        using var block = new HangHarness.Block();
        try
        {
            var all = FailStopTests.Versions();
            versions.AddRange(all.Take(2));
            await r.RunBatchAsync();
            versions.AddRange(all.Skip(2));

            var op = inExchange ? FirstExchange(p.Circuit.Replicas[0]) : p.Circuit.Replicas[0].Operators.Count - 2;
            block.Arm(tick: 3, op, worker: workers - 1, inExchange ? StepFaultPoint.InExchange : StepFaultPoint.BeforeOperator);
            HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(30);
            var batch = Task.Run(async () => await r.RunBatchAsync());
            block.WaitEntered();
            HangHarness.WaitForPeers(p.Circuit, Enumerable.Range(0, workers - 1), "the peers to wait");
            _harness.MoveClock();

            var e = await Assert.ThrowsAnyAsync<Exception>(() => HangHarness.Bounded(batch));
            var hang = Assert.IsType<DbspHangException>(Root(e));
            Assert.Equal([workers - 1], hang.Abandoned);
            Assert.Contains("made no progress for 30 s", hang.Message, StringComparison.Ordinal);
            Assert.Equal(WorkerState.Running, hang.Workers[workers - 1].State);
            Assert.Equal(op, hang.Workers[workers - 1].Operator);
            Assert.Equal(abandonedBefore + 1, ParallelCircuit.AbandonedWorkers);
            Assert.True(r.Poisoned);

            await HangHarness.Bounded(r.RecoverAsync().AsTask()); // disposes the old program without waiting for the stuck worker
            await r.RunBatchAsync();
            AssertOracle(r);

            block.Release();
            HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore, "the abandoned worker to exit");
        }
        finally
        {
            block.Release();
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>An abandoned worker released before its circuit is disposed (its peers released by the
    /// abort, the barriers still alive) exits too, touching nothing; the recovery then runs.</summary>
    [Fact]
    public async Task Stall_WorkerReleasedBeforeDispose_ExitsQuietly()
    {
        var abandonedBefore = ParallelCircuit.AbandonedWorkers;
        var (r, p, versions) = await ParallelRunner(2, "batch");
        using var block = new HangHarness.Block();
        try
        {
            versions.AddRange(FailStopTests.Versions());
            block.Arm(tick: 0, FirstExchange(p.Circuit.Replicas[0]), worker: 1, StepFaultPoint.BeforeOperator);
            HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(5);
            var batch = Task.Run(async () => await r.RunBatchAsync());
            block.WaitEntered();
            HangHarness.WaitForPeers(p.Circuit, [0], "the peer to wait");
            _harness.MoveClock();
            Assert.IsType<DbspHangException>(Root(await Assert.ThrowsAnyAsync<Exception>(() => HangHarness.Bounded(batch))));

            block.Release();
            HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore, "the abandoned worker to exit");
            Assert.Throws<DbspPoisonedException>(() => p.Step());

            await r.RecoverAsync();
            await r.RunBatchAsync();
            AssertOracle(r);
        }
        finally
        {
            block.Release();
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>Without a stall timeout (the default, as in Feldera) a worker that makes no progress is
    /// waited for, however long the clock says: once released, the step completes normally.</summary>
    [Fact]
    public async Task Stall_WithoutATimeout_IsWaitedFor()
    {
        var (r, p, versions) = await ParallelRunner(2, "none");
        using var block = new HangHarness.Block();
        try
        {
            versions.AddRange(FailStopTests.Versions());
            block.Arm(tick: 0, FirstExchange(p.Circuit.Replicas[0]), worker: 1, StepFaultPoint.BeforeOperator);
            var batch = Task.Run(async () => await r.RunBatchAsync());
            block.WaitEntered();
            HangHarness.WaitForPeers(p.Circuit, [0], "the peer to wait");
            _harness.MoveClock();
            var looks = HangWatch.Looks;
            HangHarness.WaitUntil(() => HangWatch.Looks >= looks + 5, "the watch to look several times");
            Assert.False(batch.IsCompleted);

            block.Release();
            await batch;
            Assert.False(r.Poisoned);
            AssertOracle(r);
        }
        finally
        {
            block.Release();
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>With a stall timeout, a worker that has made no progress for less than it is waited
    /// for: the clock stands still while the watch looks many times, and once released the step
    /// completes normally.</summary>
    [Fact]
    public async Task Stall_ShorterThanTheTimeout_IsWaitedFor()
    {
        var (r, p, versions) = await ParallelRunner(2, "none");
        using var block = new HangHarness.Block();
        try
        {
            versions.AddRange(FailStopTests.Versions());
            block.Arm(tick: 0, FirstExchange(p.Circuit.Replicas[0]), worker: 1, StepFaultPoint.BeforeOperator);
            HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(1);
            var batch = Task.Run(async () => await r.RunBatchAsync());
            block.WaitEntered();
            HangHarness.WaitForPeers(p.Circuit, [0], "the peer to wait");
            var looks = HangWatch.Looks;
            HangHarness.WaitUntil(() => HangWatch.Looks >= looks + 5, "the watch to look several times");
            Assert.False(batch.IsCompleted);

            block.Release();
            await HangHarness.Bounded(batch);
            Assert.False(r.Poisoned);
            AssertOracle(r);
        }
        finally
        {
            block.Release();
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// Issue #144: the watch looks while the workers run, so with the heap full its own look can run out of memory.
    /// The driver must wait on all the same: leaving "done" early, it would report over (and drop the streams of)
    /// replicas still running, and a later dispose would meet the workers one rendezvous off and never return. Here a
    /// look throws while a worker is blocked: the step still waits for it, completes, and the program disposes.
    /// </summary>
    [Fact]
    public async Task ALookOutOfMemory_IsNotTheSteps_TheDriverWaitsOn()
    {
        var (r, p, versions) = await ParallelRunner(2, "none");
        using var block = new HangHarness.Block();
        try
        {
            versions.AddRange(FailStopTests.Versions());
            block.Arm(tick: 0, FirstExchange(p.Circuit.Replicas[0]), worker: 1, StepFaultPoint.BeforeOperator);
            HangWatch.StallTimeoutOverride = TimeSpan.FromHours(1); // so each look reads the clock, which throws
            var batch = Task.Run(async () => await r.RunBatchAsync());
            block.WaitEntered();
            HangHarness.WaitForPeers(p.Circuit, [0], "the peer to wait");

            // Past the wait's first clock read, which is not part of a look (the real clock cannot throw).
            var looks = HangWatch.Looks;
            HangHarness.WaitUntil(() => HangWatch.Looks > looks, "the watch to look");
            var clock = HangWatch.Now;
            var thrown = 0;
#pragma warning disable CA2201 // the runtime's own exception is what is injected
            HangWatch.Now = () => Interlocked.Increment(ref thrown) <= 3 ? throw new OutOfMemoryException("injected: a look") : clock();
#pragma warning restore CA2201
            HangHarness.WaitUntil(() => Volatile.Read(ref thrown) >= 5 || batch.IsCompleted, "the watch to look past its failures");
            Assert.False(batch.IsCompleted, "the driver left while a worker was running");

            block.Release();
            await HangHarness.Bounded(batch);
            Assert.False(r.Poisoned);
            AssertOracle(r);
        }
        finally
        {
            block.Release();
            await HangHarness.Bounded(Task.Run(() => r.ParallelProgram?.Dispose()));
        }
    }

    /// <summary>A hang whose reporting runs out of memory still releases the peers and gives up on the stalled
    /// worker: the step fails with the hang, and does not wait for ever.</summary>
    [Fact]
    public async Task AHangReportOutOfMemory_StillFailsTheStep()
    {
        var abandonedBefore = ParallelCircuit.AbandonedWorkers;
        var (r, p, versions) = await ParallelRunner(2, "none");
        using var block = new HangHarness.Block();
        try
        {
            versions.AddRange(FailStopTests.Versions());
            block.Arm(tick: 0, FirstExchange(p.Circuit.Replicas[0]), worker: 1, StepFaultPoint.BeforeOperator);
            HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(5);
            var detected = HangWatch.Detected;
            HangWatch.Detected = h =>
            {
                detected!(h); // stops the clock, or a peer not yet running again looks stalled too
#pragma warning disable CA2201 // the runtime's own exception is what is injected
                throw new OutOfMemoryException("injected: reporting a hang");
#pragma warning restore CA2201
            };
            var batch = Task.Run(async () => await r.RunBatchAsync());
            block.WaitEntered();
            HangHarness.WaitForPeers(p.Circuit, [0], "the peer to wait");
            _harness.MoveClock();
            var hang = Assert.IsType<DbspHangException>(Root(await Assert.ThrowsAnyAsync<Exception>(() => HangHarness.Bounded(batch))));
            Assert.Equal([1], hang.Abandoned);
            Assert.True(r.Poisoned);

            block.Release();
            HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore, "the abandoned worker to exit");
        }
        finally
        {
            block.Release();
            await HangHarness.Bounded(Task.Run(() => r.ParallelProgram?.Dispose()));
        }
    }

    /// <summary>A hang whose dump can never be allocated (its blocked workers hold the heap, and free nothing) fails
    /// the step all the same, with the exception allocated up front: a deadlock, and a stall. So does one whose
    /// failures cannot be gathered into an aggregate (an abandoned worker holds the heap still): the hang is thrown
    /// alone, not hidden by the out-of-memory.</summary>
    [Theory]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(true, false, true)]
    [InlineData(true, true, true)]
    public async Task AHangAlwaysOutOfMemory_StillFailsTheStep(bool stall, bool inDump, bool inAggregate)
    {
        var abandonedBefore = ParallelCircuit.AbandonedWorkers;
        var (r, p, versions) = await ParallelRunner(2, "none");
        using var block = new HangHarness.Block();
        try
        {
            versions.AddRange(FailStopTests.Versions());
#pragma warning disable CA2201 // the runtime's own exception is what is injected
            HangWatch.Dumping = inDump ? () => throw new OutOfMemoryException("injected: a hang's dump") : null;
            HangWatch.Aggregating = inAggregate ? () => throw new OutOfMemoryException("injected: a hang's aggregate") : null;
#pragma warning restore CA2201
            var exchange = FirstExchange(p.Circuit.Replicas[0]);
            Task batch;
            if (stall)
            {
                block.Arm(tick: 0, exchange, worker: 1, StepFaultPoint.BeforeOperator);
                HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(5);
                batch = Task.Run(async () => await r.RunBatchAsync());
                block.WaitEntered();
                HangHarness.WaitForPeers(p.Circuit, [0], "the peer to wait");
                _harness.MoveClock();
            }
            else
            {
                HangHarness.SkipOnce(tick: 0, exchange, worker: 1, StepFaultPoint.InExchange);
                batch = Task.Run(async () => await r.RunBatchAsync());
            }

            var e = await Assert.ThrowsAnyAsync<Exception>(() => HangHarness.Bounded(batch));
            var hang = Assert.IsType<DbspHangException>(Root(e));
            Assert.Equal(inAggregate, ReferenceEquals(hang, e));
            Assert.Equal(inDump, hang.Message == HangWatch.OutOfMemoryMessage);
            Assert.Equal(stall ? [1] : [], hang.Abandoned);
            Assert.Same(hang, Root(r.Fault!));
            Assert.Same(hang, Root(p.Circuit.Fault!));

            block.Release();
            HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore, "the abandoned worker to exit");
        }
        finally
        {
            HangWatch.Dumping = null;
            HangWatch.Aggregating = null;
            block.Release();
            await HangHarness.Bounded(Task.Run(() => r.ParallelProgram?.Dispose()));
        }
    }

    /// <summary>
    /// The deadlock rule itself, on recorded waits: every worker waiting at one barrier is no deadlock
    /// (the barrier will complete), at two barriers is one, and a worker whose barrier has moved on since
    /// it arrived (released, not yet back) is not waiting at all.
    /// </summary>
    [Fact]
    public void DeadlockRule_OnRecordedWaits()
    {
        var circuits = Enumerable.Range(0, 3).Select(_ => RootCircuit.Build(_ => { })).ToArray();
        WorkerProgress[] Fresh() => circuits.Select((c, w) => new WorkerProgress(c, new WorkerIdentity(w, w))).ToArray();
        using var oneBarrier = new Barrier(4);
        using var otherBarrier = new Barrier(4);
        var one = new BarrierWait(oneBarrier);
        var other = new BarrierWait(otherBarrier);

        var same = Fresh();
        foreach (var w in same)
        {
            w.EnterWait(WorkerState.AtExchange, one);
        }

        Assert.Null(HangWatch.Deadlock(same));

        // The rule allocates nothing over the caller's slots: it runs while the workers may hold the whole heap (#144).
        var versions = new int[same.Length];
        var before = GC.GetAllocatedBytesForCurrentThread();
        HangWatch.Deadlock(same, versions);
        Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);

        var mixed = Fresh();
        mixed[0].EnterWait(WorkerState.AtExchange, one);
        mixed[1].EnterWait(WorkerState.AtExchange, one);
        mixed[2].EnterWait(WorkerState.AtDone, other);
        Assert.NotNull(HangWatch.Deadlock(mixed));

        // Read one after another, the workers are no snapshot: one whose wait changed between the rule's
        // two passes (released, then waiting again) may have been released before a peer was read.
        var moved = Fresh();
        moved[0].EnterWait(WorkerState.AtExchange, one);
        moved[1].EnterWait(WorkerState.AtExchange, one);
        moved[2].EnterWait(WorkerState.AtDone, other);
        HangWatch.BetweenPasses = () =>
        {
            moved[0].ExitWait();
            moved[0].EnterWait(WorkerState.AtExchange, one);
        };
        Assert.Null(HangWatch.Deadlock(moved));
        HangWatch.BetweenPasses = null;
        Assert.NotNull(HangWatch.Deadlock(moved));

        // A worker that failed cancelled the abort and went to "done"; its peers, released by the abort,
        // have not yet left their exchange wait (nightly crash-loops, 12-15: a step fault reported as a
        // deadlock, which poisoned the run instead of recovering in process). Not a deadlock. Only Failed
        // says so: a worker that finished (skipped an exchange) while its peers wait is one.
        var faulted = Fresh();
        var status = new int[faulted.Length];
        foreach (var w in faulted)
        {
            w.Status = status;
        }

        faulted[0].EnterWait(WorkerState.AtExchange, one);
        faulted[1].EnterWait(WorkerState.AtExchange, one);
        faulted[2].EnterWait(WorkerState.AtDone, other);
        status[2] = WorkerProgress.Finished;
        Assert.NotNull(HangWatch.Deadlock(faulted));
        status[2] = WorkerProgress.Failed;
        Assert.Null(HangWatch.Deadlock(faulted));

        // Under pressure the failed worker relieves between "done" wait slices: Running while it does,
        // then back to Failed, not Finished, or the next pass reads the same released peers as a deadlock.
        Assert.True(faulted[2].Relieve(new DbspNet.Core.Operators.Stateful.Blocks.PressureRelief(), other));
        Assert.Equal(WorkerProgress.Failed, status[2]);
        Assert.Null(HangWatch.Deadlock(faulted));
        status[2] = WorkerProgress.Finished;
        Assert.True(faulted[2].Relieve(new DbspNet.Core.Operators.Stateful.Blocks.PressureRelief(), other));
        Assert.Equal(WorkerProgress.Finished, status[2]);
        Assert.NotNull(HangWatch.Deadlock(faulted));

        mixed[2].ExitWait();
        Assert.Null(HangWatch.Deadlock(mixed)); // one worker is running: no deadlock yet

        using var single = new Barrier(1);
        var released = new WorkerProgress(circuits[0], default);
        released.EnterWait(WorkerState.AtExchange, new BarrierWait(single));
        Assert.NotNull(released.LiveWait());
        single.SignalAndWait(); // the barrier completes; the worker has not said so yet
        Assert.Null(released.LiveWait());
    }

    /// <summary>A failed worker is Running for a moment when it relieves the pressure at "done". If that begins as the rule's second
    /// pass has just read it, its peers, released by the abort, are no deadlock either.</summary>
    [Fact]
    public void AFailedWorkerThatRelievesAsTheRuleLooks_IsNoDeadlock()
    {
        var workers = Enumerable.Range(0, 2).Select(w => new WorkerProgress(RootCircuit.Build(_ => { }), new WorkerIdentity(w, w))).ToArray();
        var status = new[] { WorkerProgress.Failed, WorkerProgress.Running };
        workers[0].Status = workers[1].Status = status;
        using var done = new Barrier(3);
        Action read = () => { };
        workers[0].EnterWait(WorkerState.AtDone, new BarrierWait(done));
        workers[1].EnterWait(WorkerState.AtExchange, new Observed(() => read()));
        HangWatch.BetweenPasses = () => read = () =>
        {
            workers[0].ExitWait();
            status[0] = WorkerProgress.Running;
        };
        Assert.Null(HangWatch.Deadlock(workers));
        HangWatch.BetweenPasses = null;
    }

    // A place to wait at that says when somebody looks whether it has moved on.
    private sealed class Observed(Action read) : WaitPoint
    {
        internal override long Phase
        {
            get
            {
                read();
                return 0;
            }
        }

        internal override void Wait(CancellationToken abort) => throw new NotSupportedException();

        internal override bool Wait(int milliseconds, CancellationToken abort) => throw new NotSupportedException();
    }

    /// <summary>
    /// An abandoned worker keeps only its own replica alive: once the run has recovered, the other
    /// replicas of the old program are collectible while the stuck thread still runs, and its own is once
    /// the thread exits.
    /// </summary>
    [Fact]
    public async Task Stall_AbandonedWorker_KeepsOnlyItsOwnReplica()
    {
        var abandonedBefore = ParallelCircuit.AbandonedWorkers;
        var block = new HangHarness.Block();
        var (r, replicas) = await StallAndRecover(block);
        try
        {
            HangHarness.Collect(() => !replicas[0].IsAlive && !replicas[1].IsAlive);
            Assert.False(replicas[0].IsAlive, "a healthy replica of the abandoned program is still reachable");
            Assert.False(replicas[1].IsAlive, "a healthy replica of the abandoned program is still reachable");
            Assert.True(replicas[2].IsAlive, "the stuck worker's replica should be alive while its thread runs");

            block.Release();
            HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore, "the abandoned worker to exit");
            StepFaults.Hook = null;
            HangHarness.Collect(() => !replicas[2].IsAlive);
            Assert.False(replicas[2].IsAlive, "the abandoned replica is still reachable after its thread exited");
        }
        finally
        {
            block.Dispose();
            r.ParallelProgram?.Dispose();
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private async Task<(ProgramRunner Runner, WeakReference[] Replicas)> StallAndRecover(HangHarness.Block block)
    {
        var (r, p, versions) = await ParallelRunner(3, "batch");
        versions.AddRange(FailStopTests.Versions());
        block.Arm(tick: 0, FirstExchange(p.Circuit.Replicas[0]), worker: 2, StepFaultPoint.BeforeOperator);
        HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(5);
        var weak = p.Circuit.Replicas.Select(c => new WeakReference(c)).ToArray();
        var batch = Task.Run(async () => await r.RunBatchAsync());
        block.WaitEntered();
        HangHarness.WaitForPeers(p.Circuit, Enumerable.Range(0, 2), "the peers to wait");
        _harness.MoveClock();
        Assert.IsType<DbspHangException>(Root(await Assert.ThrowsAnyAsync<Exception>(() => HangHarness.Bounded(batch))));
        await HangHarness.Bounded(r.RecoverAsync().AsTask());
        await r.RunBatchAsync();
        AssertOracle(r);
        return (r, weak);
    }

    /// <summary>
    /// A stall after the first hang is still watched: worker 2 stalls while worker 1 is making progress
    /// (each look sees it move), so only worker 2 is abandoned; then worker 1 stops too, inside an
    /// operator, where the first hang's abort cannot release it. It is abandoned as well, and the step
    /// fails rather than waiting for it for ever.
    /// </summary>
    [Fact]
    public async Task Stall_AfterTheFirstHang_IsStillWatched()
    {
        var abandonedBefore = ParallelCircuit.AbandonedWorkers;
        var (r, p, versions) = await ParallelRunner(3, "none");
        using var stuck = new HangHarness.Block();
        using var later = new HangHarness.Block();
        using var first = new ManualResetEventSlim();
        try
        {
            versions.AddRange(FailStopTests.Versions());
            var op = FirstExchange(p.Circuit.Replicas[0]);
            stuck.Arm(tick: 0, op, worker: 2, StepFaultPoint.BeforeOperator);
            later.Arm(tick: 0, op, worker: 1, StepFaultPoint.BeforeOperator);
            HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(30);

            // Until the first hang, worker 1 moves at every look (an operator that advances).
            var progress1 = p.Circuit.Replicas[1].Progress;
            var clock = HangWatch.Now;
            HangWatch.Now = () =>
            {
                if (!first.IsSet)
                {
                    progress1.Operator(op);
                }

                return clock();
            };
            var detected = HangWatch.Detected;
            HangWatch.Detected = h =>
            {
                detected?.Invoke(h);
                first.Set();
            };

            var batch = Task.Run(async () => await r.RunBatchAsync());
            stuck.WaitEntered();
            later.WaitEntered();
            HangHarness.WaitForPeers(p.Circuit, [0], "worker 0 to wait");
            _harness.MoveClock();
            Assert.True(first.Wait(TimeSpan.FromMinutes(2)), "the first stall was never detected");
            Assert.False(batch.IsCompleted); // worker 1 is still in its operator
            _harness.MoveClock();

            var hang = Assert.IsType<DbspHangException>(Root(await Assert.ThrowsAnyAsync<Exception>(() => HangHarness.Bounded(batch))));
            _harness.StopClock();
            Assert.Equal([2, 1], hang.Abandoned);
            Assert.Equal(abandonedBefore + 2, ParallelCircuit.AbandonedWorkers);

            await HangHarness.Bounded(r.RecoverAsync().AsTask());
            await r.RunBatchAsync();
            AssertOracle(r);

            stuck.Release();
            later.Release();
            HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore, "the abandoned workers to exit");
        }
        finally
        {
            stuck.Release();
            later.Release();
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// Pressure relief inside a wait is work, not waiting: worker 0 waits for a slow peer (at an exchange,
    /// or at "done"), and under High pressure relieves between wait slices, where its spill blocks. Once
    /// the peer arrives, worker 0 is the one not waiting: it is a stall, abandoned (at "done" too, where
    /// it had finished its step), and the run recovers.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Stall_InPressureRelief_IsAbandoned(bool atDone)
    {
        var abandonedBefore = ParallelCircuit.AbandonedWorkers;
        using var pressure = DbspNet.Core.Operators.Stateful.Blocks.MemoryPressure.Use(
            DbspNet.Core.Operators.Stateful.Blocks.PressureLevel.High); // before the build: the workers inherit it
        var (r, p, versions) = await ParallelRunner(2, "none");
        using var slow = new HangHarness.Block();
        using var spill = new HangHarness.Block();
        try
        {
            versions.AddRange(FailStopTests.Versions());
            var ops = p.Circuit.Replicas[0].Operators.ToList();
            var lastExchange = ops.FindLastIndex(o => o.GetType().Name.StartsWith("Exchange", StringComparison.Ordinal));
            Assert.True(lastExchange + 1 < ops.Count);
            var peerAt = atDone ? lastExchange + 1 : FirstExchange(p.Circuit.Replicas[0]);
            var waitsIn = atDone ? -1 : peerAt; // worker 0's operator: the exchange, or none once its step ended
            slow.Arm(tick: 0, peerAt, worker: 1, StepFaultPoint.BeforeOperator);
            spill.Arm(tick: atDone ? 1 : 0, waitsIn, worker: 0, StepFaultPoint.InRelief); // at "done" the step has counted its tick
            HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(30);

            var batch = Task.Run(async () => await r.RunBatchAsync());
            slow.WaitEntered();
            spill.WaitEntered();
            slow.Release();
            HangHarness.WaitForPeers(p.Circuit, [1], "worker 1 to wait");
            _harness.MoveClock();

            var hang = Assert.IsType<DbspHangException>(Root(await Assert.ThrowsAnyAsync<Exception>(() => HangHarness.Bounded(batch))));
            Assert.Equal([0], hang.Abandoned);
            Assert.Equal(WorkerState.Running, hang.Workers[0].State);
            Assert.Equal(abandonedBefore + 1, ParallelCircuit.AbandonedWorkers);

            await HangHarness.Bounded(r.RecoverAsync().AsTask());
            await r.RunBatchAsync();
            AssertOracle(r);

            spill.Release();
            HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore, "the abandoned worker to exit");
        }
        finally
        {
            slow.Release();
            spill.Release();
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// A worker abandoned in a data-parallel job keeps only its own replica's state: the job's closure,
    /// on the stuck thread's stack, holds every worker's input handle (as an ingest's does), and each
    /// handle its circuit; or every worker's integrated view (as an output's row count does), and each
    /// view its operator. Once disposed, the healthy replica's operators are collectible all the same.
    /// </summary>
    [Theory]
    [InlineData("inputs")]
    [InlineData("views")]
    public void Stall_InADataParallelJob_KeepsOnlyItsOwnReplicaState(string held)
    {
        var abandonedBefore = ParallelCircuit.AbandonedWorkers;
        var block = new HangHarness.Block();
        try
        {
            var ops = StallAJob(block, held);
            HangHarness.Collect(() => ops[0].All(o => !o.IsAlive));
            Assert.All(ops[0], o => Assert.False(o.IsAlive, "a healthy replica's operator is still reachable"));
            Assert.Contains(ops[1], o => o.IsAlive);

            block.Release();
            HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore, "the abandoned worker to exit");
            StepFaults.Hook = null;
            HangHarness.Collect(() => ops[1].All(o => !o.IsAlive));
            Assert.All(ops[1], o => Assert.False(o.IsAlive, "the abandoned replica is still reachable after its thread exited"));
        }
        finally
        {
            block.Dispose();
        }
    }

    /// <summary>
    /// Two workers abandoned in one data-parallel job (W=3), its closure holding every replica's handles:
    /// when one returns while the other stays stuck, the returned one drops its own replica's state, so the
    /// stuck closure keeps only the stuck worker's.
    /// </summary>
    [Fact]
    public void Stall_TwoAbandoned_TheOneThatReturns_DropsItsState()
    {
        var abandonedBefore = ParallelCircuit.AbandonedWorkers;
        var first = new HangHarness.Block();
        var second = new HangHarness.Block();
        try
        {
            var ops = StallAJobOnTwo(first, second);
            Assert.Equal(abandonedBefore + 2, ParallelCircuit.AbandonedWorkers);

            first.Release();
            HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore + 1, "worker 1 to exit");
            HangHarness.Collect(() => ops[0].All(o => !o.IsAlive) && ops[1].All(o => !o.IsAlive));
            Assert.All(ops[0], o => Assert.False(o.IsAlive, "the healthy replica's operator is still reachable"));
            Assert.All(ops[1], o => Assert.False(o.IsAlive, "the returned worker's operator is still reachable"));
            Assert.Contains(ops[2], o => o.IsAlive);

            second.Release();
            HangHarness.WaitUntil(() => ParallelCircuit.AbandonedWorkers == abandonedBefore, "worker 2 to exit");
            StepFaults.Hook = null;
            HangHarness.Collect(() => ops[2].All(o => !o.IsAlive));
            Assert.All(ops[2], o => Assert.False(o.IsAlive, "the last abandoned replica is still reachable after its thread exited"));
        }
        finally
        {
            first.Dispose();
            second.Dispose();
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private WeakReference[][] StallAJobOnTwo(HangHarness.Block first, HangHarness.Block second)
    {
        var views = new List<IntegratedViewHandle<long>>();
        var circuit = ParallelCircuit.Build(3, b =>
        {
            var (_, s) = b.ZSetInput<long, Z64>("in");
            var (o, view) = b.Integrate(b.Filter(s, x => x >= 0));
            views.Add(view);
            b.Output(o, "out");
        });
        object[] handles = [.. views];
        views.Clear();
        var ops = circuit.Replicas.Select(c => c.Operators.Select(o => new WeakReference(o)).ToArray()).ToArray();
        first.Arm(tick: 0, op: -1, worker: 1, StepFaultPoint.InPhaseSync);
        second.Arm(tick: 0, op: -1, worker: 2, StepFaultPoint.InPhaseSync);
        HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(5);
        var job = Task.Run(() => circuit.RunDataParallel((w, sync) =>
        {
            sync.Sync();
            GC.KeepAlive(handles[w]);
        }));
        first.WaitEntered();
        second.WaitEntered();
        HangHarness.WaitUntil(() => circuit.Progress[0].State == WorkerState.AtPhaseSync, "worker 0 to wait");

        // One whole look after both blocked, before the clock moves: a look that first sees a worker's last
        // version bump restarts its stall from that look's time, so with the clock already moving worker 1 is
        // abandoned alone, the harness stops the clock at that first hang, and worker 2 never stalls (a slow
        // runner's starved watch thread, CI 2026-12-19). Looks counts before the scan, so two of them.
        var looks = HangWatch.Looks;
        HangHarness.WaitUntil(() => Interlocked.Read(ref HangWatch.Looks) >= looks + 2, "the watch to look at both blocked workers");
        _harness.MoveClock();
        var e = Assert.Throws<AggregateException>(() => HangHarness.Bounded(job).GetAwaiter().GetResult());
        Assert.Equal([1, 2], Assert.IsType<DbspHangException>(e.InnerExceptions[0]).Abandoned);
        circuit.Dispose();
        return ops;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private WeakReference[][] StallAJob(HangHarness.Block block, string held)
    {
        var views = new List<IntegratedViewHandle<long>>();
        var circuit = ParallelCircuit.Build(2, b =>
        {
            var (_, s) = b.ZSetInput<long, Z64>("in");
            var (o, view) = b.Integrate(b.Filter(s, x => x >= 0));
            views.Add(view); // the replicas are built in worker order
            b.Output(o, "out");
        });
        object[] handles = held == "inputs"
            ? Enumerable.Range(0, 2).Select(w => (object)circuit.WorkerInput<ZSet<long, Z64>>("in", w)).ToArray()
            : [.. views];
        views.Clear();
        var ops = circuit.Replicas.Select(c => c.Operators.Select(o => new WeakReference(o)).ToArray()).ToArray();
        Assert.All(ops, o => Assert.NotEmpty(o));
        block.Arm(tick: 0, op: -1, worker: 1, StepFaultPoint.InPhaseSync);
        HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(5);
        var job = Task.Run(() => circuit.RunDataParallel((w, sync) =>
        {
            sync.Sync();
            GC.KeepAlive(handles[w]); // the closure holds every worker's port or view
        }));
        block.WaitEntered();
        HangHarness.WaitUntil(() => circuit.Progress[0].State == WorkerState.AtPhaseSync, "worker 0 to wait");
        _harness.MoveClock();
        var e = Assert.Throws<AggregateException>(() => HangHarness.Bounded(job).GetAwaiter().GetResult());
        Assert.IsType<DbspHangException>(e.InnerExceptions[0]);
        circuit.Dispose();
        return ops;
    }

    /// <summary>A data-parallel job's phase sync deadlocks too: worker 1 leaves the job before its sync,
    /// while worker 0 waits in it. The job fails with the dump, and the circuit is poisoned.</summary>
    [Fact]
    public void Deadlock_InAPhaseSync_FailsTheJob()
    {
        using var circuit = ParallelCircuit.Build(2, b => b.Output(b.Input(0, (x, y) => x + y).Stream));
        StepFaults.Hook = (c, _, at) =>
        {
            if (at == StepFaultPoint.InPhaseSync && c.Progress.Worker == 1)
            {
                throw new StepFaults.SkipRest();
            }
        };
        var e = Assert.Throws<AggregateException>(() => HangHarness.Bounded(Task.Run(() => circuit.RunDataParallel((_, sync) => sync.Sync()))).GetAwaiter().GetResult());
        var hang = Assert.IsType<DbspHangException>(e.InnerExceptions[0]);
        Assert.Contains("deadlock", hang.Message, StringComparison.Ordinal);
        Assert.Equal(WorkerState.AtPhaseSync, hang.Workers[0].State);
        Assert.Equal(WorkerState.AtDone, hang.Workers[1].State);
        Assert.Throws<DbspPoisonedException>(circuit.Step);
    }

    /// <summary>A serial step is never failed for a hang (its caller's thread is the one stuck), but its
    /// progress shows where it is: the tick it steps and the operator it is in.</summary>
    [Fact]
    public async Task Serial_ProgressShowsTheBlockedOperator()
    {
        var p = SqlProgram.Compile(FailStopTests.ProgramSql, FailStopTests.Views);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", FailStopTests.TwoInts(), FailStopTests.Versions())], []);
        using var block = new HangHarness.Block();
        var op = p.Circuit.Operators.Count - 2;
        block.Arm(tick: 2, op, worker: 0, StepFaultPoint.BeforeOperator);
        HangWatch.StallTimeoutOverride = TimeSpan.FromSeconds(1);
        var batch = Task.Run(async () => await r.RunBatchAsync());
        block.WaitEntered();
        _harness.MoveClock();

        var at = Assert.Single(r.Progress);
        Assert.Equal(WorkerState.Running, at.State);
        Assert.Equal(op, at.Operator);
        Assert.Equal(3, at.Tick);
        Assert.False(string.IsNullOrEmpty(at.OperatorName));
        Assert.False(batch.IsCompleted);

        block.Release();
        await batch;
        Assert.False(r.Poisoned);
        Assert.Equal(WorkerState.Idle, Assert.Single(r.Progress).State);
        AssertOracle(r);
    }

    /// <summary>The server: a hung batch answers like a failed one, 409 with the dump until POST /recover;
    /// /stats shows each worker's progress.</summary>
    /// <summary>
    /// <c>/stats</c> during a batch does not touch the workers: a parallel output's first row count runs a
    /// data-parallel job, which would overwrite the stepping workers' job. A batch blocked in its first
    /// step (no stall timeout: it is waited for) is inspected while it waits; the outputs are left out,
    /// the progress shows the blocked worker, and once released the batch completes normally.
    /// </summary>
    [Fact]
    public async Task DbspNetEngine_StatsDuringABatch_LeaveTheWorkersAlone()
    {
        var inDir = Path.Combine(_root, "t");
        var outDir = Path.Combine(_root, "by_b");
        Directory.CreateDirectory(inDir);
        Directory.CreateDirectory(outDir);
        using var table = await EngineeredWood.DeltaLake.Table.DeltaTable.CreateAsync(
            new EngineeredWood.IO.Local.LocalTableFileSystem(inDir), DbspNet.Arrow.ArrowSchemaBridge.ToArrow(FailStopTests.TwoInts()),
            cancellationToken: CancellationToken.None);
        var rows = FailStopTests.Versions()[0].Where(x => x.Weight > 0).Select(x => x.Row).ToList();
        await table.WriteAsync(
            new[] { ArrowTestData.Batch(FailStopTests.TwoInts(), rows) }, EngineeredWood.DeltaLake.Table.DeltaWriteMode.Append, CancellationToken.None);

        var engine = new DbspNet.Server.DbspNetEngine(2, CheckpointPolicy.EveryBatch);
        string[] sql = [.. FailStopTests.ProgramSql, "CREATE VIEW by_b AS SELECT b, COUNT(*) AS c FROM t GROUP BY b"];
        await engine.DeployAsync(new DbspNet.Server.ProgramSpec(
            sql, new[] { new DbspNet.Server.InputSpec("t", inDir) }, new[] { new DbspNet.Server.OutputSpec("by_b", outDir) },
            SnapshotDir: Path.Combine(_root, "snap")));
        using var block = new HangHarness.Block();
        try
        {
            var replica = engine.DeployedParallel!.Circuit.Replicas[0];
            block.Arm(tick: 0, replica.Operators.Count - 1, worker: 1, StepFaultPoint.BeforeOperator);
            engine.Resume();
            block.WaitEntered();

            var stats = await HangHarness.Bounded(Task.Run(engine.GetStats));
            Assert.True(stats.BatchRunning);
            Assert.Empty(stats.Outputs);
            Assert.Equal(WorkerState.Running, stats.Progress![1].State);
            Assert.Equal(replica.Operators.Count - 1, stats.Progress[1].Operator);

            block.Release();
            await HangHarness.Bounded(engine.WaitAsync());
            stats = engine.GetStats();
            Assert.False(stats.Poisoned);
            Assert.False(stats.BatchRunning);
            Assert.Contains(stats.Outputs, o => o.View == "by_b" && o.Rows > 0);
        }
        finally
        {
            block.Release();
            engine.DeployedParallel?.Dispose();
        }
    }

    [Fact]
    public async Task DbspNetEngine_Hang_RefusesResume_UntilRecover()
    {
        var inDir = Path.Combine(_root, "t");
        var outDir = Path.Combine(_root, "by_b");
        Directory.CreateDirectory(inDir);
        Directory.CreateDirectory(outDir);
        using var table = await EngineeredWood.DeltaLake.Table.DeltaTable.CreateAsync(
            new EngineeredWood.IO.Local.LocalTableFileSystem(inDir), DbspNet.Arrow.ArrowSchemaBridge.ToArrow(FailStopTests.TwoInts()),
            cancellationToken: CancellationToken.None);
        var inserts = FailStopTests.Versions().Select(v => v.Where(x => x.Weight > 0).Select(x => x.Row).ToList()).ToList();
        async Task Append(int v) => await table.WriteAsync(
            new[] { ArrowTestData.Batch(FailStopTests.TwoInts(), inserts[v]) }, EngineeredWood.DeltaLake.Table.DeltaWriteMode.Append, CancellationToken.None);

        var engine = new DbspNet.Server.DbspNetEngine(2, CheckpointPolicy.EveryBatch);
        // The server compiles only the views bound to an output: one keyed on b, so the step exchanges.
        string[] sql = [.. FailStopTests.ProgramSql, "CREATE VIEW by_b AS SELECT b, COUNT(*) AS c FROM t GROUP BY b"];
        await engine.DeployAsync(new DbspNet.Server.ProgramSpec(
            sql, new[] { new DbspNet.Server.InputSpec("t", inDir) }, new[] { new DbspNet.Server.OutputSpec("by_b", outDir) },
            SnapshotDir: Path.Combine(_root, "snap")));
        try
        {
            await Append(0);
            engine.Resume();
            await engine.WaitAsync();

            // A worker goes back to Idle just after the "done" barrier the step returns through, so the batch can
            // end with one still at AtDone for a moment (x64 CI, 2026-12-19).
            HangHarness.WaitUntil(() => engine.GetStats().Progress!.All(x => x.State == WorkerState.Idle), "the workers to go idle");
            var stats = engine.GetStats();
            Assert.Equal(2, stats.Progress!.Count);
            Assert.All(stats.Progress, x => Assert.Equal(WorkerState.Idle, x.State));

            await Append(1);
            var exchange = FirstExchange(engine.DeployedParallel!.Circuit.Replicas[0]);
            Assert.True(exchange >= 0, "no exchange in the deployed program: " + string.Join(", ", engine.DeployedParallel!.Circuit.Replicas[0].Operators.Select(o => o.GetType().Name)));
            var fired = HangHarness.SkipOnce(stats.TickCount, exchange, worker: 1, StepFaultPoint.InExchange);
            engine.Resume();
            var done = await Record.ExceptionAsync(() => HangHarness.Bounded(engine.WaitAsync()));
            Assert.True(fired(), $"the skip did not fire: tick {stats.TickCount}, exchange {exchange}, now tick {engine.GetStats().TickCount}, {done}");
            Assert.IsType<DbspHangException>(Root(done!));
            Assert.Throws<DbspPoisonedException>(() => engine.Resume());
            stats = engine.GetStats();
            Assert.True(stats.Poisoned);
            Assert.Contains("hung", stats.Fault, StringComparison.Ordinal);

            StepFaults.Hook = null;
            await HangHarness.Bounded(engine.RecoverAsync());
            await Append(3);
            engine.Resume();
            await engine.WaitAsync();
            Assert.False(engine.GetStats().Poisoned);
        }
        finally
        {
            engine.DeployedParallel?.Dispose();
        }
    }
}

/// <summary>
/// The hang tests' controls: a fast watch (a 1 ms slice) and a test clock that stands still until
/// <see cref="MoveClock"/>, then jumps a stall timeout at every look, so the next look sees a stall, and
/// stands still again once a hang is detected. Restores everything on dispose.
/// </summary>
internal sealed class HangHarness : IDisposable
{
    private long _time;
    private volatile bool _moving;

    public HangHarness()
    {
        HangWatch.SliceMs = 1;
        HangWatch.Now = () => _moving ? Interlocked.Add(ref _time, (long)((HangWatch.StallTimeout?.TotalSeconds ?? 1) * Stopwatch.Frequency)) : Volatile.Read(ref _time);

        // The clock stops at the first hang: the recovery's steps (a first step's JIT) must not look stalled.
        HangWatch.Detected = _ => _moving = false;
    }

    /// <summary>Start the clock: from now each look of the watch is a stall timeout after the last.</summary>
    public void MoveClock() => _moving = true;

    /// <summary>Stop the clock (a hang after the first one does not stop it).</summary>
    public void StopClock() => _moving = false;

    public void Dispose()
    {
        StepFaults.Hook = null;
        HangWatch.SliceMs = 100;
        HangWatch.Now = Stopwatch.GetTimestamp;
        HangWatch.StallTimeoutOverride = null;
        HangWatch.Detected = null;
        HangWatch.Dumping = null;
        HangWatch.Aggregating = null;
        HangWatch.BetweenPasses = null;
    }

    /// <summary>Throw <see cref="StepFaults.SkipRest"/> once, at <paramref name="point"/> of operator
    /// <paramref name="op"/>, in the step that starts at <paramref name="tick"/>, on worker
    /// <paramref name="worker"/>: it leaves its step, its peers wait. Returns whether it fired.</summary>
    public static Func<bool> SkipOnce(long tick, int op, int worker, StepFaultPoint point)
    {
        var fired = 0;
        StepFaults.Hook = (c, i, at) =>
        {
            if (at == point && c.TickCount == tick && i == op && c.Progress.Worker == worker
                && Interlocked.Exchange(ref fired, 1) == 0)
            {
                throw new StepFaults.SkipRest();
            }
        };
        return () => Volatile.Read(ref fired) == 1;
    }

    /// <summary>Spin (yielding) until <paramref name="condition"/> holds. The bound is only how long a
    /// broken run takes to fail: a passing run returns as soon as the condition is true.</summary>
    public static void WaitUntil(Func<bool> condition, string what) =>
        Assert.True(SpinWait.SpinUntil(condition, TimeSpan.FromMinutes(2)), "timed out waiting for " + what);

    /// <summary>Fail rather than hang when detection is broken: a passing run is done long before.</summary>
    public static async Task Bounded(Task task) => await task.WaitAsync(TimeSpan.FromMinutes(2));

    public static async Task<T> Bounded<T>(Task<T> task) => await task.WaitAsync(TimeSpan.FromMinutes(2));

    /// <summary>Wait until each of <paramref name="workers"/> waits at a rendezvous (an exchange, or "done")
    /// that its peers have not completed: it will not move again until they do. Move the test clock only when
    /// every peer of a stuck worker is here, or a peer still working (a first step's JIT) looks stalled too.
    /// This reads the live wait, not <see cref="ParallelCircuit.Progress"/>: a peer released from an earlier
    /// exchange shows AtExchange there until its thread runs again, and then looks stalled (#127).</summary>
    public static void WaitForPeers(ParallelCircuit circuit, IEnumerable<int> workers, string what)
    {
        var peers = workers.Select(w => circuit.Replicas[w].Progress).ToArray();
        WaitUntil(() => peers.All(p => p.LiveWait() is { State: WorkerState.AtExchange or WorkerState.AtDone }), what);
    }

    /// <summary>Collect until <paramref name="done"/> (a few rounds at most).</summary>
    public static void Collect(Func<bool> done)
    {
        for (var i = 0; i < 5 && !done(); i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }
    }

    /// <summary>A worker blocked at a fault point until released: a stall. The hook it installs holds
    /// no circuit (it matches by worker index), so a blocked replica is held only by its own thread.</summary>
    public sealed class Block : IDisposable
    {
        private readonly ManualResetEventSlim _entered = new();
        private readonly ManualResetEventSlim _release = new();

        public void Arm(long tick, int op, int worker, StepFaultPoint point)
        {
            var fired = 0;
            var entered = _entered;
            var release = _release;
            var previous = StepFaults.Hook; // another block's: both hold
            StepFaults.Hook = (c, i, at) =>
            {
                previous?.Invoke(c, i, at);
                if (at == point && c.TickCount == tick && i == op && c.Progress.Worker == worker
                    && Interlocked.Exchange(ref fired, 1) == 0)
                {
                    entered.Set();
                    release.Wait();
                }
            };
        }

        public void WaitEntered() =>
            Assert.True(_entered.Wait(TimeSpan.FromMinutes(2)), "the blocked worker never reached its fault point");

        public void Release() => _release.Set();

        public void Dispose()
        {
            _release.Set();
            StepFaults.Hook = null;
        }
    }
}
