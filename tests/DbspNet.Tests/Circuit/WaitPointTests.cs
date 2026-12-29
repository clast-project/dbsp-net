// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Reflection;
using DbspNet.Core.Circuit;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Tests.Connectors;

namespace DbspNet.Tests.Circuit;

/// <summary>
/// Waits that no barrier of this circuit ends (<see cref="WaitPoint"/>, docs/design-distributed.md D5 and D10), and a circuit
/// aborted from outside. No exchange waits that way yet, so an operator that waits at a gate the test opens stands for one.
/// </summary>
[Collection(nameof(FailStopTests))]
public sealed class WaitPointTests : IDisposable
{
    private readonly HangHarness _harness = new();

    public void Dispose() => _harness.Dispose();

    /// <summary>Opened by the test, once.</summary>
    private sealed class Gate(bool outside, bool ignoresAbort = false) : WaitPoint
    {
        private readonly TaskCompletionSource _open = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private volatile bool _outside = outside;

        internal int Arrivals;

        internal override long Phase => _open.Task.IsCompleted ? 1 : 0;

        internal override bool EndsFromOutside => _outside;

        internal void Open() => _open.SetResult();

        internal void NothingOutside() => _outside = false;

        internal override void Wait(CancellationToken abort) => Wait(Timeout.Infinite, abort);

        internal override bool Wait(int milliseconds, CancellationToken abort)
        {
            Interlocked.Increment(ref Arrivals);
            return _open.Task.Wait(milliseconds, ignoresAbort ? CancellationToken.None : abort);
        }
    }

    /// <summary>Waits at its worker's gate, as an exchange port does; a worker without one does not.</summary>
    private sealed class GateOp(Gate? gate, CancellationToken abort) : IOperator
    {
        public void Step()
        {
            if (gate is null)
            {
                return;
            }

            var progress = WorkerProgress.Current;
            progress?.EnterWait(WorkerState.AtExchange, gate);
            try
            {
                PressureRelief.WaitRelieving(gate, PressureRelief.Current, abort, progress);
            }
            finally
            {
                progress?.ExitWait();
            }
        }
    }

    // The abort an exchange port is given.
    private static CancellationToken AbortOf(CircuitBuilder b) =>
        ((ParallelBuildContext)typeof(CircuitBuilder).GetField("_parallel", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b)!).Abort;

    private static ParallelCircuit Build(ExecutionShape shape, params Gate?[] gates)
    {
        var next = 0;
        return ParallelCircuit.Build(shape, b => b.AddRawOperator(new GateOp(gates[next++], AbortOf(b))));
    }

    private static Task<TickDone> Tick(ParallelCircuit pc) =>
        Task.Run(() => pc.RunTick(new TickGo(pc.TickCount + 1, pc.LogicalTime, default)));

    private static void WaitForLooks()
    {
        var from = Interlocked.Read(ref HangWatch.Looks);
        HangHarness.WaitUntil(() => Interlocked.Read(ref HangWatch.Looks) >= from + 5, "the hang watch to look");
    }

    private static bool Waits(ParallelCircuit pc, int local) => pc.Replicas[local].Progress.LiveWait() is { State: WorkerState.AtExchange };

    [Fact]
    public void ABarrierWait_IsOneRendezvousHoweverOftenItsSliceRunsOut_AndHeedsTheAbort()
    {
        using var barrier = new Barrier(2);
        var wait = new BarrierWait(barrier);
        Assert.False(wait.EndsFromOutside);
        Assert.False(wait.Wait(1, CancellationToken.None));
        Assert.False(wait.Wait(1, CancellationToken.None));
        Assert.Equal(0, wait.Phase);
        Assert.Equal(2, barrier.ParticipantsRemaining);

        using var abort = new CancellationTokenSource();
        abort.Cancel();
        Assert.Throws<OperationCanceledException>(() => wait.Wait(abort.Token));
        Assert.Throws<OperationCanceledException>(() => wait.Wait(1, abort.Token));

        var peer = new Thread(() => barrier.SignalAndWait()) { IsBackground = true };
        peer.Start();
        Assert.True(wait.Wait(60_000, CancellationToken.None));
        Assert.Equal(1, wait.Phase);
        peer.Join();
    }

    [Fact]
    public void DeadlockRule_LeavesAWaitThatEndsFromOutsideAlone()
    {
        var workers = Enumerable.Range(0, 3)
            .Select(w => new WorkerProgress(RootCircuit.Build(_ => { }), new WorkerIdentity(w, w))).ToArray();
        var last = new Gate(outside: true);
        workers[0].EnterWait(WorkerState.AtExchange, new Gate(outside: false));
        workers[1].EnterWait(WorkerState.AtDone, new Gate(outside: false));
        workers[2].EnterWait(WorkerState.AtExchange, last);
        Assert.Null(HangWatch.Deadlock(workers));

        // Everything it waited for outside has come: what is left is the workers' own affair.
        last.NothingOutside();
        Assert.NotNull(HangWatch.Deadlock(workers));

        last.Open();
        Assert.Null(HangWatch.Deadlock(workers));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AWaitThatEndsDuringItsRelief_IsNotRecordedAsLiveAgain(bool ends)
    {
        var workers = Enumerable.Range(0, 2)
            .Select(w => new WorkerProgress(RootCircuit.Build(_ => { }), new WorkerIdentity(w, w))).ToArray();
        var gate = new Gate(outside: false);
        workers[0].EnterWait(WorkerState.AtExchange, gate);
        workers[1].EnterWait(WorkerState.AtDone, new Gate(outside: false));
        StepFaults.Hook = (_, _, at) =>
        {
            if (ends && at == StepFaultPoint.InRelief)
            {
                gate.Open();
            }
        };
        Assert.True(workers[0].Relieve(new PressureRelief(), gate));
        Assert.Equal(ends, workers[0].LiveWait() is null);
        Assert.Equal(ends, HangWatch.Deadlock(workers) is null);
    }

    [Fact]
    public async Task WorkersWaitingAtDifferentPlacesForTheOutside_AreNoDeadlock()
    {
        var gates = new[] { new Gate(outside: true), new Gate(outside: true) };
        using var pc = Build(ExecutionShape.Partial(4, 1, 2), gates);
        var tick = Tick(pc);
        HangHarness.WaitUntil(() => Waits(pc, 0) && Waits(pc, 1), "both workers to wait");
        WaitForLooks();
        gates[0].Open();
        HangHarness.WaitUntil(() => pc.Progress[0].State == WorkerState.AtDone, "worker 1 to finish");
        WaitForLooks();
        gates[1].Open();
        Assert.Equal(1, (await HangHarness.Bounded(tick)).Tick);
        Assert.Null(pc.Fault);
    }

    [Fact]
    public async Task WorkersWaitingAtDifferentPlacesForEachOther_AreADeadlock()
    {
        using var pc = Build(ExecutionShape.Partial(4, 1, 2), new Gate(outside: false), new Gate(outside: false));
        var e = await Assert.ThrowsAsync<AggregateException>(() => HangHarness.Bounded(Tick(pc)));
        Assert.IsType<DbspHangException>(e.InnerException);
    }

    [Fact]
    public async Task OneWorkerOfALargerCircuit_IsWatchedLikeAnyOther()
    {
        var gate = new Gate(outside: true);
        using var pc = Build(ExecutionShape.Partial(4, 2), gate);
        var tick = Tick(pc);
        HangHarness.WaitUntil(() => Waits(pc, 0), "the worker to wait");
        var at = Assert.Single(pc.Progress);
        Assert.Equal((2, WorkerState.AtExchange), (at.Worker, at.State));
        WaitForLooks();
        gate.Open();
        Assert.Equal(1, (await HangHarness.Bounded(tick)).Tick);

        // And it can be aborted.
        using var alone = Build(ExecutionShape.Partial(4, 2), new Gate(outside: true));
        var hung = Tick(alone);
        HangHarness.WaitUntil(() => Waits(alone, 0), "the worker to wait");
        alone.Abort(new InvalidOperationException("elsewhere"));
        await Assert.ThrowsAsync<AggregateException>(() => HangHarness.Bounded(hung));
    }

    [Fact]
    public async Task AWaitForTheOutside_RelievesPressureBetweenSlices()
    {
        var relieved = 0;
        StepFaults.Hook = (_, _, at) =>
        {
            if (at == StepFaultPoint.InRelief)
            {
                Interlocked.Increment(ref relieved);
            }
        };
        using var level = MemoryPressure.Use(PressureLevel.High);
        var gate = new Gate(outside: true);
        using var pc = Build(ExecutionShape.Partial(4, 2), gate);
        var tick = Tick(pc);
        HangHarness.WaitUntil(() => Volatile.Read(ref relieved) >= 2, "two rounds of relief");
        gate.Open();
        await HangHarness.Bounded(tick);
        Assert.True(gate.Arrivals >= 3, "each slice is a wait of its own at the same gate");
    }

    [Fact]
    public async Task AnAbortFromOutside_ReleasesTheWorkers_AndIsTheFault()
    {
        using var pc = Build(ExecutionShape.Partial(4, 0, 3), new Gate(outside: true), new Gate(outside: true));
        var tick = Tick(pc);
        HangHarness.WaitUntil(() => Waits(pc, 0) && Waits(pc, 1), "both workers to wait");
        var reason = new InvalidOperationException("process 1 failed");
        pc.Abort(reason);
        pc.Abort(new InvalidOperationException("process 2 failed"));
        var e = await Assert.ThrowsAsync<AggregateException>(() => HangHarness.Bounded(tick));
        Assert.Same(reason, Assert.Single(e.InnerExceptions));
        Assert.Throws<DbspPoisonedException>(() => pc.RunTick(new TickGo(2, 0, default)));
    }

    [Fact]
    public void AnAbortBetweenTicks_PoisonsTheCircuit()
    {
        using var pc = Build(ExecutionShape.SingleProcess(2), null, null);
        pc.Step();
        var reason = new InvalidOperationException("elsewhere");
        pc.Abort(reason);
        Assert.Same(reason, pc.Fault);
        Assert.Throws<DbspPoisonedException>(pc.Step);
        Assert.Throws<DbspPoisonedException>(() => pc.Replicas);
        Assert.Equal(1, pc.TickCount);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void AnAbortDuringATickEveryWorkerFinishes_IsNotReportedDone(int workers)
    {
        var reason = new InvalidOperationException("elsewhere");
        ParallelCircuit? pc = null;
        pc = ParallelCircuit.Build(workers, b =>
        {
            var (_, s) = b.Input(0, (x, y) => x + y, "in");
            b.Output(b.Apply(s, x =>
            {
                pc?.Abort(reason);
                return x;
            }), "out");
        });
        using var _ = pc;
        var e = Assert.Throws<AggregateException>(pc.Step);
        Assert.Same(reason, Assert.Single(e.InnerExceptions));
        Assert.Same(reason, pc.Fault);
        Assert.Throws<DbspPoisonedException>(pc.Step);
    }

    [Fact]
    public void AnAbortWhileTheBoundaryIsFolded_IsNotReportedDone()
    {
        var reason = new InvalidOperationException("elsewhere");
        ParallelCircuit? pc = null;
        pc = ParallelCircuit.Build(2, b => b.JoinGlobalSum(() =>
        {
            pc?.Abort(reason);
            return 1;
        }));
        using var _ = pc;
        var e = Assert.Throws<AggregateException>(() => pc.RunTick(new TickGo(1, 0, default)));
        Assert.Same(reason, Assert.Single(e.InnerExceptions));
        Assert.Same(reason, pc.Fault);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void AnAbortDuringAJobThatNeverWaits_FailsTheJob(int workers)
    {
        using var pc = ParallelCircuit.Build(workers, _ => { });
        var reason = new InvalidOperationException("elsewhere");
        var e = Assert.Throws<AggregateException>(() => pc.RunDataParallel((_, _) => pc.Abort(reason)));
        Assert.Same(reason, Assert.Single(e.InnerExceptions));
        Assert.Same(reason, pc.Fault);
        Assert.Throws<DbspPoisonedException>(() => pc.RunDataParallel((_, _) => { }));

        // A worker's own fault comes first here too.
        using var faulty = ParallelCircuit.Build(workers, _ => { });
        var own = Assert.ThrowsAny<Exception>(() => faulty.RunDataParallel((w, _) =>
        {
            faulty.Abort(reason);
            if (w == 0)
            {
                throw new FormatException("its own");
            }
        }));
        Assert.IsType<FormatException>(own is AggregateException all ? Assert.Single(all.InnerExceptions) : own);
    }

    [Fact]
    public async Task AWorkersOwnFault_IsReportedRatherThanTheAbort()
    {
        using var pc = Build(ExecutionShape.Partial(4, 0, 1), new Gate(outside: true), null);
        StepFaults.Hook = (c, _, at) =>
        {
            if (at == StepFaultPoint.BeforeOperator && c.Progress.Worker == 1)
            {
                pc.Abort(new InvalidOperationException("elsewhere"));
                throw new FormatException("its own");
            }
        };
        var e = await Assert.ThrowsAsync<AggregateException>(() => HangHarness.Bounded(Tick(pc)));
        Assert.IsType<FormatException>(Assert.Single(e.InnerExceptions));
    }

    [Fact]
    public async Task WorkersOnTheirWayOutOfAnAbort_AreNoDeadlock()
    {
        // Worker 1 has finished and worker 0 has not left its wait yet: without the abort, a deadlock.
        var slow = new Gate(outside: true, ignoresAbort: true);
        using var pc = Build(ExecutionShape.Partial(4, 0, 1), slow, null);
        var tick = Tick(pc);
        HangHarness.WaitUntil(() => Waits(pc, 0) && pc.Progress[1].State == WorkerState.AtDone, "one to wait, one to finish");
        var reason = new InvalidOperationException("elsewhere");
        pc.Abort(reason);
        slow.NothingOutside();
        WaitForLooks();
        slow.Open();
        var e = await Assert.ThrowsAsync<AggregateException>(() => HangHarness.Bounded(tick));
        Assert.Same(reason, Assert.Single(e.InnerExceptions));
    }

    [Fact]
    public async Task AnAbortBetweenTheDeadlockRulesPasses_IsNoDeadlock()
    {
        // Worker 0 waits and worker 1 has finished: a deadlock, but for the abort that comes while the rule looks. The
        // gate ignores it, as a released worker whose thread has not run yet still looks like it waits.
        var slow = new Gate(outside: false, ignoresAbort: true);
        using var pc = Build(ExecutionShape.Partial(4, 0, 1), slow, null);
        var reason = new InvalidOperationException("elsewhere");
        var aborted = 0;
        HangWatch.BetweenPasses = () =>
        {
            pc.Abort(reason);
            Interlocked.Increment(ref aborted);
        };
        var tick = Tick(pc);
        HangHarness.WaitUntil(() => Volatile.Read(ref aborted) > 0, "the rule to look");
        WaitForLooks();
        slow.Open();
        var e = await Assert.ThrowsAsync<AggregateException>(() => HangHarness.Bounded(tick));
        Assert.Same(reason, Assert.Single(e.InnerExceptions));
    }

    [Fact]
    public void TwoDisposesAtOnce_CleanUpOnce()
    {
        CancellationToken abort = default;
        var pc = ParallelCircuit.Build(ExecutionShape.SingleProcess(2), b => abort = AbortOf(b));
        var failures = new System.Collections.Concurrent.ConcurrentQueue<Exception>();
        var disposers = Enumerable.Range(0, 2).Select(_ => new Thread(() =>
        {
            try
            {
                pc.Dispose();
            }
            catch (Exception e)
            {
                failures.Enqueue(e);
            }
        })
        { IsBackground = true }).ToArray();

        // The abort's callbacks run under the lock that a dispose claims the circuit with, so both disposers are in
        // Dispose, and neither has claimed it, when the callback returns.
        using var registration = abort.Register(() =>
        {
            foreach (var d in disposers)
            {
                d.Start();
            }

            HangHarness.WaitUntil(
                () => disposers.All(d => (d.ThreadState & ThreadState.WaitSleepJoin) != 0), "both to wait for the lock");
        });
        pc.Abort(new InvalidOperationException("elsewhere"));
        Assert.All(disposers, d => Assert.True(d.Join(TimeSpan.FromMinutes(2)), "a dispose hung"));
        Assert.Empty(failures);
    }

    [Fact]
    public void AnAbortAfterDispose_DoesNothing()
    {
        var pc = Build(ExecutionShape.SingleProcess(2), null, null);
        pc.Dispose();
        pc.Abort(new InvalidOperationException("late"));
        Assert.Null(pc.Fault);
    }
}
