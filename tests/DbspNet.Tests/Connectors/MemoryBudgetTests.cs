// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.IO;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using static DbspNet.Tests.Connectors.FailStopTests;

// The tests inject the runtime's own out-of-memory, which only the runtime normally throws.
#pragma warning disable CA2201

namespace DbspNet.Tests.Connectors;

/// <summary>
/// The memory budget error (docs/design-memory-limits.md, D1, D3, D4): an out-of-memory caught in a step
/// (serial, and a parallel worker), a checkpoint or a restore becomes a <see cref="DbspMemoryBudgetException"/>
/// carrying the original and a report naming the operator in flight and the largest operators; it poisons
/// like any step fault, and the runner recovers to the oracle. The out-of-memory is injected: a step's
/// through <see cref="StepFaults"/> (process-wide, hence the fail-stop collection), a checkpoint's or
/// restore's through the store's file system. A real one under a heap limit is the crash-child matrix's
/// (D8, a later PR).
/// </summary>
[Collection(nameof(FailStopTests))]
public sealed class MemoryBudgetTests : IDisposable
{
    public void Dispose()
    {
        StepFaults.Hook = null;
        MemoryBudget.Raised = null;
    }

    /// <summary>Throw an out-of-memory once, before operator <paramref name="op"/> (from the end when
    /// negative) of the step that starts at <paramref name="tick"/>, on a circuit <paramref name="only"/>
    /// accepts.</summary>
    private static Func<bool> OomOnce(long tick, int op, Func<RootCircuit, bool> only, bool insufficient = false)
    {
        var fired = 0;
        StepFaults.Hook = (c, i, at) =>
        {
            var target = op >= 0 ? op : c.Operators.Count + op;
            if (at == StepFaultPoint.BeforeOperator && c.TickCount == tick && i == target && only(c)
                && Interlocked.Exchange(ref fired, 1) == 0)
            {
                throw insufficient
                    ? new InsufficientMemoryException("injected: insufficient memory")
                    : new OutOfMemoryException("injected: out of memory");
            }
        };
        return () => Volatile.Read(ref fired) == 1;
    }

    private static Dictionary<string, ZSet<StructuralRow, Z64>> Oracle(int through = int.MaxValue)
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        foreach (var v in Versions().Take(through))
        {
            p.Inputs["t"].Push(v);
            p.Step();
        }

        return Views.ToDictionary(v => v, v => p.Outputs[v].CurrentView, StringComparer.Ordinal);
    }

    private static void AssertOracle(Func<string, ZSet<StructuralRow, Z64>> view, int through = int.MaxValue)
    {
        foreach (var (name, expected) in Oracle(through))
        {
            Assert.True(expected.Equals(view(name)), $"{name}:\n  got    {Show(view(name))}\n  oracle {Show(expected)}");
        }
    }

    /// <summary>
    /// Serial step: the out-of-memory (or a block load's <see cref="InsufficientMemoryException"/>) becomes
    /// the budget error with the original inside. The report names the operator in flight and the tick, the
    /// largest operators by resident bytes, the heap and the pressure history, and the recovery advice (D6).
    /// The circuit and the runner are poisoned with it, every refusal carries it, and recovery reaches the oracle.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SerialStep_OutOfMemory_IsTheBudgetError_Poisons_ThenRecovers(bool insufficient)
    {
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(2));
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        await r.RunBatchAsync();
        versions.AddRange(Versions().Skip(2));

        var target = p.Circuit.Operators.Count - 2;
        var fired = OomOnce(tick: 3, op: target, only: c => ReferenceEquals(c, p.Circuit), insufficient);
        var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RunBatchAsync());
        Assert.True(fired());
        Assert.Equal(MemoryBudgetPhase.Step, e.Phase);
        Assert.IsType(insufficient ? typeof(InsufficientMemoryException) : typeof(OutOfMemoryException), e.InnerException);

        // Where it was: one worker, in the operator the fault was injected before, stepping tick 4.
        var w = Assert.Single(e.Workers);
        Assert.Equal(target, w.Operator);
        Assert.Equal(4, w.Tick);
        Assert.Contains($"out of memory in operator {target} ", e.Message, StringComparison.Ordinal);

        // The largest operators, largest first, with their entries; the heap and pressure; the advice.
        Assert.NotEmpty(e.TopOperators);
        Assert.True(e.TopOperators.Count <= 5);
        Assert.Equal(e.TopOperators.OrderByDescending(o => o.ResidentBytes).Select(o => o.Index), e.TopOperators.Select(o => o.Index));
        // Held somewhere: under forced spilling (the nightly bounded-memory lanes) every block may be spilled (#88).
        Assert.Contains(e.TopOperators, o => o.Entries > 0 && o.ResidentBytes + o.SpilledBytes > 0);
        Assert.Contains("Largest operators by resident bytes", e.Message, StringComparison.Ordinal);
        Assert.Contains("Heap at the last collection:", e.Message, StringComparison.Ordinal);
        Assert.Contains("Memory pressure: limit", e.Message, StringComparison.Ordinal);
        Assert.Contains("will likely fail the same way", e.Message, StringComparison.Ordinal);
        Assert.Contains("process restart is the safe recovery", e.Message, StringComparison.Ordinal);

        // It poisons as any step fault does.
        Assert.Same(e, r.Fault);
        Assert.Same(e, p.Circuit.Fault);
        var refused = await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.RunBatchAsync());
        Assert.Same(e, refused.InnerException);
        Assert.Contains("will likely fail the same way", refused.Message, StringComparison.Ordinal);
        await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.CheckpointAsync());
        Assert.Throws<DbspPoisonedException>(() => p.Step());

        StepFaults.Hook = null;
        Assert.Equal(2, await r.RecoverAsync());
        await r.RunBatchAsync();
        AssertOracle(v => r.Program!.Outputs[v].CurrentView);
    }

    /// <summary>
    /// Parallel step, W=1 inline and W=2 on worker threads: one budget error for the step (not an
    /// aggregate), with every worker's position. The failing worker's is captured in its own catch, before
    /// the "done" barrier resets it; a peer is finished or was stopped by the abort.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task ParallelStep_OutOfMemory_IsOneBudgetError_WithEveryWorker_ThenRecovers(int workers)
    {
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(2));
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out var p, ArrowSqlSnapshotCodecs.Instance));
        var r = await ProgramRunner.CreateAsync(p!, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        try
        {
            await r.RunBatchAsync();
            versions.AddRange(Versions().Skip(2));
            var victim = p!.Circuit.Replicas[workers - 1];
            var target = victim.Operators.Count - 2;
            var fired = OomOnce(tick: 3, op: target, only: c => ReferenceEquals(c, victim));
            var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RunBatchAsync());
            Assert.True(fired());
            Assert.Equal(MemoryBudgetPhase.Step, e.Phase);
            Assert.IsType<OutOfMemoryException>(e.InnerException);
            Assert.Equal(workers, e.Workers.Count);
            Assert.Equal(target, e.Workers[workers - 1].Operator);
            Assert.Equal(4, e.Workers[workers - 1].Tick);
            Assert.Contains($"worker {workers - 1}: tick 4, out of memory in operator {target} ", e.Message, StringComparison.Ordinal);
            Assert.NotEmpty(e.TopOperators);
            if (workers > 1)
            {
                Assert.Contains("summed over the workers", e.Message, StringComparison.Ordinal);
            }

            Assert.Same(e, r.Fault);
            Assert.Same(e, p.Circuit.Fault);
            Assert.Throws<DbspPoisonedException>(() => p.Step());

            StepFaults.Hook = null;
            await r.RecoverAsync();
            await r.RunBatchAsync();
            AssertOracle(v => r.ParallelProgram!.Outputs[v].CurrentView);
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// D4: before the report is built, a failed step's stream values are dropped, so its deltas are no
    /// longer rooted through <c>Stream.Current</c>. A step that fails otherwise keeps them (control).
    /// </summary>
    [Fact]
    public void FailedStep_OutOfMemory_DropsTheStepsStreamValues()
    {
        static int Live(RootCircuit c)
        {
            var plan = (System.Collections.IList[]?)typeof(RootCircuit)
                .GetField("_release", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(c);
            Assert.NotNull(plan);
            var live = 0;
            foreach (var streams in plan!)
            {
                foreach (var s in streams)
                {
                    if (s.GetType().GetField("Current", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(s) is not null)
                    {
                        live++;
                    }
                }
            }

            return live;
        }

        RootCircuit Fail(bool oom)
        {
            var p = SqlProgram.Compile(ProgramSql, Views);
            p.Inputs["t"].Push(Versions()[0]);
            p.Step(); // the first tick builds the release plan
            p.Inputs["t"].Push(Versions()[1]);
            var last = p.Circuit.Operators.Count - 1;
            StepFaults.Hook = (c, i, at) =>
            {
                if (i == last && at == StepFaultPoint.BeforeOperator)
                {
                    throw oom ? new OutOfMemoryException("injected") : new InjectedFault("injected");
                }
            };
            Assert.ThrowsAny<Exception>(() => p.Step());
            StepFaults.Hook = null;
            return p.Circuit;
        }

        Assert.True(Live(Fail(oom: false)) > 0, "control: a failed step's last operator's inputs should still be held");
        Assert.Equal(0, Live(Fail(oom: true)));
    }

    /// <summary>
    /// D3: out of memory during a checkpoint (here, an operator's save) is the budget error and poisons the
    /// program and the runner, serial and parallel. The report names the operator being saved. The runner
    /// recovers from the previous checkpoint to the oracle. An IOException at the same place stays
    /// retryable: nothing is poisoned, and the next commit succeeds.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task Checkpoint_OutOfMemory_Poisons_IOException_StaysRetryable(int workers)
    {
        var fs = new FaultingFileSystem(new InMemoryTableFileSystem());
        var store = new SnapshotCheckpointStore(fs);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(1));
        CompiledProgram? serial = null;
        ParallelCompiledProgram? parallel = null;
        ProgramRunner r;
        if (workers == 0)
        {
            serial = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
            r = await ProgramRunner.CreateAsync(serial, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out parallel, ArrowSqlSnapshotCodecs.Instance));
            r = await ProgramRunner.CreateAsync(parallel!, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        }

        try
        {
            await r.RunBatchAsync();

            // An IOException in an operator's save: the checkpoint fails, nothing is poisoned, a retry commits.
            versions.Add(Versions()[1]);
            fs.FailWrite = _ => new IOException("No space left on device (injected)", 28);
            await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
            Assert.False(r.Poisoned);
            fs.FailWrite = null;
            await r.CheckpointAsync();

            // An out-of-memory there: the budget error, and everything is poisoned.
            versions.Add(Versions()[2]);
            fs.FailWrite = _ => new OutOfMemoryException("injected: out of memory in a save");
            var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RunBatchAsync());
            Assert.Equal(MemoryBudgetPhase.Checkpoint, e.Phase);
            Assert.IsType<OutOfMemoryException>(e.InnerException);
            Assert.Contains(e.Workers, w => w.Operator >= 0 && w.OperatorName is not null);
            Assert.Contains("Memory budget exceeded during a checkpoint", e.Message, StringComparison.Ordinal);
            Assert.Contains("saving operator ", e.Message, StringComparison.Ordinal);
            Assert.Same(e, r.Fault);
            Assert.Same(e, serial?.Circuit.Fault ?? parallel!.Circuit.Fault);
            await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.CheckpointAsync());
            await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.RunBatchAsync());

            fs.FailWrite = null;
            Assert.Equal(2, await r.RecoverAsync());
            versions.Add(Versions()[3]);
            await r.RunBatchAsync();
            AssertOracle(v => (r.Program?.Outputs[v].CurrentView ?? r.ParallelProgram!.Outputs[v].CurrentView));
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// Out of memory during a restore (an operator's load) is the budget error with the restore's phase; the
    /// runner is poisoned, and a recovery once memory is there again reaches the oracle.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task Restore_OutOfMemory_IsTheBudgetError_Poisons_ThenRecovers(int workers)
    {
        var fs = new FaultingFileSystem(new InMemoryTableFileSystem());
        var store = new SnapshotCheckpointStore(fs);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(2));

        async Task<ProgramRunner> Runner()
        {
            if (workers == 0)
            {
                var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
                return await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
            }

            Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out var pp, ArrowSqlSnapshotCodecs.Instance));
            return await ProgramRunner.CreateAsync(pp!, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        }

        var first = await Runner();
        await first.RunBatchAsync();
        first.ParallelProgram?.Dispose();

        var r = await Runner();
        try
        {
            fs.FailRead = _ => new OutOfMemoryException("injected: out of memory in a load");
            var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RestoreAsync());
            Assert.Equal(MemoryBudgetPhase.Restore, e.Phase);
            Assert.IsType<OutOfMemoryException>(e.InnerException);
            Assert.Contains("Memory budget exceeded during a restore", e.Message, StringComparison.Ordinal);
            Assert.Contains("loading operator ", e.Message, StringComparison.Ordinal);
            Assert.True(r.Poisoned);
            Assert.Same(e, r.Fault);
            await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.RunBatchAsync());

            fs.FailRead = null;
            Assert.Equal(2, await r.RecoverAsync());
            versions.AddRange(Versions().Skip(2));
            await r.RunBatchAsync();
            AssertOracle(v => (r.Program?.Outputs[v].CurrentView ?? r.ParallelProgram!.Outputs[v].CurrentView));
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// A hang wins over an out-of-memory in the same failure (a hung step's aggregate also holds its other
    /// workers' faults): no out-of-memory is found in it, at any depth, so the runner does not map it. An
    /// IOException beside an out-of-memory is no such tree (control).
    /// </summary>
    [Fact]
    public void FindOutOfMemory_AHangAnywhereInTheTreeWins()
    {
        var oom = new OutOfMemoryException("injected");
        var hang = new DbspHangException("injected hang");
        Assert.Null(MemoryBudget.FindOutOfMemory(new AggregateException(hang, oom)));
        Assert.Null(MemoryBudget.FindOutOfMemory(new AggregateException(oom, hang)));
        Assert.Null(MemoryBudget.FindOutOfMemory(new AggregateException(new AggregateException(oom), new InvalidOperationException("x", hang))));
        Assert.Same(oom, MemoryBudget.FindOutOfMemory(new AggregateException(new IOException("disk"), oom)));
        Assert.Same(oom, MemoryBudget.FindOutOfMemory(new InvalidOperationException("x", new AggregateException(oom))));
    }

    /// <summary>
    /// After a hang (a worker may be abandoned and still running) a parallel circuit builds no report for an
    /// out-of-memory: it does not touch the replicas, and is poisoned with what it was given.
    /// </summary>
    [Fact]
    public void ParallelBudgetExceeded_AfterAHang_BuildsNoReport()
    {
        Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, 2, out var p));
        try
        {
            p!.Inputs["t"].Push(Versions()[0]);
            p.Step();
            typeof(ParallelCircuit).GetField("_hang", BindingFlags.Instance | BindingFlags.NonPublic)!
                .SetValue(p.Circuit, new DbspHangException("injected hang"));
            var reports = 0;
            MemoryBudget.Raised = _ => Interlocked.Increment(ref reports);
            var oom = new OutOfMemoryException("injected");
            Assert.Null(p.Circuit.BudgetExceeded(MemoryBudgetPhase.Step, oom));
            Assert.Equal(0, reports);
            Assert.Same(oom, p.Circuit.Fault);
        }
        finally
        {
            p?.Dispose();
        }
    }

    /// <summary>
    /// The report is best effort: if building it throws anything at all (here the hook, standing in for a
    /// bad operator label or estimate), the step is still poisoned with the original out-of-memory, serial
    /// and parallel at W=1 and W=2.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void Step_ReportThrowsSomethingElse_StillPoisonsWithTheOriginal(int workers)
    {
        CompiledProgram? serial = null;
        ParallelCompiledProgram? parallel = null;
        if (workers == 0)
        {
            serial = SqlProgram.Compile(ProgramSql, Views);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out parallel));
        }

        try
        {
            Action<IReadOnlyList<(object?[] Row, long Weight)>> push = serial is not null
                ? v => serial.Inputs["t"].Push(v)
                : v => parallel!.Inputs["t"].Push(v);
            Action step = serial is not null ? serial.Step : parallel!.Step;
            Func<Exception?> fault = serial is not null ? () => serial.Circuit.Fault : () => parallel!.Circuit.Fault;
            push(Versions()[0]);
            step();
            OomOnce(tick: 1, op: -2, only: _ => true);
            MemoryBudget.Raised = _ => throw new InvalidOperationException("injected: the report failed");
            push(Versions()[1]);
            var e = Assert.Throws<OutOfMemoryException>(step);
            Assert.Equal("injected: out of memory", e.Message);
            Assert.Same(e, fault());
            Assert.Throws<DbspPoisonedException>(step);
        }
        finally
        {
            parallel?.Dispose();
        }
    }

    /// <summary>
    /// An out-of-memory the circuit could not map (here its report failed to allocate once) reaches the
    /// runner, which maps it with the phase it was in: a step's is Step, not the ingest that preceded it.
    /// </summary>
    [Fact]
    public async Task Runner_MapsAnUnmappedStepOutOfMemory_AsTheStep()
    {
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(2));
        var p = SqlProgram.Compile(ProgramSql, Views);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], []);
        await r.RunBatchAsync();
        versions.Add(Versions()[2]);
        var fired = OomOnce(tick: 2, op: -2, only: _ => true);
        var reports = 0;
        MemoryBudget.Raised = _ =>
        {
            if (Interlocked.Increment(ref reports) == 1)
            {
                throw new OutOfMemoryException("injected: the circuit's report ran out of memory");
            }
        };
        var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RunBatchAsync());
        Assert.True(fired());
        Assert.Equal(2, reports);
        Assert.Equal(MemoryBudgetPhase.Step, e.Phase);
        Assert.Contains("Memory budget exceeded during a step", e.Message, StringComparison.Ordinal);
        Assert.True(r.Poisoned);
    }

    /// <summary>
    /// An out-of-memory wrapped in an <see cref="AggregateException"/> (a <c>Parallel.For</c> inside an
    /// operator) is still the budget error, serial and parallel.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task Step_NestedOutOfMemory_IsTheBudgetError(int workers)
    {
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(2));
        CompiledProgram? serial = null;
        ParallelCompiledProgram? parallel = null;
        ProgramRunner r;
        if (workers == 0)
        {
            serial = SqlProgram.Compile(ProgramSql, Views);
            r = await ProgramRunner.CreateAsync(serial, [new FakeInputConnector("t", TwoInts(), versions)], []);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out parallel));
            r = await ProgramRunner.CreateAsync(parallel!, [new FakeInputConnector("t", TwoInts(), versions)], []);
        }

        try
        {
            await r.RunBatchAsync();
            versions.Add(Versions()[2]);
            var fired = 0;
            StepFaults.Hook = (c, i, at) =>
            {
                if (at == StepFaultPoint.BeforeOperator && i == c.Operators.Count - 2 && Interlocked.Exchange(ref fired, 1) == 0)
                {
                    throw new AggregateException(new OutOfMemoryException("injected: out of memory in a Parallel.For"));
                }
            };
            var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RunBatchAsync());
            Assert.IsType<OutOfMemoryException>(e.InnerException);
            Assert.Contains(", out of memory in operator ", e.Message, StringComparison.Ordinal);
            Assert.Same(e, serial?.Circuit.Fault ?? parallel!.Circuit.Fault);
            Assert.True(r.Poisoned);
        }
        finally
        {
            parallel?.Dispose();
        }
    }

    /// <summary>
    /// Concurrent workers: one save (or load) fails with an IOException, another runs out of memory. The
    /// await surfaces the first worker's exception, but the out-of-memory is what must count: the budget
    /// error, poisoned, not a retryable IOException.
    /// </summary>
    [Fact]
    public async Task ParallelCheckpointAndRestore_IOExceptionBesideOutOfMemory_IsTheBudgetError()
    {
        var fs = new FaultingFileSystem(new InMemoryTableFileSystem());
        var store = new SnapshotCheckpointStore(fs);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(1));
        static Exception? Mixed(string path) =>
            path.Contains("/worker-0/", StringComparison.Ordinal) ? new IOException("injected: disk error on worker 0")
            : path.Contains("/worker-1/", StringComparison.Ordinal) ? new OutOfMemoryException("injected: out of memory on worker 1")
            : null;

        async Task<ProgramRunner> Runner()
        {
            Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, 2, out var pp, ArrowSqlSnapshotCodecs.Instance));
            return await ProgramRunner.CreateAsync(pp!, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        }

        var r = await Runner();
        try
        {
            await r.RunBatchAsync();
            versions.Add(Versions()[1]);
            fs.FailWrite = Mixed;
            var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RunBatchAsync());
            Assert.Equal(MemoryBudgetPhase.Checkpoint, e.Phase);
            Assert.True(r.Poisoned);
            fs.FailWrite = null;
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }

        r = await Runner();
        try
        {
            fs.FailRead = Mixed;
            var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RestoreAsync());
            Assert.Equal(MemoryBudgetPhase.Restore, e.Phase);
            Assert.True(r.Poisoned);
            fs.FailRead = null;
            await r.RecoverAsync();
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// If the report itself cannot be allocated, a parallel step is still poisoned, with the original
    /// out-of-memory: the circuit records the fault from its preallocated slots before it builds anything.
    /// </summary>
    [Fact]
    public void ParallelStep_ReportCannotBeAllocated_StillPoisonsWithTheOriginal()
    {
        Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, 2, out var p));
        try
        {
            p!.Inputs["t"].Push(Versions()[0]);
            p.Step();
            var victim = p.Circuit.Replicas[1];
            OomOnce(tick: 1, op: -2, only: c => ReferenceEquals(c, victim));
            MemoryBudget.Raised = _ => throw new OutOfMemoryException("injected: the report ran out of memory");
            p.Inputs["t"].Push(Versions()[1]);
            var e = Assert.Throws<OutOfMemoryException>(() => p.Step());
            Assert.Equal("injected: out of memory", e.Message);
            Assert.Same(e, p.Circuit.Fault);
            Assert.Throws<DbspPoisonedException>(() => p.Step());
        }
        finally
        {
            p?.Dispose();
        }
    }

    /// <summary>
    /// D4's fallback: if formatting the report itself runs out of memory, the message is the preformatted
    /// one (operator indices and the captured numbers, and the advice), and the original is still inside.
    /// Here the original's own message throws an out-of-memory when the report reads it.
    /// </summary>
    [Fact]
    public void ReportFormatting_OutOfMemory_FallsBackToThePreformattedMessage()
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        p.Inputs["t"].Push(Versions()[0]);
        p.Step();
        p.Inputs["t"].Push(Versions()[1]);
        var target = p.Circuit.Operators.Count - 2;
        var original = new UnformattableOutOfMemory();
        StepFaults.Hook = (c, i, at) =>
        {
            if (i == target && at == StepFaultPoint.BeforeOperator)
            {
                throw original;
            }
        };
        var e = Assert.Throws<DbspMemoryBudgetException>(() => p.Step());
        Assert.Same(original, e.InnerException);
        Assert.StartsWith("Memory budget exceeded during a step (the full report ran out of memory too", e.Message, StringComparison.Ordinal);
        Assert.Contains($" w0 op {target} tick 2;", e.Message, StringComparison.Ordinal);
        Assert.Contains("Largest by resident bytes: op ", e.Message, StringComparison.Ordinal);
        Assert.Contains("will likely fail the same way", e.Message, StringComparison.Ordinal);
        Assert.Empty(e.Workers);
        Assert.Empty(e.TopOperators);
    }

    /// <summary>The fallback allocates only the string it returns: the numbers are written into a buffer
    /// allocated with the first circuit.</summary>
    [Fact]
    public void FallbackMessage_AllocatesOnlyItsString()
    {
        var report = new MemoryBudgetReport(workers: 3);
        report.ReadHeap();
        _ = report.FormatFallback(); // warm (JIT, the lock)
        var before = GC.GetAllocatedBytesForCurrentThread();
        var message = report.FormatFallback();
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.InRange(allocated, 1, (message.Length * 2) + 64);
    }

    /// <summary>
    /// D6's advice is in every budget error's message: in the fallback even when the details overflow its
    /// fixed buffer (they are cut, and marked so), and in the constant used when even that string cannot be
    /// allocated.
    /// </summary>
    [Fact]
    public void FallbackMessage_KeepsTheRecoveryAdvice_EvenWhenTheDetailsOverflow()
    {
        var report = new MemoryBudgetReport(workers: 1000);
        report.ReadHeap();
        var message = report.FormatFallback();
        Assert.True(message.Length <= 4096, $"length {message.Length}");
        Assert.Contains(" (truncated) ", message, StringComparison.Ordinal);
        Assert.EndsWith(DbspMemoryBudgetException.RecoveryAdvice, message, StringComparison.Ordinal);
        Assert.Contains(" w0 ", message, StringComparison.Ordinal);

        Assert.EndsWith(DbspMemoryBudgetException.RecoveryAdvice, MemoryBudgetReport.OutOfMemoryMessage, StringComparison.Ordinal);
    }

    /// <summary>
    /// The resident-bytes estimate (D4) is cheap and in <see cref="OperatorStat"/> and
    /// <see cref="RootCircuit.CollectMemory"/>: each stateful operator of a stepped program reports entries
    /// and bytes, largest first, and reading it allocates nothing.
    /// </summary>
    [Fact]
    public void ResidentBytesEstimate_InStatsAndCollectMemory_AllocatesNothing()
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        foreach (var v in Versions())
        {
            p.Inputs["t"].Push(v);
            p.Step();
        }

        var stats = p.Circuit.CollectStats();
        Assert.Contains(stats, s => s.ResidentBytes + s.SpilledBytes > 0); // all may be spilled under forced spilling (#87)
        Assert.All(stats, s => Assert.True(s.ResidentBytes >= 0 && s.SpilledBytes >= 0));
        var memory = p.Circuit.CollectMemory();
        Assert.Equal(stats.Count, memory.Count);
        Assert.Equal(memory.OrderByDescending(m => m.ResidentBytes).Select(m => m.Index), memory.Select(m => m.Index));
        Assert.Contains(memory, m => m.Entries > 0 && m.View is not null);

        var introspectable = p.Circuit.Operators.OfType<IIntrospectable>().ToList();
        long sum = 0;
        foreach (var op in introspectable)
        {
            sum += op.Memory.ResidentBytes; // warm
        }

        var before = GC.GetAllocatedBytesForCurrentThread();
        foreach (var op in introspectable)
        {
            sum += op.Memory.ResidentBytes;
        }

        Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);
        Assert.True(sum > 0);
    }

    /// <summary>
    /// The server: <c>/stats</c> lists the largest operators by resident bytes between batches (D4); a batch
    /// that runs out of memory fails with the budget error, and the 409 that refuses the next batch carries
    /// its report and says the same settings will likely fail again and a restart is the safe recovery (D6).
    /// <c>POST /recover</c> then works as for any fault.
    /// </summary>
    [Fact]
    public async Task DbspNetEngine_BudgetError_StatsAndThe409SayHowToRecover()
    {
        var root = Path.Combine(Path.GetTempPath(), "dbspnet-memorybudget-" + Guid.NewGuid().ToString("N"));
        try
        {
            var inDir = Path.Combine(root, "t");
            var outDir = Path.Combine(root, "totals");
            Directory.CreateDirectory(inDir);
            Directory.CreateDirectory(outDir);
            using var table = await EngineeredWood.DeltaLake.Table.DeltaTable.CreateAsync(
                new EngineeredWood.IO.Local.LocalTableFileSystem(inDir), DbspNet.Arrow.ArrowSchemaBridge.ToArrow(TwoInts()),
                cancellationToken: CancellationToken.None);
            var inserts = Versions().Select(v => v.Where(r => r.Weight > 0).Select(r => r.Row).ToList()).ToList();
            async Task Append(int v) => await table.WriteAsync(
                new[] { ArrowTestData.Batch(TwoInts(), inserts[v]) }, EngineeredWood.DeltaLake.Table.DeltaWriteMode.Append, CancellationToken.None);

            var engine = new DbspNet.Server.DbspNetEngine(1, CheckpointPolicy.EveryBatch);
            await engine.DeployAsync(new DbspNet.Server.ProgramSpec(
                ProgramSql,
                new[] { new DbspNet.Server.InputSpec("t", inDir) },
                new[] { new DbspNet.Server.OutputSpec("totals", outDir) },
                SnapshotDir: Path.Combine(root, "snap")));
            await Append(0);
            engine.Resume();
            await engine.WaitAsync();

            var memory = engine.GetStats().Memory;
            Assert.NotNull(memory);
            Assert.NotEmpty(memory!);
            Assert.True(memory!.Count <= DbspNet.Server.DbspNetEngine.StatsTopOperators);
            Assert.Equal(memory.OrderByDescending(m => m.ResidentBytes).Select(m => m.Index), memory.Select(m => m.Index));
            Assert.Contains(memory, m => m.ResidentBytes + m.SpilledBytes > 0);

            await Append(1);
            var tick = engine.GetStats().TickCount;
            OomOnce(tick, op: -2, only: _ => true);
            engine.Resume();
            await Assert.ThrowsAsync<DbspMemoryBudgetException>(() => engine.WaitAsync());
            StepFaults.Hook = null;

            var refused = Assert.Throws<DbspPoisonedException>(() => engine.Resume());
            Assert.Contains("Memory budget exceeded during a step", refused.Message, StringComparison.Ordinal);
            Assert.Contains("will likely fail the same way", refused.Message, StringComparison.Ordinal);
            Assert.Contains("process restart is the safe recovery", refused.Message, StringComparison.Ordinal);
            var stats = engine.GetStats();
            Assert.True(stats.Poisoned);
            Assert.Null(stats.Memory); // nothing is read from a poisoned program

            Assert.Equal(tick, (await engine.RecoverAsync()).RestoredTick);
            engine.Resume();
            await engine.WaitAsync();
            Assert.False(engine.GetStats().Poisoned);
        }
        finally
        {
            // The last checkpoint's cleanup runs in the background and reads the snapshots' runs.txt: wait for it, or
            // the delete can meet the file open (seen once in a full run on Windows, 2026-12-20).
            await DbspNet.Persistence.CheckpointCleanup.WaitAsync(
                new DbspNet.Persistence.IO.Local.LocalTableFileSystem(Path.Combine(root, "snap")));
            if (Directory.Exists(root))
            {
                Directory.Delete(root, recursive: true);
            }
        }
    }

    /// <summary>
    /// The server (D5): a deploy whose restore finds a marker left by a process that ended mid-checkpoint
    /// counts it in <c>/stats</c>, with the line it logged; a redeploy over the same directory finds none.
    /// </summary>
    [Fact]
    public async Task DbspNetEngine_LeftoverMarker_IsCountedInStats()
    {
        var root = Path.Combine(Path.GetTempPath(), "dbspnet-markers-" + Guid.NewGuid().ToString("N"));
        try
        {
            var inDir = Path.Combine(root, "t");
            var outDir = Path.Combine(root, "totals");
            var snapDir = Path.Combine(root, "snap");
            Directory.CreateDirectory(inDir);
            Directory.CreateDirectory(outDir);
            using var table = await EngineeredWood.DeltaLake.Table.DeltaTable.CreateAsync(
                new EngineeredWood.IO.Local.LocalTableFileSystem(inDir), DbspNet.Arrow.ArrowSchemaBridge.ToArrow(TwoInts()),
                cancellationToken: CancellationToken.None);
            await table.WriteAsync(
                new[] { ArrowTestData.Batch(TwoInts(), Versions()[0].Where(r => r.Weight > 0).Select(r => r.Row).ToList()) },
                EngineeredWood.DeltaLake.Table.DeltaWriteMode.Append, CancellationToken.None);
            var spec = new DbspNet.Server.ProgramSpec(
                ProgramSql,
                new[] { new DbspNet.Server.InputSpec("t", inDir) },
                new[] { new DbspNet.Server.OutputSpec("totals", outDir) },
                SnapshotDir: snapDir);

            var engine = new DbspNet.Server.DbspNetEngine(1, CheckpointPolicy.EveryBatch);
            await engine.DeployAsync(spec);
            engine.Resume();
            await engine.WaitAsync();
            Assert.Equal(0, engine.GetStats().LeftoverMarkers);
            Assert.Null(engine.GetStats().LastLeftoverMarker);

            await File.WriteAllTextAsync(Path.Combine(snapDir, OperationMarkers.Checkpoint), "{\"Tick\":1,\"Time\":\"2026-12-18T00:00:00Z\",\"Pid\":31337}");
            var again = new DbspNet.Server.DbspNetEngine(1, CheckpointPolicy.EveryBatch);
            await again.DeployAsync(spec);
            var stats = again.GetStats();
            Assert.Equal(1, stats.LeftoverMarkers);
            Assert.Equal("the process (pid 31337) ended during the checkpoint of tick 1 (started 2026-12-18T00:00:00Z); cause unknown", stats.LastLeftoverMarker);

            var third = new DbspNet.Server.DbspNetEngine(1, CheckpointPolicy.EveryBatch);
            await third.DeployAsync(spec);
            Assert.Equal(0, third.GetStats().LeftoverMarkers);
        }
        finally
        {
            if (Directory.Exists(root))
            {
                Directory.Delete(root, recursive: true);
            }
        }
    }

    /// <summary>An out-of-memory whose message cannot be read without running out of memory again.</summary>
    private sealed class UnformattableOutOfMemory : OutOfMemoryException
    {
        public override string Message => throw new OutOfMemoryException("formatting");
    }

    /// <summary>
    /// A store that, while armed, fails the operator files' writes or reads (paths under an <c>op-</c>
    /// directory) with the exception the test gives for the path (none: no fault): inside an operator's
    /// save or load.
    /// </summary>
    /// <summary>
    /// §6.3: an out-of-memory while writing a view's output is the budget error with the OutputWrite phase,
    /// and poisons nothing. The report names the view and its estimate, and the largest operators. The message
    /// says the state is intact and the retry will likely fail under the same limit, and never sends the reader
    /// to /recover. No commit runs until a write succeeds; the next batch retries the write in place, and once
    /// there is memory the sink equals the view. Serial and parallel.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task OutputWrite_OutOfMemory_IsTheBudgetError_WithoutPoison_RetrySucceeds(int workers)
    {
        var store = new SnapshotCheckpointStore(new InMemoryTableFileSystem());
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(1));
        var sink = new FlakyIncrementalSink("totals") { FailOnWrite = 2, Failure = () => new OutOfMemoryException("injected: out of memory in a write") };
        CompiledProgram? serial = null;
        ParallelCompiledProgram? parallel = null;
        ProgramRunner r;
        if (workers == 0)
        {
            serial = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
            r = await ProgramRunner.CreateAsync(serial, [new FakeInputConnector("t", TwoInts(), versions)], [sink], store, CheckpointPolicy.EveryBatch);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out parallel, ArrowSqlSnapshotCodecs.Instance));
            r = await ProgramRunner.CreateAsync(parallel!, [new FakeInputConnector("t", TwoInts(), versions)], [sink], store, CheckpointPolicy.EveryBatch);
        }

        try
        {
            await r.RunBatchAsync();
            versions.Add(Versions()[1]);
            var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RunBatchAsync());
            Assert.Equal(MemoryBudgetPhase.OutputWrite, e.Phase);
            Assert.IsType<OutOfMemoryException>(e.InnerException);
            Assert.Equal("totals", e.View);
            Assert.True(e.ViewBytes > 0, $"view estimate {e.ViewBytes}");
            Assert.Empty(e.Workers);
            Assert.NotEmpty(e.TopOperators);
            Assert.Contains("Memory budget exceeded during an output write", e.Message, StringComparison.Ordinal);
            Assert.Contains("The view being written: <totals>", e.Message, StringComparison.Ordinal);
            Assert.Contains("Largest operators by resident bytes", e.Message, StringComparison.Ordinal);
            Assert.Contains("state is intact", e.Message, StringComparison.Ordinal);
            Assert.Contains("will likely fail again", e.Message, StringComparison.Ordinal);
            Assert.Contains("#71", e.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("recover", e.Message, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("poisoned.", e.Message, StringComparison.Ordinal);

            // Nothing is poisoned; the commit is refused until a write succeeds.
            Assert.False(r.Poisoned);
            Assert.Null(serial is not null ? serial.Circuit.Fault : parallel!.Circuit.Fault);
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await r.CommitBatchAsync());

            // The retry, with memory: the next batch drains and writes the whole view again.
            versions.Add(Versions()[2]);
            await r.RunBatchAsync();
            var view = serial?.Outputs["totals"].CurrentView ?? parallel!.Outputs["totals"].CurrentView;
            Assert.True(sink.Rows.Equals(view), $"sink {Show(sink.Rows)}\nview {Show(view)}");
            AssertOracle(v => serial?.Outputs[v].CurrentView ?? parallel!.Outputs[v].CurrentView, through: 3);
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// §6.4: a budget error the circuit raised while an output was written (a parallel program's output decode,
    /// a data-parallel job that aborts its workers for good) has poisoned the circuit already, so the runner is
    /// poisoned too: the one output-write out-of-memory that is not retried in place.
    /// </summary>
    /// <remarks>With <paramref name="raw"/> the circuit could not build its report and rethrew the original
    /// out-of-memory: the circuit's fault, not the exception's type, decides.</remarks>
    /// <summary>
    /// A data-parallel job (a parallel program's ingest or output decode) that runs out of memory is the budget
    /// error with phase <see cref="MemoryBudgetPhase.DataParallelJob"/>, inline at W=1 and over the workers at
    /// W=2, and poisons the circuit.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void DataParallelJob_OutOfMemory_IsTheBudgetError_AndPoisons(int workers)
    {
        Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out var p, ArrowSqlSnapshotCodecs.Instance));
        try
        {
            var e = Assert.Throws<DbspMemoryBudgetException>(() => p!.Circuit.RunDataParallel((w, _) =>
            {
                if (w == workers - 1)
                {
                    throw new OutOfMemoryException("injected: decode");
                }
            }));
            Assert.Equal(MemoryBudgetPhase.DataParallelJob, e.Phase);
            Assert.IsType<OutOfMemoryException>(e.InnerException);
            Assert.Same(e, p!.Circuit.Fault);
            Assert.Throws<DbspPoisonedException>(() => p.Circuit.RunDataParallel((_, _) => { }));
        }
        finally
        {
            p?.Dispose();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OutputWrite_BudgetErrorTheCircuitRaised_PoisonsTheRunner(bool raw)
    {
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(1));
        Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, 2, out var parallel, ArrowSqlSnapshotCodecs.Instance));
        var sink = new FlakyIncrementalSink("totals") { FailOnWrite = 2 };
        sink.Failure = () =>
        {
            var oom = new OutOfMemoryException("injected: decode");
            var mapped = parallel!.Circuit.BudgetExceeded(MemoryBudgetPhase.DataParallelJob, oom)!;
            return raw ? oom : mapped;
        };
        var r = await ProgramRunner.CreateAsync(parallel!, [new FakeInputConnector("t", TwoInts(), versions)], [sink]);
        try
        {
            await r.RunBatchAsync();
            versions.Add(Versions()[1]);
            var e = await Assert.ThrowsAnyAsync<Exception>(async () => await r.RunBatchAsync());
            Assert.Equal(raw ? typeof(OutOfMemoryException) : typeof(DbspMemoryBudgetException), e.GetType());
            Assert.NotNull(parallel!.Circuit.Fault);
            Assert.True(r.Poisoned);
            Assert.Same(e, r.Fault);
            await Assert.ThrowsAsync<DbspPoisonedException>(async () => await r.RunBatchAsync());
        }
        finally
        {
            parallel!.Dispose();
        }
    }

    /// <summary>
    /// §6.4: an out-of-memory after the change was taken from the pending builder but before the sink was called
    /// (building the Arrow change, say) loses nothing: the sink saw no call, so it still expects a delta, and the
    /// retry sends the kept change merged with the next batch's. (Resetting to a whole-view write here would
    /// hand a sink that never failed the whole view as a delta: duplicates.) Serial and parallel.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task OutputWrite_OutOfMemoryBeforeTheSinkCall_KeepsTheChange(int workers)
    {
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(1));
        var sink = new FlakyIncrementalSink("totals");
        CompiledProgram? serial = null;
        ParallelCompiledProgram? parallel = null;
        ProgramRunner r;
        if (workers == 0)
        {
            serial = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
            r = await ProgramRunner.CreateAsync(serial, [new FakeInputConnector("t", TwoInts(), versions)], [sink]);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out parallel, ArrowSqlSnapshotCodecs.Instance));
            r = await ProgramRunner.CreateAsync(parallel!, [new FakeInputConnector("t", TwoInts(), versions)], [sink]);
        }

        try
        {
            await r.RunBatchAsync();
            Assert.Equal(1, sink.FirstWrites);

            // Twice in a row, so the retry merges two kept changes with the third batch's.
            var failures = 2;
            r.BeforeSinkCall = _ =>
            {
                if (failures-- > 0)
                {
                    throw new OutOfMemoryException("injected: building the change");
                }
            };
            versions.Add(Versions()[1]);
            var e = await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RunBatchAsync());
            Assert.Equal(MemoryBudgetPhase.OutputWrite, e.Phase);
            versions.Add(Versions()[2]);
            await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.RunBatchAsync());
            Assert.False(r.Poisoned);

            versions.Add(Versions()[3]);
            await r.RunBatchAsync();
            var view = serial?.Outputs["totals"].CurrentView ?? parallel!.Outputs["totals"].CurrentView;
            Assert.True(sink.Rows.Equals(view), $"sink {Show(sink.Rows)}\nview {Show(view)}");
            Assert.Equal(1, sink.FirstWrites);
            AssertOracle(v => serial?.Outputs[v].CurrentView ?? parallel!.Outputs[v].CurrentView, through: 4);
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    /// <summary>
    /// D5: a checkpoint writes its marker (tick, time, pid) at the store's root before its first file and removes
    /// it when it ends: committed, failed with an IOException (retryable), and failed with an out-of-memory (which
    /// poisons). A restore does the same with its own marker, also when it fails.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public async Task Markers_WrittenDuringCheckpointAndRestore_RemovedOnSuccessAndOnFailure(int workers)
    {
        var fs = new FaultingFileSystem(new InMemoryTableFileSystem());
        var store = new SnapshotCheckpointStore(fs);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(1));
        ProgramRunner r;
        if (workers == 0)
        {
            var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
            r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(ProgramSql, Views, workers, out var pp, ArrowSqlSnapshotCodecs.Instance));
            r = await ProgramRunner.CreateAsync(pp!, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        }

        try
        {
            await MarkersCore(fs, store, r, versions);
        }
        finally
        {
            r.ParallelProgram?.Dispose();
        }
    }

    private static async Task MarkersCore(
        FaultingFileSystem fs, SnapshotCheckpointStore store, ProgramRunner r, List<IReadOnlyList<(object?[] Row, long Weight)>> versions)
    {
        var seen = new System.Collections.Concurrent.ConcurrentQueue<string>();
        fs.OnOperatorFile = _ =>
        {
            foreach (var key in (string[])[OperationMarkers.Checkpoint, OperationMarkers.Restore])
            {
                if (fs.ExistsAsync(key).AsTask().GetAwaiter().GetResult())
                {
                    seen.Enqueue(System.Text.Encoding.UTF8.GetString(fs.ReadAllBytesAsync(key).AsTask().GetAwaiter().GetResult()));
                }
            }
        };

        async Task AssertNoMarkers()
        {
            Assert.False(await fs.ExistsAsync(OperationMarkers.Checkpoint));
            Assert.False(await fs.ExistsAsync(OperationMarkers.Restore));
        }

        // Committed: the marker was there while operators saved, naming the tick and this process.
        await r.RunBatchAsync();
        Assert.Contains(seen, m => m.Contains("\"Tick\":1", StringComparison.Ordinal) && m.Contains($"\"Pid\":{Environment.ProcessId}", StringComparison.Ordinal));
        await AssertNoMarkers();

        // An IOException: retryable, and the marker is gone.
        versions.Add(Versions()[1]);
        fs.FailWrite = _ => new IOException("No space left on device (injected)", 28);
        await Assert.ThrowsAsync<IOException>(async () => await r.RunBatchAsync());
        Assert.False(r.Poisoned);
        await AssertNoMarkers();

        // An out-of-memory: poisoned, and the marker is gone.
        fs.FailWrite = _ => new OutOfMemoryException("injected: out of memory in a save");
        await Assert.ThrowsAsync<DbspMemoryBudgetException>(async () => await r.CheckpointAsync());
        Assert.True(r.Poisoned);
        await AssertNoMarkers();

        // A restore: its marker is there while operators load, and gone after, failed or not.
        fs.FailWrite = null;
        seen.Clear();
        fs.FailRead = _ => new IOException("injected: read failed");
        await Assert.ThrowsAnyAsync<Exception>(async () => await r.RecoverAsync());
        Assert.Contains(seen, m => m.Contains("\"Tick\":1", StringComparison.Ordinal));
        await AssertNoMarkers();
        fs.FailRead = null;
        seen.Clear();
        Assert.Equal(1, await r.RecoverAsync());
        Assert.NotEmpty(seen);
        await AssertNoMarkers();

        // None of this left a marker behind, so nothing was reported.
        Assert.Equal(0, store.LeftoverMarkers);
        Assert.Null(store.LastLeftoverMarker);
    }

    /// <summary>
    /// D5: a marker a process left behind (it ended during a checkpoint, here simulated by writing one) is
    /// reported by the next restore as an incomplete operation of unknown cause, naming the pid and tick, never
    /// as an out-of-memory kill. It is counted, removed, and so reported once; the verifier notes it meanwhile.
    /// </summary>
    [Theory]
    [InlineData(OperationMarkers.Checkpoint, "checkpoint")]
    [InlineData(OperationMarkers.Restore, "restore")]
    public async Task LeftoverMarker_ReportedOnce_AndCounted(string key, string what)
    {
        var fs = new InMemoryTableFileSystem();
        var store = new SnapshotCheckpointStore(fs);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(2));
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        await r.RunBatchAsync();

        // As a process killed mid-operation leaves it.
        await fs.WriteAllBytesAsync(key, System.Text.Encoding.UTF8.GetBytes("{\"Tick\":7,\"Time\":\"2026-12-18T00:00:00Z\",\"Pid\":4242}"));
        var verified = await CheckpointVerifier.VerifyAsync(fs);
        Assert.Empty(verified.Problems);
        Assert.Contains(verified.Notes, n => n.Contains("pid 4242", StringComparison.Ordinal));

        var p2 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r2 = await ProgramRunner.CreateAsync(p2, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        Assert.Equal(2, await r2.RestoreAsync());
        Assert.Equal(1, store.LeftoverMarkers);
        Assert.Equal($"the process (pid 4242) ended during the {what} of tick 7 (started 2026-12-18T00:00:00Z); cause unknown", store.LastLeftoverMarker);
        Assert.DoesNotContain("memory", store.LastLeftoverMarker, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("kill", store.LastLeftoverMarker, StringComparison.OrdinalIgnoreCase);
        Assert.False(await fs.ExistsAsync(key));

        // Reported once: a later restore finds nothing.
        var p3 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r3 = await ProgramRunner.CreateAsync(p3, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        Assert.Equal(2, await r3.RestoreAsync());
        Assert.Equal(1, store.LeftoverMarkers);

        // An unreadable marker is still reported, as unreadable.
        await fs.WriteAllBytesAsync(key, System.Text.Encoding.UTF8.GetBytes("{trunc"));
        var p4 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r4 = await ProgramRunner.CreateAsync(p4, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        Assert.Equal(2, await r4.RestoreAsync());
        Assert.Equal(2, store.LeftoverMarkers);
        Assert.Contains("unreadable", store.LastLeftoverMarker, StringComparison.Ordinal);
        Assert.Contains("cause unknown", store.LastLeftoverMarker, StringComparison.Ordinal);
    }

    /// <summary>
    /// D5: a marker that cannot be read (its read fails with an I/O error) is reported as such and never blocks
    /// the restore or fails verification; one that cannot be removed (a read-only store) is reported and counted
    /// once by the store, however many restores find it again.
    /// </summary>
    [Fact]
    public async Task LeftoverMarker_UnreadableOrUnremovable_NeitherBlocksNorRecounts()
    {
        var inner = new InMemoryTableFileSystem();
        var fs = new FaultingFileSystem(inner);
        var store = new SnapshotCheckpointStore(fs);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(2));
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        await r.RunBatchAsync();

        await inner.WriteAllBytesAsync(OperationMarkers.Checkpoint, System.Text.Encoding.UTF8.GetBytes("{\"Tick\":7,\"Time\":\"2026-12-18T00:00:00Z\",\"Pid\":4242}"));
        fs.FailMarkerRead = new UnauthorizedAccessException("injected: no read permission");
        fs.FailMarkerDelete = key => key == OperationMarkers.Checkpoint ? new IOException("injected: read-only file system") : null;

        var verified = await CheckpointVerifier.VerifyAsync(fs);
        Assert.Empty(verified.Problems);
        Assert.Contains(verified.Notes, n => n.Contains("could not be read", StringComparison.Ordinal));

        for (var restore = 0; restore < 2; restore++)
        {
            var p2 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
            var r2 = await ProgramRunner.CreateAsync(p2, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
            Assert.Equal(2, await r2.RestoreAsync());
            Assert.Equal(1, store.LeftoverMarkers);
            Assert.Contains("could not be read", store.LastLeftoverMarker, StringComparison.Ordinal);
            Assert.True(await inner.ExistsAsync(OperationMarkers.Checkpoint));
        }

        // A marker that vanished between the listing and the read is no note at all.
        fs.FailMarkerRead = new FileNotFoundException("injected: gone");
        verified = await CheckpointVerifier.VerifyAsync(fs);
        Assert.Empty(verified.Problems);
        Assert.DoesNotContain(verified.Notes, n => n.Contains("marker", StringComparison.Ordinal));
    }

    /// <summary>
    /// D5: marker diagnostics never fail what they describe. With stderr failing (closed, or redirected to a
    /// full disk), a checkpoint whose marker cannot be written still commits, and a restore that finds a leftover
    /// marker still restores, counts it and removes it.
    /// </summary>
    [Fact]
    public async Task MarkerLogging_StderrFailing_FailsNeitherCheckpointNorRestore()
    {
        using var log = OperationMarkers.UseLog(new FailingWriter());
        var inner = new InMemoryTableFileSystem();
        var fs = new FaultingFileSystem(inner) { FailMarkerWrite = new IOException("injected: read-only marker") };
        var store = new SnapshotCheckpointStore(fs);
        var versions = new List<IReadOnlyList<(object?[] Row, long Weight)>>(Versions().Take(2));
        var p = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r = await ProgramRunner.CreateAsync(p, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        Assert.Equal(2, await r.RunBatchAsync());
        Assert.False(r.Poisoned);

        fs.FailMarkerWrite = null;
        await inner.WriteAllBytesAsync(OperationMarkers.Checkpoint, System.Text.Encoding.UTF8.GetBytes("{\"Tick\":7,\"Time\":\"2026-12-18T00:00:00Z\",\"Pid\":4242}"));
        var p2 = SqlProgram.Compile(ProgramSql, Views, ArrowSqlSnapshotCodecs.Instance);
        var r2 = await ProgramRunner.CreateAsync(p2, [new FakeInputConnector("t", TwoInts(), versions)], [], store, CheckpointPolicy.EveryBatch);
        Assert.Equal(2, await r2.RestoreAsync());
        Assert.Equal(1, store.LeftoverMarkers);
        Assert.False(await inner.ExistsAsync(OperationMarkers.Checkpoint));
    }

    private sealed class FailingWriter : TextWriter
    {
        public override System.Text.Encoding Encoding => System.Text.Encoding.UTF8;

        public override void Write(char value) => throw new IOException("injected: no space left on device (stderr)");

        public override void WriteLine(string? value) => throw new IOException("injected: no space left on device (stderr)");
    }

    private sealed class FaultingFileSystem(ITableFileSystem inner) : ITableFileSystem
    {
        public Func<string, Exception?>? FailWrite { get; set; }

        public Func<string, Exception?>? FailRead { get; set; }

        /// <summary>Thrown by every write of a D5 marker.</summary>
        public Exception? FailMarkerWrite { get; set; }

        /// <summary>Thrown by every read of a D5 marker.</summary>
        public Exception? FailMarkerRead { get; set; }

        /// <summary>Thrown by every delete of the D5 marker it is given (null: deleted).</summary>
        public Func<string, Exception?>? FailMarkerDelete { get; set; }

        private static bool Marker(string path) => path is OperationMarkers.Checkpoint or OperationMarkers.Restore;

        /// <summary>Called before each operator file is created or opened (a checkpoint or restore under way).</summary>
        public Action<string>? OnOperatorFile { get; set; }

        private bool OperatorFile(string path)
        {
            var op = path.Contains("/op-", StringComparison.Ordinal);
            if (op)
            {
                OnOperatorFile?.Invoke(path);
            }

            return op;
        }

        public ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default) =>
            OperatorFile(path) && FailWrite?.Invoke(path) is { } fail ? throw fail : inner.CreateAsync(path, overwrite, cancellationToken);

        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default) => inner.ListAsync(prefix, cancellationToken);

        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) =>
            OperatorFile(path) && FailRead?.Invoke(path) is { } fail ? throw fail : inner.OpenReadAsync(path, cancellationToken);

        public ValueTask<bool> RenameAsync(string sourcePath, string targetPath, CancellationToken cancellationToken = default) => inner.RenameAsync(sourcePath, targetPath, cancellationToken);

        public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default) =>
            Marker(path) && FailMarkerDelete?.Invoke(path) is { } fail ? throw fail : inner.DeleteAsync(path, cancellationToken);

        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) => inner.ExistsAsync(path, cancellationToken);

        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default) =>
            Marker(path) && FailMarkerRead is { } failMarker ? throw failMarker
            : OperatorFile(path) && FailRead?.Invoke(path) is { } fail ? throw fail : inner.ReadAllBytesAsync(path, cancellationToken);

        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
            Marker(path) && FailMarkerWrite is { } failMarker ? throw failMarker
            : OperatorFile(path) && FailWrite?.Invoke(path) is { } fail ? throw fail : inner.WriteAllBytesAsync(path, data, cancellationToken);
    }
}
