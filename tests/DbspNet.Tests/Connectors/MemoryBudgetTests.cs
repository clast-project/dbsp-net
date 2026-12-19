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

    private static Dictionary<string, ZSet<StructuralRow, Z64>> Oracle()
    {
        var p = SqlProgram.Compile(ProgramSql, Views);
        foreach (var v in Versions())
        {
            p.Inputs["t"].Push(v);
            p.Step();
        }

        return Views.ToDictionary(v => v, v => p.Outputs[v].CurrentView, StringComparer.Ordinal);
    }

    private static void AssertOracle(Func<string, ZSet<StructuralRow, Z64>> view)
    {
        foreach (var (name, expected) in Oracle())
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
        Assert.Contains(e.TopOperators, o => o.Entries > 0 && o.ResidentBytes > 0);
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
        Assert.Contains(stats, s => s.ResidentBytes > 0);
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
            Assert.Contains(memory, m => m.ResidentBytes > 0);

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
    private sealed class FaultingFileSystem(ITableFileSystem inner) : ITableFileSystem
    {
        public Func<string, Exception?>? FailWrite { get; set; }

        public Func<string, Exception?>? FailRead { get; set; }

        private static bool OperatorFile(string path) => path.Contains("/op-", StringComparison.Ordinal);

        public ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default) =>
            OperatorFile(path) && FailWrite?.Invoke(path) is { } fail ? throw fail : inner.CreateAsync(path, overwrite, cancellationToken);

        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default) => inner.ListAsync(prefix, cancellationToken);

        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) =>
            OperatorFile(path) && FailRead?.Invoke(path) is { } fail ? throw fail : inner.OpenReadAsync(path, cancellationToken);

        public ValueTask<bool> RenameAsync(string sourcePath, string targetPath, CancellationToken cancellationToken = default) => inner.RenameAsync(sourcePath, targetPath, cancellationToken);

        public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default) => inner.DeleteAsync(path, cancellationToken);

        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) => inner.ExistsAsync(path, cancellationToken);

        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default) =>
            OperatorFile(path) && FailRead?.Invoke(path) is { } fail ? throw fail : inner.ReadAllBytesAsync(path, cancellationToken);

        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
            OperatorFile(path) && FailWrite?.Invoke(path) is { } fail ? throw fail : inner.WriteAllBytesAsync(path, data, cancellationToken);
    }
}
