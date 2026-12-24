// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Circuit;
using DbspNet.Persistence;
using DbspNet.Persistence.IO.Local;
using DbspNet.Sql.Compiler;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>What a crash-loop child process does to itself (<see cref="CrashSpec.Fault"/>).</summary>
internal enum CrashFault
{
    None,

    /// <summary>SIGKILL itself just before mutation <see cref="CrashSpec.At"/> of <see cref="CrashSpec.Category"/>.</summary>
    Kill,

    /// <summary>From that mutation on, every write fails with ENOSPC until the child frees space,
    /// which it does once a foreground operation has failed (and the store has been verified).</summary>
    Full,

    /// <summary>Every fsync takes <see cref="CrashSpec.SlowMs"/> longer.</summary>
    Slow,

    /// <summary>Make the store read-only (a real chmod) before committing batch
    /// <see cref="CrashSpec.ReadOnlyBatch"/>; the commit must fail, then the child restores write
    /// access and retries.</summary>
    ReadOnly,

    /// <summary>A real full disk: the store sits on a small volume that <see cref="CrashSpec.Ballast"/>
    /// fills; once a write fails with ENOSPC the child deletes the ballast (frees space) and goes on
    /// as for <see cref="Full"/>.</summary>
    RealFull,
}

/// <summary>Which kind of file a mutation touched, from its path.</summary>
internal enum MutationCategory
{
    Checkpoint,
    Compaction,
    Journal,
    Wal,
    Spill,

    /// <summary>A Delta sink's data file (or a file the Delta writer deletes).</summary>
    DeltaData,

    /// <summary>A Delta sink's log: a commit, or a log checkpoint.</summary>
    DeltaLog,
    Other,
}

/// <summary>One child process's instructions, written as JSON by <see cref="CrashHarness"/>.</summary>
internal sealed record CrashSpec
{
    public int Seed { get; init; }

    public int Batches { get; init; } = 12;

    /// <summary>A <see cref="ProgramRunner"/> with a checkpoint store, or a serial program under a
    /// <see cref="WalRecorder"/> with a snapshot store.</summary>
    public bool Wal { get; init; }

    public int Workers { get; init; } = 1;

    /// <summary>Runner: journal every batch (else a snapshot every batch).</summary>
    public bool Journal { get; init; }

    /// <summary>Runner with a journal: a snapshot every this many batches (null: journal only).
    /// WAL: a snapshot every this many batches (null: 2).</summary>
    public int? SnapshotEvery { get; init; }

    public string Store { get; init; } = string.Empty;

    public string WalDir { get; init; } = string.Empty;

    /// <summary>The spill parent directory (the parent sets DBSPNET_BLOCK_SPILL_DIR to it).</summary>
    public string Spill { get; init; } = string.Empty;

    public CrashFault Fault { get; init; }

    /// <summary>The category <see cref="At"/> counts in; null: every mutation.</summary>
    public MutationCategory? Category { get; init; }

    /// <summary>The 1-based mutation (of <see cref="Category"/>) the fault starts at.</summary>
    public long At { get; init; }

    /// <summary>Count only this operation (null: every operation of the category).</summary>
    public LocalFileOp? Op { get; init; }

    public int SlowMs { get; init; }

    public int ReadOnlyBatch { get; init; } = -1;

    /// <summary><see cref="CrashFault.RealFull"/>: the file that fills the volume.</summary>
    public string Ballast { get; init; } = string.Empty;

    /// <summary>Runner: throw from inside the step (<see cref="StepFaults"/>) at this engine tick, before
    /// operator <see cref="StepFaultOp"/> (modulo the circuit's operators), once; the child recovers in
    /// process (<see cref="ProgramRunner.RecoverAsync"/>) and goes on. -1: none. Combines with
    /// <see cref="Fault"/>, so a kill can land in, or after, the recovery.</summary>
    public long StepFaultTick { get; init; } = -1;

    public int StepFaultOp { get; init; }

    /// <summary>Exit cleanly after committing this many batches in all (-1: run every batch).</summary>
    public int StopAfter { get; init; } = -1;

    /// <summary>Exit right after a commit that failed and was retried in-process reports success, so
    /// the next launch's restore proves the retry wrote what it reported.</summary>
    public bool StopAfterRetry { get; init; }

    /// <summary>Oracle self-test: start fresh instead of restoring.</summary>
    public bool SkipRestore { get; init; }

    /// <summary>Oracle self-test: restore, then push one row the stream does not have.</summary>
    public bool StrayRow { get; init; }

    /// <summary>Delta sources and sinks (<see cref="CrashDelta"/>) under <see cref="DeltaDir"/>, in place
    /// of the scripted sources and no sinks.</summary>
    public bool Delta { get; init; }

    public string DeltaDir { get; init; } = string.Empty;

    /// <summary>Where the final views go (<see cref="CrashProgram.Dump"/>).</summary>
    public string Dump { get; init; } = string.Empty;

    /// <summary>Run <see cref="MemoryWorkload"/> in this shape (<c>name[:rows[:skew]]</c>) instead of
    /// <see cref="CrashWorkload"/>; null: the crash workload.</summary>
    public string? Memory { get; init; }

    /// <summary>The child's heap hard limit in MiB (<c>DOTNET_GCHeapHardLimit</c>, set by the parent);
    /// 0: none.</summary>
    public int HeapLimitMiB { get; init; }

    /// <summary>A <see cref="DbspMemoryBudgetException"/> is this launch's planned end: the child reports it
    /// (<c>budget …</c>) and exits <see cref="CrashChild.ExitBudget"/>. Otherwise one is an unexpected error.</summary>
    public bool ExpectBudget { get; init; }

    /// <summary>In the checkpoint of batch <see cref="BallastBatch"/> (0-based; -1: never), at its first
    /// checkpoint file mutation after the D5 marker, fill the child's cgroup with managed arrays until its free
    /// room (<c>memory.max</c> less the working set) is at most <see cref="BallastFreeMiB"/>, then keep
    /// allocating until the kernel kills it there (the deliberate-kill recovery test,
    /// docs/design-memory-limits.md §6.5). Needs a heap limit above the cgroup, or the GC refuses the ballast
    /// first.</summary>
    public int BallastBatch { get; init; } = -1;

    public int BallastFreeMiB { get; init; } = 32;

    /// <summary>The kernel's OOM kill (exit 137 with an <c>oom_kill</c> in the child's cgroup) is this launch's
    /// planned end. Otherwise any kill the parent did not plan fails the launch.</summary>
    public bool ExpectKill { get; init; }
}

/// <summary>
/// The child side of the real-process crash loops (docs/design-robustness.md, Phase 2), run as
/// <c>dotnet DbspNet.Tests.dll crash-child &lt;spec.json&gt;</c>: restore from the store if it holds a
/// commit, run the rest of the stream batch by batch, commit each batch, and write the final views.
/// Every local file mutation passes through <see cref="LocalFileFaults"/>, where the spec's fault
/// (a SIGKILL, a full disk, slow fsync) is injected.
/// </summary>
/// <remarks>
/// <para>Protocol, one line each on stdout, flushed: <c>restored T</c>, <c>drained T</c>, <c>committed T</c>,
/// <c>step-fault …</c> and <c>recovered T</c> (an in-process recovery from a step fault),
/// <c>fault …</c>, <c>error PHASE TYPE: MESSAGE</c>, <c>verify ok</c> or <c>verify PROBLEM…</c>,
/// <c>count CATEGORY N</c>, <c>done</c>.</para>
/// <para>Memory specs (<see cref="CrashSpec.Memory"/>) also print <c>heap MiB</c> (the GC's available
/// memory), <c>mem LABEL …</c> after each phase, and on a planned budget error <c>budget PHASE …</c> and
/// <c>budget-message …</c>; and <c>startup-warning …</c> (D2's check, or <c>none</c>), and
/// <c>ballast MiB free MiB</c> when it fills its cgroup (<see cref="CrashSpec.BallastBatch"/>).</para>
/// <para>Exit codes: 0 done (or stopped as asked); 3 a batch failed under an injected fault (the next
/// start recovers); 4 a planned memory-budget error (<see cref="CrashSpec.ExpectBudget"/>); 5 an error no
/// fault explains; 6 the restore failed; a kill, 137 (SIGKILL), or -1 on Windows (TerminateProcess).</para>
/// </remarks>
internal static class CrashChild
{
    public const int ExitDone = 0;
    public const int ExitFaultedBatch = 3;
    public const int ExitBudget = 4;
    public const int ExitUnexpected = 5;
    public const int ExitRestoreFailed = 6;

    private static readonly object OutGate = new();

    public static async Task<int> MainAsync(string specPath)
    {
        var spec = JsonSerializer.Deserialize<CrashSpec>(await File.ReadAllTextAsync(specPath))
            ?? throw new InvalidDataException("empty crash spec");
        var faults = new Faults(spec);
        LocalFileFaults.Mutating = faults.OnMutation;

        try
        {
            return spec.Wal ? await RunWalAsync(spec, faults) : await RunRunnerAsync(spec, faults);
        }
        catch (Exception ex)
        {
            Out($"error unhandled {Describe(ex)}");
            Console.Error.WriteLine(ex);
            Out($"unhandled-at {_at} poisoned={_runner?.Poisoned} fault={_runner?.Fault?.GetType().Name ?? "none"} stack={ex.StackTrace is not null}");
            return ExitUnexpected;
        }
        finally
        {
            LocalFileFaults.Mutating = null;
            foreach (var (category, n) in faults.Counts())
            {
                Out(string.Create(CultureInfo.InvariantCulture, $"count {category} {n}"));
            }
        }
    }

    // For an error nothing here expected (issue #144: a bare out-of-memory, with no stack, in place of the budget
    // error): what the child was doing, and its runner, whose fault says whether the engine poisoned with the
    // original because it could not build the report. Constant strings: setting one allocates nothing.
    private static volatile string _at = "start";
    private static volatile ProgramRunner? _runner;

    private static async Task<int> RunRunnerAsync(CrashSpec spec, Faults faults)
    {
        var w = CrashProgram.For(spec);
        var data = w.Batches(spec.Seed, spec.Batches);
        var tables = w.Tables;
        // A source holds every version, as a Delta table does: the journal replay after a restore
        // reads versions past the snapshot. After the restore, the stream is revealed batch by
        // batch, so each batch drains just its own versions, as the oracle's did.
        var versions = tables.Select((_, i) => new VisiblePrefix<IReadOnlyList<(object?[] Row, long Weight)>>([.. data.Select(b => b[i])])).ToList();

        // The Delta configurations read the same stream from Delta tables, revealed the same way, and
        // write three Delta sinks whose every file mutation passes the fault hook.
        var deltaInputs = spec.Delta ? CrashDelta.Inputs(spec.DeltaDir) : null;
        var outputs = spec.Delta ? CrashDelta.Outputs(spec.DeltaDir, faults.OnMutation) : [];
        var store = new SnapshotCheckpointStore(new LocalTableFileSystem(spec.Store));
        var policy = spec.Journal ? new CheckpointPolicy { Journal = true, SnapshotEveryBatches = spec.SnapshotEvery } : CheckpointPolicy.EveryBatch;

        ParallelCompiledProgram? parallel = null;
        CompiledProgram? serial = null;
        ProgramRunner? runner = null;
        long tick;
        Mem(spec, "start");
        try
        {
            if (spec.Workers > 1)
            {
                if (!SqlProgram.TryCompileParallel(w.Statements, w.Views, spec.Workers, out parallel, ArrowSqlSnapshotCodecs.Instance))
                {
                    Out("error compile the parallel compile refused the workload");
                    return ExitUnexpected;
                }

                runner = await ProgramRunner.CreateAsync(parallel!, Inputs(t => parallel!.Inputs[t].Schema), outputs, store, policy);
                await store.ReshardAsync(parallel!);
            }
            else
            {
                serial = SqlProgram.Compile(w.Statements, w.Views, ArrowSqlSnapshotCodecs.Instance);
                runner = await ProgramRunner.CreateAsync(serial, Inputs(t => serial.Inputs[t].Schema), outputs, store, policy);
            }

            _runner = runner;
            _at = "restore";
            tick = spec.SkipRestore ? 0 : await runner.RestoreAsync();
            if (spec.StrayRow)
            {
                object?[] stray = [424242, "stray", 1L];
                if (parallel is { } p)
                {
                    p.Table("a").Push([(stray, 1L)]);
                }
                else
                {
                    serial!.Table("a").Push([(stray, 1L)]);
                }
            }
        }
        catch (Exception ex) when (faults.Full(ex))
        {
            // Opening writes too (a re-shard's rewrite, the WAL's manifest): a full disk there fails
            // like a commit, and the next start, with room again, opens the store.
            Out($"error restore {Describe(ex)}");
            await VerifyAsync(spec.Store);
            faults.Free();
            return ExitFaultedBatch;
        }
        catch (DbspMemoryBudgetException ex) when (spec.ExpectBudget)
        {
            return Budget(ex, runner?.Poisoned ?? false);
        }
        catch (Exception ex)
        {
            Out($"error restore {Describe(ex)}");
            Console.Error.WriteLine(ex);
            return ExitRestoreFailed;
        }

        Out($"restored {tick}");
        Mem(spec, "restored");
        if (tick % w.TicksPerBatch != 0)
        {
            Out($"error restore tick {tick} is not at a batch boundary");
            return ExitUnexpected;
        }

        var start = (int)(tick / w.TicksPerBatch);
        Reveal(start);
        StepFault(spec);

        for (var b = start; b < spec.Batches; b++)
        {
            if (spec.StopAfter >= 0 && b >= spec.StopAfter)
            {
                return ExitDone;
            }

            Reveal(b + 1);

            // A configuration with a changelog sink journals each batch before writing it, so its
            // commit starts in WriteOutputsAsync: the store goes read-only before the write there.
            var readOnly = spec.Fault == CrashFault.ReadOnly && b == spec.ReadOnlyBatch;
            var readOnlyAtWrite = readOnly && spec.Delta;
            try
            {
                _at = "drain";
                await runner.DrainAsync();
                _at = "write";

                // Before the write: with a changelog sink the batch is journaled first, so a kill in
                // the write restores to this tick.
                Out($"drained {runner.TickCount}");
                if (readOnlyAtWrite)
                {
                    SetWritable(spec.Store, false);
                }

                await runner.WriteOutputsAsync();
                if (readOnlyAtWrite)
                {
                    Out("error commit-not-refused a write journaled to a read-only store succeeded");
                    SetWritable(spec.Store, true);
                    return ExitUnexpected;
                }
            }
            catch (Exception ex) when (readOnlyAtWrite)
            {
                // The journal append failed, before any sink was written: once write access is back
                // the same runner writes and commits the batch.
                Out($"error commit {Describe(ex)}");
                SetWritable(spec.Store, true);
                await VerifyAsync(spec.Store);
                await runner.WriteOutputsAsync();
                await runner.CommitBatchAsync();
                Out($"committed {runner.TickCount}");
                if (spec.StopAfterRetry)
                {
                    Out("stopped after retry");
                    return ExitDone;
                }

                continue;
            }
            catch (Exception ex) when (faults.Full(ex))
            {
                Out($"error drain {Describe(ex)}");
                await VerifyAsync(spec.Store);
                faults.Free(); // the operator makes room, then restarts the pipeline
                return ExitFaultedBatch;
            }
            catch (DbspMemoryBudgetException ex) when (spec.ExpectBudget)
            {
                return Budget(ex, runner.Poisoned);
            }
            catch (Exception ex) when (ProgramOracle.Root(ex) is InjectedStepFault)
            {
                // Fail-stop: the runner is poisoned. Recover in process, from the last commit, and
                // go on from there; the parent holds the recovered tick to the restore contract.
                Out($"step-fault {Describe(ex)}");
                if (!runner.Poisoned)
                {
                    Out("error step a failed step did not poison the runner");
                    return ExitUnexpected;
                }

                var recovered = await runner.RecoverAsync();
                Out($"recovered {recovered}");
                if (recovered % w.TicksPerBatch != 0)
                {
                    Out($"error recover tick {recovered} is not at a batch boundary");
                    return ExitUnexpected;
                }

                b = (int)(recovered / w.TicksPerBatch) - 1;
                continue;
            }

            Mem(spec, $"drained {runner.TickCount}");
            if (b == spec.BallastBatch)
            {
                if (DbspNet.Core.Configuration.CgroupMemory.FreeRoom(DbspNet.Core.Configuration.CgroupMemory.Directory) is null)
                {
                    Out("error ballast the child is in no limited cgroup");
                    return ExitUnexpected;
                }

                Volatile.Write(ref _ballastArmed, true);
            }

            var readOnlyAtCommit = readOnly && !spec.Delta;
            if (readOnlyAtCommit)
            {
                SetWritable(spec.Store, false);
            }

            try
            {
                _at = "commit";
                await runner.CommitBatchAsync();
                if (readOnlyAtCommit)
                {
                    Out("error commit-not-refused a commit to a read-only store succeeded");
                    SetWritable(spec.Store, true);
                    return ExitUnexpected;
                }
            }
            catch (DbspMemoryBudgetException ex) when (spec.ExpectBudget)
            {
                return Budget(ex, runner.Poisoned);
            }
            catch (Exception ex) when (faults.Full(ex) || readOnlyAtCommit)
            {
                // The commit failed as the fault made it: the last commit must still be intact, and
                // once there is room (or write access) again, the same runner commits the batch.
                Out($"error commit {Describe(ex)}");
                if (readOnlyAtCommit)
                {
                    SetWritable(spec.Store, true);
                }

                await VerifyAsync(spec.Store);
                faults.Free();
                await runner.CommitBatchAsync();
                if (spec.StopAfterRetry)
                {
                    Out($"committed {runner.TickCount}");
                    Out("stopped after retry");
                    return ExitDone;
                }
            }

            Out($"committed {runner.TickCount}");
            Mem(spec, $"committed {runner.TickCount}");
        }

        // The sinks catch up at the next batch, as a pipeline's next RunBatchAsync makes them: a restore
        // may replay journaled batches past what a sink holds (a changelog batch is journaled before it
        // is written). Here the stream has ended, so the next batch drains nothing.
        if (spec.Delta)
        {
            try
            {
                await runner.WriteOutputsAsync();
                await runner.CommitBatchAsync();
            }
            catch (Exception ex) when (faults.Full(ex))
            {
                Out($"error drain {Describe(ex)}");
                await VerifyAsync(spec.Store);
                faults.Free();
                return ExitFaultedBatch;
            }
        }

        // A recovery replaces the runner's program, so the views are read from the runner.
        await WriteDumpAsync(spec, w, v => Cells.Canonical(runner.ParallelProgram is { } p ? p.Outputs[v].CurrentView : runner.Program!.Outputs[v].CurrentView));
        runner.ParallelProgram?.Dispose();
        return ExitDone;

        List<IInputConnector> Inputs(Func<string, DbspNet.Sql.Plan.Schema> schema) =>
            deltaInputs is not null
                ? [.. deltaInputs]
                : [.. tables.Select((t, i) => (IInputConnector)new RunnerOracle.ScriptedInput(t, schema(t), versions[i]))];

        void Reveal(int batches)
        {
            foreach (var v in versions)
            {
                v.Count = batches;
            }

            foreach (var d in deltaInputs ?? [])
            {
                d.Cap = batches;
            }
        }
    }

    private static async Task<int> RunWalAsync(CrashSpec spec, Faults faults)
    {
        var w = CrashProgram.For(spec);
        var data = w.Batches(spec.Seed, spec.Batches);
        var every = spec.SnapshotEvery ?? 2;
        var program = SqlProgram.Compile(w.Statements, w.Views, ArrowSqlSnapshotCodecs.Instance);
        WalRecorder recorder;
        try
        {
            recorder = await WalRecorder.CreateAsync(program, new LocalTableFileSystem(spec.WalDir), new LocalTableFileSystem(spec.Store));
        }
        catch (Exception ex) when (faults.Full(ex))
        {
            // Opening writes too (a re-shard's rewrite, the WAL's manifest): a full disk there fails
            // like a commit, and the next start, with room again, opens the store.
            Out($"error restore {Describe(ex)}");
            await VerifyAsync(spec.Store, spec.WalDir);
            faults.Free();
            return ExitFaultedBatch;
        }
        catch (Exception ex)
        {
            Out($"error restore {Describe(ex)}");
            Console.Error.WriteLine(ex);
            return ExitRestoreFailed;
        }

        var tick = program.Circuit.TickCount;
        Out($"restored {tick}");
        if (tick % w.TicksPerBatch != 0)
        {
            Out($"error restore tick {tick} is not at a batch boundary");
            return ExitUnexpected;
        }

        for (var b = (int)(tick / w.TicksPerBatch); b < spec.Batches; b++)
        {
            try
            {
                for (var i = 0; i < w.Tables.Length; i++)
                {
                    program.Table(w.Tables[i]).Push(data[b][i]);
                    await recorder.StepAsync();
                }
            }
            catch (Exception ex) when (faults.Full(ex))
            {
                Out($"error drain {Describe(ex)}");
                await VerifyAsync(spec.Store, spec.WalDir);
                faults.Free(); // the operator makes room, then restarts the pipeline
                return ExitFaultedBatch;
            }

            Out($"drained {program.Circuit.TickCount}");
            if ((b + 1) % every != 0 && b != spec.Batches - 1)
            {
                continue;
            }

            try
            {
                await recorder.WriteSnapshotAsync();
            }
            catch (Exception ex) when (faults.Full(ex))
            {
                Out($"error commit {Describe(ex)}");
                await VerifyAsync(spec.Store, spec.WalDir);
                faults.Free();
                await recorder.WriteSnapshotAsync();
                if (spec.StopAfterRetry)
                {
                    Out($"committed {program.Circuit.TickCount}");
                    Out("stopped after retry");
                    return ExitDone;
                }
            }

            Out($"committed {program.Circuit.TickCount}");
        }

        await WriteDumpAsync(spec, w, v => Cells.Canonical(program.Outputs[v].CurrentView));
        return ExitDone;
    }

    private static async Task WriteDumpAsync(
        CrashSpec spec, CrashProgram program, Func<string, SortedDictionary<string, long>> view)
    {
        // Not through a LocalTableFileSystem: the dump is the harness's, not the engine's.
        LocalFileFaults.Mutating = null;
        var tmp = spec.Dump + ".tmp";
        await using (var writer = new StreamWriter(tmp))
        {
            program.Dump(writer, view);
        }

        File.Move(tmp, spec.Dump, overwrite: true);
        Out("done");
    }

    /// <param name="wal">A WAL configuration's WAL directory, verified as well; null otherwise.</param>
    private static async Task VerifyAsync(string store, string? wal = null)
    {
        var problems = new List<VerifyProblem>();
        if (wal is not null && Directory.Exists(wal))
        {
            problems.AddRange((await CheckpointVerifier.VerifyAsync(wal)).Problems);
        }

        // Before the first commit there is nothing to check: a restart starts from empty state, and
        // verify reports the failed first checkpoint's directory as uncommitted.
        var committed = File.Exists(Path.Combine(store, "current.txt"));
        if (committed)
        {
            problems.AddRange((await CheckpointVerifier.VerifyAsync(store)).Problems);
        }

        Out(problems.Count > 0
            ? "verify " + string.Join("; ", problems.Select(p => p.ToString()))
            : committed ? "verify ok" : "verify ok (nothing committed yet)");
    }

    /// <summary>A real read-only store: every directory and file under it loses its write bits. Unix only: on
    /// Windows no store is made read-only, so giving write access back has nothing to do.</summary>
    internal static void SetWritable(string root, bool writable)
    {
        if (OperatingSystem.IsWindows())
        {
            if (writable)
            {
                return;
            }

            throw new PlatformNotSupportedException("a read-only store is a chmod, Unix only");
        }

        const UnixFileMode write = UnixFileMode.UserWrite | UnixFileMode.GroupWrite | UnixFileMode.OtherWrite;
        // chmod needs ownership and search access, not write access to the parent: any order works.
        foreach (var e in Directory.EnumerateFileSystemEntries(root, "*", SearchOption.AllDirectories).Append(root).ToList())
        {
            try
            {
                var mode = File.GetUnixFileMode(e);
                File.SetUnixFileMode(e, writable ? mode | UnixFileMode.UserWrite : mode & ~write);
            }
            catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
            {
                // A background prune deleted it meanwhile.
            }
        }
    }

    /// <summary>Arm <see cref="CrashSpec.StepFaultTick"/>: one throw, on whichever worker's circuit
    /// reaches the point first.</summary>
    private static void StepFault(CrashSpec spec)
    {
        if (spec.StepFaultTick < 0)
        {
            return;
        }

        var fired = 0;
        StepFaults.Hook = (c, i, at) =>
        {
            if (at == StepFaultPoint.BeforeOperator && c.TickCount == spec.StepFaultTick
                && i == spec.StepFaultOp % c.Operators.Count && Interlocked.Exchange(ref fired, 1) == 0)
            {
                throw new InjectedStepFault($"injected at tick {spec.StepFaultTick}, operator {i} ({c.Operators[i].GetType().Name})");
            }
        };
    }

    private sealed class InjectedStepFault(string message) : Exception(message);

    /// <summary>A planned budget error: report it (phase, whether the runner is poisoned, the inner exception,
    /// each worker's position, the top operators and the message on one line), then exit.</summary>
    private static int Budget(DbspMemoryBudgetException ex, bool poisoned)
    {
        _at = "budget-report"; // the engine did report it: an out-of-memory from here is this method's
        var workers = string.Join(",", ex.Workers.Select(p => string.Create(CultureInfo.InvariantCulture, $"{p.Worker}:{p.Operator}:{p.OperatorName}:{p.View}:{p.State}")));
        var top = string.Join(",", ex.TopOperators.Select(o => string.Create(CultureInfo.InvariantCulture, $"{o.Name}/{o.View}/{o.ResidentBytes}")));
        Out(string.Create(CultureInfo.InvariantCulture, $"budget {ex.Phase} poisoned={poisoned} inner={ex.InnerException?.GetType().Name} workers={workers} top={top}"));
        Out("budget-message " + ex.Message.ReplaceLineEndings(" "));
        return ExitBudget;
    }

    // Held until the process ends: the kernel kills it in the checkpoint.
    private static readonly List<byte[]> Ballast = [];

    private static bool _ballastArmed;

    /// <summary>
    /// <see cref="CrashSpec.BallastBatch"/>, at a checkpoint file mutation after the marker: after a full
    /// collection, allocate managed arrays, touching every page, until the cgroup's free room is at most
    /// <see cref="CrashSpec.BallastFreeMiB"/> (each array at most half the room above the target), report it,
    /// then go on allocating until the kernel kills the process. Placed inside the checkpoint because a fill
    /// before it left the kill to the GC's timing: once in five CI runs the snapshot fit in memory the GC had
    /// freed, and the kill landed batches later. Returns only if no kill came (the test then fails).
    /// </summary>
    internal static void BallastInCheckpoint(CrashSpec spec, string at)
    {
        if (!Volatile.Read(ref _ballastArmed) || at.Contains(DbspNet.Persistence.OperationMarkers.Checkpoint, StringComparison.Ordinal))
        {
            return;
        }

        Volatile.Write(ref _ballastArmed, false);
        Out("ballast-at " + Path.GetFileName(at));
        FillBallast(spec);
        for (long more = 0; more < 8L << 30; more += 8 << 20)
        {
            var chunk = new byte[8 << 20];
            for (var i = 0; i < chunk.Length; i += 4096)
            {
                chunk[i] = 1;
            }

            Ballast.Add(chunk);
        }

        Out("error ballast 8 GiB past the fill and no kill");
    }

    private static void FillBallast(CrashSpec spec)
    {
        var dir = DbspNet.Core.Configuration.CgroupMemory.Directory;
        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        var target = (long)spec.BallastFreeMiB << 20;
        long held = 0, free;
        while ((free = DbspNet.Core.Configuration.CgroupMemory.FreeRoom(dir) ?? 0) > target + (1 << 20))
        {
            var chunk = new byte[(int)Math.Min(8 << 20, Math.Max(1 << 20, (free - target) / 2))];
            for (var i = 0; i < chunk.Length; i += 4096)
            {
                chunk[i] = 1;
            }

            Ballast.Add(chunk);
            held += chunk.Length;
        }

        Out(string.Create(CultureInfo.InvariantCulture, $"ballast {held >> 20} MiB free {free >> 20} MiB"));
    }

    /// <summary>Memory specs: the GC's view after a phase, for sizing (docs/design-memory-limits.md §6.5).</summary>
    private static void Mem(CrashSpec spec, string label)
    {
        if (spec.Memory is null)
        {
            return;
        }

        var info = GC.GetGCMemoryInfo();
        if (label == "start")
        {
            Out(string.Create(CultureInfo.InvariantCulture, $"heap {info.TotalAvailableMemoryBytes >> 20}"));
            Out("startup-warning " + (DbspNet.Core.Configuration.CgroupMemory.StartupWarning?.ReplaceLineEndings(" ") ?? "none"));
        }

        Out(string.Create(CultureInfo.InvariantCulture, $"mem {label} heapMiB={info.HeapSizeBytes >> 20} committedMiB={info.TotalCommittedBytes >> 20} promotedMiB={info.PromotedBytes >> 20} allocatedMiB={GC.GetTotalAllocatedBytes() >> 20}"));
    }

    internal static string Describe(Exception ex)
    {
        var root = ProgramOracle.Root(ex);
        var text = root.GetType().Name + ": " + root.Message.ReplaceLineEndings(" ");

        // engineered-wood reports a Delta commit whose write threw as "may or may not have been written", with the
        // write's failure (the full disk) only as its cause. That is right for a commit, so name the cause too. No
        // other wrapper is unwrapped: a full disk that surfaces as another error must still fail the test (#143).
        return root is global::EngineeredWood.DeltaLake.DeltaCommitStateUnknownException { InnerException: { } cause }
            ? text + " Caused by " + cause.GetType().Name + ": " + cause.Message.ReplaceLineEndings(" ")
            : text;
    }

    internal static void Out(string line)
    {
        lock (OutGate)
        {
            Console.Out.WriteLine(line);
            Console.Out.Flush();
        }
    }

    /// <summary>The spec's fault, applied at every local file mutation (any thread).</summary>
    private sealed class Faults(CrashSpec spec)
    {
        private readonly long[] _counts = new long[Enum.GetValues<MutationCategory>().Length];
        private long _all;
        private long _ofOp;
        private volatile bool _tripped;
        private volatile bool _freed;

        /// <summary>A full disk has failed a write (and space has not necessarily come back).</summary>
        public bool Tripped => _tripped;

        public void Free()
        {
            _freed = true;
            if (spec.Fault == CrashFault.RealFull && File.Exists(spec.Ballast))
            {
                File.Delete(spec.Ballast);
                Out("freed ballast");
            }
        }

        /// <summary>The error is the disk filling: injected, or on a real full volume.</summary>
        public bool Full(Exception ex)
        {
            // The error itself must be the full disk, even once the fault has tripped: another error
            // after it (with room again, or a different failure) is not excused by it.
            if (!NoSpace(ex))
            {
                return false;
            }

            if (_tripped)
            {
                return true;
            }

            if (spec.Fault != CrashFault.RealFull)
            {
                return false;
            }

            if (!_tripped)
            {
                _tripped = true;
                Out("fault full real ENOSPC");
            }

            return true;
        }

        private static bool NoSpace(Exception ex)
        {
            for (Exception? e = ex; e is not null; e = e.InnerException)
            {
                if (e is AggregateException agg && agg.InnerExceptions.Any(NoSpace))
                {
                    return true;
                }

                if (e is IOException && (e.HResult == 28 || e.Message.Contains("No space left", StringComparison.OrdinalIgnoreCase)))
                {
                    return true;
                }
            }

            return false;
        }

        public IEnumerable<(string Category, long N)> Counts() =>
            Enum.GetValues<MutationCategory>().Select(c => (c.ToString().ToLowerInvariant(), Interlocked.Read(ref _counts[(int)c])))
                .Append(("all", Interlocked.Read(ref _all)));

        public void OnMutation(LocalFileOp op, string fullPath)
        {
            var category = Classify(fullPath);
            if (category == MutationCategory.Checkpoint)
            {
                BallastInCheckpoint(spec, fullPath);
            }

            var inCategory = Interlocked.Increment(ref _counts[(int)category]);
            var all = Interlocked.Increment(ref _all);
            long? n = spec.Op is { } only && only != op ? null
                : spec.Op is not null && spec.Category == category ? Interlocked.Increment(ref _ofOp)
                : spec.Category is null ? all
                : spec.Category == category ? inCategory
                : null;
            switch (spec.Fault)
            {
                case CrashFault.Kill when n == spec.At:
                    Out($"fault kill {category} {n} {op} {Path.GetFileName(fullPath)}");
                    Process.GetCurrentProcess().Kill();
                    Thread.Sleep(Timeout.Infinite);
                    break;

                case CrashFault.Full when !_freed && IsWrite(op) && (_tripped || n >= spec.At):
                    if (!_tripped)
                    {
                        _tripped = true;
                        Out($"fault full {category} {n} {op} {Path.GetFileName(fullPath)}");
                    }

                    throw new IOException($"No space left on device : '{fullPath}' (injected)", 28);

                case CrashFault.Slow when op is LocalFileOp.Sync or LocalFileOp.WriteFileDurable:
                    Thread.Sleep(spec.SlowMs);
                    break;
            }
        }

        private static bool IsWrite(LocalFileOp op) =>
            op is LocalFileOp.Create or LocalFileOp.Write or LocalFileOp.Flush or LocalFileOp.Close
                or LocalFileOp.WriteFile or LocalFileOp.WriteFileDurable;

        private MutationCategory Classify(string fullPath)
        {
            if (Under(spec.Spill))
            {
                return MutationCategory.Spill;
            }

            if (Under(spec.WalDir))
            {
                return MutationCategory.Wal;
            }

            if (Under(spec.DeltaDir))
            {
                return fullPath.Contains($"{Path.DirectorySeparatorChar}_delta_log{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                    ? MutationCategory.DeltaLog
                    : MutationCategory.DeltaData;
            }

            if (!Under(spec.Store))
            {
                return MutationCategory.Other;
            }

            var rel = Path.GetRelativePath(spec.Store, fullPath).Replace('\\', '/');
            if (rel.StartsWith(TickJournalPrefix, StringComparison.Ordinal))
            {
                return MutationCategory.Journal;
            }

            // A background merge writes its output next to its chain's last run, as "<run>.c".
            return rel.StartsWith("runs/", StringComparison.Ordinal) && rel.EndsWith(".c", StringComparison.Ordinal)
                ? MutationCategory.Compaction
                : MutationCategory.Checkpoint;

            bool Under(string dir) =>
                dir.Length > 0 && fullPath.StartsWith(Path.GetFullPath(dir) + Path.DirectorySeparatorChar, StringComparison.Ordinal);
        }

        private static string TickJournalPrefix => TickJournal.Prefix;
    }
}

/// <summary>A list whose visible length the owner sets: a source whose later versions are hidden.</summary>
internal sealed class VisiblePrefix<T>(IReadOnlyList<T> all) : IReadOnlyList<T>
{
    public int Count { get; set; } = all.Count;

    public T this[int index] => index < Count ? all[index] : throw new ArgumentOutOfRangeException(nameof(index));

    public IEnumerator<T> GetEnumerator() => all.Take(Count).GetEnumerator();

    System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
}
