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

    /// <summary>Where the final views go (<see cref="CrashWorkload.Dump"/>).</summary>
    public string Dump { get; init; } = string.Empty;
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
/// <para>Exit codes: 0 done (or stopped as asked); 3 a batch failed under an injected fault (the next
/// start recovers); 5 an error no fault explains; 6 the restore failed; SIGKILL, 137.</para>
/// </remarks>
internal static class CrashChild
{
    public const int ExitDone = 0;
    public const int ExitFaultedBatch = 3;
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

    private static async Task<int> RunRunnerAsync(CrashSpec spec, Faults faults)
    {
        var data = CrashWorkload.Batches(spec.Seed, spec.Batches);
        var tables = CrashWorkload.Tables;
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
        ProgramRunner runner;
        long tick;
        try
        {
            if (spec.Workers > 1)
            {
                if (!SqlProgram.TryCompileParallel(CrashWorkload.Statements, CrashWorkload.Views, spec.Workers, out parallel, ArrowSqlSnapshotCodecs.Instance))
                {
                    Out("error compile the parallel compile refused the workload");
                    return ExitUnexpected;
                }

                runner = await ProgramRunner.CreateAsync(parallel!, Inputs(t => parallel!.Inputs[t].Schema), outputs, store, policy);
                await store.ReshardAsync(parallel!);
            }
            else
            {
                serial = SqlProgram.Compile(CrashWorkload.Statements, CrashWorkload.Views, ArrowSqlSnapshotCodecs.Instance);
                runner = await ProgramRunner.CreateAsync(serial, Inputs(t => serial.Inputs[t].Schema), outputs, store, policy);
            }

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
        catch (Exception ex)
        {
            Out($"error restore {Describe(ex)}");
            Console.Error.WriteLine(ex);
            return ExitRestoreFailed;
        }

        Out($"restored {tick}");
        if (tick % CrashWorkload.TicksPerBatch != 0)
        {
            Out($"error restore tick {tick} is not at a batch boundary");
            return ExitUnexpected;
        }

        var start = (int)(tick / CrashWorkload.TicksPerBatch);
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
                await runner.DrainAsync();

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
                if (recovered % CrashWorkload.TicksPerBatch != 0)
                {
                    Out($"error recover tick {recovered} is not at a batch boundary");
                    return ExitUnexpected;
                }

                b = (int)(recovered / CrashWorkload.TicksPerBatch) - 1;
                continue;
            }

            var readOnlyAtCommit = readOnly && !spec.Delta;
            if (readOnlyAtCommit)
            {
                SetWritable(spec.Store, false);
            }

            try
            {
                await runner.CommitBatchAsync();
                if (readOnlyAtCommit)
                {
                    Out("error commit-not-refused a commit to a read-only store succeeded");
                    SetWritable(spec.Store, true);
                    return ExitUnexpected;
                }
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
        await WriteDumpAsync(spec, CrashWorkload.Dump(v => Cells.Canonical(runner.ParallelProgram is { } p ? p.Outputs[v].CurrentView : runner.Program!.Outputs[v].CurrentView)));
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
        var data = CrashWorkload.Batches(spec.Seed, spec.Batches);
        var every = spec.SnapshotEvery ?? 2;
        var program = SqlProgram.Compile(CrashWorkload.Statements, CrashWorkload.Views, ArrowSqlSnapshotCodecs.Instance);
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
        if (tick % CrashWorkload.TicksPerBatch != 0)
        {
            Out($"error restore tick {tick} is not at a batch boundary");
            return ExitUnexpected;
        }

        for (var b = (int)(tick / CrashWorkload.TicksPerBatch); b < spec.Batches; b++)
        {
            try
            {
                for (var i = 0; i < CrashWorkload.Tables.Length; i++)
                {
                    program.Table(CrashWorkload.Tables[i]).Push(data[b][i]);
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

        await WriteDumpAsync(spec, CrashWorkload.Dump(v => Cells.Canonical(program.Outputs[v].CurrentView)));
        return ExitDone;
    }

    private static async Task WriteDumpAsync(CrashSpec spec, string dump)
    {
        // Not through a LocalTableFileSystem: the dump is the harness's, not the engine's.
        LocalFileFaults.Mutating = null;
        var tmp = spec.Dump + ".tmp";
        await File.WriteAllTextAsync(tmp, dump);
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

    /// <summary>A real read-only store: every directory and file under it loses its write bits.</summary>
    internal static void SetWritable(string root, bool writable)
    {
        if (OperatingSystem.IsWindows())
        {
            throw new PlatformNotSupportedException("the crash loops run on Unix");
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

    internal static string Describe(Exception ex)
    {
        var root = ProgramOracle.Root(ex);
        return root.GetType().Name + ": " + root.Message.ReplaceLineEndings(" ");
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
