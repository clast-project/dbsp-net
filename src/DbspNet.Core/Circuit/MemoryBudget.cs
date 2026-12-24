// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text;
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit;

/// <summary>What a circuit was doing when it ran out of memory (docs/design-memory-limits.md, D1).</summary>
[System.Text.Json.Serialization.JsonConverter(typeof(System.Text.Json.Serialization.JsonStringEnumConverter<MemoryBudgetPhase>))]
public enum MemoryBudgetPhase
{
    /// <summary>Stepping its operators.</summary>
    Step,

    /// <summary>A data-parallel job on the workers (a parallel program's ingest or output decode).</summary>
    DataParallelJob,

    /// <summary>Pushing a source version into the circuit, before the step.</summary>
    Ingest,

    /// <summary>Writing a checkpoint.</summary>
    Checkpoint,

    /// <summary>Restoring from a checkpoint.</summary>
    Restore,

    /// <summary>
    /// Writing a view's output (docs/design-memory-limits.md §6.3). Unlike every other phase, this one does
    /// not poison: the write changed no engine state, and it is retried in place.
    /// </summary>
    OutputWrite,
}

/// <summary>One stateful operator in a memory-budget report or <c>/stats</c>: its resident-bytes estimate
/// (docs/design-memory-limits.md, D4), summed over a parallel circuit's workers.</summary>
/// <param name="Index">The operator's index in its circuit.</param>
/// <param name="Name">Its kind.</param>
/// <param name="View">The view it was built for, or null.</param>
/// <param name="Entries">Entries held, in memory or spilled: managed, in blocks and in spilled batches
/// (groups, for a managed or spine indexed trace).</param>
/// <param name="ResidentBytes">Estimated bytes in memory: blocks in memory plus managed entries times a
/// per-trace average.</param>
/// <param name="SpilledBytes">Bytes of its blocks not in memory, at the size they load at (uncompressed).</param>
public readonly record struct OperatorMemory(
    int Index, string Name, string? View, long Entries, long ResidentBytes, long SpilledBytes);

/// <summary>
/// A step, a checkpoint, a restore or an output write ran out of memory (docs/design-memory-limits.md, D1):
/// the runtime threw <see cref="OutOfMemoryException"/> (or <see cref="InsufficientMemoryException"/>), which
/// is <see cref="Exception.InnerException"/>. The message is the report of D4: each worker's operator in
/// flight, the largest operators by an estimate of their resident bytes, the heap figures and the
/// memory-pressure history. Except in an output write (<see cref="Phase"/> is
/// <see cref="MemoryBudgetPhase.OutputWrite"/>), the circuit is poisoned with this as its fault; recover it
/// like any failed step, though under the same memory settings it will likely fail again (D6). An output
/// write's budget error leaves the engine's state intact and poisons nothing: the write is retried in
/// place, and the report names the view (§6.3).
/// </summary>
public sealed class DbspMemoryBudgetException : Exception
{
    private readonly string _message;

    public DbspMemoryBudgetException()
        : this("Memory budget exceeded.")
    {
    }

    public DbspMemoryBudgetException(string message)
        : base(message)
    {
        _message = message;
    }

    public DbspMemoryBudgetException(string message, Exception? innerException)
        : base(message, innerException)
    {
        _message = message;
    }

    // From a filled report: format it, falling back to a preformatted message if formatting itself runs
    // out of memory. Nothing here holds the circuit, so a kept exception does not keep its state alive.
    internal DbspMemoryBudgetException(MemoryBudgetReport report, IReadOnlyList<RootCircuit> replicas, OutOfMemoryException inner)
        : base(null, inner)
    {
        Phase = report.Phase;
        View = report.View;
        ViewBytes = report.View is null ? null : report.ViewBytes;
        try
        {
            _message = report.Format(replicas, inner);
            Workers = report.Positions(replicas);
            TopOperators = report.TopOperators(replicas);
        }
#pragma warning disable CA1031 // whatever formatting throws (out of memory, or a bad operator label), the fallback stands
        catch (Exception)
#pragma warning restore CA1031
        {
            _message ??= report.FormatFallback();
        }
    }

    /// <inheritdoc />
    public override string Message => _message;

    /// <summary>What the circuit was doing. <see cref="MemoryBudgetPhase.OutputWrite"/> is the one phase that
    /// does not poison.</summary>
    public MemoryBudgetPhase Phase { get; }

    /// <summary>The view being written, in an output write's budget error; otherwise null.</summary>
    public string? View { get; }

    /// <summary>That view's bytes from the D4 estimate, in memory or spilled (a write loads them all), summed over
    /// the workers; null with no view.</summary>
    public long? ViewBytes { get; }

    /// <summary>Each worker's position when it failed (or finished); empty if the report could not be built.</summary>
    public IReadOnlyList<WorkerPosition> Workers { get; } = [];

    /// <summary>The largest operators by resident bytes (an estimate), largest first; empty if the report
    /// could not be built.</summary>
    public IReadOnlyList<OperatorMemory> TopOperators { get; } = [];

    /// <summary>What every budget error, and so every 409 after one, says about recovering (D6).</summary>
    internal const string RecoveryAdvice =
        "The circuit is poisoned. POST /recover (ProgramRunner.RecoverAsync) restores the last checkpoint, but under the "
        + "same memory settings it will likely fail the same way: raise the memory limit, or turn on spilling, first. "
        + "After a real out-of-memory a process restart is the safe recovery: a type whose static constructor failed "
        + "stays broken for the life of the process.";

    /// <summary>What an output write's budget error says instead (§6.3): nothing is poisoned, and recovery
    /// would not help (it resets the outputs, so the next write is a view's full write again).</summary>
    internal const string OutputWriteAdvice =
        "The engine's state is intact and nothing is poisoned: the write is retried in place by the next batch "
        + "(ProgramRunner.WriteOutputsAsync or RunBatchAsync; PipelineRunner's next drain or checkpoint, which writes first), "
        + "and no commit or checkpoint runs until a write succeeds. "
        + "A view's full write (a first incremental write, or a truncate write) streams one batch at a time (up to 1M rows "
        + "from blocks, 128K by rows, or 64 MiB of Arrow) with the output row index it builds; only a sink that cannot "
        + "stream, or a parallel view whose workers' counts must be summed, still takes the whole view in one call (issue #71). "
        + "Unless the pressure was passing, the retry under the same memory limit will likely fail again: raise the memory limit.";

    /// <summary>The advice for <paramref name="phase"/>.</summary>
    internal static string AdviceFor(MemoryBudgetPhase phase) =>
        phase == MemoryBudgetPhase.OutputWrite ? OutputWriteAdvice : RecoveryAdvice;
}

/// <summary>Where one circuit (a serial circuit, or one worker's replica) was when it faulted, written once
/// by the thread that caught the fault, before anything resets its position (docs/design-memory-limits.md, D4).</summary>
internal sealed class FaultSite
{
    internal const int OutOfMemory = 0;
    internal const int OtherFault = 1;
    internal const int Released = 2;

    private int _set;

    internal int Operator { get; private set; } = -1;

    internal long Tick { get; private set; }

    internal int Kind { get; private set; }

    internal bool Captured => Volatile.Read(ref _set) != 0;

    /// <summary>Record the position; the first capture wins.</summary>
    internal void Capture(int op, long tick, Exception fault)
    {
        if (Interlocked.CompareExchange(ref _set, 1, 0) != 0)
        {
            return;
        }

        Operator = op;
        Tick = tick;
        Kind = MemoryBudget.FindOutOfMemory(fault) is not null ? OutOfMemory
            : fault is OperationCanceledException ? Released
            : OtherFault;
    }
}

/// <summary>
/// The memory-budget report's slots (docs/design-memory-limits.md, D4), allocated with the circuit so that
/// filling them after an out-of-memory allocates nothing: each worker's captured position, the top
/// operators by resident bytes in arrays of fixed size, the heap figures and the pressure history.
/// <see cref="Format"/> then allocates the message; if that throws an out-of-memory,
/// <see cref="FormatFallback"/> writes the numbers into a buffer allocated up front.
/// </summary>
internal sealed class MemoryBudgetReport
{
    /// <summary>Operators the report lists.</summary>
    internal const int Top = 5;

    /// <summary>The message when even the fallback's string cannot be allocated: a literal, so no allocation,
    /// with the same recovery advice as every budget error (D6).</summary>
    internal const string OutOfMemoryMessage =
        "Memory budget exceeded (out of memory while reporting it). " + DbspMemoryBudgetException.RecoveryAdvice;

    /// <summary><see cref="OutOfMemoryMessage"/> for an output write, with its own advice (§6.3).</summary>
    internal const string OutputWriteOutOfMemoryMessage =
        "Memory budget exceeded writing an output (out of memory while reporting it). " + DbspMemoryBudgetException.OutputWriteAdvice;

    // The fallback message's writer and buffer, allocated when the first circuit is built (not at the failure).
    private static readonly FallbackWriter Fallback = new();
    private static readonly Lock FallbackGate = new();

    private readonly int[] _posOp;
    private readonly long[] _posTick;
    private readonly int[] _posKind;
    private readonly bool[] _posCaptured;

    private readonly int[] _topIndex = new int[Top];
    private readonly long[] _topEntries = new long[Top];
    private readonly long[] _topResident = new long[Top];
    private readonly long[] _topSpilled = new long[Top];
    private int _topCount;
    private int _stateful;
    private long _totalResident;
    private long _totalSpilled;

    private long _heapSize;
    private long _fragmented;
    private long _committed;
    private long _available;
    private bool _heapRead;

    private long _limit;
    private long _lastUsed;
    private long _peakUsed;
    private long _levelChanges;
    private long _pushes;
    private long _pushedEntries;
    private PressureLevel _level;

    internal MemoryBudgetReport(int workers)
    {
        // The fallback's writer is a static: touch it now, so its type initializer runs while there is
        // memory, not at the failure.
        _ = Fallback;
        _posOp = new int[workers];
        _posTick = new long[workers];
        _posKind = new int[workers];
        _posCaptured = new bool[workers];
    }

    internal MemoryBudgetPhase Phase { get; private set; }

    /// <summary>The view an output write was writing; null in any other phase.</summary>
    internal string? View { get; private set; }

    /// <summary>That view's resident-bytes estimate.</summary>
    internal long ViewBytes { get; private set; }

    /// <summary>The batch of a streamed full write in flight when the output write failed: its number (from 1; 0:
    /// none), rows and Arrow bytes (issue #71).</summary>
    internal (int Batch, int Rows, long Bytes) WritingBatch { get; private set; }

    /// <summary>
    /// Fill the slots for a failure in <paramref name="phase"/>: the heap figures, then (after the caller
    /// dropped the failed step's stream values) each replica's captured position and the top operators.
    /// Allocates nothing but the GC's memory-info read, which it does without if that fails.
    /// </summary>
    internal void Fill(MemoryBudgetPhase phase, IReadOnlyList<RootCircuit> replicas)
    {
        Phase = phase;
        View = null;
        ViewBytes = 0;
        WritingBatch = default;
        for (var w = 0; w < _posOp.Length && w < replicas.Count; w++)
        {
            var site = replicas[w].FaultSite;
            _posCaptured[w] = site.Captured;
            _posOp[w] = site.Operator;
            _posTick[w] = site.Captured ? site.Tick : replicas[w].TickCount;
            _posKind[w] = site.Kind;
        }

        FillTop(replicas);
    }

    /// <summary>
    /// Fill the slots for an output write of <paramref name="view"/> (§6.3): the view and its estimate, and the
    /// top operators, and the batch in flight of a streamed full write (<paramref name="writingBatch"/>; batch 0:
    /// none). No worker positions: no step was running. Allocates nothing.
    /// </summary>
    internal void FillOutputWrite(string view, long viewBytes, (int Batch, int Rows, long Bytes) writingBatch, IReadOnlyList<RootCircuit> replicas)
    {
        Phase = MemoryBudgetPhase.OutputWrite;
        View = view;
        ViewBytes = viewBytes;
        WritingBatch = writingBatch;
        Array.Clear(_posCaptured);
        FillTop(replicas);
    }

    /// <summary>The heap figures at the failure: the last collection's, and the pressure monitor's.</summary>
    internal void ReadHeap()
    {
        _limit = MemoryPressure.LimitBytesNoAlloc;
        _lastUsed = Interlocked.Read(ref MemoryPressure.LastUsedBytes);
        _peakUsed = Interlocked.Read(ref MemoryPressure.PeakUsedBytes);
        _levelChanges = Interlocked.Read(ref MemoryPressure.Changes);
        _pushes = Interlocked.Read(ref PressureRelief.Pushes);
        _pushedEntries = Interlocked.Read(ref PressureRelief.PushedEntries);
        _level = MemoryPressure.Current;
        try
        {
            var info = GC.GetGCMemoryInfo(GCKind.Any);
            _heapSize = info.HeapSizeBytes;
            _fragmented = info.FragmentedBytes;
            _committed = info.TotalCommittedBytes;
            _available = info.TotalAvailableMemoryBytes;
            _heapRead = true;
        }
        catch (OutOfMemoryException)
        {
            _heapRead = false;
        }
    }

    private void FillTop(IReadOnlyList<RootCircuit> replicas)
    {
        _topCount = 0;
        _stateful = 0;
        _totalResident = 0;
        _totalSpilled = 0;
        if (replicas.Count == 0)
        {
            return;
        }

        var ops = replicas[0].Operators;
        for (var i = 0; i < ops.Count; i++)
        {
            if (ops[i] is not IIntrospectable)
            {
                continue;
            }

            long entries = 0, resident = 0, spilled = 0;
            for (var w = 0; w < replicas.Count; w++)
            {
                var replicaOps = replicas[w].Operators;
                if (i >= replicaOps.Count || replicaOps[i] is not IIntrospectable m)
                {
                    continue;
                }

                try
                {
                    var e = m.Memory;
                    entries += e.Entries;
                    resident += e.ResidentBytes;
                    spilled += e.SpilledBytes;
                }
#pragma warning disable CA1031 // a report must not fail on one operator's estimate
                catch (Exception)
#pragma warning restore CA1031
                {
                }
            }

            _stateful++;
            _totalResident += resident;
            _totalSpilled += spilled;
            Insert(i, entries, resident, spilled);
        }
    }

    // Keep the Top largest by resident bytes, largest first.
    private void Insert(int index, long entries, long resident, long spilled)
    {
        var at = _topCount;
        while (at > 0 && _topResident[at - 1] < resident)
        {
            at--;
        }

        if (at >= Top)
        {
            return;
        }

        var last = Math.Min(_topCount, Top - 1);
        for (var j = last; j > at; j--)
        {
            _topIndex[j] = _topIndex[j - 1];
            _topEntries[j] = _topEntries[j - 1];
            _topResident[j] = _topResident[j - 1];
            _topSpilled[j] = _topSpilled[j - 1];
        }

        _topIndex[at] = index;
        _topEntries[at] = entries;
        _topResident[at] = resident;
        _topSpilled[at] = spilled;
        _topCount = Math.Min(_topCount + 1, Top);
    }

    /// <summary>The captured positions as <see cref="WorkerPosition"/>s (allocates).</summary>
    internal IReadOnlyList<WorkerPosition> Positions(IReadOnlyList<RootCircuit> replicas)
    {
        if (Phase == MemoryBudgetPhase.OutputWrite)
        {
            return [];
        }

        var list = new WorkerPosition[_posOp.Length];
        for (var w = 0; w < list.Length; w++)
        {
            var op = _posCaptured[w] ? _posOp[w] : -1;
            var (name, view) = Names(replicas, w, op);
            var state = !_posCaptured[w] ? WorkerState.AtDone : WorkerState.Running;
            list[w] = new WorkerPosition(w, _posTick[w], op, name, view, state, 0);
        }

        return list;
    }

    /// <summary>The top operators as <see cref="OperatorMemory"/> records (allocates).</summary>
    internal IReadOnlyList<OperatorMemory> TopOperators(IReadOnlyList<RootCircuit> replicas)
    {
        var list = new OperatorMemory[_topCount];
        for (var t = 0; t < _topCount; t++)
        {
            var (name, view) = Names(replicas, 0, _topIndex[t]);
            list[t] = new OperatorMemory(_topIndex[t], name ?? "?", view, _topEntries[t], _topResident[t], _topSpilled[t]);
        }

        return list;
    }

    private static (string? Name, string? View) Names(IReadOnlyList<RootCircuit> replicas, int worker, int op)
    {
        if (op < 0 || worker >= replicas.Count || op >= replicas[worker].Operators.Count)
        {
            return (null, null);
        }

        return (WorkerProgress.OperatorKind(replicas[worker].Operators[op]), replicas[worker].OperatorLabel(op));
    }

    private string What => Phase switch
    {
        MemoryBudgetPhase.Step => "a step",
        MemoryBudgetPhase.DataParallelJob => "a data-parallel job (ingest or output decode)",
        MemoryBudgetPhase.Ingest => "the ingest of a source version",
        MemoryBudgetPhase.Checkpoint => "a checkpoint",
        MemoryBudgetPhase.OutputWrite => "an output write",
        _ => "a restore",
    };

    private string Doing => Phase switch
    {
        MemoryBudgetPhase.Checkpoint => "saving",
        MemoryBudgetPhase.Restore => "loading",
        _ => "in",
    };

    /// <summary>The report (allocates; the caller falls back to <see cref="FormatFallback"/>).</summary>
    internal string Format(IReadOnlyList<RootCircuit> replicas, OutOfMemoryException inner)
    {
        var sb = new StringBuilder(2048);
        var inv = CultureInfo.InvariantCulture;
        sb.Append(inv, $"Memory budget exceeded during {What}: {inner.GetType().Name}: {inner.Message}");
        if (Phase == MemoryBudgetPhase.OutputWrite)
        {
            sb.Append(inv, $"\nThe view being written: <{View}>, {Bytes(ViewBytes)} in memory or spilled (an estimate from counts, summed over the workers).");
            if (WritingBatch.Batch > 0)
            {
                sb.Append(inv, $"\nIn flight: batch {WritingBatch.Batch} of its full write, streamed from its blocks one batch at a time: ");
                if (WritingBatch.Rows < 0)
                {
                    sb.Append("being built (its size is not known yet).");
                }
                else
                {
                    sb.Append(inv, $"{WritingBatch.Rows} rows, {Bytes(WritingBatch.Bytes)} of Arrow.");
                }
            }
        }
        else
        {
            sb.Append("\nWhere each worker was:");
        }

        for (var w = 0; Phase != MemoryBudgetPhase.OutputWrite && w < _posOp.Length; w++)
        {
            sb.Append(inv, $"\n  worker {w}: tick {_posTick[w]}, ");
            if (!_posCaptured[w])
            {
                sb.Append("finished its part");
                continue;
            }

            sb.Append(_posKind[w] switch
            {
                FaultSite.OutOfMemory => "out of memory ",
                FaultSite.Released => "stopped by the abort ",
                _ => "failed ",
            });
            var op = _posOp[w];
            if (op < 0)
            {
                sb.Append(Phase is MemoryBudgetPhase.Step ? "before its first operator" : "outside any operator");
            }
            else
            {
                var (name, view) = Names(replicas, w, op);
                sb.Append(inv, $"{Doing} operator {op} {name}");
                if (view is not null)
                {
                    sb.Append(inv, $" <{view}>");
                }
            }
        }

        sb.Append(inv, $"\nLargest operators by resident bytes (an estimate from counts: blocks in memory plus managed entries times a per-trace average; spilled apart), of {_stateful} stateful, {Bytes(_totalResident)} resident and {Bytes(_totalSpilled)} spilled in all");
        sb.Append(replicas.Count > 1 ? ", summed over the workers:" : ":");
        for (var t = 0; t < _topCount; t++)
        {
            var (name, view) = Names(replicas, 0, _topIndex[t]);
            sb.Append(inv, $"\n  [{_topIndex[t]}] {name}");
            if (view is not null)
            {
                sb.Append(inv, $" <{view}>");
            }

            sb.Append(inv, $": {Bytes(_topResident[t])} resident, {Bytes(_topSpilled[t])} spilled, {_topEntries[t]:N0} entries");
        }

        if (_heapRead)
        {
            sb.Append(inv, $"\nHeap at the last collection: {Bytes(Math.Max(0, _heapSize - _fragmented))} in use ({Bytes(_heapSize)} heap less {Bytes(_fragmented)} fragmented), {Bytes(_committed)} committed, {Bytes(_available)} available to the GC.");
        }

        sb.Append(inv, $"\nMemory pressure: limit {Bytes(_limit)}, level {_level}, {Bytes(_lastUsed)} in use at the last collection, peak {Bytes(_peakUsed)}; {_levelChanges} level changes, {_pushes} pushes freezing {_pushedEntries:N0} managed entries.");
        sb.Append('\n').Append(DbspMemoryBudgetException.AdviceFor(Phase));
        return sb.ToString();
    }

    private static string Bytes(long b) => b switch
    {
        >= 1L << 30 => string.Create(CultureInfo.InvariantCulture, $"{b / (double)(1L << 30):F2} GiB"),
        >= 1L << 20 => string.Create(CultureInfo.InvariantCulture, $"{b / (double)(1L << 20):F1} MiB"),
        >= 1L << 10 => string.Create(CultureInfo.InvariantCulture, $"{b / (double)(1L << 10):F1} KiB"),
        _ => string.Create(CultureInfo.InvariantCulture, $"{b} B"),
    };

    /// <summary>
    /// The report without formatting: the phase, operator indices and the captured numbers, written into a
    /// buffer allocated with the first circuit. Allocates only the string it returns; if even that fails,
    /// a constant message.
    /// </summary>
    internal string FormatFallback()
    {
        lock (FallbackGate)
        {
            // The details fill what the advice leaves: D6's advice is in every budget error's message, so it
            // is written last into space reserved for it, however many workers there are.
            var advice = DbspMemoryBudgetException.AdviceFor(Phase);
            var w = Fallback.Reset(reserve: advice.Length + Truncated.Length + 1);
            w.Put("Memory budget exceeded during ").Put(What)
                .Put(" (the full report ran out of memory too; operator indices and byte counts only).");
            if (Phase == MemoryBudgetPhase.OutputWrite)
            {
                w.Put(" View <").Put(View ?? "?").Put("> ").Put(ViewBytes).Put(" B;");
                if (WritingBatch.Batch > 0)
                {
                    w.Put(" batch ").Put(WritingBatch.Batch);
                    if (WritingBatch.Rows < 0)
                    {
                        w.Put(" building;");
                    }
                    else
                    {
                        w.Put(' ').Put(WritingBatch.Rows).Put(" rows ").Put(WritingBatch.Bytes).Put(" B;");
                    }
                }
            }
            else
            {
                w.Put(" Workers:");
            }

            for (var i = 0; Phase != MemoryBudgetPhase.OutputWrite && i < _posOp.Length; i++)
            {
                w.Put(" w").Put(i).Put(_posCaptured[i] ? " op " : " done").Put(_posCaptured[i] ? _posOp[i] : -1).Put(" tick ").Put(_posTick[i]).Put(';');
            }

            w.Put(" Largest by resident bytes:");
            for (var t = 0; t < _topCount; t++)
            {
                w.Put(" op ").Put(_topIndex[t]).Put(' ').Put(_topResident[t]).Put(" B (spilled ").Put(_topSpilled[t]).Put(" B);");
            }

            w.Put(" Heap ").Put(_heapSize).Put(" B, fragmented ").Put(_fragmented).Put(" B, committed ").Put(_committed)
                .Put(" B; pressure limit ").Put(_limit).Put(" B, peak used ").Put(_peakUsed).Put(" B, ")
                .Put(_levelChanges).Put(" level changes, ").Put(_pushes).Put(" pushes.");
            w.Unreserve();
            if (w.Overflowed)
            {
                w.Put(Truncated);
            }

            w.Put(' ').Put(advice);
            try
            {
                return new string(w.Buffer, 0, w.Length);
            }
            catch (OutOfMemoryException)
            {
                return Phase == MemoryBudgetPhase.OutputWrite ? OutputWriteOutOfMemoryMessage : OutOfMemoryMessage;
            }
        }
    }

    // Writes into the fixed buffer, dropping what does not fit; allocates nothing. One instance, used
    // under FallbackGate.
    private const string Truncated = " (truncated)";

    // Writes into the fixed buffer up to a limit, dropping what does not fit (and noting that it did);
    // allocates nothing. Reset reserves room at the end for what must always fit; Unreserve releases it.
    // One instance, used under FallbackGate.
    internal sealed class FallbackWriter
    {
        internal const int Capacity = 4096;

        private readonly char[] _buffer = new char[Capacity];
        private int _limit = Capacity;

        public int Length { get; private set; }

        public bool Overflowed { get; private set; }

        public char[] Buffer => _buffer;

        public FallbackWriter Reset(int reserve)
        {
            Length = 0;
            Overflowed = false;
            _limit = Math.Max(0, Capacity - reserve);
            return this;
        }

        public void Unreserve() => _limit = Capacity;

        public FallbackWriter Put(string s)
        {
            var n = Math.Min(s.Length, _limit - Length);
            Overflowed |= n < s.Length;
            s.AsSpan(0, n).CopyTo(_buffer.AsSpan(Length));
            Length += n;
            return this;
        }

        public FallbackWriter Put(char c)
        {
            if (Length < _limit)
            {
                _buffer[Length++] = c;
            }
            else
            {
                Overflowed = true;
            }

            return this;
        }

        public FallbackWriter Put(long v)
        {
            if (v.TryFormat(_buffer.AsSpan(Length, _limit - Length), out var written, default, CultureInfo.InvariantCulture))
            {
                Length += written;
            }
            else
            {
                Overflowed = true;
            }

            return this;
        }
    }
}

/// <summary>Turning a caught out-of-memory into a <see cref="DbspMemoryBudgetException"/> (docs/design-memory-limits.md, D1, D4).</summary>
internal static class MemoryBudget
{
    /// <summary>Tests: called with each budget error before it is thrown; null: nothing.</summary>
    internal static volatile Action<DbspMemoryBudgetException>? Raised;

    /// <summary>
    /// The out-of-memory in <paramref name="e"/>: itself, or one wrapped in an <see cref="AggregateException"/>
    /// (a <c>Parallel.For</c> inside an operator, a join of concurrent saves) or as another exception's inner
    /// (a type initializer that ran out of memory). Not inside a budget error (already mapped), a poisoned
    /// refusal or a hang. Allocates nothing.
    /// </summary>
    /// <remarks>A hang anywhere in the tree wins: a hung step's aggregate also holds its other workers'
    /// failures, an out-of-memory among them, but a report would read (and release the streams of) replicas
    /// an abandoned worker may still be running in. So a tree holding a hang has no out-of-memory to map.</remarks>
    internal static OutOfMemoryException? FindOutOfMemory(Exception? e) => HasHang(e, 0) ? null : Find(e, 0);

    private static bool HasHang(Exception? e, int depth)
    {
        if (e is null || depth > 8)
        {
            return false;
        }

        if (e is DbspHangException)
        {
            return true;
        }

        if (e is AggregateException aggregate)
        {
            var inner = aggregate.InnerExceptions;
            for (var i = 0; i < inner.Count; i++)
            {
                if (HasHang(inner[i], depth + 1))
                {
                    return true;
                }
            }

            return false;
        }

        return HasHang(e.InnerException, depth + 1);
    }

    private static OutOfMemoryException? Find(Exception? e, int depth)
    {
        if (e is null || depth > 8 || e is DbspMemoryBudgetException or DbspPoisonedException or DbspHangException)
        {
            return null;
        }

        if (e is OutOfMemoryException oom)
        {
            return oom;
        }

        if (e is AggregateException aggregate)
        {
            var inner = aggregate.InnerExceptions;
            for (var i = 0; i < inner.Count; i++)
            {
                if (Find(inner[i], depth + 1) is { } found)
                {
                    return found;
                }
            }

            return null;
        }

        return Find(e.InnerException, depth + 1);
    }

    /// <summary>
    /// After a join of concurrent tasks failed: rethrow an out-of-memory any of them hit, so it is mapped
    /// and poisons even when another task's exception (an <see cref="System.IO.IOException"/>, which alone
    /// would leave a checkpoint retryable) is the one the await surfaced. Returns when none did. Call it in a
    /// catch's body, never its filter: reading <see cref="Task.Exception"/> allocates, and an out-of-memory
    /// in a filter is swallowed (the filter is just false), where in the body it propagates and is mapped.
    /// </summary>
    /// <summary>One task's <see cref="RethrowOutOfMemory(IReadOnlyList{Task})"/>.</summary>
    internal static void RethrowOutOfMemory(Task task)
    {
        if (task.IsFaulted && FindOutOfMemory(task.Exception) is { } oom)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(oom).Throw();
        }
    }

    internal static void RethrowOutOfMemory(IReadOnlyList<Task> tasks)
    {
        for (var i = 0; i < tasks.Count; i++)
        {
            if (tasks[i].IsFaulted && FindOutOfMemory(tasks[i].Exception) is { } oom)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(oom).Throw();
            }
        }
    }

    /// <summary>Every stateful operator's estimate summed over <paramref name="replicas"/>, largest
    /// resident first (allocates: for <c>/stats</c>, not a failure).</summary>
    internal static IReadOnlyList<OperatorMemory> Collect(IReadOnlyList<RootCircuit> replicas)
    {
        var list = new List<OperatorMemory>();
        if (replicas.Count == 0)
        {
            return list;
        }

        var ops = replicas[0].Operators;
        for (var i = 0; i < ops.Count; i++)
        {
            if (ops[i] is not IIntrospectable)
            {
                continue;
            }

            var sum = default(MemoryEstimate);
            foreach (var replica in replicas)
            {
                if (i < replica.Operators.Count && replica.Operators[i] is IIntrospectable m)
                {
                    sum += m.Memory;
                }
            }

            list.Add(new OperatorMemory(
                i, WorkerProgress.OperatorKind(ops[i]), replicas[0].OperatorLabel(i), sum.Entries, sum.ResidentBytes, sum.SpilledBytes));
        }

        list.Sort(static (a, b) => b.ResidentBytes.CompareTo(a.ResidentBytes));
        return list;
    }

    /// <summary>
    /// Build the budget error for <paramref name="oom"/> over <paramref name="replicas"/> (one, for a serial
    /// circuit): read the heap figures, drop the failed step's stream values (nothing reads a poisoned
    /// circuit's streams again), fill the preallocated <paramref name="report"/>, and format it. If even the
    /// exception cannot be allocated, or building it throws anything else, null: the caller poisons with
    /// and rethrows the original. Never throws, so no caller is left unpoisoned by its own report.
    /// </summary>
    internal static DbspMemoryBudgetException? Exceeded(
        MemoryBudgetPhase phase, OutOfMemoryException oom, IReadOnlyList<RootCircuit> replicas, MemoryBudgetReport report)
    {
        // An output write's is built by OutputExceeded, which drops no stream values.
        System.Diagnostics.Debug.Assert(phase != MemoryBudgetPhase.OutputWrite, "use OutputExceeded");

        try
        {
            report.ReadHeap();
            for (var w = 0; w < replicas.Count; w++)
            {
                replicas[w].DropStepValues();
            }

            report.Fill(phase, replicas);
            var budget = new DbspMemoryBudgetException(report, replicas, oom);
            Raised?.Invoke(budget);
            return budget;
        }
#pragma warning disable CA1031 // the report is best effort: the caller's original fault must still poison
        catch (Exception)
#pragma warning restore CA1031
        {
            return null;
        }
    }

    /// <summary>
    /// Build an output write's budget error (docs/design-memory-limits.md §6.3) for <paramref name="oom"/> while
    /// writing <paramref name="view"/>, of an estimated <paramref name="viewBytes"/>: the heap figures, the view
    /// and the top operators. Unlike <see cref="Exceeded"/>, it drops no stream values and poisons nothing: the
    /// circuit is between steps, and its state stays in use. Null if even the exception cannot be allocated, or
    /// building it throws anything else (the caller rethrows the original). Never throws.
    /// </summary>
    internal static DbspMemoryBudgetException? OutputExceeded(
        OutOfMemoryException oom, string view, long viewBytes, (int Batch, int Rows, long Bytes) writingBatch,
        IReadOnlyList<RootCircuit> replicas, MemoryBudgetReport report)
    {
        try
        {
            report.ReadHeap();
            report.FillOutputWrite(view, viewBytes, writingBatch, replicas);
            var budget = new DbspMemoryBudgetException(report, replicas, oom);
            Raised?.Invoke(budget);
            return budget;
        }
#pragma warning disable CA1031 // the report is best effort: the caller rethrows the original
        catch (Exception)
#pragma warning restore CA1031
        {
            return null;
        }
    }
}
