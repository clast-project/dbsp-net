// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Globalization;
using System.Text;

namespace DbspNet.Core.Circuit;

/// <summary>Where a worker (or a serial circuit) is in its step (docs/design-robustness.md, Phase 3,
/// "Hang detection").</summary>
[System.Text.Json.Serialization.JsonConverter(typeof(System.Text.Json.Serialization.JsonStringEnumConverter<WorkerState>))]
public enum WorkerState
{
    /// <summary>Between steps.</summary>
    Idle,

    /// <summary>Stepping an operator, or running a data-parallel job (ingest, egest).</summary>
    Running,

    /// <summary>Inside an exchange, waiting for its peers' buckets.</summary>
    AtExchange,

    /// <summary>Inside a data-parallel job's phase sync, waiting for its peers.</summary>
    AtPhaseSync,

    /// <summary>Finished the step or job, waiting for its peers to finish theirs.</summary>
    AtDone,
}

/// <summary>
/// Where one worker of a circuit is, as a hang dump or the server's <c>/stats</c> shows it.
/// </summary>
/// <param name="Worker">The worker's index (0 for a serial circuit).</param>
/// <param name="Tick">The tick it is stepping while inside an operator; otherwise (idle, finished, or in a
/// data-parallel job) the ticks it has completed.</param>
/// <param name="Operator">The index of the operator it is in, or -1 (before the first operator, or in a
/// data-parallel job).</param>
/// <param name="OperatorName">The operator's kind, or null.</param>
/// <param name="View">The view the operator was built for, or null.</param>
/// <param name="State">What it is doing there.</param>
/// <param name="Seconds">How long it has been in this state (for <see cref="WorkerState.Running"/>, since
/// its step or job began).</param>
public sealed record WorkerPosition(
    int Worker, long Tick, int Operator, string? OperatorName, string? View, WorkerState State, double Seconds)
{
    /// <summary>One line of a hang dump.</summary>
    public override string ToString()
    {
        var where = Operator < 0
            ? "before its first operator, or in a data-parallel job"
            : string.Create(CultureInfo.InvariantCulture, $"operator {Operator} {OperatorName}{(View is null ? "" : $" <{View}>")}");
        var what = State switch
        {
            WorkerState.Idle => "idle",
            WorkerState.Running => "running " + where,
            WorkerState.AtExchange => "waiting in the exchange of " + where,
            WorkerState.AtPhaseSync => "waiting in a phase sync of a data-parallel job",
            _ => "finished, waiting for its peers",
        };
        return string.Create(CultureInfo.InvariantCulture, $"worker {Worker}: tick {Tick}, {what}, for {Seconds:F1} s");
    }
}

/// <summary>
/// One worker's (or a serial circuit's) place in its step, written by the worker's own thread only:
/// the operator it is in, and the rendezvous it waits at. The hang watch reads it from the controlling
/// thread (<see cref="ParallelCircuit"/>), and <c>/stats</c> from any thread.
/// </summary>
/// <remarks>
/// <see cref="Version"/> moves on every change, so a reader that sees the same version twice saw no
/// progress. An operator boundary costs two plain stores and a volatile one. A wait is a sequence lock:
/// the version is odd while the record changes, so a reader can tell a wait it read whole from a torn one.
/// </remarks>
internal sealed class WorkerProgress
{
    [ThreadStatic]
    private static WorkerProgress? _current;

    private readonly RootCircuit _circuit;
    private int _version;
    private int _op = -1;
    private WorkerState _state;
    private WaitPoint? _waitPoint;
    private long _phase;
    private long _since = Stopwatch.GetTimestamp();

    internal WorkerProgress(RootCircuit circuit, WorkerIdentity worker)
    {
        _circuit = circuit;
        Worker = worker.GlobalId;
        LocalIndex = worker.LocalIndex;
    }

    /// <summary>The worker whose thread this is (a parallel worker's thread), or null.</summary>
    internal static WorkerProgress? Current
    {
        get => _current;
        set => _current = value;
    }

    /// <summary>The worker's global id, as a position reports it.</summary>
    internal int Worker { get; }

    /// <summary>Its index in this process: its slot in <see cref="Status"/>, and its replica.</summary>
    internal int LocalIndex { get; }

    // A parallel worker's status, as its circuit's hang watch sees it (ParallelCircuit's _status, shared).
    internal const int Running = 0;
    internal const int Finished = 1;
    internal const int Failed = 2;
    internal const int Abandoned = 3;

    /// <summary>The parallel circuit's per-worker status array (null: a serial circuit, or none yet).</summary>
    internal int[]? Status { get; set; }

    /// <summary>Moves on every change; even unless a wait is being recorded.</summary>
    internal int Version => Volatile.Read(ref _version);

    /// <summary>A step or job begins.</summary>
    internal void Begin()
    {
        _op = -1;
        _state = WorkerState.Running;
        _since = Stopwatch.GetTimestamp();
        Volatile.Write(ref _version, _version + 2);
    }

    /// <summary>The operator in flight now (-1: none), as the worker's own thread last wrote it.</summary>
    internal int OperatorIndex => _op;

    /// <summary>Operator <paramref name="op"/> is about to step.</summary>
    internal void Operator(int op)
    {
        _op = op;
        Volatile.Write(ref _version, _version + 2);
    }

    /// <summary>Between steps.</summary>
    internal void End()
    {
        _op = -1;
        _state = WorkerState.Idle;
        _since = Stopwatch.GetTimestamp();
        Volatile.Write(ref _version, _version + 2);
    }

    /// <summary>About to wait at <paramref name="point"/> (before arriving at it).</summary>
    internal void EnterWait(WorkerState state, WaitPoint point) => EnterWait(state, point, point.Phase);

    /// <summary>As <see cref="EnterWait(WorkerState, WaitPoint)"/>, for a wait that may be over already: with the phase it
    /// is live in, it is then never read as live.</summary>
    internal void EnterWait(WorkerState state, WaitPoint point, long phase)
    {
        Interlocked.Increment(ref _version); // odd: changing
        _phase = phase;
        _waitPoint = point;
        _state = state;
        _since = Stopwatch.GetTimestamp();
        Volatile.Write(ref _version, _version + 1); // even again
    }

    /// <summary>The wait returned (or threw).</summary>
    internal void ExitWait()
    {
        Interlocked.Increment(ref _version);
        _waitPoint = null;
        _state = WorkerState.Running;
        Volatile.Write(ref _version, _version + 1);
    }

    /// <summary>
    /// Pressure relief between the slices of a wait at <paramref name="point"/>
    /// (<see cref="DbspNet.Core.Operators.Stateful.Blocks.PressureRelief.WaitRelieving"/>): a freeze, which spills, so
    /// it may block like any operator. While it runs the worker is not waiting, so the hang watch can see
    /// it stall; at "done" it is running again, so the watch can abandon it. False: it was abandoned
    /// meanwhile, and must not wait again (a stuck worker left the barrier's participants).
    /// </summary>
    internal bool Relieve(DbspNet.Core.Operators.Stateful.Blocks.PressureRelief relief, WaitPoint point)
    {
        var state = _state;
        var phase = _phase;
        var status = Status;
        var finished = state == WorkerState.AtDone && status is not null;

        // At "done" the worker is Finished, or Failed (its CAS to Finished lost to its own failure). It
        // goes back to that, not to Finished: a Failed worker's peers, released by the abort, may still
        // read as waiting, and only Failed tells the deadlock rule so (HangWatch.Deadlock).
        var completed = finished ? Volatile.Read(ref status![LocalIndex]) : Running;
        ExitWait();
        if (finished)
        {
            Volatile.Write(ref status![LocalIndex], Running); // only this worker moves itself off Finished / Failed
        }

        StepFaults.InRelief(_circuit, _op);
        relief.AtBoundary();
        var now = status is null
            ? Running
            : finished
                ? Interlocked.CompareExchange(ref status[LocalIndex], completed, Running)
                : Volatile.Read(ref status[LocalIndex]);
        if (now == Abandoned)
        {
            return false;
        }

        // The same wait, so the phase it began in: one that is no barrier may have ended during the relief, and must
        // not read as live.
        EnterWait(state, point, phase);
        return true;
    }

    /// <summary>
    /// The wait this worker is in, read whole: null when it is not waiting, the read was torn, or the
    /// place it waits at has already moved on (the worker was released and has not yet said so).
    /// </summary>
    internal (WaitPoint Point, WorkerState State)? LiveWait()
    {
        var v1 = Volatile.Read(ref _version);
        if ((v1 & 1) != 0)
        {
            return null;
        }

        var point = _waitPoint;
        var phase = _phase;
        var state = _state;
        Interlocked.MemoryBarrier();
        if (Volatile.Read(ref _version) != v1 || point is null)
        {
            return null;
        }

        try
        {
            return point.Phase == phase ? (point, state) : null;
        }
        catch (ObjectDisposedException)
        {
            return null;
        }
    }

    /// <summary>A snapshot of where this worker is (loosely read: for a dump or <c>/stats</c>).</summary>
    internal WorkerPosition Position()
    {
        var op = _op;
        var state = _state;
        var ticks = _circuit.TickCount;
        var seconds = Stopwatch.GetElapsedTime(Volatile.Read(ref _since)).TotalSeconds;
        string? name = null;
        string? view = null;
        try
        {
            if (op >= 0 && op < _circuit.Operators.Count)
            {
                name = OperatorKind(_circuit.Operators[op]);
                view = _circuit.OperatorLabel(op);
            }
        }
        catch (ArgumentOutOfRangeException)
        {
            // An abandoned worker that returned dropped its replica's operators while this read them.
        }

        // A step in progress is on its next tick; finished (or idle, or in a job before the step) it
        // has the ticks it completed.
        var stepping = state is WorkerState.Running or WorkerState.AtExchange && op >= 0;
        return new WorkerPosition(Worker, stepping ? ticks + 1 : ticks, op, name, view, state, seconds);
    }

    internal static string OperatorKind(IOperator op)
    {
        if (op is IIntrospectable m)
        {
            return m.MetricName;
        }

        var name = op.GetType().Name;
        var tick = name.IndexOf('`');
        return tick >= 0 ? name[..tick] : name;
    }
}

/// <summary>
/// The parallel step's hang watch (docs/design-robustness.md, Phase 3, "Hang detection"). While a
/// parallel circuit's workers run a step or a job, the controlling thread waits for them in slices of
/// <see cref="SliceMs"/>, and between slices looks at every worker's <see cref="WorkerProgress"/>:
/// <list type="bullet">
/// <item>A <b>deadlock</b>: every worker waits, at rendezvous that are not all the same one (one worker
/// skipped an exchange its peers wait in, or finished while they wait). None can ever be released.
/// Always on; no timeout.</item>
/// <item>A <b>stall</b>: a worker that is not waiting made no progress (stayed in one operator) for
/// <c>DBSPNET_STALL_TIMEOUT_SECS</c>. Off unless that is set, as in Feldera, which has no hang
/// detection: a long operator looks the same.</item>
/// </list>
/// Either fails the step with <see cref="DbspHangException"/>, which poisons the circuit.
/// </summary>
internal static class HangWatch
{
    /// <summary>How often the controlling thread looks at its workers while it waits (ms). Tests lower it.</summary>
    internal static volatile int SliceMs = 100;

    /// <summary>The clock the stall timeout is measured on, in <see cref="Stopwatch"/> ticks. Tests
    /// replace it, so a stall is detected without waiting for it.</summary>
    internal static volatile Func<long> Now = Stopwatch.GetTimestamp;

    /// <summary>Tests: the stall timeout instead of the setting's (null: the setting).</summary>
    internal static TimeSpan? StallTimeoutOverride { get; set; }

    private static readonly TimeSpan? Configured =
        Configuration.DbspNetSettings.Current.StallTimeoutSecs is { } s ? TimeSpan.FromSeconds(s) : null;

    /// <summary>The stall timeout in force; null: never fail on a stall.</summary>
    internal static TimeSpan? StallTimeout => StallTimeoutOverride ?? Configured;

    /// <summary>Slices the controlling threads waited without their workers finishing (tests).</summary>
    internal static long Looks;

    /// <summary>Called with each hang's dump before the step fails (tests); null: nothing.</summary>
    internal static volatile Action<DbspHangException>? Detected;

    /// <summary>Tests: called between the deadlock rule's two passes; null: nothing.</summary>
    internal static volatile Action? BetweenPasses;

    /// <summary>
    /// A deadlock: every worker is in a live wait, not all at the same place, and none that something outside the circuit
    /// can end (<see cref="WaitPoint.EndsFromOutside"/>). Null: none.
    /// </summary>
    /// <remarks>
    /// The workers are read one after another, so one pass is no snapshot: worker 0 read at an exchange
    /// that then completes, and worker 1 read at "done" after it, look deadlocked. A second pass checks
    /// that every worker's version is unchanged and its wait still live: each was then in the wait it was
    /// first read in from before the second pass began (no wait point moves back), so all were at once.
    /// Allocates nothing when given <paramref name="versions"/>, one slot per worker for the first pass.
    /// </remarks>
    internal static string? Deadlock(WorkerProgress[] workers, int[]? versions = null)
    {
        WaitPoint? first = null;
        var mixed = false;
        versions ??= new int[workers.Length];
        for (var i = 0; i < workers.Length; i++)
        {
            versions[i] = workers[i].Version;
            if (workers[i].LiveWait() is not { } wait || wait.Point.EndsFromOutside)
            {
                return null;
            }

            if (first is null)
            {
                first = wait.Point;
            }
            else if (!ReferenceEquals(first, wait.Point))
            {
                mixed = true;
            }
        }

        if (!mixed)
        {
            return null;
        }

        BetweenPasses?.Invoke();
        // A worker that failed cancelled the abort before it went to "done", and the abort releases every
        // exchange and phase-sync wait: its peers still recorded there are released and on their way to
        // "done", not deadlocked (they say so only once their threads run again, which on a loaded machine
        // can outlast both passes). Read between the passes: a failed worker sets Failed before it waits,
        // and is Running for a moment when it relieves the pressure at "done", which only the second pass sees.
        foreach (var w in workers)
        {
            if (w.Status is { } status && Volatile.Read(ref status[w.LocalIndex]) == WorkerProgress.Failed)
            {
                return null;
            }
        }

        for (var i = 0; i < workers.Length; i++)
        {
            if (workers[i].LiveWait() is null || workers[i].Version != versions[i])
            {
                return null;
            }
        }

        return "every worker is waiting, at rendezvous that are not all the same one (a deadlock)";
    }

    /// <summary>A hang's message when there is no memory for its dump.</summary>
    internal const string OutOfMemoryMessage = "The parallel step hung (out of memory while describing it).";

    /// <summary>Tests: called before a hang's dump is formatted; null: nothing.</summary>
    internal static volatile Action? Dumping;

    /// <summary>Tests: called before a hung step's failures are gathered into one exception; null: nothing.</summary>
    internal static volatile Action? Aggregating;

    /// <summary>Format a hang's dump: the verdict, then every worker's position.</summary>
    internal static string Dump(string verdict, WorkerProgress[] workers)
    {
        Dumping?.Invoke();
        var sb = new StringBuilder();
        sb.Append(CultureInfo.InvariantCulture, $"The parallel step hung (W={workers.Length}): {verdict}.");
        foreach (var w in workers)
        {
            sb.Append("\n  ").Append(w.Position());
        }

        return sb.ToString();
    }
}

/// <summary>
/// A parallel step or job hung (docs/design-robustness.md, Phase 3, "Hang detection"): its workers
/// deadlocked, or one made no progress for <c>DBSPNET_STALL_TIMEOUT_SECS</c>. The message is the dump:
/// each worker's tick, operator and the rendezvous it waits at. The circuit is poisoned with this as its
/// fault; recover it like any failed step. A worker that never returned is abandoned (<see cref="Abandoned"/>).
/// </summary>
public sealed class DbspHangException : Exception
{
    public DbspHangException()
        : base("A parallel step hung.")
    {
    }

    public DbspHangException(string message)
        : base(message)
    {
    }

    public DbspHangException(string message, Exception? innerException)
        : base(message, innerException)
    {
    }

    // Room for every worker of the circuit, so that AlsoAbandoned allocates nothing.
    internal DbspHangException(string message, IReadOnlyList<WorkerPosition> workers, IReadOnlyList<int> abandoned, int capacity)
        : base(message)
    {
        Workers = workers;
        _abandoned = new List<int>(capacity);
        _abandoned.AddRange(abandoned);
    }

    private readonly List<int> _abandoned = [];

    /// <summary>A worker abandoned later in the same dispatch (a second stall, after the first hang).</summary>
    internal void AlsoAbandoned(IEnumerable<int> workers)
    {
        lock (_abandoned)
        {
            _abandoned.AddRange(workers);
        }
    }

    /// <summary>Every worker's position when the hang was detected; empty if there was no memory to record them.</summary>
    public IReadOnlyList<WorkerPosition> Workers { get; } = [];

    /// <summary>The workers the step stopped waiting for (a stall): their threads are left running, and
    /// exit if they ever return.</summary>
    public IReadOnlyList<int> Abandoned
    {
        get
        {
            lock (_abandoned)
            {
                return [.. _abandoned];
            }
        }
    }
}
