// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit;

/// <summary>
/// A complete DBSP circuit. Construct via <see cref="Build"/>, feed input
/// via <see cref="InputHandle{T}"/>s, advance time one tick at a time via
/// <see cref="Step"/>, read results via <see cref="OutputHandle{T}"/>s.
/// </summary>
/// <remarks>
/// v1 supports only the <em>root</em> (non-nested, non-feedback) circuit.
/// Nested/child circuits for recursive queries are deferred — see
/// <c>docs/skipped.md</c>.
///
/// A circuit is single-threaded per <see cref="Step"/>. External threads may
/// <see cref="InputHandle{T}.Push"/> at any time; pushes are serialized with
/// step execution by a single lock at the root (<see cref="SyncRoot"/>).
/// </remarks>
public sealed class RootCircuit
{
    private readonly List<IInputCommit> _inputs = [];
    private readonly List<IOperator> _operators = [];
    private readonly List<string?> _operatorLabels = [];

    /// <summary>
    /// Label applied to every operator registered while it is set — the compiler
    /// sets it to the SQL view being compiled so a profile can attribute each
    /// operator to its view. <see langword="null"/> = unlabeled.
    /// </summary>
    internal string? CurrentBuildLabel { get; set; }

    /// <summary>
    /// Identifies the whole plan the circuit was compiled from, constants included
    /// (<c>DbspNet.Sql.Plan.PlanFingerprint</c>). A snapshot records it and a restore refuses one whose
    /// value differs: the operator types alone cannot tell two queries apart. The SQL compilers set
    /// it, to the same value whatever the worker count; a circuit built by hand has none (recorded and
    /// compared as absent).
    /// </summary>
    internal string? PlanFingerprint { get; set; }

    /// <summary>
    /// The release stamps of other builds whose state this circuit's was restored from under the
    /// development override (<c>DBSPNET_ACCEPT_STAMP</c>), oldest first. Its own snapshots carry them
    /// on, so the origin of the state is not lost at the next checkpoint.
    /// </summary>
    internal IReadOnlyList<string> AcceptedStamps { get; set; } = [];

    // Per-operator compile tags (docs/research-shared-arrangements-delta-joins.md §5 Phase 0): null
    // until a compiler first sets CurrentBuildTag, so an untagged build allocates nothing.
    private List<object?>? _operatorTags;
    private object? _currentBuildTag;

    /// <summary>
    /// Measurement-only: an opaque compile-time tag (the SQL compiler sets the plan node it is
    /// compiling) recorded against every operator registered while it is set, so a state census can
    /// map each stateful operator back to what it was built for. Never read on the step path.
    /// </summary>
    internal object? CurrentBuildTag
    {
        get => _currentBuildTag;
        set
        {
            if (_operatorTags is null && value is not null)
            {
                _operatorTags = new List<object?>(_operators.Count + 64);
                for (var i = 0; i < _operators.Count; i++)
                {
                    _operatorTags.Add(null);
                }
            }

            _currentBuildTag = value;
        }
    }

    /// <summary>The <see cref="CurrentBuildTag"/> an operator was registered under, if any.</summary>
    internal object? OperatorTag(int index) =>
        _operatorTags is { } tags && index >= 0 && index < tags.Count ? tags[index] : null;
    private Dictionary<string, object>? _namedPorts;
    private long _tickCount;
    private long _logicalTime = long.MinValue;
    private long _lastStepTicks;
    private long[]? _opCumTicks;
    private long[]? _opCumAlloc;
    private long[]? _opCumPause;
    private StepProfiler.OperatorSink? _opExchange;

    /// <summary>
    /// When set, <see cref="Step"/> times each operator individually and
    /// accumulates per-operator wall-clock into an internal buffer, readable via
    /// <see cref="CollectOperatorProfile"/>. Opt-in localization aid (the extra
    /// <c>GetTimestamp</c> per operator per tick perturbs the measured step, so
    /// leave it off for headline timing). Set before the first profiled
    /// <see cref="Step"/>.
    /// </summary>
    public bool ProfileOperators { get; set; }

    internal object SyncRoot { get; } = new();

    /// <summary>Number of times <see cref="Step"/> has completed.</summary>
    public long TickCount => Interlocked.Read(ref _tickCount);

    /// <summary>
    /// The current logical time — the value <c>NOW()</c> resolves to inside
    /// temporal filters — in microseconds since the Unix epoch, the same unit
    /// as a <c>TIMESTAMP</c> value. The host advances it via
    /// <see cref="AdvanceTime"/> before a <see cref="Step"/>; it is never read
    /// from the wall clock, so replay is deterministic.
    /// <see cref="long.MinValue"/> means "not yet set" (logical −∞): a temporal
    /// filter admits nothing until the host has advanced the clock at least once.
    /// </summary>
    public long LogicalTime => Interlocked.Read(ref _logicalTime);

    /// <summary>
    /// The logical clock exposed as a read-only <see cref="IFrontier"/>, for
    /// temporal-filter operators that advance with it (and, in time, for
    /// unification with LATENESS frontiers — the clock <em>is</em> a watermark).
    /// Its <see cref="IFrontier.Value"/> tracks <see cref="LogicalTime"/> live.
    /// </summary>
    public IFrontier Clock => _clock ??= new ClockFrontier(this);

    private ClockFrontier? _clock;

    private sealed class ClockFrontier(RootCircuit owner) : IFrontier
    {
        public long Value => owner.LogicalTime;
    }

    /// <summary>
    /// Advance the logical clock to <paramref name="microsSinceEpoch"/>
    /// (microseconds since the Unix epoch). Call before <see cref="Step"/> so
    /// the tick's temporal filters see the new "now". The clock is a watermark:
    /// it must be monotone non-decreasing — a backward move would make
    /// already-emitted retractions unsound — so a value below the current one
    /// throws. Re-setting the same value is allowed (a tick where no logical
    /// time passed).
    /// </summary>
    public void AdvanceTime(long microsSinceEpoch)
    {
        lock (SyncRoot)
        {
            var current = _logicalTime;
            if (current != long.MinValue && microsSinceEpoch < current)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(microsSinceEpoch),
                    microsSinceEpoch,
                    $"logical clock must be monotone non-decreasing; current is {current}");
            }

            Interlocked.Exchange(ref _logicalTime, microsSinceEpoch);
        }
    }

    /// <summary>
    /// Restore the logical clock to an absolute value when loading a snapshot.
    /// Mirrors <see cref="RestoreTickCount"/>: a snapshot represents end-of-tick
    /// T, so the clock jumps to the value it held then rather than restarting at
    /// "unset". Not for general use — callers must guarantee operator state is
    /// consistent with the supplied time.
    /// </summary>
    internal void RestoreLogicalTime(long value)
    {
        lock (SyncRoot)
        {
            Interlocked.Exchange(ref _logicalTime, value);
        }
    }

    /// <summary>
    /// Restore the tick counter to an absolute value. Used by the
    /// persistence layer when loading a snapshot — the snapshot
    /// represents end-of-tick T, so the circuit's tick counter should
    /// jump to T rather than restart from zero. Not for general use:
    /// callers must guarantee the circuit's operator state is consistent
    /// with the supplied tick count.
    /// </summary>
    internal void RestoreTickCount(long value)
    {
        lock (SyncRoot)
        {
            Interlocked.Exchange(ref _tickCount, value);
        }
    }

    internal void AddInput(IInputCommit input)
    {
        _inputs.Add(input);
    }

    // The output and integrated-view handles built for this circuit (inputs are in _inputs), detached
    // by DropState. Built once; null until the first.
    private List<IDetachablePort>? _ports;

    internal void AddPort(IDetachablePort port) => (_ports ??= []).Add(port);

    internal void AddOperator(IOperator op)
    {
        _operators.Add(op);
        _operatorLabels.Add(CurrentBuildLabel);
        _operatorTags?.Add(_currentBuildTag);
    }

    /// <summary>
    /// Register an input or output handle under a stable, build-independent
    /// <paramref name="name"/>. The name is a logical identity for a circuit
    /// port: because <see cref="Build"/> runs the same constructor closure for
    /// every replica, the same name resolves to "the same logical port" on
    /// every replica — which is how <see cref="ParallelCircuit"/> reaches each
    /// worker's copy of an input/output without relying on closure capture.
    /// Names are optional and unused by a plain single circuit; duplicates
    /// within one circuit are a build error.
    /// </summary>
    internal void RegisterNamedPort(string name, object port)
    {
        _namedPorts ??= [];
        if (!_namedPorts.TryAdd(name, port))
        {
            throw new ArgumentException(
                $"A circuit port named '{name}' is already registered.", nameof(name));
        }
    }

    /// <summary>
    /// Look up a port previously registered via <see cref="RegisterNamedPort"/>,
    /// or <see langword="null"/> if no port carries that name.
    /// </summary>
    internal object? FindNamedPort(string name) =>
        _namedPorts is not null && _namedPorts.TryGetValue(name, out var port) ? port : null;

    /// <summary>
    /// Operators registered with this circuit, in topological-/registration-
    /// order. Exposed for the persistence layer to enumerate snapshottable
    /// operators; operator positions in this list serve as stable ids
    /// (paired with an operator fingerprint that catches structural drift).
    /// </summary>
    internal IReadOnlyList<IOperator> Operators => _operators;

    /// <summary>
    /// Wall-clock duration of the most recent <see cref="Step"/> (the operator
    /// firing loop only, not input commit), for per-tick throughput tracking.
    /// <see cref="TimeSpan.Zero"/> before the first step.
    /// </summary>
    public TimeSpan LastStepDuration =>
        new(Interlocked.Read(ref _lastStepTicks) * TimeSpan.TicksPerSecond / System.Diagnostics.Stopwatch.Frequency);

    /// <summary>
    /// Raw <see cref="System.Diagnostics.Stopwatch"/> ticks of the most recent
    /// <see cref="Step"/>, before the lossy conversion to <see cref="TimeSpan"/>.
    /// Used by the per-worker <see cref="StepProfiler"/> so its phase totals and
    /// the step total share one tick scale.
    /// </summary>
    internal long LastStepRawTicks => Interlocked.Read(ref _lastStepTicks);

    /// <summary>
    /// Snapshot per-operator runtime metrics (state size, last-tick output size,
    /// GC frontier and cumulative GC drops) for every stateful operator, in
    /// registration order. Opt-in observability: call it whenever you want a
    /// reading — e.g. after a <see cref="Step"/> to watch trace state shrink as a
    /// LATENESS / clock frontier advances. Stateless operators are omitted. The
    /// read is O(operators) plus each operator's own cost (O(1) for flat traces;
    /// O(state) for a spine trace, which materialises to count).
    /// </summary>
    public IReadOnlyList<OperatorStat> CollectStats()
    {
        var stats = new List<OperatorStat>();
        for (var i = 0; i < _operators.Count; i++)
        {
            if (_operators[i] is IIntrospectable m)
            {
                var memory = m.Memory;
                stats.Add(new OperatorStat(
                    i, m.MetricName, m.RetainedRows, m.LastOutputRows, m.GcFrontier, m.GcDroppedTotal,
                    memory.ResidentBytes, memory.SpilledBytes, OperatorLabel(i)));
            }
        }

        return stats;
    }

    /// <summary>The stateful operators' resident-bytes estimates, largest first (docs/design-memory-limits.md,
    /// D4): cheap, from counts, never a heap walk. Read between steps.</summary>
    public IReadOnlyList<OperatorMemory> CollectMemory() => MemoryBudget.Collect(_self);

    /// <summary>
    /// Build a circuit by running <paramref name="configure"/> against a
    /// builder. The builder's methods register inputs, outputs and operators
    /// with this circuit.
    /// </summary>
    public static RootCircuit Build(Action<CircuitBuilder> configure) => Build(configure, parallel: null);

    /// <summary>
    /// Build a circuit replica for a <see cref="ParallelCircuit"/>, threading the
    /// per-replica <paramref name="parallel"/> context so the builder can wire
    /// this replica's <c>exchange</c> operators to their worker identity and
    /// shared coordinators. With a <see langword="null"/> context (the public
    /// overload) exchanges degrade to the identity.
    /// </summary>
    internal static RootCircuit Build(Action<CircuitBuilder> configure, ParallelBuildContext? parallel)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var circuit = new RootCircuit();
        circuit.Progress = new WorkerProgress(circuit, parallel?.Identity ?? default);
        circuit.IsReplica = parallel is not null;
        circuit._self = [circuit];
        configure(new CircuitBuilder(circuit, parallel));
        return circuit;
    }

    /// <summary>
    /// Advance the circuit by one logical tick. The tick atomically:
    /// (1) commits all queued input pushes,
    /// (2) fires every operator in topological order,
    /// (3) exposes the outputs via their <see cref="OutputHandle{T}"/>s.
    /// </summary>
    public void Step()
    {
        lock (SyncRoot)
        {
            ThrowIfPoisoned();
            Progress.Begin();
            try
            {
                foreach (var input in _inputs)
                {
                    input.Commit();
                }

                var start = System.Diagnostics.Stopwatch.GetTimestamp();
                StepOperators();

                Interlocked.Exchange(ref _lastStepTicks, System.Diagnostics.Stopwatch.GetTimestamp() - start);
                Interlocked.Increment(ref _tickCount);
            }
            catch (Exception e)
            {
                // Fail-stop (docs/design-robustness.md, Phase 3): the operators before the fault have
                // stepped and the rest have not, and the tick's input is consumed. No later step or
                // checkpoint may run on that state. Where it failed is recorded first (D4).
                CaptureFaultSite(e);

                // Out of memory: the budget error, with its report (docs/design-memory-limits.md, D1). A
                // parallel replica's is built by its ParallelCircuit, over every worker.
                if (!IsReplica && MemoryBudget.FindOutOfMemory(e) is { } oom
                    && MemoryBudget.Exceeded(MemoryBudgetPhase.Step, oom, _self, _budgetReport) is { } budget)
                {
                    _fault = budget;
                    throw budget;
                }

                _fault = e;
                throw;
            }
            finally
            {
                if (StepFaults.Hook is not null)
                {
                    StepFaults.EndStep();
                }

                // A failed step stays where it failed, for the dump; a healthy one is idle.
                if (_fault is null)
                {
                    Progress.End();
                }
            }
        }
    }

    private Exception? _fault;

    // The memory-budget report's slots (docs/design-memory-limits.md, D4), allocated with the circuit, and
    // this circuit as the one-replica list the report reads.
    private readonly MemoryBudgetReport _budgetReport = new(1);
    private RootCircuit[] _self = [];

    /// <summary>A replica of a <see cref="ParallelCircuit"/>, which builds the memory-budget report over
    /// all its workers.</summary>
    internal bool IsReplica { get; private set; }

    /// <summary>Where this circuit was when a step, checkpoint or restore of it faulted (D4).</summary>
    internal FaultSite FaultSite { get; } = new();

    /// <summary>Record where this circuit's step is, as its own thread last wrote it, for a fault's report:
    /// before anything resets the position.</summary>
    internal void CaptureFaultSite(Exception fault)
    {
        var op = Progress.OperatorIndex;
        FaultSite.Capture(op, op >= 0 ? TickCount + 1 : TickCount, fault);
    }

    /// <summary>
    /// A checkpoint, restore or ingest of this (serial) circuit ran out of memory: poison it with the budget
    /// error, and return that for the caller to throw (docs/design-memory-limits.md, D1, D3). Null when even
    /// the exception could not be allocated: the caller rethrows the original, and the circuit is poisoned
    /// with that.
    /// </summary>
    internal DbspMemoryBudgetException? BudgetExceeded(MemoryBudgetPhase phase, OutOfMemoryException oom)
    {
        var budget = MemoryBudget.Exceeded(phase, oom, _self, _budgetReport);
        Interlocked.CompareExchange(ref _fault, (Exception?)budget ?? oom, null);
        return budget;
    }

    /// <summary>
    /// An output write of <paramref name="view"/> ran out of memory (docs/design-memory-limits.md §6.3): the
    /// budget error naming the view, its estimate and the largest operators, without poisoning this circuit or
    /// dropping its stream values. Null when even the exception could not be allocated.
    /// </summary>
    internal DbspMemoryBudgetException? OutputBudgetExceeded(
        OutOfMemoryException oom, string view, long viewBytes, (int Batch, int Rows, long Bytes) writingBatch = default) =>
        MemoryBudget.OutputExceeded(oom, view, viewBytes, writingBatch, _self, _budgetReport);

    /// <summary>Poison this circuit with <paramref name="fault"/> (the first fault wins).</summary>
    internal void Poison(Exception fault) => Interlocked.CompareExchange(ref _fault, fault, null);

    // The first tick in flight, if it is one: a failed first tick's streams are released through its
    // readers, as no plan exists yet. Cleared when the tick completes.
    private StreamRelease.FirstTick? _firstTickInFlight;

    /// <summary>
    /// After a failed step (docs/design-memory-limits.md, D4): drop every forward stream's value, so the
    /// failed step's deltas are no longer rooted through <see cref="Stream{T}.Current"/>. The circuit is
    /// poisoned, so nothing reads them again. Allocates nothing. With stream release off there is no plan,
    /// and the values stay.
    /// </summary>
    internal void DropStepValues()
    {
        try
        {
            if (_release is { } plan)
            {
                foreach (var streams in plan)
                {
                    foreach (var stream in streams)
                    {
                        stream.Release();
                    }
                }
            }
            else if (_firstTickInFlight is { } first)
            {
                foreach (var stream in first.Readers.ByStream.Keys)
                {
                    // Not an input's or output's handle stream, which a host reads.
                    if (!stream.Pinned)
                    {
                        stream.Release();
                    }
                }
            }
        }
#pragma warning disable CA1031 // best effort: the report still follows
        catch (Exception)
#pragma warning restore CA1031
        {
        }
    }

    /// <summary>Where this circuit is in its step (docs/design-robustness.md, Phase 3, "Hang
    /// detection"): written at each operator boundary, read by the hang watch and <c>/stats</c>.</summary>
    internal WorkerProgress Progress { get; private set; } = null!;

    /// <summary>Where this circuit is now: the operator it steps, or idle (read from any thread).</summary>
    public WorkerPosition Position => Progress.Position();

    /// <summary>
    /// A disposed parallel program with an abandoned worker (docs/design-robustness.md, Phase 3, "Hang
    /// detection"): forget this healthy replica's operators, and with them its state, so a port of it
    /// still held on the stuck worker's stack (a job's closure) keeps only this shell. Never steps again.
    /// </summary>
    internal void DropState()
    {
        // Handles first: one held elsewhere (an output's or a view's job closure, an ingest's) reaches its
        // operator or stream directly, not through this list.
        foreach (var input in _inputs)
        {
            ((IDetachablePort)input).Detach();
        }

        foreach (var port in _ports ?? [])
        {
            port.Detach();
        }

        _ports = null;
        _operators.Clear();
        _operatorLabels.Clear();
        _operatorTags = null;
        _inputs.Clear();
        _namedPorts = null;
        _release = null;
    }

    /// <summary>The exception a step threw, which poisoned this circuit; null while it is healthy.
    /// A poisoned circuit refuses to step or be checkpointed; restore a new one instead.</summary>
    public Exception? Fault => _fault;

    /// <summary>Throw <see cref="DbspPoisonedException"/> if a step of this circuit has failed.</summary>
    public void ThrowIfPoisoned()
    {
        if (_fault is { } fault)
        {
            throw DbspPoisonedException.After("The circuit", fault);
        }
    }

    /// <summary>Diagnostics only (docs/design-bounded-memory.md §5.3 step 0): called after each
    /// operator of a step, profiled or not, and after its consumed streams are released, with the
    /// operator's index in <see cref="Operators"/>. A census inside one huge tick needs it.</summary>
    internal static Action<RootCircuit, int>? AfterOperatorStep { get; set; }

    // The release plan (docs/design-bounded-memory.md §3b): built after the first tick, once the
    // first tick's writes have named every stream's producer.
    private List<IReleasableStream>[]? _release;
    private bool _learning;

    // High pressure's push (docs/design-bounded-memory.md §5.28): the traces this circuit's operators
    // left managed levels in, frozen at an operator boundary once per pressure epoch.
    private readonly PressureRelief _relief = new();

    /// <summary>This circuit's pressure relief (tests).</summary>
    internal PressureRelief Relief => _relief;

    private void StepOperators()
    {
        var outerRelief = PressureRelief.Current;
        PressureRelief.Current = _relief;
        try
        {
            StepOperatorsCore();
        }
        finally
        {
            PressureRelief.Current = outerRelief;
            if (StepSpillProfile.Enabled)
            {
                StepSpillProfile.CurrentOp = -1;
            }
        }
    }

    // One firing loop for profiled and unprofiled steps (issue #77). Profiling only wraps each
    // operator's own step (StepOperatorProfiled); what runs between operators — the release plan, the
    // first tick's reader bookkeeping, high pressure's push and the diagnostics hook — runs in both, and
    // is kept out of the operator's numbers: it is not the cost of the operator that happened to step
    // just before it.
    private void StepOperatorsCore()
    {
        var profiled = ProfileOperators;
        if (profiled)
        {
            _opCumTicks ??= new long[_operators.Count];
            _opCumAlloc ??= new long[_operators.Count];
            _opCumPause ??= new long[_operators.Count];
            _opExchange ??= new StepProfiler.OperatorSink(_operators.Count);
        }

        var release = StreamRelease.Enabled;
        var plan = release ? _release : null;
        var first = release && plan is null && !_learning
            ? new StreamRelease.FirstTick(StreamRelease.ScanReaders(_operators), _operators.Count)
            : null;
        first?.QueueInputs();
        var outerFirst = StreamRelease.CurrentFirstTick;
        if (release)
        {
            StreamRelease.CurrentFirstTick = first;
            _firstTickInFlight = first;
        }

        try
        {
            for (var i = 0; i < _operators.Count; i++)
            {
                if (release)
                {
                    StreamRelease.CurrentOp = i;
                }

                if (StepSpillProfile.Enabled)
                {
                    StepSpillProfile.CurrentOp = i;
                }

                Progress.Operator(i);
                StepFaults.BeforeOperator(this, i);
                if (profiled)
                {
                    StepOperatorProfiled(i);
                }
                else
                {
                    _operators[i].Step();
                }

                if (plan is not null)
                {
                    foreach (var s in plan[i])
                    {
                        s.Release();
                    }
                }
                else
                {
                    first?.After(i);
                }

                _relief.AtBoundary();
                AfterOperatorStep?.Invoke(this, i);
            }
        }
        finally
        {
            if (release)
            {
                StreamRelease.CurrentOp = -1;
                StreamRelease.CurrentFirstTick = outerFirst;
            }
        }

        if (!release)
        {
            return;
        }

        _firstTickInFlight = null;
        if (first is not null)
        {
            StreamRelease.ReleasedInFirstTick = first.Released;
        }

        if (plan is null && !_learning)
        {
            _learning = true;
            _release = StreamRelease.Plan(_operators, first?.Readers);
        }
    }

    // One operator's step, measured — one GetTimestamp each side, accumulated into _opCumTicks (and
    // the allocation and pause counters) by registration index. Only reached when ProfileOperators is
    // set.
    private void StepOperatorProfiled(int i)
    {
        // Alloc delta is thread-local; the engine step is a serial foreach on
        // this thread, so the per-op attribution is exact (no cross-thread GC
        // leakage between successive ops).
        var a0 = GC.GetAllocatedBytesForCurrentThread();
        var p0 = GC.GetTotalPauseDuration().Ticks;
        var t0 = System.Diagnostics.Stopwatch.GetTimestamp();

        var outerSink = StepProfiler.CurrentOperator;
        _opExchange!.Index = i;
        StepProfiler.CurrentOperator = _opExchange;
        if (AllocCensus.Enabled)
        {
            AllocCensus.CurrentOp = i;
        }

        try
        {
            _operators[i].Step();
        }
        finally
        {
            StepProfiler.CurrentOperator = outerSink;
            if (AllocCensus.Enabled)
            {
                AllocCensus.CurrentOp = -1;
            }
        }

        var t1 = System.Diagnostics.Stopwatch.GetTimestamp();
        _opCumTicks![i] += t1 - t0;
        _opCumAlloc![i] += GC.GetAllocatedBytesForCurrentThread() - a0;
        if (AllocCensus.Enabled)
        {
            AllocCensus.Op(i, t0, t1);
        }

        _opCumPause![i] += GC.GetTotalPauseDuration().Ticks - p0;
    }

    /// <summary>
    /// Zero the per-operator cumulative timers, so the next run of profiled
    /// <see cref="Step"/>s starts fresh. Call at the start of a batch to get a
    /// per-batch (rather than since-creation) operator profile.
    /// </summary>
    public void ResetOperatorProfile()
    {
        if (_opCumTicks is not null)
        {
            System.Array.Clear(_opCumTicks);
        }

        if (_opCumAlloc is not null)
        {
            System.Array.Clear(_opCumAlloc);
        }

        if (_opCumPause is not null)
        {
            System.Array.Clear(_opCumPause);
        }

        _opExchange?.Clear();
    }

    /// <summary>
    /// Per-operator cumulative wall-clock across every profiled <see cref="Step"/>
    /// so far, one entry per registered operator, in registration order. Requires
    /// <see cref="ProfileOperators"/> to have been set before stepping; returns an
    /// empty list otherwise. Pairs each operator's total time with its type label
    /// and (for stateful operators) its retained- and last-output-row counts, so a
    /// caller can rank the circuit's hot operators after a batch.
    /// </summary>
    /// <summary>The view an operator was built for (<see cref="CurrentBuildLabel"/>), if any.</summary>
    internal string? OperatorLabel(int index) =>
        index >= 0 && index < _operatorLabels.Count ? _operatorLabels[index] : null;

    /// <summary>
    /// Measurement-only: the managed bytes each stateful operator retains, split by the operator
    /// field they hang off (a join's left and right traces apart), by a deep walk of the object
    /// graph (<see cref="StateFootprint"/>). Slow and allocating: once, after a batch, never on a
    /// timed path (docs/research-shared-arrangements-delta-joins.md §5 Phase 0).
    /// </summary>
    /// <param name="byType">Also split each part by runtime type (<see cref="StatePart.Types"/>).</param>
    public IReadOnlyList<OperatorFootprint> CollectStateFootprint(bool byType = false)
    {
        lock (SyncRoot)
        {
            return StateFootprint.Collect(_operators, OperatorLabel, byType);
        }
    }

    public IReadOnlyList<OperatorProfile> CollectOperatorProfile()
    {
        if (_opCumTicks is null)
        {
            return System.Array.Empty<OperatorProfile>();
        }

        var freq = System.Diagnostics.Stopwatch.Frequency;
        var profiles = new List<OperatorProfile>(_operators.Count);
        for (var i = 0; i < _operators.Count; i++)
        {
            var op = _operators[i];
            var ms = _opCumTicks[i] * 1000.0 / freq;
            var alloc = _opCumAlloc is not null ? _opCumAlloc[i] : 0L;
            var label = i < _operatorLabels.Count ? _operatorLabels[i] : null;
            var waitMs = _opExchange is not null ? _opExchange.WaitTicks[i] * 1000.0 / freq : 0;
            var splitRows = _opExchange?.SplitRows[i] ?? 0;
            var gatherRows = _opExchange?.GatherRows[i] ?? 0;
            var pauseMs = _opCumPause is not null ? _opCumPause[i] / (double)TimeSpan.TicksPerMillisecond : 0;
            var phases = ExchangePhases(i, freq);
            if (op is IIntrospectable m)
            {
                profiles.Add(new OperatorProfile(i, m.MetricName, ms, m.RetainedRows, m.LastOutputRows, label, alloc, waitMs, splitRows, gatherRows, pauseMs, phases));
            }
            else
            {
                var name = op.GetType().Name;
                var tick = name.IndexOf('`');
                if (tick >= 0)
                {
                    name = name[..tick];
                }

                profiles.Add(new OperatorProfile(i, name, ms, -1, -1, label, alloc, waitMs, splitRows, gatherRows, pauseMs, phases));
            }
        }

        return profiles;
    }

    // The exchange sub-phase costs of operator i, or null if it recorded none.
    private PhaseCost[]? ExchangePhases(int i, long freq)
    {
        if (_opExchange is not { } sink)
        {
            return null;
        }

        PhaseCost[]? phases = null;
        for (var p = 0; p < StepProfiler.XPhases; p++)
        {
            var at = (i * StepProfiler.XPhases) + p;
            if (sink.PhaseTicks[at] == 0 && sink.PhaseAlloc[at] == 0)
            {
                continue;
            }

            phases ??= new PhaseCost[StepProfiler.XPhases];
            phases[p] = new PhaseCost(
                sink.PhaseTicks[at] * 1000.0 / freq,
                sink.PhaseAlloc[at],
                sink.PhasePause[at] / (double)TimeSpan.TicksPerMillisecond);
        }

        return phases;
    }
}
