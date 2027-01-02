// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit;

/// <summary>
/// A data-parallel SPMD driver: <c>W</c> identical replicas of one circuit, each
/// owning a dedicated thread, advanced together one tick at a time.
/// </summary>
/// <remarks>
/// <para>
/// The model is Feldera's: instantiate the whole circuit <c>W</c> times — once
/// per worker — by running the same constructor closure through
/// <see cref="RootCircuit.Build"/>, then process a disjoint partition of the
/// data on each replica. Because the closure is pure and operator state is
/// isolated per circuit, the <c>W</c> replicas share nothing during a tick;
/// replication is "free" and the operators are reused unchanged. Merging the
/// replicas' outputs (Z-set union) reconstructs the single-worker result, so
/// correctness is independent of <c>W</c>.
/// </para>
/// <para>
/// This is Phase 1 — the driver only. It coordinates <c>W</c> replicas through
/// a per-tick barrier; it does <em>not</em> yet split inputs or gather outputs
/// (sharded I/O) or shuffle between replicas (the <c>exchange</c> operator).
/// Until those land, each replica runs fully independently over whatever data
/// the host pushes to <em>its</em> copy of an input — reach a worker's copy of
/// a named port via <see cref="WorkerInput{T}"/> / <see cref="WorkerOutput{T}"/>.
/// </para>
/// <para>
/// Threading: each replica runs on its own long-lived background thread parked
/// on a shared barrier. <see cref="Step"/> releases all workers, then blocks
/// until every one has finished its tick. As a special case <c>W == 1</c> spawns
/// no thread and steps inline on the caller — the single-threaded hot path is
/// preserved byte-for-byte. The driver itself never reads the wall clock, so a
/// run is as deterministic as the underlying circuit.
/// </para>
/// </remarks>
public sealed class ParallelCircuit : IDisposable
{
    private readonly RootCircuit[] _replicas;
    private readonly WorkerProgress[] _progress;
    private readonly int[] _status;

    // The hang watch's records, the driver's alone, allocated with the circuit: a look runs while the workers do,
    // so it must not need memory (issue #144). Each worker's version when last seen to move, and when that was; the
    // deadlock rule's versions; and whether the worker, abandoned, has left the barrier.
    private readonly int[] _seen;
    private readonly long[] _since;
    private readonly int[] _versions;
    private readonly bool[] _left;

    // For a hang whose workers hold the heap: the workers a look gives up on, and the exception to fail with when
    // the dump, or its exception, cannot be allocated. Blocked workers free nothing, so a retry might never succeed.
    private readonly List<int> _leaving;
    private readonly DbspHangException _hangWithoutDump;
    private readonly IReadOnlyList<IExchange> _exchanges;

    /// <summary>The build's exchanges, by id (tests).</summary>
    internal IReadOnlyList<IExchange> Exchanges => _exchanges;

    // What made them, when they send bytes; null when they hand over objects.
    private readonly IExchangeFactory? _factory;
    private readonly IReadOnlyList<PlanFact> _exchangeFacts;
    private bool _admitted;

    // The step boundary's two sides (docs/design-distributed.md, D8(c)): this process's collectives, and the control
    // plane's combine over every process, of which there is one.
    private readonly BoundaryCombiner _combiner;

    /// <summary>This process's step-boundary collectives (tests, benchmarks).</summary>
    internal StepBoundary Boundary { get; }

    private readonly CancellationTokenSource _abort;
    private readonly Thread[]? _threads;
    private readonly Barrier? _barrier;
    private readonly BarrierWait? _doneWait; // _barrier, as a worker waits at it
    private readonly Barrier? _workerBarrier;
    private readonly IPhaseSync? _phaseSync;
    private readonly Action<int> _stepJob;
    private readonly Exception?[] _stepErrors;
    private volatile Action<int>? _job;
    private volatile bool _stopping;
    private Exception? _fault;

    // Why something outside this circuit aborted it; null while nothing has. The lock is against Dispose.
    private Exception? _aborted;
    private readonly Lock _abortLock = new();
    private DbspHangException? _hang;

    // The memory-budget report's slots, allocated with the circuit (docs/design-memory-limits.md, D4).
    private readonly MemoryBudgetReport _budgetReport;
    private int _abandoned;
    private long _finalTick;
    private long _finalTime;
    private bool _disposed;

    // The exchange census's id for this circuit (docs/design-distributed.md, I0.1); 0 when it is off.
    private readonly int _census;

    // A worker's status in the current dispatch (docs/design-robustness.md, Phase 3, "Hang detection"):
    // the worker moves it from Running when its job ends, the hang watch to Abandoned when it gives up on
    // the worker. Whichever moves it first wins, so an abandoned worker never touches the driver again.
    private const int Running = WorkerProgress.Running;
    private const int Finished = WorkerProgress.Finished;
    private const int Failed = WorkerProgress.Failed;
    private const int Abandoned = WorkerProgress.Abandoned;

    private static long s_abandonedAlive;

    private ParallelCircuit(
        ExecutionShape shape,
        RootCircuit[] replicas,
        IReadOnlyList<IExchange> exchanges,
        StepBoundary boundary,
        CancellationTokenSource abort,
        IExchangeFactory? factory,
        IReadOnlyList<PlanFact> exchangeFacts)
    {
        Shape = shape;
        _factory = factory;
        _exchangeFacts = exchangeFacts;
        _replicas = replicas;
        _exchanges = exchanges;
        Boundary = boundary;
        _combiner = new BoundaryCombiner(boundary.Kinds, processes: 1);
        _abort = abort;
        _stepErrors = new Exception?[replicas.Length];
        _budgetReport = new MemoryBudgetReport(replicas.Length);
        _progress = replicas.Select(r => r.Progress).ToArray();
        _status = new int[replicas.Length];
        _seen = new int[replicas.Length];
        _since = new long[replicas.Length];
        _versions = new int[replicas.Length];
        _left = new bool[replicas.Length];
        _leaving = new List<int>(replicas.Length);
        _hangWithoutDump = new DbspHangException(HangWatch.OutOfMemoryMessage, [], [], replicas.Length);
        foreach (var progress in _progress)
        {
            progress.Status = _status; // a worker in pressure relief at "done" can be abandoned
        }
        _stepJob = StepJob;
        if (ExchangeCensus.Enabled)
        {
            _census = ExchangeCensus.NextCircuit();
            ExchangeCensus.BeginCircuit(_census, shape.Workers, exchanges, replicas[0].Operators);
        }

        if (replicas.Length == 1 && shape.IsWhole)
        {
            // Single worker: no thread, no barrier — Step runs inline so the
            // hot path is identical to a plain RootCircuit. (One worker of a larger
            // circuit has a thread like any other: it waits for the other processes, so
            // it needs the hang watch, the pressure relief and the abort.)
            _threads = null;
            _barrier = null;
            return;
        }

        // W + 1 participants: the W workers plus the controlling thread that
        // calls Step. Each tick is two rendezvous — "go" then "done" — so the
        // controller and workers stay in lockstep with no scheduler.
        _barrier = new Barrier(replicas.Length + 1);
        _doneWait = new BarrierWait(_barrier);

        // A workers-only barrier (the controller is not a participant) lets a
        // RunDataParallel job rendezvous its W workers between phases — e.g. the
        // encode→scatter boundary of a parallel ingest. It is abort-aware (the
        // same CancellationToken the exchange uses) so a worker that throws in an
        // early phase releases its peers instead of stranding them.
        _workerBarrier = new Barrier(replicas.Length);
        _phaseSync = new WorkerPhaseSync(_workerBarrier, replicas, _abort.Token);
        _threads = new Thread[replicas.Length];
        for (var w = 0; w < replicas.Length; w++)
        {
            var worker = w;
            var thread = new Thread(() => WorkerLoop(worker))
            {
                IsBackground = true,
                Name = $"DbspWorker-{worker}",
            };
            _threads[w] = thread;
            thread.Start();
        }
    }

    /// <summary>
    /// Build <paramref name="workers"/> identical replicas of a circuit by
    /// running <paramref name="configure"/> once per worker. The replicas are
    /// constructed sequentially on the calling thread (building is pure); the
    /// worker threads are spawned and parked, ready for the first
    /// <see cref="Step"/>.
    /// </summary>
    /// <param name="workers">Number of replicas; must be at least 1.</param>
    /// <param name="configure">
    /// The same constructor closure passed to <see cref="RootCircuit.Build"/>.
    /// It is run <paramref name="workers"/> times and must build the identical
    /// graph each time — give it no per-worker behavior. Name the ports you
    /// need to drive (see <see cref="CircuitBuilder.Input{T}"/>).
    /// </param>
    public static ParallelCircuit Build(int workers, Action<CircuitBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        return Build(ExecutionShape.SingleProcess(workers), configure);
    }

    /// <summary>Build the replicas <paramref name="shape"/> places in this process.</summary>
    internal static ParallelCircuit Build(ExecutionShape shape, Action<CircuitBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(shape);
        ArgumentNullException.ThrowIfNull(configure);

        // One exchange registry and one abort signal shared across replicas;
        // the per-replica context carries the worker id. Replicas are built
        // sequentially so the registry fills without locking.
        var exchanges = new List<IExchange>();
        var reductions = new List<IStepBoundaryReduction>();
        var abort = new CancellationTokenSource();
        var replicas = new RootCircuit[shape.LocalWorkers];
        IReadOnlyList<PlanFact> exchangeFacts = [];
        StepBoundary boundary;
        IExchangeFactory? factory = null;
        try
        {
            factory = shape.Exchanges?.Invoke();
            for (var i = 0; i < replicas.Length; i++)
            {
                var context = new ParallelBuildContext(shape, i, exchanges, abort.Token, reductions, factory);
                replicas[i] = RootCircuit.Build(configure, context);
                context.ResolveCodecs();
                if (i == 0 && shape.Cluster is not null)
                {
                    exchangeFacts = [.. context.DescribeExchanges()];
                }
            }

            boundary = new StepBoundary(shape, reductions);
        }
        catch
        {
            factory?.Dispose();
            foreach (var exchange in exchanges)
            {
                exchange.Dispose();
            }

            abort.Dispose();
            throw;
        }

        return new ParallelCircuit(shape, replicas, exchanges, boundary, abort, factory, exchangeFacts);
    }

    /// <summary>What else the groups of a cluster must have compiled with: the options and the compile switches in force
    /// (docs/design-distributed.md, D13). Set by the SQL compiler, in a cluster only.</summary>
    internal IReadOnlyList<PlanFact> BuildSettings { get; set; } = [];

    /// <summary>What this group of a cluster compiled, for the others to compare theirs with (<see cref="Admit"/>).</summary>
    internal PlanSignature Signature()
    {
        var cluster = Shape.Cluster ?? throw new InvalidOperationException("the circuit is not a group of a cluster");
        var facts = new List<PlanFact>
        {
            new("cluster", "incarnation", $"{_factory!.Incarnation}"),
            new("cluster", "workers", $"{Shape.Workers}"),
            new("cluster", "placement", $"{cluster}"),
            new("cluster", "first tick", $"{TickCount + 1}"),
            new("plan", "partition function", $"{PartitionFingerprint}"),
        };
        facts.AddRange(BuildSettings);
        facts.Add(new("plan", "fingerprint", PlanFingerprint ?? "none"));
        for (var i = 0; i < Boundary.Kinds.Length; i++)
        {
            facts.Add(new(PlanSignature.Collective, $"{i}", $"{Boundary.Kinds[i]}"));
        }

        facts.AddRange(_exchangeFacts);
        var replica = _replicas[0];
        for (var i = 0; i < replica.Operators.Count; i++)
        {
            var op = replica.Operators[i];
            facts.Add(new("operator", $"{i}",
                $"{WorkerProgress.OperatorKind(op)}, view {replica.OperatorLabel(i) ?? "none"}, {(op is ISnapshotable s ? s.SchemaFingerprint : null)} {StableTypeName.Of(op.GetType())}"));
        }

        return new PlanSignature(Shape.Group, facts);
    }

    /// <summary>
    /// Let this group of a cluster run ticks, if every group compiled the same circuit; otherwise throw
    /// <see cref="PlanDisagreementException"/>, which names the first difference. Once, before the first tick, which is
    /// refused without it. From the driver's thread.
    /// </summary>
    /// <param name="groups">Every group's <see cref="Signature"/>, in group order.</param>
    internal void Admit(IReadOnlyList<PlanSignature> groups)
    {
        ArgumentNullException.ThrowIfNull(groups);
        var cluster = RequireGroup();
        if (groups.Count == 0)
        {
            throw new PlanDisagreementException($"no group came, where the placement {cluster} has {cluster.Groups}");
        }

        if (PlanSignature.Difference(groups) is { } difference)
        {
            throw new PlanDisagreementException(difference);
        }

        Admit(groups[0].Digest(), groups.Count);
    }

    /// <summary>The same, where the control side compared the groups' plans, and says what they agreed on.</summary>
    /// <param name="agreed">See <see cref="RequireAgreed"/>.</param>
    /// <param name="groups">How many agreed.</param>
    internal void Admit(string agreed, int groups)
    {
        RequireAgreed(agreed, groups);
        if (_admitted)
        {
            throw new InvalidOperationException("the group was admitted already");
        }

        _factory!.Start(TickCount + 1, Abort);
        _admitted = true;
    }

    /// <summary>Throw unless this group compiled what all agreed on: the <see cref="PlanSignature.Digest"/> of their signatures. Before it connects to them.</summary>
    internal void RequireAgreed(string agreed, int groups)
    {
        var cluster = RequireGroup();
        if (Signature().Digest() != agreed)
        {
            throw new PlanDisagreementException($"what was given as group {Shape.Group}'s plan is not what it compiled");
        }

        // All have the same placement, so the count is right for all.
        if (groups != cluster.Groups)
        {
            throw new PlanDisagreementException($"{groups} groups came, where the placement {cluster} has {cluster.Groups}");
        }

        // The other facts do not say what an operator computes: two filters with different predicates look the same.
        if (PlanFingerprint is null)
        {
            throw new PlanDisagreementException("the circuits have no plan fingerprint, so what they compute cannot be compared");
        }
    }

    private ClusterPlacement RequireGroup()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ThrowIfPoisoned();
        return Shape.Cluster ?? throw new InvalidOperationException("the circuit is not a group of a cluster");
    }

    /// <summary>The number of workers <c>W</c> the circuit's rows are partitioned over.</summary>
    public int Workers => Shape.Workers;

    /// <summary>The circuit's workers, and which of them this process hosts.</summary>
    internal ExecutionShape Shape { get; }

    /// <summary>
    /// Identifies the partition function the circuit's sharded inputs and exchanges place keys
    /// by. A parallel snapshot records it, and restore refuses a snapshot whose value differs,
    /// since each worker holds the keys that function routed to it. The SQL compilers set it;
    /// a circuit built by hand sets its own, or leaves it null (recorded and compared as absent).
    /// </summary>
    public int? PartitionFingerprint { get; set; }

    /// <summary>Every replica's <see cref="RootCircuit.PlanFingerprint"/>: they are compiled from one plan.</summary>
    internal string? PlanFingerprint
    {
        get => _replicas[0].PlanFingerprint;
        set
        {
            foreach (var replica in _replicas)
            {
                replica.PlanFingerprint = value;
            }
        }
    }

    /// <summary>
    /// The replica circuits this process hosts, in worker order (all <c>W</c> in a single process). Exposed to the persistence
    /// layer so it can snapshot/restore each replica's operator state into a
    /// per-worker subtree. Only safe to read between <see cref="Step"/>s, when the
    /// worker threads are parked on the barrier and no replica is mutating.
    /// </summary>
    internal IReadOnlyList<RootCircuit> Replicas
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            ThrowIfPoisoned();

            return _replicas;
        }
    }

    /// <summary>
    /// Number of completed ticks. Every replica advances identically, so this
    /// reads replica 0.
    /// </summary>
    public long TickCount => _replicas[0] is { } r ? r.TickCount : _finalTick;

    /// <summary>
    /// The current logical clock (microseconds since the Unix epoch). All
    /// replicas hold the same value — set via <see cref="AdvanceTime"/> — so
    /// this reads replica 0. See <see cref="RootCircuit.LogicalTime"/>.
    /// </summary>
    public long LogicalTime => _replicas[0] is { } r ? r.LogicalTime : _finalTime;

    /// <summary>
    /// Where each worker is now (docs/design-robustness.md, Phase 3, "Hang detection"): its tick, the
    /// operator it steps, the rendezvous it waits at. Read from any thread, loosely (for <c>/stats</c>).
    /// </summary>
    public IReadOnlyList<WorkerPosition> Progress =>
        _replicas[0] is null ? [] : _progress.Select(p => p.Position()).ToArray();

    /// <summary>
    /// Worker threads the hang watch gave up on, in this process, that have not returned yet. Each keeps
    /// its replica's state alive until it does.
    /// </summary>
    public static long AbandonedWorkers => Interlocked.Read(ref s_abandonedAlive);

    /// <summary>
    /// Turn per-operator profiling on or off on every replica (see
    /// <see cref="RootCircuit.ProfileOperators"/>). Set between steps.
    /// </summary>
    public bool ProfileOperators
    {
        get => _replicas[0].ProfileOperators;
        set
        {
            foreach (var replica in _replicas)
            {
                replica.ProfileOperators = value;
            }
        }
    }

    /// <summary>Zero every replica's per-operator cumulative timers.</summary>
    public void ResetOperatorProfile()
    {
        foreach (var replica in _replicas)
        {
            replica.ResetOperatorProfile();
        }
    }

    /// <summary>
    /// The per-operator profile summed across replicas: every replica is built from
    /// the same closure, so operator <c>i</c> is the same operator on each. Time and
    /// allocation are the workers' total (CPU-side, not wall), and the state/output
    /// row counts are the sum of the shards.
    /// </summary>
    /// <summary>
    /// Each replica's own <see cref="RootCircuit.CollectOperatorProfile"/>, worker by worker
    /// (the same operator at the same index in every list) — for finding the worker an
    /// operator's time concentrates on, which <see cref="CollectOperatorProfile"/>'s sum hides.
    /// </summary>
    public IReadOnlyList<IReadOnlyList<OperatorProfile>> CollectOperatorProfilePerWorker() =>
        _replicas.Select(r => r.CollectOperatorProfile()).ToArray();

    public IReadOnlyList<OperatorProfile> CollectOperatorProfile()
    {
        var sum = _replicas[0].CollectOperatorProfile().ToArray();
        for (var w = 1; w < _replicas.Length; w++)
        {
            var shard = _replicas[w].CollectOperatorProfile();
            for (var i = 0; i < sum.Length && i < shard.Count; i++)
            {
                var s = shard[i];
                var a = sum[i];
                sum[i] = a with
                {
                    CumulativeMs = a.CumulativeMs + s.CumulativeMs,
                    AllocBytes = a.AllocBytes + s.AllocBytes,
                    WaitMs = a.WaitMs + s.WaitMs,
                    SplitRows = a.SplitRows + s.SplitRows,
                    GatherRows = a.GatherRows + s.GatherRows,
                    GcPauseMs = a.GcPauseMs + s.GcPauseMs,
                    Phases = SumPhases(a.Phases, s.Phases),
                    RetainedRows = a.RetainedRows < 0 ? a.RetainedRows : a.RetainedRows + s.RetainedRows,
                    LastOutputRows = a.LastOutputRows < 0 ? a.LastOutputRows : a.LastOutputRows + s.LastOutputRows,
                };
            }
        }

        return sum;
    }

    private static IReadOnlyList<PhaseCost>? SumPhases(IReadOnlyList<PhaseCost>? a, IReadOnlyList<PhaseCost>? b)
    {
        if (a is null || b is null)
        {
            return a ?? b;
        }

        var sum = new PhaseCost[Math.Max(a.Count, b.Count)];
        for (var p = 0; p < sum.Length; p++)
        {
            sum[p] = (p < a.Count ? a[p] : default) + (p < b.Count ? b[p] : default);
        }

        return sum;
    }

    /// <summary>
    /// Advance every replica's logical clock to <paramref name="microsSinceEpoch"/>
    /// before a <see cref="Step"/>. Fans the value out to this process's workers at once (they are
    /// parked, so this is race-free); the step's "go" carries it to any other process. See
    /// <see cref="RootCircuit.AdvanceTime"/>.
    /// </summary>
    public void AdvanceTime(long microsSinceEpoch)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        foreach (var replica in _replicas)
        {
            replica.AdvanceTime(microsSinceEpoch);
        }
    }

    /// <summary>The failure that poisoned this circuit (a step or data-parallel job that threw);
    /// null while it is healthy. A poisoned circuit refuses to step, run a job or be checkpointed.</summary>
    public Exception? Fault => _fault;

    /// <summary>Throw <see cref="DbspPoisonedException"/> if a step or job of this circuit has failed.</summary>
    public void ThrowIfPoisoned()
    {
        if (_fault is { } fault)
        {
            throw DbspPoisonedException.After("The parallel circuit", fault);
        }
    }

    /// <summary>
    /// Fail this circuit because of something outside it (another process of the cluster failed the tick,
    /// docs/design-distributed.md, D10): poison it, and release every worker that waits. A tick that <see cref="RunTick"/> has
    /// not yet reported done, or a data-parallel job in progress, throws <paramref name="reason"/>, even if its workers all
    /// finish. The first reason stands. From any thread; nothing after
    /// <see cref="Dispose"/>.
    /// </summary>
    internal void Abort(Exception reason)
    {
        ArgumentNullException.ThrowIfNull(reason);
        Exception first;
        lock (_abortLock)
        {
            if (_disposed || _aborted is not null)
            {
                return;
            }

            Volatile.Write(ref _aborted, reason);
            first = Interlocked.CompareExchange(ref _fault, reason, null) ?? reason; // read before the waits end, whose workers may put another there
            _abort.Cancel();
        }

        Aborted?.Invoke(first);
    }

    /// <summary>Called once the circuit is aborted, with what failed it first, that or an error of its own before, on the thread that did it: for a group of a cluster, whose control side must hear of
    /// what failed it outside a tick. Null: nobody is told.</summary>
    internal Action<Exception>? Aborted { get; set; }

    /// <summary>The oldest disk call of this group's inbox that has not returned (<see cref="DiskCalls"/>). From any thread.</summary>
    internal DiskWait? DiskWait => Group.Disk.Oldest();

    /// <summary>Where this group of a cluster is in <paramref name="tick"/>, which it was told to run (<see cref="ClusterWatch"/>). For the
    /// control side, from any thread, while the circuit is not being disposed.</summary>
    internal GroupReport Report(long tick)
    {
        var report = Group.Report(tick, _progress);

        // The abort releases every wait, though a worker reads as waiting until its thread runs. So read last.
        return Volatile.Read(ref _aborted) is null ? report : report with { State = GroupState.Running };
    }

    /// <summary>Have this group say on the link what it has sent <paramref name="group"/>. A link that fails fails the circuit
    /// (<see cref="Fault"/>). The control side must look, since the group may have reported its tick done.</summary>
    internal void Mark(long tick, int group)
    {
        try
        {
            Group.Mark(tick, _progress, group);
        }
        catch (Exception e)
        {
            Abort(e);
        }
    }

    private GroupExchanges Group =>
        _factory as GroupExchanges ?? throw new InvalidOperationException("the circuit is no group of a cluster");

    /// <summary>
    /// Advance every replica by one logical tick, running their <see cref="RootCircuit.Step"/>
    /// loops concurrently. Returns once all workers have finished the tick. If
    /// any worker's step throws, the others still complete and the failures are
    /// rethrown together as an <see cref="AggregateException"/>.
    /// </summary>
    public void Step()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ThrowIfPoisoned();
        Shape.RequireWhole("step"); // the combiner below has this process's partial alone; a cluster's calls RunTick

        var done = RunTick(new TickGo(TickCount + 1, LogicalTime, _combiner.Last));

        // Combine and apply here, before anything can read the circuit: a checkpoint must save the combined values. Only a
        // tick that every worker finished gets here.
        try
        {
            Boundary.Apply(_combiner.Combine(new ReadOnlySpan<TickDone>(in done)));
        }
        catch (Exception e)
        {
            // The tick ran, but the replicas may hold different values now.
            _fault = e;
            throw;
        }
    }

    /// <summary>
    /// This process's part of a tick: from "go" to "done". A tick that faults or is aborted throws, poisons the circuit,
    /// and reports nothing: the collectives keep the last completed tick's result, and nothing reads the operators again.
    /// </summary>
    /// <remarks>What a control plane over several processes calls instead of <see cref="Step"/>, for a group of a cluster once
    /// it is admitted (<see cref="Admit"/>). A partial circuit without a cluster can run it up to its first exchange, which
    /// refuses.</remarks>
    internal TickDone RunTick(in TickGo go)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ThrowIfPoisoned();
        if (Shape.Cluster is not null && !_admitted)
        {
            throw new InvalidOperationException("the groups of the cluster have not agreed on the plan yet");
        }

        try
        {
            Begin(go);
        }
        catch (Exception e)
        {
            _fault = e;
            throw;
        }

        StepReplicas();

        TickDone done;
        try
        {
            _factory?.EndTick();
            done = Boundary.Fold(go.Tick);
        }
        catch (Exception e)
        {
            _fault = e;
            throw;
        }

        // Every worker got through, but the tick failed elsewhere: it must not be reported done. Read last, so that an
        // abort during the fold counts too.
        ThrowIfAborted("The parallel circuit was aborted from outside during a step.");
        return done;
    }

    // For the end of whatever an abort must not let succeed. A worker's own fault has been thrown by then.
    private void ThrowIfAborted(string message)
    {
        if (Volatile.Read(ref _aborted) is { } reason)
        {
            throw new AggregateException(message, reason);
        }
    }

    /// <summary>Bring this process's replicas to the start of <paramref name="go"/>'s tick: the last boundary's result, if
    /// they do not hold it yet, and the clock. In one process both are there already.</summary>
    private void Begin(in TickGo go)
    {
        if (go.Tick != TickCount + 1)
        {
            throw new InvalidOperationException($"told to run tick {go.Tick} after tick {TickCount}");
        }

        Boundary.Apply(go.Previous);
        if (go.Clock != LogicalTime)
        {
            AdvanceTime(go.Clock);
        }
    }

    private void StepReplicas()
    {
        if (_barrier is null)
        {
            // W == 1: run inline, no handoff. A throw poisons the run as at W > 1: the replica is
            // partly stepped (docs/design-robustness.md, Phase 3).
            try
            {
                _replicas[0].Step();
            }
            catch (Exception e)
            {
                // Out of memory: the budget error (docs/design-memory-limits.md, D1). The replica recorded
                // where it failed in its own catch.
                if (MemoryBudget.FindOutOfMemory(e) is { } oom
                    && MemoryBudget.Exceeded(MemoryBudgetPhase.Step, oom, _replicas, _budgetReport) is { } budget)
                {
                    _fault = budget;
                    throw budget;
                }

                _fault = e;
                throw;
            }
            if (StepProfiler.Enabled)
            {
                StepProfiler.RecordStep(0, _replicas[0].LastStepRawTicks);
                StepProfiler.CountStep();
            }

            return;
        }

        Dispatch(_stepJob);

        // A mid-tick fault means the replicas have diverged (some operators ran,
        // some did not); the run is unrecoverable.
        ThrowOnFailures("One or more workers threw while stepping the parallel circuit.", MemoryBudgetPhase.Step);

        if (ExchangeCensus.Enabled)
        {
            ExchangeCensus.EndTick(_census, _replicas[0].TickCount, _exchanges);
        }

        if (StepProfiler.Enabled)
        {
            StepProfiler.CountStep();
        }
    }

    /// <summary>
    /// Run a data-parallel job across the workers: each worker <c>w</c> runs
    /// <paramref name="job"/><c>(w, sync)</c> on its own thread, with
    /// <paramref name="job"/> free to call <see cref="IPhaseSync.Sync"/> to
    /// rendezvous all workers between phases (every worker must call it the same
    /// number of times). Used for parallel ingest (encode then scatter) and
    /// egest (decode). Returns once all workers finish; faults are collected and
    /// rethrown as an <see cref="AggregateException"/> exactly like
    /// <see cref="Step"/>. As with <see cref="Step"/>, <c>W == 1</c> runs inline
    /// on the caller with a no-op <see cref="IPhaseSync"/>.
    /// </summary>
    /// <remarks>
    /// Intended to run between steps, when the worker threads are parked — drive
    /// it from the same thread that calls <see cref="Step"/>, not concurrently.
    /// </remarks>
    public void RunDataParallel(Action<int, IPhaseSync> job)
    {
        ArgumentNullException.ThrowIfNull(job);
        ObjectDisposedException.ThrowIf(_disposed, this);
        ThrowIfPoisoned();

        if (_barrier is null)
        {
            // W == 1: inline, no handoff, no barrier — the single-threaded path
            // is preserved and Sync() is a no-op. A throw poisons, as at W > 1 (an ingest job may
            // have pushed part of its input).
            try
            {
                job(0, NoopPhaseSync.Instance);
            }
            catch (Exception e)
            {
                _replicas[0].CaptureFaultSite(e);
                if (MemoryBudget.FindOutOfMemory(e) is { } oom
                    && MemoryBudget.Exceeded(MemoryBudgetPhase.DataParallelJob, oom, _replicas, _budgetReport) is { } budget)
                {
                    _fault = budget;
                    throw budget;
                }

                _fault = e;
                throw;
            }
        }
        else
        {
            Dispatch(worker => job(worker, _phaseSync!));
            ThrowOnFailures("One or more workers threw while running a data-parallel job.", MemoryBudgetPhase.DataParallelJob);
        }

        // A job that never waits does not see the abort.
        ThrowIfAborted("The parallel circuit was aborted from outside during a data-parallel job.");
    }

    /// <summary>
    /// Hand <paramref name="job"/> to the parked workers and block until every one
    /// has finished it: clear the error slots, set the job, then the two
    /// "go"/"done" rendezvous. Only valid when <see cref="_barrier"/> is non-null
    /// (W &gt; 1).
    /// </summary>
    private void Dispatch(Action<int> job)
    {
        _job = job;
        Array.Clear(_stepErrors);
        Array.Clear(_status); // Running
        _barrier!.SignalAndWait();   // "go": release the parked workers
        WaitDone();                  // "done": rendezvous after every worker's job
        _job = null;
    }

    /// <summary>
    /// The "done" rendezvous, watched (docs/design-robustness.md, Phase 3, "Hang detection"): wait in
    /// slices, and between slices look for a deadlock (every worker waiting, not all at one rendezvous)
    /// and, with a stall timeout, a worker that made no progress for that long. A timed-out
    /// <see cref="Barrier.SignalAndWait(int)"/> withdraws its signal, so the next slice is the same
    /// rendezvous.
    /// </summary>
    private void WaitDone()
    {
        var barrier = _barrier!;
        if (barrier.SignalAndWait(HangWatch.SliceMs))
        {
            return;
        }

        var now = HangWatch.Now();
        for (var w = 0; w < _replicas.Length; w++)
        {
            _seen[w] = _progress[w].Version;
            _since[w] = now;
        }

        while (!barrier.SignalAndWait(HangWatch.SliceMs))
        {
            Interlocked.Increment(ref HangWatch.Looks);
            try
            {
                Look();
            }
            catch (OutOfMemoryException)
            {
                // The workers are still running, and may hold the whole heap: this look is lost, and the next one
                // tries again. Leaving instead would report over (and drop the streams of) replicas in use, and put
                // the driver one rendezvous off its workers, so that Dispose never returned (issue #144). A step
                // that is out of memory fails on its own, in a worker.
            }
        }
    }

    // One look between slices of WaitDone. It needs no memory, even to fail a hang and release its workers: only the
    // hang's dump allocates, and Hang does without it if it must.
    private void Look()
    {
        // Once a hang is detected the released workers are on their way to "done", but one still
        // running may yet block in an operator, which the abort cannot release: keep looking for stalls.
        // After an abort from outside there is no deadlock: every wait is released, though a worker's record says so
        // only once its thread runs again. Read after the rule's passes: an abort during them may have released what they read.
        if (_hang is null && HangWatch.Deadlock(_progress, _versions) is { } deadlock && Volatile.Read(ref _aborted) is null)
        {
            _leaving.Clear();
            Hang(deadlock, default, _leaving);
            return;
        }

        if (HangWatch.StallTimeout is not { } limit)
        {
            return;
        }

        var now = HangWatch.Now();
        // Saturating: the setting is at most a year, but the test override is any TimeSpan.
        var limitTicks = (long)Math.Min(limit.TotalSeconds * System.Diagnostics.Stopwatch.Frequency, long.MaxValue / 2.0);

        // Give up on each stalled worker that has not finished in the meantime. The check is not
        // atomic with this claim, and need not be: the status CAS is the claim. A worker that moved
        // just after the check (it had made no progress for the whole timeout) is abandoned all the
        // same, and cannot signal "done", which it reaches only by moving its status off Running
        // first; it meets the cancelled abort at its next exchange or phase sync (barriers it never
        // left), or a failed CAS at the end of its job, and exits. A worker relieving at "done" is
        // Running only while it relieves, and claims Finished back before it waits again.
        for (var w = 0; w < _replicas.Length; w++)
        {
            // A worker that waits is not stalled, and its timeout runs only from the end of the wait: one released a moment
            // ago looks as if it made no progress until its thread runs, however long it waited. One that left its wait
            // (released, or to relieve the pressure) after its version was read here has moved: hence the second read.
            var version = _progress[w].Version;
            if (version != _seen[w] || _progress[w].LiveWait() is not null)
            {
                _seen[w] = version;
                _since[w] = now;
            }
            else if (Volatile.Read(ref _status[w]) == Running
                     && now - _since[w] >= limitTicks
                     && _progress[w].Version == version)
            {
                Interlocked.CompareExchange(ref _status[w], Abandoned, Running);
            }
        }

        // Every worker claimed and still among the barrier's participants.
        _leaving.Clear();
        for (var w = 0; w < _replicas.Length; w++)
        {
            if (!_left[w] && Volatile.Read(ref _status[w]) == Abandoned)
            {
                _leaving.Add(w);
            }
        }

        if (_leaving.Count > 0)
        {
            Hang(null, limit, _leaving);
        }
    }

    private string HangDump(string? deadlock, TimeSpan limit, List<int> abandoned) => HangWatch.Dump(
        deadlock ?? string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"worker(s) {string.Join(", ", abandoned)} made no progress for {limit.TotalSeconds:F0} s (DBSPNET_STALL_TIMEOUT_SECS) and were abandoned"),
        _progress);

    /// <summary>
    /// Fail the dispatch with a hang: record the dump, release every worker waiting at a rendezvous (the
    /// abort), and stop waiting for the abandoned ones (they leave the "done" barrier's participants).
    /// </summary>
    /// <remarks><paramref name="deadlock"/> is the verdict of a deadlock; null for a stall of <paramref name="limit"/>.
    /// The hung workers may hold the whole heap, so releasing them must not wait on an allocation: without memory for
    /// the dump, the step fails with the exception allocated up front.</remarks>
    private void Hang(string? deadlock, TimeSpan limit, List<int> abandoned)
    {
        if (_hang is { } first)
        {
            // A later stall in the same dispatch: the step has failed already; stop waiting for these too.
            string more;
            try
            {
                more = HangDump(deadlock, limit, abandoned);
            }
            catch (OutOfMemoryException)
            {
                more = HangWatch.OutOfMemoryMessage;
            }

            first.AlsoAbandoned(abandoned);
            Abandon(abandoned);
            Console.Error.WriteLine("dbspnet: " + more);
            return;
        }

        DbspHangException hang;
        try
        {
            var dump = HangDump(deadlock, limit, abandoned);
            hang = new DbspHangException(dump, _progress.Select(p => p.Position()).ToArray(), abandoned, _replicas.Length);
        }
        catch (OutOfMemoryException)
        {
            hang = _hangWithoutDump;
            hang.AlsoAbandoned(abandoned);
        }

        // Release the workers before reporting: a report that runs out of memory must not leave them waiting.
        _hang = hang;
        Abandon(abandoned);
        _abort.Cancel();
        Console.Error.WriteLine("dbspnet: " + hang.Message);
        HangWatch.Detected?.Invoke(hang);
    }

    // Stop waiting at "done" for workers the watch gave up on (their status is Abandoned already).
    private void Abandon(List<int> abandoned)
    {
        if (abandoned.Count > 0)
        {
            _abandoned += abandoned.Count;
            Interlocked.Add(ref s_abandonedAlive, abandoned.Count);
            _barrier!.RemoveParticipants(abandoned.Count);
            foreach (var w in abandoned)
            {
                _left[w] = true;
            }
        }
    }

    private void StepJob(int worker)
    {
        _replicas[worker].Step();
        if (StepProfiler.Enabled)
        {
            // Runs on the worker thread, writing this worker's own slot — disjoint
            // from every peer, published to the controller by the "done" barrier.
            StepProfiler.RecordStep(worker, _replicas[worker].LastStepRawTicks);
        }
    }

    /// <summary>Poison the run and rethrow if the last dispatch recorded any fault. A worker out of
    /// memory (and no hang) makes the fault one <see cref="DbspMemoryBudgetException"/> over every worker
    /// (docs/design-memory-limits.md, D1), whose report names what the others' faults were.</summary>
    private void ThrowOnFailures(string message, MemoryBudgetPhase phase)
    {
        // Poison first, from the preallocated error slots, before anything here allocates: under a real
        // out-of-memory the list, the report or the aggregate below may fail to allocate, and the
        // partly stepped circuit must be poisoned regardless (docs/design-memory-limits.md, D1).
        var oom = PoisonFromSlots();
        if (oom is not null && _hang is null)
        {
            if (MemoryBudget.Exceeded(phase, oom, _replicas, _budgetReport) is { } budget)
            {
                _fault = budget;
                throw budget;
            }

            // Even the budget error could not be allocated: the circuit is poisoned with the original.
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(oom).Throw();
        }

        List<Exception>? failures;
        if (_hang is { } hang)
        {
            AggregateException hung;
            try
            {
                HangWatch.Aggregating?.Invoke();

                // The hang is the root; the cancellations it caused are not.
                failures = CollectFailures();
                failures = [hang, .. failures?.Where(e => e is not OperationCanceledException) ?? []];
                hung = new AggregateException(message, failures);
            }
            catch (OutOfMemoryException)
            {
                // An abandoned worker may still hold the heap: the hang alone, which needs no memory and has poisoned
                // the circuit already, rather than an out-of-memory that hides it.
                throw hang;
            }

            _fault = hung;
            throw hung;
        }

        failures = CollectFailures();
        if (failures is not null)
        {
            var fault = new AggregateException(message, failures);
            _fault = fault;
            throw fault;
        }
    }

    // Poison with the dispatch's root fault, reading only the preallocated slots: the hang if any, else a
    // worker's out-of-memory, else its first fault that is not a cancellation, else a cancellation. Returns
    // the out-of-memory, if a worker hit one. Allocates nothing.
    private OutOfMemoryException? PoisonFromSlots()
    {
        OutOfMemoryException? oom = null;
        Exception? root = null;
        Exception? cancelled = null;
        for (var w = 0; w < _stepErrors.Length; w++)
        {
            var error = _stepErrors[w];
            if (error is null)
            {
                continue;
            }

            if (oom is null && MemoryBudget.FindOutOfMemory(error) is { } found)
            {
                oom = found;
            }

            if (error is OperationCanceledException)
            {
                cancelled ??= error;
            }
            else
            {
                root ??= error;
            }
        }

        if (((Exception?)_hang ?? oom ?? root ?? cancelled) is { } fault)
        {
            Interlocked.CompareExchange(ref _fault, fault, null);
        }

        return oom;
    }

    /// <summary>
    /// A checkpoint or restore of this circuit ran out of memory: poison it with the budget error, and
    /// return that for the caller to throw (docs/design-memory-limits.md, D1, D3). Null when even the
    /// exception could not be allocated: the caller rethrows the original, which poisons it instead.
    /// </summary>
    internal DbspMemoryBudgetException? BudgetExceeded(MemoryBudgetPhase phase, OutOfMemoryException oom)
    {
        // After a hang a worker may be abandoned and still running: no report touches the replicas then.
        var budget = _hang is null ? MemoryBudget.Exceeded(phase, oom, _replicas, _budgetReport) : null;
        Interlocked.CompareExchange(ref _fault, (Exception?)budget ?? oom, null);
        return budget;
    }

    /// <summary>
    /// An output write of <paramref name="view"/> ran out of memory on the runner's thread (docs/design-memory-limits.md
    /// §6.3): the budget error over every worker, without poisoning or dropping stream values. Null after a hang
    /// (an abandoned worker may still be running in its replica) or when even the exception could not be allocated.
    /// </summary>
    internal DbspMemoryBudgetException? OutputBudgetExceeded(
        OutOfMemoryException oom, string view, long viewBytes, (int Batch, int Rows, long Bytes) writingBatch = default) =>
        _hang is null ? MemoryBudget.OutputExceeded(oom, view, viewBytes, writingBatch, _replicas, _budgetReport) : null;

    /// <summary>The stateful operators' resident-bytes estimates summed over the workers, largest first
    /// (docs/design-memory-limits.md, D4). Read between steps only.</summary>
    public IReadOnlyList<OperatorMemory> CollectMemory()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return MemoryBudget.Collect(_replicas);
    }

    /// <summary>
    /// The worker exceptions from the last step, or <see langword="null"/> if
    /// none. Cascaded cancellations — peers released from an exchange barrier by
    /// the first fault's abort — are dropped in favor of the root cause(s); only
    /// if every recorded fault is a cancellation are those returned.
    /// </summary>
    private List<Exception>? CollectFailures()
    {
        List<Exception>? roots = null;
        List<Exception>? cancellations = null;
        foreach (var error in _stepErrors)
        {
            if (error is null)
            {
                continue;
            }

            if (error is OperationCanceledException)
            {
                (cancellations ??= []).Add(error);
            }
            else
            {
                (roots ??= []).Add(error);
            }
        }

        // Aborted from outside: the reason, not the waits it ended.
        return roots ?? (cancellations is not null && Volatile.Read(ref _aborted) is { } reason ? [reason] : cancellations);
    }

    /// <summary>
    /// The <paramref name="worker"/>-th replica's copy of the input registered
    /// under <paramref name="name"/> (see <see cref="CircuitBuilder.Input{T}"/>).
    /// Phase 1 exposes per-worker handles directly; sharded input that splits a
    /// single push across workers is a later phase.
    /// </summary>
    public InputHandle<T> WorkerInput<T>(string name, int worker) =>
        Port<InputHandle<T>>(name, worker);

    /// <summary>
    /// The <paramref name="worker"/>-th replica's copy of the output registered
    /// under <paramref name="name"/> (see <see cref="CircuitBuilder.Output{T}"/>).
    /// Gather across all workers — e.g. Z-set <c>Plus</c> — to reconstruct the
    /// single-circuit result.
    /// </summary>
    public OutputHandle<T> WorkerOutput<T>(string name, int worker) =>
        Port<OutputHandle<T>>(name, worker);

    /// <summary>
    /// A single sharded input over all workers' copies of the input named
    /// <paramref name="name"/>: <see cref="ShardedInputHandle{TKey,TWeight}.Push"/>
    /// splits a Z-set across the replicas by <paramref name="partition"/> (use
    /// <see cref="StableHash"/> for a recovery-stable hash). The host pushes one
    /// logical input instead of addressing each worker by hand.
    /// </summary>
    public ShardedInputHandle<TKey, TWeight> ShardedInput<TKey, TWeight>(string name, Func<TKey, int> partition)
        where TKey : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(partition);
        var shards = new InputHandle<ZSet<TKey, TWeight>>[_replicas.Length];
        for (var w = 0; w < _replicas.Length; w++)
        {
            shards[w] = WorkerInput<ZSet<TKey, TWeight>>(name, Shape.GlobalId(w));
        }

        return new ShardedInputHandle<TKey, TWeight>(Shape, shards, partition);
    }

    /// <summary>
    /// A single sharded output over all workers' copies of the output named
    /// <paramref name="name"/>: <see cref="ShardedOutputHandle{TKey,TWeight}.Current"/>
    /// gathers the per-replica outputs (Z-set sum) into the single-circuit result.
    /// </summary>
    public ShardedOutputHandle<TKey, TWeight> ShardedOutput<TKey, TWeight>(string name)
        where TKey : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        var shards = new OutputHandle<ZSet<TKey, TWeight>>[_replicas.Length];
        for (var w = 0; w < _replicas.Length; w++)
        {
            shards[w] = WorkerOutput<ZSet<TKey, TWeight>>(name, Shape.GlobalId(w));
        }

        return new ShardedOutputHandle<TKey, TWeight>(Shape, shards);
    }

    private TPort Port<TPort>(string name, int worker)
        where TPort : class
    {
        ArgumentNullException.ThrowIfNull(name);
        if ((uint)worker >= (uint)Workers)
        {
            throw new ArgumentOutOfRangeException(
                nameof(worker), worker, $"worker must be in [0, {Workers}).");
        }

        var local = Shape.LocalIndexOf(worker);
        if (local < 0)
        {
            throw new NotSupportedException($"worker {worker} is not hosted by this process");
        }

        var port = _replicas[local].FindNamedPort(name)
            ?? throw new KeyNotFoundException(
                $"No circuit port named '{name}'. Pass a name to Input/Output when building.");

        return port as TPort
            ?? throw new InvalidOperationException(
                $"Circuit port '{name}' is a {port.GetType().Name}, not a {typeof(TPort).Name}.");
    }

    private void WorkerLoop(int worker)
    {
        var barrier = _barrier!;
        var replica = _replicas[worker];
        var progress = replica.Progress;
        var relief = replica.Relief;
        WorkerProgress.Current = progress;
        while (true)
        {
            barrier.SignalAndWait();   // "go"
            if (_stopping)
            {
                return;
            }

            progress.Begin();
            try
            {
                _job!(worker);
            }
            catch (StepFaults.SkipRest)
            {
                // Test: this worker leaves its job as if finished, its peers still waiting (a deadlock).
            }
            catch (Exception ex)
            {
                // Claim the failure first: a worker the hang watch abandoned touches nothing of the
                // circuit's again (it may be disposed by now).
                if (Interlocked.CompareExchange(ref _status[worker], Failed, Running) != Running)
                {
                    AbandonedReturned(replica);
                    return;
                }

                // Where it failed, before progress.End() below resets it (docs/design-memory-limits.md, D4).
                replica.CaptureFaultSite(ex);

                // Record, then trip the abort so any peers parked on an exchange
                // (or this job's inter-phase) barrier are released — they would
                // otherwise wait for a worker that has bailed out. Keep going to
                // the "done" barrier — a throwing worker must not strand the
                // controller waiting forever.
                _stepErrors[worker] = ex;
                if (Shape.Cluster is not null && ex is not OperationCanceledException && !AnyOutOfMemory())
                {
                    // For the control side, which reads it with the next report: the other workers may be long in an operator. (Out of memory, of this or another, is reported once all have stopped, over all of them.)
                    Interlocked.CompareExchange(ref _fault, ex, null);
                }

                _abort.Cancel();
            }

            if (Interlocked.CompareExchange(ref _status[worker], Finished, Running) == Abandoned)
            {
                AbandonedReturned(replica);
                return;
            }

            // "done". A worker that finished first waits relieving its traces under pressure (§5.28).
            progress.EnterWait(WorkerState.AtDone, _doneWait!);
            try
            {
                PressureRelief.WaitRelieving(_doneWait!, relief, CancellationToken.None, progress);
            }
            catch (OperationCanceledException)
            {
                // Abandoned while it relieved the pressure (a stuck spill): it left the barrier.
                AbandonedReturned(replica);
                return;
            }
            finally
            {
                progress.ExitWait();
            }

            progress.End();
        }
    }

    // Whether a worker has run out of memory in this dispatch: that comes before any other error. From any worker.
    private bool AnyOutOfMemory()
    {
        for (var w = 0; w < _stepErrors.Length; w++)
        {
            if (Volatile.Read(ref _stepErrors[w]) is { } error && MemoryBudget.FindOutOfMemory(error) is not null)
            {
                return true;
            }
        }

        return false;
    }

    // An abandoned worker's thread came back: it drops its own replica's state (another abandoned worker,
    // still stuck, may hold this replica's handles in a job's closure; Dispose skips abandoned replicas,
    // and nothing reads a poisoned one), exits, and stops counting.
    private static void AbandonedReturned(RootCircuit replica)
    {
        replica.DropState();
        WorkerProgress.Current = null;
        Interlocked.Decrement(ref s_abandonedAlive);
    }

    /// <summary>
    /// Stop the worker threads and release resources. Idempotent, from any thread: the first call does the work, and
    /// another returns without waiting for it. Do not call
    /// <see cref="Step"/> concurrently with <see cref="Dispose"/>.
    /// </summary>
    public void Dispose()
    {
        lock (_abortLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
        }

        if (ExchangeCensus.Enabled)
        {
            ExchangeCensus.EndCircuit(_census);
        }

        if (_barrier is not null)
        {
            _stopping = true;
            _barrier.SignalAndWait();   // "go": workers wake, observe _stopping, return
            for (var w = 0; w < _threads!.Length; w++)
            {
                // A worker the hang watch abandoned left the barrier: it is not woken, and not waited for
                // (it may never return). If it does, it exits without touching anything here.
                if (Volatile.Read(ref _status[w]) != Abandoned)
                {
                    _threads[w].Join();
                }
            }

            _barrier.Dispose();
            _workerBarrier!.Dispose();
        }

        // Threads are joined (or never started, for W == 1), so no worker but an abandoned one can be
        // inside an exchange; safe to release the exchanges and abort signal (an abandoned worker's
        // next wait throws, and it exits).
        _factory?.Dispose();
        foreach (var exchange in _exchanges)
        {
            exchange.Dispose();
        }

        _abort.Dispose();

        if (_abandoned > 0)
        {
            // An abandoned thread's stack holds this circuit: drop the other replicas, so it keeps only its
            // own replica's state alive (docs/design-robustness.md, Phase 3, "Hang detection").
            _finalTick = _replicas[0].TickCount;
            _finalTime = _replicas[0].LogicalTime;

            // A job's closure on the stuck thread's stack may hold every replica's ports (an ingest's
            // input handles hold their circuits): drop the healthy replicas' operators, whose threads are
            // joined, so those ports keep only empty shells.
            for (var w = 0; w < _replicas.Length; w++)
            {
                if (Volatile.Read(ref _status[w]) != Abandoned)
                {
                    _replicas[w].DropState();
                }
            }

            Array.Clear(_replicas);
            Array.Clear(_progress); // each holds its replica
            Boundary.Clear();
            _job = null;
        }
    }
}

/// <summary>
/// A mid-job rendezvous handed to a <see cref="ParallelCircuit.RunDataParallel"/>
/// job: calling <see cref="Sync"/> blocks until every worker has reached the same
/// point, separating one data-parallel phase from the next (e.g. an ingest's
/// parallel encode from its scatter). Every worker must call it the same number
/// of times. A no-op when <c>W == 1</c>, where the job runs inline.
/// </summary>
public interface IPhaseSync
{
    /// <summary>Block until all workers reach this point.</summary>
    void Sync();
}

/// <summary>The <c>W == 1</c> phase sync: nothing to wait for.</summary>
internal sealed class NoopPhaseSync : IPhaseSync
{
    internal static readonly NoopPhaseSync Instance = new();

    private NoopPhaseSync()
    {
    }

    public void Sync()
    {
    }
}

/// <summary>
/// The <c>W &gt; 1</c> phase sync: a workers-only <see cref="Barrier"/> waited on
/// with the run's abort token, so a worker that faults before the rendezvous
/// releases its peers (which then throw <see cref="OperationCanceledException"/>)
/// rather than deadlocking them.
/// </summary>
internal sealed class WorkerPhaseSync : IPhaseSync
{
    private readonly BarrierWait _point;
    private readonly CancellationToken _abort;
    private readonly RootCircuit[] _replicas;

    internal WorkerPhaseSync(Barrier barrier, RootCircuit[] replicas, CancellationToken abort)
    {
        _point = new BarrierWait(barrier);
        _abort = abort;
        _replicas = replicas;
    }

    public void Sync()
    {
        // The hang watch reads where each worker waits (docs/design-robustness.md, Phase 3).
        var progress = WorkerProgress.Current;
        if (progress is not null)
        {
            StepFaults.InPhaseSync(_replicas[progress.LocalIndex]);
        }

        progress?.EnterWait(WorkerState.AtPhaseSync, _point);
        try
        {
            _point.Wait(_abort);
        }
        finally
        {
            progress?.ExitWait();
        }
    }
}
