// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

// The step-boundary collectives (docs/design-distributed.md, D8(c)). Each process folds its own workers into a partial,
// which goes with "done"; the control plane combines the partials, one per process; the result comes back in the first
// control message after that and is applied to each process's workers. In one process ParallelCircuit.Step does all three
// before it returns.

/// <summary>How a step-boundary collective combines two values. Both ways are associative and commutative, so neither the
/// order of the workers nor how they are grouped into processes matters.</summary>
internal enum CollectiveKind
{
    /// <summary>The largest value.</summary>
    Max,

    /// <summary>The sum, exact (issue #49). A sum is of running totals, not of a tick's change, so applying a result
    /// twice does no harm.</summary>
    Sum,
}

/// <summary>A collective's partial, or its result: a plain value, which a transport can encode. The default is the identity
/// of every kind: no value seen yet.</summary>
internal readonly record struct CollectiveValue(bool HasValue, Int128 Value)
{
    internal static CollectiveValue Of(Int128 value) => new(true, value);

    internal static CollectiveValue Combine(CollectiveKind kind, CollectiveValue a, CollectiveValue b)
    {
        if (!a.HasValue)
        {
            return b;
        }

        if (!b.HasValue)
        {
            return a;
        }

        return Of(kind switch
        {
            CollectiveKind.Max => a.Value > b.Value ? a.Value : b.Value,
            CollectiveKind.Sum => checked(a.Value + b.Value),
            _ => throw new InvalidOperationException($"unknown collective kind {kind}"),
        });
    }
}

/// <summary>
/// The combined collectives of tick <paramref name="Tick"/>, by position. They travel in the first control message after the
/// last "done" of that tick, whatever it is (the next "go", a checkpoint's "prepare", a request for stats), and a process
/// applies them before it does anything else: a checkpoint must save the combined values, not a worker's own.
/// </summary>
/// <param name="Tick">The tick they are of; 0, with no values, before the first.</param>
/// <param name="Values">Reused by the combiner for the next tick: a transport encodes them before that.</param>
internal readonly record struct BoundaryResult(long Tick, CollectiveValue[]? Values);

/// <summary>"Go": what a process needs to run a tick.</summary>
/// <param name="Tick">The tick to run. A process that is not one tick behind refuses it.</param>
/// <param name="Clock">The logical clock (<c>NOW()</c>) of the tick; <see cref="long.MinValue"/> while it is not set.</param>
/// <param name="Previous">The result of the last boundary, for a process that has not applied it yet.</param>
/// <param name="Input">The version of the input to read, which was fixed before the cluster started; null: the process is given its input some other way.</param>
internal readonly record struct TickGo(long Tick, long Clock, BoundaryResult Previous, string? Input = null);

/// <summary>"Done": a process ran the tick, on every one of its workers, without a fault. One that failed never says it.</summary>
/// <param name="Tick">The tick it ran.</param>
/// <param name="Partials">Its partial of each collective, by position. Reused for the next tick, as
/// <see cref="BoundaryResult.Values"/>.</param>
/// <param name="Report">What it read, and how long it took; null: it does not say.</param>
internal readonly record struct TickDone(long Tick, CollectiveValue[] Partials, TickReport? Report = null);

/// <summary>
/// One collective, as a process holds it: a slot for each worker it hosts. The i-th one of every replica's identical build
/// is the same collective, in every process. Driver thread only, with every worker parked: the barriers on either side are
/// full fences, so the workers see what <see cref="Apply"/> wrote when they next wake.
/// </summary>
internal interface IStepBoundaryReduction
{
    CollectiveKind Kind { get; }

    /// <summary>The local index of a worker that never joined, or -1.</summary>
    int MissingWorker { get; }

    /// <summary>Combine this process's workers.</summary>
    CollectiveValue Fold();

    /// <summary>Hand the result over every process back to this process's workers. Not called when no worker anywhere has
    /// a value.</summary>
    void Apply(Int128 result);
}

/// <summary>One replica's side of a <see cref="GlobalMaxReduction"/>.</summary>
internal interface IGlobalMaxParticipant
{
    /// <summary>This replica's local maximum, if it has seen any value.</summary>
    bool TryGetLocalMax(out long max);

    /// <summary>Adopt the maximum over all replicas (never lower than this replica's own).</summary>
    void AdoptGlobalMax(long max);
}

/// <summary>The maximum behind a parallel <c>LATENESS</c> frontier, adopted by every worker
/// (docs/design-parallel-frontier.md §2 Q2).</summary>
internal sealed class GlobalMaxReduction(int localWorkers) : IStepBoundaryReduction
{
    private readonly IGlobalMaxParticipant?[] _participants = new IGlobalMaxParticipant?[localWorkers];

    public CollectiveKind Kind => CollectiveKind.Max;

    public int MissingWorker => Array.IndexOf(_participants, null);

    internal void Join(int localIndex, IGlobalMaxParticipant participant) =>
        StepBoundary.Join(_participants, localIndex, participant);

    public CollectiveValue Fold()
    {
        var any = false;
        var max = long.MinValue;
        foreach (var p in _participants)
        {
            if (p!.TryGetLocalMax(out var m) && (!any || m > max))
            {
                max = m;
                any = true;
            }
        }

        return any ? CollectiveValue.Of(max) : default;
    }

    public void Apply(Int128 result)
    {
        var max = checked((long)result);
        foreach (var p in _participants)
        {
            p!.AdoptGlobalMax(max);
        }
    }
}

/// <summary>A counter summed over every worker, for a reader on the driver (<see cref="Total"/>).</summary>
internal sealed class GlobalSumReduction(int localWorkers) : IStepBoundaryReduction
{
    private readonly Func<long>?[] _counters = new Func<long>?[localWorkers];

    public CollectiveKind Kind => CollectiveKind.Sum;

    public int MissingWorker => Array.IndexOf(_counters, null);

    /// <summary>The sum as of the last completed tick. It holds no worker, so whoever reads it reaches no replica.</summary>
    internal GlobalTotal Total { get; } = new();

    /// <summary>Enter a worker's running total.</summary>
    internal void Join(int localIndex, Func<long> counter) => StepBoundary.Join(_counters, localIndex, counter);

    public CollectiveValue Fold()
    {
        Int128 sum = 0;
        foreach (var c in _counters)
        {
            sum += c!();
        }

        return CollectiveValue.Of(sum);
    }

    public void Apply(Int128 result) => Total.Set(checked((long)result));
}

/// <summary>A sum over every worker as of the last completed tick; 0 before the first. Read from any thread.</summary>
internal sealed class GlobalTotal
{
    private long _value;

    internal long Read() => Interlocked.Read(ref _value);

    internal void Set(long value) => Interlocked.Exchange(ref _value, value);
}

/// <summary>
/// A process's side of the step boundary: the collectives of its workers, in build order. Folding and applying allocate
/// nothing, and do nothing in a program that has no collective.
/// </summary>
internal sealed class StepBoundary
{
    private readonly IStepBoundaryReduction[] _reductions;
    private readonly CollectiveValue[] _partials;

    // The tick whose result the workers hold; 0 before the first, and -1 from a fold until its result is applied (a circuit
    // restored in place runs the same tick again, with another result).
    private long _applied;

    internal StepBoundary(ExecutionShape shape, IReadOnlyList<IStepBoundaryReduction> reductions)
    {
        for (var i = 0; i < reductions.Count; i++)
        {
            if (reductions[i].MissingWorker is >= 0 and var missing)
            {
                throw new InvalidOperationException(
                    $"worker {shape.GlobalId(missing)} did not join step-boundary collective {i}; replicas must build identical graphs");
            }
        }

        _reductions = [.. reductions];
        _partials = new CollectiveValue[_reductions.Length];
        Kinds = [.. _reductions.Select(r => r.Kind)];
    }

    /// <summary>Each collective's kind, by position. Every process must have the same.</summary>
    internal CollectiveKind[] Kinds { get; }

    /// <summary>This process's partials of <paramref name="tick"/>, once every one of its workers has finished it.</summary>
    internal TickDone Fold(long tick)
    {
        for (var i = 0; i < _reductions.Length; i++)
        {
            _partials[i] = _reductions[i].Fold();
        }

        _applied = -1;

        return new TickDone(tick, _partials);
    }

    /// <summary>Apply a boundary's result to this process's workers, unless they hold it already.</summary>
    internal void Apply(in BoundaryResult result)
    {
        if (result.Values is not { } values || result.Tick == _applied)
        {
            return;
        }

        if (values.Length != _reductions.Length)
        {
            throw new InvalidOperationException(
                $"the result of tick {result.Tick} has {values.Length} collectives, this process {_reductions.Length}");
        }

        for (var i = 0; i < values.Length; i++)
        {
            if (values[i].HasValue)
            {
                _reductions[i].Apply(values[i].Value);
            }
        }

        _applied = result.Tick;
    }

    /// <summary>Let go of the workers (a circuit disposed with a worker abandoned).</summary>
    internal void Clear() => Array.Clear(_reductions);

    internal static void Join<T>(T?[] slots, int localIndex, T participant)
        where T : class
    {
        if (slots[localIndex] is not null)
        {
            throw new InvalidOperationException(
                $"local worker {localIndex} joined the same step-boundary collective twice; replicas must build identical graphs");
        }

        slots[localIndex] = participant;
    }
}

/// <summary>The control plane's side of the step boundary: combines the partials of every process.</summary>
internal sealed class BoundaryCombiner(CollectiveKind[] kinds, int processes)
{
    private readonly CollectiveValue[] _values = new CollectiveValue[kinds.Length];

    /// <summary>The last boundary's result; the default before the first.</summary>
    internal BoundaryResult Last { get; private set; }

    /// <summary>Combine one tick's "done" of every process, in any order. A set that is not complete, or not all of one
    /// tick, is refused, and <see cref="Last"/> stays.</summary>
    internal BoundaryResult Combine(ReadOnlySpan<TickDone> dones)
    {
        if (dones.Length != processes)
        {
            throw new InvalidOperationException($"{dones.Length} of {processes} processes are done");
        }

        var tick = dones[0].Tick;
        foreach (ref readonly var done in dones)
        {
            if (done.Tick != tick || done.Partials.Length != kinds.Length)
            {
                throw new InvalidOperationException(
                    $"processes disagree: tick {done.Tick} with {done.Partials.Length} collectives, " +
                    $"where tick {tick} with {kinds.Length} was expected");
            }
        }

        for (var i = 0; i < kinds.Length; i++)
        {
            var value = default(CollectiveValue);
            foreach (ref readonly var done in dones)
            {
                value = CollectiveValue.Combine(kinds[i], value, done.Partials[i]);
            }

            _values[i] = value;
        }

        return Last = new BoundaryResult(tick, _values);
    }
}
