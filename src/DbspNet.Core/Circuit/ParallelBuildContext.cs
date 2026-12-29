// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>
/// Per-replica context threaded through a <see cref="ParallelCircuit"/> build so
/// the (otherwise identical) constructor closure can wire each replica's
/// exchange operators to the right worker identity and the right shared
/// exchange. A plain <see cref="RootCircuit.Build(Action{CircuitBuilder})"/>
/// passes none, in which case <c>exchange</c> degrades to the identity.
/// </summary>
/// <remarks>
/// Every replica gets its own context (distinct <see cref="Identity"/>) but they
/// all share one <c>exchanges</c> registry. Replicas are built sequentially,
/// so the first replica's <see cref="OpenExchange{TBatch}"/> calls create the
/// exchanges and later replicas reuse them by position: the i-th exchange in
/// every replica's identical operator sequence maps to <c>exchanges[i]</c>.
/// </remarks>
internal sealed class ParallelBuildContext
{
    private readonly List<IExchange> _exchanges;
    private int _nextExchange;

    private readonly List<IStepBoundaryReduction> _reductions;
    private int _nextReduction;

    // What makes this circuit's exchanges, one for all its replicas; null makes local ones.
    private readonly IExchangeFactory? _factory;

    internal ParallelBuildContext(
        ExecutionShape shape,
        int localIndex,
        List<IExchange> exchanges,
        CancellationToken abort,
        List<IStepBoundaryReduction>? reductions = null,
        IExchangeFactory? factory = null)
    {
        Shape = shape;
        Identity = shape.Identity(localIndex);
        _exchanges = exchanges;
        Abort = abort;
        _reductions = reductions ?? [];
        _factory = factory;
    }

    /// <summary>
    /// The step-boundary reduction at the current position in the build, by the same positional
    /// rule as <see cref="OpenExchange{TBatch}"/>: the i-th call in every replica's identical build
    /// maps to <c>reductions[i]</c>. Not thread-safe — replicas are built sequentially.
    /// </summary>
    internal TReduction NextReduction<TReduction>(Func<TReduction> factory)
        where TReduction : IStepBoundaryReduction
    {
        var index = _nextReduction++;
        if (index == _reductions.Count)
        {
            _reductions.Add(factory());
        }

        return (TReduction)_reductions[index];
    }

    /// <summary>The circuit's workers, and which of them this process hosts.</summary>
    internal ExecutionShape Shape { get; }

    /// <summary>This replica's worker: its global id and its local index.</summary>
    internal WorkerIdentity Identity { get; }

    /// <summary>The global worker count <c>W</c>: whether there is an exchange, and how many ways it splits.</summary>
    internal int Workers => Shape.Workers;

    /// <summary>
    /// Cancelled when any worker faults mid-tick, to release peers parked on an
    /// exchange barrier. Shared by all exchanges of this circuit.
    /// </summary>
    internal CancellationToken Abort { get; }

    /// <summary>
    /// This replica's port of the exchange at the current position in the build. The first replica to
    /// reach this position creates the exchange; subsequent replicas reuse it. Not thread-safe — replicas
    /// are built sequentially.
    /// </summary>
    /// <param name="payload">What it sends, if <see cref="HasTransport"/>; not looked at otherwise.</param>
    /// <param name="view">The view being compiled, for errors.</param>
    internal ExchangePort<TBatch> OpenExchange<TBatch>(string label, ExchangePayload? payload, string? view)
    {
        var index = _nextExchange++;
        if (index == _exchanges.Count)
        {
            IExchangeBackend<TBatch> created = _factory is null
                ? new LocalExchange<TBatch>(Shape, label)
                : _factory.Create<TBatch>(Shape, index, label);
            created.Id = index;
            _exchanges.Add(created);
        }

        var exchange = (IExchangeBackend<TBatch>)_exchanges[index];
        if (_factory is null)
        {
            return exchange.OpenPort(Identity, codec: null, Abort);
        }

        var codec = new CodecSource<TBatch>($"{index} ({label})", label, view, payload);
        var port = exchange.OpenPort(Identity, codec, Abort);
        codec.Parts = port.HeldBuckets;
        (_codecs ??= []).Add(codec);
        return port;
    }

    /// <summary>Whether this circuit's exchanges send bytes, so that each must be told its rows' format.</summary>
    internal bool HasTransport => _factory is not null;

    // This replica's ports' codecs, made once it is built.
    private List<ICodecSource>? _codecs;

    /// <summary>This replica's exchanges, for D13. Once it is built.</summary>
    internal IEnumerable<PlanFact> DescribeExchanges() => _codecs?.Select(c => c.Describe()) ?? [];

    /// <summary>The replica is built, and every format attached: make its ports' codecs, or throw naming each exchange that
    /// cannot have one.</summary>
    internal void ResolveCodecs()
    {
        if (_codecs is null)
        {
            return;
        }

        var problems = new List<ExchangeProblem>();
        foreach (var codec in _codecs)
        {
            if (codec.Resolve() is { } problem)
            {
                problems.Add(problem);
            }
        }

        if (problems.Count > 0)
        {
            throw new ExchangeFormatException(problems);
        }
    }
}
