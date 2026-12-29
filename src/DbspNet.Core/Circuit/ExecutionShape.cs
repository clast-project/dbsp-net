// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>
/// Which workers a <see cref="ParallelCircuit"/> has, and which of them this process hosts
/// (docs/design-distributed.md §6.5, seam 1). <see cref="Workers"/> is the global count: it decides partitioning,
/// exchange fan-out, whether an exchange exists at all, and the W a snapshot records.
/// <see cref="LocalWorkers"/> counts threads, local barriers and per-thread slots.
/// </summary>
/// <remarks>
/// A whole shape (<see cref="SingleProcess"/>) is the normal case, where the two counts are equal. A partial shape on its own can
/// be built, so tests can check that its replicas are the ones the whole circuit would have, but
/// <see cref="ParallelCircuit"/> refuses to step it, feed it, read it or checkpoint it. As a group of a cluster
/// (<see cref="InCluster"/>) it takes its share of an input and runs ticks (<see cref="ParallelCircuit.RunTick"/>).
/// </remarks>
internal sealed class ExecutionShape
{
    private readonly int[] _localIds;

    private ExecutionShape(int workers, int[] localIds)
    {
        Workers = workers;
        _localIds = localIds;
    }

    /// <summary>All <paramref name="workers"/> workers in this process.</summary>
    internal static ExecutionShape SingleProcess(int workers)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(workers, 1);
        return new ExecutionShape(workers, [.. Enumerable.Range(0, workers)]);
    }

    /// <summary>One process of a cluster of <paramref name="workers"/> workers, hosting those with the global ids
    /// <paramref name="localIds"/> (ascending).</summary>
    internal static ExecutionShape Partial(int workers, params int[] localIds)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(workers, 1);
        ArgumentNullException.ThrowIfNull(localIds);
        if (localIds.Length == 0)
        {
            throw new ArgumentException("a process hosts at least one worker", nameof(localIds));
        }

        var previous = -1;
        foreach (var id in localIds)
        {
            if (id <= previous || id >= workers)
            {
                throw new ArgumentException($"worker ids must be ascending and in [0, {workers})", nameof(localIds));
            }

            previous = id;
        }

        return new ExecutionShape(workers, [.. localIds]);
    }

    /// <summary>What the public compile entry points of the SQL compiler build for a worker count: every worker in this
    /// process. Tests can give those circuits another exchange backend (<see cref="DefaultExchanges"/>).</summary>
    internal static ExecutionShape OfWorkers(int workers)
    {
        var shape = SingleProcess(workers);
        return DefaultExchanges is { } exchanges ? shape.WithExchanges(exchanges) : shape;
    }

    /// <summary>Tests only: <see cref="Exchanges"/> of every shape <see cref="OfWorkers"/> makes. Set once, before any circuit.</summary>
    internal static Func<IExchangeFactory>? DefaultExchanges { get; set; }

    /// <summary>The same workers, with <see cref="Exchanges"/>.</summary>
    internal ExecutionShape WithExchanges(Func<IExchangeFactory> exchanges)
    {
        ArgumentNullException.ThrowIfNull(exchanges);
        return new ExecutionShape(Workers, _localIds) { Exchanges = exchanges, Cluster = Cluster, Group = Group };
    }

    /// <summary>The same workers, as group <paramref name="group"/> of the cluster <paramref name="placement"/>, whose exchanges
    /// reach the other groups.</summary>
    internal ExecutionShape InCluster(ClusterPlacement placement, int group, Func<IExchangeFactory> exchanges)
    {
        ArgumentNullException.ThrowIfNull(placement);
        ArgumentNullException.ThrowIfNull(exchanges);
        if (placement.Workers != Workers || (uint)group >= (uint)placement.Groups || !placement.WorkersOf(group).SequenceEqual(_localIds))
        {
            throw new ArgumentException(
                $"workers [{string.Join(",", _localIds)}] of {Workers} are not group {group} of the placement {placement}", nameof(placement));
        }

        return new ExecutionShape(Workers, _localIds) { Exchanges = exchanges, Cluster = placement, Group = group };
    }

    /// <summary>The cluster this process is a group of; null outside one.</summary>
    internal ClusterPlacement? Cluster { get; private init; }

    /// <summary>Which group of <see cref="Cluster"/> it is.</summary>
    internal int Group { get; private init; }

    /// <summary>A new factory for each circuit built with this shape (a program can be rebuilt with it), when batches leave as
    /// bytes; every exchange then needs a codec. Null: <see cref="LocalExchange{TBatch}"/>, which hands over objects.</summary>
    internal Func<IExchangeFactory>? Exchanges { get; private init; }

    /// <summary>The global worker count W, over every process.</summary>
    internal int Workers { get; }

    /// <summary>The number of workers this process hosts.</summary>
    internal int LocalWorkers => _localIds.Length;

    /// <summary>Whether this process hosts every worker.</summary>
    internal bool IsWhole => _localIds.Length == Workers;

    /// <summary>The global id, in <c>[0, Workers)</c>, of the worker at <paramref name="localIndex"/>.</summary>
    internal int GlobalId(int localIndex) => _localIds[localIndex];

    /// <summary>The local index of the worker with global id <paramref name="worker"/>; negative when another process
    /// hosts it.</summary>
    internal int LocalIndexOf(int worker) => Array.BinarySearch(_localIds, worker);

    /// <summary>
    /// Throw unless this process hosts every worker and is its own control plane. Whatever needs the other workers' rows or
    /// state asks this first: it would hang or leave out their part (docs/design-distributed.md §6.5). A group of a cluster is
    /// refused even if it is the only one: between ticks it may not hold the last boundary's result yet (D8).
    /// </summary>
    internal void RequireWhole(string what)
    {
        if (Cluster is not null)
        {
            throw new NotSupportedException(
                $"cannot {what}: this is group {Group} of a cluster, with {LocalWorkers} of its {Workers} workers");
        }

        RequireReachable(what);
    }

    /// <summary>
    /// Throw unless every worker is in this process or in another group of its cluster: for what each group does with its own
    /// share. A partial circuit without a cluster is refused, since nobody has the rest.
    /// </summary>
    internal void RequireReachable(string what)
    {
        if (!IsWhole && Cluster is null)
        {
            throw new NotSupportedException(
                $"cannot {what}: this process hosts {LocalWorkers} of the circuit's {Workers} workers");
        }
    }

    /// <summary>The worker at <paramref name="localIndex"/>, both ways it is named.</summary>
    internal WorkerIdentity Identity(int localIndex) => new(_localIds[localIndex], localIndex);
}

/// <summary>
/// One worker, by its two names. They are equal in a single process, and must not be mixed up.
/// </summary>
/// <param name="GlobalId">Its id among all workers: the mailbox coordinate, worker-0 designation, its snapshot directory.</param>
/// <param name="LocalIndex">Its index in this process: replica, status, reduction and profiler slots.</param>
internal readonly record struct WorkerIdentity(int GlobalId, int LocalIndex);
