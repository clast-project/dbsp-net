// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>
/// Non-generic handle for one exchange, so a <see cref="ParallelBuildContext"/> can hold a registry of
/// differently-typed exchanges and dispose them uniformly.
/// </summary>
internal interface IExchange : IDisposable
{
    /// <summary>Position in the build's exchange registry (the census names exchanges by it).</summary>
    int Id { get; set; }

    /// <summary>The kind of exchange, for the census.</summary>
    string Label { get; }

    /// <summary>This exchange's volume census; null unless <c>DBSPNET_EXCHANGE_CENSUS</c> is set.</summary>
    ExchangeCensusMatrix? Census { get; }
}

/// <summary>
/// Makes a circuit's exchanges, for a backend other than <see cref="LocalExchange{TBatch}"/> (docs/design-distributed.md,
/// D14(b)). <see cref="ExecutionShape"/> carries what makes it. One serves one circuit, whose exchange ids count from 0, and
/// which disposes it after its workers have stopped and before its exchanges, or when its build fails.
/// </summary>
internal interface IExchangeFactory : IDisposable
{
    /// <summary>The exchange at position <paramref name="id"/> of the build. Called once for each, by the first replica this
    /// process builds; the circuit disposes it.</summary>
    IExchangeBackend<TBatch> Create<TBatch>(ExecutionShape shape, int id, string label);

    /// <summary>The incarnation of the cluster it reaches (<see cref="IGroupTransport.Incarnation"/>); 0 without one.</summary>
    long Incarnation => 0;

    /// <summary>The groups of the cluster agree on the plan: messages may come from now on. Only in a cluster.</summary>
    /// <param name="tick">The first tick the circuit will run.</param>
    /// <param name="fail">Fails the circuit from any thread (<see cref="ParallelCircuit.Abort"/>).</param>
    void Start(long tick, Action<Exception> fail)
    {
    }

    /// <summary>Every worker finished the tick, and none runs: called by the driver before it reports "done", so that a peer
    /// cannot have sent anything of the next tick. A port cannot count ticks for itself: an operator may leave its exchange out of one.</summary>
    void EndTick()
    {
    }
}

/// <summary>One exchange, as a backend implements it: it opens a port for each worker this process hosts.</summary>
internal interface IExchangeBackend<TBatch> : IExchange
{
    /// <summary>The port of <paramref name="worker"/>. <paramref name="abort"/> releases it when a peer fails.</summary>
    /// <param name="codec">The port's codec, to be asked for once the circuit is built; null in a circuit without a
    /// transport.</param>
    ExchangePort<TBatch> OpenPort(WorkerIdentity worker, CodecSource<TBatch>? codec, CancellationToken abort);
}

/// <summary>What a port says of itself whatever its batches are (the census, the stream-release scan, tests).</summary>
internal interface IExchangePort
{
    /// <summary>The exchange it belongs to.</summary>
    IExchange Exchange { get; }

    /// <summary>The worker it belongs to: the global id is its address, the local index its profiler slot.</summary>
    WorkerIdentity Worker { get; }

    /// <summary>The global worker count W: the number of destinations, and of sources.</summary>
    int Workers { get; }
}

/// <summary>
/// One worker's end of an exchange: the contract every backend implements (docs/design-distributed.md, D4(b)).
/// Once a tick a worker sends any number of batches, completes, and receives until every source has completed.
/// </summary>
/// <remarks>
/// <para><b>Ownership.</b> After <see cref="Send"/> the sender neither reads nor changes the batch: it belongs to the
/// one worker it was sent to, and the exchange drops its own reference when it delivers it. A batch given to
/// <see cref="Broadcast"/> or <see cref="Multicast"/>, and all metadata, is shared by its receivers, who must not change it. Files a spilled batch
/// holds travel with the object; a backend that crosses processes writes the rows into the receiver's own spill.</para>
/// <para><b>Batches stay whole.</b> One <see cref="Send"/> is one <see cref="Receive"/>, and a batch arrives as the kind of
/// bucket it was: operators keep one batch per source, and read a bucket by its type.</para>
/// <para><b>Order.</b> Batches from one source arrive in the order they were sent. Between sources there is no order.</para>
/// <para><b>Progress</b> (D5). Every worker sends before it receives, so <see cref="Send"/>, <see cref="Multicast"/>,
/// <see cref="Broadcast"/> and <see cref="Complete"/> must not wait for a peer to receive, unless the backend itself keeps receiving meanwhile.</para>
/// <para><b>Failure.</b> A source that fails never completes. The abort releases its peers, whose wait throws
/// <see cref="OperationCanceledException"/>. What they had received is lost with the tick, which is never retried.</para>
/// <para><b>Misuse throws:</b> sending after completing, receiving before it, or a tick that sends to a worker which did not
/// receive all of the last one. The port belongs to its worker's thread.</para>
/// </remarks>
internal abstract class ExchangePort<TBatch>(IExchange exchange, WorkerIdentity worker, int workers) : IExchangePort
{
    public IExchange Exchange { get; } = exchange;

    public WorkerIdentity Worker { get; } = worker;

    public int Workers { get; } = workers;

    /// <summary>How many outgoing buckets the sender holds at once while it splits. A split that spills divides its budget
    /// by this (docs/design-bounded-memory.md §5.32): the exchange knows when buckets leave, the worker count does not.</summary>
    internal abstract int HeldBuckets { get; }

    /// <summary>Send <paramref name="batch"/>, of <paramref name="rows"/> rows, to worker <paramref name="destination"/>.
    /// An empty batch need not be sent.</summary>
    internal abstract void Send(int destination, TBatch batch, long rows);

    /// <summary>Send one batch to each of several workers. They share it: a backend that crosses processes can send it once
    /// to each process.</summary>
    internal abstract void Multicast(ReadOnlySpan<int> destinations, TBatch batch, long rows);

    /// <summary>Send one batch to every worker, this one included. They share it.</summary>
    internal abstract void Broadcast(TBatch batch, long rows);

    /// <summary>
    /// This worker sends nothing more this tick. The completion carries the rows it sent to each destination
    /// (<see cref="ReceivedRows"/>) and <paramref name="metadata"/>: a few numbers for every worker, whether or not it was
    /// sent a batch.
    /// </summary>
    internal abstract void Complete(Int128[]? metadata = null);

    /// <summary>Wait until <see cref="Receive"/> can return without waiting. It waits by itself: this only lets a caller
    /// time the wait apart from what it does with the batches.</summary>
    internal abstract void Await();

    /// <summary>The next batch sent to this worker, waiting for one if need be; false once every source has completed
    /// and all their batches have been received.</summary>
    internal abstract bool Receive(out int source, out TBatch batch);

    /// <summary>The rows sent to this worker this tick, by every source: exact, so a gather can be sized to it. Only once
    /// <see cref="Receive"/> has returned false.</summary>
    internal abstract long ReceivedRows { get; }

    /// <summary>The metadata <paramref name="source"/> completed with. Only once <see cref="Receive"/> has returned
    /// false.</summary>
    internal abstract Int128[]? Metadata(int source);

    /// <summary>Receive everything, for a gather that chooses how to sum its batches by looking at all of them.
    /// Unused entries at the end are default.</summary>
    internal TBatch?[] ReceiveAll()
    {
        var batches = new TBatch?[Workers];
        var n = 0;
        while (Receive(out _, out var batch))
        {
            if (n == batches.Length)
            {
                Array.Resize(ref batches, 2 * n);
            }

            batches[n++] = batch;
        }

        return batches;
    }

    /// <summary>Census: this worker sends <paramref name="measured"/> to <paramref name="destination"/> this tick. Callers
    /// check <see cref="ExchangeCensus.Enabled"/> first, and measure a batch before they send it.</summary>
    internal void Count(int destination, (long Rows, long Bytes) measured) =>
        Exchange.Census?.Add(Worker.GlobalId, destination, measured);
}
