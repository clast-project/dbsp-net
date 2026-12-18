// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit;

/// <summary>
/// Non-generic handle for an exchange's shared state, so a
/// <see cref="ParallelBuildContext"/> can hold a registry of differently-typed
/// coordinators and dispose them uniformly.
/// </summary>
internal interface IExchangeCoordinator : IDisposable
{
    /// <summary>Position in the build's coordinator registry (the census names exchanges by it).</summary>
    int Id { get; set; }

    /// <summary>The kind of exchange or rendezvous, for the census.</summary>
    string Label { get; }

    /// <summary>This exchange's volume census; null unless <c>DBSPNET_EXCHANGE_CENSUS</c> is set.</summary>
    ExchangeCensusMatrix? Census { get; }
}

/// <summary>
/// The cross-worker rendezvous for one <c>exchange</c> instance: a
/// <c>W×W</c> mailbox grid plus a <see cref="Barrier"/> over the <c>W</c>
/// worker threads. One coordinator is shared by every replica's copy of the
/// same exchange operator (the replicas reach it at the same point in their
/// identical operator sequences).
/// </summary>
/// <remarks>
/// Each tick, worker <c>w</c> writes its <em>row</em> (cells
/// <c>[w, 0..W-1]</c>) — the buckets it is sending to every destination — then
/// all workers rendezvous at <see cref="Wait"/>. After the barrier each worker
/// reads its <em>column</em> (<c>[0..W-1, w]</c>): the buckets every worker
/// addressed to it. Writers touch disjoint rows so there is no write/write
/// race; the barrier's release/acquire fence makes every row visible before
/// any column is read. The grid is fully overwritten each tick (a worker
/// publishes all <c>W</c> cells of its row, empty buckets included), and
/// <see cref="ParallelCircuit"/>'s end-of-tick barrier separates a tick's
/// reads from the next tick's writes — so a reader may clear its column as it
/// gathers (<see cref="Take"/>), which frees the buckets at once.
/// </remarks>
internal sealed class ExchangeCoordinator<T> : IExchangeCoordinator
{
    private readonly T[,] _mailbox;
    private readonly Barrier _barrier;

    internal ExchangeCoordinator(int workers, string label = "exchange")
    {
        Workers = workers;
        Label = label;
        _mailbox = new T[workers, workers];
        _barrier = new Barrier(workers);
        Census = ExchangeCensus.Enabled ? new ExchangeCensusMatrix(workers) : null;
    }

    public int Id { get; set; } = -1;

    public string Label { get; }

    public ExchangeCensusMatrix? Census { get; }

    /// <summary>Census: worker <paramref name="from"/> sends <paramref name="measured"/> to
    /// <paramref name="to"/> this tick. Callers check <see cref="ExchangeCensus.Enabled"/> first.</summary>
    internal void Count(int from, int to, (long Rows, long Bytes) measured) => Census?.Add(from, to, measured);

    /// <summary>Number of workers <c>W</c> — the grid is <c>W×W</c>.</summary>
    internal int Workers { get; }

    /// <summary>Publish the bucket worker <paramref name="from"/> is sending to worker <paramref name="to"/>.</summary>
    internal void Publish(int from, int to, T payload) => _mailbox[from, to] = payload;

    /// <summary>
    /// Rendezvous: block until all <c>W</c> workers have published their rows.
    /// <paramref name="abort"/> releases waiters if another worker faults this
    /// tick (an exception is a conditional skip the barrier cannot otherwise
    /// survive); a released waiter throws <see cref="OperationCanceledException"/>.
    /// </summary>
    internal void Wait(CancellationToken abort)
    {
        StepFaults.InExchange();

        // The hang watch reads where each worker waits (docs/design-robustness.md, Phase 3).
        var progress = WorkerProgress.Current;
        progress?.EnterWait(WorkerState.AtExchange, _barrier);
        try
        {
            PressureRelief.WaitRelieving(_barrier, PressureRelief.Current, abort, progress);
        }
        finally
        {
            progress?.ExitWait();
        }
    }

    /// <summary>Read the bucket worker <paramref name="from"/> sent to worker <paramref name="to"/>.</summary>
    internal T Read(int from, int to) => _mailbox[from, to];

    /// <summary>Read the bucket and drop the grid's reference to it: the reader has its column to
    /// itself until the end-of-tick barrier, and a bucket kept in the grid stayed alive for a whole
    /// tick after its gather — 4.2 GB after ivm-bench's largest tick (docs/design-bounded-memory.md §4).</summary>
    internal T Take(int from, int to)
    {
        var payload = _mailbox[from, to];
        _mailbox[from, to] = default!;
        return payload;
    }

    public void Dispose()
    {
        // A worker abandoned by the hang watch may still hold this coordinator: drop the buckets.
        Array.Clear(_mailbox);
        _barrier.Dispose();
    }
}
