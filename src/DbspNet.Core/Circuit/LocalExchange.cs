// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit;

/// <summary>
/// The single-process exchange: a <c>W×W</c> mailbox grid plus a <see cref="Barrier"/> over the workers. A batch is
/// handed over as the object it is. One instance is shared by every replica's copy of the same exchange operator (the
/// replicas reach it at the same point in their identical operator sequences).
/// </summary>
/// <remarks>
/// Each tick, worker <c>w</c> writes its <em>row</em> of the grid (cells <c>[w, 0..W-1]</c>), completes, and meets its
/// peers at the barrier in its first receive: all sources complete at once. It then reads its <em>column</em>
/// (<c>[0..W-1, w]</c>). Writers touch disjoint rows, so there is no write/write race; the barrier's release/acquire
/// fence makes every row visible before any column is read; and <see cref="ParallelCircuit"/>'s end-of-tick barrier
/// separates a tick's reads from the next tick's writes. So a reader clears its column as it reads, which frees the
/// batches at once: a bucket kept in the grid stayed alive for a whole tick after its gather, 4.2 GB after ivm-bench's
/// largest tick (docs/design-bounded-memory.md §4).
/// </remarks>
internal sealed class LocalExchange<TBatch> : IExchangeBackend<TBatch>
{
    private readonly ExecutionShape _shape;
    private readonly Cell[,] _cells;
    private readonly long[,] _rows; // sent this tick, by source and destination
    private readonly Int128[]?[] _metadata; // by source
    private readonly Barrier _barrier;
    private readonly BarrierWait _wait;

    internal LocalExchange(ExecutionShape shape, string label = "exchange")
    {
        var workers = shape.Workers;
        _shape = shape;
        Label = label;
        _cells = new Cell[workers, workers];
        _rows = new long[workers, workers];
        _metadata = new Int128[]?[workers];
        _barrier = new Barrier(shape.LocalWorkers);
        _wait = new BarrierWait(_barrier);
        Census = ExchangeCensus.Enabled ? new ExchangeCensusMatrix(workers) : null;
    }

    public int Id { get; set; } = -1;

    public string Label { get; }

    public ExchangeCensusMatrix? Census { get; }

    public ExchangePort<TBatch> OpenPort(WorkerIdentity worker, CodecSource<TBatch>? codec, CancellationToken abort) => new Port(this, worker, abort);

    public void Dispose()
    {
        // A worker abandoned by the hang watch may still hold this exchange: drop the batches.
        Array.Clear(_cells);
        _barrier.Dispose();
    }

    // What one worker sent another this tick. The first batch sits in the grid itself: every operator sends whole
    // buckets, so there is no second one unless a sender splits them.
    private struct Cell
    {
        public bool Full;
        public TBatch First;
        public List<TBatch>? More;
    }

    private enum State
    {
        /// <summary>Received all of the last tick (or none yet): the next send begins a tick.</summary>
        Drained,
        Sending,
        Completed,
        Receiving,
    }

    private sealed class Port(LocalExchange<TBatch> exchange, WorkerIdentity worker, CancellationToken abort)
        : ExchangePort<TBatch>(exchange, worker, exchange._shape.Workers)
    {
        private State _state;
        private int _source; // receiving: the source being read,
        private int _next;   // and which of its batches comes next

        // Buckets are handed over whole after the split, so the sender holds one for every destination.
        internal override int HeldBuckets => Workers;

        internal override void Send(int destination, TBatch batch, long rows)
        {
            Begin();
            var me = Worker.GlobalId;
            ref var cell = ref exchange._cells[me, destination];
            if (!cell.Full)
            {
                cell.First = batch;
                cell.Full = true;
            }
            else
            {
                (cell.More ??= []).Add(batch);
            }

            exchange._rows[me, destination] += rows;
        }

        internal override void Multicast(ReadOnlySpan<int> destinations, TBatch batch, long rows)
        {
            foreach (var j in destinations)
            {
                Send(j, batch, rows);
            }
        }

        internal override void Broadcast(TBatch batch, long rows)
        {
            for (var j = 0; j < Workers; j++)
            {
                Send(j, batch, rows);
            }
        }

        internal override void Complete(Int128[]? metadata = null)
        {
            Begin();

            // The barrier is over this process's workers only: without a transport it would complete an exchange that
            // lacks the other processes' rows.
            exchange._shape.RequireWhole("complete an exchange");
            exchange._metadata[Worker.GlobalId] = metadata;
            _state = State.Completed;
        }

        internal override void Await()
        {
            if (_state == State.Receiving)
            {
                return;
            }

            Require(State.Completed, "receive before completing");
            Wait();
            _source = 0;
            _next = 0;
            _state = State.Receiving;
        }

        internal override bool Receive(out int source, out TBatch batch)
        {
            Await();
            var me = Worker.GlobalId;
            for (; _source < Workers; _source++, _next = 0)
            {
                ref var cell = ref exchange._cells[_source, me];
                if (!cell.Full)
                {
                    continue;
                }

                // Drop the grid's reference to each batch as it is delivered.
                source = _source;
                if (_next == 0)
                {
                    batch = cell.First;
                    cell.First = default!;
                }
                else
                {
                    batch = cell.More![_next - 1];
                    cell.More[_next - 1] = default!;
                }

                if (++_next > (cell.More?.Count ?? 0))
                {
                    cell.More = null;
                    cell.Full = false;
                }

                return true;
            }

            source = -1;
            batch = default!;
            _state = State.Drained;
            return false;
        }

        internal override long ReceivedRows
        {
            get
            {
                Require(State.Drained, "read the received rows before receiving everything");
                long rows = 0;
                for (var src = 0; src < Workers; src++)
                {
                    rows += exchange._rows[src, Worker.GlobalId];
                }

                return rows;
            }
        }

        internal override Int128[]? Metadata(int source)
        {
            Require(State.Drained, "read a source's metadata before receiving everything");
            return exchange._metadata[source];
        }

        // The first send (or the completion) of a tick.
        private void Begin()
        {
            if (_state == State.Sending)
            {
                return;
            }

            Require(State.Drained, "send after completing, or before receiving all of the last tick");
            var me = Worker.GlobalId;
            for (var j = 0; j < Workers; j++)
            {
                if (exchange._cells[me, j].Full)
                {
                    throw new InvalidOperationException(
                        $"exchange {exchange.Id} ({exchange.Label}): worker {j} did not receive all that worker {me} sent it in the last tick");
                }

                exchange._rows[me, j] = 0;
            }

            _state = State.Sending;
        }

        private void Require(State state, string what)
        {
            if (_state != state)
            {
                throw new InvalidOperationException($"exchange {exchange.Id} ({exchange.Label}): worker {Worker.GlobalId} cannot {what}");
            }
        }

        /// <summary>
        /// Rendezvous: block until all workers have completed. The abort releases waiters if another worker faults
        /// this tick (an exception is a conditional skip the barrier cannot otherwise survive); a released waiter
        /// throws <see cref="OperationCanceledException"/>.
        /// </summary>
        private void Wait()
        {
            StepFaults.InExchange();

            // The hang watch reads where each worker waits (docs/design-robustness.md, Phase 3).
            var point = exchange._wait;
            var progress = WorkerProgress.Current;
            progress?.EnterWait(WorkerState.AtExchange, point);
            try
            {
                PressureRelief.WaitRelieving(point, PressureRelief.Current, abort, progress);
            }
            finally
            {
                progress?.ExitWait();
            }
        }
    }
}
