// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using DbspNet.Core.Circuit;

namespace DbspNet.Tests.Circuit;

/// <summary>
/// The exchange contract (<see cref="ExchangePort{TBatch}"/>, docs/design-distributed.md D4(b)) on the single-process
/// backend, driven directly: what the exchange operators do not use themselves (several batches to one destination), and
/// what they must never do.
/// </summary>
public class ExchangePortTests
{
    private const int W = 3;

    private static ExchangePort<T>[] Open<T>(LocalExchange<T> exchange, int workers = W, CancellationToken abort = default) =>
        [.. Enumerable.Range(0, workers).Select(w => exchange.OpenPort(new WorkerIdentity(w, w), codec: null, abort))];

    // One tick: every worker runs the body on its own thread, and all are joined (the end-of-tick barrier).
    private static void Tick<T>(ExchangePort<T>[] ports, Action<ExchangePort<T>> body)
    {
        var errors = new Exception?[ports.Length];
        var threads = ports.Select((p, i) => new Thread(() =>
        {
            try
            {
                body(p);
            }
            catch (Exception e)
            {
                errors[i] = e;
            }
        }) { IsBackground = true }).ToArray();
        foreach (var t in threads)
        {
            t.Start();
        }

        foreach (var t in threads)
        {
            Assert.True(t.Join(TimeSpan.FromSeconds(60)), "a worker did not finish its tick");
        }

        if (errors.OfType<Exception>().ToArray() is { Length: > 0 } failed)
        {
            throw new AggregateException(failed);
        }
    }

    [Fact]
    public void EveryBatchArrivesOnce_InTheOrderItsSourceSentIt()
    {
        using var exchange = new LocalExchange<string>(ExecutionShape.SingleProcess(W));
        var ports = Open(exchange);
        for (var tick = 0; tick < 3; tick++)
        {
            var got = new List<(int Source, string Batch)>[W];
            var rows = new long[W];
            Tick(ports, p =>
            {
                // Worker w sends (w + d + tick) % 4 batches to d: none, one and several in one tick.
                var me = p.Worker.GlobalId;
                for (var n = 0; n < 4; n++)
                {
                    for (var d = 0; d < W; d++)
                    {
                        if (n < (me + d + tick) % 4)
                        {
                            p.Send(d, $"{tick}:{me}>{d}#{n}", rows: 10 + n);
                        }
                    }
                }

                p.Complete();
                got[me] = [];
                while (p.Receive(out var source, out var batch))
                {
                    got[me].Add((source, batch));
                }

                rows[me] = p.ReceivedRows;
            });

            for (var d = 0; d < W; d++)
            {
                var sent = Enumerable.Range(0, W).SelectMany(s =>
                    Enumerable.Range(0, (s + d + tick) % 4).Select(n => (s, $"{tick}:{s}>{d}#{n}"))).ToArray();
                Assert.Equal(sent, got[d]);
                Assert.Equal(Enumerable.Range(0, W).Sum(s => Enumerable.Range(0, (s + d + tick) % 4).Sum(n => 10L + n)), rows[d]);
            }
        }
    }

    [Fact]
    public void ReceiveAll_HoldsMoreBatchesThanWorkers()
    {
        using var exchange = new LocalExchange<string>(ExecutionShape.SingleProcess(W));
        var got = new string?[W][];
        Tick(Open(exchange), p =>
        {
            for (var n = 0; n < 5; n++)
            {
                p.Send(0, $"{p.Worker.GlobalId}#{n}", 1);
            }

            p.Complete();
            got[p.Worker.GlobalId] = p.ReceiveAll();
        });

        Assert.Equal(
            Enumerable.Range(0, W).SelectMany(s => Enumerable.Range(0, 5).Select(n => $"{s}#{n}")),
            got[0].Where(b => b is not null));
        Assert.All(got[1], Assert.Null);
    }

    [Fact]
    public void ABroadcastIsOneObject_AndMetadataReachesWorkersThatWereSentNothing()
    {
        using var exchange = new LocalExchange<int[]>(ExecutionShape.SingleProcess(W));
        var ports = Open(exchange);
        var batch = new[] { 1, 2 };
        var got = new int[]?[W][];
        var meta = new Int128[]?[W][];
        var rows = new long[W];
        void Body(ExchangePort<int[]> p, bool withMetadata)
        {
            var me = p.Worker.GlobalId;
            if (me == 1)
            {
                p.Broadcast(batch, 2);
            }

            p.Complete(withMetadata && me != 2 ? [me, Int128.MaxValue - me] : null);
            got[me] = p.ReceiveAll();
            rows[me] = p.ReceivedRows;
            meta[me] = [.. Enumerable.Range(0, W).Select(p.Metadata)];
        }

        Tick(ports, p => Body(p, true));
        for (var w = 0; w < W; w++)
        {
            Assert.Same(batch, Assert.Single(got[w], b => b is not null));
            Assert.Equal(2, rows[w]);
            Assert.Equal([0, Int128.MaxValue], meta[w][0]!);
            Assert.Equal([1, Int128.MaxValue - 1], meta[w][1]!);
            Assert.Null(meta[w][2]);
        }

        // Nothing of one tick shows in the next.
        Tick(ports, p => Body(p, false));
        Assert.All(meta, m => Assert.All(m, Assert.Null));
    }

    [Fact]
    public void AMulticast_IsOneObjectForTheWorkersItNames_AndNothingForTheOthers()
    {
        using var exchange = new LocalExchange<int[]>(ExecutionShape.SingleProcess(W));
        var batch = new[] { 1, 2 };
        var got = new int[]?[W][];
        var rows = new long[W];
        Tick(Open(exchange), p =>
        {
            var me = p.Worker.GlobalId;
            if (me == 1)
            {
                p.Multicast([0, W - 1], batch, 2);
            }

            p.Complete();
            got[me] = p.ReceiveAll();
            rows[me] = p.ReceivedRows;
        });

        for (var w = 0; w < W; w++)
        {
            Assert.Equal(w is 0 or W - 1 ? [batch] : Array.Empty<int[]>(), got[w].Where(b => b is not null));
            Assert.Equal(w is 0 or W - 1 ? 2 : 0, rows[w]);
        }
    }

    [Fact]
    public void ReceivedRows_StartOverEachTick()
    {
        using var exchange = new LocalExchange<string>(ExecutionShape.SingleProcess(W));
        var ports = Open(exchange);
        var rows = new long[W];
        void Body(ExchangePort<string> p, bool send)
        {
            if (send)
            {
                p.Send(0, "x", 7);
            }

            p.Complete();
            p.ReceiveAll();
            rows[p.Worker.GlobalId] = p.ReceivedRows;
        }

        Tick(ports, p => Body(p, true));
        Assert.Equal([21, 0, 0], rows);
        Tick(ports, p => Body(p, false));
        Assert.Equal([0, 0, 0], rows);
    }

    /// <summary>The exchange keeps no delivered batch alive: neither a first one, nor one in the overflow while a later
    /// one is still to come.</summary>
    [Fact]
    public void ADeliveredBatchIsDropped()
    {
        using var exchange = new LocalExchange<object>(ExecutionShape.SingleProcess(1));
        var port = exchange.OpenPort(new WorkerIdentity(0, 0), codec: null, default);
        SendThree(port);
        var first = ReceiveOne(port);
        Assert.False(Alive(first));
        var second = ReceiveOne(port);
        Assert.False(Alive(second));
        var third = ReceiveOne(port);
        Assert.False(Alive(third));
        Assert.False(port.Receive(out _, out _));

        [MethodImpl(MethodImplOptions.NoInlining)]
        static void SendThree(ExchangePort<object> port)
        {
            port.Send(0, new object(), 1);
            port.Send(0, new object(), 1);
            port.Send(0, new object(), 1);
            port.Complete();
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        static WeakReference ReceiveOne(ExchangePort<object> port)
        {
            Assert.True(port.Receive(out _, out var batch));
            return new WeakReference(batch);
        }

        static bool Alive(WeakReference r)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            return r.IsAlive;
        }
    }

    [Fact]
    public void AWorkerThatNeverCompletes_IsReleasedByTheAbort()
    {
        using var exchange = new LocalExchange<string>(ExecutionShape.SingleProcess(W));
        using var abort = new CancellationTokenSource();
        var received = 0;
        var e = Assert.Throws<AggregateException>(() => Tick(Open(exchange, abort: abort.Token), p =>
        {
            p.Send(0, "x", 1);
            if (p.Worker.GlobalId == 1)
            {
                abort.Cancel();
                throw new InvalidOperationException("the root fault");
            }

            p.Complete();
            while (p.Receive(out _, out _))
            {
                Interlocked.Increment(ref received);
            }
        }));

        Assert.Equal(0, received);
        Assert.Equal(W, e.InnerExceptions.Count);
        Assert.Equal(W - 1, e.InnerExceptions.OfType<OperationCanceledException>().Count());
    }

    [Fact]
    public void MisuseThrows()
    {
        using var exchange = new LocalExchange<string>(ExecutionShape.SingleProcess(1));
        var port = exchange.OpenPort(new WorkerIdentity(0, 0), codec: null, default);
        Assert.Throws<InvalidOperationException>(() => port.Receive(out _, out _));

        port.Send(0, "a", 1);
        Assert.Throws<InvalidOperationException>(() => port.Receive(out _, out _));
        Assert.Throws<InvalidOperationException>(() => port.ReceivedRows);
        port.Complete();
        Assert.Throws<InvalidOperationException>(() => port.Send(0, "b", 1));
        Assert.Throws<InvalidOperationException>(() => port.Complete());
        Assert.Throws<InvalidOperationException>(() => port.Metadata(0));

        Assert.True(port.Receive(out _, out _));
        Assert.Throws<InvalidOperationException>(() => port.Send(0, "c", 1));
        Assert.Throws<InvalidOperationException>(() => port.ReceivedRows);
        Assert.False(port.Receive(out _, out _));
        Assert.Equal(1, port.ReceivedRows);

        // Drained: the next tick begins.
        port.Send(0, "d", 2);
    }

    /// <summary>A worker that left a batch behind would find it among the next tick's: the sender refuses first.</summary>
    [Fact]
    public void ATickThatLeavesABatchBehind_FailsTheNextOne()
    {
        using var exchange = new LocalExchange<string>(ExecutionShape.SingleProcess(2));
        var ports = Open(exchange, workers: 2);
        Tick(ports, p =>
        {
            p.Send(1, "x", 1);
            p.Complete();
            p.Await();
            if (p.Worker.GlobalId == 0)
            {
                Assert.False(p.Receive(out _, out _));
            }
        });

        Assert.Throws<InvalidOperationException>(() => ports[0].Send(0, "y", 1));
        Assert.Throws<InvalidOperationException>(() => ports[0].Complete());
    }

    /// <summary>Its barrier has only the local workers, so a partial exchange would complete without the others' rows.</summary>
    [Fact]
    public void APartialExchangeOpensPorts_ButRefusesToComplete()
    {
        using var exchange = new LocalExchange<string>(ExecutionShape.Partial(4, 2));
        var port = exchange.OpenPort(new WorkerIdentity(2, 0), codec: null, default);
        Assert.Equal(4, port.Workers);
        Assert.Equal(4, port.HeldBuckets);
        port.Send(3, "x", 1);
        Assert.Throws<NotSupportedException>(() => port.Complete());
    }
}
