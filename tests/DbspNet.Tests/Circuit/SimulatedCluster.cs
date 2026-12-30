// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using Xunit;

namespace DbspNet.Tests.Circuit;

/// <summary>
/// What joins the groups of a simulated cluster (docs/design-distributed.md, D14): a queue for each group, in this process, that
/// loses nothing and keeps each sender's order. A message crosses as bytes, its header too, and nothing else does.
/// </summary>
internal sealed class InMemoryNetwork(int groups)
{
    private readonly Endpoint?[] _current = new Endpoint?[groups];
    private readonly int[] _connections = new int[groups];
    private long _outstanding;

    public long Messages;
    public long Broadcasts;
    public long Bytes;

    /// <summary>Frames that are neither received nor released yet.</summary>
    public long Queued => Interlocked.Read(ref _outstanding);

    /// <summary>Tests: sees each message before it is queued, and may change it; null: as it is. More than one, or none, are
    /// what a transport that breaks its contract would deliver.</summary>
    public Func<int, GroupMessage, IEnumerable<GroupMessage>>? Tamper { get; set; }

    /// <summary>Tests: may change the bytes of a frame as it crosses.</summary>
    public Action<GroupMessage, byte[]>? Damage { get; set; }

    /// <summary>Tests: may change the bytes of a message's header as it crosses.</summary>
    public Action<byte[]>? DamageHeader { get; set; }

    /// <summary>A group's end. Its n-th belongs to incarnation n.</summary>
    public IGroupTransport Connect(int group)
    {
        lock (_current)
        {
            return _current[group] = new Endpoint(this, group, ++_connections[group]);
        }
    }

    private sealed class Endpoint(InMemoryNetwork network, int group, long incarnation) : IGroupTransport
    {
        private readonly Queue<(byte[] Header, ExchangeFrame Frame)> _queue = new();
        private bool _closed;

        public long Incarnation => incarnation;

        public void Send(int to, in GroupMessage message, ReadOnlyMemory<byte> frame)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            Assert.NotEqual(group, to); // a group's own workers hand over objects
            Endpoint? peer;
            lock (network._current)
            {
                peer = network._current[to];
            }

            Interlocked.Increment(ref network.Messages);
            Interlocked.Add(ref network.Bytes, frame.Length);
            if (message.Destination == GroupMessage.WholeGroup)
            {
                Interlocked.Increment(ref network.Broadcasts);
            }

            foreach (var m in network.Tamper?.Invoke(to, message) ?? [message])
            {
                var header = new byte[GroupMessage.Bytes];
                m.Write(header);
                network.DamageHeader?.Invoke(header);
                var buffer = ArrayPool<byte>.Shared.Rent(frame.Length);
                frame.CopyTo(buffer);
                network.Damage?.Invoke(m, buffer);
                peer!.Enqueue(header, new ExchangeFrame(buffer, frame.Length));
            }
        }

        private void Enqueue(byte[] header, ExchangeFrame frame)
        {
            lock (_queue)
            {
                if (_closed)
                {
                    frame.Dispose();
                    throw new IOException($"group {group} closed its end of the link");
                }

                Interlocked.Increment(ref network._outstanding);
                _queue.Enqueue((header, frame));
                Monitor.Pulse(_queue);
            }
        }

        public bool Receive(out GroupMessage message, out ExchangeFrame frame)
        {
            lock (_queue)
            {
                while (_queue.Count == 0 && !_closed)
                {
                    Monitor.Wait(_queue);
                }

                if (_closed)
                {
                    (message, frame) = (default, null!);
                    return false;
                }

                (var header, frame) = _queue.Dequeue();
                try
                {
                    message = GroupMessage.Read(header);
                }
                catch
                {
                    frame.Dispose(); // nobody else will: the caller is given none
                    Interlocked.Decrement(ref network._outstanding);
                    throw;
                }

                Interlocked.Decrement(ref network._outstanding);
                return true;
            }
        }

        public void Dispose()
        {
            lock (_queue)
            {
                _closed = true;
                while (_queue.TryDequeue(out var left))
                {
                    left.Frame.Dispose();
                    Interlocked.Decrement(ref network._outstanding);
                }

                Monitor.PulseAll(_queue);
            }
        }
    }
}

/// <summary>
/// Several groups of a cluster in this process (docs/design-distributed.md, D14): each a program compiled for its own workers,
/// driven by a thread of its own, joined by an <see cref="InMemoryNetwork"/>. "Go" and "done" are direct calls. Every group is
/// given every push.
/// </summary>
internal sealed class SimulatedCluster : IDisposable
{
    private readonly Driver[] _drivers;
    private readonly BlockingCollection<Driver> _finished = [];
    private readonly BoundaryCombiner _combiner;
    private long _tick;
    private long _clock = long.MinValue;
    private bool _failed;
    private bool _disposed;

    /// <param name="compile">Compiles the program for a shape; the group's number comes with it, so a test can make one differ.</param>
    /// <param name="order">See <see cref="GroupExchanges.SourceOrder"/>.</param>
    public SimulatedCluster(
        ClusterPlacement placement, Func<ExecutionShape, int, ParallelCompiledProgram> compile, Func<long, int, int, int[]>? order = null,
        InMemoryNetwork? network = null)
    {
        Placement = placement;
        Network = network ?? new InMemoryNetwork(placement.Groups);
        Exchanges = new GroupExchanges[placement.Groups];
        var programs = new List<ParallelCompiledProgram>();
        try
        {
            for (var g = 0; g < placement.Groups; g++)
            {
                var group = g;
                programs.Add(compile(
                    placement.Shape(g, () => Exchanges[group] = new GroupExchanges(placement, group, Network.Connect(group)) { SourceOrder = order }), g));
            }

            Programs = programs;
            var signatures = programs.Select(p => p.Circuit.Signature()).ToArray();
            foreach (var p in programs)
            {
                p.Circuit.Admit(signatures);
            }

            _combiner = new BoundaryCombiner(programs[0].Circuit.Boundary.Kinds, placement.Groups);
            _drivers = [.. programs.Select((p, g) => new Driver(p, g, () => BeforeTick?.Invoke(g), _finished))];
        }
        catch
        {
            programs.ForEach(p => p.Dispose());
            throw;
        }
    }

    public ClusterPlacement Placement { get; }

    public InMemoryNetwork Network { get; }

    /// <summary>Each group's exchanges, of its latest compile.</summary>
    public GroupExchanges[] Exchanges { get; }

    /// <summary>Each group's program.</summary>
    public IReadOnlyList<ParallelCompiledProgram> Programs { get; }

    /// <summary>Tests: called on a group's own thread before it runs a tick.</summary>
    public Action<int>? BeforeTick { get; set; }

    /// <summary>A tick hangs when no worker of any group reaches another operator for this long. A tick that moves may take
    /// longer: under forced spill, on a loaded machine, one takes over a minute.</summary>
    public TimeSpan Patience { get; set; } = HangGuard.Timeout;

    public void Push(Action<ParallelCompiledProgram> push)
    {
        foreach (var p in Programs)
        {
            push(p);
        }
    }

    public void AdvanceClock(long micros) => _clock = micros;

    /// <summary>One tick of every group. When one fails, the others are aborted with its reason, and every one stops; the
    /// failure is thrown.</summary>
    public void Step()
    {
        var go = new TickGo(++_tick, _clock, _combiner.Last);
        foreach (var d in _drivers)
        {
            d.Start(go);
        }

        // In the order the groups finish, so a failure reaches a peer that waits for the failed group.
        Exception? first = null;
        var left = _drivers.ToList();
        var places = Places();
        while (left.Count > 0)
        {
            if (!_finished.TryTake(out var done, Patience))
            {
                var now = Places();
                if (!now.SequenceEqual(places))
                {
                    places = now;
                    continue;
                }

                var hung = new TimeoutException(
                    $"tick {_tick}: groups {string.Join(", ", left.Select(d => d.Group))} of {Placement} did not finish. "
                    + string.Join("; ", Programs.SelectMany(p => p.Circuit.Progress)));
                left.ForEach(d => d.Program.Circuit.Abort(hung));
                for (var i = 0; i < left.Count; i++)
                {
                    if (!_finished.TryTake(out _, HangGuard.Timeout))
                    {
                        Environment.FailFast(hung.Message); // disposing would hang too, and say nothing
                    }
                }

                throw hung;
            }

            left.Remove(done);
            if (done.Failure is { } e && first is null)
            {
                first = e;
                foreach (var d in _drivers.Where(d => d != done)) // those that are done with the tick too: it did not happen
                {
                    d.Program.Circuit.Abort(new InvalidOperationException($"group {done.Group} of the cluster failed: {Root(e).Message}", Root(e)));
                }
            }
        }

        if (first is not null)
        {
            // A message can fail a group between two ticks, or before the group begins this one, which then finds its circuit
            // poisoned. The first failed tick has the reason; a later one says poisoned.
            var reason = first is DbspPoisonedException { InnerException: { } why } && !_failed ? why : first;
            _failed = true;
            ExceptionDispatchInfo.Throw(Root(reason));
        }

        _combiner.Combine([.. _drivers.Select(d => d.Done)]);
    }

    // Where every worker is. Not for how long: a wait that relieves memory pressure starts that anew, also in a hang.
    private (long Tick, int Operator)[] Places() =>
        [.. Programs.SelectMany(p => p.Circuit.Progress).Select(w => (w.Tick, w.Operator))];

    /// <summary>What a group's last tick threw, if it failed.</summary>
    public Exception? Failure(int group) => _drivers[group].Failure;

    /// <summary>The error a serial step would raise (as <see cref="ParallelStepErrors"/>).</summary>
    public static Exception Root(Exception e) =>
        e is AggregateException { InnerExceptions: [var first, ..] } && first is not (DbspHangException or OperationCanceledException) ? first : e;

    /// <summary>Each worker's delta of a view, by global id.</summary>
    public ZSet<StructuralRow, Z64>[] ShardDeltas(string view) => ByWorker(p => p.Outputs[view].LocalDeltas);

    /// <summary>Each worker's view, by global id.</summary>
    public IEnumerable<KeyValuePair<StructuralRow, Z64>>[] ShardViews(string view) => ByWorker(p => p.Outputs[view].LocalViews);

    public ZSet<StructuralRow, Z64> CurrentDelta(string view) => Sum(ShardDeltas(view));

    public ZSet<StructuralRow, Z64> CurrentView(string view) => Sum(ShardViews(view));

    // In one builder: a part of the sum need not fit in a weight (#49).
    private static ZSet<StructuralRow, Z64> Sum(IEnumerable<IEnumerable<KeyValuePair<StructuralRow, Z64>>> shards)
    {
        var sum = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (row, weight) in shards.SelectMany(v => v))
        {
            sum.Add(row, weight);
        }

        return sum.Build();
    }

    private T[] ByWorker<T>(Func<ParallelCompiledProgram, IReadOnlyList<T>> read)
    {
        var all = new T[Placement.Workers];
        for (var g = 0; g < Programs.Count; g++)
        {
            var ids = Placement.WorkersOf(g);
            var local = read(Programs[g]);
            Assert.Equal(ids.Length, local.Count);
            for (var i = 0; i < ids.Length; i++)
            {
                all[ids[i]] = local[i];
            }
        }

        return all;
    }

    /// <summary>Nothing is left in a buffer: between ticks, and after the cluster is disposed.</summary>
    public void AssertNoFrameHeld()
    {
        Assert.Equal(0, Network.Queued);
        Assert.All(Exchanges, e => Assert.Equal(0, e.HeldFrames));
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        foreach (var d in _drivers)
        {
            d.Dispose();
        }

        foreach (var p in Programs)
        {
            p.Dispose();
        }

        AssertNoFrameHeld();
    }

    // A group's control thread: what its process's main thread will be.
    private sealed class Driver : IDisposable
    {
        private readonly AutoResetEvent _go = new(false);
        private readonly Thread _thread;
        private TickGo? _next;

        private readonly Action _before;

        private readonly BlockingCollection<Driver> _finished;

        public Driver(ParallelCompiledProgram program, int group, Action before, BlockingCollection<Driver> finished)
        {
            (Program, Group, _before, _finished) = (program, group, before, finished);
            _thread = new Thread(Run) { IsBackground = true, Name = $"cluster-driver-{group}" };
            _thread.Start();
        }

        public ParallelCompiledProgram Program { get; }

        public int Group { get; }

        public TickDone Done { get; private set; }

        public Exception? Failure { get; private set; }

        public void Start(TickGo go)
        {
            _next = go;
            Failure = null;
            _go.Set();
        }

        private void Run()
        {
            while (true)
            {
                _go.WaitOne();
                if (_next is not { } go)
                {
                    return;
                }

                _next = null;
                try
                {
                    _before();
                    Done = Program.RunTick(go);
                }
                catch (Exception e)
                {
                    Failure = e;
                }

                _finished.Add(this);
            }
        }

        public void Dispose()
        {
            _next = null;
            _go.Set();
            _thread.Join();
            _go.Dispose();
        }
    }
}
