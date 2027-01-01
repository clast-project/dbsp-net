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
/// The faults of an <see cref="InMemoryNetwork"/> (docs/design-distributed.md, D10 and D14): those a cluster must survive, and two that fail
/// its tick. Whether a message is hit depends on the seed and on which message it is, not on when it is sent.
/// </summary>
/// <param name="Delayed">Of a hundred messages, how many wait until up to <see cref="LongestDelay"/> later ones of the same link
/// have passed them, or until the link is idle.</param>
/// <param name="Copied">Of a hundred, how many come a second time, up to <see cref="LongestCopyDelay"/> messages later. A copy does
/// not end its delay when the link is idle, so it can come in a later tick, or never.</param>
/// <param name="Kept">Of a hundred, how many come once more in the cluster's next life.</param>
internal sealed record NetworkFaults(long Seed, int Delayed = 15, int Copied = 10, int Kept = 0)
{
    public const int LongestDelay = 8;

    public int LongestCopyDelay { get; init; } = 60;

    /// <summary>Of a thousand messages of the network's first cluster, how many never come, in any copy.</summary>
    public int Lost { get; init; }

    /// <summary>Of a thousand messages of the network's first cluster, how many end their sender's process instead of being sent.</summary>
    public int Fatal { get; init; }

    /// <summary>What happens to a message to a group: null for a copy that is not made.</summary>
    public (int Delay, int? CopyAfter, bool Keep, bool Lost, bool Fatal) Of(int to, in GroupMessage m)
    {
        var h = (ulong)Seed;
        foreach (var part in (ReadOnlySpan<long>)[to, m.Incarnation, m.Tick, m.Exchange, m.Source, m.Destination, m.Position])
        {
            h = Mix(h ^ (ulong)part);
        }

        int Draw(int below) => (int)((h = Mix(h)) % (ulong)below);
        var delay = Draw(100) < Delayed ? 1 + Draw(LongestDelay) : 0;
        int? copy = Draw(100) < Copied ? Draw(LongestCopyDelay + 1) : null;
        var keep = Draw(100) < Kept;
        var first = m.Incarnation == 1;
        return (delay, copy, keep, Draw(1000) < Lost && first, Draw(1000) < Fatal && first);
    }

    // SplitMix64, so that a seed means the same in every process.
    private static ulong Mix(ulong x)
    {
        x += 0x9E3779B97F4A7C15;
        x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9;
        x = (x ^ (x >> 27)) * 0x94D049BB133111EB;
        return x ^ (x >> 31);
    }
}

/// <summary>
/// The process of a group is gone (docs/design-distributed.md, D10). The control side sees it at once here; how it learns of it is step 3's.
/// </summary>
internal sealed class GroupCrashedException(int group) : Exception($"the process of group {group} crashed")
{
    public int Group => group;
}

/// <summary>
/// What joins the groups of a simulated cluster (docs/design-distributed.md, D14): a queue for each group, in this process. Without <see cref="Faults"/> it keeps each sender's order and delivers once. A message crosses as bytes, its
/// header too, and nothing else does.
/// </summary>
internal sealed class InMemoryNetwork(int groups, NetworkFaults? faults = null)
{
    private const int MostKept = 300; // for each group

    private readonly Endpoint?[] _current = new Endpoint?[groups];
    private readonly Queue<(long Incarnation, byte[] Header, byte[] Frame)>[] _kept = [.. Enumerable.Range(0, groups).Select(_ => new Queue<(long, byte[], byte[])>())];
    private long _incarnation;
    private long _outstanding;

    public long Messages;
    public long Broadcasts;
    public long Bytes;

    public NetworkFaults? Faults { get; } = faults;

    /// <summary>Messages that its faults kept from coming,</summary>
    public long Lost;

    /// <summary>processes that crashed,</summary>
    public long Crashes;

    /// <summary>and markers that were sent.</summary>
    public long Markers;

    /// <summary>Each of those markers: its link, and its bytes.</summary>
    public ConcurrentQueue<(int From, int To, byte[] Bytes)> MarkersSent { get; } = new();

    /// <summary>Whether a fault has failed a cluster, or is about to.</summary>
    public bool Failing => Interlocked.Read(ref Lost) + Interlocked.Read(ref Crashes) > 0;

    /// <summary>Frames that are neither received nor released yet.</summary>
    public long Queued => Interlocked.Read(ref _outstanding);

    /// <summary>Tests: sees each message before it is queued, and may change it; null: as it is. More than one, or none, are
    /// what a transport that breaks its contract would deliver.</summary>
    public Func<int, GroupMessage, IEnumerable<GroupMessage>>? Tamper { get; set; }

    /// <summary>Tests: what sending a marker throws; null: nothing.</summary>
    public Exception? MarkersFail { get; set; }

    /// <summary>Tests: may change the bytes of a frame as it crosses.</summary>
    public Action<GroupMessage, byte[]>? Damage { get; set; }

    /// <summary>Tests: may change the bytes of a message's header as it crosses.</summary>
    public Action<byte[]>? DamageHeader { get; set; }

    /// <summary>How many messages a link holds, from one group to another, before a sender has to wait. A copy, an old message and a marker take no
    /// place. Null: any number.</summary>
    public int? Capacity { get; init; }

    /// <summary>Sends that found their link full.</summary>
    public long Blocked;

    /// <summary>Whether no worker of a group can send anything until it hears more: what makes its links idle, once all that was
    /// sent has been received. Null: always.</summary>
    public Func<int, bool>? Quiet { get; set; }

    /// <summary>Frames that its clusters wrote to a file for want of room, once those are disposed.</summary>
    public long Spilled { get; set; }

    /// <summary>What its faults came to in the last cluster that was disposed.</summary>
    public GroupReceiveCounts Met { get; set; }

    /// <summary>A number for the next life of the cluster, higher than any before.</summary>
    public long NextIncarnation() => Interlocked.Increment(ref _incarnation);

    /// <summary>A group's end, in one life of the cluster. What is sent to the group from now on comes here, whoever sends it.</summary>
    public Endpoint Connect(int group, long incarnation = 1)
    {
        lock (_current)
        {
            return _current[group] = new Endpoint(this, group, incarnation);
        }
    }

    private enum Kind
    {
        Original,

        /// <summary>One more of a message that comes anyway.</summary>
        Copy,

        /// <summary>Of an earlier life of the cluster.</summary>
        Old,

        /// <summary>One that counts others: it comes after all of them, and has no faults.</summary>
        Marker,
    }

    internal sealed class Endpoint(InMemoryNetwork network, int group, long incarnation) : IGroupTransport
    {
        private readonly Queue<(byte[] Header, ExchangeFrame Frame, Kind Kind, Link Link)> _queue = new();
        private readonly Link[] _links = [.. Enumerable.Range(0, network._current.Length).Select(_ => new Link())]; // by sending group
        private readonly HashSet<GroupMessage> _received = []; // while the network has faults
        private bool _closed;
        private volatile GroupCrashedException? _crashed;

        // What waits on a link, in the order it was sent, and how many messages passed it. Under the queue's lock.
        private sealed class Link
        {
            public long Passed;

            /// <summary>The originals sent and not yet received, delayed ones too.</summary>
            public int Holds;

            public List<(long Due, byte[] Header, ExchangeFrame Frame, Kind Kind)> Delayed { get; } = [];
        }

        public long Incarnation => incarnation;

        /// <summary>What came and was neither received nor let go of.</summary>
        public int Left
        {
            get
            {
                lock (_queue)
                {
                    return _queue.Count + _links.Sum(l => l.Delayed.Count);
                }
            }
        }

        /// <summary>Messages that had been received before. Which of the two was sent as the copy does not matter: it may overtake
        /// a delayed original, which then comes for nothing, or never.</summary>
        public long Repeated { get; private set; }

        /// <summary>Messages of an earlier life of the cluster that were received.</summary>
        public long Old { get; private set; }

        /// <summary>Set once the group's process is gone: it sends nothing more, and hears nothing.</summary>
        public GroupCrashedException? Crashed => _crashed;

        public GroupCrashedException Crash()
        {
            lock (_queue)
            {
                if (_crashed is null)
                {
                    Interlocked.Increment(ref network.Crashes);
                    _crashed = new GroupCrashedException(group);
                }

                return _crashed;
            }
        }

        public void SendMarker(int to, in GroupMessage marker, ReadOnlyMemory<byte> bytes)
        {
            Assert.True(marker.IsMarker);
            Deliver(to, marker, bytes, default);
        }

        public void Send(int to, in GroupMessage message, ReadOnlyMemory<byte> frame, CancellationToken abort)
        {
            Assert.False(message.IsMarker);
            Deliver(to, message, frame, abort);
        }

        private void Deliver(int to, in GroupMessage message, ReadOnlyMemory<byte> frame, CancellationToken abort)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            if (_crashed is { } dead)
            {
                throw dead;
            }

            Assert.NotEqual(group, to); // a group's own workers hand over objects
            Endpoint peer;
            (long Incarnation, byte[] Header, byte[] Frame)? old = null;
            lock (network._current)
            {
                peer = network._current[to]!;
            }

            lock (network._kept[to])
            {
                if (network._kept[to].TryPeek(out var next) && next.Incarnation < incarnation)
                {
                    old = network._kept[to].Dequeue();
                }
            }

            if (old is { } o)
            {
                peer.Enqueue(group, o.Header, Copy(o.Frame), Kind.Old, abort: abort); // ahead of the new one, whose place it may have
            }

            if (message.IsMarker)
            {
                if (network.MarkersFail is { } failure)
                {
                    throw failure;
                }

                var bytes = new byte[GroupMessage.Bytes];
                message.Write(bytes);
                Interlocked.Increment(ref network.Markers);
                network.MarkersSent.Enqueue((group, to, frame.ToArray()));
                peer.Enqueue(group, bytes, Copy(frame), peer.Incarnation == incarnation ? Kind.Marker : Kind.Old, abort: abort);
                return;
            }

            Interlocked.Increment(ref network.Messages);
            Interlocked.Add(ref network.Bytes, frame.Length);
            if (message.Destination == GroupMessage.WholeGroup)
            {
                Interlocked.Increment(ref network.Broadcasts);
            }

            foreach (var m in network.Tamper?.Invoke(to, message) ?? [message])
            {
                var fault = network.Faults?.Of(to, m) ?? default;
                if (fault.Fatal)
                {
                    throw Crash();
                }

                if (fault.Lost)
                {
                    Interlocked.Increment(ref network.Lost);
                    continue;
                }

                var header = new byte[GroupMessage.Bytes];
                m.Write(header);
                network.DamageHeader?.Invoke(header);
                var crossing = Copy(frame, m);
                if (peer.Incarnation != incarnation)
                {
                    peer.Enqueue(group, header, crossing, Kind.Old, abort: abort); // this end outlived its cluster
                    continue;
                }

                peer.Enqueue(group, header, crossing, Kind.Original, fault.Delay, abort);
                if (fault.CopyAfter is { } after)
                {
                    peer.Enqueue(group, header, Copy(frame, m), Kind.Copy, after, abort);
                }

                if (fault.Keep)
                {
                    peer.Keep(header, frame);
                }
            }
        }

        private ExchangeFrame Copy(ReadOnlyMemory<byte> frame, GroupMessage? damaged = null)
        {
            var buffer = ArrayPool<byte>.Shared.Rent(frame.Length);
            frame.CopyTo(buffer);
            if (damaged is { } m)
            {
                network.Damage?.Invoke(m, buffer);
            }

            return new ExchangeFrame(buffer, frame.Length);
        }

        private void Enqueue(int from, byte[] header, ExchangeFrame frame, Kind kind, int delay = 0, CancellationToken abort = default)
        {
            lock (_queue)
            {
                var link = _links[from];
                try
                {
                    if (kind == Kind.Original)
                    {
                        AwaitRoom(link, abort);
                    }

                    if (_closed)
                    {
                        throw new IOException($"group {group} closed its end of the link");
                    }
                }
                catch
                {
                    frame.Dispose();
                    throw;
                }

                Interlocked.Increment(ref network._outstanding);
                if (kind == Kind.Original)
                {
                    link.Passed++;
                    link.Holds++;
                }

                if (kind == Kind.Marker)
                {
                    Release(link, Needed);
                }

                if (delay > 0)
                {
                    link.Delayed.Add((link.Passed + delay, header, frame, kind));
                }
                else
                {
                    _queue.Enqueue((header, frame, kind, link));
                }

                Release(link, d => d.Due <= link.Passed);
                Monitor.PulseAll(_queue); // senders wait on it too
            }
        }

        // Under the queue's lock. A crashed end receives nothing, so there only the abort ends this.
        private void AwaitRoom(Link link, CancellationToken abort)
        {
            if (link.Holds < (network.Capacity ?? int.MaxValue))
            {
                return;
            }

            Interlocked.Increment(ref network.Blocked);
            var wake = abort.UnsafeRegister(
                static q =>
                {
                    lock (q!)
                    {
                        Monitor.PulseAll(q);
                    }
                },
                _queue);
            try
            {
                while (link.Holds >= network.Capacity && !_closed)
                {
                    abort.ThrowIfCancellationRequested();
                    if (link.Delayed.Exists(Needed))
                    {
                        Release(link, Needed); // it takes up the room, and nothing can pass it any more
                        Monitor.PulseAll(_queue);
                    }

                    Monitor.Wait(_queue);
                }

                abort.ThrowIfCancellationRequested(); // room may have come with the abort
            }
            finally
            {
                wake.Unregister(); // does not wait for a callback, which needs the lock
            }
        }

        private void Release(Link link, Func<(long Due, byte[] Header, ExchangeFrame Frame, Kind Kind), bool> now)
        {
            foreach (var d in link.Delayed.Where(now))
            {
                _queue.Enqueue((d.Header, d.Frame, d.Kind, link));
            }

            link.Delayed.RemoveAll(d => now(d));
        }

        // Whatever a worker waits for comes at last: when all that was sent has been received, and the sender can send no more
        // before it hears from somebody.
        private void ReleaseIdle()
        {
            for (var from = 0; from < _links.Length; from++)
            {
                if (_links[from].Delayed.Exists(Needed) && network.Quiet?.Invoke(from) != false)
                {
                    Release(_links[from], Needed);
                }
            }
        }

        private static bool Needed((long Due, byte[] Header, ExchangeFrame Frame, Kind Kind) d) => d.Kind == Kind.Original;

        public bool Receive(out GroupMessage message, out ExchangeFrame frame)
        {
            lock (_queue)
            {
                while ((_queue.Count == 0 || _crashed is not null) && !_closed)
                {
                    ReleaseIdle();
                    if (_queue.Count == 0 || _crashed is not null)
                    {
                        // How often it looks decides how soon a delay ends, and nothing else.
                        Monitor.Wait(_queue, _links.Any(l => l.Delayed.Exists(d => d.Kind == Kind.Original)) ? 1 : Timeout.Infinite);
                    }
                }

                if (_closed)
                {
                    (message, frame) = (default, null!);
                    return false;
                }

                (var header, frame, var kind, var link) = _queue.Dequeue();
                if (kind == Kind.Original)
                {
                    link.Holds--;
                    Monitor.PulseAll(_queue);
                }

                Interlocked.Decrement(ref network._outstanding);
                Old += kind == Kind.Old ? 1 : 0;
                try
                {
                    message = GroupMessage.Read(header);
                }
                catch
                {
                    frame.Dispose(); // nobody else will: the caller is given none
                    throw;
                }

                Repeated += kind is not (Kind.Old or Kind.Marker) && network.Faults is not null && !_received.Add(message) ? 1 : 0;
                return true;
            }
        }

        private void Keep(byte[] header, ReadOnlyMemory<byte> frame)
        {
            lock (network._kept[group])
            {
                if (network._kept[group].Count < MostKept)
                {
                    network._kept[group].Enqueue((incarnation, header, frame.ToArray()));
                }
            }
        }

        public void Dispose()
        {
            lock (_queue)
            {
                _closed = true;
                foreach (var (header, left) in _queue.Select(q => (q.Header, q.Frame)).Concat(_links.SelectMany(l => l.Delayed.Select(d => (d.Header, d.Frame)))))
                {
                    if (network.Faults is not null)
                    {
                        Keep(header, left.Memory); // still under way: the next life of the cluster may meet it
                    }

                    left.Dispose();
                    Interlocked.Decrement(ref network._outstanding);
                }

                _queue.Clear();
                Array.ForEach(_links, l => l.Delayed.Clear());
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
    private readonly InMemoryNetwork.Endpoint[] _ends;
    private long _tick;
    private long _clock = long.MinValue;
    private bool _failed;
    private bool _disposed;

    /// <param name="compile">Compiles the program for a shape; the group's number comes with it, so a test can make one differ.</param>
    /// <param name="order">See <see cref="GroupExchanges.SourceOrder"/>.</param>
    /// <param name="network">One that an earlier cluster used makes this one its next life. Null: a network of its own.</param>
    /// <param name="inbox">See <see cref="GroupExchanges.InboxBudget"/>. Null: the setting's.</param>
    /// <param name="tcp">Real connections, instead of <paramref name="network"/>.</param>
    public SimulatedCluster(
        ClusterPlacement placement, Func<ExecutionShape, int, ParallelCompiledProgram> compile, Func<long, int, int, int[]>? order = null,
        InMemoryNetwork? network = null, long? inbox = null, TcpNetwork? tcp = null)
    {
        Placement = placement;
        Tcp = tcp;
        Network = network ?? new InMemoryNetwork(placement.Groups);
        Exchanges = new GroupExchanges[placement.Groups];
        Incarnation = tcp?.NextIncarnation() ?? Network.NextIncarnation();
        _ends = new InMemoryNetwork.Endpoint[tcp is null ? placement.Groups : 0];
        Network.Quiet = null;
        var programs = new List<ParallelCompiledProgram>();
        try
        {
            for (var g = 0; g < placement.Groups; g++)
            {
                var group = g;
                programs.Add(compile(
                    placement.Shape(g, () => Exchanges[group] = new GroupExchanges(
                        placement, group, tcp is null ? _ends[group] = Network.Connect(group, Incarnation) : tcp.Listen(group, Incarnation))
                    {
                        SourceOrder = order,
                        InboxBudget = inbox ?? GroupExchanges.DefaultInboxBudget,
                        FileDirectory = FileDirectory,
                        OnDisk = write => OnDisk?.Invoke(group, write),
                    }),
                    g));
            }

            Programs = programs;
            var signatures = programs.Select(p => p.Circuit.Signature()).ToArray();
            tcp?.Connect();
            foreach (var p in programs)
            {
                p.Circuit.Admit(signatures);
            }

            Network.Quiet = g => programs[g].Circuit.Progress.All(w => w.State != WorkerState.Running);
            _combiner = new BoundaryCombiner(programs[0].Circuit.Boundary.Kinds, placement.Groups);
            _drivers = [.. programs.Select((p, g) => new Driver(p, g, () => BeforeTick?.Invoke(g), () => AfterTick?.Invoke(g), _finished))];
        }
        catch
        {
            programs.ForEach(p => p.Dispose());
            throw;
        }
    }

    public ClusterPlacement Placement { get; }

    public InMemoryNetwork Network { get; }

    /// <summary>The connections, if it is these that join the groups: then nothing crosses <see cref="Network"/>.</summary>
    public TcpNetwork? Tcp { get; }

    /// <summary>Which life of the cluster this is, on its network.</summary>
    public long Incarnation { get; }

    /// <summary>Where the groups write what they have no room for: nobody else writes there.</summary>
    public string FileDirectory { get; } = Path.Combine(Path.GetTempPath(), "dbspnet-cluster-" + Guid.NewGuid().ToString("N"));

    /// <summary>Tests: see <see cref="GroupExchanges.OnDisk"/>; the group's number comes first.</summary>
    public Action<int, bool>? OnDisk { get; set; }

    /// <summary>What the groups write to now.</summary>
    public string[] Files => Directory.Exists(FileDirectory) ? Directory.GetFiles(FileDirectory) : [];

    /// <summary>What the network's faults came to, over all groups.</summary>
    public GroupReceiveCounts Received => Exchanges.Select(e => e.Received).Aggregate(default(GroupReceiveCounts), (a, b) => new GroupReceiveCounts
    {
        Duplicates = a.Duplicates + b.Duplicates,
        FinishedTick = a.FinishedTick + b.FinishedTick,
        OlderIncarnation = a.OlderIncarnation + b.OlderIncarnation,
        HeldBack = a.HeldBack + b.HeldBack,
        HeldBackNow = a.HeldBackNow + b.HeldBackNow,
        MostHeldBack = Math.Max(a.MostHeldBack, b.MostHeldBack),
    });

    /// <summary>Each group's exchanges, of its latest compile.</summary>
    public GroupExchanges[] Exchanges { get; }

    /// <summary>Each group's program.</summary>
    public IReadOnlyList<ParallelCompiledProgram> Programs { get; }

    /// <summary>Tests: called on a group's own thread before it runs a tick.</summary>
    public Action<int>? BeforeTick { get; set; }

    /// <summary>Tests: called on a group's own thread once it has run a tick, before it says so.</summary>
    public Action<int>? AfterTick { get; set; }

    /// <summary>How long the control side waits for a group to finish before it asks every group where it is. It decides how soon a hang is
    /// noticed, and nothing else.</summary>
    public TimeSpan Poll { get; set; } = TimeSpan.FromMilliseconds(20);

    /// <summary>Tests: sees each round of reports, and what followed from it.</summary>
    public Action<IReadOnlyList<GroupReport>, ClusterFinding>? Asked { get; set; }

    /// <summary>End the process of a group: nothing it sends from now on arrives. Thrown by <see cref="BeforeTick"/> or
    /// <see cref="AfterTick"/>, it is how the group dies there; between ticks, the next one fails.</summary>
    public Exception Crash(int group) => _ends[group].Crash();

    /// <summary>What the cluster's rule cannot tell, a worker that stands still: a tick is given up when no worker of any group reached another operator for this long. A tick that moves may take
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
        if (_ends.FirstOrDefault(e => e.Crashed is not null) is { } dead)
        {
            Array.ForEach(_drivers, d => d.Program.Circuit.Abort(dead.Crashed!));
        }

        var go = new TickGo(++_tick, _clock, _combiner.Last);
        foreach (var d in _drivers)
        {
            d.Start(go);
        }

        // In the order the groups finish, so a failure reaches a peer that waits for the failed group.
        Exception? first = null;
        var left = _drivers.ToList();
        var places = Places();
        var since = System.Diagnostics.Stopwatch.GetTimestamp();
        while (left.Count > 0)
        {
            if (!_finished.TryTake(out var done, first is null ? Poll : Patience))
            {
                if (first is null && ((Exception?)Watch() ?? FaultAfterDone(left)) is { } verdict)
                {
                    // The same for every group, also one that had finished: the tick did not happen.
                    first = verdict;
                    Array.ForEach(_drivers, d => d.Program.Circuit.Abort(verdict));
                    continue;
                }

                var now = Places();
                if (!now.SequenceEqual(places))
                {
                    places = now;
                    since = System.Diagnostics.Stopwatch.GetTimestamp();
                    continue;
                }

                if (System.Diagnostics.Stopwatch.GetElapsedTime(since) < Patience)
                {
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

                _failed = true;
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

    // What failed a group once it was done with the tick, a message it refused or a marker it could not send: its driver has
    // finished, and will not say so.
    private Exception? FaultAfterDone(List<Driver> left) =>
        _drivers.Except(left).Select(d => d.Program.Circuit.Fault).FirstOrDefault(f => f is not null);

    // One round of reports, and what the rule makes of it.
    private DbspHangException? Watch()
    {
        var reports = Programs.Select(p => p.Circuit.Report(_tick)).ToArray();
        var found = ClusterWatch.Decide(_tick, reports);
        Asked?.Invoke(reports, found);
        foreach (var (from, to) in found.Unsettled)
        {
            Programs[from].Circuit.Mark(_tick, to);
        }

        return found.Verdict;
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

    // Each message that came for nothing was ignored, and nothing else was. Once the groups receive no more.
    private void AssertFaultsAccountedFor()
    {
        for (var g = 0; g < _ends.Length; g++)
        {
            var r = Exchanges[g].Received;
            Assert.Equal((_ends[g].Repeated, _ends[g].Old, 0L), (r.Duplicates + r.FinishedTick, r.OlderIncarnation, r.HeldBackNow));
        }
    }

    /// <summary>Nothing is left in a file between ticks. A copy may be on its way through one.</summary>
    public void AssertNoFile() => Assert.True(SpinWait.SpinUntil(() => Files.Length == 0, HangGuard.Timeout), "a file was left");

    /// <summary>Nothing is left in a buffer: between ticks, unless the network has faults, and after the cluster is disposed.</summary>
    public void AssertNoFrameHeld()
    {
        Assert.Equal(0, Network.Queued);
        Tcp?.AssertNothingHeld();
        Assert.All(Exchanges, e => Assert.Equal((0, 0, 0), (e.HeldFrames, e.Inbox.Bytes, e.Inbox.FileBytes)));
        Assert.Empty(Files);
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

        Assert.All(_ends, e => Assert.Equal(0, e.Left));
        Tcp?.AssertNothingHeld();
        Assert.All(Exchanges, e => Assert.Equal((0, 0, 0), (e.HeldFrames, e.Inbox.Bytes, e.Inbox.FileBytes)));
        Assert.All(Exchanges, e => Assert.InRange(e.Inbox.MostBytes, 0, e.InboxBudget));
        Assert.Empty(Files);
        if (Directory.Exists(FileDirectory))
        {
            Directory.Delete(FileDirectory);
        }

        Network.Spilled += Exchanges.Sum(e => e.Inbox.SpilledFrames);
        if (Network.Faults is not null && !_failed)
        {
            AssertFaultsAccountedFor();
        }

        Network.Met = Received;
    }

    // A group's control thread: what its process's main thread will be.
    private sealed class Driver : IDisposable
    {
        private readonly AutoResetEvent _go = new(false);
        private readonly Thread _thread;
        private TickGo? _next;

        private readonly Action _before;
        private readonly Action _after;

        private readonly BlockingCollection<Driver> _finished;

        public Driver(ParallelCompiledProgram program, int group, Action before, Action after, BlockingCollection<Driver> finished)
        {
            (Program, Group, _before, _after, _finished) = (program, group, before, after, finished);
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
                    _after();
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
