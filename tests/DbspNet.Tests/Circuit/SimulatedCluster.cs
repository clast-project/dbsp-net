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
/// The process of a group is gone (docs/design-distributed.md, D10).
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

        /// <summary>Told once of its crash, on the thread that it hits. Its own cluster's: a later life on the same network has nothing to do with it.</summary>
        public Action<int, GroupCrashedException>? OnCrash { get; set; }

        public GroupCrashedException Crash()
        {
            GroupCrashedException dead;
            lock (_queue)
            {
                if (_crashed is { } already)
                {
                    return already;
                }

                Interlocked.Increment(ref network.Crashes);
                _crashed = dead = new GroupCrashedException(group);
            }

            OnCrash?.Invoke(group, dead); // not under the lock: it ends whatever waits here
            return dead;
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

/// <summary>How the groups of a simulated cluster reach their control side.</summary>
internal sealed record ControlWiring
{
    /// <summary>Over connections of their own; else by direct calls.</summary>
    public bool Tcp { get; init; }

    /// <summary>The times of each end: a group's number, or -1 for the control side. Null: as shipped.</summary>
    public Func<int, ControlTimes>? Times { get; init; }

    /// <summary>The control side's times for one group's connection; null: its own.</summary>
    public Func<int, ControlTimes>? TimesOf { get; init; }

    /// <summary>See <see cref="ControlConnection.Holding"/>, by group.</summary>
    public Func<int, bool>? Holding { get; init; }

    /// <summary>The same for the control side's end of a group's connection.</summary>
    public Func<int, bool>? ControlHolding { get; init; }

    /// <summary>The clock by which the age of a group's disk calls is measured; null: the system's.</summary>
    public Func<int, Func<long>?>? DiskNow { get; init; }

    public ControlTimes Of(int end) => Times?.Invoke(end) ?? ControlTimes.Shipped;
}

/// <summary>
/// Several groups of a cluster in this process (docs/design-distributed.md, D14): each a program compiled for its own workers,
/// driven by its <see cref="GroupAgent"/>, joined by an <see cref="InMemoryNetwork"/> or a <see cref="TcpNetwork"/>, and run by a <see cref="ClusterControl"/>, which reaches them by direct calls or
/// over connections. So what is simulated is the network and the processes, not the control side. Every group is given every push.
/// </summary>
internal sealed class SimulatedCluster : IDisposable
{
    private readonly GroupAgent[] _agents = [];
    private readonly DirectControl[] _direct = [];
    private readonly TcpControlClient[] _clients = [];
    private readonly TcpControlServer? _server;
    private readonly InMemoryNetwork.Endpoint[] _ends;
    private (long Tick, int Operator)[] _places = [];
    private long _since;
    private long _clock = long.MinValue;
    private bool _failed;
    private bool _disposed;

    /// <param name="compile">Compiles the program for a shape; the group's number comes with it, so a test can make one differ.</param>
    /// <param name="order">See <see cref="GroupExchanges.SourceOrder"/>.</param>
    /// <param name="network">One that an earlier cluster used makes this one its next life. Null: a network of its own.</param>
    /// <param name="inbox">See <see cref="GroupExchanges.InboxBudget"/>. Null: the setting's.</param>
    /// <param name="tcp">Real connections, instead of <paramref name="network"/>.</param>
    /// <param name="control">Null: direct calls.</param>
    public SimulatedCluster(
        ClusterPlacement placement, Func<ExecutionShape, int, ParallelCompiledProgram> compile, Func<long, int, int, int[]>? order = null,
        InMemoryNetwork? network = null, long? inbox = null, TcpNetwork? tcp = null, ControlWiring? control = null)
    {
        Placement = placement;
        Tcp = tcp;
        control ??= new ControlWiring();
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
                        Disk = new DiskCalls(new AwakeClock(control.Of(group).MostPerLook, control.DiskNow?.Invoke(group))),
                    }),
                    g));
            }

            Programs = programs;
            tcp?.Prepare();
            Network.Quiet = g => programs[g].Circuit.Progress.All(w => w.State != WorkerState.Running);
            Array.ForEach(_ends, e => e.OnCrash = Died);

            // A failed tick is waited for as long as it takes to stop, unless a test says otherwise: under forced spill an operator may take long.
            var times = control.Of(-1);
            Control = new ClusterControl(placement.Groups, kinds: null, times == ControlTimes.Shipped ? times with { Stop = HangGuard.Timeout } : times)
            {
                Polled = StandsStill,
            };
            _agents = [.. programs.Select((p, g) => new GroupAgent(Start(p, g, times.Links), (_, go) =>
            {
                BeforeTick?.Invoke(g);
                var done = p.RunTick(go);
                AfterTick?.Invoke(g);
                return done;
            }))];
            if (!control.Tcp)
            {
                _direct = [.. _agents.Select((a, g) => new DirectControl(Control, a, g))];
                Control.Attach(_direct);
                for (var g = 0; g < _agents.Length; g++)
                {
                    _agents[g].Start(_direct[g]);
                }

                Control.StartUp();
                return;
            }

            _server = new TcpControlServer(placement.Groups, Incarnation, TcpNetwork.Secret, times) { TimesOf = control.TimesOf, Holding = control.ControlHolding };
            _clients = [.. _agents.Select((_, g) => new TcpControlClient(g, Incarnation, TcpNetwork.Secret, control.Of(g))
            {
                Holding = control.Holding is { } holding ? () => holding(g) : null,
            })];
            Exception? refused = null;
            var accepts = new Thread(() => refused = Record.Exception(() => _server.Accept(HangGuard.Timeout)));
            accepts.Start();
            Array.ForEach(_clients, c => c.Connect(_server.Address, HangGuard.Timeout));
            accepts.Join();
            Assert.Null(refused);
            _server.Start(Control);
            for (var g = 0; g < _agents.Length; g++)
            {
                _clients[g].Start(_agents[g]);
            }

            Control.StartUp();
        }
        catch
        {
            Control?.Dispose();
            Array.ForEach(_clients, c => c.Dispose());
            _server?.Dispose();
            Array.ForEach(_agents, a => a.Dispose());
            programs.ForEach(p => p.Dispose());
            throw;
        }
    }

    // What a real process does before its first tick, but that it compiled already: on the test's thread, whose switches are in force there.
    private GroupStart Start(ParallelCompiledProgram program, int group, TimeSpan links) => new()
    {
        Group = group,
        Build = () => s_build,
        Compile = () => program.Circuit,
        Address = Tcp is null ? null : () => Tcp.Ends[group].Address,
        Connect = Tcp is null ? null : addresses => Tcp.Connect(group, addresses, links),
        GiveUp = Tcp is null ? null : () => Tcp.Ends[group].Dispose(),
    };

    // Of one process: read once.
    private static readonly IReadOnlyList<PlanFact> s_build = ClusterBuild.Facts();

    /// <summary>The control side, as real processes have it.</summary>
    public ClusterControl Control { get; }

    /// <summary>The control side's connections; null if there are none.</summary>
    public TcpControlServer? Server => _server;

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
    public TimeSpan Poll
    {
        get => Control.Poll;
        set => Control.Poll = value;
    }

    /// <summary>Tests: sees each round of reports, and what followed from it.</summary>
    public Action<IReadOnlyList<GroupReport>, ClusterFinding>? Asked
    {
        get => Control.Asked;
        set => Control.Asked = value;
    }

    /// <summary>End the process of a group: nothing it sends from now on arrives, and its control connection closes without a word. Thrown by <see cref="BeforeTick"/> or
    /// <see cref="AfterTick"/>, it is how the group dies there; between ticks, the next one fails.</summary>
    public Exception Crash(int group)
    {
        if (Tcp is null)
        {
            return _ends[group].Crash(); // which calls Died
        }

        var dead = new GroupCrashedException(group);
        Died(group, dead); // first: a dead process does not say that its links broke
        Tcp.CutAll(group, Incarnation);
        return dead;
    }

    /// <summary>Whether nobody notices when a process ends, as with a machine that is gone: only what the group's own thread throws is heard.</summary>
    public bool CrashesUnnoticed { get; set; }

    private void Died(int group, GroupCrashedException dead)
    {
        if (CrashesUnnoticed)
        {
            return;
        }

        if (_direct.Length > 0)
        {
            _direct[group].Cut(dead);
        }
        else
        {
            _clients[group].Cut();
        }

        Programs[group].Circuit.Abort(dead); // its threads are still here
    }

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
    /// failure is thrown: as it was, if the group and the control side reach each other by direct calls.</summary>
    public void Step()
    {
        (_places, _since) = (Places(), System.Diagnostics.Stopwatch.GetTimestamp());
        try
        {
            Control.Tick(_clock);
        }
        catch (Exception e)
        {
            _failed = true;
            Assert.True(SpinWait.SpinUntil(() => Programs.All(p => p.Circuit.Fault is not null), HangGuard.Timeout), "a group outlives the cluster");
            if (e is GroupFailedException { InnerException: { } why } && _server is null)
            {
                ExceptionDispatchInfo.Throw(why);
            }

            throw;
        }
    }

    private TimeoutException? StandsStill()
    {
        var now = Places();
        if (!now.SequenceEqual(_places))
        {
            (_places, _since) = (now, System.Diagnostics.Stopwatch.GetTimestamp());
            return null;
        }

        return System.Diagnostics.Stopwatch.GetElapsedTime(_since) < Patience
            ? null
            : new TimeoutException(
                $"groups {string.Join(", ", Control.Running)} of {Placement} did not finish a tick. " + string.Join("; ", Programs.SelectMany(p => p.Circuit.Progress)));
    }

    // Where every worker is. Not for how long: a wait that relieves memory pressure starts that anew, also in a hang.
    private (long Tick, int Operator)[] Places() =>
        [.. Programs.SelectMany(p => p.Circuit.Progress).Select(w => (w.Tick, w.Operator))];

    /// <summary>What a group's last tick threw, if it failed.</summary>
    public Exception? Failure(int group) => _agents[group].Failure;

    /// <summary>The error a serial step would raise (as <see cref="ParallelStepErrors"/>).</summary>
    public static Exception Root(Exception e) => ClusterControl.Root(e);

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
        Control.Dispose();
        Array.ForEach(_clients, c => c.Dispose());
        _server?.Dispose();
        foreach (var a in _agents)
        {
            if (!a.Stopped(HangGuard.Timeout))
            {
                Environment.FailFast("a group did not stop: " + string.Join("; ", Programs.SelectMany(p => p.Circuit.Progress))); // disposing would hang too, and say nothing
            }

            a.Dispose();
        }

        foreach (var p in Programs)
        {
            p.Dispose();
        }

        Assert.Equal(0, _clients.Sum(c => c.Left) + (_server?.Left ?? 0));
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
}
