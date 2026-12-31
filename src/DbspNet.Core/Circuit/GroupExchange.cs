// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit;

/// <summary>
/// The exchanges of one group of a cluster (docs/design-distributed.md, D4 and D5): its workers hand each other objects, and send
/// the workers of other groups frames over an <see cref="IGroupTransport"/>, which this owns.
/// </summary>
/// <remarks>
/// <para><b>The receive thread</b>, one for the group, only files what arrives, in the inbox of the worker and exchange it is for.
/// It never waits for a worker and decodes nothing, so the links drain while every worker is sending (D5). It starts when the
/// groups have agreed on the plan (<see cref="Start"/>), so a build that fails leaves no thread.</para>
/// <para><b>Ticks.</b> A group reports a tick done once its workers have received all that was sent them, and no group is told to
/// run the next tick before all are done. So a message is of the tick this group runs, or, once that one is over, of the next,
/// which a peer may have been told to run first. One of a later tick is an error.</para>
/// <para><b>Faults (D10).</b> A message says what it is, so a transport may deliver it late, out of order or twice. One that comes
/// before its turn is held back until the ones before it have come; a second copy, one of a finished tick, and one of an earlier
/// life of the cluster are ignored, and counted (<see cref="Received"/>). Held messages have no bound of their own: the inbox would
/// hold them too. A message that never comes is not noticed here: its worker waits, and the control side asks each group where it is
/// (<see cref="Report"/>).</para>
/// </remarks>
internal sealed class GroupExchanges : IExchangeFactory
{
    private readonly IGroupTransport _transport;
    private readonly ClusterPlacement _placement;
    private readonly int _group;
    private readonly List<IInboxes> _exchanges = [];
    private readonly Lock _gate = new(); // held to file a message, and to end a tick
    private Thread? _receiver;
    private Action<Exception>? _fail;
    private long _tick; // whose messages may come
    private GroupReceiveCounts _received;
    private readonly long[] _sent;          // by group: messages, since the circuit started,
    private readonly long[] _arrived;       // and those that came, each once. Under the gate
    private readonly GroupMarker?[] _marks; // by group: the last marker it sent in this tick. Under the gate
    private readonly long[] _marked;        // by group: the total of the last marker sent to it. Under the gate
    private Exception? _refused; // under the gate: what the receive thread is about to fail the circuit with
    private long _held;
    private volatile bool _disposed;

    /// <param name="transport">This group's end; disposed with this.</param>
    internal GroupExchanges(ClusterPlacement placement, int group, IGroupTransport transport)
    {
        ArgumentNullException.ThrowIfNull(placement);
        ArgumentNullException.ThrowIfNull(transport);
        (_placement, _group, _transport) = (placement, group, transport);
        (_sent, _arrived, _marked) = (new long[placement.Groups], new long[placement.Groups], new long[placement.Groups]);
        _marks = new GroupMarker?[placement.Groups];
    }

    /// <summary>Tests: the order in which a worker receives its sources, given the tick, the exchange and the worker. Null:
    /// ascending, as <see cref="LocalExchange{TBatch}"/> delivers.</summary>
    internal Func<long, int, int, int[]>? SourceOrder { get; init; }

    /// <summary>Frames in pooled buffers that this group holds now: encoded and not yet sent, or received and not yet decoded.</summary>
    internal long HeldFrames => Interlocked.Read(ref _held);

    /// <summary>What the transport's faults came to, since the circuit started.</summary>
    internal GroupReceiveCounts Received
    {
        get
        {
            lock (_gate)
            {
                return _received;
            }
        }
    }

    /// <summary>Held to file a message, and to end a tick (tests hold it to see that both wait).</summary>
    internal Lock Gate => _gate;

    /// <summary>Whether the receive thread runs (tests).</summary>
    internal bool Receiving => _receiver is { IsAlive: true };

    public long Incarnation => _transport.Incarnation;

    internal ClusterPlacement Placement => _placement;

    internal int Group => _group;

    /// <summary>The tick being run, for a worker's thread.</summary>
    internal long Tick => Volatile.Read(ref _tick);

    public IExchangeBackend<TBatch> Create<TBatch>(ExecutionShape shape, int id, string label)
    {
        if (!ReferenceEquals(shape.Cluster, _placement) || shape.Group != _group)
        {
            throw new InvalidOperationException("the circuit's shape is not the group these exchanges are for");
        }

        if (id != _exchanges.Count)
        {
            throw new InvalidOperationException($"exchange {id} created as number {_exchanges.Count}: a factory serves one circuit");
        }

        var exchange = new GroupExchange<TBatch>(this, shape, id, label);
        _exchanges.Add(exchange);
        return exchange;
    }

    public void Start(long tick, Action<Exception> fail)
    {
        if (_receiver is not null)
        {
            throw new InvalidOperationException("the group receives already");
        }

        _tick = tick;
        _fail = fail;
        _receiver = new Thread(ReceiveLoop) { IsBackground = true, Name = $"DbspGroup-{_group}-receive" };
        _receiver.Start();
    }

    public void EndTick()
    {
        // A copy of one of the tick's messages can come at any time. Filed while the positions are cleared, it would be the first
        // message of the next tick.
        lock (_gate)
        {
            // A message was refused, or the transport failed, and the receive thread has yet to say so: the tick must not be
            // reported done.
            if (_refused is { } refused)
            {
                ExceptionDispatchInfo.Throw(refused);
            }

            foreach (var exchange in _exchanges)
            {
                exchange.EndTick();
            }

            Array.Clear(_marks);
            Volatile.Write(ref _tick, _tick + 1);
        }
    }

    /// <summary>Where this group is in <paramref name="tick"/>, which it was told to run. From any thread.</summary>
    internal GroupReport Report(long tick, WorkerProgress[] workers)
    {
        lock (_gate)
        {
            var state = State(tick, workers);
            var missing = new MissingMessage?[_sent.Length];
            for (var g = 0; g < missing.Length; g++)
            {
                missing[g] = _marks[g] is { } marker ? FirstMissing(marker) : null;
            }

            return new GroupReport(
                state,
                [.. _sent.Select((_, g) => Interlocked.Read(ref _sent[g]))],
                [.. _arrived],
                [.. _marks.Select(m => m?.Total ?? 0)],
                missing,
                state == GroupState.Running ? [] : [.. workers.Select(w => w.Position())]);
        }
    }

    /// <summary>Tell <paramref name="group"/>, on the link, what this one has sent it: once, for as long as that stays the same. Nothing
    /// while a worker may be sending: the control side asks again.</summary>
    internal void Mark(long tick, WorkerProgress[] workers, int group)
    {
        GroupMarker marker;
        lock (_gate)
        {
            var total = Interlocked.Read(ref _sent[group]);
            if (State(tick, workers) == GroupState.Running || _marked[group] == total)
            {
                return;
            }

            var sent = new List<(int, int, int)>();
            foreach (var exchange in _exchanges)
            {
                exchange.AddSent(tick, group, sent);
            }

            marker = new GroupMarker(total, sent);
            _marked[group] = total;
        }

        _transport.SendMarker(group, GroupMessage.Marker(Incarnation, tick, _placement.WorkersOf(_group)[0]), marker.Encode());
    }

    // Under the gate, so nothing is filed meanwhile: the workers that wait for it stay where they are.
    private GroupState State(long tick, WorkerProgress[] workers) =>
        _refused is not null ? GroupState.Running
        : _tick == tick + 1 ? GroupState.Done
        : _tick == tick ? GroupReport.StateOf(workers)
        : GroupState.Running;

    private MissingMessage? FirstMissing(GroupMarker marker)
    {
        foreach (var (e, source, count) in marker.Tick)
        {
            if (_exchanges[e].Arrived(source) < count)
            {
                return new MissingMessage(e, _exchanges[e].Label, source, _exchanges[e].InTurn(source));
            }
        }

        return null;
    }

    /// <summary>Send a message, and count it once it is on the link: a marker must not count one that comes after it.</summary>
    /// <remarks>It may wait for the link, so for the other group's receive thread, which waits for no worker and no link: full links make no
    /// cycle. A worker in here is therefore not waiting as the cluster's rule means it: its group is running.</remarks>
    internal void Send(int group, in GroupMessage message, ExchangeFrame frame, CancellationToken abort)
    {
        _transport.Send(group, message, frame.Memory, abort);
        Interlocked.Increment(ref _sent[group]);
    }

    internal void Hold() => Interlocked.Increment(ref _held);

    internal void Return(ExchangeFrame frame)
    {
        frame.Dispose();
        Interlocked.Decrement(ref _held);
    }

    private void ReceiveLoop()
    {
        var failed = false;
        try
        {
            while (_transport.Receive(out var message, out var frame))
            {
                Hold();
                if (failed)
                {
                    Return(frame); // keep the links moving until the circuit is disposed
                    continue;
                }

                var taken = false;
                lock (_gate)
                {
                    try
                    {
                        File(message, frame, ref taken);
                    }
                    catch (Exception e)
                    {
                        _refused = e;
                    }
                }

                if (!taken)
                {
                    Return(frame);
                }

                if (_refused is not null) // only this thread sets it
                {
                    failed = true;
                    _fail!(_refused); // not under the gate: it releases the workers
                }
            }

            if (!_disposed)
            {
                throw new IOException($"group {_group}'s transport closed while the circuit was in use");
            }
        }
        catch (Exception e)
        {
            lock (_gate)
            {
                _refused ??= e;
            }

            _fail!(e);
        }
    }

    // Under the gate. The frame is the caller's still, unless taken says otherwise.
    private void File(in GroupMessage m, ExchangeFrame frame, ref bool taken)
    {
        // First: nothing else that an earlier life says means anything here.
        if (m.Incarnation < Incarnation)
        {
            _received.OlderIncarnation++;
            return;
        }

        if (m.Incarnation > Incarnation)
        {
            throw Unexpected(m, $"this is incarnation {Incarnation}, which another has replaced");
        }

        // The tick ended, so everything sent in it had come: this is a copy. Were it not, its sender would still wait for the
        // worker here that did not wait for it.
        if (m.Tick < Tick)
        {
            _received.FinishedTick += m.IsMarker ? 0 : 1;
            return;
        }

        if (m.Tick > Tick)
        {
            throw Unexpected(m, $"a message of tick {Tick} was expected");
        }

        if (!m.IsMarker && (uint)m.Exchange >= (uint)_exchanges.Count)
        {
            throw Unexpected(m, $"there are {_exchanges.Count} exchanges");
        }

        if ((uint)m.Source >= (uint)_placement.Workers || _placement.GroupOf(m.Source) == _group)
        {
            throw Unexpected(m, "its source is no worker of another group");
        }

        if (m.Destination != GroupMessage.WholeGroup
            && ((uint)m.Destination >= (uint)_placement.Workers || _placement.GroupOf(m.Destination) != _group))
        {
            throw Unexpected(m, $"its destination is no worker of group {_group}");
        }

        if (m.IsMarker)
        {
            // A copy of an earlier marker may come after a later one, which is not sent again.
            var marker = Checked(m, GroupMarker.Decode(frame.Memory.Span));
            ref var last = ref _marks[_placement.GroupOf(m.Source)];
            if (last is null || marker.Total > last.Total)
            {
                last = marker;
            }

            return;
        }

        _exchanges[m.Exchange].File(m, frame, ref taken);
    }

    private GroupMarker Checked(in GroupMessage m, GroupMarker marker)
    {
        var from = _placement.GroupOf(m.Source);
        foreach (var (exchange, source, _) in marker.Tick)
        {
            if ((uint)exchange >= (uint)_exchanges.Count || (uint)source >= (uint)_placement.Workers || _placement.GroupOf(source) != from)
            {
                throw Unexpected(m, "its marker counts messages that its group cannot have sent");
            }
        }

        return marker;
    }

    internal void CountArrived(int source) => _arrived[_placement.GroupOf(source)]++;

    internal void CountDuplicate() => _received.Duplicates++;

    internal void CountHeldBack()
    {
        _received.HeldBack++;
        _received.MostHeldBack = Math.Max(_received.MostHeldBack, ++_received.HeldBackNow);
    }

    internal void CountInTurn() => _received.HeldBackNow--;

    internal static InvalidDataException Unexpected(in GroupMessage m, string why) => new($"refused a message between groups: {why} ({m})");

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _transport.Dispose();
        _receiver?.Join();

        // Nothing files any more, and the workers have stopped. One the hang watch abandoned may still decode a frame: it took
        // that one out of its inbox, and returns it itself.
        foreach (var exchange in _exchanges)
        {
            exchange.Drop();
        }
    }

    /// <summary>An exchange, whatever its batches are.</summary>
    internal interface IInboxes
    {
        /// <summary>File a frame from another group, hold it back, or ignore it. The frame is the caller's still, unless
        /// <paramref name="taken"/> is set, also when this throws.</summary>
        void File(in GroupMessage message, ExchangeFrame frame, ref bool taken);

        /// <summary>The exchange's name.</summary>
        string Label { get; }

        /// <summary>How many of <paramref name="source"/>'s messages of this tick came, and</summary>
        int Arrived(int source);

        /// <summary>how many of them have none missing before them.</summary>
        int InTurn(int source);

        /// <summary>Add what this group's workers sent <paramref name="group"/> in <paramref name="tick"/>, by source, in order.</summary>
        void AddSent(long tick, int group, List<(int Exchange, int Source, int Count)> to);

        /// <summary>The tick is over: nothing may be left of it.</summary>
        void EndTick();

        /// <summary>Let go of whatever was not received.</summary>
        void Drop();
    }
}

/// <summary>What a group's receive thread met that a perfect transport would not have delivered (docs/design-distributed.md,
/// D10).</summary>
internal struct GroupReceiveCounts
{
    /// <summary>Second copies of a message of the tick being run.</summary>
    public long Duplicates;

    /// <summary>Messages of a tick that was over: copies too.</summary>
    public long FinishedTick;

    /// <summary>Messages of an earlier life of the cluster.</summary>
    public long OlderIncarnation;

    /// <summary>Messages that came before their turn.</summary>
    public long HeldBack;

    /// <summary>Those that still wait for it,</summary>
    public long HeldBackNow;

    /// <summary>and the most that ever did at once.</summary>
    public long MostHeldBack;
}

/// <summary>
/// One exchange of a group of a cluster: an inbox for each worker the group hosts. A worker's sends go into the inboxes of its
/// own group as objects, and to the other groups as frames, encoded on its thread and decoded on the receiver's.
/// </summary>
/// <remarks>A worker receives once all W sources have completed to it, and takes them in ascending order, so it sees what
/// <see cref="LocalExchange{TBatch}"/> would give it. A broadcast is encoded once and goes to each group once; the group's workers
/// share the frame and each decodes a batch of its own.</remarks>
internal sealed class GroupExchange<TBatch> : IExchangeBackend<TBatch>, GroupExchanges.IInboxes
{
    private readonly GroupExchanges _group;
    private readonly ExecutionShape _shape;
    private readonly Inbox[] _inboxes; // by local index
    private readonly Source?[] _sources; // by global id; null for a worker of this group. Under the group's gate
    private readonly SentCounts[] _sent; // by local index

    internal GroupExchange(GroupExchanges group, ExecutionShape shape, int id, string label)
    {
        (_group, _shape, Id, Label) = (group, shape, id, label);
        _inboxes = [.. Enumerable.Range(0, shape.LocalWorkers).Select(_ => new Inbox(shape.Workers, shape.LocalWorkers))];
        _sources = [.. Enumerable.Range(0, shape.Workers).Select(w => shape.LocalIndexOf(w) < 0 ? new Source(shape.LocalWorkers) : null)];
        _sent = [.. Enumerable.Range(0, shape.LocalWorkers).Select(_ => new SentCounts(new int[group.Placement.Groups]))];
        Census = ExchangeCensus.Enabled ? new ExchangeCensusMatrix(shape.Workers) : null;
    }

    public int Id { get; set; }

    public string Label { get; }

    public ExchangeCensusMatrix? Census { get; }

    public ExchangePort<TBatch> OpenPort(WorkerIdentity worker, CodecSource<TBatch>? codec, CancellationToken abort) =>
        new Port(this, worker, codec ?? throw new ArgumentNullException(nameof(codec)), abort);

    void GroupExchanges.IInboxes.File(in GroupMessage message, ExchangeFrame frame, ref bool taken)
    {
        // The rest of the frame is the worker's to check. This is not: it waits until each source has completed.
        var bytes = frame.Memory.Span;
        if (bytes.Length < ExchangeFrames.HeaderBytes + ExchangeFrames.ChecksumBytes
            || message.Completes != ((FrameType)bytes[5] == FrameType.Completion))
        {
            throw GroupExchanges.Unexpected(message, "its frame is not of the kind it says");
        }

        if (message.Position < 0)
        {
            throw GroupExchanges.Unexpected(message, "it has no position");
        }

        var source = _sources[message.Source]!;
        var content = new Content(message.Destination, bytes.Length, message.Completes, ExchangeFrames.ChecksumOf(bytes));
        if (source.At(message.Position) is { } first)
        {
            if (content != first)
            {
                throw GroupExchanges.Unexpected(message, "another message came in its place");
            }

            // Nobody else looks at a copy.
            if (!ExchangeFrames.IsWhole(bytes))
            {
                throw GroupExchanges.Unexpected(message, "it is a copy whose checksum does not match its bytes");
            }

            _group.CountDuplicate();
            return;
        }

        if (message.Position > source.Filed.Count)
        {
            source.HeldBack.Add(message.Position, (message, frame, content));
            taken = true;
            _group.CountArrived(message.Source);
            _group.CountHeldBack();
            return;
        }

        FileInTurn(source, message, frame, content, ref taken);
        _group.CountArrived(message.Source);
        while (source.HeldBack.TryGetValue(source.Filed.Count, out var next))
        {
            var filed = false;
            FileInTurn(source, next.Message, next.Frame, next.Content, ref filed); // if refused, it stays for Drop to let go of
            source.HeldBack.Remove(next.Message.Position);
            _group.CountInTurn();
        }
    }

    private void FileInTurn(Source source, in GroupMessage message, ExchangeFrame frame, in Content content, ref bool taken)
    {
        var whole = message.Destination == GroupMessage.WholeGroup;
        var only = whole ? 0 : _shape.LocalIndexOf(message.Destination);
        var to = whole ? _inboxes.AsSpan() : _inboxes.AsSpan(only, 1);
        var completed = source.Completed.AsSpan(only, to.Length);
        if (completed.Contains(true))
        {
            throw GroupExchanges.Unexpected(message, "its source had completed");
        }

        taken = true;
        source.Filed.Add(content);
        if (message.Completes)
        {
            completed.Fill(true);
        }

        var shared = new SharedFrame(frame, to.Length);
        foreach (var inbox in to)
        {
            inbox.File(message.Source, new Item(shared), message.Completes, remote: true);
        }
    }

    int GroupExchanges.IInboxes.Arrived(int source) => _sources[source]!.Filed.Count + _sources[source]!.HeldBack.Count;

    int GroupExchanges.IInboxes.InTurn(int source) => _sources[source]!.Filed.Count;

    void GroupExchanges.IInboxes.AddSent(long tick, int group, List<(int Exchange, int Source, int Count)> to)
    {
        foreach (var (i, sent) in _sent.Index())
        {
            if (sent.Tick == tick && sent.ByGroup[group] > 0) // an exchange may be left out of a tick
            {
                to.Add((Id, _shape.GlobalId(i), sent.ByGroup[group]));
            }
        }
    }

    void GroupExchanges.IInboxes.EndTick()
    {
        for (var i = 0; i < _inboxes.Length; i++)
        {
            if (!_inboxes[i].IsEmpty)
            {
                throw new InvalidOperationException(
                    $"exchange {Id} ({Label}): worker {_shape.GlobalId(i)} ended tick {_group.Tick} without receiving all that was sent to it");
            }
        }

        foreach (var source in _sources)
        {
            if (source is null)
            {
                continue;
            }

            if (source.HeldBack.Count > 0)
            {
                throw GroupExchanges.Unexpected(source.HeldBack.Values.First().Message, "its source had completed");
            }

            source.Filed.Clear();
            Array.Clear(source.Completed);
        }
    }

    void GroupExchanges.IInboxes.Drop()
    {
        foreach (var source in _sources.OfType<Source>())
        {
            foreach (var early in source.HeldBack.Values)
            {
                _group.Return(early.Frame);
            }

            source.HeldBack.Clear();
        }

        foreach (var inbox in _inboxes)
        {
            inbox.Drop(_group);
        }
    }

    public void Dispose()
    {
        foreach (var inbox in _inboxes)
        {
            inbox.Dispose();
        }
    }

    /// <summary>What a worker of another group sent this one so far this tick.</summary>
    private sealed class Source(int localWorkers)
    {
        /// <summary>By position, without a gap: what was filed, to tell a copy from another message.</summary>
        public List<Content> Filed { get; } = [];

        /// <summary>By position: what came before its turn.</summary>
        public Dictionary<int, (GroupMessage Message, ExchangeFrame Frame, Content Content)> HeldBack { get; } = [];

        /// <summary>By local index: the workers it has completed to.</summary>
        public bool[] Completed { get; } = new bool[localWorkers];

        /// <summary>What came as its message <paramref name="position"/>, if any did.</summary>
        public Content? At(int position) =>
            position < Filed.Count ? Filed[position]
            : HeldBack.TryGetValue(position, out var early) ? early.Content
            : null;
    }

    /// <summary>The messages a worker of this group has sent each other group in a tick, which is the last in which it sent. Its port's
    /// to change; read by others while the worker waits or is done.</summary>
    private sealed class SentCounts(int[] byGroup)
    {
        public long Tick { get; private set; }

        public int[] ByGroup => byGroup;

        public void Begin(long tick)
        {
            Tick = tick;
            Array.Clear(byGroup);
        }
    }

    /// <summary>What a message says beside its place: two with the same place and content are copies.</summary>
    private readonly record struct Content(int Destination, int Length, bool Completes, ulong Checksum);

    // A frame that several workers read. The last one returns its buffer.
    private sealed class SharedFrame(ExchangeFrame frame, int readers)
    {
        private int _readers = readers;

        public ReadOnlyMemory<byte> Memory => frame.Memory;

        public void Release(GroupExchanges group)
        {
            if (Interlocked.Decrement(ref _readers) == 0)
            {
                group.Return(frame);
            }
        }
    }

    // A batch or a completion of this group, or a frame of another, which may be either.
    private readonly struct Item
    {
        public Item(SharedFrame frame) => Frame = frame;

        public Item(TBatch batch) => Batch = batch;

        public Item(ExchangeCompletion completion) => Completion = completion;

        public SharedFrame? Frame { get; }

        public TBatch? Batch { get; }

        public ExchangeCompletion? Completion { get; }
    }

    /// <summary>What was sent to one worker this tick, by source, and its wait for the rest.</summary>
    /// <remarks>No lock: a source's list has one writer (its worker's thread, or the receive thread) until the source completes,
    /// and one reader after every source has. The counts and the event order the two.</remarks>
    private sealed class Inbox : WaitPoint, IDisposable
    {
        private readonly List<Item>[] _items;
        private readonly bool[] _completed;
        private readonly long _all;
        private readonly ManualResetEventSlim _whole = new(initialState: false);
        private long _pending; // sources that have not completed; those of other groups count RemoteOne too
        private long _phase;   // even while sources are missing, odd once none is

        private const long RemoteOne = 1L << 32;

        public Inbox(int sources, int localSources)
        {
            _items = [.. Enumerable.Range(0, sources).Select(_ => new List<Item>())];
            _completed = new bool[sources];
            _pending = _all = sources + ((sources - localSources) * RemoteOne);
        }

        internal override long Phase => Interlocked.Read(ref _phase);

        /// <summary>The phase in which the tick's wait is live, whether or not it is over.</summary>
        internal long LivePhase => Phase & ~1L;

        // Also when no source is missing and the phase has yet to move: the receive thread is between the two, and no
        // worker is about to end the wait.
        internal override bool EndsFromOutside => Interlocked.Read(ref _pending) is 0 or >= RemoteOne;

        internal override void Wait(CancellationToken abort) => _whole.Wait(abort);

        internal override bool Wait(int milliseconds, CancellationToken abort) => _whole.Wait(milliseconds, abort);

        public bool HasCompleted(int source) => Volatile.Read(ref _completed[source]);

        public bool IsEmpty => _items.All(static i => i.Count == 0);

        public List<Item> From(int source) => _items[source];

        public void File(int source, Item item, bool completes, bool remote)
        {
            _items[source].Add(item);
            if (!completes)
            {
                return;
            }

            Volatile.Write(ref _completed[source], true);
            if (Interlocked.Add(ref _pending, remote ? -RemoteOne - 1 : -1) == 0)
            {
                Interlocked.Increment(ref _phase); // before the event: a released worker must not read as waiting
                _whole.Set();
            }
        }

        /// <summary>The worker has received everything: ready for the next tick, of which no source can have sent yet.</summary>
        public void Reset()
        {
            foreach (var items in _items)
            {
                items.Clear();
            }

            Array.Clear(_completed);
            _whole.Reset();
            Interlocked.Exchange(ref _pending, _all);
            Interlocked.Increment(ref _phase);
        }

        public void Drop(GroupExchanges group)
        {
            foreach (var items in _items)
            {
                lock (items)
                {
                    foreach (ref var item in CollectionsMarshal.AsSpan(items))
                    {
                        item.Frame?.Release(group);
                        item = default;
                    }
                }
            }
        }

        public void Dispose() => _whole.Dispose();
    }

    private enum State
    {
        /// <summary>Received all of the last tick (or none yet): the next send begins a tick.</summary>
        Drained,
        Sending,
        Completed,
        Receiving,
    }

    private sealed class Port : ExchangePort<TBatch>
    {
        private readonly GroupExchange<TBatch> _exchange;
        private readonly GroupExchanges _group;
        private readonly CodecSource<TBatch> _codec;
        private readonly CancellationToken _abort;
        private readonly Inbox _inbox;
        private readonly (long Batches, long Rows)[] _sent;
        private readonly SentCounts _positions;
        private readonly ExchangeCompletion[] _completions; // by source, of the tick received last
        private readonly int[] _ascending;
        private State _state;
        private int[] _order;
        private int _at;   // receiving: which source of the order,
        private int _next; // and which of its items comes next
        private (long Batches, long Rows) _received; // from that source

        internal Port(GroupExchange<TBatch> exchange, WorkerIdentity worker, CodecSource<TBatch> codec, CancellationToken abort)
            : base(exchange, worker, exchange._shape.Workers)
        {
            _exchange = exchange;
            _group = exchange._group;
            _codec = codec;
            _abort = abort;
            _inbox = exchange._inboxes[worker.LocalIndex];
            _sent = new (long, long)[Workers];
            _positions = exchange._sent[worker.LocalIndex];
            _completions = new ExchangeCompletion[Workers];
            _order = _ascending = [.. Enumerable.Range(0, Workers)];
        }

        // As in one process: a split holds a bucket for every destination, whichever way it leaves. The same divisor also
        // makes a delta spill at the same row.
        internal override int HeldBuckets => Workers;

        internal override void Send(int destination, TBatch batch, long rows)
        {
            Begin();
            if (_exchange._shape.LocalIndexOf(destination) is >= 0 and var local)
            {
                FileLocally(local, new Item(batch), completes: false);
            }
            else
            {
                var group = _group.Placement.GroupOf(destination);
                _codec.Codec.Encode(batch, rows, frame => SendFrame(frame, group, destination));
            }

            Count(destination, rows);
        }

        internal override void Multicast(ReadOnlySpan<int> destinations, TBatch batch, long rows)
        {
            Begin();
            var remote = new List<int>();
            foreach (var j in destinations)
            {
                if (_exchange._shape.LocalIndexOf(j) is >= 0 and var local)
                {
                    FileLocally(local, new Item(batch), completes: false);
                }
                else
                {
                    remote.Add(j);
                }

                Count(j, rows);
            }

            if (remote.Count > 0)
            {
                _codec.Codec.Encode(batch, rows, frame => SendFrame(frame, remote));
            }
        }

        internal override void Broadcast(TBatch batch, long rows)
        {
            Begin();
            for (var i = 0; i < _exchange._inboxes.Length; i++)
            {
                FileLocally(i, new Item(batch), completes: false);
            }

            if (_group.Placement.Groups > 1)
            {
                _codec.Codec.Encode(batch, rows, frame => SendFrame(frame, group: -1, GroupMessage.WholeGroup));
            }

            for (var j = 0; j < Workers; j++)
            {
                Count(j, rows);
            }
        }

        internal override void Complete(Int128[]? metadata = null)
        {
            Begin();
            _state = State.Completed;
            for (var j = 0; j < Workers; j++)
            {
                var completion = new ExchangeCompletion(_sent[j].Batches, _sent[j].Rows, metadata);
                if (_exchange._shape.LocalIndexOf(j) is >= 0 and var local)
                {
                    FileLocally(local, new Item(completion), completes: true);
                }
                else
                {
                    SendFrame(completion.Encode(), _group.Placement.GroupOf(j), j, completes: true);
                }
            }

            Array.Clear(_sent);
        }

        internal override void Await()
        {
            if (_state == State.Receiving)
            {
                return;
            }

            Require(State.Completed, "receive before completing");
            Wait();
            _order = _group.SourceOrder?.Invoke(_group.Tick, _exchange.Id, Worker.GlobalId) ?? _ascending;
            _at = 0;
            _next = 0;
            _received = default;
            _state = State.Receiving;
        }

        internal override bool Receive(out int source, out TBatch batch)
        {
            Await();
            while (_at < _order.Length)
            {
                source = _order[_at];
                var items = _inbox.From(source);
                var item = Take(items);
                if (item.Completion is { } completion)
                {
                    Completed(source, completion);
                }
                else if (item.Frame is not { } frame)
                {
                    batch = item.Batch!;
                    return true;
                }
                else if ((FrameType)frame.Memory.Span[5] == FrameType.Completion)
                {
                    try
                    {
                        completion = ExchangeCompletion.Decode(_codec.Exchange, frame.Memory);
                    }
                    finally
                    {
                        frame.Release(_group);
                    }

                    if ((completion.Batches, completion.Rows) != _received)
                    {
                        throw new ExchangeFrameException(_codec.Exchange,
                            $"worker {source} completed with {completion.Batches} batches and {completion.Rows} rows, where {_received} came");
                    }

                    Completed(source, completion);
                }
                else
                {
                    batch = Decode(items, frame, out var rows);
                    _received.Batches++;
                    _received.Rows += rows;
                    return true;
                }
            }

            _inbox.Reset();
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
                return _completions.Sum(static c => c.Rows);
            }
        }

        internal override Int128[]? Metadata(int source)
        {
            Require(State.Drained, "read a source's metadata before receiving everything");
            return _completions[source].Metadata;
        }

        private void Completed(int source, in ExchangeCompletion completion)
        {
            _completions[source] = completion;
            _at++;
            _next = 0;
            _received = default;
        }

        // The inbox lets go of what it delivers. A source's last item is its completion, so there is always a next one. The lock
        // is against Drop, if this worker was abandoned: one of the two gets the frame.
        private Item Take(List<Item> items)
        {
            lock (items)
            {
                var item = items[_next];
                items[_next++] = default;
                return item;
            }
        }

        private TBatch Decode(List<Item> items, SharedFrame frame, out long rows)
        {
            var decoder = _codec.Codec.NewDecoder();
            while (true)
            {
                bool whole;
                try
                {
                    whole = decoder.Add(frame.Memory); // refuses a completion, if the batch is not whole
                }
                finally
                {
                    frame.Release(_group);
                }

                if (whole)
                {
                    return decoder.Finish(out rows);
                }

                frame = Take(items).Frame!;
            }
        }

        private void Count(int destination, long rows)
        {
            _sent[destination].Batches++;
            _sent[destination].Rows += rows;
        }

        private void FileLocally(int local, Item item, bool completes)
        {
            var inbox = _exchange._inboxes[local];
            if (inbox.HasCompleted(Worker.GlobalId))
            {
                throw new InvalidOperationException(
                    $"exchange {_exchange.Id} ({_exchange.Label}): worker {_exchange._shape.GlobalId(local)} did not receive all that worker {Worker.GlobalId} sent it in the last tick");
            }

            inbox.File(Worker.GlobalId, item, completes, remote: false);
        }

        // To one group, or to every other one. Owns the frame.
        private void SendFrame(ExchangeFrame frame, int group, int destination, bool completes = false)
        {
            _group.Hold();
            try
            {
                if (group >= 0)
                {
                    SendTo(frame, group, destination, completes);
                    return;
                }

                for (var g = 0; g < _positions.ByGroup.Length; g++)
                {
                    if (g != _group.Group)
                    {
                        SendTo(frame, g, destination, completes);
                    }
                }
            }
            finally
            {
                _group.Return(frame);
            }
        }

        // To some workers of other groups. A group of which every worker is named gets the frame once, as in a broadcast; any
        // other gets it once for each worker named. Owns the frame.
        private void SendFrame(ExchangeFrame frame, List<int> destinations)
        {
            _group.Hold();
            try
            {
                foreach (var named in destinations.GroupBy(_group.Placement.GroupOf))
                {
                    if (named.Count() == _group.Placement.WorkersOf(named.Key).Length)
                    {
                        SendTo(frame, named.Key, GroupMessage.WholeGroup);
                        continue;
                    }

                    foreach (var j in named)
                    {
                        SendTo(frame, named.Key, j);
                    }
                }
            }
            finally
            {
                _group.Return(frame);
            }
        }

        private void SendTo(ExchangeFrame frame, int group, int destination, bool completes = false)
        {
            var message = new GroupMessage(_group.Incarnation, _group.Tick, _exchange.Id, Worker.GlobalId, destination, _positions.ByGroup[group], completes);
            _group.Send(group, message, frame, _abort);
            _positions.ByGroup[group] = checked(_positions.ByGroup[group] + 1);
        }

        private void Begin()
        {
            if (_state != State.Sending)
            {
                Require(State.Drained, "send after completing, or before receiving all of the last tick");
                _positions.Begin(_group.Tick);
                _state = State.Sending;
            }
        }

        private void Require(State state, string what)
        {
            if (_state != state)
            {
                throw new InvalidOperationException($"exchange {_exchange.Id} ({_exchange.Label}): worker {Worker.GlobalId} cannot {what}");
            }
        }

        // Until every source has completed, or the abort, which throws OperationCanceledException.
        private void Wait()
        {
            StepFaults.InExchange();
            var progress = WorkerProgress.Current;
            progress?.EnterWait(WorkerState.AtExchange, _inbox, _inbox.LivePhase);
            try
            {
                PressureRelief.WaitRelieving(_inbox, PressureRelief.Current, _abort, progress);
            }
            finally
            {
                progress?.ExitWait();
            }
        }
    }
}
