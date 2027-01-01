// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Net;
using System.Net.Sockets;

namespace DbspNet.Core.Circuit;

/// <summary>
/// One end of a control connection (docs/design-distributed.md, D10). Its writer sends what is queued, and once a <see cref="ControlTimes.Beat"/> that this end is
/// there; its reader hands on what comes, and notices when nothing does.
/// </summary>
/// <remarks>The writer waits for its queue, the time and the socket; the reader for the socket only. Whoever sends waits for neither. The queue has no bound and needs none: a
/// group is asked again only once it has answered.</remarks>
internal sealed class ControlConnection : IDisposable
{
    /// <summary>How long <see cref="Dispose"/> lets the other end take what is queued.</summary>
    private static readonly TimeSpan GoodbyePatience = TimeSpan.FromSeconds(1);

    private readonly Socket _socket;
    private readonly ControlTimes _times;
    private readonly Func<ControlMessage> _beat;
    private readonly Action<ControlMessage> _heard;
    private readonly Action<Exception> _lost;
    private readonly Queue<byte[]> _queue = new(); // its own lock
    private readonly Thread _writer;
    private readonly Thread _reader;
    private volatile bool _leaving;
    private volatile bool _mute;
    private bool _started;
    private int _disposed;

    /// <param name="beat">What it says when there is nothing else to say. On the writer's thread.</param>
    /// <param name="heard">Given each message but a beat of the control side's. On the reader's thread. What it throws ends the connection.</param>
    /// <param name="lost">Told, once, that nothing more will come, and why. On the reader's thread, so it must not dispose this.</param>
    internal ControlConnection(Socket socket, string name, ControlTimes times, Func<ControlMessage> beat, Action<ControlMessage> heard, Action<Exception> lost)
    {
        (_socket, _times, _beat, _heard, _lost) = (socket, times, beat, heard, lost);
        _writer = new Thread(Write) { IsBackground = true, Name = $"DbspControl-to-{name}" };
        _reader = new Thread(Read) { IsBackground = true, Name = $"DbspControl-from-{name}" };
    }

    /// <summary>Tests: while it returns true, the writer stands still.</summary>
    internal Func<bool>? Holding { get; init; }

    /// <summary>Tests: as if this end's process had ended.</summary>
    internal void Cut()
    {
        Mute();
        ClusterDoor.Close(_socket);
    }

    /// <summary>Tests: nothing more is sent, as by a process that has ended.</summary>
    internal void Mute() => _mute = true;

    /// <summary>Whether its socket is closed (tests).</summary>
    internal bool IsClosed => _socket.SafeHandle.IsClosed;

    /// <summary>Threads that run (tests).</summary>
    internal int Threads => (_writer.IsAlive ? 1 : 0) + (_reader.IsAlive ? 1 : 0);

    internal void Start()
    {
        _started = true;
        _writer.Start();
        _reader.Start();
    }

    /// <summary>Queue a message. One that nobody is there to take is dropped: whoever has to know hears it from the reader.</summary>
    internal void Send(ControlMessage message)
    {
        if (_mute)
        {
            return;
        }

        var bytes = message.Encode(); // now: what it refers to may change
        lock (_queue)
        {
            _queue.Enqueue(bytes);
            Monitor.PulseAll(_queue);
        }
    }

    private void Write()
    {
        var due = new Deadline(TimeSpan.Zero);
        var beaten = false; // the last that went out was a beat
        try
        {
            while (true)
            {
                byte[]? next = null;
                lock (_queue)
                {
                    while (_queue.Count == 0 && !due.Over && !_leaving)
                    {
                        Monitor.Wait(_queue, due.Left < TimeSpan.FromMilliseconds(1) ? TimeSpan.FromMilliseconds(1) : due.Left);
                    }

                    if (_leaving && _queue.Count == 0)
                    {
                        return;
                    }

                    // Never two beats while something waits: on a connection so slow that one takes longer than it is to the next, nothing else would go out.
                    if (_queue.Count > 0 && (_leaving || !due.Over || beaten))
                    {
                        next = _queue.Dequeue();
                    }
                }

                beaten = next is null;
                if (next is null)
                {
                    next = _beat().Encode(); // also while there is much else to say: only this tells how the group is
                    due = new Deadline(_times.Beat);
                }

                while (Holding?.Invoke() == true && !_leaving)
                {
                    Thread.Sleep(1);
                }

                ClusterDoor.SendAll(_socket, next);
            }
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            // The reader says so, after what still came.
        }
        catch (Exception)
        {
            ClusterDoor.Close(_socket); // it cannot say how it is: the other end must not take it for well
        }
    }

    private void Read()
    {
        Exception over;
        try
        {
            over = Listen();
        }
        catch (Exception e)
        {
            over = e is SocketException or ObjectDisposedException ? new IOException("the control connection broke: " + e.Message, e) : e;
        }

        if (over is not TimeoutException)
        {
            ClusterDoor.Close(_socket); // the other end may wait for that; one that is only silent may still be told why it is given up
        }

        if (!_leaving)
        {
            _lost(over);
        }
    }

    // Until nothing more can come. Returns why.
    private Exception Listen()
    {
        var clock = new AwakeClock(_times.MostPerLook, _times.Now);
        var last = clock.Look();
        var buffer = new byte[4096];
        var have = 0;
        while (true)
        {
            if (_socket.Poll(_times.Beat, SelectMode.SelectRead))
            {
                if (have == buffer.Length)
                {
                    Array.Resize(ref buffer, buffer.Length * 2); // no more than twice what came: a length that was never sent takes nothing
                }

                var n = _socket.Receive(buffer.AsSpan(have));
                if (n == 0)
                {
                    return new IOException(have > 0 ? "the control connection closed in the middle of a message" : "the control connection closed");
                }

                have += n;
                var at = 0;
                while (have - at >= ControlMessage.PrefixBytes
                    && ControlMessage.ReadLength(buffer.AsSpan(at)) is var length && have - at >= ControlMessage.PrefixBytes + length)
                {
                    var message = ControlMessage.Decode(buffer.AsSpan(at + ControlMessage.PrefixBytes, length));
                    at += ControlMessage.PrefixBytes + length;
                    if (!_leaving)
                    {
                        _heard(message);
                    }

                    last = clock.Look();
                }

                buffer.AsSpan(at, have - at).CopyTo(buffer);
                have -= at;
            }

            if (clock.Look() - last >= _times.Silence)
            {
                return new TimeoutException(string.Create(CultureInfo.InvariantCulture, $"nothing was heard of it for {_times.Silence.TotalSeconds:F0} s"));
            }
        }
    }

    /// <summary>Send what is queued, and close. The other end takes it in good time, or loses it.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        lock (_queue)
        {
            _leaving = true;
            Monitor.PulseAll(_queue);
        }

        if (_started)
        {
            var limit = new Deadline(GoodbyePatience);
            if (_writer.Join(limit.Left))
            {
                try
                {
                    // Not both directions at once: what the other end sent and nobody read would turn the close into a reset, which can overtake the last words.
                    _socket.Shutdown(SocketShutdown.Send);
                    _reader.Join(limit.Left);
                }
                catch (Exception e) when (e is SocketException or ObjectDisposedException)
                {
                    // It is closed.
                }
            }

            ClusterDoor.CloseAndWake(_socket);
            _writer.Join();
            _reader.Join();
        }

        _socket.Dispose();
    }
}

/// <summary>The control side's end of its connections to the groups, one for each. It listens; the groups connect.</summary>
internal sealed class TcpControlServer : IDisposable
{
    private readonly ClusterDoor _door;
    private readonly ControlTimes _times;
    private readonly int _groups;
    private Link[] _links = [];
    private List<(int Member, Socket Socket)> _sockets = []; // under the door's lock, as the next, while they come
    private bool _disposed;

    /// <summary>Listens at once, on the loopback interface, at a port the system picks (<see cref="Address"/>).</summary>
    /// <param name="secret">See <see cref="ClusterDoor"/>.</param>
    internal TcpControlServer(int groups, long incarnation, ReadOnlySpan<byte> secret, ControlTimes? times = null, IPAddress? address = null)
    {
        (_groups, _times) = (groups, times ?? ControlTimes.Shipped);
        _door = new ClusterDoor(DoorKind.Control, ClusterDoor.ControlSide, [.. Enumerable.Range(0, groups)], incarnation, secret, listens: true, address);
    }

    internal IPEndPoint Address => _door.Address;

    /// <summary>Tests: the times of the connection to one group; null: those of all.</summary>
    internal Func<int, ControlTimes>? TimesOf { get; init; }

    /// <summary>Tests: see <see cref="ControlConnection.Holding"/>, by group.</summary>
    internal Func<int, bool>? Holding { get; init; }

    /// <summary>Tests: see <see cref="ControlConnection.Cut"/>.</summary>
    internal void Cut()
    {
        // All first: a process that has ended does not tell one group that it lost another.
        Array.ForEach(_links, l => l.Connection.Mute());
        Array.ForEach(_links, l => l.Connection.Cut());
    }

    /// <summary>Threads of its connections that run, and sockets that are open (tests).</summary>
    internal int Left => _links.Sum(l => l.Connection.Threads + (l.Connection.IsClosed ? 0 : 1));

    /// <summary>Wait until every group has connected. A <see cref="GroupLinkException"/> names one that did not.</summary>
    internal void Accept(TimeSpan patience)
    {
        var sockets = _door.Connect([], patience);
        lock (_door)
        {
            if (!_disposed)
            {
                _sockets = sockets;
                return;
            }
        }

        sockets.ForEach(s => s.Socket.Dispose()); // nobody else will
        throw new ObjectDisposedException(nameof(TcpControlServer));
    }

    /// <summary>Join the groups to <paramref name="control"/>. From now on their silence counts.</summary>
    internal void Start(ClusterControl control)
    {
        _links = [.. _sockets.Select(s => new Link(control, s.Member, _groups, s.Socket, TimesOf?.Invoke(s.Member) ?? _times, Holding is { } holding ? () => holding(s.Member) : null))];
        _sockets = [];
        control.Attach(_links);
        Array.ForEach(_links, l => l.Connection.Start());
    }

    public void Dispose()
    {
        _door.Dispose();
        lock (_door)
        {
            _disposed = true;
            _sockets.ForEach(s => s.Socket.Dispose());
        }

        Array.ForEach(_links, l => l.Connection.Dispose());
    }

    private sealed class Link : IGroupLink
    {
        private readonly ClusterControl _control;
        private readonly int _group;
        private readonly int _groups;

        public Link(ClusterControl control, int group, int groups, Socket socket, ControlTimes times, Func<bool>? holding)
        {
            (_control, _group, _groups) = (control, group, groups);
            Connection = new ControlConnection(
                socket, $"group-{group}", times, static () => new ControlMessage(ControlKind.Beat), Heard,
                how => control.Gone(group, how is IOException ? new IOException("its process ended: " + how.Message, how) : how))
            {
                Holding = holding,
            };
        }

        public ControlConnection Connection { get; }

        public void Compile() => Connection.Send(new ControlMessage(ControlKind.Compile));

        public void Join(GroupIntroduction introduction) => Connection.Send(ControlMessage.Join(introduction));

        public void Go(in TickGo go) => Connection.Send(ControlMessage.Go(go));

        public void Ask(long tick, long round) => Connection.Send(new ControlMessage(ControlKind.Ask, tick, round));

        public void Mark(long tick, int to) => Connection.Send(new ControlMessage(ControlKind.Mark, tick, To: to));

        public void Abort(Exception reason) => Connection.Send(new ControlMessage(ControlKind.Abort, Failure: FailureWords.Of(reason)));

        private void Heard(ControlMessage m)
        {
            switch (m.Kind)
            {
                case ControlKind.Beat:
                    _control.Beat(_group, m.Health);
                    break;
                case ControlKind.Built:
                    _control.Built(_group, m.SignatureOf(_group));
                    break;
                case ControlKind.Planned:
                    _control.Planned(_group, m.SignatureOf(_group), m.OwnAddress);
                    break;
                case ControlKind.Ready:
                    _control.Ready(_group);
                    break;
                case ControlKind.Done:
                    _control.Done(_group, m.ToDone());
                    break;
                case ControlKind.Failed:
                    _control.Failed(_group, m.Need(m.Failure).ToException());
                    break;
                case ControlKind.Faulted:
                    _control.Faulted(_group, m.Need(m.Failure).ToException());
                    break;
                case ControlKind.Report:
                    _control.Report(_group, m.Need(m.Round), m.ReportOf(_groups), m.Health);
                    break;
                default:
                    throw new InvalidDataException($"a group does not say {m.Kind}");
            }
        }
    }
}

/// <summary>A group's end of its connection to the control side.</summary>
internal sealed class TcpControlClient(int group, long incarnation, ReadOnlyMemory<byte> secret, ControlTimes? times = null) : IControlLink, IDisposable
{
    private readonly ControlTimes _times = times ?? ControlTimes.Shipped;
    private readonly ClusterDoor _door = new(DoorKind.Control, group, [], incarnation, secret.Span, listens: false);
    private Socket? _socket; // under the door's lock, as the next, while it comes
    private bool _disposed;
    private ControlConnection? _connection;

    /// <summary>Tests: see <see cref="ControlConnection.Holding"/>.</summary>
    internal Func<bool>? Holding { get; init; }

    /// <summary>Threads of its connection that run, and sockets that are open (tests).</summary>
    internal int Left => _connection is { } c ? c.Threads + (c.IsClosed ? 0 : 1) : 0;

    /// <summary>Tests: see <see cref="ControlConnection.Cut"/>.</summary>
    internal void Cut() => _connection!.Cut();

    internal void Connect(IPEndPoint address, TimeSpan patience)
    {
        Socket socket;
        try
        {
            socket = _door.Connect([(ClusterDoor.ControlSide, address)], patience)[0].Socket;
        }
        catch (GroupLinkException e)
        {
            throw new ControlLostException(e.Message, e);
        }

        lock (_door)
        {
            if (!_disposed)
            {
                _socket = socket;
                return;
            }
        }

        socket.Dispose(); // nobody else will
        throw new ObjectDisposedException(nameof(TcpControlClient));
    }

    /// <summary>Join <paramref name="agent"/> to the control side, and begin it. From now on that one's silence counts.</summary>
    internal void Start(GroupAgent agent)
    {
        var socket = _socket ?? throw new InvalidOperationException("the group has not connected to the control side yet");
        _connection = new ControlConnection(socket, $"control-{group}", _times, () => ControlMessage.Beat(agent.Health), m => Heard(agent, m), agent.ControlLost) { Holding = Holding };
        agent.Start(this);
        _connection.Start();
    }

    private static void Heard(GroupAgent agent, ControlMessage m)
    {
        switch (m.Kind)
        {
            case ControlKind.Beat:
                break;
            case ControlKind.Compile:
                agent.Compile();
                break;
            case ControlKind.Join:
                agent.Join(m.ToIntroduction());
                break;
            case ControlKind.Go:
                agent.Go(m.ToGo());
                break;
            case ControlKind.Ask:
                agent.Ask(m.Need(m.Tick), m.Need(m.Round));
                break;
            case ControlKind.Mark:
                agent.Mark(m.Need(m.Tick), m.Need(m.To));
                break;
            case ControlKind.Abort:
                agent.Abort(m.Need(m.Failure).ToException());
                break;
            default:
                throw new InvalidDataException($"the control side does not say {m.Kind}");
        }
    }

    public void Built(PlanSignature build) => _connection!.Send(new ControlMessage(ControlKind.Built, Facts: Own(build).Facts));

    public void Planned(PlanSignature plan, IPEndPoint? address) => _connection!.Send(ControlMessage.Planned(Own(plan), address));

    // The message does not say whose it is: the connection does.
    private PlanSignature Own(PlanSignature s) => s.Group == group ? s : throw new PlanDisagreementException($"group {s.Group} speaks over the connection of group {group}");

    public void Ready() => _connection!.Send(new ControlMessage(ControlKind.Ready));

    public void Done(in TickDone done) => _connection!.Send(ControlMessage.Done(done));

    public void Failed(Exception failure) => _connection!.Send(new ControlMessage(ControlKind.Failed, Failure: FailureWords.Of(failure)));

    public void Faulted(Exception failure) => _connection!.Send(new ControlMessage(ControlKind.Faulted, Failure: FailureWords.Of(failure)));

    public void Report(long round, GroupReport report, in GroupHealth health) => _connection!.Send(ControlMessage.Reported(round, report, health));

    public void Dispose()
    {
        _door.Dispose();
        lock (_door)
        {
            _disposed = true;
            if (_connection is null)
            {
                _socket?.Dispose();
            }
        }

        _connection?.Dispose();
    }
}
