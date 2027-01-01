// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;

namespace DbspNet.Core.Circuit;

/// <summary>The connection to another group broke (docs/design-distributed.md, D10). That says that something is wrong with one of the two, and
/// not which: whoever judges it asks the other group first.</summary>
internal class GroupLinkException(int peer, string message, Exception? inner = null) : IOException(message, inner)
{
    /// <summary>The group at the other end.</summary>
    public int Peer => peer;
}

/// <summary>Another group closed its end in good order. Between two ticks it may: whoever receives judges that, and can go on receiving.</summary>
internal sealed class GroupLeftException(int peer, string message) : GroupLinkException(peer, message);

/// <summary>
/// One group's end of a cluster whose groups reach each other over TCP (docs/design-distributed.md, D3): one connection for each pair of groups. On one
/// host only: nothing is encrypted, so it neither listens nor connects anywhere but on the loopback interface.
/// </summary>
/// <remarks>
/// <para><b>Sending.</b> <see cref="Send"/> copies the message into the link's queue, which is bounded in bytes, and one thread for each link writes the
/// queue to the connection. So a worker waits only for room in the queue, which the abort can end at any time, never in the middle of a message; and a
/// marker goes into the same queue without waiting, behind all that was sent before it.</para>
/// <para><b>Receiving.</b> One thread for each link reads whole messages, up to <see cref="WaitingBytes"/> ahead of <see cref="Receive"/>. A
/// peer that stops in the middle of a message holds up nobody else's.</para>
/// <para><b>Who is at the other end.</b> See <see cref="ClusterDoor"/>.</para>
/// <para><b>The end.</b> An end that is disposed sends what is queued, if that takes no longer than <see cref="GoodbyePatience"/>, and then says goodbye, which its peer's <see cref="Receive"/> reports as a <see cref="GroupLeftException"/>. A connection that closes without it failed.</para>
/// </remarks>
internal sealed class TcpGroupTransport : IGroupTransport
{
    // A message on the connection: the length of its frame, and that again with every bit turned (int32 each), then the message's header, then the frame.
    // A length of zero is the goodbye; its header is zeros.
    private const int PrefixBytes = 8;
    private const int EnvelopeBytes = PrefixBytes + GroupMessage.Bytes;

    private const int ReadBytes = 64 * 1024;

    private readonly int _group;
    private readonly ClusterDoor _door;
    private readonly Link?[] _links; // by group; under the lock of itself while the groups connect, and fixed after that
    private readonly Queue<(Link From, GroupMessage Message, ExchangeFrame? Frame, Exception? Failure)> _arrived = new(); // its own lock
    private bool _connecting;
    private bool _connected;
    private volatile bool _closed;
    private int _disposed;
    private long _held;
    private long _messages;
    private long _bytes;
    private long _waits;

    /// <summary>Listens at once, at a port the system picks (<see cref="Address"/>); <see cref="Connect"/> makes the links.</summary>
    /// <param name="secret">What only the groups of this cluster know, at least <see cref="ClusterDoor.SecretBytes"/> bytes.</param>
    /// <param name="address">An address of the loopback interface; null: 127.0.0.1.</param>
    internal TcpGroupTransport(int group, int groups, long incarnation, ReadOnlySpan<byte> secret, IPAddress? address = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(groups, 1);
        ArgumentOutOfRangeException.ThrowIfNegative(group);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(group, groups);
        (_group, Incarnation, _links) = (group, incarnation, new Link?[groups]);
        _door = new ClusterDoor(DoorKind.Data, group, [.. Enumerable.Range(group + 1, groups - group - 1)], incarnation, secret, listens: true, address);
    }

    public long Incarnation { get; }

    /// <summary>Where the other groups reach this one.</summary>
    internal IPEndPoint Address => _door.Address;

    /// <summary>How much a link's queue may hold before a <see cref="Send"/> has to wait. A longer message goes into an empty queue.</summary>
    internal int QueueBytes { get; init; } = 4 << 20;

    /// <summary>How much may have come over a link and wait for <see cref="Receive"/>, beside the message that is being read. It is not part of the
    /// inbox's budget. A longer message waits alone.</summary>
    internal int WaitingBytes { get; init; } = 2 << 20;

    /// <summary>The longest frame, the same at both ends. A batch's frames end after about 1 MiB (<see cref="BatchCodec{TBatch}.TargetFrameBytes"/>), so only
    /// one with a row that long comes near. A sender refuses a longer one, and a reader does before it rents a buffer.</summary>
    internal int MostFrameBytes { get; init; } = 256 << 20;

    /// <summary>Tests: the size of a connection's own buffers; null: the system's.</summary>
    internal int? SocketBuffer { get => _door.SocketBuffer; init => _door.SocketBuffer = value; }

    /// <summary>Tests: whether a connection is made, as a listener with a full backlog cannot be had on every system.</summary>
    internal Func<bool>? Reached { init => _door.Reached = value; }

    /// <summary>See <see cref="ClusterDoor.GivesUp"/>.</summary>
    internal Func<IReadOnlyList<int>, bool>? GivesUp { init => _door.GivesUp = value; }

    /// <summary>Tests: called on a link's writer before each write, with a message or more in its hand.</summary>
    internal Action? Writing { get; init; }

    /// <summary>See <see cref="ClusterDoor.HandshakePatience"/>.</summary>
    internal TimeSpan HandshakePatience { init => _door.HandshakePatience = value; }

    /// <summary>See <see cref="ClusterDoor.MostHeard"/>.</summary>
    internal int MostHeard { init => _door.MostHeard = value; }

    /// <summary>How long <see cref="Dispose"/> lets its links, all together, send what is queued. Between ticks that is nothing, or a write whose
    /// end the writer has yet to note; only a peer that reads nothing makes it wait so long.</summary>
    internal TimeSpan GoodbyePatience { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Messages sent, without markers,</summary>
    internal long MessagesSent => Interlocked.Read(ref _messages);

    /// <summary>their bytes with all that goes around them,</summary>
    internal long BytesSent => Interlocked.Read(ref _bytes);

    /// <summary>and the sends that found the link's queue full.</summary>
    internal long SendsThatWaited => Interlocked.Read(ref _waits);

    /// <summary>Pooled buffers this end holds: queued, or received and not yet given out.</summary>
    internal long Held => Interlocked.Read(ref _held);

    /// <summary>Threads of its links that run (tests).</summary>
    internal int Threads
    {
        get
        {
            lock (_links)
            {
                return _links.Sum(l => l?.Threads ?? 0);
            }
        }
    }

    /// <summary>
    /// Join the other groups: this one connects to those with a lower number, and the others connect to it. Returns once every link is there. All groups must be at it at the same time. When it throws, dispose this end.
    /// </summary>
    /// <param name="addresses">Every group's <see cref="Address"/>, by group.</param>
    /// <param name="patience">How long the others may take.</param>
    internal void Connect(IReadOnlyList<IPEndPoint> addresses, TimeSpan patience)
    {
        ArgumentNullException.ThrowIfNull(addresses);
        ArgumentOutOfRangeException.ThrowIfNotEqual(addresses.Count, _links.Length);
        lock (_links)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            if (_connecting)
            {
                throw new InvalidOperationException("the group has connected already");
            }

            _connecting = true;
        }

        var sockets = _door.Connect([.. Enumerable.Range(0, _group).Select(g => (g, addresses[g]))], patience);
        lock (_links)
        {
            if (_closed)
            {
                sockets.ForEach(s => s.Socket.Dispose());
                ObjectDisposedException.ThrowIf(_closed, this);
            }

            foreach (var (peer, socket) in sockets)
            {
                _links[peer] = new Link(this, peer, socket);
            }

            foreach (var link in _links)
            {
                link?.Start();
            }

            _connected = true;
        }
    }

    // ---- messages ----

    public void Send(int group, in GroupMessage message, ReadOnlyMemory<byte> frame, CancellationToken abort)
    {
        var bytes = To(group).Enqueue(message, frame.Span, mayWait: true, abort);
        Interlocked.Increment(ref _messages);
        Interlocked.Add(ref _bytes, bytes);
    }

    public void SendMarker(int group, in GroupMessage marker, ReadOnlyMemory<byte> bytes) =>
        To(group).Enqueue(marker, bytes.Span, mayWait: false, CancellationToken.None);

    private Link To(int group)
    {
        ObjectDisposedException.ThrowIf(_closed, this);
        return Volatile.Read(ref _connected)
            ? _links[group] ?? throw new ArgumentException($"group {group} has no link to itself", nameof(group))
            : throw new InvalidOperationException("the group has not connected to the others yet");
    }

    /// <inheritdoc/>
    /// <remarks>Whatever came before a link failed is given out first.</remarks>
    public bool Receive(out GroupMessage message, out ExchangeFrame frame)
    {
        lock (_arrived)
        {
            while (_arrived.Count == 0 && !_closed)
            {
                Monitor.Wait(_arrived);
            }

            if (_closed)
            {
                (message, frame) = (default, null!);
                return false;
            }

            var next = _arrived.Dequeue();
            if (next.Failure is { } failure)
            {
                throw failure;
            }

            (message, frame) = (next.Message, next.Frame!);
            next.From.Waiting -= frame.Memory.Length;
            Interlocked.Decrement(ref _held); // the caller's now
            Monitor.PulseAll(_arrived);
            return true;
        }
    }

    // From a link's reader. Waits while more of its messages wait than may; false if nobody will take it.
    private bool Arrive(Link from, in GroupMessage message, ExchangeFrame frame)
    {
        var bytes = frame.Memory.Length;
        lock (_arrived)
        {
            while (from.Waiting > 0 && from.Waiting + (long)bytes > WaitingBytes && !_closed)
            {
                Monitor.Wait(_arrived);
            }

            if (_closed)
            {
                return false;
            }

            from.Waiting += bytes;
            _arrived.Enqueue((from, message, frame, null));
            Monitor.PulseAll(_arrived);
            return true;
        }
    }

    private void Fail(Link link, Exception failure)
    {
        lock (_arrived)
        {
            if (!_closed)
            {
                _arrived.Enqueue((link, default, null, failure));
                Monitor.PulseAll(_arrived);
            }
        }
    }

    private byte[] Rent(int bytes)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(bytes);
        Interlocked.Increment(ref _held);
        return buffer;
    }

    private void Return(byte[] buffer)
    {
        ArrayPool<byte>.Shared.Return(buffer);
        Interlocked.Decrement(ref _held);
    }

    /// <summary>Closes every connection and ends their threads. No peer, however slow, holds it up for more than <see cref="GoodbyePatience"/>: what is still queued then
    /// is dropped.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        Link?[] links;
        lock (_links)
        {
            _closed = true;
            links = [.. _links];
        }

        _door.Dispose(); // ends whatever connects
        lock (_arrived)
        {
            Monitor.PulseAll(_arrived);
        }

        var limit = new Deadline(GoodbyePatience);
        foreach (var link in links)
        {
            link?.Close(limit);
        }

        foreach (var link in links)
        {
            link?.End();
        }

        lock (_arrived)
        {
            foreach (var (_, _, frame, _) in _arrived)
            {
                if (frame is not null)
                {
                    frame.Dispose();
                    Interlocked.Decrement(ref _held);
                }
            }

            _arrived.Clear();
        }
    }

    /// <summary>The connection to one other group.</summary>
    private sealed class Link
    {
        private readonly TcpGroupTransport _owner;
        private readonly int _peer;
        private readonly Queue<(byte[] Buffer, int Length)> _queue = new(); // its own lock, for what follows too
        private readonly Thread _writer;
        private readonly Thread _reader;
        private long _queued; // bytes, those being written and those being copied too
        private bool _leaving; // nothing more is queued
        private bool _closing; // nor written
        private Exception? _failure;

        public Link(TcpGroupTransport owner, int peer, Socket socket)
        {
            (_owner, _peer, Socket) = (owner, peer, socket);
            _writer = new Thread(Write) { IsBackground = true, Name = $"DbspGroup-{owner._group}-to-{peer}" };
            _reader = new Thread(Read) { IsBackground = true, Name = $"DbspGroup-{owner._group}-from-{peer}" };
        }

        public Socket Socket { get; }

        /// <summary>Bytes that came and wait for <see cref="Receive"/>. Under its lock.</summary>
        public long Waiting { get; set; }

        public int Threads => (_writer.IsAlive ? 1 : 0) + (_reader.IsAlive ? 1 : 0);

        public void Start()
        {
            _writer.Start();
            _reader.Start();
        }

        /// <summary>Queue a message, once there is room, or in any case. Returns its length on the connection.</summary>
        public int Enqueue(in GroupMessage message, ReadOnlySpan<byte> frame, bool mayWait, CancellationToken abort)
        {
            if (frame.IsEmpty)
            {
                throw new ArgumentException("a message has a frame", nameof(frame)); // without one it would be the goodbye
            }

            if (frame.Length > _owner.MostFrameBytes)
            {
                throw new InvalidDataException($"group {_owner._group} cannot send group {_peer} a frame of {frame.Length} bytes: {_owner.MostFrameBytes} is the most ({message})");
            }

            var length = checked(EnvelopeBytes + frame.Length);
            lock (_queue)
            {
                if (mayWait)
                {
                    AwaitRoom(length, abort);
                }

                ThrowIfOver();
                abort.ThrowIfCancellationRequested();
                _queued += length; // its room; whoever waits for that holds no buffer
            }

            byte[]? buffer = null;
            try
            {
                buffer = _owner.Rent(length); // not under the lock, so several workers copy at once
                BinaryPrimitives.WriteInt32LittleEndian(buffer, frame.Length);
                BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(4), ~frame.Length);
                message.Write(buffer.AsSpan(PrefixBytes));
                frame.CopyTo(buffer.AsSpan(EnvelopeBytes));
                lock (_queue)
                {
                    ThrowIfOver(); // nobody would take it out again
                    _queue.Enqueue((buffer, length));
                    Monitor.PulseAll(_queue);
                }
            }
            catch
            {
                if (buffer is not null)
                {
                    _owner.Return(buffer);
                }

                lock (_queue)
                {
                    _queued -= length;
                    Monitor.PulseAll(_queue);
                }

                throw;
            }

            return length;
        }

        // Under the queue's lock.
        private void ThrowIfOver()
        {
            ObjectDisposedException.ThrowIf(_leaving, _owner);
            if (_failure is { } failure)
            {
                throw new GroupLinkException(_peer, failure.Message, failure);
            }
        }

        // Under the queue's lock. Returns on the abort too: the caller looks.
        private void AwaitRoom(int length, CancellationToken abort)
        {
            bool Full() => _queued > 0 && _queued + length > _owner.QueueBytes && !_leaving && _failure is null;
            if (!Full())
            {
                return;
            }

            Interlocked.Increment(ref _owner._waits);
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
                while (Full() && !abort.IsCancellationRequested)
                {
                    Monitor.Wait(_queue);
                }
            }
            finally
            {
                wake.Unregister(); // does not wait for a callback, which needs the lock
            }
        }

        // The writer's thread: waits for the queue and for the connection, for nothing else.
        private void Write()
        {
            var together = new byte[ReadBytes];
            while (true)
            {
                byte[]? alone = null;
                var length = 0;
                lock (_queue)
                {
                    while (_queue.Count == 0 && !_closing)
                    {
                        Monitor.Wait(_queue);
                    }

                    if (_closing)
                    {
                        return;
                    }

                    while (_queue.TryPeek(out var next) && next.Length <= together.Length - length)
                    {
                        next.Buffer.AsSpan(0, next.Length).CopyTo(together.AsSpan(length));
                        length += next.Length;
                        _owner.Return(_queue.Dequeue().Buffer);
                    }

                    if (length == 0)
                    {
                        (alone, length) = _queue.Dequeue();
                    }
                }

                Exception? failure = null;
                try
                {
                    _owner.Writing?.Invoke();
                    ClusterDoor.SendAll(Socket, (alone ?? together).AsSpan(0, length));
                }
                catch (Exception e) when (e is SocketException or ObjectDisposedException)
                {
                    failure = e;
                }

                if (alone is not null)
                {
                    _owner.Return(alone);
                }

                if (failure is not null)
                {
                    // The receive thread hears of it from the reader, whose connection is as dead: after what still came over it, which may end with a goodbye.
                    TellSenders(Broken("failed while it was written to", failure));
                    return;
                }

                lock (_queue)
                {
                    _queued -= length;
                    Monitor.PulseAll(_queue);
                }
            }
        }

        // The reader's thread: waits for the connection, and for its messages to be taken.
        private void Read()
        {
            var buffer = new byte[ReadBytes];
            var (at, end) = (0, 0);
            try
            {
                while (true)
                {
                    while (end - at < EnvelopeBytes)
                    {
                        buffer.AsSpan(at, end - at).CopyTo(buffer);
                        (at, end) = (0, end - at);
                        var n = Socket.Receive(buffer.AsSpan(end));
                        if (n == 0)
                        {
                            Fail(Broken(end > 0 ? "closed in the middle of a message" : "closed without a goodbye", null));
                            return;
                        }

                        end += n;
                    }

                    var envelope = buffer.AsSpan(at, EnvelopeBytes);
                    var length = BinaryPrimitives.ReadInt32LittleEndian(envelope);
                    if (length < 0 || BinaryPrimitives.ReadInt32LittleEndian(envelope[4..]) != ~length)
                    {
                        throw new InvalidDataException("no message between groups starts so");
                    }

                    if (length > _owner.MostFrameBytes)
                    {
                        throw new InvalidDataException($"a frame of {length} bytes, where {_owner.MostFrameBytes} is the most");
                    }

                    at += EnvelopeBytes;
                    if (length == 0)
                    {
                        Fail(new GroupLeftException(_peer, $"group {_peer} has left group {_owner._group}'s cluster"));
                        return;
                    }

                    var message = GroupMessage.Read(envelope[PrefixBytes..]);
                    var frame = _owner.Rent(length);
                    var taken = false;
                    try
                    {
                        var have = Math.Min(length, end - at);
                        buffer.AsSpan(at, have).CopyTo(frame);
                        at += have;
                        while (have < length)
                        {
                            var n = Socket.Receive(frame.AsSpan(have, length - have));
                            if (n == 0)
                            {
                                Fail(Broken("closed in the middle of a message", null));
                                return;
                            }

                            have += n;
                        }

                        taken = _owner.Arrive(this, message, new ExchangeFrame(frame, length));
                        if (!taken)
                        {
                            return;
                        }
                    }
                    finally
                    {
                        if (!taken)
                        {
                            _owner.Return(frame);
                        }
                    }
                }
            }
            catch (Exception e) when (e is SocketException or ObjectDisposedException)
            {
                Fail(Broken("failed while it was read from", e));
            }
            catch (InvalidDataException e)
            {
                Fail(Broken("carried something else than was sent", e));
            }
            catch (Exception e)
            {
                Fail(e);
            }
        }

        private GroupLinkException Broken(string how, Exception? inner) => new(
            _peer, $"the connection between groups {_owner._group} and {_peer} {how}{(inner is null ? "" : ": " + inner.Message)}", inner);

        // From the reader, as the last thing it does.
        private void Fail(Exception failure)
        {
            TellSenders(failure);
            _owner.Fail(this, failure);
        }

        // The first reason stands.
        private void TellSenders(Exception failure)
        {
            lock (_queue)
            {
                _failure ??= failure;
                Monitor.PulseAll(_queue);
            }
        }

        /// <summary>End what the threads and the senders wait for. Says goodbye if all that was queued is sent in time.</summary>
        public void Close(Deadline limit)
        {
            lock (_queue)
            {
                _leaving = true;
                Monitor.PulseAll(_queue);
                while (_queued > 0 && _failure is null && _writer.IsAlive && !limit.Over)
                {
                    Monitor.Wait(_queue, limit.Left);
                }

                _closing = true;
                Monitor.PulseAll(_queue);
                if (_queued == 0 && _failure is null)
                {
                    try
                    {
                        if (Socket.Poll(TimeSpan.Zero, SelectMode.SelectWrite))
                        {
                            Span<byte> goodbye = stackalloc byte[EnvelopeBytes];
                            goodbye.Clear();
                            BinaryPrimitives.WriteInt32LittleEndian(goodbye[4..], ~0);
                            ClusterDoor.SendAll(Socket, goodbye);
                        }
                    }
                    catch (SocketException)
                    {
                        // The peer has closed: it does not need it.
                    }
                }
            }

            ClusterDoor.CloseAndWake(Socket);
        }

        /// <summary>Once <see cref="Close"/> was called: wait for the threads, which nothing holds up any more, and let go of the rest.</summary>
        public void End()
        {
            if (_writer.ThreadState.HasFlag(System.Threading.ThreadState.Unstarted) is false)
            {
                _writer.Join();
                _reader.Join();
            }

            Socket.Dispose();
            lock (_queue)
            {
                foreach (var (buffer, _) in _queue)
                {
                    _owner.Return(buffer);
                }

                _queue.Clear();
            }
        }
    }
}
