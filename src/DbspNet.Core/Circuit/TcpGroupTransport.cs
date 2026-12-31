// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;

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
/// <para><b>Who is at the other end.</b> Any user of the machine can connect to a loopback port. So both ends show that they know the cluster's secret,
/// without sending it, and that they mean the same groups and the same life of the cluster. A connection that does not is closed, and otherwise ignored. When every
/// group has connected, the port is closed.</para>
/// <para><b>The end.</b> An end that is disposed sends what is queued, if that takes no longer than <see cref="GoodbyePatience"/>, and then says goodbye, which its peer's <see cref="Receive"/> reports as a <see cref="GroupLeftException"/>. A connection that closes without it failed.</para>
/// </remarks>
internal sealed class TcpGroupTransport : IGroupTransport
{
    /// <summary>The least that a secret may have.</summary>
    internal const int SecretBytes = 16;

    // A message on the connection: the length of its frame, and that again with every bit turned (int32 each), then the message's header, then the frame.
    // A length of zero is the goodbye; its header is zeros.
    private const int PrefixBytes = 8;
    private const int EnvelopeBytes = PrefixBytes + GroupMessage.Bytes;

    private const int ReadBytes = 64 * 1024;

    // What opens a connection: magic, version, the group that connects, the one it wants (int32 each), incarnation (int64), and a nonce.
    private const uint HelloMagic = 0x48584244; // "DBXH"
    private const uint Version = 1;
    private const int NonceBytes = 32;
    private const int MacBytes = 32;
    private const int HelloBytes = 24 + NonceBytes;
    private const int Backlog = 512;

    private static ReadOnlySpan<byte> ListenerProof => "dbspnet group: accepts"u8;

    private static ReadOnlySpan<byte> DialerProof => "dbspnet group: connects"u8;

    private readonly int _group;
    private readonly byte[] _secret;
    private readonly Socket _listener;
    private readonly Link?[] _links; // by group; under the lock of itself while the groups connect, and fixed after that
    private readonly Queue<(Link From, GroupMessage Message, ExchangeFrame? Frame, Exception? Failure)> _arrived = new(); // its own lock
    private bool _connecting;
    private Socket? _dialing; // under the lock of the links
    private bool _connected;
    private volatile bool _closed;
    private readonly CancellationTokenSource _ending = new(); // no timer and no handle, so nobody has to dispose it
    private int _disposed;
    private long _held;
    private long _messages;
    private long _bytes;
    private long _waits;

    /// <summary>Listens at once, at a port the system picks (<see cref="Address"/>); <see cref="Connect"/> makes the links.</summary>
    /// <param name="secret">What only the groups of this cluster know, at least <see cref="SecretBytes"/> bytes.</param>
    /// <param name="address">An address of the loopback interface; null: 127.0.0.1.</param>
    internal TcpGroupTransport(int group, int groups, long incarnation, ReadOnlySpan<byte> secret, IPAddress? address = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(groups, 1);
        ArgumentOutOfRangeException.ThrowIfNegative(group);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(group, groups);
        if (secret.Length < SecretBytes)
        {
            throw new ArgumentException($"the secret has {secret.Length} bytes; it needs at least {SecretBytes}", nameof(secret));
        }

        address ??= IPAddress.Loopback;
        RequireLoopback(address, "listen at");
        (_group, Incarnation, _secret, _links) = (group, incarnation, secret.ToArray(), new Link?[groups]);
        MostHeard = groups + 64;
        _listener = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
        try
        {
            _listener.Bind(new IPEndPoint(address, 0));
            _listener.Listen(Backlog);
            _listener.Blocking = false; // a connection can be gone between the poll and the accept, which would then wait for another
            Address = (IPEndPoint)_listener.LocalEndPoint!;
        }
        catch
        {
            _listener.Dispose();
            throw;
        }
    }

    public long Incarnation { get; }

    /// <summary>Where the other groups reach this one.</summary>
    internal IPEndPoint Address { get; }

    /// <summary>How much a link's queue may hold before a <see cref="Send"/> has to wait. A longer message goes into an empty queue.</summary>
    internal int QueueBytes { get; init; } = 4 << 20;

    /// <summary>How much may have come over a link and wait for <see cref="Receive"/>, beside the message that is being read. It is not part of the
    /// inbox's budget. A longer message waits alone.</summary>
    internal int WaitingBytes { get; init; } = 2 << 20;

    /// <summary>The longest frame, the same at both ends. A batch's frames end after about 1 MiB (<see cref="BatchCodec{TBatch}.TargetFrameBytes"/>), so only
    /// one with a row that long comes near. A sender refuses a longer one, and a reader does before it rents a buffer.</summary>
    internal int MostFrameBytes { get; init; } = 256 << 20;

    /// <summary>Tests: the size of a connection's own buffers; null: the system's.</summary>
    internal int? SocketBuffer { get; init; }

    /// <summary>Tests: instead of connecting, as a listener with a full backlog cannot be had on every system.</summary>
    internal Func<CancellationToken, Task>? Reaching { get; init; }

    /// <summary>Tests: called on a link's writer before each write, with a message or more in its hand.</summary>
    internal Action? Writing { get; init; }

    /// <summary>How long a new connection has to say who it is.</summary>
    internal TimeSpan HandshakePatience { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How many new connections are heard at once. One more ends the oldest that has yet to prove itself: whoever belongs here does that at
    /// once. All of this cluster's groups fit, so they never end each other's.</summary>
    internal int MostHeard { get; init; }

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
        foreach (var address in addresses)
        {
            RequireLoopback(address.Address, "connect to");
        }

        lock (_links)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            if (_connecting)
            {
                throw new InvalidOperationException("the group has connected already");
            }

            _connecting = true;
        }

        var limit = new Deadline(patience);
        for (var g = 0; g < _group; g++)
        {
            Dial(g, addresses[g], limit);
        }

        Accept(limit);
        _listener.Dispose();
        lock (_links)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            foreach (var link in _links)
            {
                link?.Start();
            }

            _connected = true;
        }
    }

    private static void RequireLoopback(IPAddress address, string what)
    {
        if (!IPAddress.IsLoopback(address))
        {
            throw new NotSupportedException(
                $"cannot {what} {address}: the connections between the groups of a cluster are not encrypted, so they stay on the loopback interface");
        }
    }

    // ---- connecting ----

    private readonly struct Deadline(TimeSpan patience)
    {
        private readonly long _since = Stopwatch.GetTimestamp();

        public TimeSpan Left => patience - Stopwatch.GetElapsedTime(_since) is var left && left > TimeSpan.Zero ? left : TimeSpan.Zero;

        public bool Over => Left == TimeSpan.Zero;
    }

    private void Dial(int to, IPEndPoint address, Deadline limit)
    {
        var socket = NewSocket(address.AddressFamily);
        try
        {
            lock (_links)
            {
                ObjectDisposedException.ThrowIf(_closed, this);
                _dialing = socket;
            }

            Reach(socket, address, limit);
            Span<byte> hello = stackalloc byte[HelloBytes];
            BinaryPrimitives.WriteUInt32LittleEndian(hello, HelloMagic);
            BinaryPrimitives.WriteUInt32LittleEndian(hello[4..], Version);
            BinaryPrimitives.WriteInt32LittleEndian(hello[8..], _group);
            BinaryPrimitives.WriteInt32LittleEndian(hello[12..], to);
            BinaryPrimitives.WriteInt64LittleEndian(hello[16..], Incarnation);
            RandomNumberGenerator.Fill(hello[^NonceBytes..]);
            SendAll(socket, hello);

            Span<byte> answer = stackalloc byte[NonceBytes + MacBytes];
            ReadAll(socket, answer, limit);
            var nonce = answer[..NonceBytes];
            if (!CryptographicOperations.FixedTimeEquals(answer[NonceBytes..], Proof(ListenerProof, hello, nonce)))
            {
                throw new IOException("whoever listens there does not know the cluster's secret");
            }

            SendAll(socket, Proof(DialerProof, hello, nonce));
            ObjectDisposedException.ThrowIf(!Join(to, socket), this);
        }
        catch (Exception e) when (e is SocketException or IOException)
        {
            socket.Dispose();
            throw new GroupLinkException(to, $"group {_group} could not connect to group {to} at {address}: {e.Message}", e);
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    // Refused at once if nobody listens. But if whoever listens has a full backlog, the system tries for minutes.
    private void Reach(Socket socket, IPEndPoint address, Deadline limit)
    {
        using var end = CancellationTokenSource.CreateLinkedTokenSource(_ending.Token);
        end.CancelAfter(limit.Left);
        try
        {
            (Reaching?.Invoke(end.Token) ?? socket.ConnectAsync(address, end.Token).AsTask()).GetAwaiter().GetResult();
        }
        catch (OperationCanceledException)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            throw new IOException("nobody took the connection in time");
        }
    }

    // Until every higher group has connected. Each connection is heard on a thread of its own, so one that says nothing keeps nobody out.
    private void Accept(Deadline limit)
    {
        var hearing = new List<Newcomer>(); // the oldest first
        try
        {
            while (Missing() is { Count: > 0 } missing)
            {
                ObjectDisposedException.ThrowIf(_closed, this);
                if (limit.Over)
                {
                    throw new GroupLinkException(missing[0], $"group {_group} waited for group {string.Join(", ", missing)} to connect, for as long as it may");
                }

                Socket socket;
                try
                {
                    if (!_listener.Poll(TimeSpan.FromMilliseconds(10), SelectMode.SelectRead))
                    {
                        continue; // looks again whether all have come: the last one may still be heard
                    }

                    socket = _listener.Accept();
                    socket.Blocking = true;
                }
                catch (SocketException)
                {
                    continue; // it was gone before it was accepted, or this end is disposed
                }

                hearing.RemoveAll(h => !h.Thread!.IsAlive);
                while (hearing.Count >= MostHeard)
                {
                    TurnAway(hearing[0]);
                    hearing[0].Thread!.Join();
                    hearing.RemoveAt(0);
                }

                var newcomer = new Newcomer(socket);
                newcomer.Thread = new Thread(() => Hear(newcomer)) { IsBackground = true, Name = $"DbspGroup-{_group}-hears" };
                hearing.Add(newcomer);
                newcomer.Thread.Start();
            }
        }
        finally
        {
            foreach (var newcomer in hearing)
            {
                TurnAway(newcomer); // nobody of this cluster: all of those are here
                newcomer.Thread!.Join();
            }
        }
    }

    private List<int> Missing()
    {
        lock (_links)
        {
            return [.. Enumerable.Range(_group + 1, _links.Length - _group - 1).Where(g => _links[g] is null)];
        }
    }

    // A connection that has yet to say who it is. What becomes of it is decided under the lock of the links.
    private sealed class Newcomer(Socket socket)
    {
        public Socket Socket => socket;

        public Thread? Thread { get; set; }

        public bool Joined { get; set; }

        public bool TurnedAway { get; set; }
    }

    // Unless it has joined.
    private void TurnAway(Newcomer newcomer)
    {
        lock (_links)
        {
            if (!newcomer.Joined)
            {
                newcomer.TurnedAway = true;
                Close(newcomer.Socket); // ends its thread
            }
        }
    }

    // A new connection's first words. Whatever is wrong with them, it is not this cluster's: whoever should have come is still missing.
    private void Hear(Newcomer newcomer)
    {
        var socket = newcomer.Socket;
        try
        {
            var limit = new Deadline(HandshakePatience);
            Prepare(socket);
            Span<byte> hello = stackalloc byte[HelloBytes];
            ReadAll(socket, hello, limit);
            var from = BinaryPrimitives.ReadInt32LittleEndian(hello[8..]);
            if (BinaryPrimitives.ReadUInt32LittleEndian(hello) == HelloMagic
                && BinaryPrimitives.ReadUInt32LittleEndian(hello[4..]) == Version
                && from > _group && from < _links.Length
                && BinaryPrimitives.ReadInt32LittleEndian(hello[12..]) == _group
                && BinaryPrimitives.ReadInt64LittleEndian(hello[16..]) == Incarnation)
            {
                Span<byte> answer = stackalloc byte[NonceBytes + MacBytes];
                var nonce = answer[..NonceBytes];
                RandomNumberGenerator.Fill(nonce);
                Proof(ListenerProof, hello, nonce).CopyTo(answer[NonceBytes..]);
                SendAll(socket, answer);
                Span<byte> proof = stackalloc byte[MacBytes];
                ReadAll(socket, proof, limit);
                if (CryptographicOperations.FixedTimeEquals(proof, Proof(DialerProof, hello, nonce)) && Join(from, socket, newcomer))
                {
                    return;
                }
            }
        }
        catch (Exception e) when (e is SocketException or IOException or ObjectDisposedException)
        {
        }

        socket.Dispose();
    }

    // False if there is a link to that group, or no use for one any more.
    private bool Join(int group, Socket socket, Newcomer? newcomer = null)
    {
        lock (_links)
        {
            if (_closed || _links[group] is not null || newcomer is { TurnedAway: true })
            {
                return false;
            }

            if (newcomer is not null)
            {
                newcomer.Joined = true;
            }

            _dialing = null;
            socket.ReceiveTimeout = 0;
            _links[group] = new Link(this, group, socket);
            return true;
        }
    }

    private byte[] Proof(ReadOnlySpan<byte> role, ReadOnlySpan<byte> hello, ReadOnlySpan<byte> nonce) =>
        HMACSHA256.HashData((ReadOnlySpan<byte>)_secret, [.. role, .. hello, .. nonce]);

    private Socket NewSocket(AddressFamily family)
    {
        var socket = new Socket(family, SocketType.Stream, ProtocolType.Tcp);
        Prepare(socket);
        return socket;
    }

    private void Prepare(Socket socket)
    {
        socket.NoDelay = true; // the writer puts small messages together itself
        if (SocketBuffer is { } bytes)
        {
            socket.SendBufferSize = bytes;
            socket.ReceiveBufferSize = bytes;
        }
    }

    private static void SendAll(Socket socket, ReadOnlySpan<byte> bytes)
    {
        while (bytes.Length > 0)
        {
            bytes = bytes[socket.Send(bytes)..];
        }
    }

    private static void ReadAll(Socket socket, Span<byte> to, Deadline limit)
    {
        while (to.Length > 0)
        {
            if (limit.Over)
            {
                throw new IOException("it took too long to say who it is");
            }

            socket.ReceiveTimeout = (int)Math.Clamp(limit.Left.TotalMilliseconds, 1, int.MaxValue);
            var n = socket.Receive(to);
            to = n > 0 ? to[n..] : throw new IOException("it closed the connection");
        }
    }

    // Ends whatever another thread does with it, without a reset that would overtake what was sent.
    private static void Close(Socket socket)
    {
        try
        {
            socket.Shutdown(SocketShutdown.Both);
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            // Closed by the other end, or here.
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
        Socket? dialing;
        lock (_links)
        {
            _closed = true;
            links = [.. _links];
            dialing = _dialing;
        }

        _ending.Cancel(); // a connection that is still being made
        if (dialing is not null)
        {
            Close(dialing); // ends its handshake
        }

        _listener.Dispose();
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
                    SendAll(Socket, (alone ?? together).AsSpan(0, length));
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
                            SendAll(Socket, goodbye);
                        }
                    }
                    catch (SocketException)
                    {
                        // The peer has closed: it does not need it.
                    }
                }
            }

            TcpGroupTransport.Close(Socket);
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
