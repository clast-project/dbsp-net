// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;

namespace DbspNet.Core.Circuit;

/// <summary>The end of a wait that goes over several steps.</summary>
internal readonly struct Deadline(TimeSpan patience)
{
    private readonly long _since = Stopwatch.GetTimestamp();

    public TimeSpan Left => patience - Stopwatch.GetElapsedTime(_since) is var left && left > TimeSpan.Zero ? left : TimeSpan.Zero;

    public bool Over => Left == TimeSpan.Zero;
}

/// <summary>What a connection of a cluster is for. Each kind begins with other words and proves itself with others, so nothing said on one opens another.</summary>
internal sealed class DoorKind
{
    /// <summary>Between two groups, for their messages (<see cref="TcpGroupTransport"/>).</summary>
    internal static readonly DoorKind Data = new(0x48584244, "dbspnet group: accepts"u8, "dbspnet group: connects"u8); // "DBXH"

    /// <summary>Between a group and the control side (<see cref="TcpControlServer"/>).</summary>
    internal static readonly DoorKind Control = new(0x43584244, "dbspnet control: accepts"u8, "dbspnet control: connects"u8); // "DBXC"

    private readonly byte[] _accepts;
    private readonly byte[] _connects;

    private DoorKind(uint magic, ReadOnlySpan<byte> accepts, ReadOnlySpan<byte> connects) =>
        (Magic, _accepts, _connects) = (magic, accepts.ToArray(), connects.ToArray());

    internal uint Magic { get; }

    internal ReadOnlySpan<byte> Accepts => _accepts;

    internal ReadOnlySpan<byte> Connects => _connects;
}

/// <summary>
/// Makes one process's connections to the others of its cluster, and lets nobody else in (docs/design-distributed.md, D3).
/// </summary>
/// <remarks>Any user of the machine can connect to a loopback port. So both ends show that they know the cluster's secret,
/// without sending it, and that they mean the same groups and the same life of the cluster. A connection that does not is closed, and otherwise ignored. When all have
/// connected, the port is closed. On one host only: nothing is encrypted, so it neither listens nor connects anywhere but on the loopback interface.</remarks>
internal sealed class ClusterDoor : IDisposable
{
    /// <summary>The least that a secret may have.</summary>
    internal const int SecretBytes = 16;

    /// <summary>The control side's number, where groups have theirs.</summary>
    internal const int ControlSide = -1;

    // What opens a connection: magic, version, who connects, whom it wants (int32 each), incarnation (int64), and a nonce.
    private const uint Version = 1;
    private const int NonceBytes = 32;
    private const int MacBytes = 32;
    private const int HelloBytes = 24 + NonceBytes;
    private const int Backlog = 512;

    private readonly DoorKind _kind;
    private readonly int _self;
    private readonly int[] _expected;
    private readonly long _incarnation;
    private readonly byte[] _secret;
    private readonly Socket? _listener;
    private readonly IPEndPoint? _address;
    private readonly Dictionary<int, Socket> _joined = []; // under its own lock, as the two below
    private Socket? _dialing;
    private volatile bool _closed;

    /// <param name="self">Its number: a group's, or <see cref="ControlSide"/>.</param>
    /// <param name="expected">Who will connect to it.</param>
    /// <param name="listens">At once, at a port the system picks.</param>
    /// <param name="address">Of the loopback interface; null: 127.0.0.1.</param>
    internal ClusterDoor(DoorKind kind, int self, int[] expected, long incarnation, ReadOnlySpan<byte> secret, bool listens, IPAddress? address = null)
    {
        if (secret.Length < SecretBytes)
        {
            throw new ArgumentException($"the secret has {secret.Length} bytes; it needs at least {SecretBytes}", nameof(secret));
        }

        address ??= IPAddress.Loopback;
        RequireLoopback(address, "listen at");
        (_kind, _self, _expected, _incarnation, _secret) = (kind, self, expected, incarnation, secret.ToArray());
        MostHeard = expected.Length + 65;
        if (!listens)
        {
            return;
        }

        _listener = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
        try
        {
            _listener.Bind(new IPEndPoint(address, 0));
            _listener.Listen(Backlog);
            _listener.Blocking = false; // a connection can be gone between the poll and the accept, which would then wait for another
            _address = (IPEndPoint)_listener.LocalEndPoint!;
        }
        catch
        {
            _listener.Dispose();
            throw;
        }
    }

    /// <summary>Where the others reach this one.</summary>
    internal IPEndPoint Address => _address ?? throw new InvalidOperationException("it does not listen");

    /// <summary>Tests: the size of a connection's own buffers; null: the system's.</summary>
    internal int? SocketBuffer { get; set; }

    /// <summary>Tests: whether a connection is made, as a listener with a full backlog cannot be had on every system.</summary>
    internal Func<bool>? Reached { get; set; }

    /// <summary>Tests: whether to stop waiting for those still missing, as if the patience had ended.</summary>
    internal Func<IReadOnlyList<int>, bool>? GivesUp { get; set; }

    /// <summary>How long a new connection has to say who it is.</summary>
    internal TimeSpan HandshakePatience { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>How many new connections are heard at once. One more ends the oldest that has yet to prove itself: whoever belongs here does that at
    /// once. All that are expected fit, so they never end each other's.</summary>
    internal int MostHeard { get; set; }

    /// <summary>
    /// Connect to some, and wait for those that connect to this one. The connections are the caller's. Once; when it throws, dispose this.
    /// </summary>
    /// <param name="patience">How long the others may take.</param>
    internal List<(int Member, Socket Socket)> Connect(IReadOnlyList<(int Member, IPEndPoint Address)> to, TimeSpan patience)
    {
        foreach (var (_, address) in to)
        {
            RequireLoopback(address.Address, "connect to");
        }

        var limit = new Deadline(patience);
        foreach (var (member, address) in to)
        {
            Dial(member, address, limit);
        }

        Accept(limit);
        _listener?.Dispose();
        lock (_joined)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            var all = _joined.OrderBy(j => j.Key).Select(j => (j.Key, j.Value)).ToList();
            _joined.Clear();
            return all;
        }
    }

    /// <summary>Ends whatever connects, and closes what nobody took. From any thread.</summary>
    public void Dispose()
    {
        Socket? dialing;
        lock (_joined)
        {
            _closed = true;
            dialing = _dialing;
            foreach (var socket in _joined.Values)
            {
                Close(socket);
                socket.Dispose();
            }

            _joined.Clear();
        }

        if (dialing is not null)
        {
            CloseAndWake(dialing); // ends its handshake
        }

        _listener?.Dispose();
    }

    private static string Name(int member) => member == ControlSide ? "the control side" : $"group {member}";

    private static void RequireLoopback(IPAddress address, string what)
    {
        if (!IPAddress.IsLoopback(address))
        {
            throw new NotSupportedException(
                $"cannot {what} {address}: the connections of a cluster are not encrypted, so they stay on the loopback interface");
        }
    }

    private void Dial(int to, IPEndPoint address, Deadline limit)
    {
        var socket = NewSocket(address.AddressFamily);
        try
        {
            lock (_joined)
            {
                ObjectDisposedException.ThrowIf(_closed, this);
                _dialing = socket;
            }

            Reach(socket, address, limit);
            Span<byte> hello = stackalloc byte[HelloBytes];
            BinaryPrimitives.WriteUInt32LittleEndian(hello, _kind.Magic);
            BinaryPrimitives.WriteUInt32LittleEndian(hello[4..], Version);
            BinaryPrimitives.WriteInt32LittleEndian(hello[8..], _self);
            BinaryPrimitives.WriteInt32LittleEndian(hello[12..], to);
            BinaryPrimitives.WriteInt64LittleEndian(hello[16..], _incarnation);
            RandomNumberGenerator.Fill(hello[^NonceBytes..]);
            SendAll(socket, hello);

            Span<byte> answer = stackalloc byte[NonceBytes + MacBytes];
            ReadAll(socket, answer, limit);
            var nonce = answer[..NonceBytes];
            if (!CryptographicOperations.FixedTimeEquals(answer[NonceBytes..], Proof(_kind.Accepts, hello, nonce)))
            {
                throw new IOException("whoever listens there does not know the cluster's secret");
            }

            SendAll(socket, Proof(_kind.Connects, hello, nonce));
            ObjectDisposedException.ThrowIf(!Join(to, socket), this);
        }
        catch (Exception e) when (e is SocketException or IOException)
        {
            socket.Dispose();
            throw new GroupLinkException(to, $"{Name(_self)} could not connect to {Name(to)} at {address}: {e.Message}", e);
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    // Refused at once if nobody listens. But if whoever listens has a full backlog, the system tries for minutes. Not ConnectAsync: that ends on a thread of the pool, and
    // while workers hold all of those, the listener has long given up a connection that says nothing.
    private void Reach(Socket socket, IPEndPoint address, Deadline limit)
    {
        socket.Blocking = false;
        try
        {
            socket.Connect(address);
        }
        catch (SocketException e) when (e.SocketErrorCode is SocketError.WouldBlock or SocketError.InProgress)
        {
            // Being made.
        }

        while (true)
        {
            var made = Reached?.Invoke() ?? socket.Poll(TimeSpan.FromMilliseconds(10), SelectMode.SelectWrite);
            var error = (SocketError)(int)socket.GetSocketOption(SocketOptionLevel.Socket, SocketOptionName.Error)!;
            ObjectDisposedException.ThrowIf(_closed, this); // while it was being made; before the error, which may come of that

            // Also if it is not made: macOS does not say with the poll that it was refused.
            if (error != SocketError.Success)
            {
                throw new SocketException((int)error);
            }

            if (made)
            {
                break;
            }

            if (limit.Over)
            {
                throw new IOException("nobody took the connection in time");
            }
        }

        socket.Blocking = true;
    }

    // Until everyone who is expected has connected. Each connection is heard on a thread of its own, so one that says nothing keeps nobody out.
    private void Accept(Deadline limit)
    {
        var hearing = new List<Newcomer>(); // the oldest first
        try
        {
            while (Missing() is { Count: > 0 } missing)
            {
                ObjectDisposedException.ThrowIf(_closed, this);
                if (limit.Over || GivesUp?.Invoke(missing) == true)
                {
                    throw new GroupLinkException(missing[0], $"{Name(_self)} waited for group {string.Join(", ", missing)} to connect, for as long as it may");
                }

                Socket socket;
                try
                {
                    if (!_listener!.Poll(TimeSpan.FromMilliseconds(10), SelectMode.SelectRead))
                    {
                        continue; // looks again whether all have come: the last one may still be heard
                    }

                    socket = _listener!.Accept();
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
                newcomer.Thread = new Thread(() => Hear(newcomer)) { IsBackground = true, Name = $"DbspGroup-{_self}-hears" };
                hearing.Add(newcomer);
                newcomer.Thread.Start();
            }
        }
        finally
        {
            foreach (var newcomer in hearing)
            {
                TurnAway(newcomer); // nobody of this cluster: all of those are here, or time is up
                newcomer.Thread!.Join();
            }
        }
    }

    private List<int> Missing()
    {
        lock (_joined)
        {
            return [.. _expected.Where(m => !_joined.ContainsKey(m))];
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
        lock (_joined)
        {
            if (!newcomer.Joined)
            {
                newcomer.TurnedAway = true;
                CloseAndWake(newcomer.Socket); // ends its thread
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
            if (BinaryPrimitives.ReadUInt32LittleEndian(hello) == _kind.Magic
                && BinaryPrimitives.ReadUInt32LittleEndian(hello[4..]) == Version
                && _expected.Contains(from)
                && BinaryPrimitives.ReadInt32LittleEndian(hello[12..]) == _self
                && BinaryPrimitives.ReadInt64LittleEndian(hello[16..]) == _incarnation)
            {
                Span<byte> answer = stackalloc byte[NonceBytes + MacBytes];
                var nonce = answer[..NonceBytes];
                RandomNumberGenerator.Fill(nonce);
                Proof(_kind.Accepts, hello, nonce).CopyTo(answer[NonceBytes..]);
                SendAll(socket, answer);
                Span<byte> proof = stackalloc byte[MacBytes];
                ReadAll(socket, proof, limit);
                if (CryptographicOperations.FixedTimeEquals(proof, Proof(_kind.Connects, hello, nonce)) && Join(from, socket, newcomer))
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

    // False if that group is here, or no use for one any more.
    private bool Join(int group, Socket socket, Newcomer? newcomer = null)
    {
        lock (_joined)
        {
            if (_closed || _joined.ContainsKey(group) || newcomer is { TurnedAway: true })
            {
                return false;
            }

            if (newcomer is not null)
            {
                newcomer.Joined = true;
            }

            _dialing = null;
            socket.ReceiveTimeout = 0;
            _joined.Add(group, socket);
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

    internal static void SendAll(Socket socket, ReadOnlySpan<byte> bytes)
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

    // Close, and end whatever another thread waits for in it, so that the thread can be joined. Nobody may use the socket after that.
    // Windows: a shutdown fails what begins after it, but does not wake a Receive or Send that another thread is blocked in. Disposing the socket does. After the shutdown
    // that is no reset by itself: the system still delivers what was sent. Elsewhere the shutdown is enough, and the socket stays open until its threads have ended.
    internal static void CloseAndWake(Socket socket)
    {
        Close(socket);
        if (OperatingSystem.IsWindows())
        {
            socket.Dispose();
        }
    }

    // Says that nothing more is sent or read, without a reset that would overtake what was sent. For who waits in it on another thread, see CloseAndWake.
    internal static void Close(Socket socket)
    {
        // Both, and whatever becomes of the first. macOS: once the other end has closed, the second alone does nothing, and that end never hears of it. And the first fails if this
        // end had said already that it sends no more, which says nothing of the second: only that ends a read here.
        foreach (var how in (ReadOnlySpan<SocketShutdown>)[SocketShutdown.Send, SocketShutdown.Both])
        {
            try
            {
                socket.Shutdown(how);
            }
            catch (Exception e) when (e is SocketException or ObjectDisposedException)
            {
                // Closed by the other end, or here.
            }
        }
    }
}
