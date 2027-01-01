// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Net;
using System.Net.Sockets;
using DbspNet.Core.Circuit;
using Xunit;

namespace DbspNet.Tests.Circuit;

/// <summary>Joins the groups of a cluster in one process by <see cref="TcpGroupTransport"/>s. A pair's connection may go through a <see cref="Relay"/>, which a
/// test can hold, cut and alter.</summary>
internal sealed class TcpNetwork(int groups) : IDisposable
{
    internal static readonly byte[] Secret = [.. Enumerable.Range(0, 32).Select(i => (byte)(i * 7))];

    private readonly List<TcpGroupTransport> _all = [];
    private readonly Dictionary<(int Low, int High), Relay> _relays = [];
    private long _incarnation;
    private long _relaysOf; // the life that they join; its own and theirs are changed and read under their lock

    /// <summary>No queue has room for a second message, and the connections' own buffers are small.</summary>
    public bool Tight { get; init; }

    /// <summary>The pairs whose connection goes through a relay.</summary>
    public (int Low, int High)[] Relayed { get; init; } = [];

    /// <summary>The latest end of each group.</summary>
    public TcpGroupTransport[] Ends { get; } = new TcpGroupTransport[groups];

    public long Messages => _all.Sum(e => e.MessagesSent);

    public long Bytes => _all.Sum(e => e.BytesSent);

    public long Waits => _all.Sum(e => e.SendsThatWaited);

    public Relay Between(int low, int high) => _relays[(low, high)];

    /// <summary>Every relayed connection of a group closes without a goodbye, as when its process ends. Not those of a later life than the group's.</summary>
    public void CutAll(int group, long incarnation)
    {
        Relay[] own;
        lock (_relays)
        {
            if (incarnation != _relaysOf)
            {
                return; // they closed when the next life connected
            }

            own = [.. _relays.Where(r => r.Key.Low == group || r.Key.High == group).Select(r => r.Value)];
        }

        Array.ForEach(own, r => r.Cut()); // those of its life, whatever has connected since
    }

    public long NextIncarnation() => ++_incarnation;

    public TcpGroupTransport Listen(int group, long incarnation)
    {
        var end = Tight
            ? new TcpGroupTransport(group, groups, incarnation, Secret) { QueueBytes = 1, WaitingBytes = 1, SocketBuffer = 4096, GoodbyePatience = TimeSpan.FromMilliseconds(100) }
            : new TcpGroupTransport(group, groups, incarnation, Secret);
        _all.Add(end);
        return Ends[group] = end;
    }

    /// <summary>Puts the relays of this life in place, before any group connects.</summary>
    public void Prepare()
    {
        Relay[] earlier;
        lock (_relays)
        {
            earlier = [.. _relays.Values];
            _relays.Clear();
            _relaysOf = Ends[0].Incarnation;
            foreach (var pair in Relayed)
            {
                _relays.Add(pair, new Relay(Ends[pair.Low].Address));
            }
        }

        Array.ForEach(earlier, r => r.Dispose()); // not under the lock: it waits for threads that may call CutAll

    }

    /// <summary>Joins one group to the others, which are at it too. To <paramref name="addresses"/>, but where a relay stands between.</summary>
    public void Connect(int group, IReadOnlyList<IPEndPoint?> addresses, TimeSpan patience) => Ends[group].Connect(
        [.. addresses.Select((a, to) => _relays.TryGetValue((to, group), out var relay) ? relay.Address : a!)], patience);

    /// <summary>Joins the latest end of every group.</summary>
    public void Connect()
    {
        Prepare();
        var failures = new Exception?[groups];
        var threads = Enumerable.Range(0, groups).Select(g => new Thread(() => failures[g] = Record.Exception(() => Connect(g, [.. Ends.Select(e => e.Address)], HangGuard.Timeout)))).ToList();
        threads.ForEach(t => t.Start());
        threads.ForEach(t => t.Join());
        if (failures.FirstOrDefault(f => f is not null) is { } failure)
        {
            throw new InvalidOperationException("the groups did not connect: " + failure.Message, failure);
        }
    }

    /// <summary>No end holds a buffer. A marker, or a copy the writer has in hand, may take a moment.</summary>
    public void AssertNothingHeld() =>
        Assert.True(SpinWait.SpinUntil(() => _all.All(e => e.Held == 0), HangGuard.Timeout), $"held: {string.Join(", ", _all.Select(e => e.Held))}");

    public void Dispose()
    {
        _all.ForEach(e => e.Dispose());
        foreach (var relay in _relays.Values)
        {
            relay.Dispose();
        }

        Assert.All(_all, e => Assert.Equal((0L, 0), (e.Held, e.Threads)));
    }

    /// <summary>Stands between the group that connects and the one that listens at <paramref name="target"/>, and passes on what each says.</summary>
    internal sealed class Relay : IDisposable
    {
        private readonly Socket _listener = new(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        private readonly Socket _low = new(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        private readonly ManualResetEventSlim[] _open = [new(true), new(true)];
        private readonly Thread _accepts;
        private readonly List<Thread> _pumps = [];
        private Socket? _high;
        private volatile Alteration? _alter;

        public Relay(IPEndPoint target)
        {
            _listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            _listener.Listen();
            Address = (IPEndPoint)_listener.LocalEndPoint!;
            _accepts = new Thread(() =>
            {
                try
                {
                    var high = _listener.Accept();
                    _low.Connect(target);
                    high.NoDelay = _low.NoDelay = true;
                    lock (_pumps)
                    {
                        _high = high;
                        _pumps.Add(new Thread(() => Pump(high, _low, toLow: true)) { IsBackground = true });
                        _pumps.Add(new Thread(() => Pump(_low, high, toLow: false)) { IsBackground = true });
                        _pumps.ForEach(p => p.Start());
                    }
                }
                catch (Exception e) when (e is SocketException or ObjectDisposedException)
                {
                }
            }) { IsBackground = true };
            _accepts.Start();
        }

        public IPEndPoint Address { get; }

        /// <summary>May change what passes, given whether it goes to the lower group, how many bytes went that way since this was set, and the next ones, of
        /// which there may be only one. Returns how many of those to pass on. Less than all: the connection then closes.</summary>
        public Func<bool, long, Memory<byte>, int>? Alter
        {
            get => _alter?.What;
            set => _alter = value is null ? null : new Alteration(value);
        }

        private sealed class Alteration(Func<bool, long, Memory<byte>, int> what)
        {
            private readonly long[] _passed = new long[2];

            public Func<bool, long, Memory<byte>, int> What => what;

            public int Of(bool toLow, Memory<byte> bytes)
            {
                ref var passed = ref _passed[toLow ? 0 : 1]; // each direction has a thread of its own
                var pass = Math.Clamp(what(toLow, passed, bytes), 0, bytes.Length);
                passed += bytes.Length;
                return pass;
            }
        }

        /// <summary>For <see cref="Alter"/>: closes after so many bytes.</summary>
        public static Func<bool, long, Memory<byte>, int> CutAfter(long most) =>
            (_, passed, bytes) => (int)Math.Clamp(most - passed, 0, bytes.Length);

        /// <summary>For <see cref="Alter"/>: changes one byte.</summary>
        public static Func<bool, long, Memory<byte>, int> Damage(long at, byte with) => (_, passed, bytes) =>
        {
            if (at >= passed && at < passed + bytes.Length)
            {
                bytes.Span[(int)(at - passed)] ^= with;
            }

            return bytes.Length;
        };

        /// <summary>From now on nothing more is read in that direction, so that the sender's connection fills.</summary>
        public void Hold(bool toLow) => _open[toLow ? 0 : 1].Reset();

        public void Release(bool toLow) => _open[toLow ? 0 : 1].Set();

        /// <summary>Both groups see their connection close; with <paramref name="reset"/>, as if the other's machine had forgotten it.</summary>
        public void Cut(bool reset = false)
        {
            lock (_pumps)
            {
                foreach (var socket in (Socket?[])[_low, _high])
                {
                    if (socket is null)
                    {
                        continue;
                    }

                    if (reset)
                    {
                        socket.LingerState = new LingerOption(true, 0);
                        socket.Close();
                    }
                    else
                    {
                        Shut(socket);
                    }
                }
            }
        }

        private static void Shut(Socket socket)
        {
            try
            {
                socket.Shutdown(SocketShutdown.Both);
            }
            catch (Exception e) when (e is SocketException or ObjectDisposedException)
            {
            }
        }

        private void Pump(Socket from, Socket to, bool toLow)
        {
            var buffer = new byte[64 * 1024];
            try
            {
                while (true)
                {
                    _open[toLow ? 0 : 1].Wait();
                    var n = from.Receive(buffer);
                    _open[toLow ? 0 : 1].Wait(); // held while it waited: that is held too
                    var pass = n == 0 ? 0 : _alter?.Of(toLow, buffer.AsMemory(0, n)) ?? n;
                    for (var sent = 0; sent < pass;)
                    {
                        sent += to.Send(buffer.AsSpan(sent, pass - sent));
                    }

                    if (n == 0)
                    {
                        to.Shutdown(SocketShutdown.Send);
                        return;
                    }

                    if (pass < n)
                    {
                        Cut();
                        return;
                    }
                }
            }
            catch (Exception e) when (e is SocketException or ObjectDisposedException)
            {
                Shut(from);
                Shut(to);
            }
        }

        public void Dispose()
        {
            _listener.Dispose();
            _accepts.Join();
            ClusterDoor.CloseAndWake(_low); // the groups' own ends may still be open, and silent
            if (_high is not null)
            {
                ClusterDoor.CloseAndWake(_high);
            }

            Array.ForEach(_open, o => o.Set());
            _pumps.ForEach(p => p.Join());
            _low.Dispose();
            _high?.Dispose();
            Array.ForEach(_open, o => o.Dispose());
        }
    }
}
