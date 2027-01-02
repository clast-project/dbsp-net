// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Net;
using DbspNet.Core.Circuit;

namespace DbspNet.Cluster;

/// <summary>
/// The control side of a cluster of processes (docs/design-distributed.md, D2): brings the groups to their first tick, and runs the ticks. It knows the groups by their connections alone. That they are processes is the
/// <see cref="ClusterLauncher"/>'s matter, which shares this process and can tell it that one has ended.
/// </summary>
internal sealed class ClusterCoordinator : IDisposable
{
    private readonly ClusterTimes _times;
    private readonly ClusterControl _control;
    private readonly TcpControlServer _server;
    private readonly Lock _gate = new();
    private bool _accepting = true; // under the gate

    /// <summary>Listens at once.</summary>
    internal ClusterCoordinator(int groups, long incarnation, ClusterSecret secret, ClusterTimes times)
    {
        _times = times;
        _control = new ClusterControl(groups, kinds: null, times.Control);
        _server = new TcpControlServer(groups, incarnation, secret.Reveal().Span, times.Control);
    }

    /// <summary>Where the groups connect to.</summary>
    internal IPEndPoint Address => _server.Address;

    internal Exception? Failure => _control.Failure;

    /// <summary>Threads of its connections that run, and sockets that are open (tests).</summary>
    internal int Left => _server.Left;

    /// <summary>Wait for the groups, and bring them to their first tick.</summary>
    internal void Start()
    {
        Exception? refused = null;
        try
        {
            _server.Accept(_times.Connect);
        }
        catch (GroupLinkException e)
        {
            refused = new GroupFailedException(e.Peer, new TimeoutException(string.Create(
                CultureInfo.InvariantCulture, $"its process did not connect to the control side within {_times.Connect.TotalSeconds:F0} s"), e));
        }
        catch (ObjectDisposedException e)
        {
            refused = e;
        }

        lock (_gate)
        {
            _accepting = false;
        }

        if ((_control.Failure ?? refused) is { } failure)
        {
            throw failure;
        }

        _server.Start(_control);
        _control.StartUp();
    }

    internal ClusterTick Tick(TickInput input)
    {
        var began = System.Diagnostics.Stopwatch.GetTimestamp();
        var reports = _control.Tick(input.Clock ?? long.MinValue, input.Version); // one that does not report has failed the tick
        return new(input, [.. reports.Select(r => r!)], System.Diagnostics.Stopwatch.GetElapsedTime(began).TotalSeconds);
    }

    /// <summary>A group's process has ended. From any thread.</summary>
    internal void Exited(int group, Exception how)
    {
        _control.Gone(group, how);
        EndAccepting(); // nobody need wait for the others
    }

    /// <summary>The groups are about to be stopped: what they do now is no failure. Those that still connect are refused.</summary>
    internal void Release()
    {
        _control.Dispose();
        EndAccepting();
    }

    private void EndAccepting()
    {
        lock (_gate)
        {
            if (_accepting)
            {
                _server.Dispose();
            }
        }
    }

    public void Dispose()
    {
        _control.Dispose();
        _server.Dispose();
    }
}

/// <summary>A tick that every group ran.</summary>
/// <param name="Groups">What each says of it, by group. Each has its own clock, which starts when the "go" reaches it.</param>
/// <param name="Seconds">How long it took the control side, from the "go" to the last "done". What this has beyond the last group's own times is how late the "go" and the "done" were, which the next two leave out.</param>
internal sealed record ClusterTick(TickInput Input, IReadOnlyList<TickReport> Groups, double Seconds)
{
    /// <summary>How long it took until the last group had read its input, in seconds.</summary>
    internal double Ingest => Groups.Max(g => g.Ingest);

    /// <summary>How long it took from then until the last one had run the tick. A group that had read earlier has waited in its step for the others' rows; that is no time of the step.</summary>
    internal double Step => Groups.Max(g => g.Ingest + g.Step) - Ingest;
}
