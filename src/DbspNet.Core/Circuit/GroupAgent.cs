// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Net;

namespace DbspNet.Core.Circuit;

/// <summary>What a group does before its first tick, each when the control side says so (docs/design-distributed.md, D13). On the group's driver.</summary>
internal sealed record GroupStart
{
    internal required int Group { get; init; }

    /// <summary>What this process is (<see cref="ClusterBuild.Facts"/>). Asked before it compiles and again after, when more is loaded: that must be the same.</summary>
    internal required Func<IReadOnlyList<PlanFact>> Build { get; init; }

    /// <summary>Compiles the program for this group. The circuit is the caller's to dispose, also when the start fails after this.</summary>
    internal required Func<ParallelCircuit> Compile { get; init; }

    /// <summary>Where the group listens for the others, once it has compiled; null: they do not come by address.</summary>
    internal Func<IPEndPoint?>? Address { get; init; }

    /// <summary>Connects to the others.</summary>
    internal Action<IReadOnlyList<IPEndPoint?>>? Connect { get; init; }

    /// <summary>Ends <see cref="Connect"/>. On a thread of its own, at most once, and only when it failed or is no longer wanted.</summary>
    internal Action? GiveUp { get; init; }
}

/// <summary>
/// A group's side of the control plane (docs/design-distributed.md, D2): does what the control side says, and tells it what became of it. It has the thread that runs the
/// group's ticks, the driver. What else it is told, it does on the thread that brings it, and never waits: so a group can be asked, marked and stopped while its tick runs.
/// </summary>
/// <remarks>Dispose whatever speaks to it first, and the circuit after it.</remarks>
internal sealed class GroupAgent : IGroupLink, IDisposable
{
    private readonly GroupStart? _start;
    private readonly Func<ParallelCircuit, TickGo, TickDone> _run;
    private readonly Thread _driver;
    private readonly Queue<TickGo> _going = new(); // its own lock, for the two below too
    private volatile ParallelCircuit? _circuit; // null until it has compiled; set under the lock
    private bool _busy;
    private bool _disposed;
    private bool _compile; // told to
    private GroupIntroduction? _introduction;
    private volatile Exception? _stopped; // why it is not to start, or did not
    private bool _connecting;
    private Thread? _givesUp;
    private IControlLink? _control;

    /// <param name="circuit">Admitted (<see cref="ParallelCircuit.Admit"/>), or about to be.</param>
    /// <param name="run">Runs a tick; null: <see cref="ParallelCircuit.RunTick"/>.</param>
    internal GroupAgent(ParallelCircuit circuit, Func<TickGo, TickDone>? run = null)
    {
        (_circuit, _run) = (circuit, run is null ? static (c, go) => c.RunTick(go) : (_, go) => run(go));
        _driver = new Thread(Drive) { IsBackground = true, Name = $"DbspGroup-{circuit.Shape.Group}-driver" };
    }

    /// <summary>A group that has yet to compile.</summary>
    /// <param name="run">Runs a tick; null: <see cref="ParallelCircuit.RunTick"/>.</param>
    internal GroupAgent(GroupStart start, Func<ParallelCircuit, TickGo, TickDone>? run = null)
    {
        (_start, _run) = (start, run ?? (static (c, go) => c.RunTick(go)));
        _driver = new Thread(Drive) { IsBackground = true, Name = $"DbspGroup-{start.Group}-driver" };
    }

    /// <summary>What failed its last tick, also if that was before the tick began; null if it did not fail.</summary>
    internal Exception? Failure { get; private set; }

    /// <summary>What <see cref="GroupStart.GiveUp"/> threw, if it did. To be read once the agent is disposed.</summary>
    internal Exception? CleanupFailure { get; private set; }

    /// <summary>Told whenever the group is stopped from outside, and why: by the control side, which has judged by then who failed, or because that is gone. On the thread that brings it, which must not wait.</summary>
    internal Action<Exception>? Told { get; init; }

    /// <summary>Whether it runs a tick, or is about to.</summary>
    internal bool Busy
    {
        get
        {
            lock (_going)
            {
                return _busy || _going.Count > 0;
            }
        }
    }

    /// <summary>How the group is now. From any thread; waits for no worker, no link and no disk.</summary>
    internal GroupHealth Health => _circuit is { } c ? new(c.Fault ?? _stopped, c.DiskWait) : new(_stopped, null);

    /// <summary>Begin, with <paramref name="control"/> to answer to. Once.</summary>
    internal void Start(IControlLink control)
    {
        _control = control;
        if (_circuit is { } circuit)
        {
            Listen(circuit, control);
        }

        _driver.Start();
    }

    private static void Listen(ParallelCircuit circuit, IControlLink control)
    {
        circuit.Aborted = control.Faulted;
        if (circuit.Fault is { } fault)
        {
            control.Faulted(fault); // before anyone listened
        }
    }

    public void Compile()
    {
        lock (_going)
        {
            _compile = true;
            Monitor.PulseAll(_going);
        }
    }

    public void Join(GroupIntroduction introduction)
    {
        lock (_going)
        {
            _introduction = introduction;
            Monitor.PulseAll(_going);
        }
    }

    // To where it can run ticks. False if it did not come so far.
    private bool Begin(GroupStart start)
    {
        try
        {
            var build = start.Build();
            _control!.Built(new PlanSignature(start.Group, build));
            Await(() => _compile);
            var circuit = start.Compile();
            Exception? stopped;
            lock (_going)
            {
                _circuit = circuit; // from now on a failure goes to it
                stopped = _stopped; // and one that came before goes here
            }

            if (stopped is not null)
            {
                circuit.Abort(stopped);
                throw new OperationCanceledException("the group is not to start", stopped);
            }

            if (circuit.Shape.Group != start.Group)
            {
                throw new PlanDisagreementException($"group {start.Group} compiled the program for group {circuit.Shape.Group}"); // no fact that is compared says whose it is
            }

            if (start.Build() is var now && !now.SequenceEqual(build))
            {
                var changed = now.Except(build).Concat(build.Except(now)).First();
                throw new PlanDisagreementException($"what group {start.Group}'s process is changed while it compiled: {changed.Section} {changed.Item}");
            }

            Listen(circuit, _control);
            _control.Planned(circuit.Signature(), start.Address?.Invoke());
            Await(() => _introduction is not null);
            var (agreed, addresses) = _introduction!;
            circuit.RequireAgreed(agreed, addresses.Count); // before anything goes to another group
            lock (_going)
            {
                ThrowIfStopped();
                _connecting = true;
            }

            try
            {
                start.Connect?.Invoke(addresses);
            }
            finally
            {
                lock (_going)
                {
                    _connecting = false;
                }
            }

            circuit.Admit(agreed, addresses.Count);
            lock (_going)
            {
                ThrowIfStopped();
                _busy = false; // before it says so: a tick may come at once
            }

            _control.Ready();
            return true;
        }
        catch (Exception e)
        {
            lock (_going)
            {
                Failure = _stopped ??= e; // what ended the wait or the connecting, if something did
                _busy = false;
                Monitor.PulseAll(_going);
                if (_disposed)
                {
                    return false;
                }
            }

            _control!.Failed(Failure);
            return false;
        }
    }

    private void Await(Func<bool> come)
    {
        lock (_going)
        {
            while (!come())
            {
                ThrowIfStopped();
                Monitor.Wait(_going);
            }

            ThrowIfStopped();
        }
    }

    private void ThrowIfStopped()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_stopped is { } reason)
        {
            throw new OperationCanceledException("the group is not to start", reason);
        }
    }

    public void Go(in TickGo go)
    {
        lock (_going)
        {
            _going.Enqueue(go);
            Monitor.PulseAll(_going);
        }
    }

    public void Ask(long tick, long round)
    {
        try
        {
            _control!.Report(round, Compiled.Report(tick), Health);
        }
        catch (Exception e)
        {
            Abort(e);
        }
    }

    public void Mark(long tick, int to) => Compiled.Mark(tick, to);

    private ParallelCircuit Compiled => _circuit ?? throw new InvalidOperationException("the group has not compiled its program yet");

    public void Abort(Exception reason)
    {
        ParallelCircuit? circuit;
        lock (_going)
        {
            circuit = _circuit;
            _stopped ??= reason; // also if there is a circuit: it may wait to be told to connect
            Monitor.PulseAll(_going);
            StopConnecting();
        }

        circuit?.Abort(reason);
        Told?.Invoke(reason);
    }

    // Under the lock.
    private void StopConnecting()
    {
        if (_connecting && _givesUp is null && _start!.GiveUp is { } giveUp)
        {
            _givesUp = new Thread(() =>
            {
                try
                {
                    giveUp();
                }
                catch (Exception e)
                {
                    CleanupFailure = e; // out of a thread it would end the process; and it is not why the group failed
                }
            })
            {
                IsBackground = true,
                Name = $"DbspGroup-{_start.Group}-gives-up",
            };
            _givesUp.Start(); // it may take a while, and whoever brings an abort may not wait
        }
    }

    /// <summary>Nobody is left to say how the tick ends, or to begin another.</summary>
    internal void ControlLost(Exception how) => Abort(new ControlLostException(how.Message, how));

    private void Drive()
    {
        if (_start is not null)
        {
            lock (_going)
            {
                _busy = true;
            }

            if (!Begin(_start))
            {
                return; // nobody tells it to run a tick
            }
        }

        while (true)
        {
            TickGo go;
            lock (_going)
            {
                _busy = false;
                Monitor.PulseAll(_going);
                while (_going.Count == 0 && !_disposed)
                {
                    Monitor.Wait(_going);
                }

                if (_disposed)
                {
                    return;
                }

                go = _going.Dequeue();
                _busy = true;
                Failure = null;
            }

            try
            {
                _control!.Done(_run(_circuit!, go));
            }
            catch (Exception e)
            {
                Failure = e is DbspPoisonedException { InnerException: { } before } ? before : e; // it had failed before it ran the tick
                _control!.Failed(Failure);
            }
        }
    }

    /// <summary>Wait until it runs no tick; false if it still does.</summary>
    internal bool Stopped(TimeSpan patience)
    {
        var limit = new Deadline(patience);
        lock (_going)
        {
            while ((_busy || _going.Count > 0) && !limit.Over)
            {
                Monitor.Wait(_going, limit.Left);
            }

            return !_busy && _going.Count == 0;
        }
    }

    private void NoLongerListen()
    {
        if (_circuit is { } circuit)
        {
            circuit.Aborted = null;
        }
    }

    /// <summary>Ends the driver, after the tick it runs: abort that first. A group that compiles is waited for; one that connects gives up.</summary>
    public void Dispose()
    {
        lock (_going)
        {
            _disposed = true;
            Monitor.PulseAll(_going);
            StopConnecting();
        }

        NoLongerListen();
        if (_control is not null)
        {
            _driver.Join();
        }

        NoLongerListen(); // it may have compiled since
        _givesUp?.Join();
    }
}

/// <summary>Joins a group and the control side in one process, by direct calls. There is nothing to be silent on, so there are no heartbeats: how the group is comes with its reports.</summary>
/// <remarks>So nobody looks at the time between two ticks either. If only one end says that a link broke, the next tick fails with that, and the groups hear of it then. Over connections a heartbeat finds out.</remarks>
internal sealed class DirectControl(ClusterControl control, GroupAgent agent, int group) : IGroupLink, IControlLink
{
    private volatile bool _cut;

    /// <summary>As if the group's process had ended: neither hears of the other again. Only for a simulation.</summary>
    internal void Cut(Exception how)
    {
        _cut = true;
        control.Gone(group, how);
    }

    public void Compile()
    {
        if (!_cut)
        {
            agent.Compile();
        }
    }

    public void Join(GroupIntroduction introduction)
    {
        if (!_cut)
        {
            agent.Join(introduction);
        }
    }

    public void Go(in TickGo go)
    {
        if (!_cut)
        {
            agent.Go(go);
        }
    }

    public void Ask(long tick, long round)
    {
        if (!_cut)
        {
            agent.Ask(tick, round);
        }
    }

    public void Mark(long tick, int to)
    {
        if (!_cut)
        {
            agent.Mark(tick, to);
        }
    }

    public void Abort(Exception reason)
    {
        if (!_cut)
        {
            agent.Abort(reason);
        }
    }

    public void Built(PlanSignature build)
    {
        if (!_cut)
        {
            control.Built(group, build);
        }
    }

    public void Planned(PlanSignature plan, IPEndPoint? address)
    {
        if (!_cut)
        {
            control.Planned(group, plan, address);
        }
    }

    public void Ready()
    {
        if (!_cut)
        {
            control.Ready(group);
        }
    }

    public void Done(in TickDone done)
    {
        if (!_cut)
        {
            control.Done(group, done);
        }
    }

    public void Failed(Exception failure)
    {
        if (!_cut)
        {
            control.Failed(group, failure);
        }
    }

    public void Faulted(Exception failure)
    {
        if (!_cut)
        {
            control.Faulted(group, failure);
        }
    }

    public void Report(long round, GroupReport report, in GroupHealth health)
    {
        if (!_cut)
        {
            control.Report(group, round, report, health);
        }
    }
}
