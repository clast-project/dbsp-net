// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>
/// A group's side of the control plane (docs/design-distributed.md, D2): does what the control side says, and tells it what became of it. It has the thread that runs the
/// group's ticks, the driver. What else it is told, it does on the thread that brings it, and never waits: so a group can be asked, marked and stopped while its tick runs.
/// </summary>
/// <remarks>Dispose whatever speaks to it first, and the circuit after it.</remarks>
internal sealed class GroupAgent : IGroupLink, IDisposable
{
    private readonly ParallelCircuit _circuit;
    private readonly Func<TickGo, TickDone> _run;
    private readonly Thread _driver;
    private readonly Queue<TickGo> _going = new(); // its own lock, for the two below too
    private bool _busy;
    private bool _disposed;
    private IControlLink? _control;

    /// <param name="circuit">Admitted (<see cref="ParallelCircuit.Admit"/>), or about to be.</param>
    /// <param name="run">Runs a tick; null: <see cref="ParallelCircuit.RunTick"/>.</param>
    internal GroupAgent(ParallelCircuit circuit, Func<TickGo, TickDone>? run = null)
    {
        (_circuit, _run) = (circuit, run ?? (go => circuit.RunTick(go)));
        _driver = new Thread(Drive) { IsBackground = true, Name = $"DbspGroup-{circuit.Shape.Group}-driver" };
    }

    /// <summary>What failed its last tick, also if that was before the tick began; null if it did not fail.</summary>
    internal Exception? Failure { get; private set; }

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
    internal GroupHealth Health => new(_circuit.Fault, _circuit.DiskWait);

    /// <summary>Begin, with <paramref name="control"/> to answer to. Once.</summary>
    internal void Start(IControlLink control)
    {
        _control = control;
        _circuit.Aborted = control.Faulted;
        if (_circuit.Fault is { } fault)
        {
            control.Faulted(fault); // before anyone listened
        }

        _driver.Start();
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
            _control!.Report(round, _circuit.Report(tick), Health);
        }
        catch (Exception e)
        {
            _circuit.Abort(e);
        }
    }

    public void Mark(long tick, int to) => _circuit.Mark(tick, to);

    public void Abort(Exception reason) => _circuit.Abort(reason);

    /// <summary>Nobody is left to say how the tick ends, or to begin another.</summary>
    internal void ControlLost(Exception how) => _circuit.Abort(new ControlLostException(how.Message, how));

    private void Drive()
    {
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
                _control!.Done(_run(go));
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

    /// <summary>Ends the driver, after the tick it runs: abort that first.</summary>
    public void Dispose()
    {
        lock (_going)
        {
            _disposed = true;
            Monitor.PulseAll(_going);
        }

        _circuit.Aborted = null;
        if (_control is not null)
        {
            _driver.Join();
        }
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
