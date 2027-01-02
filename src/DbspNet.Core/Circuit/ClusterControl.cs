// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Net;

namespace DbspNet.Core.Circuit;

// The control side of a cluster (docs/design-distributed.md, D2 and D10): what it says to a group, what a group says to it, and how long either
// waits. Who hosts it, a launcher or one of the groups, is open.

/// <summary>How long the control side and the groups wait for each other.</summary>
internal sealed record ControlTimes
{
    internal static readonly ControlTimes Shipped = new();

    /// <summary>How often each end of a control connection says that it is there.</summary>
    internal TimeSpan Beat { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>For how long nothing may be heard before the other end has failed.</summary>
    internal TimeSpan Silence { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>For how long a disk call may run before its group has failed.</summary>
    internal TimeSpan Disk { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>How long a group that is suspected of having broken a link has to speak for itself.</summary>
    internal TimeSpan Word { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>How long a failed tick waits for the groups to stop, before it says that it failed.</summary>
    internal TimeSpan Stop { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How long a group may take to say what it is, once it is connected.</summary>
    internal TimeSpan Build { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How long it may take to compile its program.</summary>
    internal TimeSpan Compile { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>How long a group waits for the others to connect to it,</summary>
    internal TimeSpan Links { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>and how long the control side waits for a group to be ready after that: longer, so that it hears which connection was not made.</summary>
    internal TimeSpan Ready { get; init; } = TimeSpan.FromSeconds(40);

    /// <summary>Tests: the clock that silence and waits are measured by (<see cref="AwakeClock"/>); null: the system's.</summary>
    internal Func<long>? Now { get; init; }

    /// <summary>Whoever measures looks once a beat. What is much longer was a standstill of its own.</summary>
    internal TimeSpan MostPerLook => Beat * 2;
}

/// <summary>How a group is, beside its tick.</summary>
/// <param name="Fault">What failed it, if something did: also between ticks, or when it is done with one.</param>
/// <param name="Disk">Its oldest disk call that has not returned.</param>
internal readonly record struct GroupHealth(Exception? Fault, DiskWait? Disk);

/// <summary>What the groups agreed on, and how they reach each other.</summary>
/// <param name="Agreed">The <see cref="PlanSignature.Digest"/> of what every group compiled.</param>
/// <param name="Addresses">Where each group listens for the others, by group; null if that is not by address.</param>
internal sealed record GroupIntroduction(string Agreed, IReadOnlyList<IPEndPoint?> Addresses);

/// <summary>What a group has done before its first tick, in this order.</summary>
internal enum StartStep
{
    /// <summary>It said what its process is (<see cref="ClusterBuild"/>).</summary>
    Built,

    /// <summary>It compiled, and said what.</summary>
    Planned,

    /// <summary>It is connected to the others, and can run a tick.</summary>
    Ready,
}

/// <summary>What the control side says to one group. From any thread, and never waits.</summary>
internal interface IGroupLink
{
    /// <summary>The processes are alike: compile. It answers with its plan.</summary>
    void Compile();

    /// <summary>The plans are the same: connect to the others. It answers that it is ready.</summary>
    void Join(GroupIntroduction introduction);

    /// <summary>Run a tick. It answers with done or failed.</summary>
    void Go(in TickGo go);

    /// <summary>Say where you are in the tick. It answers with a report.</summary>
    void Ask(long tick, long round);

    /// <summary>Send another group a marker, on the link between the two.</summary>
    void Mark(long tick, int to);

    /// <summary>The cluster failed: stop.</summary>
    void Abort(Exception reason);
}

/// <summary>What a group says to the control side. From any thread, and never waits.</summary>
internal interface IControlLink
{
    /// <summary>What its process is.</summary>
    void Built(PlanSignature build);

    /// <summary>What it compiled, and where it listens for the others.</summary>
    void Planned(PlanSignature plan, IPEndPoint? address);

    /// <summary>It can run ticks.</summary>
    void Ready();

    /// <summary>It ran the tick.</summary>
    /// <param name="done">Its partials are read before this returns, or before the next tick (<see cref="TickDone"/>).</param>
    void Done(in TickDone done);

    /// <summary>It stopped in the middle of the tick it was told to run.</summary>
    void Failed(Exception failure);

    /// <summary>It failed, whether or not it runs a tick. If it does, a <see cref="Failed"/> follows.</summary>
    void Faulted(Exception failure);

    void Report(long round, GroupReport report, in GroupHealth health);
}

/// <summary>A cluster failed because of one of its groups, or of the connection between two.</summary>
internal sealed class GroupFailedException : Exception
{
    /// <param name="failure">What the group said, or what was seen of it.</param>
    internal GroupFailedException(int group, Exception failure)
        : this(group, peer: null, $"group {group} of the cluster failed: {failure.Message}", failure)
    {
    }

    /// <param name="link">What <paramref name="group"/> said of its connection to another, of which neither gave a better reason.</param>
    internal GroupFailedException(int group, GroupLinkException link)
        : this(group, link.Peer, $"the connection between groups {group} and {link.Peer} of the cluster broke, and neither of them failed otherwise: {link.Message}", link)
    {
    }

    internal GroupFailedException(int group, int? peer, string message, Exception? inner = null)
        : base(message, inner) => (Group, Peer) = (group, peer);

    public int Group { get; }

    /// <summary>The group at the other end, if it was their connection.</summary>
    public int? Peer { get; }
}

/// <summary>A group has no control side any more: it closed the connection, or has been silent for too long.</summary>
internal sealed class ControlLostException(string message, Exception? inner = null) : Exception("the control side of the cluster is gone: " + message, inner);

/// <summary>A failure in another process, which came as words.</summary>
internal sealed class RemoteFailureException(string type, string message) : Exception(message)
{
    /// <summary>The type of the exception there.</summary>
    public string Type => type;
}

/// <summary>
/// Runs the ticks of a cluster: tells every group to go, waits until all are done, and combines the step boundary (docs/design-distributed.md, D2, D8 and D10). If a group
/// fails, it stops the others and says which it was.
/// </summary>
/// <remarks>
/// <para><b>Before the first tick</b> (<see cref="StartUp"/>) it compares what the processes are, then lets them compile, compares the plans, and only then tells them where the
/// others are. Whoever fails meanwhile, ends, or takes too long is named as in a tick.</para>
/// <para><b>What is said to it</b> comes on any thread, and is judged at once, also between two ticks. It does not know how it comes: by direct calls, or over a
/// connection (<see cref="TcpControlServer"/>).</para>
/// <para><b>Whom it blames.</b> The first group that gives a reason of its own, whose process ended, that has been silent for too long, or whose disk does not answer. A group that
/// only says that its link to another broke (<see cref="GroupLinkException"/>) does not know which of the two it was. So it waits for that other one's word, for at most
/// <see cref="ControlTimes.Word"/>; if that blames a third, it waits as long for that one. If the last of such a chain says nothing, or
/// blames one before it, the link to it is blamed.</para>
/// <para><b>What it does not judge.</b> A group that is slow. A tick in which nothing can move any more is <see cref="ClusterWatch"/>'s, by the reports it asks for.</para>
/// </remarks>
internal sealed class ClusterControl : IDisposable
{
    private readonly object _gate = new(); // for all below; no group is spoken to under it
    private readonly Member[] _members;
    private BoundaryCombiner? _combiner; // null until the groups have agreed
    private StartStep? _awaited; // what the groups are to say next, before the first tick
    private TimeSpan? _opened; // since when; null before the start
    private readonly ControlTimes _times;
    private readonly AwakeClock _awake;
    private IReadOnlyList<IGroupLink> _links = [];
    private long _tick;
    private bool _named; // whether it named its input
    private long _round;
    private bool _asked; // and not all have answered
    private int? _suspicion; // the first group that only says that a link of its broke
    private Exception? _failure;
    private bool _abort; // the groups have yet to hear of it
    private bool _telling; // somebody is at it
    private bool _told;
    private bool _disposed;

    private sealed class Member
    {
        public bool Busy { get; set; } // told to go, and has not stopped

        public GroupLinkException? Suspects { get; set; }

        public TimeSpan Since { get; set; } // when it said so

        public TickDone Done { get; set; }

        public StartStep? Said { get; set; } // its last step before the first tick

        public StartStep Told { get; set; } // the last it may say: one that is ahead of its turn has not done what it says

        public PlanSignature? Signature { get; set; } // what it said of its process, then of its plan

        public IPEndPoint? Address { get; set; }

        public GroupReport? Report { get; set; }
    }

    /// <param name="kinds">The step-boundary collectives, which every group has the same, if the groups can run ticks already. Null: <see cref="StartUp"/> comes first.</param>
    internal ClusterControl(int groups, CollectiveKind[]? kinds = null, ControlTimes? times = null)
    {
        _members = [.. Enumerable.Range(0, groups).Select(_ => new Member { Busy = kinds is null })];
        (_combiner, _awaited) = kinds is null ? (null, StartStep.Built) : (new BoundaryCombiner(kinds, groups), (StartStep?)null);
        _times = times ?? ControlTimes.Shipped;
        _awake = new AwakeClock(_times.MostPerLook, _times.Now);
    }

    /// <summary>How long a tick may take before every group is asked where it is, and again after each answer. It decides how soon a hang is noticed, and nothing else.</summary>
    internal TimeSpan Poll { get; set; } = TimeSpan.FromMilliseconds(20);

    /// <summary>Tests: sees each round of reports, and what followed from it.</summary>
    internal Action<IReadOnlyList<GroupReport>, ClusterFinding>? Asked { get; set; }

    /// <summary>Tests: called each time a tick has taken another <see cref="Poll"/>; what it returns fails the tick.</summary>
    internal Func<Exception?>? Polled { get; set; }

    /// <summary>What the cluster failed with; null while it has not. It never runs another tick.</summary>
    internal Exception? Failure
    {
        get
        {
            lock (_gate)
            {
                return _failure;
            }
        }
    }

    /// <summary>The groups that were told to run a tick, and have not said that they stopped.</summary>
    internal int[] Running
    {
        get
        {
            lock (_gate)
            {
                return [.. Enumerable.Range(0, _members.Length).Where(g => _members[g].Busy)];
            }
        }
    }

    /// <summary>Who to speak to, by group. Once, before the first tick.</summary>
    internal void Attach(IReadOnlyList<IGroupLink> links)
    {
        ArgumentOutOfRangeException.ThrowIfNotEqual(links.Count, _members.Length);
        lock (_gate)
        {
            _links = links;
        }

        Tell(); // one may have failed already
    }

    /// <summary>
    /// Bring the groups to where they can run ticks: compare what their processes are, have them compile, compare their plans, and have them connect to each other, in this order. If that cannot be, every group is told
    /// to stop, and it throws what the cluster failed with, as <see cref="Tick"/> does. Once, after <see cref="Attach"/>, on the thread that calls that.
    /// </summary>
    internal void StartUp()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_awaited != StartStep.Built || _told)
            {
                throw new InvalidOperationException("the cluster has started already");
            }

            _opened = _awake.Look();
        }

        try
        {
            if (Meet(StartStep.Built))
            {
                TellAll(StartStep.Planned, link => link.Compile());
                if (Meet(StartStep.Planned))
                {
                    var introduction = new GroupIntroduction(_members[0].Signature!.Digest(), [.. _members.Select(m => m.Address)]);
                    TellAll(StartStep.Ready, link => link.Join(introduction));
                    Meet(StartStep.Ready);
                }
            }
        }
        catch (Exception e)
        {
            lock (_gate)
            {
                Fail(e);
            }
        }

        Stopped();
    }

    // Each group is told to go on to this step, and may say from then on that it has.
    private void TellAll(StartStep step, Action<IGroupLink> say)
    {
        for (var g = 0; g < _links.Count; g++)
        {
            lock (_gate)
            {
                _members[g].Told = step;
            }

            say(_links[g]);
        }
    }

    // Under the gate: whether the step's time is over and a group is missing, which then is the failure. While a link is suspected, that is judged first.
    private bool Late()
    {
        var missing = Array.FindIndex(_members, m => m.Said != _awaited);
        if (_awaited is not { } step || _opened is not { } opened || _suspicion is not null || missing < 0)
        {
            return false;
        }

        var (limit, late) = step switch
        {
            StartStep.Built => (_times.Build, "has not said what it is"),
            StartStep.Planned => (_times.Compile, "has not compiled its program"),
            _ => (_times.Ready, "has not connected to the others"),
        };
        if (_awake.Look() - opened < limit)
        {
            return false;
        }

        Fail(new GroupFailedException(missing, new TimeoutException(string.Create(CultureInfo.InvariantCulture, $"it {late} within {limit.TotalSeconds:F0} s"))));
        return true;
    }

    // Wait until every group has come so far, and compare what they said. False if the cluster has failed, or is no longer wanted.
    private bool Meet(StartStep step)
    {
        lock (_gate)
        {
            while (true)
            {
                if (_disposed || Judge() || Late())
                {
                    return false;
                }

                if (_suspicion is null && Array.TrueForAll(_members, m => m.Said == step))
                {
                    break;
                }

                Monitor.Wait(_gate, Pause(Poll));
            }

            if (step != StartStep.Ready && PlanSignature.Difference([.. _members.Select(m => m.Signature!)]) is { } difference)
            {
                Fail(step == StartStep.Built ? new PlanDisagreementException("are not alike", difference) : new PlanDisagreementException(difference));
                return false;
            }

            if (step == StartStep.Planned)
            {
                _combiner = new BoundaryCombiner(_members[0].Signature!.Kinds, _members.Length);
            }

            _awaited = step == StartStep.Ready ? null : step + 1; // before anyone is told to go on, and can answer
            _opened = _awake.Look();
            return true;
        }
    }

    /// <summary>
    /// One tick of every group. When it cannot be, every group is told to stop, and it throws what the cluster failed with, once each has stopped or <see cref="ControlTimes.Stop"/> is over. A
    /// later call throws <see cref="DbspPoisonedException"/>. One thread calls it.
    /// </summary>
    /// <param name="input">See <see cref="TickGo.Input"/>.</param>
    /// <returns>What each group says of it, by group; null for one that does not.</returns>
    internal IReadOnlyList<TickReport?> Tick(long clock, string? input = null)
    {
        TickGo go;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_told)
            {
                throw DbspPoisonedException.After("The cluster", _failure!);
            }

            if (_awaited is not null)
            {
                throw new InvalidOperationException("the cluster has not started up");
            }

            // A link that broke since the last tick: the next one has failed, and what remains is why.
            while (_suspicion is not null && !Judge())
            {
                Monitor.Wait(_gate, Pause(Poll));
                ObjectDisposedException.ThrowIf(_disposed, this);
            }

            if (_failure is null)
            {
                go = new TickGo(++_tick, clock, _combiner!.Last, input);
                _named = input is not null;
                _asked = false; // what is still to come of a round of the last tick says nothing of this one
                Array.ForEach(_members, m => m.Busy = true);
            }
            else
            {
                go = default;
            }
        }

        var told = 0;
        try
        {
            Tell();
            for (; go.Tick > 0 && told < _links.Count; told++)
            {
                _links[told].Go(go); // also if one has failed since: then it finds itself stopped, and says so
            }

            Watch();
        }
        catch (Exception e)
        {
            // It could not say something: the last result may be too long for a message. Who was not told to go runs nothing that could stop.
            lock (_gate)
            {
                Fail(e);
                for (; go.Tick > 0 && told < _members.Length; told++)
                {
                    Stop(told);
                }
            }
        }

        Stopped();
        return [.. _members.Select(m => m.Done.Report)]; // theirs until the next tick
    }

    // Until the tick is over, one way or the other.
    private void Watch()
    {
        while (true)
        {
            GroupReport[]? reports;
            lock (_gate)
            {
                if (!Await(out reports))
                {
                    break;
                }
            }

            Tell();
            if (reports is not null)
            {
                Follow(reports);
            }
            else
            {
                Ask();
            }
        }
    }

    // Under the gate: until there is something to do. False once the tick is over, one way or the other; reports: once a round is complete.
    private bool Await(out GroupReport[]? reports)
    {
        reports = null;
        var since = System.Diagnostics.Stopwatch.GetTimestamp();
        while (true)
        {
            if (_failure is not null || _disposed || Judge())
            {
                return false;
            }

            if (Array.TrueForAll(_members, m => !m.Busy) && _suspicion is null)
            {
                try
                {
                    if (TickReport.Difference([.. _members.Select(m => m.Done.Report)], _named) is { } difference)
                    {
                        throw new InvalidDataException($"the groups did not read the same input for tick {_tick}: {difference}");
                    }

                    _combiner!.Combine([.. _members.Select(m => m.Done)]);
                }
                catch (Exception e)
                {
                    Fail(e);
                }

                return false;
            }

            if (_asked && Array.TrueForAll(_members, m => m.Report is not null))
            {
                _asked = false;
                reports = [.. _members.Select(m => m.Report!)];
                return true;
            }

            var left = Poll - System.Diagnostics.Stopwatch.GetElapsedTime(since);
            if (left <= TimeSpan.Zero)
            {
                return true;
            }

            Monitor.Wait(_gate, Pause(left));
        }
    }

    private static TimeSpan Pause(TimeSpan wait) => wait < TimeSpan.FromMilliseconds(1) ? TimeSpan.FromMilliseconds(1) : wait;

    // One more round, unless one is under way, or it is clear already that the tick failed.
    private void Ask()
    {
        if (Polled?.Invoke() is { } reason)
        {
            lock (_gate)
            {
                Fail(reason);
            }

            return;
        }

        long round;
        lock (_gate)
        {
            if (_asked || _suspicion is not null)
            {
                return;
            }

            _asked = true;
            round = ++_round;
            Array.ForEach(_members, m => m.Report = null);
        }

        foreach (var link in _links)
        {
            link.Ask(_tick, round);
        }
    }

    // What the rule makes of a round.
    private void Follow(GroupReport[] reports)
    {
        var found = ClusterWatch.Decide(_tick, reports);
        Asked?.Invoke(reports, found);
        foreach (var (from, to) in found.Unsettled)
        {
            _links[from].Mark(_tick, to);
        }

        if (found.Verdict is { } verdict)
        {
            lock (_gate)
            {
                // Not if a link is known to have broken since: that is why nothing moves, and the word on it is to come.
                if (_suspicion is null)
                {
                    Fail(verdict);
                }
            }
        }
    }

    // The tick is over. If it failed: see that the groups are told, here or by the thread that is at it, and wait for that, and for them.
    private void Stopped()
    {
        lock (_gate)
        {
            if (_failure is null)
            {
                ObjectDisposedException.ThrowIf(_disposed, this); // what the groups said since is not to be relied on
                return;
            }

            _told = true;
        }

        Tell(); // only now: it may have failed since the tick was over, and whoever said so may not have come to this yet

        lock (_gate)
        {
            var limit = new Deadline(_times.Stop);
            while ((_telling || Array.Exists(_members, m => m.Busy)) && !limit.Over)
            {
                Monitor.Wait(_gate, Pause(limit.Left));
            }

            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(_failure!);
        }
    }

    // ---- what the groups say ----

    /// <summary>See <see cref="IControlLink.Built"/>.</summary>
    internal void Built(int group, PlanSignature build) => Said(group, StartStep.Built, build, address: null);

    /// <summary>See <see cref="IControlLink.Planned"/>.</summary>
    internal void Planned(int group, PlanSignature plan, IPEndPoint? address) => Said(group, StartStep.Planned, plan, address);

    /// <summary>See <see cref="IControlLink.Ready"/>.</summary>
    internal void Ready(int group) => Said(group, StartStep.Ready, signature: null, address: null);

    private void Said(int group, StartStep step, PlanSignature? signature, IPEndPoint? address)
    {
        lock (_gate)
        {
            var member = _members[group];
            if (Late()) // also if nobody has looked since: whether it came in time is not for the order of two threads to say
            {
                member.Busy &= step != StartStep.Ready;
            }
            else if (_awaited != step || member.Told < step || member.Said == step)
            {
                Fail(new GroupFailedException(group, new InvalidDataException($"it says {step} out of turn")));
            }
            else
            {
                (member.Said, member.Signature, member.Address) = (step, signature, address);
                member.Busy = step != StartStep.Ready;
                if (step == StartStep.Planned && signature!.UnknownKind is { } unknown)
                {
                    Fail(new GroupFailedException(group, new InvalidDataException($"its plan has a step-boundary collective of no known kind, {unknown}")));
                }
            }

            Monitor.PulseAll(_gate);
        }

        Tell();
    }

    /// <summary>See <see cref="IControlLink.Done"/>.</summary>
    internal void Done(int group, in TickDone done)
    {
        lock (_gate)
        {
            if (done.Tick != _tick || _tick == 0)
            {
                Fail(new GroupFailedException(group, new InvalidOperationException($"it is done with tick {done.Tick}, where tick {_tick} was the last it was told to run")));
            }

            _members[group].Done = done;
            Stop(group);
        }

        Tell();
    }

    /// <summary>See <see cref="IControlLink.Failed"/>.</summary>
    internal void Failed(int group, Exception failure)
    {
        lock (_gate)
        {
            Blame(group, failure);
            Stop(group);
        }

        Tell();
    }

    /// <summary>See <see cref="IControlLink.Faulted"/>.</summary>
    internal void Faulted(int group, Exception failure)
    {
        lock (_gate)
        {
            Blame(group, failure);
            Monitor.PulseAll(_gate);
        }

        Tell();
    }

    /// <summary>See <see cref="IControlLink.Report"/>. One of an earlier round is ignored.</summary>
    internal void Report(int group, long round, GroupReport report, in GroupHealth health)
    {
        lock (_gate)
        {
            Hear(group, health); // with the report, not after it: a round that is complete may be a hang, and this may be why
            if (_asked && round == _round)
            {
                _members[group].Report = report;
                Monitor.PulseAll(_gate);
            }
        }

        Tell();
    }

    /// <summary>A group is there, and says how it is.</summary>
    internal void Beat(int group, in GroupHealth health)
    {
        lock (_gate)
        {
            Hear(group, health);
        }

        Tell();
    }

    /// <summary>Nothing more will be heard of a group: its process ended, or has been silent for too long.</summary>
    internal void Gone(int group, Exception how)
    {
        lock (_gate)
        {
            Fail(new GroupFailedException(group, how));
            Stop(group);
        }

        Tell();
    }

    // The rest is under the gate, but for Tell.

    private void Hear(int group, in GroupHealth health)
    {
        var disk = health.Disk is { } oldest && oldest.Seconds >= _times.Disk.TotalSeconds ? oldest : null;

        // A disk is a reason of the group's own; that a link broke is none, and could be judged at once.
        if (health.Fault is { } fault && (disk is null || Root(fault) is not GroupLinkException))
        {
            Blame(group, fault);
        }

        if (disk is not null)
        {
            Fail(new GroupFailedException(group, new IOException(
                string.Create(CultureInfo.InvariantCulture, $"its disk has not answered for {disk.Seconds:F0} s ({disk.What})"))));
        }

        Judge(); // between two ticks nobody else looks at the time
    }

    private void Stop(int group)
    {
        _members[group].Busy = false;
        Monitor.PulseAll(_gate);
    }

    // What a group says failed it.
    private void Blame(int group, Exception failure)
    {
        var reason = Root(failure);
        if (reason is not GroupLinkException link)
        {
            Fail(new GroupFailedException(group, reason));
            return;
        }

        if (_members[group].Suspects is null)
        {
            (_members[group].Suspects, _members[group].Since) = (link, _awake.Look());
            _suspicion ??= group;
        }

        Judge();
    }

    // Whether the cluster has failed, now that time has passed, or another group has spoken.
    private bool Judge()
    {
        if (_failure is null && _suspicion is { } first)
        {
            var last = LastSuspect(first);
            var (link, waited) = (_members[last].Suspects!, _awake.Look() - _members[last].Since);
            if (waited >= _times.Word
                || Array.TrueForAll(_members, m => m.Suspects is not { } s || s.Peer < 0 || s.Peer >= _members.Length || _members[s.Peer].Suspects is not null))
            {
                Fail(new GroupFailedException(last, link));
            }
        }

        return _failure is not null;
    }

    // Along a chain, where each says that its link to the next one broke: the last that did. The next one has yet to speak, or blames one before it.
    private int LastSuspect(int group)
    {
        var seen = new HashSet<int>();
        while (seen.Add(group))
        {
            var next = _members[group].Suspects!.Peer;
            if (next < 0 || next >= _members.Length || _members[next].Suspects is not { } link || seen.Contains(link.Peer))
            {
                break;
            }

            group = next;
        }

        return group;
    }

    // The first reason stands.
    private void Fail(Exception reason)
    {
        if (_failure is null && !_disposed)
        {
            _failure = reason;
            _abort = true;
            Monitor.PulseAll(_gate);
        }
    }

    // Not under the gate: a group that is told may answer at once.
    private void Tell()
    {
        IReadOnlyList<IGroupLink> links;
        lock (_gate)
        {
            if (!_abort || _links.Count == 0)
            {
                return;
            }

            (_abort, _telling) = (false, true);
            links = _links;
        }

        try
        {
            foreach (var link in links)
            {
                link.Abort(_failure!); // the one that failed too, if it can hear: it may not know
            }
        }
        finally
        {
            lock (_gate)
            {
                _telling = false;
                Monitor.PulseAll(_gate);
            }
        }
    }

    /// <summary>The error a serial step would raise.</summary>
    internal static Exception Root(Exception e) =>
        e is AggregateException { InnerExceptions: [var first, ..] } && first is not (DbspHangException or OperationCanceledException) ? first : e;

    /// <summary>The cluster is no longer wanted: whatever its groups do now, it is no failure. They are the caller's to stop. A tick that runs throws <see cref="ObjectDisposedException"/>, or what it had failed with.</summary>
    public void Dispose()
    {
        lock (_gate)
        {
            _disposed = true;
            Monitor.PulseAll(_gate);
        }
    }
}
